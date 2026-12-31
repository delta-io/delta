/*
 * Copyright (2026) The Delta Lake Project Authors.
 *
 * Licensed under the Apache License, Version 2.0 (the "License");
 * you may not use this file except in compliance with the License.
 * You may obtain a copy of the License at
 *
 * http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package io.delta.storage.internal;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayDeque;
import java.util.Comparator;
import java.util.Iterator;
import java.util.NoSuchElementException;
import java.util.PriorityQueue;

import com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.FilterFileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Static utility methods for the GCSLogStore fast listFrom path.
 *
 * References to gcs-connector classes are isolated in this class (like S3LogStoreUtil for
 * hadoop-aws) so that GCSLogStore always loads and can catch {@link LinkageError} to fall back
 * to the default listFrom when the connector does not provide the required API.
 *
 * The fast path uses {@code GoogleHadoopFileSystem.listStatusStartingFrom} (gcs-connector
 * 4.0.4+), which pushes the GCS objects.list startOffset parameter server-side through the same
 * FileSystem instance, and therefore the same credentials and configuration, as all other
 * LogStore operations. The method is not relocated in the connector's shaded jar and only uses
 * Hadoop types in its signature, so no unshaded Google classes are needed on the classpath.
 */
public final class GCSLogStoreUtil {
    private GCSLogStoreUtil() {}

    /**
     * Unwraps {@link FilterFileSystem} wrappers that delegate to a real
     * {@link GoogleHadoopFileSystem}.
     */
    static FileSystem unwrap(FileSystem fs) {
        while (!(fs instanceof GoogleHadoopFileSystem) && fs instanceof FilterFileSystem) {
            fs = ((FilterFileSystem) fs).getRawFileSystem();
        }
        return fs;
    }

    /**
     * Whether the fast list path applies to {@code fs}: true only when it is (or wraps) a
     * {@link GoogleHadoopFileSystem}. Throws {@link LinkageError} when the gcs-connector entry
     * class is missing from the classpath; callers catch it and fall back.
     */
    public static boolean isGoogleHadoopFileSystem(FileSystem fs) {
        return unwrap(fs) instanceof GoogleHadoopFileSystem;
    }

    /**
     * Lists direct child files and direct subdirectories in {@code parentPath} whose names are
     * lexicographically equal to or after {@code resolvedPath.getName()}, using server-side
     * startOffset pushdown: O(entries returned) instead of the O(directory size)
     * {@code fs.listStatus} in {@code HadoopFileSystemLogStore.listFrom}.
     *
     * Each direct subdirectory is emitted once as a directory {@link FileStatus} (matching
     * {@code S3LogStoreUtil} and {@code fs.listStatus} so callers like
     * {@code DeltaFileOperations.recursiveListDirs} can walk partitions), and its subtree is
     * skipped via {@code startOffset} past the subtree's last key rather than paging through
     * nested keys such as {@code _delta_log/_staged_commits/*}. Note that
     * {@code GoogleHadoopFileSystem.listStatusStartingFrom} filters trailing-slash placeholder
     * objects internally, so only subdirectories with at least one object in their subtree are
     * visible on this path; full-directory listings (NUL / U+0000) fall back to
     * {@code super.listFrom} in {@code GCSLogStore}.
     *
     * The returned iterator emits entries in sorted UTF-8 file-name order, matching
     * {@code LogStore.listFrom}'s contract. UTF-8 order matches Java {@link String#compareTo}
     * except for rare supplementary characters (see {@code compareUtf8}).
     *
     * Because a flat GCS listing places directory {@code p} at key {@code p/...}, any entry whose
     * name starts with a proper prefix {@code p >= startName} followed by a character below
     * {@code '/'} is held until the listing passes {@code p/} (or ends) and then released in
     * file-name order. For {@code _delta_log}, at most one version's files share a prefix before
     * {@code '.'} (typically 2-3 files, or one multi-part checkpoint version), so listing stays
     * lazy and bounded to roughly one page plus one version. In the worst case where every entry
     * shares a prefix followed by a character below {@code '/'} (for example {@code a.1..a.N}),
     * all such entries must be held until passing {@code a/}. The first page (or enough pages to
     * release the first entry) is fetched eagerly so IO, auth and linkage problems surface here;
     * later pages wrap their {@link IOException} in {@link UncheckedIOException}.
     *
     * @throws UnsupportedOperationException when {@code fs} is not (and does not wrap) a
     *         {@link GoogleHadoopFileSystem}, or {@code parentPath} is a bucket root.
     */
    public static Iterator<FileStatus> gcsListFrom(
            FileSystem fs,
            Path resolvedPath,
            Path parentPath) throws IOException {
        final FileSystem unwrapped = unwrap(fs);
        if (!(unwrapped instanceof GoogleHadoopFileSystem)) {
            throw new UnsupportedOperationException(
                "The fast GCS list path (delta.enableFastGCSListFrom) requires the file system " +
                    "to be a com.google.cloud.hadoop.fs.gcs.GoogleHadoopFileSystem. Got: " +
                    fs.getClass().getName());
        }
        final PagedListIterator iterator = new PagedListIterator(
            (GoogleHadoopFileSystem) unwrapped, resolvedPath, parentPath);
        iterator.ensureLoaded();
        return iterator;
    }

    /**
     * Object key of {@code path} within its bucket, i.e. the URI path without the
     * leading slash.
     */
    static String pathToKey(Path path) {
        final String key = path.toUri().getPath();
        return key.startsWith("/") ? key.substring(1) : key;
    }

    /**
     * Compares two strings in unsigned UTF-8 byte order (identical to Unicode code point order
     * for valid UTF-16 strings) without allocating byte arrays. Matches {@link String#compareTo}
     * for all BMP characters (U+0000..U+FFFF); differs only when comparing a supplementary
     * character (U+10000..U+10FFFF, encoded as UTF-16 surrogates 0xD800..0xDFFF) against a
     * character in U+E000..U+FFFF, where GCS's UTF-8 key order and {@code startOffset} place
     * U+E000..U+FFFF before U+10000+ rather than after them as in UTF-16.
     */
    static int compareUtf8(String a, String b) {
        final int len = Math.min(a.length(), b.length());
        for (int i = 0; i < len; i++) {
            final char c1 = a.charAt(i);
            final char c2 = b.charAt(i);
            if (c1 != c2) {
                if (c1 < 0xD800 && c2 < 0xD800) {
                    return c1 - c2;
                }
                final int r1 = c1 >= 0xE000 ? c1 - 0x0800 : (c1 >= 0xD800 ? c1 + 0x2000 : c1);
                final int r2 = c2 >= 0xE000 ? c2 - 0x0800 : (c2 >= 0xD800 ? c2 + 0x2000 : c2);
                return r1 - r2;
            }
        }
        return a.length() - b.length();
    }

    private static final class PendingEntry {
        final FileStatus status;
        final String name;
        /**
         * Key (relative to {@code dirKey}) that the flat listing must pass before this entry can
         * be emitted, or {@code null} when no later directory can sort before {@code name}.
         */
        final String barrier;

        PendingEntry(FileStatus status, String name, String barrier) {
            this.status = status;
            this.name = name;
            this.barrier = barrier;
        }
    }

    private static final Comparator<PendingEntry> PENDING_ORDER = (a, b) -> {
        final int cmp = compareUtf8(a.name, b.name);
        if (cmp != 0) {
            return cmp;
        }
        // Match GoogleHadoopFileSystem.listStatus ordering (file before same-name directory).
        return Boolean.compare(a.status.isDirectory(), b.status.isDirectory());
    };

    /**
     * Lazily pages through {@code GoogleHadoopFileSystem.listStatusStartingFrom} results and
     * emits entries in sorted UTF-8 file-name order, holding only entries that could still be
     * overtaken by a later direct subdirectory.
     */
    private static final class PagedListIterator implements Iterator<FileStatus> {
        private final GoogleHadoopFileSystem ghfs;
        private final String scheme;
        private final String authority;
        /** Parent directory object key, including the trailing slash. */
        private final String dirKey;
        /** Inclusive child-name lower bound, matching LogStore.listFrom. */
        private final String startName;

        /** Entries proven safe to emit, in sorted file-name order. */
        private final ArrayDeque<FileStatus> ready = new ArrayDeque<>();
        /** Entries awaiting passage of their barrier key {@code prefix + "/"}. */
        private final PriorityQueue<PendingEntry> held = new PriorityQueue<>(PENDING_ORDER);
        /** Inclusive start of the next page; null once the listing is exhausted. */
        private Path nextPageStart;
        /** Most recently seen direct subdirectory name, used to emit each subdir at most once. */
        private String lastSubDir;

        PagedListIterator(GoogleHadoopFileSystem ghfs, Path resolvedPath, Path parentPath) {
            final String parentKey = pathToKey(parentPath);
            if (parentKey.isEmpty()) {
                throw new UnsupportedOperationException(
                    "The fast GCS list path does not support listing from a bucket root: " +
                        resolvedPath);
            }
            this.ghfs = ghfs;
            this.scheme = parentPath.toUri().getScheme();
            this.authority = parentPath.toUri().getAuthority();
            this.dirKey = parentKey.endsWith("/") ? parentKey : parentKey + "/";
            this.startName = resolvedPath.getName();
            this.nextPageStart = resolvedPath;
        }

        private Path keyToPath(String key) {
            return new Path(scheme, authority, "/" + key);
        }

        /**
         * Finds {@code p + "/"} for the shortest non-empty proper prefix {@code p} of {@code name}
         * that is {@code >= startName} (in UTF-8 order) and followed in {@code name} by a char
         * {@code < '/'}, or {@code null} if none exists: a longer such prefix {@code q} sorts
         * earlier ({@code q/ < p/}), so passing the shortest one passes them all.
         */
        private String computeBarrier(String name) {
            final int len = name.length();
            for (int i = 1; i < len; i++) {
                if (name.charAt(i) < '/') {
                    final String prefix = name.substring(0, i);
                    if (compareUtf8(prefix, startName) >= 0) {
                        return prefix + "/";
                    }
                }
            }
            return null;
        }

        private void enqueue(FileStatus status, String name) {
            final String barrier = computeBarrier(name);
            if (barrier == null && held.isEmpty()) {
                ready.add(status);
            } else {
                held.add(new PendingEntry(status, name, barrier));
            }
        }

        private void releaseHeld(String curRest) {
            while (!held.isEmpty()) {
                final PendingEntry head = held.peek();
                if (head.barrier != null && compareUtf8(head.barrier, curRest) >= 0) {
                    break;
                }
                ready.add(held.poll().status);
            }
        }

        private void drainHeld() {
            while (!held.isEmpty()) {
                ready.add(held.poll().status);
            }
        }

        @Override
        public boolean hasNext() {
            try {
                ensureLoaded();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return !ready.isEmpty();
        }

        @Override
        public FileStatus next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return ready.poll();
        }

        void ensureLoaded() throws IOException {
            while (ready.isEmpty() && nextPageStart != null) {
                fetchPage();
            }
        }

        private void fetchPage() throws IOException {
            final FileStatus[] page = ghfs.listStatusStartingFrom(nextPageStart);
            if (page.length == 0) {
                // The connector pages past all-placeholder raw pages internally, so an empty
                // result means the listing is done.
                nextPageStart = null;
                drainHeld();
                return;
            }
            String lastRawKey = null;
            String lastEntrySubDir = null;
            for (FileStatus status : page) {
                final String key = pathToKey(status.getPath());
                if (!key.startsWith(dirKey)) {
                    // The flat listing has left the parent directory. Keys are returned in
                    // lexicographic order, so nothing after this can be inside it: done.
                    nextPageStart = null;
                    drainHeld();
                    return;
                }
                lastRawKey = key;
                final String rest = key.substring(dirKey.length());
                final int slash = rest.indexOf('/');
                if (slash >= 0) {
                    // Key under a direct subdirectory: all keys in dirKey + subDirName + "/"
                    // form one contiguous interval in UTF-8 key order, so tracking lastSubDir
                    // emits each direct subdirectory at most once (when >= startName).
                    final String subDirName = rest.substring(0, slash);
                    lastEntrySubDir = subDirName;
                    if (!subDirName.equals(lastSubDir)) {
                        lastSubDir = subDirName;
                        if (compareUtf8(subDirName, startName) >= 0) {
                            enqueue(
                                new FileStatus(
                                    0L, true, 1, 0L, 0L, keyToPath(dirKey + subDirName)),
                                subDirName);
                        }
                    }
                } else {
                    lastEntrySubDir = null;
                    enqueue(status, rest);
                }
                if (!held.isEmpty()) {
                    releaseHeld(rest);
                }
            }
            if (lastEntrySubDir != null) {
                // Skip the rest of this subdirectory's subtree instead of paging through nested
                // keys (e.g. _delta_log/_staged_commits/* or partition data files). In UTF-8,
                // '0' (0x30) is the immediate successor of '/' (0x2F), so dirKey + subDir + "0"
                // is the smallest key strictly greater than every key under dirKey + subDir + "/".
                nextPageStart = keyToPath(dirKey + lastEntrySubDir + "0");
            } else {
                // Resume from the immediate lexicographic successor of the last raw key
                // (key + NUL): startOffset is inclusive, so this excludes exactly the
                // already-listed key and can skip no other. A short page is NOT an
                // end-of-listing signal (the connector filters directory placeholders out of
                // the raw page), so only an empty page or leaving the parent directory ends
                // the listing.
                nextPageStart = keyToPath(lastRawKey + "\0");
            }
        }
    }
}
