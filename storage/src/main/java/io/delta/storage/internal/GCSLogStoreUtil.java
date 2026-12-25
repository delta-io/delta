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
import java.util.Iterator;
import java.util.NoSuchElementException;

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
     * The returned iterator holds at most one list page and emits entries lazily in GCS UTF-8
     * key order (which matches name order for all direct files and for subdirectories whenever
     * no sibling starts with a subdirectory name followed by a byte {@code < '/'}). The first
     * page is fetched eagerly so IO, auth and linkage problems surface here; later pages wrap
     * their {@link IOException} in {@link UncheckedIOException}.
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
     * Lazily pages through {@code GoogleHadoopFileSystem.listStatusStartingFrom} results,
     * holding at most one page in memory.
     */
    private static final class PagedListIterator implements Iterator<FileStatus> {
        private final GoogleHadoopFileSystem ghfs;
        private final String scheme;
        private final String authority;
        /** Parent directory object key, including the trailing slash. */
        private final String dirKey;
        /** Inclusive child-name lower bound, matching LogStore.listFrom. */
        private final String startName;

        private final ArrayDeque<FileStatus> buffer = new ArrayDeque<>();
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

        @Override
        public boolean hasNext() {
            try {
                ensureLoaded();
            } catch (IOException e) {
                throw new UncheckedIOException(e);
            }
            return !buffer.isEmpty();
        }

        @Override
        public FileStatus next() {
            if (!hasNext()) {
                throw new NoSuchElementException();
            }
            return buffer.poll();
        }

        void ensureLoaded() throws IOException {
            while (buffer.isEmpty() && nextPageStart != null) {
                fetchPage();
            }
        }

        private void fetchPage() throws IOException {
            final FileStatus[] page = ghfs.listStatusStartingFrom(nextPageStart);
            if (page.length == 0) {
                // The connector pages past all-placeholder raw pages internally, so an empty
                // result means the listing is done.
                nextPageStart = null;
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
                    return;
                }
                lastRawKey = key;
                final int slash = key.indexOf('/', dirKey.length());
                if (slash >= 0) {
                    // Key under a direct subdirectory: all keys in dirKey + subDirName + "/"
                    // form one contiguous interval in UTF-8 key order, so tracking lastSubDir
                    // emits each direct subdirectory at most once (when >= startName).
                    final String subDirName = key.substring(dirKey.length(), slash);
                    lastEntrySubDir = subDirName;
                    if (!subDirName.equals(lastSubDir)) {
                        lastSubDir = subDirName;
                        if (subDirName.compareTo(startName) >= 0) {
                            buffer.add(new FileStatus(
                                0L, true, 1, 0L, 0L, keyToPath(dirKey + subDirName)));
                        }
                    }
                    continue;
                }
                lastEntrySubDir = null;
                buffer.add(status);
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
