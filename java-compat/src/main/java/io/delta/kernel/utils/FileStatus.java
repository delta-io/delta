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

package io.delta.kernel.utils;

import io.delta.kernel.internal.util.FileUris;
import io.delta.unified_kernel.FileMeta;

import java.util.Objects;

/**
 * Metadata for a file in storage: decoded path or URL, size in bytes, and modification time.
 *
 * <p>A decoded path contains literal filesystem characters. Percent-encoding happens only when
 * the JNR backend converts the path to a native kernel URL.
 */
public final class FileStatus {

    private final String path;
    private final long size;
    private final long modificationTime;

    private FileStatus(String path, long size, long modificationTime) {
        this.path = Objects.requireNonNull(path, "path is null");
        this.size = size;
        this.modificationTime = modificationTime;
    }

    public static FileStatus of(String path, long size, long modificationTime) {
        return new FileStatus(path, size, modificationTime);
    }

    public static FileStatus of(String path) {
        return new FileStatus(path, 0L, 0L);
    }

    public static FileStatus fromJavaKernel(
            kerneljvm.io.delta.kernel.utils.FileStatus javaKernel) {
        if (javaKernel == null) {
            return null;
        }
        return new FileStatus(
            javaKernel.getPath(), javaKernel.getSize(), javaKernel.getModificationTime());
    }

    /** Copies Unified file metadata, decoding its URL into a compatibility path. */
    public static FileStatus fromKernel(FileMeta file) {
        return of(FileUris.fromKernelUrl(file.location()), file.size(), file.lastModified());
    }

    /**
     * Copies this file metadata into Unified Kernel, encoding the decoded path as a URL.
     * Scheme-less paths become absolute file URLs; converting back may change path spelling.
     */
    public FileMeta toKernel() {
        return new FileMeta(
            FileUris.toKernelUrl(path, FileUris.PathEncoding.DECODED_PATH), modificationTime, size);
    }

    public kerneljvm.io.delta.kernel.utils.FileStatus toJavaKernel() {
        return kerneljvm.io.delta.kernel.utils.FileStatus.of(path, size, modificationTime);
    }

    public String getPath() {
        return path;
    }

    public long getSize() {
        return size;
    }

    public long getModificationTime() {
        return modificationTime;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FileStatus)) {
            return false;
        }
        FileStatus other = (FileStatus) o;
        return size == other.size
            && modificationTime == other.modificationTime
            && Objects.equals(path, other.path);
    }

    @Override
    public int hashCode() {
        return Objects.hash(path, size, modificationTime);
    }

    @Override
    public String toString() {
        return String.format(
            "FileStatus{path='%s', size=%d, modificationTime=%d}",
            path, size, modificationTime);
    }
}
