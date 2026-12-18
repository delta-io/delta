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

package io.delta.kernel.defaults.engine.fileio;

import java.io.IOException;

import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;
import io.delta.kernel.internal.jvm.utils.FileStatusAdapter;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

/**
 * Drop-in wrapper interface mirroring the read-path subset of
 * {@code io.delta.kernel.defaults.engine.fileio.FileIO}.
 *
 * <p>Paths passed to and returned by {@code FileIO} methods must be decoded, absolute, and carry
 * a URI scheme (matching {@code HadoopFileIO}).
 */
public interface FileIO {

    /**
     * Lists entries in the same directory whose names are lexicographically greater than or equal
     * to (UTF-8 order) the given {@code filePath}, sorted by file name. Callers must close the
     * returned iterator.
     *
     * @param filePath decoded absolute path acting as the inclusive lower-bound marker
     * @return closeable iterator of matching file statuses
     * @throws IOException if the directory cannot be listed
     */
    CloseableIterator<FileStatus> listFrom(String filePath) throws IOException;

    /**
     * Returns file metadata for {@code path}.
     *
     * @param path decoded absolute path to the file
     * @return metadata for the file at {@code path}
     * @throws IOException if the file cannot be accessed or does not exist
     */
    FileStatus getFileStatus(String path) throws IOException;

    /**
     * Resolves {@code path} to a fully qualified path.
     *
     * @param path input path to resolve
     * @return fully qualified path
     * @throws IOException if resolution fails
     */
    default String resolvePath(String path) throws IOException {
        throw new UnsupportedOperationException(
            "FileIO.resolvePath not implemented for this FileIO");
    }

    /**
     * Returns an {@link InputFile} for reading {@code path} with known byte {@code fileSize}.
     *
     * @param path decoded absolute path to the file
     * @param fileSize known size of the file in bytes
     * @return input file handle for opening seekable streams
     */
    InputFile newInputFile(String path, long fileSize);

    /**
     * Wraps a shaded JVM Kernel {@code FileIO}, adapting its read operations and return types.
     *
     * @param delegate shaded JVM Kernel {@code FileIO} to wrap, or {@code null}
     * @return wrapped {@link FileIO}, or {@code null} if {@code delegate} is {@code null}
     */
    static FileIO wrap(kerneljvm.io.delta.kernel.defaults.engine.fileio.FileIO delegate) {
        if (delegate == null) {
            return null;
        }
        return new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) throws IOException {
                return CloseableIteratorAdapter.wrap(delegate.listFrom(filePath))
                    .map(FileStatusAdapter::wrap);
            }

            @Override
            public FileStatus getFileStatus(String path) throws IOException {
                return FileStatusAdapter.wrap(delegate.getFileStatus(path));
            }

            @Override
            public String resolvePath(String path) throws IOException {
                return delegate.resolvePath(path);
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                return InputFile.wrap(delegate.newInputFile(path, fileSize));
            }
        };
    }
}
