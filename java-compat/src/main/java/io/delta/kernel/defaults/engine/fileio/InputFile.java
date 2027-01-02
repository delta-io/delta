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

/** Drop-in wrapper mirroring {@code io.delta.kernel.defaults.engine.fileio.InputFile}. */
public interface InputFile {

    /**
     * Returns the length of the file in bytes.
     *
     * @return file size in bytes
     * @throws IOException if the length cannot be determined
     */
    long length() throws IOException;

    /**
     * Returns the decoded path of the file.
     *
     * @return decoded absolute file path
     */
    String path();

    /**
     * Opens a new seekable input stream for this file. Callers own the returned stream and must
     * close it.
     *
     * @return seekable stream positioned at byte 0
     * @throws IOException if the file cannot be opened
     */
    SeekableInputStream newStream() throws IOException;

    /**
     * Wraps a shaded JVM Kernel {@code InputFile}.
     *
     * @param delegate shaded JVM Kernel {@code InputFile} to wrap, or {@code null}
     * @return wrapped {@link InputFile}, or {@code null} if {@code delegate} is {@code null}
     */
    static InputFile wrap(kerneljvm.io.delta.kernel.defaults.engine.fileio.InputFile delegate) {
        if (delegate == null) {
            return null;
        }
        return new InputFile() {
            @Override
            public long length() throws IOException {
                return delegate.length();
            }

            @Override
            public String path() {
                return delegate.path();
            }

            @Override
            public SeekableInputStream newStream() throws IOException {
                return SeekableInputStream.wrap(delegate.newStream());
            }
        };
    }
}
