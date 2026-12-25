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
import java.io.InputStream;

/**
 * Drop-in wrapper mirroring {@code io.delta.kernel.defaults.engine.fileio.SeekableInputStream}.
 *
 * <p>Callers own the stream and must close it.
 */
public abstract class SeekableInputStream extends InputStream {

    /**
     * Returns the current byte offset from the start of the stream.
     *
     * @return current byte position
     * @throws IOException if the position cannot be determined
     */
    public abstract long getPos() throws IOException;

    /**
     * Seeks to the given byte offset from the start of the stream.
     *
     * @param newPos target byte offset
     * @throws IOException if seeking fails
     */
    public abstract void seek(long newPos) throws IOException;

    /**
     * Reads exactly {@code len} bytes into {@code b} starting at {@code off}.
     *
     * @param b destination buffer
     * @param off starting offset in {@code b}
     * @param len number of bytes to read
     * @throws IOException if the stream ends early or an I/O error occurs
     */
    public abstract void readFully(byte[] b, int off, int len) throws IOException;

    /**
     * Wraps a shaded JVM Kernel seekable stream, forwarding all stream and seek operations.
     *
     * @param delegate shaded JVM Kernel stream to wrap, or {@code null}
     * @return wrapped {@link SeekableInputStream}, or {@code null} if {@code delegate} is
     *     {@code null}
     */
    public static SeekableInputStream wrap(
            kerneljvm.io.delta.kernel.defaults.engine.fileio.SeekableInputStream delegate) {
        if (delegate == null) {
            return null;
        }
        return new SeekableInputStream() {
            @Override
            public int read() throws IOException {
                return delegate.read();
            }

            @Override
            public int read(byte[] b, int off, int len) throws IOException {
                return delegate.read(b, off, len);
            }

            @Override
            public long skip(long n) throws IOException {
                return delegate.skip(n);
            }

            @Override
            public int available() throws IOException {
                return delegate.available();
            }

            @Override
            public long getPos() throws IOException {
                return delegate.getPos();
            }

            @Override
            public void seek(long newPos) throws IOException {
                delegate.seek(newPos);
            }

            @Override
            public void readFully(byte[] b, int off, int len) throws IOException {
                delegate.readFully(b, off, len);
            }

            @Override
            public void close() throws IOException {
                delegate.close();
            }
        };
    }
}
