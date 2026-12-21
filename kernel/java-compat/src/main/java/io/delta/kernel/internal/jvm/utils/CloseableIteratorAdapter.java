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

package io.delta.kernel.internal.jvm.utils;

import io.delta.kernel.utils.CloseableIterator;

import java.io.IOException;

/**
 * Bridges between wrapper {@link CloseableIterator} and shaded kernel {@code CloseableIterator}.
 *
 * <p>{@link #wrap} takes a shaded iterator and presents it as a wrapper iterator (elements are
 * forwarded as-is; callers are responsible for element-level wrapping via
 * {@link CloseableIterator#map}). {@link #unwrap} does the reverse for internal FFI code that
 * must hand a wrapper iterator back into the shaded kernel.
 */
public final class CloseableIteratorAdapter {

    private CloseableIteratorAdapter() {}

    /**
     * Present a shaded kernel {@code CloseableIterator} as a wrapper {@link CloseableIterator}
     * with the same element type. Element-level conversion (e.g. wrapping each shaded element
     * as its public-FQCN wrapper) is the caller's responsibility via
     * {@link CloseableIterator#map}.
     */
    public static <T> CloseableIterator<T> wrap(
            kerneljvm.io.delta.kernel.utils.CloseableIterator<T> delegate) {
        if (delegate == null) {
            return null;
        }
        return new CloseableIterator<T>() {
            @Override
            public boolean hasNext() {
                return delegate.hasNext();
            }

            @Override
            public T next() {
                return delegate.next();
            }

            @Override
            public void close() throws IOException {
                delegate.close();
            }

            @Override
            public void remove() {
                delegate.remove();
            }
        };
    }

    /**
     * Present a wrapper {@link CloseableIterator} as a shaded kernel {@code CloseableIterator}.
     * Used by internal FFI code that needs to hand a wrapper-backed iterator into the shaded
     * kernel (e.g. for re-iteration).
     */
    public static <T> kerneljvm.io.delta.kernel.utils.CloseableIterator<T> unwrap(
            CloseableIterator<T> wrapper) {
        if (wrapper == null) {
            return null;
        }
        return new kerneljvm.io.delta.kernel.utils.CloseableIterator<T>() {
            @Override
            public boolean hasNext() {
                return wrapper.hasNext();
            }

            @Override
            public T next() {
                return wrapper.next();
            }

            @Override
            public void close() throws IOException {
                wrapper.close();
            }

            @Override
            public void remove() {
                wrapper.remove();
            }
        };
    }
}
