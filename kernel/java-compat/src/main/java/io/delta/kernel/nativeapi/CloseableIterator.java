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

package io.delta.kernel.nativeapi;

import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Objects;

/**
 * An iterator that is also closeable, allowing callers to release native resources
 * (e.g. Rust scan iterators) when iteration is complete.
 *
 * <p>Extends the public Delta Kernel iterator type so native-backed iterators can be used
 * anywhere {@link io.delta.kernel.utils.CloseableIterator} is expected.
 *
 * @param <T> the type of elements returned by this iterator
 */
public interface CloseableIterator<T> extends io.delta.kernel.utils.CloseableIterator<T>,
        io.delta.unified_kernel.CloseableIterator<T> {
    @Override
    void close();

    /**
     * Convenience constructor that wraps a {@link List} as a {@code CloseableIterator}.
     */
    static <T> CloseableIterator<T> fromList(List<T> values) {
        return fromIterator(Objects.requireNonNull(values, "values").iterator());
    }

    /**
     * Convenience constructor that wraps a {@link Iterator} as a {@code CloseableIterator}.
     */
    static <T> CloseableIterator<T> fromIterator(Iterator<T> iterator) {
        Objects.requireNonNull(iterator, "iterator");
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return iterator.hasNext();
            }

            @Override
            public T next() {
                if (!iterator.hasNext()) {
                    throw new NoSuchElementException();
                }
                return iterator.next();
            }

            @Override
            public void close() {}
        };
    }
}
