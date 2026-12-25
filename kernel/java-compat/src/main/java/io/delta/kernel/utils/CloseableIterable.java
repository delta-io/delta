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

import io.delta.kernel.exceptions.KernelException;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collection;
import java.util.Collections;
import java.util.Iterator;
import java.util.Spliterator;
import java.util.function.Consumer;

/**
 * Drop-in interface for {@code io.delta.kernel.utils.CloseableIterable}.
 *
 * <p>Declared standalone (no {@code extends shaded...CloseableIterable}) so the public FQCN is
 * owned by this wrapper layer. Iterates as a {@link CloseableIterator}; {@link #spliterator()}
 * throws {@link UnsupportedOperationException}.
 */
public interface CloseableIterable<T> extends Iterable<T>, Closeable {

    /** @return a {@link CloseableIterator} over the contents. */
    @Override
    CloseableIterator<T> iterator();

    @Override
    default void forEach(Consumer<? super T> action) {
        try (CloseableIterator<T> it = iterator()) {
            it.forEachRemaining(action);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Override
    default Spliterator<T> spliterator() {
        throw new UnsupportedOperationException("spliterator is not supported");
    }

    /**
     * Drain {@code iterator} into memory and return a re-iterable view. The supplied iterator is
     * closed by this method; callers should not reuse it.
     *
     * <p>Holds all elements in memory; intended for small collections.
     */
    static <T> CloseableIterable<T> inMemoryIterable(CloseableIterator<T> iterator) {
        ArrayList<T> elements = new ArrayList<>();
        try (CloseableIterator<T> it = iterator) {
            while (it.hasNext()) {
                elements.add(it.next());
            }
        } catch (Exception e) {
            if (e instanceof KernelException) {
                throw (KernelException) e;
            }
            throw new RuntimeException(e);
        }
        return new CloseableIterable<T>() {
            @Override
            public void close() {
                // nothing to close
            }

            @Override
            public CloseableIterator<T> iterator() {
                return fromIterator(elements.iterator());
            }
        };
    }

    /**
     * Wrap an already in-memory {@link Collection} as a re-iterable {@link CloseableIterable}
     * without copying its elements.
     *
     * <p>The caller retains ownership of {@code collection}; it is not copied, so it must not be
     * mutated while iterables derived from this view are in use.
     */
    static <T> CloseableIterable<T> fromCollection(Collection<T> collection) {
        return new CloseableIterable<T>() {
            @Override
            public void close() {
                // nothing to close
            }

            @Override
            public CloseableIterator<T> iterator() {
                return fromIterator(collection.iterator());
            }
        };
    }

    /** @return an empty {@link CloseableIterable}. */
    static <T> CloseableIterable<T> emptyIterable() {
        return new CloseableIterable<T>() {
            @Override
            public void close() {
                // nothing to close
            }

            @Override
            public CloseableIterator<T> iterator() {
                return fromIterator(Collections.<T>emptyIterator());
            }
        };
    }

    /**
     * Adapt a plain {@link Iterator} as a {@link CloseableIterator} with a no-op close. Local
     * helper used by {@link #emptyIterable()} and {@link #inMemoryIterable(CloseableIterator)}.
     */
    static <T> CloseableIterator<T> fromIterator(Iterator<T> source) {
        return new CloseableIterator<T>() {
            @Override
            public boolean hasNext() {
                return source.hasNext();
            }

            @Override
            public T next() {
                return source.next();
            }

            @Override
            public void close() throws IOException {
                // source iterator is plain; nothing to close
            }
        };
    }
}
