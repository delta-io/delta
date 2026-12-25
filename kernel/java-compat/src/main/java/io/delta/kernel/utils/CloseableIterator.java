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

import java.io.Closeable;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.function.Function;

/**
 * Drop-in wrapper for {@code io.delta.kernel.utils.CloseableIterator}.
 *
 * <p>Declared as a standalone interface (no {@code extends shaded...CloseableIterator}) so the
 * public {@code io.delta.kernel.utils.CloseableIterator} FQCN is owned by this wrapper layer.
 * Internal FFI code that produces a shaded kernel iterator bridges to this interface via {@link
 * CloseableIteratorAdapter#wrap(kerneljvm.io.delta.kernel.utils.CloseableIterator)}.
 */
public interface CloseableIterator<T> extends Iterator<T>, Closeable {

    /** Mirror of the shaded kernel {@code BreakableFilterResult} enum. */
    enum BreakableFilterResult {
        INCLUDE,
        EXCLUDE,
        BREAK
    }

    @Override
    boolean hasNext();

    @Override
    T next();

    default <U> CloseableIterator<U> map(Function<T, U> mapper) {
        CloseableIterator<T> self = this;
        return new CloseableIterator<U>() {
            @Override
            public void remove() {
                self.remove();
            }

            @Override
            public boolean hasNext() {
                return self.hasNext();
            }

            @Override
            public U next() {
                return mapper.apply(self.next());
            }

            @Override
            public void close() throws IOException {
                self.close();
            }
        };
    }

    default <U> CloseableIterator<U> flatMap(Function<T, CloseableIterator<U>> mapper) {
        CloseableIterator<T> self = this;
        return new CloseableIterator<U>() {
            private CloseableIterator<U> currentInner = null;

            @Override
            public boolean hasNext() {
                while (true) {
                    if (currentInner != null && currentInner.hasNext()) {
                        return true;
                    }
                    if (currentInner != null) {
                        closeSilently(currentInner);
                        currentInner = null;
                    }
                    if (!self.hasNext()) {
                        return false;
                    }
                    currentInner = mapper.apply(self.next());
                }
            }

            @Override
            public U next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                return currentInner.next();
            }

            @Override
            public void close() throws IOException {
                IOException firstFailure = null;
                try {
                    if (currentInner != null) {
                        currentInner.close();
                    }
                } catch (IOException e) {
                    firstFailure = e;
                } finally {
                    currentInner = null;
                }
                try {
                    self.close();
                } catch (IOException e) {
                    if (firstFailure != null) {
                        firstFailure.addSuppressed(e);
                    } else {
                        firstFailure = e;
                    }
                }
                if (firstFailure != null) {
                    throw firstFailure;
                }
            }
        };
    }

    default CloseableIterator<T> filter(Function<T, Boolean> mapper) {
        return breakableFilter(
                t ->
                        mapper.apply(t)
                                ? BreakableFilterResult.INCLUDE
                                : BreakableFilterResult.EXCLUDE);
    }

    default CloseableIterator<T> takeWhile(Function<T, Boolean> mapper) {
        return breakableFilter(
                t ->
                        mapper.apply(t)
                                ? BreakableFilterResult.INCLUDE
                                : BreakableFilterResult.BREAK);
    }

    default CloseableIterator<T> breakableFilter(Function<T, BreakableFilterResult> mapper) {
        CloseableIterator<T> self = this;
        return new CloseableIterator<T>() {
            T next;
            boolean hasLoadedNext;
            boolean shouldBreak = false;

            @Override
            public boolean hasNext() {
                if (shouldBreak) {
                    return false;
                }
                if (hasLoadedNext) {
                    return true;
                }
                while (self.hasNext()) {
                    T potentialNext = self.next();
                    BreakableFilterResult result = mapper.apply(potentialNext);
                    if (result == BreakableFilterResult.INCLUDE) {
                        next = potentialNext;
                        hasLoadedNext = true;
                        return true;
                    } else if (result == BreakableFilterResult.BREAK) {
                        shouldBreak = true;
                        return false;
                    }
                }
                return false;
            }

            @Override
            public T next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                hasLoadedNext = false;
                return next;
            }

            @Override
            public void close() throws IOException {
                self.close();
            }
        };
    }

    default CloseableIterator<T> combine(CloseableIterator<T> other) {
        CloseableIterator<T> self = this;
        return new CloseableIterator<T>() {
            @Override
            public boolean hasNext() {
                return self.hasNext() || other.hasNext();
            }

            @Override
            public T next() {
                return self.hasNext() ? self.next() : other.next();
            }

            @Override
            public void close() throws IOException {
                IOException firstFailure = null;
                try {
                    self.close();
                } catch (IOException e) {
                    firstFailure = e;
                }
                try {
                    other.close();
                } catch (IOException e) {
                    if (firstFailure != null) {
                        firstFailure.addSuppressed(e);
                    } else {
                        firstFailure = e;
                    }
                }
                if (firstFailure != null) {
                    throw firstFailure;
                }
            }
        };
    }

    /**
     * Drain this iterator into an in-memory list and close it.
     *
     * @throws UncheckedIOException if closing the iterator fails.
     */
    default List<T> toInMemoryList() {
        List<T> result = new ArrayList<>();
        try (CloseableIterator<T> iterator = this) {
            while (iterator.hasNext()) {
                result.add(iterator.next());
            }
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close the CloseableIterator", e);
        }
        return result;
    }

    static void closeSilently(Closeable closeable) {
        if (closeable == null) {
            return;
        }
        try {
            closeable.close();
        } catch (IOException ignored) {
            // silent
        }
    }
}
