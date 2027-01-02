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

package io.delta.kernel.internal.util;

import io.delta.kernel.utils.CloseableIterator;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.Iterator;
import java.util.NoSuchElementException;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.util.Utils}. Subset of static
 * helpers callers reach for ({@code singletonCloseableIterator},
 * {@code toCloseableIterator}). Implementations don't go through kerneljvm because
 * they construct wrapper-namespace iterators directly.
 */
public final class Utils {

    private Utils() {}

    public static <T> CloseableIterator<T> singletonCloseableIterator(T element) {
        return new CloseableIterator<T>() {
            private boolean consumed;

            @Override public boolean hasNext() { return !consumed; }

            @Override public T next() {
                if (consumed) throw new NoSuchElementException();
                consumed = true;
                return element;
            }

            @Override public void close() { /* no-op */ }
        };
    }

    public static <T> CloseableIterator<T> toCloseableIterator(Iterator<T> iter) {
        return new CloseableIterator<T>() {
            @Override public boolean hasNext() { return iter.hasNext(); }
            @Override public T next() { return iter.next(); }
            @Override public void close() { /* no-op */ }
        };
    }

    /**
     * Drain {@code iter} and return its last element (if any). Closes the iterator
     * before returning, mirroring kerneljvm's contract.
     *
     * <p>Only the {@link java.io.IOException} from {@link CloseableIterator#close()} is wrapped, and
     * as an {@link UncheckedIOException}, matching kerneljvm exactly. Catching {@code Exception} here
     * instead would also catch what iteration itself raises -- which is already unchecked, and is the
     * failure the caller has to act on -- and rewrapping that in a plain {@code RuntimeException}
     * hides its type behind a frame nothing inspects: a caller matching on the exception (Spark
     * treats a cancelled read as a clean stop, the catalog falls back to V1 on
     * {@code TableNotFoundException}) would see only {@code RuntimeException} and misjudge it.
     */
    public static <T> java.util.Optional<T> iteratorLast(CloseableIterator<T> iter) {
        try (CloseableIterator<T> it = iter) {
            T last = null;
            while (it.hasNext()) {
                last = it.next();
            }
            return java.util.Optional.ofNullable(last);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to close the CloseableIterator", e);
        }
    }

    /**
     * Close all {@link AutoCloseable}s, propagating the first exception (if any) and
     * suppressing the rest. Mirrors kerneljvm's {@code Utils.closeCloseables} which
     * does not declare a checked-exception throw -- checked failures are rewrapped
     * as {@link RuntimeException} so callers do not need a try/catch.
     */
    public static void closeCloseables(AutoCloseable... closeables) {
        if (closeables == null) return;
        Throwable first = null;
        for (AutoCloseable c : closeables) {
            if (c == null) continue;
            try {
                c.close();
            } catch (Throwable t) {
                if (first == null) first = t;
                else first.addSuppressed(t);
            }
        }
        if (first != null) {
            if (first instanceof RuntimeException) throw (RuntimeException) first;
            if (first instanceof Error) throw (Error) first;
            throw new RuntimeException(first);
        }
    }

    /**
     * Same as {@link #closeCloseables(AutoCloseable...)} but never throws -- exceptions
     * are caught and discarded. Mirrors kerneljvm's {@code Utils.closeCloseablesSilently}.
     */
    public static void closeCloseablesSilently(AutoCloseable... closeables) {
        if (closeables == null) return;
        for (AutoCloseable c : closeables) {
            if (c == null) continue;
            try { c.close(); } catch (Throwable ignored) { /* swallow */ }
        }
    }
}
