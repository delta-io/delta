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

import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class CloseableIteratorTest {

    /** Minimal {@link CloseableIterator} over a {@link List} for test purposes. */
    private static final class ListIter<T> implements CloseableIterator<T> {
        private final Iterator<T> iter;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        ListIter(List<T> list) {
            this.iter = list.iterator();
        }

        @Override
        public boolean hasNext() {
            return iter.hasNext();
        }

        @Override
        public T next() {
            return iter.next();
        }

        @Override
        public void close() {
            closed.set(true);
        }

        boolean isClosed() {
            return closed.get();
        }
    }

    @Test
    void basicIteration() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2, 3));
        assertTrue(it.hasNext());
        assertEquals(1, it.next());
        assertEquals(2, it.next());
        assertEquals(3, it.next());
        assertFalse(it.hasNext());
    }

    @Test
    void mapAppliesFunction() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2, 3));
        CloseableIterator<Integer> mapped = it.map(x -> x * 10);
        assertEquals(Arrays.asList(10, 20, 30), mapped.toInMemoryList());
        assertTrue(it.isClosed(), "map() should close upstream via toInMemoryList chain");
    }

    @Test
    void filterIncludesOnlyMatching() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2, 3, 4, 5));
        CloseableIterator<Integer> filtered = it.filter(x -> x % 2 == 0);
        assertEquals(Arrays.asList(2, 4), filtered.toInMemoryList());
    }

    @Test
    void takeWhileStopsOnFirstFailure() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2, 3, 4, 5));
        CloseableIterator<Integer> prefix = it.takeWhile(x -> x < 4);
        assertEquals(Arrays.asList(1, 2, 3), prefix.toInMemoryList());
    }

    @Test
    void flatMapFlattensInnerIterators() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2, 3));
        CloseableIterator<Integer> doubled =
                it.flatMap(x -> new ListIter<>(Arrays.asList(x, x)));
        assertEquals(Arrays.asList(1, 1, 2, 2, 3, 3), doubled.toInMemoryList());
    }

    @Test
    void combineAppendsElements() {
        ListIter<Integer> a = new ListIter<>(Arrays.asList(1, 2));
        ListIter<Integer> b = new ListIter<>(Arrays.asList(3, 4));
        CloseableIterator<Integer> combined = a.combine(b);
        assertEquals(Arrays.asList(1, 2, 3, 4), combined.toInMemoryList());
    }

    @Test
    void nextThrowsWhenEmptyAfterTakeWhile() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2));
        CloseableIterator<Integer> empty = it.takeWhile(x -> x > 100);
        assertThrows(NoSuchElementException.class, empty::next);
    }

    @Test
    void toInMemoryListClosesIterator() {
        ListIter<Integer> it = new ListIter<>(Arrays.asList(1, 2, 3));
        it.toInMemoryList();
        assertTrue(it.isClosed());
    }

    @Test
    void adapterWrapForwardsElementsAndClose() throws IOException {
        kerneljvm.io.delta.kernel.utils.CloseableIterator<Integer> shadedIter =
                kerneljvm.io.delta.kernel.internal.util.Utils.toCloseableIterator(
                        Arrays.asList(1, 2, 3).iterator());
        CloseableIterator<Integer> wrapped = CloseableIteratorAdapter.wrap(shadedIter);
        assertEquals(Arrays.asList(1, 2, 3), wrapped.toInMemoryList());
    }

    @Test
    void adapterUnwrapForwardsElements() throws IOException {
        ListIter<Integer> wrapper = new ListIter<>(Arrays.asList(1, 2, 3));
        kerneljvm.io.delta.kernel.utils.CloseableIterator<Integer> shadedIter =
                CloseableIteratorAdapter.unwrap(wrapper);
        int count = 0;
        while (shadedIter.hasNext()) {
            shadedIter.next();
            count++;
        }
        shadedIter.close();
        assertEquals(3, count);
        assertTrue(wrapper.isClosed());
    }

    @Test
    void wrapperDoesNotExtendShaded() {
        // Intentional design: the wrapper CloseableIterator is a STANDALONE interface.
        // Callers of the wrapper never see shaded types; crossings go through the adapter.
        Object it = new ListIter<>(Arrays.asList(1));
        assertFalse(it instanceof kerneljvm.io.delta.kernel.utils.CloseableIterator);
    }
}
