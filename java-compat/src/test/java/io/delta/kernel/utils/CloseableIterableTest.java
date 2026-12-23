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

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class CloseableIterableTest {

    @Test
    void emptyIterableHasNoElements() {
        try (CloseableIterable<Integer> iterable = CloseableIterable.emptyIterable()) {
            try (CloseableIterator<Integer> it = iterable.iterator()) {
                assertFalse(it.hasNext());
            }
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void emptyIterableCanBeReIterated() throws Exception {
        try (CloseableIterable<String> iterable = CloseableIterable.emptyIterable()) {
            for (int i = 0; i < 3; i++) {
                try (CloseableIterator<String> it = iterable.iterator()) {
                    assertFalse(it.hasNext());
                }
            }
        }
    }

    @Test
    void inMemoryIterableRetainsAllElements() throws Exception {
        CloseableIterator<Integer> source = CloseableIterable.fromIterator(
                Arrays.asList(1, 2, 3).iterator());
        try (CloseableIterable<Integer> iterable = CloseableIterable.inMemoryIterable(source)) {
            List<Integer> out = new ArrayList<>();
            iterable.forEach(out::add);
            assertEquals(Arrays.asList(1, 2, 3), out);
        }
    }

    @Test
    void inMemoryIterableSupportsReIteration() throws Exception {
        CloseableIterator<Integer> source = CloseableIterable.fromIterator(
                Arrays.asList(10, 20, 30).iterator());
        try (CloseableIterable<Integer> iterable = CloseableIterable.inMemoryIterable(source)) {
            // First pass.
            List<Integer> first = new ArrayList<>();
            try (CloseableIterator<Integer> it = iterable.iterator()) {
                while (it.hasNext()) {
                    first.add(it.next());
                }
            }
            // Second pass over the same in-memory backing.
            List<Integer> second = new ArrayList<>();
            try (CloseableIterator<Integer> it = iterable.iterator()) {
                while (it.hasNext()) {
                    second.add(it.next());
                }
            }
            assertEquals(first, second);
        }
    }

    @Test
    void spliteratorIsUnsupported() {
        try (CloseableIterable<Integer> iterable = CloseableIterable.emptyIterable()) {
            assertThrows(UnsupportedOperationException.class, iterable::spliterator);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    @Test
    void fromIteratorPreservesOrder() throws Exception {
        try (CloseableIterator<String> it = CloseableIterable.fromIterator(
                Arrays.asList("a", "b", "c").iterator())) {
            assertTrue(it.hasNext());
            assertEquals("a", it.next());
            assertEquals("b", it.next());
            assertEquals("c", it.next());
            assertFalse(it.hasNext());
        }
    }

    @Test
    void fromCollectionRetainsAllElements() throws Exception {
        try (CloseableIterable<Integer> iterable =
                CloseableIterable.fromCollection(Arrays.asList(1, 2, 3))) {
            List<Integer> out = new ArrayList<>();
            iterable.forEach(out::add);
            assertEquals(Arrays.asList(1, 2, 3), out);
        }
    }

    @Test
    void fromCollectionSupportsReIteration() throws Exception {
        try (CloseableIterable<Integer> iterable =
                CloseableIterable.fromCollection(Arrays.asList(10, 20, 30))) {
            List<Integer> first = new ArrayList<>();
            try (CloseableIterator<Integer> it = iterable.iterator()) {
                while (it.hasNext()) {
                    first.add(it.next());
                }
            }
            List<Integer> second = new ArrayList<>();
            try (CloseableIterator<Integer> it = iterable.iterator()) {
                while (it.hasNext()) {
                    second.add(it.next());
                }
            }
            assertEquals(Arrays.asList(10, 20, 30), first);
            assertEquals(first, second);
        }
    }

    @Test
    void fromCollectionEmptyHasNoElements() throws Exception {
        try (CloseableIterable<String> iterable =
                CloseableIterable.fromCollection(new ArrayList<String>())) {
            try (CloseableIterator<String> it = iterable.iterator()) {
                assertFalse(it.hasNext());
            }
        }
    }

    @Test
    void fromCollectionIsLiveViewNotCopy() throws Exception {
        // Unlike inMemoryIterable, fromCollection does not copy: it iterates the live backing
        // collection, so elements added before a fresh iterator() call are observed.
        List<Integer> backing = new ArrayList<>(Arrays.asList(1, 2));
        try (CloseableIterable<Integer> iterable = CloseableIterable.fromCollection(backing)) {
            backing.add(3);
            List<Integer> out = new ArrayList<>();
            iterable.forEach(out::add);
            assertEquals(Arrays.asList(1, 2, 3), out);
        }
    }
}
