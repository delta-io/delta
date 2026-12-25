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

package io.delta.kernel.internal.lang;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class LazyTest {

    @Test
    void supplierInvokedOnceAndResultMemoized() {
        AtomicInteger calls = new AtomicInteger(0);
        Object sentinel = new Object();
        Lazy<Object> lazy = new Lazy<>(() -> {
            calls.incrementAndGet();
            return sentinel;
        });
        assertFalse(lazy.isPresent());

        Object first = lazy.get();
        Object second = lazy.get();

        assertSame(sentinel, first);
        assertSame(first, second);
        assertEquals(1, calls.get());
        assertTrue(lazy.isPresent());
    }

    @Test
    void fromJavaKernelNullReturnsNull() {
        assertNull(Lazy.fromJavaKernel(null));
    }

    @Test
    void roundTripsThroughJavaKernelBoundary() {
        kerneljvm.io.delta.kernel.internal.lang.Lazy<String> shaded =
                new kerneljvm.io.delta.kernel.internal.lang.Lazy<>(() -> "hello");
        Lazy<String> wrapped = Lazy.fromJavaKernel(shaded);
        // toJavaKernel() produces a fresh kerneljvm.Lazy backed by this::get, so it is a
        // distinct instance from the original -- assert value equivalence, not identity.
        assertEquals("hello", wrapped.get());
        assertEquals("hello", wrapped.toJavaKernel().get());
    }
}
