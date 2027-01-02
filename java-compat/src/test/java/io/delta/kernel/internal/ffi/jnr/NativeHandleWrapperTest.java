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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.unified_kernel.internal.ffi.OwnedHandle;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Tag;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

@Tag("jnr-only")
class NativeHandleWrapperTest {

    @Test
    void ownedUpdateTransactionFactoryFailureClosesHandle() {
        AtomicInteger frees = new AtomicInteger();
        OwnedHandle<Pointer> handle = testPointerHandle(frees);

        assertThrows(NullPointerException.class, () ->
            JnrTransaction.fromCommitterHandle(handle, null, null, null));

        assertEquals(1, frees.get());
        handle.close();
        assertEquals(1, frees.get());
    }

    private static OwnedHandle<Pointer> testPointerHandle(AtomicInteger frees) {
        Pointer pointer = Pointer.wrap(Runtime.getSystemRuntime(), 1L);
        return OwnedHandle.acquire(
            pointer, ignored -> frees.incrementAndGet(), "test pointer handle");
    }
}
