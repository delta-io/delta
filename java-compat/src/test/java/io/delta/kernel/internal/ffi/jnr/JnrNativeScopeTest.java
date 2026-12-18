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

import io.delta.kernel.util.JnrOnly;

import jnr.ffi.Runtime;

import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.unified_kernel.internal.ffi.bindings.ScopedPointer;

import org.junit.jupiter.api.Test;

import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests {@link FfiScope}'s safety properties: spatial + temporal bounds,
 * thread confinement, idempotent close, primitive round-trip, and the UTF-8
 * convenience helper. The leak-detection branch (Cleaner) is exercised but not
 * asserted here -- GC timing is not deterministic and verifying the warning
 * log requires a separate slow integration test.
 *
 * <p>Uses {@code Runtime.getSystemRuntime()} rather than {@code JnrEnv.runtime()}
 * so the test does not require {@code libdelta_kernel_ffi.so} to be loadable.
 */
@JnrOnly
class JnrNativeScopeTest {

    private static final Runtime RUNTIME = Runtime.getSystemRuntime();

    // === Lifecycle ==========================================================

    @Test
    void newScope_isOpen() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            assertTrue(scope.isOpen());
        }
    }

    @Test
    void close_marksClosed() {
        FfiScope scope = FfiScope.confined(RUNTIME);
        scope.close();
        assertFalse(scope.isOpen());
    }

    @Test
    void close_isIdempotent() {
        FfiScope scope = FfiScope.confined(RUNTIME);
        scope.close();
        scope.close();  // must not throw
        assertFalse(scope.isOpen());
    }

    @Test
    void allocAfterClose_throws() {
        FfiScope scope = FfiScope.confined(RUNTIME);
        scope.close();
        assertThrows(IllegalStateException.class, () -> scope.alloc(8));
    }

    // === Allocation arg validation =========================================

    @Test
    void allocZero_rejected() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            assertThrows(IllegalArgumentException.class, () -> scope.alloc(0));
        }
    }

    @Test
    void allocNegative_rejected() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            assertThrows(IllegalArgumentException.class, () -> scope.alloc(-1));
        }
    }

    @Test
    void allocAbove2GB_rejected() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            // 1L + Integer.MAX_VALUE just exceeds the int cap.
            assertThrows(IllegalArgumentException.class,
                () -> scope.alloc((long) Integer.MAX_VALUE + 1L));
        }
    }

    // === Zero-init ==========================================================

    @Test
    void allocReturnsZeroInitialized() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(64);
            byte[] read = new byte[64];
            p.getBytes(0, read, 0, 64);
            for (int i = 0; i < 64; i++) {
                assertEquals((byte) 0, read[i],
                    "byte " + i + " was not zero-initialized");
            }
        }
    }

    // === Primitive round-trip ==============================================

    @Test
    void primitiveRoundTrip() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(32);
            p.putByte(0, (byte) 0x7f);
            p.putInt(4, 0xdeadbeef);
            p.putLong(8, 0xcafebabe_12345678L);
            p.putAddress(16, 0x1122334455667788L);
            assertEquals((byte) 0x7f, p.getByte(0));
            assertEquals(0xdeadbeef, p.getInt(4));
            assertEquals(0xcafebabe_12345678L, p.getLong(8));
            assertEquals(0x1122334455667788L, p.getAddress(16));
        }
    }

    @Test
    void byteArrayRoundTrip() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(16);
            byte[] src = {1, 2, 3, 4, 5, 6, 7, 8};
            p.putBytes(4, src, 0, src.length);
            byte[] dst = new byte[8];
            p.getBytes(4, dst, 0, 8);
            assertArrayEquals(src, dst);
        }
    }

    // === Spatial bounds =====================================================

    @Test
    void getBeyondSize_throws() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            assertThrows(IndexOutOfBoundsException.class, () -> p.getInt(5));   // 5+4=9 > 8
            assertThrows(IndexOutOfBoundsException.class, () -> p.getLong(1));  // 1+8=9 > 8
        }
    }

    @Test
    void putBeyondSize_throws() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            assertThrows(IndexOutOfBoundsException.class,
                () -> p.putInt(5, 0));
            assertThrows(IndexOutOfBoundsException.class,
                () -> p.putBytes(0, new byte[]{1, 2, 3, 4, 5, 6, 7, 8, 9}, 0, 9));
        }
    }

    @Test
    void negativeOffset_throws() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            assertThrows(IndexOutOfBoundsException.class, () -> p.getInt(-1));
            assertThrows(IndexOutOfBoundsException.class, () -> p.putByte(-1, (byte) 0));
        }
    }

    @Test
    void atExactSize_isInBounds() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            // offset+width == size must succeed; this is the upper boundary.
            p.putLong(0, 42L);
            assertEquals(42L, p.getLong(0));
        }
    }

    // === Temporal bounds ====================================================

    @Test
    void accessAfterClose_throws() {
        FfiScope scope = FfiScope.confined(RUNTIME);
        ScopedPointer p = scope.alloc(8);
        scope.close();
        assertThrows(IllegalStateException.class, () -> p.getLong(0));
        assertThrows(IllegalStateException.class, () -> p.putLong(0, 1L));
        assertThrows(IllegalStateException.class, p::address);
    }

    @Test
    void sizeReadableAfterClose() {
        // size() does not require an open scope -- it's a fixed property of
        // the allocation, useful for diagnostic logging that runs in close()
        // teardown paths.
        FfiScope scope = FfiScope.confined(RUNTIME);
        ScopedPointer p = scope.alloc(123);
        scope.close();
        assertEquals(123L, p.size());
    }

    // === Thread confinement vs shared =======================================

    @Test
    void confinedScope_rejectsAccessFromAnotherThread() throws Exception {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            AtomicReference<Throwable> caught = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    p.putLong(0, 1L);
                } catch (Throwable th) {
                    caught.set(th);
                }
            });
            t.start();
            t.join();
            assertTrue(caught.get() instanceof IllegalStateException,
                "confined scope must reject cross-thread access; got: " + caught.get());
        }
    }

    @Test
    void sharedScope_allowsAccessFromAnotherThread() throws Exception {
        try (FfiScope scope = FfiScope.shared(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            AtomicReference<Throwable> caught = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    p.putInt(0, 42);
                    assertEquals(42, p.getInt(0));
                } catch (Throwable th) {
                    caught.set(th);
                }
            });
            t.start();
            t.join();
            assertTrue(caught.get() == null,
                "shared scope must allow cross-thread access; got: " + caught.get());
        }
    }

    // === UTF-8 helper =======================================================

    @Test
    void allocUtf8_roundTrip() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.allocUtf8("/tmp/path/with spaces");
            assertEquals(21L, p.size());
            assertEquals("/tmp/path/with spaces", p.getUtf8(0, 21));
        }
    }

    @Test
    void allocUtf8_emptyString_rejected() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            assertThrows(IllegalArgumentException.class, () -> scope.allocUtf8(""));
        }
    }

    @Test
    void allocUtf8_unicode() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            String s = "table-é-中文";  // "table-e-acute-chinese"
            ScopedPointer p = scope.allocUtf8(s);
            assertEquals(s, p.getUtf8(0, (int) p.size()));
        }
    }

    @Test
    void allocUtf8_nullThrows() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            assertThrows(NullPointerException.class, () -> scope.allocUtf8(null));
        }
    }

    // === Empty-tolerant UTF-8 helper ========================================

    @Test
    void allocUtf8OrEmpty_emptyString_zeroLenNonNull() {
        // Empty string yields a non-null (ptr, 0) slice, not a throw.
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.allocUtf8OrEmpty("");
            assertEquals(0L, p.size());
            assertTrue(p.address() != 0L, "empty slice must be non-null");
            // size-0 slice rejects any read: offset 0, width 1 -> out of bounds.
            assertThrows(IndexOutOfBoundsException.class, () -> p.getByte(0));
        }
    }

    @Test
    void allocUtf8OrEmpty_roundTrip() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.allocUtf8OrEmpty("region=us-west-2");
            assertEquals(16L, p.size());
            assertEquals("region=us-west-2", p.getUtf8(0, (int) p.size()));
        }
    }

    @Test
    void allocUtf8OrEmpty_nullThrows() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            assertThrows(NullPointerException.class, () -> scope.allocUtf8OrEmpty(null));
        }
    }

    // === Confinement ========================================================

    @Test
    void crossThreadAlloc_throws() throws Exception {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            AtomicReference<Throwable> caught = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    scope.alloc(8);
                } catch (Throwable th) {
                    caught.set(th);
                }
            });
            t.start();
            t.join();
            assertNotNull(caught.get(), "alloc on non-owner thread should throw");
            assertTrue(caught.get() instanceof IllegalStateException,
                "expected IllegalStateException, got: " + caught.get().getClass());
        }
    }

    @Test
    void crossThreadAccess_throws() throws Exception {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            p.putLong(0, 42L);
            AtomicReference<Throwable> caught = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    p.getLong(0);
                } catch (Throwable th) {
                    caught.set(th);
                }
            });
            t.start();
            t.join();
            assertNotNull(caught.get());
            assertTrue(caught.get() instanceof IllegalStateException);
        }
    }

    @Test
    void crossThreadClose_throws() throws Exception {
        FfiScope scope = FfiScope.confined(RUNTIME);
        try {
            AtomicReference<Throwable> caught = new AtomicReference<>();
            Thread t = new Thread(() -> {
                try {
                    scope.close();
                } catch (Throwable th) {
                    caught.set(th);
                }
            });
            t.start();
            t.join();
            assertNotNull(caught.get());
            assertTrue(caught.get() instanceof IllegalStateException);
            // Scope is still open on the owner thread.
            assertTrue(scope.isOpen());
        } finally {
            scope.close();
        }
    }

    // === Concrete-type escape hatch (binding boundary) ======================

    @Test
    void scopedPointer_exposesRawJnrPointer() {
        try (FfiScope scope = FfiScope.confined(RUNTIME)) {
            ScopedPointer p = scope.alloc(8);
            assertNotNull(p.pointer());
            // Address consistency between raw pointer and abstract accessor.
            assertEquals(p.pointer().address(), p.address());
        }
    }

    @Test
    void scopedPointer_pointerThrowsAfterClose() {
        FfiScope scope = FfiScope.confined(RUNTIME);
        ScopedPointer p = scope.alloc(8);
        scope.close();
        assertThrows(IllegalStateException.class, p::pointer);
    }
}
