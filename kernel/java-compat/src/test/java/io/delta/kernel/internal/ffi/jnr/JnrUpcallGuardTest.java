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

import io.delta.unified_kernel.internal.ffi.UpcallGuard;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.kernel.util.JnrOnly;

/** Tests {@link UpcallGuard}'s capture / rethrow semantics. */
@JnrOnly
class JnrUpcallGuardTest {

    @Test
    void rethrowIfPresent_isNoOpWhenNothingCaptured() {
        UpcallGuard guard = new UpcallGuard();
        assertDoesNotThrow(() -> guard.rethrowIfPresent("op"));
    }

    @Test
    void run_capturesRuntimeExceptionWithoutUnwinding() {
        UpcallGuard guard = new UpcallGuard();
        IllegalStateException expected = new IllegalStateException("boom");
        assertDoesNotThrow(() -> guard.run(() -> { throw expected; }));
        IllegalStateException actual = assertThrows(
            IllegalStateException.class,
            () -> guard.rethrowIfPresent("op"));
        assertSame(expected, actual,
            "rethrowIfPresent must re-surface the captured RuntimeException unchanged");
    }

    @Test
    void run_capturesErrorWithoutUnwinding() {
        UpcallGuard guard = new UpcallGuard();
        StackOverflowError expected = new StackOverflowError();
        assertDoesNotThrow(() -> guard.run(() -> { throw expected; }));
        StackOverflowError actual = assertThrows(
            StackOverflowError.class,
            () -> guard.rethrowIfPresent("op"));
        assertSame(expected, actual, "Errors must also surface unchanged");
    }

    @Test
    void run_firstExceptionWinsAgainstLaterException() {
        UpcallGuard guard = new UpcallGuard();
        IllegalStateException first = new IllegalStateException("first");
        IllegalArgumentException second = new IllegalArgumentException("second");
        guard.run(() -> { throw first; });
        guard.run(() -> { throw second; });
        IllegalStateException actual = assertThrows(
            IllegalStateException.class,
            () -> guard.rethrowIfPresent("op"));
        assertSame(first, actual, "later Exception must not displace an earlier Exception");
    }

    @Test
    void run_errorDisplacesPreviouslyCapturedException() {
        // Severity rule: Errors must surface even when a recoverable Exception
        // was captured first. A JVM-level failure (OOM, stack overflow) masked
        // by a routine IllegalStateException would corrupt the bridge state.
        UpcallGuard guard = new UpcallGuard();
        IllegalStateException ex = new IllegalStateException("recoverable");
        StackOverflowError err = new StackOverflowError("jvm-level");
        guard.run(() -> { throw ex; });
        guard.run(() -> { throw err; });
        StackOverflowError actual = assertThrows(
            StackOverflowError.class,
            () -> guard.rethrowIfPresent("op"));
        assertSame(err, actual, "Error must displace a previously-stored Exception");
    }

    @Test
    void run_exceptionDoesNotDisplacePreviouslyCapturedError() {
        UpcallGuard guard = new UpcallGuard();
        StackOverflowError err = new StackOverflowError("jvm-level");
        IllegalStateException ex = new IllegalStateException("recoverable");
        guard.run(() -> { throw err; });
        guard.run(() -> { throw ex; });
        StackOverflowError actual = assertThrows(
            StackOverflowError.class,
            () -> guard.rethrowIfPresent("op"));
        assertSame(err, actual, "Exception must not displace a previously-stored Error");
    }

    @Test
    void run_firstErrorWinsAgainstLaterError() {
        UpcallGuard guard = new UpcallGuard();
        StackOverflowError first = new StackOverflowError("first");
        OutOfMemoryError second = new OutOfMemoryError("second");
        guard.run(() -> { throw first; });
        guard.run(() -> { throw second; });
        StackOverflowError actual = assertThrows(
            StackOverflowError.class,
            () -> guard.rethrowIfPresent("op"));
        assertSame(first, actual, "later Error must not displace an earlier Error");
    }

    @Test
    void schemaConstructorExceptionSurfacesFromRealJnrUpcall() throws Exception {
        String tablePath = io.delta.kernel.util.TestResourceUtil.getResourcePath(
            getClass(), "/basic_append/delta");
        try (io.delta.kernel.engine.Engine engine =
                    io.delta.kernel.defaults.engine.DefaultEngine.create(tablePath);
             io.delta.kernel.Snapshot snapshot =
                    io.delta.kernel.TableManager.loadSnapshot(engine, tablePath);
             io.delta.kernel.nativeapi.Scan scan = visitorScan(snapshot.getScanBuilder().build())) {
            IllegalStateException expected = new IllegalStateException("schema callback failed");
            IllegalStateException actual = assertThrows(
                IllegalStateException.class,
                () -> scan.getLogicalSchema(new ThrowingSchemaConstructor(expected)));
            assertSame(expected, actual,
                "JNR schema upcall must surface the original callback exception");
        }
    }

    @Test
    void runWith_returnsSentinelOnThrow() {
        UpcallGuard guard = new UpcallGuard();
        int result = guard.runWith(() -> { throw new IllegalStateException("boom"); }, -1);
        assertEquals(-1, result, "runWith must return the sentinel when the body throws");
        assertThrows(IllegalStateException.class,
            () -> guard.rethrowIfPresent("op"));
    }

    @Test
    void runWith_returnsBodyValueWhenSuccessful() {
        UpcallGuard guard = new UpcallGuard();
        int result = guard.runWith(() -> 42, -1);
        assertEquals(42, result);
        assertDoesNotThrow(() -> guard.rethrowIfPresent("op"));
    }

    @Test
    void rethrowIfPresent_clearsCapturedSlot() {
        UpcallGuard guard = new UpcallGuard();
        guard.run(() -> { throw new IllegalStateException("once"); });
        assertThrows(IllegalStateException.class,
            () -> guard.rethrowIfPresent("op"));
        // Second call sees an empty slot.
        assertDoesNotThrow(() -> guard.rethrowIfPresent("op"));
    }

    @Test
    void rethrowIfPresent_wrapsCheckedExceptionInRuntimeException() {
        UpcallGuard guard = new UpcallGuard();
        // A checked exception can't normally escape Runnable, but Throwable
        // can land in the captured slot via runWith if a Supplier body throws
        // a sneaky-thrown checked. Cover the wrap path directly.
        Exception checked = new Exception("checked");
        guard.runWith(() -> { sneakyThrow(checked); return null; }, null);
        UpcallGuard.UpcallException wrapped = assertThrows(
            UpcallGuard.UpcallException.class,
            () -> guard.rethrowIfPresent("commit"));
        assertSame(checked, wrapped.getCause(),
            "checked exception must be the cause of the wrapping UpcallException");
    }

    @Test
    void close_isNoOpAndIdempotent() {
        UpcallGuard guard = new UpcallGuard();
        assertDoesNotThrow(guard::close);
        assertDoesNotThrow(guard::close);
    }

    @SuppressWarnings("unchecked")
    private static <E extends Throwable> void sneakyThrow(Throwable t) throws E {
        throw (E) t;
    }

    private static io.delta.kernel.nativeapi.Scan visitorScan(io.delta.kernel.Scan scan) {
        if (scan instanceof io.delta.kernel.internal.ScanImpl scanImpl) {
            return (io.delta.kernel.nativeapi.Scan) scanImpl.getDelegate();
        }
        return (io.delta.kernel.nativeapi.Scan) scan;
    }

    private record ThrowingSchemaConstructor(IllegalStateException toThrow)
            implements io.delta.kernel.visitor.schema.SchemaConstructor<Void, Void> {

        @Override
        public Void constructField(
                String name,
                io.delta.kernel.visitor.schema.DataType dataType,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructDecimal(
                String name,
                short precision,
                short scale,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructStruct(
                String name,
                java.util.List<Void> fields,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructArray(
                String name,
                Void elementTypeField,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructMap(
                String name,
                Void keyTypeField,
                Void valueField,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructGeometry(
                String name,
                String crs,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructGeography(
                String name,
                String crs,
                String algorithm,
                boolean isNullable,
                java.util.Map<String, Object> metadata) {
            throw toThrow;
        }

        @Override
        public Void constructSchema(java.util.List<Void> fields) {
            throw toThrow;
        }
    }
}
