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

import java.util.List;

import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.unified_kernel.StatsOptions;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.internal.ffi.KernelErrors;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;
import io.delta.unified_kernel.internal.ffi.ScanBuilderFFI;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveScanBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.FfiStatsOptions_Tag;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.Snapshot;
import io.delta.kernel.exceptions.KernelException;
import jnr.ffi.Pointer;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Rust-allocation regression tests for scan options and builder ownership transfer. */
@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class JnrScanOptionsNativeMemoryTest {

    private static final String TABLE_PATH = TestResourceUtil.getResourcePath(
        JnrScanOptionsNativeMemoryTest.class, "/extra-struct-stats");

    private static final List<List<String>> COLUMNS = List.of(
        List.of("cs_net_profit"), List.of("nested", "amount"), List.of("profit_\u03c0"));

    @ParameterizedTest(name = "extraIndexed={0}")
    @ValueSource(booleans = {false, true})
    void successfulStatsReplacementRestoresNativeMemoryBaseline(boolean extraIndexed)
            throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("stats replacement " + extraIndexed, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH);
                    ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder()) {
                builder.withStats(options(extraIndexed))
                    .withStats(StatsOptions.none())
                    .withStats(options(extraIndexed));
                try (Scan scan = builder.build()) {
                    assertThrows(IllegalStateException.class,
                        () -> builder.withStats(StatsOptions.none()));
                }
            }
        });
    }

    @ParameterizedTest(name = "extraIndexed={0}")
    @ValueSource(booleans = {false, true})
    void abandonedStatsSelectionRestoresNativeMemoryBaseline(boolean extraIndexed)
            throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("abandoned stats " + extraIndexed, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH);
                    ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder()) {
                builder.withStats(options(extraIndexed));
            }
        });
    }

    @ParameterizedTest(name = "emptyPath={0}")
    @ValueSource(booleans = {false, true})
    void failedStatsBuildRestoresNativeMemoryBaseline(boolean emptyPath) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("failed stats build " + emptyPath, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH);
                    ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder()) {
                List<String> invalid = emptyPath ? List.of() : List.of("missing");
                builder.withStats(StatsOptions.structColumns(List.of(invalid)));
                assertThrows(KernelException.class, builder::build);
                assertThrows(IllegalStateException.class,
                    () -> builder.withStats(StatsOptions.allStruct()));
                assertDoesNotThrow(builder::close);
            }
        });
    }

    @ParameterizedTest(name = "extraIndexed={0}")
    @ValueSource(booleans = {false, true})
    void rejectedStatsSliceRestoresNativeMemoryBaseline(boolean extraIndexed) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "rejected stats slice " + extraIndexed,
            () -> {
                try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                        Snapshot snapshot =
                            new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH);
                        OwnedHandle<Pointer> builder = OwnedHandle.acquire(
                            ((JnrSnapshot) snapshot).withNativeHandle(
                                ScanBuilderFFI::createBuilder),
                            JnrEnv.lib()::free_scan_builder, "test stats builder")) {
                    int tag = extraIndexed
                        ? FfiStatsOptions_Tag.FfiStatsOptionsAllStructWithExtraIndexed
                        : FfiStatsOptions_Tag.FfiStatsOptionsStructColumns;
                    var result = new ExternResultHandleExclusiveScanBuilder(JnrEnv.runtime());
                    // Public options cannot express an invalid slice. Exercise the ABI directly.
                    RustKernelException failure = assertThrows(RustKernelException.class,
                        () -> engine.withHandle(engineHandle -> {
                            builder.replace(pointer -> {
                                JnrEnv.lib().kernel_scan_builder_with_stats(
                                    pointer, engineHandle, tag, null, 1, result);
                                return result;
                            }, raw -> KernelErrors.unwrapEngineHandleResult(
                                "withStats", engine.unifiedEngine(), raw));
                            return null;
                        }));
                    assertEquals("withStats", failure.op());
                    assertEquals(KernelError.GenericError, failure.kind());
                    assertFalse(builder.ownsPointer());
                    assertThrows(IllegalStateException.class,
                        () -> builder.borrow(pointer -> pointer));
                    assertDoesNotThrow(builder::close);
                }
            });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectedCorrelationIdConsumesBuilderWithoutLeak(boolean invalidUtf8) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("scan correlation ID", () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH);
                 FfiScope scope = FfiScope.confined();
                 OwnedHandle<Pointer> builder = OwnedHandle.acquire(
                     ((JnrSnapshot) snapshot).withNativeHandle(ScanBuilderFFI::createBuilder),
                     JnrEnv.lib()::free_scan_builder, "test correlation scan builder")) {
                var bytes = scope.allocBytes(new byte[] {(byte) 0xff});
                var result = new ExternResultHandleExclusiveScanBuilder(JnrEnv.runtime());
                RustKernelException failure = assertThrows(RustKernelException.class,
                    () -> engine.withHandle(engineHandle -> {
                        builder.replace(pointer -> {
                            JnrEnv.lib().kernel_scan_builder_with_correlation_id(
                                pointer, engineHandle, invalidUtf8 ? bytes.pointer() : null,
                                1, result);
                            return result;
                        }, raw -> KernelErrors.unwrapEngineHandleResult(
                            "scan_builder_with_correlation_id", engine.unifiedEngine(), raw));
                        return null;
                    }));
                assertEquals(invalidUtf8 ? KernelError.Utf8Error : KernelError.GenericError,
                    failure.kind());
                assertFalse(builder.ownsPointer());
                assertThrows(IllegalStateException.class, () -> builder.borrow(pointer -> pointer));
                assertDoesNotThrow(builder::close);
            }
        });
    }

    private static StatsOptions options(boolean extraIndexed) {
        return extraIndexed ? StatsOptions.allStructWithExtraIndexed(COLUMNS)
            : StatsOptions.structColumns(COLUMNS);
    }
}
