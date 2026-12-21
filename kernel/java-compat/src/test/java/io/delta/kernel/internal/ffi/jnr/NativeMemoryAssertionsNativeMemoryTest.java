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

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;

import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.unified_kernel.internal.ffi.ErrorCallback;
import io.delta.unified_kernel.internal.ffi.KernelErrors;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableFfiEngineBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.unified_kernel.internal.ffi.bindings.ScopedPointer;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.nativeapi.NativeMemoryStats;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import jnr.ffi.Pointer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Negative controls for the isolated workload helper, not a general per-test leak checker. */
@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class NativeMemoryAssertionsNativeMemoryTest {

    private static final String TABLE_PATH = TestResourceUtil.getResourcePath(
        NativeMemoryAssertionsNativeMemoryTest.class, "/basic_append/delta");

    @Test
    void successfulWorkloadWithRetainedAllocationFails() {
        verifyRetainedAllocation(false);
    }

    @Test
    void throwingWorkloadWithRetainedAllocationPreservesFailureAndReportsLeak() {
        verifyRetainedAllocation(true);
    }

    private static void verifyRetainedAllocation(boolean throwing) {
        // Prime native bindings before checking negative-control cleanup.
        JnrEnv.lib();
        long baseline = NativeMemoryStats.currentBytes();
        AtomicInteger executions = new AtomicInteger();
        AtomicReference<Pointer> retained = new AtomicReference<>();
        IllegalStateException primary = new IllegalStateException("injected workload failure");
        try {
            Class<? extends Throwable> expected =
                throwing ? IllegalStateException.class : AssertionError.class;
            Throwable failure = assertThrows(expected, () ->
                NativeMemoryAssertions.assertNoNativeMemoryLeak("retained builder control", () -> {
                    Pointer builder = newBuilder();
                    if (executions.getAndIncrement() == 0) {
                        JnrEnv.lib().free_engine_builder(builder);
                        return;
                    }
                    retained.set(builder);
                    if (throwing) {
                        throw primary;
                    }
                }));
            assertEquals(2, executions.get(), "must reject the first measured repetition");
            if (throwing) {
                assertSame(primary, failure);
                assertEquals(1, failure.getSuppressed().length);
                failure = failure.getSuppressed()[0];
            }
            assertTrue(failure instanceof AssertionError);
            assertTrue(failure.getMessage().contains("exact live-byte baseline"));
        } finally {
            Pointer builder = retained.get();
            if (builder != null) {
                JnrEnv.lib().free_engine_builder(builder);
            }
            assertEquals(baseline, NativeMemoryStats.currentBytes());
        }
    }

    @Test
    void throwingWorkloadWithoutLeakPreservesFailureWithoutSuppressedAssertion() {
        AtomicInteger executions = new AtomicInteger();
        IllegalStateException primary = new IllegalStateException("injected workload failure");
        Throwable failure = assertThrows(IllegalStateException.class, () ->
            NativeMemoryAssertions.assertNoNativeMemoryLeak("balanced throwing control", () -> {
                Pointer builder = newBuilder();
                try {
                    if (executions.getAndIncrement() > 0) {
                        throw primary;
                    }
                } finally {
                    JnrEnv.lib().free_engine_builder(builder);
                }
            }));
        assertSame(primary, failure);
        assertEquals(2, executions.get());
        assertEquals(0, failure.getSuppressed().length);
    }

    @Test
    void workloadWithoutTrackedAllocationsFailsPeakCheck() {
        AssertionError failure = assertThrows(AssertionError.class, () ->
            NativeMemoryAssertions.assertNoNativeMemoryLeak("empty control", () -> {}));
        assertTrue(failure.getMessage().contains("must increase peak native memory"));
    }

    @Test
    void closedEngineAndSnapshotRestoreBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("closed engine control", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH)) {
                assertEquals(1L, snapshot.getVersion());
            }
        });
    }

    @Test
    void unclosedEngineFailsExactBaselineCheck() throws Throwable {
        // Initialize the same workload without retaining any owner before the negative control.
        closedEngineAndSnapshotRestoreBaseline();
        long baseline = NativeMemoryStats.currentBytes();
        AtomicInteger executions = new AtomicInteger();
        AtomicReference<Engine> retained = new AtomicReference<>();
        try {
            AssertionError failure = assertThrows(AssertionError.class, () ->
                NativeMemoryAssertions.assertNoNativeMemoryLeak("retained engine control", () -> {
                    Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    try (Snapshot snapshot =
                             new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH)) {
                        assertEquals(1L, snapshot.getVersion());
                    } finally {
                        if (executions.getAndIncrement() == 0) {
                            engine.close();
                        } else {
                            retained.set(engine);
                        }
                    }
                }));
            assertEquals(2, executions.get(), "must reject the first unclosed engine");
            assertTrue(failure.getMessage().contains("exact live-byte baseline"));
        } finally {
            Engine engine = retained.get();
            if (engine != null) {
                engine.close();
            }
            assertEquals(baseline, NativeMemoryStats.currentBytes());
        }
    }

    private static Pointer newBuilder() {
        try (FfiScope callbacks = FfiScope.shared();
             FfiScope local = FfiScope.confined()) {
            ErrorCallback callback = new ErrorCallback(callbacks, JnrEnv.runtime());
            ScopedPointer path = local.allocUtf8(
                FileUris.toKernelUrl(TABLE_PATH, PathEncoding.DECODED_PATH));
            ExternResultHandleMutableFfiEngineBuilder result =
                new ExternResultHandleMutableFfiEngineBuilder(JnrEnv.runtime());
            JnrEnv.lib().kernel_get_engine_builder(
                path.pointer(), path.size(), callback.allocators(), result);
            return KernelErrors.unwrap("get_engine_builder", result, callback);
        }
    }
}
