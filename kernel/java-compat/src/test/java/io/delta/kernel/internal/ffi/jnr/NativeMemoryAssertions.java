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

import java.util.OptionalInt;

import io.delta.kernel.nativeapi.NativeMemoryStats;
import io.delta.unified_kernel.internal.ffi.MultithreadedExecutorConfig;

import org.junit.jupiter.api.function.Executable;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Assertions for measuring native-memory ownership in isolated workload tests. */
final class NativeMemoryAssertions {

    private static final int MEASURED_REPETITIONS = 3;

    private NativeMemoryAssertions() {}

    /** Bound native thread counts without changing ordinary functional-test executor defaults. */
    static JnrDefaultEngine newMemoryTestEngine() {
        return new JnrDefaultEngine(new MultithreadedExecutorConfig(
            OptionalInt.of(1), OptionalInt.of(1)));
    }

    /**
     * Verifies that measured executions raise the native-memory peak and restore the post-warmup
     * live-byte baseline.
     *
     * <p>The action is warmed once before measurement. Each measured execution must perform
     * tracked native allocation. Callers must run in an isolated JVM on a synchronous test thread
     * because the allocator counters are process-global. The action must close every native
     * resource it creates before returning.
     *
     * <p>Ownership workloads use {@link #newMemoryTestEngine()} to configure one Tokio worker
     * and one blocking worker per engine. Serial workloads must own at most one live runtime at
     * a time. This bounds parking_lot's live native thread count below its initial hash-table
     * capacity, so permanent process-global table growth cannot masquerade as an ownership leak.
     * Normal functional tests retain the native default executor.
     *
     * @param name workload name included in assertion failures
     * @param action synchronous workload to warm and execute
     *     {@value #MEASURED_REPETITIONS} measured times
     * @throws Throwable if the workload fails
     */
    static void assertNoNativeMemoryLeak(String name, Executable action) throws Throwable {
        assertTrue(
            NativeMemoryStats.trackingEnabled(),
            "native allocator tracking must be enabled for " + name);

        action.execute();
        long baselineBytes = NativeMemoryStats.currentBytes();
        for (int i = 0; i < MEASURED_REPETITIONS; i++) {
            NativeMemoryStats.resetPeak();
            Throwable primary = null;
            try {
                action.execute();
            } catch (Throwable failure) {
                primary = failure;
                throw failure;
            } finally {
                try {
                    assertEquals(
                        baselineBytes,
                        NativeMemoryStats.currentBytes(),
                        name + " must restore the exact live-byte baseline in repetition " + i);
                    assertTrue(
                        NativeMemoryStats.peakBytes() > baselineBytes,
                        name + " must increase peak native memory above the live-byte baseline");
                } catch (Throwable assertion) {
                    if (primary == null) {
                        throw assertion;
                    }
                    if (primary != assertion) {
                        primary.addSuppressed(assertion);
                    }
                }
            }
        }
    }
}
