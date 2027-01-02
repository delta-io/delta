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

package io.delta.kernel.nativeapi;

/**
 * Read the Rust kernel's native-heap usage counters.
 *
 * <p><b>PROCESS-GLOBAL scope.</b> These counters are maintained by a tracking
 * global allocator inside the kernel library (the FFI crate's
 * {@code alloc-tracking} feature). The kernel {@code .so} is {@code dlopen}'d
 * exactly once per JVM, so a single set of Rust statics backs every engine,
 * snapshot, scan, and transaction in the process. Consequently:
 *
 * <ul>
 *   <li>The figures are <b>not</b> scoped to an engine, table, or operation --
 *       they aggregate every kernel allocation live anywhere in the JVM.</li>
 *   <li>{@link #peakBytes()} is a process-wide high-water mark since the library
 *       was loaded (or the last {@link #resetPeak()}), not a per-operation
 *       peak.</li>
 *   <li>{@link #resetPeak()} mutates that shared counter. Under concurrent
 *       kernel work it is <b>not</b> a reliable per-task baseline unless the
 *       caller serializes the reset against the work it intends to measure.</li>
 * </ul>
 *
 * <p><b>What is counted.</b> Only Rust allocations routed through the global
 * allocator, measured by requested layout size. This
 * excludes C-library / {@code mmap} allocations and allocator bookkeeping
 * overhead, so the figures are a lower bound on the process's native RSS. They
 * also do not include JVM heap or JNR/Arrow off-heap buffers the engine
 * allocates on the Java side.
 *
 * <p><b>Availability.</b> The underlying getters exist in the kernel ABI
 * regardless of build flags, but they only carry a signal when the loaded
 * library was built with {@code alloc-tracking}. When it was not,
 * {@link #trackingEnabled()} returns {@code false} and every byte count returns
 * {@code 0}. Callers should probe {@link #trackingEnabled()} before attributing
 * meaning to a {@code 0}.
 *
 * <p>All methods force the kernel library to load on first use (like any other
 * FFI call) and are safe to call concurrently.
 */
public final class NativeMemoryStats {

    private NativeMemoryStats() {}

    /**
     * Whether the loaded kernel library was compiled with the tracking global
     * allocator. When {@code false}, the byte-count getters return {@code 0}
     * and carry no signal.
     *
     * @return {@code true} iff native-memory tracking is compiled in
     */
    public static boolean trackingEnabled() {
        return io.delta.unified_kernel.NativeMemoryStats.trackingEnabled();
    }

    /**
     * Peak native bytes ever simultaneously live since the kernel library was
     * loaded, or since the last {@link #resetPeak()}.
     *
     * <p>PROCESS-WIDE high-water mark (see the class-level scope note): shared
     * across all kernel work in the JVM, never per-engine or per-operation.
     *
     * @return the process-wide peak in bytes, or {@code 0} if tracking is not
     *     compiled in
     */
    public static long peakBytes() {
        return io.delta.unified_kernel.NativeMemoryStats.peakBytes();
    }

    /**
     * Native bytes currently live (allocated but not yet freed).
     *
     * <p>PROCESS-WIDE (see the class-level scope note).
     *
     * @return the process-wide live byte count, or {@code 0} if tracking is not
     *     compiled in
     */
    public static long currentBytes() {
        return io.delta.unified_kernel.NativeMemoryStats.currentBytes();
    }

    /**
     * Reset the peak to the current live total and return the peak that was
     * cleared.
     *
     * <p>PROCESS-GLOBAL side effect: this clears the counter shared by every
     * concurrent kernel operation in the JVM. It is only a meaningful per-task
     * baseline if the caller serializes the reset against the work it measures
     * (see the class-level scope note).
     *
     * @return the process-wide peak that was cleared, or {@code 0} if tracking
     *     is not compiled in
     */
    public static long resetPeak() {
        return io.delta.unified_kernel.NativeMemoryStats.resetPeak();
    }
}
