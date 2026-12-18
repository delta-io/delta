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

package io.delta.kernel;

import io.delta.kernel.internal.jvm.data.ColumnVectorAdapter;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;

import java.util.Optional;

import io.delta.kernel.proto.plan.PlanOuterClass.Plan;

/**
 * Drop-in wrapper interface mirroring {@code io.delta.kernel.Scan}.
 *
 * <p>Represents a scan of a Delta table snapshot. Obtain an instance via
 * {@link ScanBuilder#build()}, configured from {@link Snapshot#getScanBuilder()}.
 *
 * <p>The primary read entry point is {@link #getScanFiles(Engine)}, which streams
 * scan-file metadata as Arrow-backed {@link FilteredColumnarBatch}es with the
 * row shape {@code {add, tableRoot}}, where {@code add} carries
 * {@code path, partitionValues, size, modificationTime, dataChange, deletionVector, tags}.
 *
 * <p>The native implementation lives in {@code io.delta.kernel.internal.ffi.jnr.JnrScan}
 * (produced by {@code io.delta.kernel.internal.ffi.jnr.JnrScanBuilder#build()}),
 * FFI-backed by the Rust kernel via the {@code scan_metadata_next_arrow} symbol and the
 * Arrow C Data Interface bridge (see {@code KernelCompatScanFilesIter}).
 */
public interface Scan extends AutoCloseable {

    /**
     * Get an iterator of scan-file metadata batches.
     *
     * <p>Each batch is a {@link FilteredColumnarBatch} containing rows with the
     * {@code {add, tableRoot}} shape described in this interface's class javadoc.
     * When a selection vector is present, callers must process only rows where it
     * is {@code true}.
     *
     * <p>The returned iterator <strong>must</strong> be closed after use to release
     * the native scan-metadata iterator and per-batch Arrow allocators. Use
     * try-with-resources:
     *
     * <pre>{@code
     * try (CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
     *     while (iter.hasNext()) { ... }
     * }
     * }</pre>
     *
     * @apiNote {@code add.dataChange} is the value stored on the add action that log replay
     * read, which checkpoint writers may rewrite. It is not a stable per-file property and
     * must not drive Change Data Feed, streaming, or append-only decisions.
     *
     * @param engine engine used to read scan metadata.
     * @return a closeable iterator over filtered columnar batches.
     */
    CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine);

    /**
     * Get a {@link Row} carrying the scan-state metadata produced by the kernel for this
     * scan. Implementations decide which fields are populated; the native backend
     * fabricates a minimal Row that only carries the table-root, while the JVM backend
     * forwards a real shaded {@code ScanStateRow}. Callers should restrict themselves
     * to fields documented as supported by the active backend; consult
     * {@link io.delta.kernel.internal.data.ScanStateRow} for the wrapper-side accessors.
     *
     * @param engine engine used to materialize scan state.
     * @return a wrapper {@link Row} containing scan-state fields.
     */
    Row getScanState(Engine engine);

    /**
     * Returns the residual predicate that callers must still apply at row level after reading
     * data from scan files, or empty if no filter was pushed or the pushed filter was fully
     * satisfied by partition pruning.
     *
     * <p>The default returns empty and is used by stub/anonymous {@link Scan} implementations
     * that do not override this method. The native {@code JnrScan} provides the real
     * implementation via {@code PartitionUtils.splitDataPredicate}.
     */
    default Optional<Predicate> getRemainingFilter() {
        return Optional.empty();
    }

    /**
     * Build the declarative metadata-scan {@link Plan} for this scan.
     *
     * Native-only: the JVM backend has no plan API, so the default throws.
     *
     * Returns {@link Optional#empty()} when the scan statically skips all files (the kernel
     * produces no plan).
     */
    default Optional<Plan> getScanPlan(Engine engine) {
        throw new UnsupportedOperationException(
            "getScanPlan is only supported on the native (JNR) backend");
    }

    /**
     * Release the native scan handle. Calling {@code close()} twice is a safe no-op.
     */
    @Override
    void close();

    /**
     * Static helper that takes raw Parquet data and applies kernel-internal physical
     * transforms (deletion vectors, row tracking, column-mapping schema reordering) to
     * produce a {@link FilteredColumnarBatch} stream usable by consumers.
     *
     * <p>Pure delegation to {@code kerneljvm.io.delta.kernel.Scan.transformPhysicalData}.
     * Requires the JVM kernel backend to be active because the Engine arg has to be
     * unwrappable to a {@code kerneljvm} engine; on the native backend this throws
     * {@link IllegalArgumentException}.
     *
     * <p>Declares {@code throws IOException}; callers must handle it.
     */
    static CloseableIterator<FilteredColumnarBatch> transformPhysicalData(
            Engine engine,
            Row scanState,
            Row scanFile,
            CloseableIterator<ColumnarBatch> physicalDataIter) throws java.io.IOException {
        kerneljvm.io.delta.kernel.engine.Engine kjvmEngine = unwrapToKerneljvmEngine(engine);
        kerneljvm.io.delta.kernel.utils.CloseableIterator<
                kerneljvm.io.delta.kernel.data.ColumnarBatch> kjvmInput =
            new kerneljvm.io.delta.kernel.utils.CloseableIterator<
                    kerneljvm.io.delta.kernel.data.ColumnarBatch>() {
                @Override public boolean hasNext() { return physicalDataIter.hasNext(); }
                @Override public kerneljvm.io.delta.kernel.data.ColumnarBatch next() {
                    return ColumnarBatchAdapter.unwrap(physicalDataIter.next());
                }
                @Override public void close() throws java.io.IOException {
                    physicalDataIter.close();
                }
            };
        return CloseableIteratorAdapter.wrap(
            kerneljvm.io.delta.kernel.Scan.transformPhysicalData(
                kjvmEngine,
                RowAdapter.unwrap(scanState),
                RowAdapter.unwrap(scanFile),
                kjvmInput))
            .map(Scan::wrapShadedFilteredBatch);
    }

    /**
     * Wrap a kerneljvm {@link kerneljvm.io.delta.kernel.data.FilteredColumnarBatch} into the
     * wrapper {@link FilteredColumnarBatch}, preserving both the underlying data batch and
     * the optional selection vector that marks deletion-vector-deleted rows.
     *
     * <p>Package-private so the selection-vector wrap regression test can exercise this closure
     * directly; see {@code ScanTransformPhysicalDataTest}.
     */
    static FilteredColumnarBatch wrapShadedFilteredBatch(
            kerneljvm.io.delta.kernel.data.FilteredColumnarBatch shaded) {
        return new FilteredColumnarBatch(
            ColumnarBatchAdapter.wrap(shaded.getData()),
            shaded.getSelectionVector().map(ColumnVectorAdapter::wrap));
    }

    /**
     * Reflective unwrap to the JVM-backend's {@code kerneljvm} engine via
     * {@code JvmEngineDelegateAccess.require}. Avoids a hard dependency on
     * {@code io.delta.kernel.internal.jvm.*} from this dropin source. Requires the JVM kernel
     * backend: an FFI-backed engine makes {@code require} throw
     * {@link IllegalArgumentException}. Used by {@link #transformPhysicalData} and by the
     * kerneljvm-backed reconstruction path ({@code ScanImpl}/{@code LogReplay}).
     *
     * <p>Effective visibility is module-internal: not part of the public wrapper API surface.
     */
    static kerneljvm.io.delta.kernel.engine.Engine unwrapToKerneljvmEngine(
            Engine engine) {
        try {
            Class<?> accessClass = Class.forName("io.delta.kernel.internal.jvm.JvmEngineDelegateAccess");
            return (kerneljvm.io.delta.kernel.engine.Engine)
                accessClass.getMethod("require", Engine.class).invoke(null, engine);
        } catch (java.lang.reflect.InvocationTargetException e) {
            Throwable cause = e.getCause();
            if (cause instanceof RuntimeException) throw (RuntimeException) cause;
            if (cause instanceof Error) throw (Error) cause;
            throw new RuntimeException(cause);
        } catch (ReflectiveOperationException e) {
            throw new IllegalStateException(
                "JVM kernel backend required, but "
                    + "io.delta.kernel.internal.jvm.JvmEngineDelegateAccess is not on the classpath.",
                e);
        }
    }
}
