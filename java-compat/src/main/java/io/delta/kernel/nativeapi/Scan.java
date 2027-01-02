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

import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;

import java.util.Optional;

import io.delta.kernel.proto.plan.PlanOuterClass.Plan;

import io.delta.kernel.visitor.schema.KernelSchemaConstructor;
import io.delta.kernel.visitor.schema.SchemaConstructor;
import io.delta.kernel.exceptions.APIException;

/**
 * Represents a scan over a Delta table snapshot.
 *
 * <p>Extends the drop-in wrapper {@link io.delta.kernel.Scan} so that any
 * {@code io.delta.kernel.nativeapi.Scan} produced by the FFI layer also satisfies the wrapper
 * interface (e.g. for downstream consumers importing {@code io.delta.kernel.Scan}
 * directly). The two FFI-only methods that have no counterpart on the wrapper --
 * {@link #scanTableRoot()} and the visitor-based {@link #getLogicalSchema} /
 * {@link #getPhysicalSchema} -- remain on this interface only.
 */
public interface Scan extends io.delta.kernel.Scan {
    /**
     * Get the table root URL for this scan.
     *
     * @return the table root URL as a String
     */
    String scanTableRoot();

    /**
     * Get the logical (i.e. output) schema of a scan, built via the supplied
     * {@link SchemaConstructor}.
     *
     * @return the schema constructed by {@code schemaConstructor}
     */
    <S, F> S getLogicalSchema(SchemaConstructor<S, F> schemaConstructor);

    /**
     * Get the logical (i.e. output) schema of a scan as a {@link StructType}.
     */
    default StructType getLogicalSchema() {
        return getLogicalSchema(KernelSchemaConstructor.INSTANCE);
    }

    /**
     * Get the physical read schema -- the schema an engine should read from parquet files
     * for this scan -- built via the supplied {@link SchemaConstructor}.
     *
     * @return the schema constructed by {@code schemaConstructor}
     */
    <S, F> S getPhysicalSchema(SchemaConstructor<S, F> schemaConstructor);

    /**
     * Get the physical read schema as a {@link StructType}.
     */
    default StructType getPhysicalSchema() {
        return getPhysicalSchema(KernelSchemaConstructor.INSTANCE);
    }

    /**
     * Returns a closeable iterator over the files to scan. The returned iterator
     * <strong>must</strong> be closed after use to release native resources. Use
     * try-with-resources:
     * <pre>{@code
     * try (CloseableIterator<ScanFileRow> iter = scan.getScanFileIter(engine)) {
     *     while (iter.hasNext()) { ... }
     * }
     * }</pre>
     *
     * @param engine the engine to use for reading scan metadata
     * @return a closeable iterator over scan file rows
     * @throws io.delta.kernel.exceptions.KernelException if the native kernel reports a
     *     failure during initialization; the returned iterator may also throw this during iteration
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws APIException if this {@code Scan} or {@code Engine} has been closed, or
     *     if the adapter layer fails (typically surfaced from an
     *     {@link IllegalStateException} on the underlying Arena)
     */
    CloseableIterator<ScanFileRow> getScanFileIter(Engine engine);

    /**
     * Returns a closeable iterator over batches of scan file metadata. Each batch is a
     * {@link FilteredColumnarBatch} containing a {@link io.delta.kernel.data.ColumnarBatch}
     * with scan file rows in shape {@code {add, tableRoot}} and an optional per-row
     * selection vector.
     *
     * <p>This is the batch-mode alternative to {@link #getScanFileIter}, returning
     * columnar data instead of per-row {@link ScanFileRow} objects. The returned
     * iterator <strong>must</strong> be closed after use to release native resources
     * (scan metadata iterator, batch containers, and per-batch Arrow buffer allocators).
     *
     * <p>When a selection vector is present, callers must process only rows where it is
     * {@code true}. Rows where the selection vector is {@code false} are not valid scan-file rows.
     *
     * <p>Batch data and vectors are valid only until the iterator advances to the next batch or
     * the iterator is closed.
     *
     * <p>Use try-with-resources:
     * <pre>{@code
     * try (CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
     *     while (iter.hasNext()) { ... }
     * }
     * }</pre>
     *
     * @apiNote {@code add.dataChange} is the value stored on the add action that log replay
     * read for the file, from a commit or a checkpoint. Checkpoint writers may rewrite it
     * (Delta Spark checkpoints store {@code false} for every add), so it is not a stable
     * per-file property and must not drive Change Data Feed, streaming, or append-only
     * decisions, which need per-commit actions. Non-add rows (where {@code add} is null)
     * report {@code null}.
     *
     * @param engine the engine to use for reading scan metadata
     * @return a closeable iterator over filtered columnar batches
     * @throws io.delta.kernel.exceptions.KernelException if the native kernel reports a
     *     failure during initialization; the returned iterator may also throw this during iteration
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws APIException if this {@code Scan} or {@code Engine} has been closed, or
     *     if the adapter layer fails (typically surfaced from an
     *     {@link IllegalStateException} on the underlying Arena)
     */
    CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine);


    /**
     * Returns the residual predicate that callers must still apply at row level after reading
     * data from scan files, or {@link Optional#empty()} if no filter was pushed or the pushed
     * filter was fully satisfied by partition pruning (in which case no row-level work remains).
     *
     * <p>The partition portion of the pushed predicate is dropped because the Rust kernel
     * guarantees all returned scan files already satisfy partition predicates exactly. Only
     * the data-column portion is returned.
     *
     * @return the residual data-column predicate, or empty if there is nothing left to apply
     */
    Optional<Predicate> getRemainingFilter();

    /**
     * Build the declarative metadata-scan {@link Plan} for this scan.
     *
     * <p>Returns {@link Optional#empty()} when the scan statically skips all files.
     *
     * @param engine engine used to build the plan.
     * @return the scan plan, or empty when all files are statically skipped.
     */
    Optional<Plan> getScanPlan(Engine engine);

    /**
     * Get the scan state associated with the current scan. This state is common across all files in
     * the scan to be read.
     *
     * @param engine {@link Engine} instance to use in Delta Kernel.
     * @return Scan state in {@link Row} format.
     */
    Row getScanState(Engine engine);
}
