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

import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.data.ScanStateRow;
import io.delta.kernel.internal.util.PartitionUtils;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanFileRow;
import io.delta.kernel.visitor.schema.SchemaConstructor;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;

/**
 * JNR-FFI implementation of {@link io.delta.kernel.nativeapi.Scan}.
 *
 * <p>Owns a Unified Kernel scan delegate and borrows its retained engine. The scan does not close
 * that engine; callers must keep it open until the scan and every iterator returned by
 * {@link #getScanFiles} are closed.
 *
 * <p>Composition into the public {@link Scan} surface lives here:
 * {@link #getScanState} assembles the scan-state {@link Row} (Metadata + Protocol +
 * logical/physical schema + tableRoot) from the Unified Kernel scan, and
 * {@link #getScanFiles} adapts the raw flat {@code scan_row_schema} rows the
 * kernel emits into the {@code {add, tableRoot}} shape via
 * {@link KernelCompatScanFilesIter}.
 */
public final class JnrScan implements Scan {

    private final io.delta.unified_kernel.Scan delegate;

    /** Engine that materialized this scan and must outlive its native operations. */
    private final JnrEngine sourceEngine;

    /**
     * Wrapper-typed predicate captured by {@link JnrScanBuilder} at
     * {@code build()} time, for the residual data-column split returned by
     * {@link #getRemainingFilter}. Empty if no filter was pushed.
     */
    private final Optional<Predicate> pushedFilter;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    JnrScan(io.delta.unified_kernel.Scan delegate, JnrEngine sourceEngine,
            Optional<Predicate> pushedFilter) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.sourceEngine = Objects.requireNonNull(sourceEngine, "sourceEngine");
        this.pushedFilter = Objects.requireNonNull(pushedFilter, "pushedFilter");
    }

    // === io.delta.kernel.nativeapi.Scan ============================================

    io.delta.unified_kernel.Scan unifiedScan() { return delegate; }

    @Override
    public String scanTableRoot() {
        ensureOpen();
        return delegate.tableRoot();
    }

    @Override
    public <S, F> S getLogicalSchema(SchemaConstructor<S, F> sc) {
        ensureOpen();
        try {
            return SchemaConversions.construct(delegate.logicalSchema(), sc);
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public <S, F> S getPhysicalSchema(SchemaConstructor<S, F> sc) {
        ensureOpen();
        try {
            return SchemaConversions.construct(delegate.physicalSchema(), sc);
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public io.delta.kernel.nativeapi.CloseableIterator<ScanFileRow> getScanFileIter(Engine engine) {
        ensureOpen();
        // Callers get batch-mode access via Scan.getScanFiles(engine).
        // TODO: Wire a row-by-row scan-file FFI symbol for JNR.
        throw new UnsupportedOperationException(
            "JNR does not yet support row-by-row scan-file iteration; "
                + "use Scan.getScanFiles(engine) for batch-mode access.");
    }

    /**
     * Returns a scan-files iterator with rows shaped {@code {add, tableRoot}}.
     * The kernel yields the raw flat {@code scan_row_schema};
     * {@link KernelCompatScanFilesIter} centralizes the remap.
     *
     * <p>Returns the native API iterator subtype, which is also assignable to the
     * Kernel iterator interface. {@code close()} converts checked close failures to the
     * native API's unchecked exception form.
     *
     * <p>If {@link KernelCompatScanFilesIter}'s constructor fails (e.g.
     * schema validation rejects an unexpected raw shape), the raw iterator is
     * closed before the exception escapes -- the kernel iter handle would
     * otherwise leak.
     */
    @Override
    public io.delta.kernel.nativeapi.CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
        ensureOpen();
        // sourceEngine.isClosed() catches the "user closed the engine before
        // calling getScanFiles" footgun -- the engine close already freed the
        // kernel handle this scan calls into.
        if (sourceEngine.isClosed()) {
            throw new IllegalStateException(
                "Scan.getScanFiles() called after the engine was closed. "
                    + "Either keep the engine open until after the scan iterator drains, "
                    + "or open a fresh scan against a live engine.");
        }
        String tableRoot = scanTableRoot();
        CloseableIterator<FilteredColumnarBatch> rawIter;
        try {
            rawIter = new JnrScanFileBatchIter(delegate.scanMetadata());
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
        CloseableIterator<FilteredColumnarBatch> compat;
        try {
            compat = new KernelCompatScanFilesIter(rawIter, tableRoot);
        } catch (Throwable t) {
            DelegateCleanup.closeSuppressing(rawIter, t);
            throw t;
        }
        return new io.delta.kernel.nativeapi.CloseableIterator<FilteredColumnarBatch>() {
            @Override public boolean hasNext() { return compat.hasNext(); }
            @Override public FilteredColumnarBatch next() { return compat.next(); }
            @Override public void close() {
                try {
                    compat.close();
                } catch (java.io.IOException e) {
                    throw new io.delta.kernel.exceptions.APIException(e.getMessage(), e);
                }
            }
        };
    }

    /**
     * Build the declarative metadata-scan {@link Plan} for this scan.
     */
    @Override
    public Optional<Plan> getScanPlan(Engine engine) {
        ensureOpen();
        try {
            return delegate.declarativeMetadataPlan(((JnrEngine) engine).unifiedEngine())
                .map(operation -> {
                    if (!operation.hasQueryPlan()) {
                        throw new APIException(
                            "scan_declarative_metadata_plan returned an Operation without a "
                                + "query plan");
                    }
                    return operation.getQueryPlan();
                });
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    /**
     * Build the scan-state {@link Row} consumed by engine callers (and the
     * kernel's transformPhysicalData path).
     *
     * <p>Converts the delegate's metadata and protocol, walks the scan's
     * logical and physical schemas, and assembles a {@link Row} via the
     * {@link ScanStateRow#of} factory.
     */
    @Override
    public Row getScanState(Engine engine) {
        // The engine arg is advisory: state comes from the Unified Kernel scan.
        ensureOpen();
        StructType logicalSchema = getLogicalSchema();
        StructType physicalSchema = getPhysicalSchema();
        try (var snapshot = delegate.snapshot()) {
            return ScanStateRow.of(
                Metadata.fromKernel(snapshot.metadata()),
                Protocol.fromKernel(snapshot.protocol()),
                logicalSchema.toJson(),
                physicalSchema.toJson(),
                scanTableRoot());
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    /**
     * Splits the captured pushed predicate into its partition-only and
     * data-column-only halves and returns the data-column residual. Callers
     * must still apply this residual predicate at row level
     * after the scan; partition pruning alone cannot satisfy data-column
     * predicates.
     *
     * <p>Empty when no filter was pushed, or when the residual reduces to
     * {@code ALWAYS_TRUE} (i.e. the full predicate was satisfiable by
     * partition pruning). The split itself is delegated to
     * {@link PartitionUtils#splitDataPredicate}.
     */
    @Override
    public Optional<Predicate> getRemainingFilter() {
        ensureOpen();
        try (var snapshot = delegate.snapshot()) {
            return PartitionUtils.splitDataPredicate(
                pushedFilter, Metadata.fromKernel(snapshot.metadata()));
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            // The engine is borrowed from the user-supplied JnrEngine. Closing the scan only
            // releases per-scan kernel state.
            delegate.close();
        }
    }

    private void ensureOpen() {
        if (closed.get()) {
            throw new IllegalStateException(getClass().getSimpleName() + " has been closed");
        }
    }
}
