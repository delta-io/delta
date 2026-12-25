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

import io.delta.unified_kernel.exceptions.RustException;

import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitFileStatus;
import io.delta.kernel.CommitSummaries;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.internal.commitrange.CommitRangeImpl;
import io.delta.kernel.utils.CloseableIterator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

/** Java history's range-as-file-list convention over a unified commit range. */
public final class JnrCommitRange extends CommitRangeImpl implements AutoCloseable {
    private final Optional<io.delta.unified_kernel.CommitRange> delegate;
    private final JnrEngine engine;
    private final JnrErrors.Context errorContext;
    private final long startVersion;
    private Supplier<io.delta.unified_kernel.CommitRangeBuilder> fileBuilderFactory;

    JnrCommitRange(
            Optional<io.delta.unified_kernel.CommitRange> range,
            JnrEngine engine,
            JnrErrors.Context errorContext,
            long startVersion,
            Supplier<io.delta.unified_kernel.CommitRangeBuilder> fileBuilderFactory) {
        this.delegate = Objects.requireNonNull(range, "range");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.errorContext = Objects.requireNonNull(errorContext, "errorContext");
        this.startVersion = startVersion;
        this.fileBuilderFactory = Objects.requireNonNull(fileBuilderFactory, "fileBuilderFactory");
    }

    @Override public List<?> getDeltaFiles() { return List.of(this); }
    public Engine capturedEngine() { return engine; }

    /**
     * Open a fresh native listing with the options retained by this range. Keep the captured
     * engine open until the returned iterator closes.
     */
    @Override
    public synchronized CloseableIterator<CommitFileStatus> getCommitFiles() {
        requireOpen();
        try (var builder = fileBuilderFactory.get()) {
            var files = builder.withCommitRangeValidation(false).openCommitFiles();
            return DelegateCleanup.wrapOwned(files,
                () -> new JnrCommitFileStatusIter(files, errorContext));
        } catch (RustException error) {
            throw JnrErrors.translate(error, errorContext);
        }
    }

    private void requireOpen() {
        if (fileBuilderFactory == null) throw new IllegalStateException("Commit range is closed");
    }

    private synchronized io.delta.unified_kernel.CommitRange validatedRange() {
        requireOpen();
        return delegate.orElseThrow(() -> new KernelException(
            "This operation requires commit range validation to be enabled"));
    }

    public CloseableIterator<CommitActions> commits(
            Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions) {
        return call(() -> new JnrCommitActionsIter(validatedRange().commits(actions)));
    }

    @Override
    public CloseableIterator<CommitActions> getCommitActions(
            Engine engine, Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        Objects.requireNonNull(engine, "engine");
        return commits(JnrDeltaActionMapping.toKernelActions(actionSet));
    }

    @Override
    public CloseableIterator<CommitActions> getCommitActions(
            Engine engine,
            Snapshot startSnapshot,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        Objects.requireNonNull(engine, "engine");
        io.delta.unified_kernel.Snapshot seed = JnrSnapshot.require(startSnapshot).unifiedSnapshot();
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions =
            JnrDeltaActionMapping.toKernelActions(actionSet);
        // Java Kernel reports a start-version mismatch as IllegalArgumentException.
        if (seed.version() != startVersion) {
            throw new IllegalArgumentException(String.format(
                "startSnapshot version %d does not match the commit range start version %d",
                seed.version(), startVersion));
        }
        return call(() -> new JnrCommitActionsIter(validatedRange().commits(seed, actions)));
    }

    @Override
    public CloseableIterator<ColumnarBatch> getActions(
            Engine engine, Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        return JnrCommitBatches.flatten(getCommitActions(engine, actionSet));
    }

    @Override
    public CloseableIterator<ColumnarBatch> getActions(
            Engine engine,
            Snapshot startSnapshot,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        return JnrCommitBatches.flatten(getCommitActions(engine, startSnapshot, actionSet));
    }

    @Override
    public CommitSummaries getCommitSummaries(Snapshot snapshotBeforeStart) {
        io.delta.unified_kernel.Snapshot snapshot =
            JnrSnapshot.require(snapshotBeforeStart).unifiedSnapshot();
        return call(() -> CommitSummaries.fromKernel(validatedRange().commitSummaries(snapshot)));
    }

    @Override
    public CommitSummaries getCommitSummariesFromVersionZero() {
        return call(() ->
            CommitSummaries.fromKernel(validatedRange().commitSummariesFromVersionZero()));
    }

    @Override
    public synchronized void close() {
        fileBuilderFactory = null;
        delegate.ifPresent(io.delta.unified_kernel.CommitRange::close);
    }

    private <T> T call(Supplier<T> operation) {
        try {
            return operation.get();
        } catch (RustException error) {
            throw JnrErrors.translate(error, errorContext);
        }
    }
}
