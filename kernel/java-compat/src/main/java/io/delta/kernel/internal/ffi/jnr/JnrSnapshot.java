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

import io.delta.unified_kernel.internal.ffi.UpdateTableTransactionBuilderImpl;

import io.delta.kernel.Operation;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotReader;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.commit.PublishFailedException;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.Snapshots;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.checkpoints.CheckpointInfo;
import io.delta.kernel.internal.checkpoints.CheckpointInfoSource;
import io.delta.kernel.internal.checkpoints.CheckpointSpec;
import io.delta.kernel.internal.checkpoints.CheckpointSpecSource;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.internal.stats.FileSizeHistogram;
import io.delta.kernel.metrics.FileSizeHistogramResult;
import io.delta.kernel.types.StructType;

import jnr.ffi.Pointer;

import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.function.ToLongFunction;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/**
 * Java Kernel snapshot adapter. Rust values and resources belong to unified kernel.
 *
 * <p>Metadata getters preserve native missing-original errors without rediscovering commits.
 * Connectors can choose to resolve original commits or load a fresh snapshot before retrying.
 */
public final class JnrSnapshot implements Snapshot, CheckpointInfoSource, CheckpointSpecSource {
    private final String tablePath;
    private final JnrEngine engine;
    private final Committer committer;
    private final io.delta.unified_kernel.Snapshot delegate;

    private JnrSnapshot(String tablePath, JnrEngine engine,
            io.delta.unified_kernel.Snapshot delegate, Committer committer) {
        this.tablePath = tablePath;
        this.engine = engine;
        this.delegate = delegate;
        this.committer = committer;
    }

    static JnrSnapshot fromOwnedPointer(
            String tablePath, JnrEngine engine, Pointer pointer, Committer committer) {
        var snapshotDelegate = io.delta.unified_kernel.internal.ffi.SnapshotImpl.fromOwnedPointer(
            tablePath, engine.unifiedEngine(), pointer);
        return DelegateCleanup.wrapOwned(snapshotDelegate,
            () -> new JnrSnapshot(tablePath, engine, snapshotDelegate, committer));
    }

    static JnrSnapshot fromKernelSnapshot(JnrEngine engine,
            io.delta.unified_kernel.Snapshot snapshot, Committer committer) {
        return DelegateCleanup.wrapOwned(snapshot, () -> new JnrSnapshot(
            FileUris.fromKernelUrl(snapshot.tableRoot()), engine, snapshot, committer));
    }

    public static JnrSnapshot require(Snapshot snapshot) {
        // TableManager.loadSnapshot hands back the dropin SnapshotImpl wrapper; unwrap to the
        // backend snapshot before the backend check. Idempotent for an already-unwrapped snapshot.
        Snapshot unwrapped = Snapshots.unwrap(snapshot);
        if (unwrapped instanceof JnrSnapshot) {
            return (JnrSnapshot) unwrapped;
        }
        throw new IllegalArgumentException(
            "JNR kernel backend requires a JnrSnapshot; got: "
                + (unwrapped == null ? "null" : unwrapped.getClass().getName())
                + ". Run with -Ddelta.kernel.engine=jnr or pass a JNR-backed snapshot.");
    }

    public static JnrSnapshot create(Engine loadingEngine, String tablePath) {
        if (!(loadingEngine instanceof JnrEngine engine)) {
            throw new IllegalArgumentException(
                "JNR snapshot requires a JNR-backed engine; got: "
                    + (loadingEngine == null ? "null" : loadingEngine.getClass().getName()));
        }
        try {
            var snapshotDelegate = io.delta.unified_kernel.Snapshot.load(
                engine.unifiedEngine(), FileUris.toKernelUrl(
                    tablePath, FileUris.PathEncoding.DECODED_PATH));
            return DelegateCleanup.wrapOwned(snapshotDelegate,
                () -> new JnrSnapshot(tablePath, engine, snapshotDelegate, null));
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.tableLoad(tablePath));
        }
    }

    @Override
    public LogSegment getLogSegment() {
        return LogSegment.fromKernel(call(delegate::logSegment));
    }

    /**
     * The first access may read checkpoint metadata and a Parquet footer, reconstructing native
     * state if needed. A successful result is cached while the native snapshot remains resident,
     * and failures can be retried.
     */
    @Override
    public Optional<CheckpointInfo> getCheckpointInfoOpt() {
        return reader().getCheckpointInfoOpt();
    }

    @Override public long getVersion() { return call(delegate::version); }
    @Override public CheckpointSpec getSelectedCheckpointSpec() {
        return reader().getSelectedCheckpointSpec();
    }

    @Override public OptionalLong getNumDeltaFilesOpt() {
        return reader().getNumDeltaFilesOpt();
    }

    @Override public OptionalLong getTotalDeltaFilesByteSizeOpt() {
        return reader().getTotalDeltaFilesByteSizeOpt();
    }

    @Override public OptionalLong getNumOfFilesOpt() {
        return call(delegate::fileStats).map(s -> OptionalLong.of(s.numFiles()))
            .orElseGet(OptionalLong::empty);
    }

    @Override public OptionalLong getTableSizeBytesOpt() {
        return call(delegate::fileStats).map(s -> OptionalLong.of(s.tableSizeBytes()))
            .orElseGet(OptionalLong::empty);
    }

    @Override public Optional<FileSizeHistogram> getFileSizeHistogramOpt() {
        ensureOpen();
        return call(delegate::fileSizeHistogram)
            .map(h -> FileSizeHistogram.fromResult(FileSizeHistogramResult.fromKernel(h)));
    }

    @Override public String getPath() { return FileUris.fromKernelUrl(call(delegate::tableRoot)); }
    public String tableRootUrl() { return call(delegate::tableRoot); }

    @Override public String getLogPath() {
        String path = getPath();
        return path.endsWith("/") ? path + "_delta_log" : path + "/_delta_log";
    }

    @Override public Committer getCommitter() { return committer; }
    @Override public long getTimestamp(Engine ignored) {
        return reader().getTimestamp(ignored);
    }

    @Override
    public SnapshotHint toSnapshotHint(Engine ignored) {
        ensureOpen();
        return SnapshotHint.fromKernel(call(delegate::toSnapshotHint));
    }

    @Override public OptionalLong getRowTrackingHighWaterMark(Engine ignored) {
        return reader().getRowTrackingHighWaterMark(ignored);
    }

    @Override
    public Snapshot publish(Engine engine) throws PublishFailedException {
        ensureOpen();
        if (committer == null) {
            return this;
        }
        if (!(committer instanceof JnrCallbackCatalogCommitter)) {
            return this;
        }
        try (var nativeCommitter =
                ((JnrCallbackCatalogCommitter) committer).newCommitter()) {
            return fromKernelSnapshot(this.engine, delegate.publish(nativeCommitter), committer);
        } catch (io.delta.unified_kernel.exceptions.RustException e) {
            throw new PublishFailedException(e.getMessage(), e);
        }
    }

    @Override public int getMinReaderVersion() {
        return call(delegate::protocol).minReaderVersion();
    }

    @Override public int getMinWriterVersion() {
        return call(delegate::protocol).minWriterVersion();
    }
    @Override public String getMetadataId() {
        return call(delegate::metadata).id();
    }

    @Override public List<String> getPartitionColumnNames() {
        return call(delegate::metadata).partitionColumns();
    }

    @Override public Map<String, String> getTableProperties() {
        return call(delegate::metadata).configuration();
    }

    @Override public StructType getSchema() {
        return SchemaConversions.fromKernel(call(delegate::schema));
    }

    /**
     * Creates an update builder with immutable commit intent using the supplied execution engine.
     * The snapshot must remain open, but its loading engine may be closed. Callers must build or
     * close the builder to release its native handle.
     *
     * @param executionEngine engine used to construct and build the transaction
     * @param engineInfo connector information for commit metadata
     * @param operation operation recorded in commit metadata
     * @param dataChange whether the transaction changes logical table contents
     * @return a builder retaining the native snapshot
     */
    public UpdateTableTransactionBuilderImpl newUpdateTransactionBuilder(
            Engine executionEngine, String engineInfo, Operation operation, boolean dataChange) {
        return call(() -> JnrEnv.withMaterializedJnrEngineHandle(
                executionEngine, tableRootUrl(), PathEncoding.ENCODED_URL,
                ignored -> delegateImpl().withHandle(
                        ((JnrEngine) executionEngine).unifiedEngine(), snapshotHandle ->
                        UpdateTableTransactionBuilderImpl.create(
                                ((JnrEngine) executionEngine).unifiedEngine(), snapshotHandle,
                                engineInfo, operation.getDescription(), dataChange))));
    }

    @Override
    public ScanBuilder getScanBuilder() {
        return reader().getScanBuilder();
    }

    @Override public Metadata getMetadata() {
        return Metadata.fromKernel(call(delegate::metadata));
    }

    @Override public Protocol getProtocol() {
        return Protocol.fromKernel(call(delegate::protocol));
    }

    @Override public Optional<String> getDomainMetadata(Engine ignored, String domain) {
        return call(() -> delegate.domainMetadata(domain));
    }

    @Override public Optional<String> getDomainMetadata(String domain) {
        return getDomainMetadata(engine, domain);
    }

    @Override public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
        return reader().getActiveDomainMetadataMap();
    }

    @Override public Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
        return reader().getClusteringColumnInfos();
    }

    @Override public SnapshotReader reader() {
        return new Reader(call(delegate::reader));
    }

    private final class Reader implements SnapshotReader {
        private final io.delta.unified_kernel.SnapshotReader reader;

        private Reader(io.delta.unified_kernel.SnapshotReader reader) {
            this.reader = reader;
        }

        @Override public SnapshotReader withCorrelationId(String correlationId) {
            return new Reader(reader.withCorrelationId(correlationId));
        }

        @Override public long getTimestamp(Engine ignored) {
            return call(reader::timestamp);
        }

        @Override public ScanBuilder getScanBuilder() {
            ensureOpen();
            if (engine.isClosed()) {
                throw new IllegalStateException(
                    "Cannot create a scan builder because the captured engine was closed");
            }
            var builder = call(reader::scanBuilder);
            return DelegateCleanup.wrapOwned(builder,
                () -> new JnrScanBuilder(builder, engine));
        }

        @Override public Optional<CheckpointInfo> getCheckpointInfoOpt() {
            return call(reader::checkpointInfo).map(CheckpointInfo::fromKernel);
        }

        @Override public CheckpointSpec getSelectedCheckpointSpec() {
            return call(reader::checkpointType).map(type -> switch (type) {
                case V1 -> CheckpointSpec.V1;
                case V2 -> CheckpointSpec.V2;
                default -> CheckpointSpec.UNKNOWN;
            }).orElse(CheckpointSpec.NONE);
        }

        @Override public OptionalLong getNumDeltaFilesOpt() {
            return originalCommitStatistic(
                io.delta.unified_kernel.Snapshot.LogSegmentStats::numCommitFiles);
        }

        @Override public OptionalLong getTotalDeltaFilesByteSizeOpt() {
            return originalCommitStatistic(
                io.delta.unified_kernel.Snapshot.LogSegmentStats::totalCommitFileBytes);
        }

        @Override public OptionalLong getRowTrackingHighWaterMark(Engine ignored) {
            return call(reader::rowTrackingHighWaterMark);
        }

        @Override public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
            Map<String, DomainMetadata> values = new LinkedHashMap<>();
            call(reader::domainMetadata).forEach((name, value) ->
                values.put(name, DomainMetadata.fromKernel(value)));
            return Collections.unmodifiableMap(values);
        }

        @Override public Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
            return call(reader::clusteringColumns).map(columns ->
                columns.stream().map(SchemaConversions::fromKernel).toList());
        }

        private OptionalLong originalCommitStatistic(
                ToLongFunction<io.delta.unified_kernel.Snapshot.LogSegmentStats> statistic) {
            return call(() -> {
                try {
                    return OptionalLong.of(statistic.applyAsLong(reader.logSegmentStats()));
                } catch (RustKernelException error) {
                    if (error.kind() != KernelError.OriginalCommitsUnavailable) throw error;
                    return OptionalLong.empty();
                }
            });
        }
    }

    @Override public Optional<Long> getLatestTransactionVersion(Engine ignored, String appId) {
        return call(() -> delegate.transactionVersion(appId));
    }

    @Override public void close() {
        delegate.close();
    }
    public boolean isClosed() { return delegate.isClosed(); }

    @Override public boolean externalize() { return externalize(""); }

    @Override public boolean externalize(String correlationId) {
        return call(() -> delegate.externalize(correlationId));
    }

    @Override public void internalize() {
        call(() -> { delegate.internalize(); return null; });
    }

    @Override public <R> R internalize(Function<Snapshot, R> operation) {
        Objects.requireNonNull(operation, "operation");
        return call(() -> delegate.internalize(snapshot -> operation.apply(this)));
    }

    <R> R withNativeHandle(Function<Pointer, R> operation) {
        return call(() -> delegateImpl().withHandle(operation));
    }

    <R> R withEngineHandle(Function<Pointer, R> operation) {
        ensureOpen();
        return engine.withHandle(operation);
    }

    io.delta.unified_kernel.Snapshot unifiedSnapshot() { return delegate; }

    private io.delta.unified_kernel.internal.ffi.SnapshotImpl delegateImpl() {
        return (io.delta.unified_kernel.internal.ffi.SnapshotImpl) delegate;
    }

    private void ensureOpen() {
        if (delegate.isClosed()) throw new IllegalStateException("JnrSnapshot has been closed");
    }

    private <T> T call(java.util.function.Supplier<T> operation) {
        try {
            return operation.get();
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }
}
