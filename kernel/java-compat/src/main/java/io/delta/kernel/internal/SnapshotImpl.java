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

package io.delta.kernel.internal;

import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotReader;
import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.commit.PublishFailedException;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.checkpoints.CheckpointInfo;
import io.delta.kernel.internal.checkpoints.CheckpointInfoSource;
import io.delta.kernel.internal.checkpoints.CheckpointSpec;
import io.delta.kernel.internal.checkpoints.CheckpointSpecSource;
import io.delta.kernel.internal.checksum.CRCInfo;
import io.delta.kernel.internal.lang.Lazy;
import io.delta.kernel.internal.metrics.SnapshotQueryContext;
import io.delta.kernel.internal.replay.LogReplay;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.internal.stats.FileSizeHistogram;
import io.delta.kernel.types.StructType;

import io.delta.kernel.internal.jvm.JvmCommitterFactory;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;

/**
 * Drop-in wrapper class mirroring {@code io.delta.kernel.internal.SnapshotImpl}.
 *
 * <p>Owns the public {@code io.delta.kernel.internal.SnapshotImpl} FQCN so caller-side
 * casts to the internal type ({@code (SnapshotImpl) snapshot}) and {@code SnapshotImpl}-typed
 * fields keep compiling without any caller source edits. Backend-specific
 * {@link Snapshot} implementations (e.g. {@code io.delta.kernel.internal.ffi.jnr.JnrSnapshot})
 * live behind it. After downstream shading/relocation, this class owns the relocated
 * FQCN slot.
 *
 * <p>Concrete instances reach callers through the dropin {@code TableManager.loadSnapshot}
 * variants and the {@code DeferredSnapshotBuilder.build} path, all of which wrap via
 * {@link Snapshots#wrap}. The lower-level {@code TableManager.builder} /
 * {@code builderFrom} return raw backend builders whose {@code build()} does not wrap;
 * callers that need a dropin {@code SnapshotImpl} should reach for {@code loadSnapshot}
 * or wrap explicitly via {@link Snapshots#wrap}. All {@link Snapshot} methods delegate
 * to the wrapped instance; caller-specific accessors that have no counterpart on the
 * public {@code Snapshot} interface (e.g. {@link #getCurrentCrcInfo()}) are local stubs.
 *
 * <p>The 9-arg constructor offers a second path: it assembles a {@code kerneljvm}
 * SnapshotImpl from caller-supplied parts and delegates through a {@link KernelBackedSnapshot},
 * bypassing {@link Snapshots#wrap} and any backend loader.
 */
public final class SnapshotImpl implements Snapshot, CheckpointSpecSource {

    // === Two construction paths, one delegate ==================================
    // The 1-arg constructor wraps an underlying backend Snapshot (FFI or JVM).
    // The 9-arg constructor builds a kerneljvm SnapshotImpl from the supplied parts and
    // wraps it in a KernelBackedSnapshot.
    // Both funnel through `delegate`, so every getter below stays a plain `delegate.x()`
    // -- the construction-path differences live in KernelBackedSnapshot.

    private final Snapshot delegate;

    /**
     * Wrap an underlying backend {@link Snapshot}. If {@code delegate} is itself a
     * {@code SnapshotImpl} it is unwrapped to avoid double-wrapping when the same
     * snapshot flows through multiple dropin entry points.
     *
     * <p><b>Aliasing invariant.</b> Unwrapping an existing {@code SnapshotImpl} leaves
     * the original wrapper instance live and pointing at the same backend Snapshot;
     * both wrappers' {@code close()} calls route to the same backend close, which is
     * required to be idempotent. Backends added in the future MUST keep this property.
     */
    public SnapshotImpl(Snapshot delegate) {
        Objects.requireNonNull(delegate, "delegate");
        this.delegate = (delegate instanceof SnapshotImpl)
            ? ((SnapshotImpl) delegate).delegate
            : delegate;
    }

    /**
     * Direct-construction constructor. Builds a {@code kerneljvm} SnapshotImpl from the
     * supplied parts and delegates to it via a {@link KernelBackedSnapshot}.
     *
     * <p>The first arg is a data-path {@link String} (no {@code Path} wrapper exists in the
     * dropin tree); the {@code kerneljvm} Path is built internally.
     *
     * <p>JVM-backend only: it constructs a {@code kerneljvm} snapshot directly.
     *
     * <p>{@code lazyLogSegment} and {@code logReplay} are accepted for signature parity
     * but passed through as {@code null}; no getter on a directly-constructed snapshot
     * reads them (see {@link KernelBackedSnapshot}).
     *
     * <p>Only a JVM committer carries a shaded delegate; any other (or {@code null}) is
     * unwrapped to a {@code null} delegate via {@link JvmCommitterFactory#unwrapOrNull}.
     */
    public SnapshotImpl(
            String dataPath,
            long version,
            Lazy<LogSegment> lazyLogSegment,
            LogReplay logReplay,
            Protocol protocol,
            Metadata metadata,
            Committer committer,
            SnapshotQueryContext snapshotContext,
            Optional<Long> inCommitTimestampOpt) {
        Objects.requireNonNull(dataPath, "dataPath");
        Objects.requireNonNull(protocol, "protocol");
        Objects.requireNonNull(metadata, "metadata");
        Objects.requireNonNull(snapshotContext, "snapshotContext");
        this.delegate = new KernelBackedSnapshot(
            new kerneljvm.io.delta.kernel.internal.SnapshotImpl(
                new kerneljvm.io.delta.kernel.internal.fs.Path(dataPath),
                version,
                /* lazyLogSegment */ null,
                /* logReplay */ null,
                protocol.toJavaKernel(),
                metadata.toJavaKernel(),
                JvmCommitterFactory.unwrapOrNull(committer),
                snapshotContext.unwrap(),
                inCommitTimestampOpt));
    }

    /** @return the wrapped backend snapshot. */
    public Snapshot getDelegate() {
        return delegate;
    }

    // === Snapshot interface (delegated) ========================================

    @Override
    public long getVersion() {
        return delegate.getVersion();
    }

    @Override
    public CheckpointSpec getSelectedCheckpointSpec() {
        return delegate instanceof CheckpointSpecSource
            ? ((CheckpointSpecSource) delegate).getSelectedCheckpointSpec()
            : CheckpointSpec.UNKNOWN;
    }

    @Override
    public StructType getSchema() {
        return delegate.getSchema();
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return delegate.getPartitionColumnNames();
    }

    @Override
    public Optional<String> getDomainMetadata(Engine engine, String domain) {
        return delegate.getDomainMetadata(engine, domain);
    }

    @Override
    public Optional<String> getDomainMetadata(String domain) {
        return delegate.getDomainMetadata(domain);
    }

    @Override
    public OptionalLong getRowTrackingHighWaterMark(Engine engine) {
        return delegate.getRowTrackingHighWaterMark(engine);
    }

    @Override
    public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
        return delegate.getActiveDomainMetadataMap();
    }

    @Override
    public Protocol getProtocol() {
        return delegate.getProtocol();
    }

    @Override
    public Metadata getMetadata() {
        return delegate.getMetadata();
    }

    @Override
    public Map<String, String> getTableProperties() {
        return delegate.getTableProperties();
    }

    @Override
    public ScanBuilder getScanBuilder() {
        // Wrap the backend builder so its build() produces a dropin ScanImpl.
        // Callers do `(ScanImpl) snapshot.getScanBuilder().build()`, so the cast
        // target must be the dropin ScanImpl FQCN, not the FFI/JVM concrete class.
        return new ScanBuilderWrapping(delegate.getScanBuilder());
    }

    @Override
    public String getPath() {
        return delegate.getPath();
    }

    @Override
    public String getLogPath() {
        return delegate.getLogPath();
    }

    @Override
    public Committer getCommitter() {
        return delegate.getCommitter();
    }

    @Override
    public LogSegment getLogSegment() {
        return delegate.getLogSegment();
    }

    /** @return whether {@link #getCheckpointInfoOpt} is supported: the native backend only */
    public boolean supportsCheckpointInfo() {
        return delegate instanceof CheckpointInfoSource;
    }

    /**
     * @return the leaf files of the selected checkpoint, or empty when no checkpoint is selected
     * @throws UnsupportedOperationException if {@link #supportsCheckpointInfo} is false
     * @throws IllegalStateException if a native snapshot or its engine is closed
     */
    public Optional<CheckpointInfo> getCheckpointInfoOpt() {
        if (!supportsCheckpointInfo()) {
            throw new UnsupportedOperationException(
                "This snapshot does not expose its checkpoint info");
        }
        return ((CheckpointInfoSource) delegate).getCheckpointInfoOpt();
    }

    @Override
    public Optional<Long> getLatestTransactionVersion(Engine engine, String applicationId) {
        return delegate.getLatestTransactionVersion(engine, applicationId);
    }

    @Override
    public String getDataPath() {
        return delegate.getDataPath();
    }

    @Override
    public OptionalLong getNumDeltaFilesOpt() {
        return delegate.getNumDeltaFilesOpt();
    }

    @Override
    public OptionalLong getTotalDeltaFilesByteSizeOpt() {
        return delegate.getTotalDeltaFilesByteSizeOpt();
    }

    @Override
    public OptionalLong getNumOfFilesOpt() {
        return delegate.getNumOfFilesOpt();
    }

    @Override
    public OptionalLong getTableSizeBytesOpt() {
        return delegate.getTableSizeBytesOpt();
    }

    @Override
    public Optional<FileSizeHistogram> getFileSizeHistogramOpt() {
        return delegate.getFileSizeHistogramOpt();
    }

    @Override
    public Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
        return delegate.getClusteringColumnInfos();
    }

    @Override
    public long getTimestamp(Engine engine) {
        return delegate.getTimestamp(engine);
    }

    @Override
    public io.delta.kernel.SnapshotHint toSnapshotHint(Engine engine) {
        return delegate.toSnapshotHint(engine);
    }

    @Override
    public Snapshot publish(Engine engine) throws PublishFailedException {
        return delegate.publish(engine);
    }

    // buildUpdateTableTransaction is inherited from the Snapshot interface default,
    // which already unwraps via Snapshots.unwrap before dispatching through the SPI.

    @Override
    public boolean externalize(String correlationId) {
        return delegate.externalize(correlationId);
    }

    @Override
    public boolean externalize() {
        return delegate.externalize();
    }

    @Override
    public void internalize() {
        delegate.internalize();
    }

    @Override
    public <R> R internalize(Function<Snapshot, R> operation) {
        Objects.requireNonNull(operation, "operation");
        return delegate.internalize(snapshot -> operation.apply(this));
    }

    @Override
    public void close() {
        delegate.close();
    }

    /**
     * Internal {@code getCurrentCrcInfo()} accessor, used for file-count heuristics.
     *
     * <p>Backend-agnostic: returns CRC info iff {@code delegate.getNumOfFilesOpt()} is
     * non-empty. The JVM backend sources the values from the kerneljvm {@code CRCInfo};
     * the native backend sources them from the kernel's {@code snapshot_file_stats} FFI.
     * {@link CRCInfo} carries {@code numFiles}, {@code tableSizeBytes}, and the optional
     * file-size histogram.
     */
    public Optional<CRCInfo> getCurrentCrcInfo() {
        OptionalLong numFiles = delegate.getNumOfFilesOpt();
        if (numFiles.isPresent()) {
            // tableSizeBytes shares the CRC with numFiles; orElse(0) is defensive only.
            // Histogram stays Optional (nullable in CRC; empty on the native backend).
            return Optional.of(
                new CRCInfo(
                    numFiles.getAsLong(),
                    delegate.getTableSizeBytesOpt().orElse(0L),
                    delegate.getFileSizeHistogramOpt()));
        }
        return Optional.empty();
    }

    @Override
    public SnapshotReader reader() {
        return new Reader(delegate.reader());
    }

    private final class Reader implements SnapshotReader {
        private final SnapshotReader reader;

        private Reader(SnapshotReader reader) {
            this.reader = reader;
        }

        @Override public SnapshotReader withCorrelationId(String correlationId) {
            return new Reader(reader.withCorrelationId(correlationId));
        }

        @Override public long getTimestamp(Engine engine) {
            return reader.getTimestamp(engine);
        }

        @Override public ScanBuilder getScanBuilder() {
            return new ScanBuilderWrapping(reader.getScanBuilder());
        }

        @Override public Optional<CheckpointInfo> getCheckpointInfoOpt() {
            return reader.getCheckpointInfoOpt();
        }

        @Override public CheckpointSpec getSelectedCheckpointSpec() {
            return delegate instanceof CheckpointSpecSource
                ? reader.getSelectedCheckpointSpec() : CheckpointSpec.UNKNOWN;
        }

        @Override public OptionalLong getNumDeltaFilesOpt() {
            return reader.getNumDeltaFilesOpt();
        }

        @Override public OptionalLong getTotalDeltaFilesByteSizeOpt() {
            return reader.getTotalDeltaFilesByteSizeOpt();
        }

        @Override public OptionalLong getRowTrackingHighWaterMark(Engine engine) {
            return reader.getRowTrackingHighWaterMark(engine);
        }

        @Override public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
            return reader.getActiveDomainMetadataMap();
        }

        @Override public Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
            return reader.getClusteringColumnInfos();
        }
    }

    // === Direct-construction backend ===========================================

    /**
     * Backend {@link Snapshot} for the 9-arg construction path: wraps the {@code kerneljvm}
     * SnapshotImpl and answers the metadata- and protocol-backed getters off it. Getters
     * that need a log replay or engine throw {@link UnsupportedOperationException}, since a
     * directly-constructed snapshot has neither; {@code getLogSegment},
     * {@code getClusteringColumnInfos}, and {@code getNumOfFilesOpt} inherit the
     * {@link Snapshot} interface defaults.
     */
    private static final class KernelBackedSnapshot implements Snapshot {

        private final kerneljvm.io.delta.kernel.internal.SnapshotImpl kernelDelegate;

        KernelBackedSnapshot(kerneljvm.io.delta.kernel.internal.SnapshotImpl kernelDelegate) {
            this.kernelDelegate = kernelDelegate;
        }

        private static UnsupportedOperationException unsupported(String method) {
            return new UnsupportedOperationException(
                method + " is not supported on a directly-constructed SnapshotImpl");
        }

        @Override
        public long getVersion() {
            return kernelDelegate.getVersion();
        }

        @Override
        public StructType getSchema() {
            return StructType.fromJavaKernelType(kernelDelegate.getSchema());
        }

        @Override
        public List<String> getPartitionColumnNames() {
            return kernelDelegate.getPartitionColumnNames();
        }

        @Override
        public Protocol getProtocol() {
            return Protocol.fromJavaKernel(kernelDelegate.getProtocol());
        }

        @Override
        public Metadata getMetadata() {
            return Metadata.fromJavaKernel(kernelDelegate.getMetadata());
        }

        @Override
        public Map<String, String> getTableProperties() {
            return kernelDelegate.getTableProperties();
        }

        @Override
        public String getPath() {
            return kernelDelegate.getPath();
        }

        @Override
        public String getLogPath() {
            return kernelDelegate.getLogPath().toString();
        }

        @Override
        public String getDataPath() {
            // Kernel Path.toString() is already decoded, matching getPath(); return it directly.
            return kernelDelegate.getDataPath().toString();
        }

        @Override
        public Committer getCommitter() {
            return JvmCommitterFactory.wrap(kernelDelegate.getCommitter());
        }

        @Override
        public Optional<String> getDomainMetadata(Engine engine, String domain) {
            throw unsupported("getDomainMetadata");
        }

        @Override
        public Optional<String> getDomainMetadata(String domain) {
            throw unsupported("getDomainMetadata");
        }

        @Override
        public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
            throw unsupported("getActiveDomainMetadataMap");
        }

        @Override
        public ScanBuilder getScanBuilder() {
            throw unsupported("getScanBuilder");
        }

        @Override
        public long getTimestamp(Engine engine) {
            throw unsupported("getTimestamp");
        }

        @Override
        public void close() {
            // kerneljvm Snapshot is not AutoCloseable and holds no native resource.
        }
    }
}
