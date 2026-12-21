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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.Operation;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.commit.PublishFailedException;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.checkpoints.CheckpointSpec;
import io.delta.kernel.internal.checkpoints.CheckpointSpecSource;
import io.delta.kernel.internal.rowtracking.RowTrackingMetadataDomain;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.internal.stats.FileSizeHistogram;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.internal.util.FileNames;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;
import io.delta.kernel.types.StructType;

import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;

/**
 * JVM-kernel-backed {@link Snapshot} that wraps a {@code kerneljvm} snapshot.
 *
 * <p>The constructor takes the engine the snapshot was loaded with so the no-arg
 * {@link #getDomainMetadata(String)} / {@link #getScanBuilder()} overloads can dispatch
 * without making the consumer thread an engine through.
 *
 * <p>{@link #getProtocol()} / {@link #getMetadata()} / {@link #getDataPath()} /
 * {@link #getLogPath()} require the {@code kerneljvm.SnapshotImpl} concrete type because
 * the public {@code kerneljvm.io.delta.kernel.Snapshot} interface does not expose them
 * (they live on the impl class). The constructor downcasts and stores the impl handle.
 */
public final class JvmSnapshot implements Snapshot, CheckpointSpecSource {

    private final kerneljvm.io.delta.kernel.internal.SnapshotImpl delegate;
    private final Engine wrapperEngine;

    /**
     * @param delegate the loaded {@code kerneljvm} snapshot. Required to be a
     *     {@code SnapshotImpl} (not just the public {@code Snapshot} interface) because the
     *     wrapper API exposes accessors that live only on the impl class.
     * @param wrapperEngine the wrapper engine the snapshot was loaded with; captured so
     *     {@link #getDomainMetadata(String)} can dispatch without a per-call engine arg.
     */
    public JvmSnapshot(
            kerneljvm.io.delta.kernel.Snapshot delegate, Engine wrapperEngine) {
        Objects.requireNonNull(delegate, "delegate");
        if (!(delegate instanceof kerneljvm.io.delta.kernel.internal.SnapshotImpl)) {
            throw new IllegalStateException(
                "Expected kerneljvm SnapshotImpl, got: " + delegate.getClass().getName());
        }
        this.delegate = (kerneljvm.io.delta.kernel.internal.SnapshotImpl) delegate;
        this.wrapperEngine = Objects.requireNonNull(wrapperEngine, "wrapperEngine");
    }

    /**
     * Cast a wrapper {@link Snapshot} to a {@code JvmSnapshot}, throwing a clear
     * {@link IllegalArgumentException} (not a bare {@link ClassCastException}) when
     * a caller mixes backends. Single source-of-truth; SPI implementations
     * ({@code JvmTableManagerSpi}, {@code JvmHistorySpi}, etc.) call this rather than
     * casting directly so the diagnostic message is consistent.
     */
    public static JvmSnapshot require(Snapshot snapshot) {
        if (snapshot instanceof JvmSnapshot) {
            return (JvmSnapshot) snapshot;
        }
        throw new IllegalArgumentException(
            "JVM kernel backend requires a JvmSnapshot; got: "
                + (snapshot == null ? "null" : snapshot.getClass().getName())
                + ". Run with -Ddelta.kernel.engine=jvm or pass a JVM-backed snapshot.");
    }

    /** @return the underlying kerneljvm snapshot (used by JVM-backend SPI glue). */
    public kerneljvm.io.delta.kernel.internal.SnapshotImpl kerneljvmDelegate() {
        return delegate;
    }

    /** @return the wrapper engine the snapshot was loaded with. */
    public Engine wrapperEngine() {
        return wrapperEngine;
    }

    @Override
    public long getVersion() {
        return delegate.getVersion();
    }

    /**
     * Reads only a loaded log segment. Multipart checkpoints are V1 and UUID-named checkpoints
     * are V2. A classic filename is V1 when the current protocol lacks v2Checkpoint; otherwise
     * its contents decide and the result is UNKNOWN. A later call can use newly loaded state.
     */
    @Override public CheckpointSpec getSelectedCheckpointSpec() {
        var segment = delegate.getLazyLogSegment();
        if (!segment.isPresent()) return CheckpointSpec.UNKNOWN;
        var checkpoints = segment.get().getCheckpoints();
        if (checkpoints.isEmpty()) return CheckpointSpec.NONE;
        String path = checkpoints.get(0).getPath();
        if (FileNames.isMultiPartCheckpointFile(path)) return CheckpointSpec.V1;
        if (FileNames.isV2CheckpointFile(path)) return CheckpointSpec.V2;
        return getProtocol().supportsFeature(TableFeatures.CHECKPOINT_V2_RW_FEATURE)
            ? CheckpointSpec.UNKNOWN : CheckpointSpec.V1;
    }

    @Override
    public StructType getSchema() {
        return StructType.fromJavaKernelType(delegate.getSchema());
    }

    @Override
    public List<String> getPartitionColumnNames() {
        return delegate.getPartitionColumnNames();
    }

    @Override
    public Optional<String> getDomainMetadata(Engine engine, String domain) {
        // kerneljvm.Snapshot.getDomainMetadata only takes a domain name; the engine arg is
        // unused on this side (kerneljvm carries its own engine context). Kept on the
        // wrapper API for parity with the FFI-backed SnapshotImpl, which does need the
        // engine for FFI error reporting.
        return delegate.getDomainMetadata(Objects.requireNonNull(domain, "domain"));
    }

    @Override
    public Optional<String> getDomainMetadata(String domain) {
        return getDomainMetadata(wrapperEngine, domain);
    }

    @Override
    public OptionalLong getRowTrackingHighWaterMark(Engine engine) {
        kerneljvm.io.delta.kernel.internal.actions.DomainMetadata domainMetadata =
            delegate.getActiveDomainMetadataMap().get(RowTrackingMetadataDomain.DOMAIN_NAME);
        if (domainMetadata == null) {
            return OptionalLong.empty();
        }
        long highWaterMark = RowTrackingMetadataDomain
            .fromJsonConfiguration(domainMetadata.getConfiguration())
            .getRowIdHighWaterMark();
        return OptionalLong.of(highWaterMark);
    }

    @Override
    public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
        Map<String, kerneljvm.io.delta.kernel.internal.actions.DomainMetadata> active =
            delegate.getActiveDomainMetadataMap();
        Map<String, DomainMetadata> domainMetadataMap = new HashMap<>(active.size());
        for (Map.Entry<String, kerneljvm.io.delta.kernel.internal.actions.DomainMetadata> e
                : active.entrySet()) {
            domainMetadataMap.put(e.getKey(), DomainMetadata.fromJavaKernel(e.getValue()));
        }
        return Collections.unmodifiableMap(domainMetadataMap);
    }

    @Override
    public Protocol getProtocol() {
        return Protocol.fromJavaKernel(delegate.getProtocol());
    }

    @Override
    public Metadata getMetadata() {
        return Metadata.fromJavaKernel(delegate.getMetadata());
    }

    @Override
    public Map<String, String> getTableProperties() {
        return delegate.getTableProperties();
    }

    @Override
    public ScanBuilder getScanBuilder() {
        return new JvmScanBuilder(delegate.getScanBuilder());
    }

    @Override
    public String getPath() {
        // kerneljvm getPath() already returns the decoded URI string (dataPath.toString()).
        return delegate.getPath();
    }

    @Override
    public String getLogPath() {
        // Same rationale as getDataPath: match kerneljvm SnapshotImpl.getLogPath().toString(),
        // which returns the DECODED path.
        return delegate.getLogPath().toString();
    }

    @Override
    public Committer getCommitter() {
        return JvmCommitterFactory.wrap(delegate.getCommitter());
    }

    @Override
    public String getDataPath() {
        // Match kerneljvm SnapshotImpl.getDataPath().toString() behavior: callers compare
        // against Path.toString() (not toUri().toString()), which returns
        // the DECODED path (scheme + authority + URI.getPath()) with literal spaces, not
        // URL-encoded %20. Downstream Hadoop Path construction treats the input as an
        // already-decoded filesystem path; if we pass URL-encoded %20, Hadoop stores the
        // %20 as literal characters and DV file lookups fail with FileNotFoundException.
        return delegate.getDataPath().toString();
    }

    @Override
    public long getTimestamp(Engine engine) {
        // kerneljvm.Snapshot.getTimestamp takes a kerneljvm engine; pull it out via the
        // delegate accessor. Falls back to the snapshot's own captured engine if the
        // caller passes the same one.
        return delegate.getTimestamp(JvmEngineDelegateAccess.require(engine));
    }

    @Override
    public LogSegment getLogSegment() {
        return LogSegment.wrap(delegate.getLogSegment());
    }

    @Override
    public Optional<Long> getLatestTransactionVersion(Engine engine, String applicationId) {
        return delegate.getLatestTransactionVersion(
            JvmEngineDelegateAccess.require(engine),
            Objects.requireNonNull(applicationId, "applicationId"));
    }

    @Override
    public OptionalLong getNumOfFilesOpt() {
        return delegate.getCurrentCrcInfo()
            .map(crc -> OptionalLong.of(crc.getNumFiles()))
            .orElseGet(OptionalLong::empty);
    }

    @Override
    public OptionalLong getTableSizeBytesOpt() {
        return delegate.getCurrentCrcInfo()
            .map(crc -> OptionalLong.of(crc.getTableSizeBytes()))
            .orElseGet(OptionalLong::empty);
    }

    @Override
    public Optional<FileSizeHistogram> getFileSizeHistogramOpt() {
        // flatMap collapses two independent Optionals: the CRC may be absent, and a present CRC
        // may still carry no histogram (nullable field).
        return delegate.getCurrentCrcInfo()
            .flatMap(crc -> crc.getFileSizeHistogram())
            .map(FileSizeHistogram::fromJavaKernel);
    }

    @Override
    public Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
        // kerneljvm SnapshotImpl already overrides this with a Lazy-cached turnkey body;
        // delegating here avoids re-doing the JSON parse on repeat calls.
        return delegate.getClusteringColumnInfos()
            .map(infos -> Collections.unmodifiableList(infos.stream()
                .map(ClusteringColumnInfo::wrap)
                .collect(Collectors.toList())));
    }

    @Override
    public UpdateTableTransactionBuilder buildUpdateTableTransaction(
            String engineInfo, Operation operation) {
        // Single source of truth for the wrapper -> kerneljvm Operation mapping; pinned by
        // OperationEnumDriftTest to fail at build time if the enums diverge.
        return new JvmUpdateTableTransactionBuilder(
            delegate.buildUpdateTableTransaction(engineInfo, operation.unwrap()));
    }

    @Override
    public Snapshot publish(Engine engine) throws PublishFailedException {
        try {
            kerneljvm.io.delta.kernel.Snapshot published =
                delegate.publish(JvmEngineDelegateAccess.require(engine));
            return new JvmSnapshot(published, wrapperEngine);
        } catch (kerneljvm.io.delta.kernel.commit.PublishFailedException e) {
            throw new PublishFailedException(e.getMessage(), e);
        }
    }

    @Override
    public void close() {
        // kerneljvm.Snapshot is not AutoCloseable; nothing native to release.
    }
}
