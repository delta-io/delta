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
import io.delta.kernel.internal.stats.FileSizeHistogram;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.types.StructType;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
// io.delta.kernel.ScanBuilder lives in the same `io.delta.kernel` package as Snapshot,
// so no explicit import is needed.

/**
 * Drop-in wrapper interface mirroring {@code io.delta.kernel.Snapshot}.
 *
 * <p>Represents a snapshot of a Delta table at a specific version. Implementations are
 * supplied by the FFI layer (see {@code io.delta.kernel.internal.ffi.jnr.JnrSnapshot});
 * consumers typically obtain a {@code Snapshot} via
 * {@link TableManager#loadSnapshot(Engine, String)} and must
 * {@link #close()} it to release the native handle.
 *
 * <p>Use {@link #reader()} with the current caller's correlation ID for native reads and
 * snapshot reconstruction. An empty string means no correlation. Backends without native
 * metrics ignore the ID.
 */
public interface Snapshot extends AutoCloseable {

    /** Creates an uncorrelated read context without acquiring a native handle. */
    default SnapshotReader reader() {
        return new SnapshotReader() {
            @Override public SnapshotReader withCorrelationId(String correlationId) {
                Objects.requireNonNull(correlationId, "correlationId");
                return this;
            }

            @Override public long getTimestamp(Engine engine) {
                return Snapshot.this.getTimestamp(engine);
            }

            @Override public ScanBuilder getScanBuilder() {
                return Snapshot.this.getScanBuilder();
            }

            @Override public Optional<CheckpointInfo> getCheckpointInfoOpt() {
                if (Snapshot.this instanceof CheckpointInfoSource source) {
                    return source.getCheckpointInfoOpt();
                }
                throw new UnsupportedOperationException(
                    "This snapshot does not expose its checkpoint info");
            }

            @Override public CheckpointSpec getSelectedCheckpointSpec() {
                if (Snapshot.this instanceof CheckpointSpecSource source) {
                    return source.getSelectedCheckpointSpec();
                }
                throw new UnsupportedOperationException(
                    "This snapshot does not expose its checkpoint spec");
            }

            @Override public OptionalLong getNumDeltaFilesOpt() {
                return Snapshot.this.getNumDeltaFilesOpt();
            }

            @Override public OptionalLong getTotalDeltaFilesByteSizeOpt() {
                return Snapshot.this.getTotalDeltaFilesByteSizeOpt();
            }

            @Override public OptionalLong getRowTrackingHighWaterMark(Engine engine) {
                return Snapshot.this.getRowTrackingHighWaterMark(engine);
            }

            @Override public Map<String, DomainMetadata> getActiveDomainMetadataMap() {
                return Snapshot.this.getActiveDomainMetadataMap();
            }

            @Override public Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
                return Snapshot.this.getClusteringColumnInfos();
            }
        };
    }

    /**
     * Returns the commit-file count defined by {@link
     * io.delta.unified_kernel.Snapshot#logSegmentStats()},
     * or empty if this backend does not support it or required original metadata is unavailable.
     * Supporting backends throw on other failures,
     * including for a closed snapshot or engine, or byte-total overflow.
     */
    default OptionalLong getNumDeltaFilesOpt() { return OptionalLong.empty(); }

    /**
     * Returns the commit-file byte total defined by
     * {@link io.delta.unified_kernel.Snapshot#logSegmentStats()}, or empty if this backend does not
     * support it or required original metadata is unavailable. Other failures propagate as in
     * {@link #getNumDeltaFilesOpt()}.
     */
    default OptionalLong getTotalDeltaFilesByteSizeOpt() { return OptionalLong.empty(); }

    /**
     * Attempts the explicit residency transition described by
     * {@link io.delta.unified_kernel.Snapshot#externalize()}. Subsequent native access reconstructs
     * temporarily and releases its native owner afterward. Retained state is used when possible.
     * Explicit {@link #internalize()} keeps the snapshot resident until externalization or close.
     * Active operations on this wrapper skip the transition.
     * Independently owned native objects remain usable. Merely retaining a Java reference does
     * not register active use.
     * The JVM backend does not support this method.
     *
     * @return true if externalized, or false if busy
     * @throws UnsupportedOperationException if this backend does not support externalization
     */
    default boolean externalize() {
        throw new UnsupportedOperationException(
            "Snapshot.externalize() is not supported by this backend");
    }

    /** Like {@link #externalize()}, with caller correlation on native events. */
    default boolean externalize(String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        return externalize();
    }

    /**
     * Explicitly restores native residency at the captured version, as described by
     * {@link io.delta.unified_kernel.Snapshot#internalize()}. The JVM backend does not support this
     * method.
     *
     * @throws UnsupportedOperationException if this backend does not support internalization
     */
    default void internalize() {
        throw new UnsupportedOperationException(
            "Snapshot.internalize() is not supported by this backend");
    }

    /**
     * Restores native residency and runs an operation with this snapshot as described by
     * {@link io.delta.unified_kernel.Snapshot#internalize(Function)}. Supporting backends must
     * protect
     * residency through the operation. The JVM backend does not support this method.
     *
     * @param operation synchronous operation to run after successful internalization
     * @param <R> operation result type
     * @return the operation's result
     * @throws NullPointerException if operation is null
     * @throws UnsupportedOperationException if this backend does not support internalization
     *     callbacks
     */
    default <R> R internalize(Function<Snapshot, R> operation) {
        Objects.requireNonNull(operation, "operation");
        throw new UnsupportedOperationException(
            "Snapshot.internalize(operation) is not supported by this backend");
    }

    /**
     * @return total number of data files in the table at this snapshot, sourced from CRC
     *     metadata when available, or empty when not.
     */
    default OptionalLong getNumOfFilesOpt() {
        return OptionalLong.empty();
    }

    /**
     * @return total size of the table in bytes at this snapshot (the sum of all active
     *     {@code Add} file sizes), sourced from CRC metadata when available, or empty
     *     when not.
     */
    default OptionalLong getTableSizeBytesOpt() {
        return OptionalLong.empty();
    }

    /**
     * @return the file-size histogram for this snapshot, sourced from CRC metadata when
     *     available, or empty when not.
     */
    default Optional<FileSizeHistogram> getFileSizeHistogramOpt() {
        return Optional.empty();
    }

    /** @return version of this snapshot in the Delta table. */
    long getVersion();

    /**
     * Captures retained state as a detached hint without engine I/O.
     *
     * @param engine engine used for native error reporting
     * @return an independently usable hint preserving freshness as established at build time
     * @throws UnsupportedOperationException if this backend cannot export snapshot hints
     */
    default SnapshotHint toSnapshotHint(Engine engine) {
        throw new UnsupportedOperationException(
            "Snapshot.toSnapshotHint is not supported on this backend.");
    }

    /** @return the logical schema of the table at this snapshot. */
    StructType getSchema();

    /** @return the unmodifiable list of partition column names. */
    List<String> getPartitionColumnNames();

    /**
     * @param engine {@link Engine} used for FFI error reporting.
     * @param domain domain metadata key to look up.
     * @return the configuration for {@code domain} if present.
     */
    Optional<String> getDomainMetadata(Engine engine, String domain);

    /**
     * No-engine overload. Uses the {@link Engine} captured by the
     * snapshot at construction time (see {@link #getScanBuilder()} for the same pattern).
     *
     * @param domain domain metadata key to look up.
     * @return the configuration for {@code domain} if present.
     */
    Optional<String> getDomainMetadata(String domain);

    /**
     * @param engine {@link Engine} used to read snapshot state.
     * @return the highest row ID assigned in this snapshot, or empty when the snapshot has no
     *     active {@code delta.rowTracking} domain metadata.
     */
    default OptionalLong getRowTrackingHighWaterMark(Engine engine) {
        throw new UnsupportedOperationException(
            "Snapshot.getRowTrackingHighWaterMark is not supported on this backend.");
    }

    /**
     * @return an unmodifiable map from domain name to its {@link DomainMetadata}.
     */
    default Map<String, DomainMetadata> getActiveDomainMetadataMap() {
        throw new UnsupportedOperationException(
            "Snapshot.getActiveDomainMetadataMap is not surfaced by this backend wrapper layer; "
                + "the kernel FFI exposes only by-name domain lookups. "
                + "Use -Ddelta.kernel.engine=jvm.");
    }

    /** @return the {@link Protocol} action for this snapshot, eagerly populated. */
    Protocol getProtocol();

    /** @return the {@link Metadata} action for this snapshot, eagerly populated. */
    Metadata getMetadata();

    /** @return map of table property keys to values. */
    Map<String, String> getTableProperties();

    /**
     * Build a {@link ScanBuilder} over this snapshot. The resulting builder uses the
     * {@link Engine} the snapshot was loaded with (captured at construction time);
     * downstream consumers do not need to thread an engine through.
     *
     * <p>Internal code that needs a different engine can unwrap to the backend snapshot
     * via {@code ((io.delta.kernel.internal.SnapshotImpl) snapshot).getDelegate()} and
     * call the engine-taking overload on the unwrapped instance; regular consumers
     * should use this no-arg form.
     */
    ScanBuilder getScanBuilder();

    /**
     * @return the absolute path of the table root this snapshot was loaded from, URL-decoded
     *     on all backends (e.g. {@code file:/tmp/my table}, not {@code file:/tmp/my%20table}),
     *     so it can be handed directly to {@code new org.apache.hadoop.fs.Path(String)}.
     */
    String getPath();

    /**
     * @return the absolute path of the {@code _delta_log} directory for this snapshot's
     *     table. Equivalent to {@code getPath() + "/_delta_log"}.
     *
     * <p>Returned as a {@link String} rather than a Hadoop {@code Path} to keep the wrapper
     * interface free of a Hadoop-side dependency. Callers that need a {@code Path} can
     * construct one via {@code new org.apache.hadoop.fs.Path(snapshot.getLogPath())}.
     *
     * <p>Exposed for callers that need the log path without downcasting to a backend type
     * (primarily for passing into {@code DeltaHistoryManager} static helpers).
     */
    String getLogPath();

    /**
     * @return the {@link Committer} associated with this snapshot, or {@code null} if
     *     none was set.
     *
     * <p>Default impl returns {@code null}; backends that surface a real committer
     * override this. The method is declared on the interface so backends can supply
     * it via SPI dispatch.
     */
    default Committer getCommitter() {
        return null;
    }

    /**
     * Returns the log segment at the captured version, reconstructing native state if needed.
     * File paths and publication information describe retained state and may be stale.
     *
     * @throws IllegalStateException if a native snapshot is closed, or reconstruction needs a
     *     closed engine
     */
    default io.delta.kernel.internal.snapshot.LogSegment getLogSegment() {
        throw new UnsupportedOperationException("This snapshot does not expose a log segment");
    }

    /**
     * @param engine {@link Engine} used for FFI error reporting.
     * @param applicationId the {@code SetTransaction} application id to look up (e.g. a streaming
     *     query id).
     * @return the latest committed {@code SetTransaction} version for {@code applicationId}, or
     *     empty if it has never committed or the retained transaction has expired.
     *     The Kernel equivalent of V1's {@code
     *     OptimisticTransaction.txnVersion(id)}, used e.g. by the DSv2 streaming sink to skip an
     *     already-committed epoch.
     *
     * <p>Backend-dependent behavior:
     * <ul>
     *   <li>Native backend: applies transaction retention at the time of each read.
     *   <li>JVM backend: forwards to the kerneljvm
     *       {@code SnapshotImpl.getLatestTransactionVersion}.
     *   <li>Interface default (below): throws {@link UnsupportedOperationException}, as a fallback
     *       for any backend that does not override this method.
     * </ul>
     */
    default Optional<Long> getLatestTransactionVersion(Engine engine, String applicationId) {
        throw new UnsupportedOperationException(
            "Snapshot.getLatestTransactionVersion is not surfaced by this backend wrapper "
                + "layer. Use -Ddelta.kernel.engine=jvm or -Ddelta.kernel.engine=jnr");
    }

    /**
     * Build an UPDATE TABLE transaction for an in-place schema/property mutation.
     *
     * <p>The native backend builds from this snapshot's handle. It uses the snapshot's catalog
     * committer when present, or the filesystem committer otherwise.
     *
     * <p>On the native backend the {@code operation} is passed when the native builder is created
     * and recorded in {@code commitInfo.operation}.
     * {@link io.delta.kernel.Operation#CREATE_TABLE} and
     * {@link io.delta.kernel.Operation#REPLACE_TABLE} are rejected at construction
     * (use {@code TableManager.buildCreateTableTransaction} instead); all other
     * operations are accepted. See the FFI impl Javadoc on
     * {@code io.delta.kernel.internal.ffi.jnr.transaction.UpdateTableTransactionBuilderImpl}
     * for the full list of FFI-specific gaps.
     */
    default io.delta.kernel.transaction.UpdateTableTransactionBuilder buildUpdateTableTransaction(
            String engineInfo, io.delta.kernel.Operation operation) {
        // Unwrap so the backend SPI sees its own backend-typed Snapshot, never the wrapper.
        return TableManager.spi().buildUpdateTableTransaction(
            io.delta.kernel.internal.Snapshots.unwrap(this), engineInfo, operation);
    }

    /**
     * Builds an update transaction with explicit logical data-change intent.
     *
     * <p>This initializes the builder's data-change intent, which can be updated before build with
     * {@link io.delta.kernel.transaction.UpdateTableTransactionBuilder#withDataChange(boolean)}.
     * The native transaction fixes the final intent at build.
     * {@link #buildUpdateTableTransaction(String, Operation)} defaults to {@code true}. The JVM
     * backend throws {@link UnsupportedOperationException} for {@code false}.
     *
     * @param engineInfo connector information for commit metadata
     * @param operation operation recorded in commit metadata
     * @param dataChange whether the transaction changes logical table contents; {@code false}
     *     requires each added logical file to be already present in the table or its records to
     *     be contained in remove actions in the same commit
     */
    default io.delta.kernel.transaction.UpdateTableTransactionBuilder buildUpdateTableTransaction(
            String engineInfo, io.delta.kernel.Operation operation, boolean dataChange) {
        return buildUpdateTableTransaction(engineInfo, operation).withDataChange(dataChange);
    }

    /**
     * @return the table's data root, URL-decoded like {@link #getPath()} and pointing at the same
     *     location; prefer {@link #getPath()}. Returned as a {@code String} rather than a Hadoop
     *     {@code Path} to keep this interface Hadoop-free.
     */
    default String getDataPath() {
        return getPath();
    }

    /**
     * @param engine {@link Engine} used for FFI error reporting.
     * @return the commit timestamp (epoch ms) of this snapshot's version. When
     *     in-commit timestamps are enabled, returns the ICT; otherwise returns the
     *     filesystem last-modified time of the commit file.
     */
    long getTimestamp(Engine engine);

    /**
     * Publish unpublished catalog commits into {@code _delta_log}. No-op when the table is
     * filesystem-managed, the committer does not support publishing, or there is nothing to
     * publish.
     *
     * @param engine engine used for the publish I/O
     * @return a snapshot reflecting the published state (may be {@code this} when nothing changed)
     * @throws PublishFailedException if publish fails
     */
    default Snapshot publish(Engine engine) throws PublishFailedException {
        throw new UnsupportedOperationException(
            "Snapshot.publish is not implemented for this backend.");
    }

    // === Convenience defaults =================================================
    // These are wrapper-only conveniences over the FFI-backed primitives above.
    // Consumers call these instead of reaching into shaded protocol/metadata helpers.

    /** @return whether the row-tracking table feature is supported by this snapshot's protocol. */
    default boolean isRowTrackingSupported() {
        return TableFeatures.isRowTrackingSupported(getProtocol());
    }

    /** @return the minimum reader version (an integer >= 1) declared by this snapshot's protocol. */
    default int getMinReaderVersion() {
        return getProtocol().getMinReaderVersion();
    }

    /** @return the minimum writer version (an integer >= 1) declared by this snapshot's protocol. */
    default int getMinWriterVersion() {
        return getProtocol().getMinWriterVersion();
    }

    /** @return the {@link ColumnMapping.ColumnMappingMode} configured for this snapshot. */
    default ColumnMapping.ColumnMappingMode getColumnMappingMode() {
        return ColumnMapping.getColumnMappingMode(getTableProperties());
    }

    /** @return the metadata id (table UUID) of this snapshot. */
    default String getMetadataId() {
        return getMetadata().getId();
    }

    /**
     * @param key the property key to look up.
     * @return the property value if present, otherwise empty.
     */
    default Optional<String> getTableProperty(String key) {
        return Optional.ofNullable(getTableProperties().get(key));
    }

    /**
     * @return per-clustering-column descriptors (physical column, logical column, data type) for
     *     this snapshot, or empty when the table is not clustered (no {@code delta.clustering}
     *     domain).
     *
     * <p>The default throws and implementations must override. A turnkey body composes
     * {@link #getDomainMetadata(String)} (with
     * {@link ClusteringColumnInfo#CLUSTERING_DOMAIN_NAME}) and
     * {@link ClusteringColumnInfo#resolveAllFromDomainJson(StructType, String)}; overrides are
     * encouraged to cache the parsed result so repeated calls don't re-deserialize.
     *
     * <p>The backends differ in two ways. On casing, the Rust kernel resolves a domain-listed
     * column against the schema case-sensitively and reports a mismatch as an error, while the JVM
     * kernel matches case-insensitively; a table whose {@code delta.clustering} casing differs
     * from its schema therefore resolves on one backend and fails on the other. On data types, the
     * Rust kernel reports a collated string column as the default {@code UTF8_BINARY}
     * {@link io.delta.kernel.types.StringType}, since its wire encoding carries no collation,
     * while the JVM kernel preserves it.
     *
     * @throws UnsupportedOperationException if the {@link Snapshot} implementation does not
     *     override this method.
     */
    default Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos() {
        throw new UnsupportedOperationException(
            "getClusteringColumnInfos() is not implemented for this Snapshot");
    }

    @Override
    void close();
}
