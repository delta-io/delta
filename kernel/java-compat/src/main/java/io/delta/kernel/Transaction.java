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

import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.utils.FileStatus;

import java.util.Collections;
import java.util.List;
import java.util.Map;

/**
 * Drop-in wrapper interface mirroring {@code io.delta.kernel.Transaction}.
 *
 * <p>Two write APIs are exposed in parallel:
 *
 * <ul>
 *   <li>The action-row {@link #commit(Engine, CloseableIterable)} that consumes
 *       {@link Row}s produced by {@link #generateAppendActions(Engine, Row, CloseableIterator,
 *       DataWriteContext)}. Engines using the executor &rarr; driver action-shipping pattern
 *       should use this entry. Translates internally to the FFI
 *       {@code add_files} primitive plus FFI {@code commit}.</li>
 *   <li>The narrow FFI-native {@link #commit(Engine)} that returns the committed version
 *       directly as a {@code long}. Used together with {@link #addFiles(Engine, List, List)} for
 *       driver-only writes that do not need the action-row shipping pattern.</li>
 * </ul>
 *
 * <p>See {@link #commit(Engine, CloseableIterable)} for the action types the OSS-shaped
 * commit path supports and its current limitations.
 */
public interface Transaction extends AutoCloseable {

    /**
     * Replaces the operation metrics written to CommitInfo. The map is copied; null values
     * are preserved and an empty map clears previously supplied metrics.
     *
     * @param metrics stringified metric values, with non-null names
     * @throws NullPointerException if the map or a metric name is null
     * @throws UnsupportedOperationException if the selected backend does not support metrics
     */
    default void withOperationMetrics(Map<String, String> metrics) {
        throw new UnsupportedOperationException("Operation metrics are not supported");
    }

    /**
     * Set the data change flag for this transaction.
     *
     * <p>{@code true} indicates this commit materially changes table data.
     * {@code false} indicates the commit reorganizes data without logical changes
     * (e.g. {@code OPTIMIZE}, statistics backfill) and should be skipped by
     * data-change-sensitive consumers such as streaming readers.
     *
     * <p>The native backend rejects this method because the transaction is already built.
     * Configure native data-change intent before build with
     * {@link io.delta.kernel.transaction.UpdateTableTransactionBuilder#withDataChange(boolean)}.
     * The JVM backend accepts {@code true} as a no-op and rejects {@code false}.
     */
    void setDataChange(boolean dataChange);

    /**
     * Stage data files to be added to the table when this transaction commits.
     *
     * <p>This is the typed convenience entry to the FFI {@code add_files} primitive: each
     * {@link DataFileStatus} contributes one row to the kernel's add-files batch, paired with
     * the corresponding entry from {@code partitionValuesPerFile}. The kernel expands these
     * rows into full {@code add} log actions during commit, filling in {@code dataChange}
     * (from native builder configuration), {@code baseRowId}/{@code defaultRowCommitVersion}
     * (from the row-tracking high-watermark domain), and the dynamic {@code stats} sub-fields.
     *
     * <p>{@code numRecords} is sourced from each file's
     * {@link DataFileStatus#getStatistics()}; absent statistics leave the add-file
     * {@code stats} field unset. FFI carries {@code numRecords} only; min/max/null-count
     * statistics are dropped.
     *
     * <p>May be called multiple times in a single transaction; each call appends to the set
     * of files staged for the eventual commit.
     *
     * @apiNote This typed {@code addFiles} method is a {@code delta-kernel-java-compat} extension.
     *     The action-row write path instead stages writes via the static
     *     {@code Transaction.generateAppendActions(...)} +
     *     {@link #commit(Engine, CloseableIterable)} pair. This typed entry is provided for
     *     engines that can stage files on the driver without the executor &rarr; driver
     *     action-row shipping pattern. The action-row
     *     {@code commit(Engine, CloseableIterable&lt;Row&gt;)} translator internally forwards
     *     {@code add} action rows through this same method.
     *
     * @param engine                  the FFI-backed {@link Engine} that owns this
     *                                transaction's native handle.
     * @param files                   per-file metadata to stage.
     * @param partitionValuesPerFile  partition values for each file, parallel to
     *                                {@code files}. Use an empty map for an unpartitioned
     *                                file. Must have the same length as {@code files}.
     * @throws IllegalArgumentException if the two lists have different sizes.
     * @throws io.delta.kernel.exceptions.APIException if the transaction has already been committed
     *     or closed.
     */
    void addFiles(
        Engine engine, List<DataFileStatus> files, List<Map<String, String>> partitionValuesPerFile);

    /**
     * Stage data files to be added to the table, all unpartitioned.
     *
     * <p>Convenience overload for {@link #addFiles(Engine, List, List)} that supplies an empty
     * {@code partitionValues} map for every file. Equivalent to passing
     * {@code Collections.nCopies(files.size(), Collections.emptyMap())} as the third argument.
     */
    default void addFiles(Engine engine, List<DataFileStatus> files) {
        addFiles(
            engine,
            files,
            Collections.nCopies(files.size(), Collections.<String, String>emptyMap()));
    }

    /**
     * Returns a serializable {@link Row} carrying this transaction's write state -- the table
     * path, logical / physical schemas, partition columns, and column-mapping mode -- in the
     * shaded kernel's {@code TransactionStateRow} schema.
     *
     * <p>Engines that distribute parquet writes across executors ship the returned Row to each
     * task, then on the executor reconstitute it and call the static helpers
     * {@link #getWriteContext(Engine, Row, Map)} and
     * {@link #generateAppendActions(Engine, Row, CloseableIterator, DataWriteContext)} to
     * produce action Rows. The driver collects those Rows and passes them to
     * {@link #commit(Engine, CloseableIterable)}.
     *
     * <p>The returned Row wraps a shaded kernel Row, so it round-trips through serialization
     * helpers like {@code SerializableKernelRowWrapper} (which expects a shaded Row internally)
     * via the {@code RowAdapter.unwrap(...)} bridge.
     */
    Row getTransactionState(Engine engine);

    /**
     * Equivalent to {@link #getWriteContext(Engine, Row, Map, PartitionKeyType)} with
     * {@link PartitionKeyType#LOGICAL}; {@code partitionValues} keys are logical partition
     * column names.
     */
    static DataWriteContext getWriteContext(
            Engine engine,
            Row transactionState,
            Map<?, ?> partitionValues) {
        return getWriteContext(engine, transactionState, partitionValues, PartitionKeyType.LOGICAL);
    }

    /**
     * Compute a {@link DataWriteContext} for a given partition. Static factory dispatching
     * via {@link io.delta.kernel.spi.TransactionStaticsSpi}; the FFI
     * provider delegates to {@code io.delta.kernel.internal.write.WriteHelpers}, the JVM provider calls
     * its own helpers.
     *
     * <p>Accepts {@code Map<?, ?>} for the partition values so callers can pass both
     * {@code Map<String, io.delta.kernel.expressions.Literal>} (typed) and raw untyped maps
     * shipped across serialization boundaries. Non-{@link io.delta.kernel.expressions.Literal}
     * values trigger {@link IllegalArgumentException} at unwrap time.
     *
     * <p>{@code partitionKeyType} selects whether {@code partitionValues} is keyed by logical or
     * physical partition column names.
     */
    @SuppressWarnings("unchecked")
    static DataWriteContext getWriteContext(
            Engine engine,
            Row transactionState,
            Map<?, ?> partitionValues,
            PartitionKeyType partitionKeyType) {
        return io.delta.kernel.spi.TransactionStaticsSpiHolder.INSTANCE.getWriteContext(
            engine, transactionState, (Map<String, ?>) partitionValues, partitionKeyType);
    }

    /**
     * Generate AppendActions from staged data file statuses. Dispatches via
     * {@link io.delta.kernel.spi.TransactionStaticsSpi}; the FFI provider delegates to
     * {@code io.delta.kernel.internal.write.WriteHelpers}, the JVM provider returns a real action iterator.
     */
    static CloseableIterator<Row> generateAppendActions(
            Engine engine,
            Row transactionState,
            CloseableIterator<DataFileStatus> dataFiles,
            DataWriteContext writeContext) {
        return io.delta.kernel.spi.TransactionStaticsSpiHolder.INSTANCE.generateAppendActions(
            engine, transactionState, dataFiles, writeContext);
    }

    /**
     * Commit this transaction against the given {@link Engine} with the given data action
     * Rows. Returns the committed snapshot version wrapped in a {@link
     * TransactionCommitResult}.
     *
     * <p>Takes {@code CloseableIterable<Row>} data actions so callers can supply commit
     * actions without restructuring their write code. Internally the call translates each
     * incoming Row to the FFI {@code add_files} / {@code remove_files} primitives and then
     * forwards to the existing FFI commit path.
     *
     * <p>Native backend scope (the JVM backend delegates action rows to its JVM Kernel):
     * <ul>
     *   <li>{@code add} action rows are dispatched through FFI {@code add_files}.</li>
     *   <li>{@code remove} action rows are dispatched through FFI {@code remove_files} (the
     *       translator reshapes log-remove fields into the scan-row schema FFI expects).
     *       Remove rows carrying a non-null {@code deletionVector} are emitted with the DV
     *       struct populated.</li>
     *   <li>{@code cdc} and other action types throw
     *       {@link UnsupportedOperationException}.</li>
     *   <li>The per-row {@code dataChange} flag is ignored; the native transaction's
     *       builder-configured policy is used for all add and remove actions.</li>
     *   <li>FFI carries {@code numRecords} only; other stats are dropped.</li>
     * </ul>
     *
     * @return a {@link TransactionCommitResult} carrying the committed version. The caller must
     *     close the result, even when its post-commit snapshot is not accessed.
     * @throws io.delta.kernel.exceptions.ConcurrentWriteException if another writer commits the
     *     version targeted by this transaction.
     * @throws io.delta.kernel.exceptions.KernelException if the commit otherwise fails.
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype).
     * @throws UnsupportedOperationException if the iterable contains action rows other than
     *     {@code add} or {@code remove} ({@code cdc}, or rows with neither {@code add} nor
     *     {@code remove} set).
     */
    TransactionCommitResult commit(Engine engine, CloseableIterable<Row> dataActions);

    /**
     * Requests automatic root manifest construction during commit.
     *
     * <p>Neither backend currently supports automatic manifest construction. The FFI backend
     * supports committing an existing root file through
     * {@link #withExplicitRootManifest(Engine, FileStatus)}.
     *
     * @throws UnsupportedOperationException automatic manifest construction is unsupported
     */
    default void withManifestCommit() {
        throw new UnsupportedOperationException(
            "Transaction.withManifestCommit() cannot construct a root manifest; "
                + "the FFI backend supports withExplicitRootManifest with an existing root file.");
    }

    /**
     * Sets an explicit root manifest for this transaction.
     *
     * <p>On commit, the checkpoint action will reference {@code rootManifest} as the content
     * root; the kernel will not write a new root manifest parquet file. This is mutually
     * exclusive with {@link #withManifestCommit()}.
     *
     * <p>Requires the {@code adaptiveMetadata-preview} feature on the table.
     * The root must already exist; the kernel records its path and file metadata.
     * The FileStatus path is decoded, including scheme-bearing paths such as file:/ and s3://.
     * Literal percent characters are encoded before passing the path to the kernel.
     *
     * <p>FFI-only. The JVM backend has no equivalent and throws
     * {@link UnsupportedOperationException}.
     *
     * @param engine       engine handle
     * @param rootManifest metadata for the existing root manifest file
     * @throws io.delta.kernel.exceptions.APIException if the transaction is already committed or closed
     * @throws io.delta.kernel.exceptions.KernelException if the kernel rejects the call
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws UnsupportedOperationException if invoked on the JVM backend
     */
    default void withExplicitRootManifest(Engine engine, FileStatus rootManifest) {
        throw new UnsupportedOperationException(
            "Transaction.withExplicitRootManifest is FFI-only; "
                + "the JVM backend has no equivalent.");
    }

    /**
     * Stage deletion-vector updates against the rows produced by {@code scan}.
     *
     * <p>For every entry in {@code dvUpdates} the kernel emits, on commit, a paired Remove + Add
     * action: the Remove targets the file's previous Add (preserving its statistics) and the Add
     * carries the new {@link DeletionVectorDescriptor}. Files whose paths do not appear in
     * {@code dvUpdates} are ignored. An empty map stages no actions; a later {@code commit}
     * still produces an empty version bump.
     *
     * <p>The Delta protocol requires {@code stats.numRecords} on every file that carries a
     * deletion vector, so the supplied {@code scan} must be built against a snapshot with
     * accurate per-file stats -- a scan with stats stripped is rejected at commit time.
     *
     * <p>Preconditions checked by the kernel:
     * <ul>
     *   <li>The table protocol supports {@code deletionVectors} in both reader and writer
     *       features (reader v3 / writer v7 / the {@code deletionVectors} feature listed)
     *       and the {@code delta.enableDeletionVectors} table property is set to
     *       {@code true}.</li>
     *   <li>Every path in {@code dvUpdates} resolves to a scan-metadata row.</li>
     * </ul>
     *
     * <p>Staging uses the data-change policy configured before building the native transaction.
     *
     * <p>May be called multiple times on the same transaction; each call stages its own
     * remove/add pairs against the supplied scan.
     *
     * <p>FFI-only, existing tables only. The JVM backend has no equivalent, and a CREATE
     * TABLE transaction has no existing files to re-stamp; both throw
     * {@link UnsupportedOperationException}.
     *
     * @apiNote This method is a {@code delta-kernel-java-compat} extension and has no equivalent
     *     on the reference {@code io.delta.kernel.Transaction}. The OSS Java kernel surfaces
     *     DV updates only at the lower-level Remove+Add log-action layer. Kernel-rs failures with
     *     a mapped Java equivalent surface here as an unchecked
     *     {@link io.delta.kernel.exceptions.KernelException} carrying the underlying
     *     {@link io.delta.kernel.exceptions.RustKernelException} as its cause, so OSS-style
     *     {@code catch (KernelException)} blocks match; engine/IO failures instead surface as the
     *     sibling {@link io.delta.kernel.exceptions.KernelEngineException} (not a
     *     {@code KernelException}) -- see the note on
     *     {@link #commit(Engine, CloseableIterable)} for the broader pattern.
     *
     * @param engine     engine handle used by the kernel to surface errors raised during the
     *                   update.
     * @param dvUpdates  map from data-file path (exactly as it appears in the scan metadata
     *                   produced by the kernel -- the Add file action's {@code path} field) to
     *                   the new deletion-vector descriptor for that file.
     * @param scan       scan to iterate to locate the files being updated. The scan must
     *                   cover the data files referenced by {@code dvUpdates}; extra files are
     *                   tolerated.
     * @throws io.delta.kernel.exceptions.APIException if the transaction is already committed or closed
     * @throws io.delta.kernel.exceptions.KernelException if the kernel rejects the call
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws UnsupportedOperationException if invoked on the JVM backend or on a
     *     CREATE TABLE transaction
     */
    default void updateDeletionVectors(
            Engine engine,
            Map<String, DeletionVectorDescriptor> dvUpdates,
            Scan scan) {
        throw new UnsupportedOperationException(
            "Transaction.updateDeletionVectors is FFI-only; the JVM backend has no equivalent.");
    }

    /**
     * Stage a {@code domainMetadata} action that this transaction writes on commit.
     *
     * <p>Sets (or overwrites) the configuration for the named metadata domain. On commit the kernel
     * emits a {@code domainMetadata} action; a later transaction that sets the same domain
     * overwrites the value, and {@link #withDomainMetadataRemoved(String)} tombstones it.
     * {@code configuration} is an opaque (typically JSON) payload the kernel stores verbatim.
     *
     * <p>Requires the {@code domainMetadata} writer feature on the table.
     *
     * <p>Supported on JVM and FFI backends. Backend-level validation still applies, including
     * restrictions on system-controlled {@code delta.*} domains.
     *
     * @param domain        the metadata domain name.
     * @param configuration the domain's configuration payload.
     */
    default void withDomainMetadataAdded(String domain, String configuration) {
        throw new UnsupportedOperationException(
            "Transaction.withDomainMetadataAdded is not supported on this backend.");
    }

    /**
     * Stage a {@code domainMetadata} tombstone that logically removes the named domain on commit.
     *
     * <p>Requires the {@code domainMetadata} writer feature and an existing domain of that name.
     *
     * <p>Supported on JVM and FFI backends. Backend-level validation still applies, including
     * restrictions on system-controlled {@code delta.*} domains.
     *
     * @param domain the metadata domain name to remove.
     */
    default void withDomainMetadataRemoved(String domain) {
        throw new UnsupportedOperationException(
            "Transaction.withDomainMetadataRemoved is not supported on this backend.");
    }

    /**
     * Set an explicit row-tracking high-water mark when coordinating row IDs with another system.
     *
     * <p>This is separate from {@link #withDomainMetadataAdded(String, String)} because
     * {@code delta.rowTracking} is a system-controlled domain. The kernel rejects a regressing
     * high-water mark, a mark below the value calculated from staged add files or current table
     * state, or a table without the {@code rowTracking} and {@code domainMetadata} writer features.
     *
     * <p>FFI-only. The JVM backend has no equivalent and throws
     * {@link UnsupportedOperationException}.
     *
     * @param highWaterMark the largest assigned row ID represented by this transaction.
     */
    default void withRowTrackingHighWaterMark(long highWaterMark) {
        throw new UnsupportedOperationException(
            "Transaction.withRowTrackingHighWaterMark is FFI-only; "
                + "the JVM backend has no equivalent.");
    }

    /**
     * Returns the raw SQL default for each top-level logical column that declares one.
     *
     * <p>Keys are logical column names. Nested defaults are not surfaced here.
     *
     * @throws UnsupportedOperationException if invoked on a backend that does not support
     *     column-default introspection.
     */
    default Map<String, ColumnDefault> getTopLevelColumnDefaults(Engine engine) {
        throw new UnsupportedOperationException(
            "Transaction.getTopLevelColumnDefaults is not supported on this backend.");
    }

    /**
     * Signals that the connector will materialize values for every column default returned by
     * {@link #getTopLevelColumnDefaults(Engine)} before committing data files. Call this after
     * reading the defaults and before staging or committing data files. Does not consume the
     * transaction.
     *
     * @throws UnsupportedOperationException if invoked on a backend that does not support
     *     column-default acknowledgement.
     */
    default void ackColumnDefaults() {
        throw new UnsupportedOperationException(
            "Transaction.ackColumnDefaults is not supported on this backend.");
    }

    /**
     * Attempt to commit this transaction against the given {@link Engine}. Returns the
     * committed snapshot version directly.
     *
     * <p>Use {@link #commit(Engine, CloseableIterable)} for the action-row write path.
     * This narrow form remains for callers that have staged files via
     * {@link #addFiles(Engine, List, List)} (driver-only writes that don't need the
     * action-row shipping pattern).
     *
     * @return the version the transaction committed at.
     * @throws io.delta.kernel.exceptions.KernelException if the commit fails.
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype).
     */
    long commit(Engine engine);

    @Override
    void close();
}
