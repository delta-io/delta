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

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.exceptions.NativeMemoryCleanupException;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.internal.write.ActionRowConverter;
import io.delta.kernel.internal.write.RemoveActionConverter;
import io.delta.kernel.internal.write.TransactionTranslator;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;
import io.delta.unified_kernel.internal.ffi.EngineDataImpl;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;
import io.delta.unified_kernel.internal.ffi.UpdateTableTransactionBuilderImpl;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveUpdateTableTransaction;

import io.delta.kernel.ColumnDefault;
import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.data.TransactionStateRow;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.utils.FileStatus;

import jnr.ffi.Pointer;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

/**
 * JNR-FFI implementation of {@link Transaction}. Lifecycle wraps a kernel
 * transaction handle plus the shared {@link TransactionTranslator} for the
 * {@code commit(Engine, CloseableIterable<Row>)} overload.
 *
 * <p>Borrows the native handle from its retained {@link JnrEngine}. This transaction does not
 * close that engine, so callers must keep it open until the transaction is closed. The kernel may
 * consume the transaction handle on commit; the engine handle remains available for subsequent
 * operations on the same wrapper.
 */
public final class JnrTransaction implements Transaction, AutoCloseable {

    /**
     * Default max-retries used when constructing a {@code TransactionStateRow}
     * for the write helpers.
     */
    private static final int DEFAULT_MAX_RETRIES = 200;

    private final io.delta.unified_kernel.Transaction delegate;
    private final JnrEngine engine;

    /**
     * Read snapshot captured when the transaction opened. Retained because two paths need it
     * after construction: {@link #getTransactionState} reads its metadata/protocol/path, and
     * the commit-time deletion-vector-update path scans it via {@link Snapshot#getScanBuilder}.
     */
    private final Snapshot readSnapshot;

    /**
     * Whether this transaction owns {@link #readSnapshot}. The plain {@link #transaction} path
     * loads its own snapshot and owns it, so {@link #close} closes it. The committer path
     * borrows the caller's snapshot ({@code ownsReadSnapshot == false}) and must not close it.
     */
    private final boolean ownsReadSnapshot;

    /**
     * The catalog committer backing this transaction, or {@code null} for the non-committer
     * path. Held so the committer -- and transitively the commit callback the kernel holds a
     * raw pointer to -- stays reachable until the transaction is closed.
     */
    @SuppressWarnings("unused")
    private final JnrCallbackCatalogCommitter committer;

    private final AtomicBoolean closed = new AtomicBoolean(false);

    /** Blocks a second commit; reset only when failure precedes native consumption. */
    private final AtomicBoolean committed = new AtomicBoolean(false);

    private JnrTransaction(
            io.delta.unified_kernel.Transaction delegate, JnrEngine engine, Snapshot readSnapshot,
            boolean ownsReadSnapshot, JnrCallbackCatalogCommitter committer) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.engine = Objects.requireNonNull(engine, "engine");
        this.readSnapshot = Objects.requireNonNull(readSnapshot, "readSnapshot");
        this.ownsReadSnapshot = ownsReadSnapshot;
        this.committer = committer;
    }

    /**
     * Adopt an owned update-table transaction. The caller's {@code readSnapshot} is borrowed for
     * the transaction lifetime (not closed by {@link #close}); {@code committer} is held to keep
     * its commit callback reachable for the transaction lifetime.
     */
    static JnrTransaction fromCommitterHandle(
            OwnedHandle<Pointer> txnHandle,
            JnrEngine engine,
            Snapshot readSnapshot,
            JnrCallbackCatalogCommitter committer) {
        return DelegateCleanup.wrapOwned(txnHandle, () -> {
            var transactionDelegate = new io.delta.unified_kernel.internal.ffi.TransactionImpl(
                txnHandle, engine.unifiedEngine());
            return new JnrTransaction(
                transactionDelegate, engine, readSnapshot,
                /* ownsReadSnapshot = */ false, committer);
        });
    }

    /**
     * Open an existing-table transaction. Loads a read snapshot up-front and retains it: the
     * transaction owns it and closes it in {@link #close}. {@link #getTransactionState} reads
     * its metadata/protocol/path, and the commit-time deletion-vector-update path scans it.
     * Native construction uses this same snapshot rather than reloading the table.
     */
    public static Transaction transaction(
            Engine engine, String path, String engineInfo, Operation operation,
            String txnAppId, long txnVersion) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(path, "path");
        Objects.requireNonNull(engineInfo, "engineInfo");
        Objects.requireNonNull(operation, "operation");

        Snapshot snapshot = TableManager.loadSnapshot(engine, FileUris.fromKernelUrl(path));
        try {
            var transaction = buildOnSnapshot(
                engine, JnrSnapshot.require(snapshot), engineInfo, operation, txnAppId, txnVersion);
            return DelegateCleanup.wrapOwned(transaction, () ->
                new JnrTransaction(
                    transaction, (JnrEngine) engine, snapshot,
                    /* ownsReadSnapshot = */ true, null));
        } catch (Throwable primary) {
            DelegateCleanup.closeSuppressing(snapshot, primary);
            if (primary instanceof RustException rke) {
                throw JnrErrors.translate(rke, JnrErrors.Context.tableLoad(path));
            }
            throw primary;
        }
    }

    /**
     * Builds from the caller's configuration using its snapshot's optional committer.
     * The caller must keep the snapshot and engine open until the transaction is closed.
     *
     * @param engine engine used to construct and operate the transaction
     * @param snapshot read snapshot retained by the transaction
     * @param builder configured builder; consumed by a native build attempt
     * @return an already-built transaction borrowing the snapshot and engine
     */
    public static Transaction transactionFromSnapshot(
            Engine engine, Snapshot snapshot, UpdateTableTransactionBuilderImpl builder) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(builder, "builder");
        JnrSnapshot nativeSnapshot = JnrSnapshot.require(snapshot);
        Committer committer = snapshot.getCommitter();
        if (committer != null && !(committer instanceof JnrCallbackCatalogCommitter)) {
            throw new IllegalArgumentException(
                    "Transaction requires a catalog callback committer on the snapshot; got: "
                            + committer.getClass().getName());
        }
        JnrCallbackCatalogCommitter catalogCommitter = (JnrCallbackCatalogCommitter) committer;
        var transaction = withExecutionEngineMaterialized(engine, nativeSnapshot, () -> {
            var executionEngine = ((JnrEngine) engine).unifiedEngine();
            if (catalogCommitter == null) {
                return builder.buildWithEngine(executionEngine);
            }
            try (var nativeCommitter = catalogCommitter.newCommitter()) {
                return builder.buildWithCommitter(executionEngine, nativeCommitter);
            }
        });
        return DelegateCleanup.wrapOwned(transaction, () -> new JnrTransaction(
                transaction, (JnrEngine) engine, snapshot, false, catalogCommitter));
    }

    private static io.delta.unified_kernel.Transaction buildOnSnapshot(
            Engine engine, JnrSnapshot snapshot, String engineInfo, Operation operation,
            String txnAppId, long txnVersion) {
        return withExecutionEngineMaterialized(engine, snapshot, () ->
                snapshot.withNativeHandle(snapshotHandle -> {
                    try (var builder = UpdateTableTransactionBuilderImpl.create(
                            ((JnrEngine) engine).unifiedEngine(), snapshotHandle, engineInfo,
                            operation.getDescription(), true)) {
                        if (txnAppId != null) {
                            builder.withTransactionId(txnAppId, txnVersion);
                        }
                        return builder.build();
                    }
                }));
    }

    private static <R> R withExecutionEngineMaterialized(
            Engine engine, JnrSnapshot snapshot, Supplier<R> operation) {
        try {
            return JnrEnv.withMaterializedJnrEngineHandle(
                    engine, snapshot.tableRootUrl(), PathEncoding.ENCODED_URL,
                    handle -> operation.get());
        } catch (RustException failure) {
            throw JnrErrors.translate(failure, JnrErrors.Context.tableLoad(snapshot.getPath()));
        }
    }

    @Override
    public void setDataChange(boolean dataChange) {
        checkUsable();
        throw new APIException(
                "dataChange must be configured on the transaction builder before build()");
    }

    @Override
    public void withManifestCommit() {
        throw manifestConstructionUnsupported("withManifestCommit");
    }

    @Override
    public void withExplicitRootManifest(Engine engine, FileStatus rootManifest) {
        checkUsable();
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(rootManifest, "rootManifest");
        String path = rootManifest.getPath();
        try {
            delegate.withRootManifestFile(FileUris.toKernelUrl(path, PathEncoding.DECODED_PATH),
                rootManifest.getModificationTime(), rootManifest.getSize());
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    private static UnsupportedOperationException manifestConstructionUnsupported(String op) {
        return new UnsupportedOperationException(
            "Transaction." + op + " cannot construct a root manifest; "
                + "use withExplicitRootManifest with an existing root file.");
    }

    @Override
    public void withOperationMetrics(Map<String, String> metrics) {
        checkUsable();
        try {
            delegate.withOperationMetrics(metrics);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    @Override
    public void withDomainMetadataAdded(String domain, String configuration) {
        checkUsable();
        Objects.requireNonNull(domain, "domain");
        Objects.requireNonNull(configuration, "configuration");
        try {
            delegate.withDomainMetadataAdded(domain, configuration);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    @Override
    public void withDomainMetadataRemoved(String domain) {
        checkUsable();
        Objects.requireNonNull(domain, "domain");
        try {
            delegate.withDomainMetadataRemoved(domain);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    @Override
    public void withRowTrackingHighWaterMark(long highWaterMark) {
        checkUsable();
        try {
            delegate.withRowTrackingHighWaterMark(highWaterMark);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    @Override
    public Map<String, ColumnDefault> getTopLevelColumnDefaults(Engine engine) {
        checkUsable();
        Map<String, ColumnDefault> values = new LinkedHashMap<>();
        try {
            delegate.topLevelColumnDefaults()
                    .forEach((name, value) -> values.put(name, new ColumnDefault(value.sql())));
        } catch (RustException failure) {
            throw JnrErrors.translate(failure, JnrErrors.Context.none());
        }
        return Collections.unmodifiableMap(values);
    }

    @Override
    public void ackColumnDefaults() {
        checkUsable();
        try {
            delegate.ackColumnDefaults();
        } catch (RustException failure) {
            throw JnrErrors.translate(failure, JnrErrors.Context.none());
        }
    }

    void replaceTxnForTest(
            String operation,
            Function<Pointer, ExternResultHandleExclusiveUpdateTableTransaction> downcall) {
        checkUsable();
        try {
            delegateImpl().replaceTxnForTest(operation, downcall);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    @Override
    public void updateDeletionVectors(
            Engine engine,
            Map<String, DeletionVectorDescriptor> dvUpdates,
            Scan scan) {
        checkUsable();
        try {
            applyDvUpdates(dvUpdates, scan);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    /**
     * Body of {@link #updateDeletionVectors(Engine, Map, Scan)} without the
     * closed/committed guards. Used by the
     * {@link #commit(Engine, CloseableIterable)} translator-routing path, which
     * already holds the {@code committed} CAS and detects DV-update pairs in
     * the action stream.
     */
    private void applyDvUpdates(
            Map<String, DeletionVectorDescriptor> dvUpdates,
            Scan scan) {
        Objects.requireNonNull(dvUpdates, "dvUpdates");
        Objects.requireNonNull(scan, "scan");
        JnrScan jnrScan = unwrapToJnrScan(scan);
        applyDvUpdates(dvUpdates, jnrScan);
    }

    private void applyDvUpdates(
            Map<String, DeletionVectorDescriptor> dvUpdates,
            JnrScan jnrScan) {
        Map<String, io.delta.unified_kernel.DeletionVectorDescriptor> converted =
            new LinkedHashMap<>();
        dvUpdates.forEach((path, dv) -> {
            var storage = io.delta.unified_kernel.DeletionVectorDescriptor.StorageType
                .fromProtocolCode(dv.getStorageType())
                .orElseThrow(() -> new IllegalArgumentException("Unknown DV storage type"));
            converted.put(path, new io.delta.unified_kernel.DeletionVectorDescriptor(storage,
                dv.getPathOrInlineDv(), dv.getOffset(), dv.getSizeInBytes(), dv.getCardinality()));
        });
        delegate.updateDeletionVectors(converted, jnrScan.unifiedScan());
    }

    @Override
    public void addFiles(
            Engine engine,
            List<DataFileStatus> files,
            List<Map<String, String>> partitionValuesPerFile) {
        checkUsable();
        try {
            stageAddFilesIntoTxn(files, partitionValuesPerFile);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    /** Stage add-files through Arrow FFI. */
    private void stageAddFilesIntoTxn(
            List<DataFileStatus> files,
            List<Map<String, String>> partitionValuesPerFile) {
        engine.withHandle(engineHandle -> {
            ArrowFFIData ffiData =
                ActionRowConverter.buildArrowBatch(
                    files, partitionValuesPerFile, engine.getAllocators().javaAllocator());
            try (EngineDataImpl data = EngineDataImpl.getEngineData(engineHandle, ffiData)) {
                data.addFiles(this::addFilesData);
            }
            return null;
        });
    }

    @Override
    public Row getTransactionState(Engine engine) {
        if (closed.get()) {
            throw new APIException("Transaction has already been closed");
        }
        return TransactionStateRow.of(
            readSnapshot.getMetadata(), readSnapshot.getProtocol(), readSnapshot.getPath(),
            DEFAULT_MAX_RETRIES);
    }

    @Override
    public TransactionCommitResult commit(
            Engine engine, CloseableIterable<Row> dataActions) {
        checkUsable();
        if (!committed.compareAndSet(false, true)) {
            throw new APIException("Can't commit a txn more than once");
        }
        // Retry caveat: the rollback below restores `committed=false` on
        // any pre-FFI throw, but the kernel's add_files / remove_files /
        // dv_matched_files accumulators are NOT cleared. If the engine
        // re-calls commit on the same txn after a partial-staging failure
        // (e.g. a translator throw between applyDvUpdates and removeFiles),
        // the second pass appends to the same accumulators and the kernel
        // emits each action twice. Callers retrying after a commit failure
        // must discard the txn and open a fresh one.
        boolean reachedInvokeCommit = false;
        boolean stagedIntoNativeTxn = false;
        try {
            List<DataFileStatus> stagedAddFiles = new ArrayList<>();
            List<Map<String, String>> stagedAddPartVals = new ArrayList<>();
            List<DeletionVectorDescriptor> stagedAddDvs = new ArrayList<>();
            List<RemoveActionConverter.RemoveFile> stagedRemoves = new ArrayList<>();
            try (CloseableIterator<Row> it = dataActions.iterator()) {
                while (it.hasNext()) {
                    Row row = it.next();
                    TransactionTranslator.translateOneAction(
                        row, stagedAddFiles, stagedAddPartVals, stagedAddDvs, stagedRemoves);
                }
            } catch (IOException e) {
                throw new APIException("Error iterating data actions: " + e.getMessage(), e);
            }

            // Reroute any (remove, add-with-new-DV) pairs through the kernel's
            // update_deletion_vectors primitive. Matched pairs are pulled out of
            // the regular add / remove staging lists; what remains flows through
            // add_files / remove_files unchanged.
            Map<String, DeletionVectorDescriptor> dvUpdates =
                TransactionTranslator.extractDvUpdatePairs(
                    stagedAddFiles, stagedAddPartVals, stagedAddDvs, stagedRemoves);
            if (!dvUpdates.isEmpty()) {
                try (Scan scan = readSnapshot.getScanBuilder().build()) {
                    applyDvUpdates(dvUpdates, scan);
                }
            }

            if (!stagedAddFiles.isEmpty()) {
                stagedIntoNativeTxn = true;
                stageAddFilesIntoTxn(stagedAddFiles, stagedAddPartVals);
            }
            if (!stagedRemoves.isEmpty()) {
                stagedIntoNativeTxn = true;
                this.engine.withHandle(engineHandle -> {
                    ArrowFFIData removeFfi =
                        RemoveActionConverter.buildArrowBatch(
                            stagedRemoves, this.engine.getAllocators().javaAllocator());
                    try (EngineDataImpl removeData =
                            EngineDataImpl.getEngineData(engineHandle, removeFfi)) {
                        removeData.removeFiles(
                            this::removeFilesData, engineHandle, /* selectionVector = */ null);
                    }
                    return null;
                });
            }

            var result = delegate.commitWithResult();
            reachedInvokeCommit = true;
            return DelegateCleanup.wrapOwned(result,
                () -> new JnrTransactionCommitResult(result, this.engine, committer));
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.transactionCommit());
        } finally {
            // Only re-enable commit when nothing was staged into the native transaction.
            // Once actions are staged, add_files has no un-stage, so a retry would
            // double-stage them. The caller must close() (which frees the handle) and
            // open a fresh transaction instead.
            if (!reachedInvokeCommit && delegateImpl().ownsPointer()
                    && !stagedIntoNativeTxn) {
                committed.set(false);
            }
        }
    }

    @Override
    public long commit(Engine engine) {
        checkUsable();
        if (!committed.compareAndSet(false, true)) {
            throw new APIException("Can't commit a txn more than once");
        }
        boolean reachedInvokeCommit = false;
        try {
            long version = delegate.commit();
            reachedInvokeCommit = true;
            return version;
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.transactionCommit());
        } finally {
            if (!reachedInvokeCommit && delegateImpl().ownsPointer()) {
                committed.set(false);
            }
        }
    }

    @Override
    public void close() {
        if (!closed.compareAndSet(false, true)) return;
        Throwable primary = null;

        // OwnedHandle.close() is a no-op after Rust has consumed the transaction.
        try {
            delegate.close();
        } catch (Throwable t) {
            if (primary == null) {
                primary = t;
            } else {
                primary.addSuppressed(t);
            }
        }
        // Close the read snapshot only if we own it. The committer path borrows the caller's
        // snapshot, which the caller closes.
        if (ownsReadSnapshot) {
            try {
                readSnapshot.close();
            } catch (Throwable t) {
                if (primary == null) {
                    primary = t;
                } else {
                    primary.addSuppressed(t);
                }
            }
        }
        // The retained engine owns its handle and must outlive this transaction.
        if (primary != null) {
            throw new NativeMemoryCleanupException(
                "JnrTransaction.close() encountered cleanup failure: "
                    + primary.getMessage(),
                primary);
        }
    }

    private void checkUsable() {
        if (closed.get()) {
            throw new APIException("Transaction has already been closed");
        }
        if (committed.get()) {
            throw new APIException("Transaction has already been committed");
        }
        if (!delegateImpl().ownsPointer()) {
            throw new APIException(
                "Transaction is no longer usable after a failed kernel call consumed its handle");
        }
    }

    void addFilesData(OwnedHandle<Pointer> dataHandle) {
        delegateImpl().addFilesData(dataHandle);
    }

    void removeFilesData(OwnedHandle<Pointer> dataHandle, Pointer engineHandle,
            Pointer selection, long length) {
        delegateImpl().removeFilesData(dataHandle, engineHandle, selection, length);
    }

    private io.delta.unified_kernel.internal.ffi.TransactionImpl delegateImpl() {
        return (io.delta.unified_kernel.internal.ffi.TransactionImpl) delegate;
    }

    /** Unwrap a user-supplied scan to the JNR-backed scan. */
    private static JnrScan unwrapToJnrScan(Scan scan) {
        Object candidate = scan;
        if (candidate instanceof io.delta.kernel.internal.ScanImpl wrapper) {
            candidate = wrapper.getDelegate();
        }
        if (candidate instanceof JnrScan jnrScan) {
            return jnrScan;
        }
        throw new APIException(
            "Transaction.updateDeletionVectors requires a JNR-backed Scan; got "
                + scan.getClass().getName());
    }
}
