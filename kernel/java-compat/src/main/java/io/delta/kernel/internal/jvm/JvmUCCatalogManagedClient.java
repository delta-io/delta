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

import io.delta.kernel.CommitRange;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.types.StructType;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCLoadCommitRangeOptions;
import io.delta.kernel.unitycatalog.UCTableIdentifier;

import java.util.Objects;
import java.util.Optional;

/**
 * JVM-backend {@link UCCatalogManagedClient}, delegating to the shaded kerneljvm UC client.
 *
 * <p>Constructed by {@link io.delta.kernel.internal.jvm.spi.JvmUCCatalogManagedClientSpi} from an
 * opaque {@code ucClient} (must be a kerneljvm {@code UCClient}), keeping the public API
 * surface free of shaded delta-storage UC types.
 */
public final class JvmUCCatalogManagedClient implements UCCatalogManagedClient {

    private final kerneljvm.io.delta.kernel.unitycatalog.UCCatalogManagedClient delegate;

    private JvmUCCatalogManagedClient(
            kerneljvm.io.delta.kernel.unitycatalog.UCCatalogManagedClient delegate) {
        this.delegate = delegate;
    }

    /**
     * Build a JVM-backed client from the opaque {@code ucClient}. The wrapper accepts
     * {@code Object} to keep the API surface free of shaded delta-storage UC types; we cast
     * to the kerneljvm UC client type here.
     */
    public static JvmUCCatalogManagedClient construct(Object ucClient) {
        Objects.requireNonNull(ucClient, "ucClient");
        if (!(ucClient instanceof
              kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient)) {
            throw new IllegalArgumentException(
                "Expected kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient, got: "
                    + ucClient.getClass().getName());
        }
        return new JvmUCCatalogManagedClient(
            new kerneljvm.io.delta.kernel.unitycatalog.UCCatalogManagedClient(
                (kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient) ucClient));
    }

    @Override
    public Snapshot loadSnapshot(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            Optional<Long> versionOpt,
            Optional<Long> timestampOpt) {
        kerneljvm.io.delta.kernel.engine.Engine kjvmEngine =
            JvmEngineDelegateAccess.require(engine);
        try {
            kerneljvm.io.delta.kernel.Snapshot kjvmSnap = delegate.loadSnapshot(
                kjvmEngine, tableId, tablePath,
                toKerneljvm(tableIdentifier), versionOpt, timestampOpt);
            // Promote to the dropin SnapshotImpl so consumers that downcast the loaded
            // snapshot to (SnapshotImpl) keep working; matches the wrap the public wrapper did
            // before this became an instance method and TableManager.loadSnapshot's own
            // Snapshots.wrap step.
            return io.delta.kernel.internal.Snapshots.wrap(new JvmSnapshot(kjvmSnap, engine));
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public Snapshot loadSnapshotFrom(
            Engine engine,
            Snapshot existingSnapshot,
            String tableId,
            UCTableIdentifier tableIdentifier,
            Optional<Long> versionOpt) {
        throw new UnsupportedOperationException(
            "Incremental catalog-managed snapshot loading is not supported on the JVM backend; "
                + "kerneljvm exposes no equivalent of TableManager.builderFrom. "
                + "Use the JNR backend if incremental log replay is required.");
    }

    @Override
    public CommitRange loadCommitRange(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            UCLoadCommitRangeOptions options) {
        return new JvmCommitRange(loadDelegate(
            engine, tableId, tablePath, tableIdentifier, options));
    }

    private kerneljvm.io.delta.kernel.CommitRange loadDelegate(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            UCLoadCommitRangeOptions options) {
        Objects.requireNonNull(options, "options");
        try {
            return delegate.loadCommitRange(
                JvmEngineDelegateAccess.require(engine), tableId, tablePath,
                toKerneljvm(tableIdentifier),
                new kerneljvm.io.delta.kernel.unitycatalog.UCLoadCommitRangeOptions(
                    options.getStartVersionOpt(), options.getStartTimestampOpt(),
                    options.getEndVersionOpt(), options.getEndTimestampOpt(),
                    options.getCommitRangeValidationOpt(), options.getFailOnDataLossOpt()));
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    /**
     * Mirror {@code kerneljvm.UCCatalogManagedClient.buildCreateTableTransaction} which
     * takes {@code (ucTableId, tablePath, StructType, engineInfo, UCTableIdentifier)}.
     * <b>Parameter order matters and must not drift</b> -- see the interface doc for why.
     *
     * <p>{@code tableIdentifier} must be forwarded: the kerneljvm client's 4-arg overload is
     * deprecated and leaves its committer's identifier empty, which makes the committer log
     * "Skipping kernel-managed finalization (no UCTableIdentifier provided)" and never call UC's
     * create-table API -- the staging table is written but never promoted, silently.
     */
    @Override
    public CreateTableTransactionBuilder buildCreateTableTransaction(
            String ucTableId,
            String tablePath,
            StructType schema,
            String engineInfo,
            UCTableIdentifier tableIdentifier) {
        return new JvmCreateTableTransactionBuilder(delegate.buildCreateTableTransaction(
            ucTableId, tablePath, schema.toJavaKernelType(), engineInfo,
            toKerneljvm(tableIdentifier)));
    }

    /**
     * Convert a wrapper-layer {@link UCTableIdentifier} into its privately-shaded
     * kerneljvm counterpart. The wrapper class is owned by the dropin layer; the
     * kerneljvm class lives in the shaded kernel and accepts the same three
     * identifier components.
     */
    private static kerneljvm.io.delta.kernel.unitycatalog.UCTableIdentifier toKerneljvm(
            UCTableIdentifier tableIdentifier) {
        Objects.requireNonNull(tableIdentifier, "tableIdentifier");
        return new kerneljvm.io.delta.kernel.unitycatalog.UCTableIdentifier(
            tableIdentifier.getCatalogName(),
            tableIdentifier.getSchemaName(),
            tableIdentifier.getTableName());
    }
}
