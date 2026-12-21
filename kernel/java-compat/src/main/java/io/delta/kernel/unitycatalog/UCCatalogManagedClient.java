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

package io.delta.kernel.unitycatalog;

import io.delta.kernel.CommitRange;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.SpiLoader;
import io.delta.kernel.spi.UCCatalogManagedClientSpi;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.types.StructType;

import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Client for interacting with Unity Catalog (UC) catalog-managed Delta tables.
 *
 * <p>Backend-agnostic entry point: the concrete implementation is selected by the resolved
 * {@link KernelBackend} at {@link #create} time. The JVM backend delegates to the shaded
 * kerneljvm UC client; the JNR backend orchestrates against the Rust kernel.
 *
 * @see #create(Object)
 */
public interface UCCatalogManagedClient {

    /** Namespace prefix for the table properties UC sets on its managed tables. */
    String UC_PROPERTY_NAMESPACE_PREFIX = "io.unitycatalog.";

    /**
     * Key for identifying the Unity Catalog table ID, set on CREATE so UC can correlate the
     * table it tracks with the one the kernel writes.
     */
    String UC_TABLE_ID_KEY = UC_PROPERTY_NAMESPACE_PREFIX + "tableId";

    /**
     * Table properties every catalog-managed CREATE TABLE must carry: the {@code catalogManaged}
     * and {@code vacuumProtocolCheck} feature signals, plus the UC table id.
     *
     * <p>Insertion-ordered so the properties reach the kernel in a deterministic order.
     */
    static Map<String, String> getRequiredTablePropertiesForCreate(String ucTableId) {
        Map<String, String> requiredProperties = new LinkedHashMap<>();
        requiredProperties.put(
            TableFeatures.CATALOG_MANAGED_RW_FEATURE.getTableFeatureSupportKey(),
            TableFeatures.SET_TABLE_FEATURE_SUPPORTED_VALUE);
        requiredProperties.put(
            TableFeatures.VACUUM_PROTOCOL_CHECK_RW_FEATURE.getTableFeatureSupportKey(),
            TableFeatures.SET_TABLE_FEATURE_SUPPORTED_VALUE);
        requiredProperties.put(UC_TABLE_ID_KEY, ucTableId);
        return requiredProperties;
    }

    /**
     * Construct a backend-appropriate {@link UCCatalogManagedClient} for {@code ucClient}.
     *
     * <p>Dispatches through {@link UCCatalogManagedClientSpi} (selected by
     * {@link KernelBackend#resolve()}), mirroring {@link io.delta.kernel.TableManager}. The
     * {@code ucClient} is passed as an opaque {@link Object} so this API surface stays free of
     * shaded delta-storage UC types; each backend validates and casts it (the JVM/JNR backends
     * require a kerneljvm {@code UCClient}).
     */
    static UCCatalogManagedClient create(Object ucClient) {
        return SpiHolder.INSTANCE.create(ucClient);
    }

    /**
     * Lazy holder for the {@link UCCatalogManagedClientSpi} implementation. Resolved once on
     * first use (mirroring {@link io.delta.kernel.TableManager}'s holder) so pure-wrapper code
     * paths that never touch a UC client do not fail at class-load time when no provider is on
     * the classpath. The selected provider is the first one whose
     * {@link UCCatalogManagedClientSpi#backend()} matches the resolved {@link KernelBackend}.
     */
    final class SpiHolder {
        private SpiHolder() {}

        static final UCCatalogManagedClientSpi INSTANCE = SpiLoader.loadFor(
            UCCatalogManagedClientSpi.class,
            UCCatalogManagedClientSpi::backend,
            KernelBackend.resolve().id());
    }

    /**
     * Load a snapshot of the catalog-managed table, optionally at a version or timestamp.
     *
     * @throws VersionToLoadAfterLatestCommitException if the requested version exceeds UC's latest
     *     ratified version
     */
    Snapshot loadSnapshot(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            Optional<Long> versionOpt,
            Optional<Long> timestampOpt);

    /**
     * Loads a snapshot tagged with a non-null native metrics correlation ID; empty means none.
     * Backends without native metric reporting ignore the ID.
     */
    default Snapshot loadSnapshot(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            Optional<Long> versionOpt,
            Optional<Long> timestampOpt,
            String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        return loadSnapshot(engine, tableId, tablePath, tableIdentifier, versionOpt, timestampOpt);
    }

    /**
     * Load the latest snapshot from a non-null, connector-validated latest snapshot hint.
     *
     * <p>Backends without hint support use the authoritative latest catalog load path.
     */
    default Snapshot loadSnapshotFromSnapshotHint(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            SnapshotHint snapshotHint) {
        Objects.requireNonNull(snapshotHint, "snapshotHint is null");
        return loadSnapshot(
            engine, tableId, tablePath, tableIdentifier, Optional.empty(), Optional.empty());
    }

    /**
     * Loads a hinted snapshot tagged with a non-null native metrics correlation ID.
     * Empty means none. Backends without native metric reporting ignore the ID.
     */
    default Snapshot loadSnapshotFromSnapshotHint(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            SnapshotHint snapshotHint,
            String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        return loadSnapshotFromSnapshotHint(
            engine, tableId, tablePath, tableIdentifier, snapshotHint);
    }

    /**
     * Incrementally load the latest snapshot from an existing open snapshot.
     *
     * <p>The table path and starting version are taken from {@code existingSnapshot}. The catalog
     * is queried only for commits starting at the next version.
     */
    default Snapshot loadSnapshotFrom(
            Engine engine,
            Snapshot existingSnapshot,
            String tableId,
            UCTableIdentifier tableIdentifier) {
        return loadSnapshotFrom(
            engine, existingSnapshot, tableId, tableIdentifier, Optional.empty());
    }

    /**
     * Incrementally load a snapshot at {@code versionOpt}, or the latest snapshot when empty.
     * The requested version must not be older than {@code existingSnapshot}.
     *
     * @throws VersionToLoadAfterLatestCommitException if the requested version exceeds UC's latest
     *     ratified version
     *
     * <p>For a complete snapshot hint, use {@code loadSnapshotFromSnapshotHint} instead.
     * The hint already supplies the state needed to construct a snapshot without Kernel I/O;
     * the native incremental builder does not support combining it with an existing snapshot.
     */
    Snapshot loadSnapshotFrom(
            Engine engine,
            Snapshot existingSnapshot,
            String tableId,
            UCTableIdentifier tableIdentifier,
            Optional<Long> versionOpt);

    /**
     * Load a range of commits for action reads on the catalog-managed table.
     *
     * @throws VersionToLoadAfterLatestCommitException if an explicit start or end version exceeds
     *     UC's latest ratified version
     */
    CommitRange loadCommitRange(
            Engine engine,
            String tableId,
            String tablePath,
            UCTableIdentifier tableIdentifier,
            UCLoadCommitRangeOptions options);

    /**
     * Build a CREATE TABLE transaction for a UC-managed table.
     *
     * <p>Parameter order matches the kerneljvm shaded equivalent:
     * {@code (ucTableId, tablePath, schema, engineInfo)}, with {@code tableIdentifier} appended.
     * <b>Do not change this order silently</b> -- the four leading typed args (3 String + 1
     * StructType) mean any swap is a positional silent assignment, which would attribute the
     * wrong UC table id to the catalog and the wrong path to the kernel.
     *
     * @param tableIdentifier the table's catalog / schema / name, required because the catalog
     *     committer identifies the table to UC by those three components in addition to
     *     {@code ucTableId}.
     */
    CreateTableTransactionBuilder buildCreateTableTransaction(
            String ucTableId,
            String tablePath,
            StructType schema,
            String engineInfo,
            UCTableIdentifier tableIdentifier);
}
