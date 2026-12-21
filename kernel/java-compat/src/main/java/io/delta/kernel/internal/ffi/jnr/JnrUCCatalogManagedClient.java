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

import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.TableManager;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.types.StructType;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCLoadCommitRangeOptions;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import io.delta.kernel.utils.FileStatus;

import io.delta.kernel.nativeapi.CatalogCommitCallback;
import io.delta.kernel.nativeapi.CatalogCommitRequest;
import io.delta.kernel.nativeapi.CatalogCommitterFactory;

import org.apache.hadoop.fs.Path;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;

import kerneljvm.io.delta.storage.commit.Commit;
import kerneljvm.io.delta.storage.commit.GetCommitsResponse;
import kerneljvm.io.delta.storage.commit.TableIdentifier;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorException;

/**
 * JNR-backend {@link UCCatalogManagedClient}.
 *
 * <p>TODO(unified-kernel): this orchestration (ratified-commit fetch, {@link ParsedLogData}
 * assembly, committer wiring, {@code TableManager.loadSnapshot(...).withLogData(...)...build})
 * is a Java-side re-implementation of the Rust kernel's {@code UCKernelClient::load_snapshot}.
 * The Rust kernel already owns this logic, but it is not yet exposed over FFI -- only the UC
 * committer path is ({@code get_uc_commit_client} / {@code get_uc_committer}). Once the Rust
 * {@code UCKernelClient} load / create-table entry points are plumbed through the FFI, this
 * class should collapse to a thin downcall into that kernel client (passing the
 * {@link UCClient} down as the transport the kernel calls back into), and the Java
 * orchestration below should be deleted.
 *
 * <p>UC metadata fetch and {@link ParsedLogData} assembly run in Java (mirroring the Java
 * kernel client). Snapshot construction and catalog commits use the Rust kernel via
 * {@link TableManager} and {@link CatalogCommitterFactory}.
 */
public final class JnrUCCatalogManagedClient implements UCCatalogManagedClient {

    private final UCClient ucClient;

    private JnrUCCatalogManagedClient(UCClient ucClient) {
        this.ucClient = ucClient;
    }

    /**
     * Build a JNR-backed client from the opaque {@code ucClient} (must be a kerneljvm
     * {@link UCClient}).
     */
    public static JnrUCCatalogManagedClient construct(Object ucClient) {
        return new JnrUCCatalogManagedClient(requireUcClient(ucClient));
    }

    /**
     * Validate and return the kerneljvm {@link UCClient} carried by the wrapper ctor.
     */
    public static UCClient requireUcClient(Object ucClient) {
        Objects.requireNonNull(ucClient, "ucClient");
        if (!(ucClient instanceof UCClient)) {
            throw new IllegalArgumentException(
                "Expected kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient, got: "
                    + ucClient.getClass().getName());
        }
        return (UCClient) ucClient;
    }

    @Override
    public Snapshot loadSnapshot(
            Engine engine,
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier,
            Optional<Long> versionOpt,
            Optional<Long> timestampOpt) {
        return loadSnapshot(
            engine, ucTableId, tablePath, ucTableIdentifier, versionOpt, timestampOpt, "");
    }

    @Override
    public Snapshot loadSnapshot(
            Engine engine,
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier,
            Optional<Long> versionOpt,
            Optional<Long> timestampOpt,
            String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(ucTableId, "ucTableId");
        Objects.requireNonNull(tablePath, "tablePath");
        Objects.requireNonNull(ucTableIdentifier, "ucTableIdentifier");
        Objects.requireNonNull(versionOpt, "versionOpt");
        Objects.requireNonNull(timestampOpt, "timestampOpt");
        if (versionOpt.isPresent() && versionOpt.get() < 0) {
            throw new IllegalArgumentException("version must be non-negative");
        }
        if (versionOpt.isPresent() && timestampOpt.isPresent()) {
            throw new IllegalArgumentException("cannot provide both timestamp and version");
        }
        if (timestampOpt.isPresent()) {
            throw new UnsupportedOperationException(
                "Timestamp time travel for catalog-managed snapshots is not yet supported on the "
                    + "JNR backend. Use atVersion or load the latest snapshot.");
        }

        GetCommitsResponse response = getRatifiedCommitsFromUC(
            ucClient, ucTableId, tablePath, Optional.empty(), versionOpt,
            toStorageTableIdentifier(ucTableIdentifier));
        long maxUcTableVersion = response.getLatestTableVersion();

        versionOpt.ifPresent(
            version -> validateTimeTravelVersionNotPastMax(ucTableId, version, maxUcTableVersion));

        List<ParsedLogData> logData =
            getSortedKernelParsedDeltaDataFromRatifiedCommits(ucTableId, response.getCommits());

        SnapshotBuilder snapshotBuilder = TableManager.loadSnapshot(tablePath)
            .withCorrelationId(correlationId);
        if (versionOpt.isPresent()) {
            snapshotBuilder = snapshotBuilder.atVersion(versionOpt.get());
        }

        Committer committer = createCommitter(ucClient, ucTableId, tablePath, ucTableIdentifier);
        Snapshot snapshot = snapshotBuilder
            .withCommitter(committer)
            .withLogData(logData)
            .withMaxCatalogVersion(maxUcTableVersion)
            .build(engine);
        // Promote to the dropin SnapshotImpl so consumers that downcast the loaded snapshot
        // to (SnapshotImpl) keep working. The deferred TableManager.loadSnapshot(String) builder
        // already wraps at build(engine), so this is a belt-and-suspenders no-op here; kept for
        // symmetry with the JVM impl, where the wrap of a raw JvmSnapshot is load-bearing.
        return io.delta.kernel.internal.Snapshots.wrap(snapshot);
    }

    @Override
    public Snapshot loadSnapshotFromSnapshotHint(
            Engine engine,
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier,
            SnapshotHint snapshotHint) {
        return loadSnapshotFromSnapshotHint(
            engine, ucTableId, tablePath, ucTableIdentifier, snapshotHint, "");
    }

    @Override
    public Snapshot loadSnapshotFromSnapshotHint(
            Engine engine,
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier,
            SnapshotHint snapshotHint,
            String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        Objects.requireNonNull(snapshotHint, "snapshotHint is null");
        Committer committer =
            createCommitter(ucClient, ucTableId, tablePath, ucTableIdentifier);
        Snapshot snapshot = TableManager.loadSnapshot(tablePath)
            .withCorrelationId(correlationId)
            .withCommitter(committer)
            .withMaxCatalogVersion(snapshotHint.getVersion())
            .withSnapshotHint(snapshotHint)
            .build(engine);
        return io.delta.kernel.internal.Snapshots.wrap(snapshot);
    }

    @Override
    public Snapshot loadSnapshotFrom(
            Engine engine,
            Snapshot existingSnapshot,
            String ucTableId,
            UCTableIdentifier ucTableIdentifier,
            Optional<Long> versionOpt) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(existingSnapshot, "existingSnapshot");
        Objects.requireNonNull(ucTableId, "ucTableId");
        Objects.requireNonNull(ucTableIdentifier, "ucTableIdentifier");
        Objects.requireNonNull(versionOpt, "versionOpt");
        if (versionOpt.isPresent() && versionOpt.get() < 0) {
            throw new IllegalArgumentException("version must be non-negative");
        }

        try (SnapshotBuilder snapshotBuilder =
                 TableManager.builderFrom(engine, existingSnapshot)) {
            String snapshotTableId = existingSnapshot.getTableProperties()
                .get(UCCatalogManagedClient.UC_TABLE_ID_KEY);
            if (!ucTableId.equals(snapshotTableId)) {
                throw new IllegalArgumentException(String.format(
                    "Cannot incrementally load UC table %s from a snapshot for UC table %s",
                    ucTableId,
                    snapshotTableId));
            }
            long existingVersion = existingSnapshot.getVersion();
            String tablePath = existingSnapshot.getPath();
            if (versionOpt.isPresent() && versionOpt.get() < existingVersion) {
                throw new IllegalArgumentException(String.format(
                    "Cannot incrementally load table version %s from existing version %s",
                    versionOpt.get(),
                    existingVersion));
            }
            if (versionOpt.isPresent() && versionOpt.get() == existingVersion) {
                Snapshot snapshot = snapshotBuilder
                    .atVersion(existingVersion)
                    .withCommitter(
                        createCommitter(ucClient, ucTableId, tablePath, ucTableIdentifier))
                    .withMaxCatalogVersion(existingVersion)
                    .build(engine);
                return io.delta.kernel.internal.Snapshots.wrap(snapshot);
            }
            long startVersion = Math.addExact(existingVersion, 1L);
            GetCommitsResponse response = getRatifiedCommitsFromUC(
                ucClient,
                ucTableId,
                tablePath,
                Optional.of(startVersion),
                versionOpt,
                toStorageTableIdentifier(ucTableIdentifier));
            long maxUcTableVersion = response.getLatestTableVersion();
            // A regressing catalog response is not a request for a future version.
            if (!versionOpt.isPresent() && existingVersion > maxUcTableVersion) {
                throw new IllegalArgumentException(String.format(
                    "[%s] Cannot load table version %s as the latest version ratified by UC is %s",
                    ucTableId, existingVersion, maxUcTableVersion));
            }
            versionOpt.ifPresent(version ->
                validateTimeTravelVersionNotPastMax(ucTableId, version, maxUcTableVersion));
            List<ParsedLogData> logData =
                getSortedKernelParsedDeltaDataFromRatifiedCommits(
                    ucTableId, response.getCommits());
            Committer committer =
                createCommitter(ucClient, ucTableId, tablePath, ucTableIdentifier);

            versionOpt.ifPresent(snapshotBuilder::atVersion);
            Snapshot snapshot = snapshotBuilder
                .withCommitter(committer)
                .withLogData(logData)
                .withMaxCatalogVersion(maxUcTableVersion)
                .build(engine);
            return io.delta.kernel.internal.Snapshots.wrap(snapshot);
        }
    }

    @Override
    public CommitRange loadCommitRange(
            Engine engine,
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier,
            UCLoadCommitRangeOptions options) {
        Objects.requireNonNull(engine, "engine");
        return prepareCommitRange(ucTableId, tablePath, ucTableIdentifier, options).build(engine);
    }

    private CommitRangeBuilder prepareCommitRange(
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier,
            UCLoadCommitRangeOptions options) {
        Objects.requireNonNull(ucTableId, "ucTableId");
        Objects.requireNonNull(tablePath, "tablePath");
        Objects.requireNonNull(ucTableIdentifier, "ucTableIdentifier");
        Objects.requireNonNull(options, "options");
        Optional<Long> startVersionOpt = options.getStartVersionOpt();
        Optional<Long> startTimestampOpt = options.getStartTimestampOpt();
        Optional<Long> endVersionOpt = options.getEndVersionOpt();
        Optional<Long> endTimestampOpt = options.getEndTimestampOpt();
        if (startVersionOpt.isPresent() && startTimestampOpt.isPresent()) {
            throw new IllegalArgumentException(
                "Cannot provide both a start timestamp and start version");
        }
        if (endVersionOpt.isPresent() && endTimestampOpt.isPresent()) {
            throw new IllegalArgumentException(
                "Cannot provide both an end timestamp and end version");
        }
        if (!startVersionOpt.isPresent() && !startTimestampOpt.isPresent()) {
            throw new IllegalArgumentException(
                "Must provide either a start timestamp or start version");
        }
        if (startVersionOpt.isPresent()
                && endVersionOpt.isPresent()
                && startVersionOpt.get() > endVersionOpt.get()) {
            throw new IllegalArgumentException(
                "Cannot provide a start version greater than the end version");
        }
        if (startTimestampOpt.isPresent()
                && endTimestampOpt.isPresent()
                && startTimestampOpt.get() > endTimestampOpt.get()) {
            throw new IllegalArgumentException(
                "Cannot provide a start timestamp greater than the end timestamp");
        }
        if (startTimestampOpt.isPresent() || endTimestampOpt.isPresent()) {
            throw new UnsupportedOperationException(
                "Timestamp boundaries for catalog-managed commit ranges are not yet supported "
                    + "on the JNR backend. Use version boundaries.");
        }

        GetCommitsResponse response = getRatifiedCommitsFromUC(
            ucClient,
            ucTableId,
            tablePath,
            startVersionOpt,
            endVersionOpt,
            toStorageTableIdentifier(ucTableIdentifier));
        long maxUcTableVersion = response.getLatestTableVersion();
        validateCommitRangeVersionBoundaries(
            ucTableId, startVersionOpt, endVersionOpt, maxUcTableVersion);
        List<ParsedLogData> logData =
            getSortedKernelParsedDeltaDataFromRatifiedCommits(
                ucTableId, response.getCommits());

        CommitRangeBuilder.CommitBoundary startBoundary =
            CommitRangeBuilder.CommitBoundary.atVersion(startVersionOpt.get());
        CommitRangeBuilder builder =
            TableManager.loadCommitRange(tablePath, startBoundary)
                .withMaxCatalogVersion(maxUcTableVersion);
        if (endVersionOpt.isPresent()) {
            builder = builder.withEndBoundary(
                CommitRangeBuilder.CommitBoundary.atVersion(
                    endVersionOpt.get()));
        }
        if (options.getCommitRangeValidationOpt().isPresent()) {
            builder = builder.withCommitRangeValidation(
                options.getCommitRangeValidationOpt().get());
        }
        if (options.getFailOnDataLossOpt().isPresent()) {
            builder = builder.withFailOnDataLoss(options.getFailOnDataLossOpt().get());
        }
        return builder.withLogData(logData);
    }

    @Override
    public CreateTableTransactionBuilder buildCreateTableTransaction(
            String ucTableId,
            String tablePath,
            StructType schema,
            String engineInfo,
            UCTableIdentifier tableIdentifier) {
        Objects.requireNonNull(ucClient, "ucClient");
        Objects.requireNonNull(ucTableId, "ucTableId");
        Objects.requireNonNull(tablePath, "tablePath");
        Objects.requireNonNull(schema, "schema");
        Objects.requireNonNull(engineInfo, "engineInfo");
        Objects.requireNonNull(tableIdentifier, "tableIdentifier");

        return TableManager.buildCreateTableTransaction(tablePath, schema, engineInfo)
            .withCommitter(createCommitter(ucClient, ucTableId, tablePath, tableIdentifier))
            .withTableProperties(
                UCCatalogManagedClient.getRequiredTablePropertiesForCreate(ucTableId));
    }

    // === UC commit adapter ====================================================

    static Committer createCommitter(
            UCClient ucClient,
            String ucTableId,
            String tablePath,
            UCTableIdentifier ucTableIdentifier) {
        return CatalogCommitterFactory.fromCallback(
            ucTableId,
            ucTableIdentifier.getCatalogName(),
            ucTableIdentifier.getSchemaName(),
            ucTableIdentifier.getTableName(),
            tablePath,
            toCommitCallback(ucClient, ucTableId, tablePath, Optional.of(ucTableIdentifier)));
    }

    static CatalogCommitCallback toCommitCallback(
            UCClient ucClient,
            String ucTableId,
            String tablePath,
            Optional<UCTableIdentifier> ucTableIdentifier) {
        Objects.requireNonNull(ucClient, "ucClient");
        Objects.requireNonNull(ucTableId, "ucTableId");
        Objects.requireNonNull(tablePath, "tablePath");
        Objects.requireNonNull(ucTableIdentifier, "ucTableIdentifier");
        URI tableUri = new Path(tablePath).toUri();
        TableIdentifier storageId = ucTableIdentifier
            .map(JnrUCCatalogManagedClient::toStorageTableIdentifier)
            .orElse(null);

        return request -> {
            try {
                Optional<Commit> commitPayload = Optional.empty();
                if (request.getStagedCommit().isPresent()) {
                    CatalogCommitRequest.StagedCommit staged = request.getStagedCommit().get();
                    commitPayload = Optional.of(new Commit(
                        staged.getVersion(),
                        stagedCommitToHadoopFileStatus(tablePath, staged),
                        staged.getTimestamp()));
                }
                OptionalLong lbv = request.getLatestBackfilledVersion();
                Optional<Long> backfillOpt = lbv.isPresent()
                    ? Optional.of(lbv.getAsLong())
                    : Optional.empty();

                ucClient.commit(
                    ucTableId,
                    tableUri,
                    storageId,
                    commitPayload,
                    backfillOpt,
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Optional.empty(),
                    Collections.emptyList(),
                    Optional.empty());
                return null;
            } catch (kerneljvm.io.delta.storage.commit.CommitFailedException e) {
                return e.getMessage();
            } catch (IOException e) {
                return e.getMessage();
            } catch (UCCommitCoordinatorException e) {
                return e.getMessage();
            }
        };
    }

    // === UC metadata helpers ==================================================

    private static GetCommitsResponse getRatifiedCommitsFromUC(
            UCClient ucClient,
            String ucTableId,
            String tablePath,
            Optional<Long> startVersionOpt,
            Optional<Long> endVersionOpt,
            TableIdentifier tableIdentifier) {
        Objects.requireNonNull(tableIdentifier, "tableIdentifier");
        try {
            return ucClient.getCommits(
                ucTableId,
                new Path(tablePath).toUri(),
                tableIdentifier,
                startVersionOpt,
                endVersionOpt);
        } catch (IOException ex) {
            throw new UncheckedIOException(ex);
        } catch (UCCommitCoordinatorException ex) {
            throw new RuntimeException(ex);
        }
    }

    static List<ParsedLogData> getSortedKernelParsedDeltaDataFromRatifiedCommits(
            String ucTableId, List<Commit> commits) {
        Objects.requireNonNull(ucTableId, "ucTableId");
        Objects.requireNonNull(commits, "commits");
        return commits.stream()
            .sorted(Comparator.comparingLong(Commit::getVersion))
            .map(commit -> ParsedCatalogCommitData.forFileStatus(
                hadoopFileStatusToKernelFileStatus(commit.getFileStatus())))
            .collect(Collectors.toCollection(ArrayList::new));
    }

    private static void validateTimeTravelVersionNotPastMax(
            String ucTableId, long tableVersionToLoad, long maxRatifiedVersion) {
        if (tableVersionToLoad > maxRatifiedVersion) {
            throw new VersionToLoadAfterLatestCommitException(String.format(
                "[%s] Cannot load table version %s as the latest version ratified by UC is %s",
                ucTableId, tableVersionToLoad, maxRatifiedVersion));
        }
    }

    private static void validateCommitRangeVersionBoundaries(
            String ucTableId,
            Optional<Long> startVersionOpt,
            Optional<Long> endVersionOpt,
            long maxRatifiedVersion) {
        validateCommitRangeVersionBoundary(
            ucTableId, "start", startVersionOpt, maxRatifiedVersion);
        validateCommitRangeVersionBoundary(
            ucTableId, "end", endVersionOpt, maxRatifiedVersion);
    }

    private static void validateCommitRangeVersionBoundary(
            String ucTableId,
            String boundaryName,
            Optional<Long> versionOpt,
            long maxRatifiedVersion) {
        if (versionOpt.isPresent() && versionOpt.get() > maxRatifiedVersion) {
            throw new VersionToLoadAfterLatestCommitException(String.format(
                "[%s] Cannot load commit range with %s version %d as the latest version "
                    + "ratified by UC is %d",
                ucTableId,
                boundaryName,
                versionOpt.get(),
                maxRatifiedVersion));
        }
    }

    static TableIdentifier toStorageTableIdentifier(UCTableIdentifier id) {
        Objects.requireNonNull(id, "id");
        return new TableIdentifier(
            new String[] {id.getCatalogName(), id.getSchemaName()}, id.getTableName());
    }

    private static FileStatus hadoopFileStatusToKernelFileStatus(
            org.apache.hadoop.fs.FileStatus hadoopFs) {
        return FileStatus.of(
            hadoopFs.getPath().toString(),
            hadoopFs.getLen(),
            hadoopFs.getModificationTime());
    }

    private static org.apache.hadoop.fs.FileStatus stagedCommitToHadoopFileStatus(
            String tablePath, CatalogCommitRequest.StagedCommit staged) {
        String fileName = staged.getFileName();
        Path path;
        if (fileName.contains("://") || fileName.startsWith("/")) {
            path = new Path(fileName);
        } else {
            path = new Path(new Path(tablePath, "_delta_log"), fileName);
        }
        return new org.apache.hadoop.fs.FileStatus(
            staged.getFileSize(),
            false,
            1,
            128 * 1024 * 1024,
            staged.getFileModificationTimestamp(),
            staged.getFileModificationTimestamp(),
            org.apache.hadoop.fs.permission.FsPermission.getFileDefault(),
            "unknown",
            "unknown",
            path);
    }
}
