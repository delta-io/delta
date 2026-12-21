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

import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitFileStatus;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.metrics.KernelMetricEvent;
import io.delta.kernel.metrics.KernelMetrics;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.Transaction;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCLoadCommitRangeOptions;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import io.delta.kernel.utils.CloseableIterator;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;

import io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl;
import io.delta.kernel.internal.jvm.JvmDefaultEngine;
import io.delta.kernel.internal.jvm.JvmUCCatalogManagedClient;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.util.JnrOnly;

import kerneljvm.io.delta.storage.commit.Commit;
import kerneljvm.io.delta.storage.commit.GetCommitsResponse;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
class JnrUCCatalogManagedClientTest {

    /** UC table ids are UUIDs -- the catalog committer parses them as one. */
    static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
    private static final String OTHER_TABLE_ID = "2a3b4c5d-6e7f-4a8b-9c0d-1e2f3a4b5c6d";
    private static final String STAGED_COMMIT_UUID =
        "00000000-0000-0000-0000-000000000000";

    private static final List<KernelMetricEvent> METRIC_EVENTS = new CopyOnWriteArrayList<>();

    @BeforeAll
    static void bindMetrics() {
        KernelMetrics.bind(METRIC_EVENTS::add);
    }

    @Test
    void correlatedSnapshotAndHintLoadsReachNativeMetrics(@TempDir Path tempDir)
            throws IOException {
        Path deltaFile = writeCatalogManagedV0Table(tempDir);
        Commit commit = catalogCommit(0L, deltaFile);
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit), new AtomicLong(0L), new ArrayList<>());
        String tablePath = tempDir.toString();
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
        METRIC_EVENTS.clear();
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = client.loadSnapshot(
                 engine, TABLE_ID, tablePath, tableIdentifier(),
                 Optional.empty(), Optional.empty(), "uc-load")) {
            SnapshotHint hint = snapshotHint(snapshot, deltaFile, true);
            try (Snapshot hinted = client.loadSnapshotFromSnapshotHint(
                engine, TABLE_ID, tablePath, tableIdentifier(), hint, "uc-hint")) {
                assertEquals(0, hinted.getVersion());
            }
        }
        List<KernelMetricEvent.SnapshotBuildSuccess> snapshots = METRIC_EVENTS.stream()
            .filter(KernelMetricEvent.SnapshotBuildSuccess.class::isInstance)
            .map(KernelMetricEvent.SnapshotBuildSuccess.class::cast).toList();
        assertEquals(List.of(Optional.of("uc-load"), Optional.of("uc-hint")),
            snapshots.stream().map(KernelMetricEvent.SnapshotBuildSuccess::correlationId).toList());
        assertEquals(2, snapshots.stream()
            .map(KernelMetricEvent.SnapshotBuildSuccess::operationId).distinct().count());
    }

    @Test
    void requireUcClientRejectsNonUcClient() {
        assertThrows(
            IllegalArgumentException.class,
            () -> JnrUCCatalogManagedClient.requireUcClient("x"));
    }

    @Test
    void loadSnapshotRejectsTimestampTimeTravel(@TempDir Path tempDir) {
        UCClient ucClient = stubUcClient(Collections.emptyList(), 0L);
        JnrUCCatalogManagedClient client = JnrUCCatalogManagedClient.construct(ucClient);
        String tablePath = tempDir.resolve("t").toString();
        try (Engine engine = DefaultEngine.create(tablePath)) {
            assertThrows(
                UnsupportedOperationException.class,
                () -> client.loadSnapshot(
                    engine,
                    TABLE_ID,
                    tablePath,
                    tableIdentifier(),
                    Optional.empty(),
                    Optional.of(1L)));
        }
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 5L})
    void loadSnapshotRejectsVersionPastCatalogMax(long version, @TempDir Path tempDir) {
        UCClient ucClient = stubUcClient(Collections.emptyList(), 0L);
        JnrUCCatalogManagedClient client = JnrUCCatalogManagedClient.construct(ucClient);
        String tablePath = tempDir.resolve("t").toString();
        try (Engine engine = DefaultEngine.create(tablePath)) {
            VersionToLoadAfterLatestCommitException error = assertThrows(
                VersionToLoadAfterLatestCommitException.class,
                () -> client.loadSnapshot(
                    engine,
                    TABLE_ID,
                    tablePath,
                    tableIdentifier(),
                    Optional.of(version),
                    Optional.empty()));
            assertTrue(error.getMessage().contains("latest version ratified by UC is 0"));
        }
    }

    @Test
    void parsedLogDataConversionWrapsCatalogCommits() {
        FileStatus hadoopFs = new FileStatus(
            10L,
            false,
            1,
            128 * 1024 * 1024,
            123L,
            123L,
            org.apache.hadoop.fs.permission.FsPermission.getFileDefault(),
            "unknown",
            "unknown",
            new org.apache.hadoop.fs.Path(
                "file:/tmp/t/_delta_log/_staged_commits/" + stagedCommitFileName(0L)));
        Commit commit = new Commit(0L, hadoopFs, 123L);

        List<io.delta.kernel.internal.files.ParsedLogData> parsed =
            JnrUCCatalogManagedClient.getSortedKernelParsedDeltaDataFromRatifiedCommits(
                TABLE_ID, Collections.singletonList(commit));

        assertEquals(1, parsed.size());
        assertInstanceOf(ParsedCatalogCommitData.class, parsed.get(0));
        assertEquals(0L, parsed.get(0).getVersion());
    }

    @Test
    void wrapperLoadSnapshotBuildsFromUcCommits(@TempDir Path tempDir) throws IOException {
        Path tableDir = tempDir.resolve("cm_table");
        Path deltaFile = writeCatalogManagedV0Table(tableDir);
        String tablePath = tableDir.toString();
        FileStatus hadoopFs = new FileStatus(
            Files.size(deltaFile),
            false,
            1,
            128 * 1024 * 1024,
            Files.getLastModifiedTime(deltaFile).toMillis(),
            Files.getLastModifiedTime(deltaFile).toMillis(),
            org.apache.hadoop.fs.permission.FsPermission.getFileDefault(),
            "unknown",
            "unknown",
            new org.apache.hadoop.fs.Path(deltaFile.toString()));
        Commit commit = new Commit(0L, hadoopFs, 1612345678L);
        AtomicReference<String> getCommitsTableId = new AtomicReference<>();
        UCClient ucClient = recordingUcClient(getCommitsTableId, commit);

        try (Engine engine = DefaultEngine.create(tablePath)) {
            UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
            try (Snapshot snapshot = client.loadSnapshot(
                engine,
                TABLE_ID,
                tablePath,
                tableIdentifier(),
                Optional.empty(),
                Optional.empty())) {
                assertEquals(0L, snapshot.getVersion());
                assertEquals(TABLE_ID, getCommitsTableId.get());
                // loadSnapshot must return a dropin SnapshotImpl: callers that downcast the
                // result to (SnapshotImpl) would otherwise hit ClassCastException at runtime.
                assertInstanceOf(
                    io.delta.kernel.internal.SnapshotImpl.class, snapshot);
            }
        }
    }

    @Test
    void loadSnapshotUsesLatestHintWithoutAuthoritativeRetry(@TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("hinted_table");
        Path deltaFile = writeCatalogManagedV0Table(tableDir);
        Commit commit = catalogCommit(0L, deltaFile);
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot authoritative = client.loadSnapshot(
                 engine,
                 TABLE_ID,
                 tablePath,
                 tableIdentifier(),
                 Optional.empty(),
                 Optional.empty())) {
            SnapshotHint hint = snapshotHint(authoritative, deltaFile, true);
            requestedStartVersions.clear();

            try (Snapshot hinted = client.loadSnapshotFromSnapshotHint(
                engine,
                TABLE_ID,
                tablePath,
                tableIdentifier(),
                hint)) {
                assertEquals(0L, hinted.getVersion());
                assertInstanceOf(io.delta.kernel.internal.SnapshotImpl.class, hinted);
                assertNotNull(hinted.getCommitter());
            }
        }

        assertEquals(Collections.emptyList(), requestedStartVersions);
    }

    @Test
    void loadSnapshotFromSnapshotHintRejectsNull(@TempDir Path tempDir) {
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            Collections.emptyList(), new AtomicLong(0L), requestedStartVersions);
        String tablePath = tempDir.toString();
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);

        try (Engine engine = DefaultEngine.create(tablePath)) {
            NullPointerException error = assertThrows(
                NullPointerException.class,
                () -> client.loadSnapshotFromSnapshotHint(
                    engine, TABLE_ID, tablePath, tableIdentifier(), null));
            assertEquals("snapshotHint is null", error.getMessage());
        }

        assertEquals(Collections.emptyList(), requestedStartVersions);
    }

    @Test
    void jvmHintLoadUsesAuthoritativeCatalogPath(@TempDir Path tempDir) throws IOException {
        Path deltaFile = writeCatalogManagedV0Table(tempDir);
        // JVM discovery needs a published commit to identify the catalog-managed protocol.
        Files.copy(deltaFile, tempDir.resolve("_delta_log/00000000000000000000.json"));
        List<Commit> commits = new ArrayList<>();
        commits.add(catalogCommit(0L, deltaFile));
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(commits, latestVersion, requestedStartVersions);
        UCCatalogManagedClient client = JvmUCCatalogManagedClient.construct(ucClient);
        String tablePath = tempDir.toString();

        try (Engine engine = new JvmDefaultEngine(new Configuration());
             Snapshot initial = client.loadSnapshot(
                 engine, TABLE_ID, tablePath, tableIdentifier(),
                 Optional.empty(), Optional.empty())) {
            SnapshotHint hint = snapshotHint(initial, deltaFile, true);
            // UC can advance after validation; the JVM backend must discover its latest state.
            commits.add(catalogCommit(1L, writeCatalogManagedCommit(tempDir, 1L)));
            latestVersion.set(1L);
            requestedStartVersions.clear();

            try (Snapshot loaded = client.loadSnapshotFromSnapshotHint(
                engine, TABLE_ID, tablePath, tableIdentifier(), hint)) {
                assertEquals(1L, loaded.getVersion());
            }
            assertEquals(List.of(Optional.empty()), requestedStartVersions);
        }
    }

    @Test
    void loadSnapshotSurfacesHintFailureWithoutAuthoritativeRetry(@TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("invalid_hint_table");
        Path deltaFile = writeCatalogManagedV0Table(tableDir);
        Commit commit = catalogCommit(0L, deltaFile);
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot authoritative = client.loadSnapshot(
                 engine,
                 TABLE_ID,
                 tablePath,
                 tableIdentifier(),
                 Optional.empty(),
                 Optional.empty())) {
            SnapshotHint validHint = snapshotHint(authoritative, deltaFile, true);
            SnapshotHint invalidHint = new SnapshotHint(
                validHint.getVersion() + 1L,
                true,
                validHint.getLogFiles(),
                validHint.getProtocol(),
                validHint.getMetadata(),
                validHint.getLastCheckpoint(),
                validHint.getCrc());
            requestedStartVersions.clear();

            assertThrows(
                KernelException.class,
                () -> client.loadSnapshotFromSnapshotHint(
                    engine,
                    TABLE_ID,
                    tablePath,
                    tableIdentifier(),
                    invalidHint));
        }

        assertEquals(Collections.emptyList(), requestedStartVersions);
    }

    @Test
    void loadCommitRangeReadsCatalogStagedCommits(@TempDir Path tempDir) throws Exception {
        Path tableDir = tempDir.resolve("commit_range_table");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        Commit commit1 = catalogCommit(1L, writeCatalogManagedCommit(tableDir, 1L));
        AtomicLong latestVersion = new AtomicLong(1L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0, commit1), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();

        try (Engine engine = DefaultEngine.create(tablePath);
             JnrCommitRange range = (JnrCommitRange) UCCatalogManagedClient.create(ucClient)
                 .loadCommitRange(
                     engine,
                     TABLE_ID,
                     tablePath,
                     tableIdentifier(),
                     new UCLoadCommitRangeOptions(
                         Optional.of(0L), Optional.empty(), Optional.of(1L), Optional.empty(),
                         Optional.empty(), Optional.empty()));
             CloseableIterator<CommitActions> commits = range.commits(
                 Set.of(io.delta.unified_kernel.CommitRange.DeltaAction.COMMIT_INFO))) {
            List<Long> versions = new ArrayList<>();
            while (commits.hasNext()) {
                try (CommitActions commit = commits.next()) {
                    versions.add(commit.getVersion());
                }
            }
            assertEquals(List.of(0L, 1L), versions);
        }

        assertEquals(List.of(Optional.of(0L)), requestedStartVersions);
    }

    @Test
    void catalogCursorIncludesStagedTailAndHonorsWatermark(@TempDir Path table) throws Exception {
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(table));
        var staged = writeCatalogManagedCommit(table, 1L);
        Commit commit1 = catalogCommit(1L, staged);
        Files.writeString(table.resolve("_delta_log/00000000000000000002.json"), "{}\n");
        var requestedStarts = new ArrayList<Optional<Long>>();
        var client = UCCatalogManagedClient.create(rangeFilteringUcClient(
            List.of(commit0, commit1), new AtomicLong(1L), requestedStarts));
        var options = new UCLoadCommitRangeOptions(
            Optional.of(0L), Optional.empty(), Optional.empty(), Optional.empty(),
            Optional.of(false), Optional.empty());

        try (Engine engine = DefaultEngine.create(table.toString());
             var files = client.loadCommitRange(
                 engine, TABLE_ID, table.toString(), tableIdentifier(), options).getCommitFiles()) {
            assertEquals(0L, files.next().getVersion());
            var last = files.next();
            assertEquals(1L, last.getVersion());
            assertTrue(last.getFileStatus().getPath().endsWith(staged.getFileName().toString()));
            assertFalse(files.hasNext());
        }
        assertEquals(List.of(Optional.of(0L)), requestedStarts);
    }

    @ParameterizedTest
    @CsvSource({
        "true, true, true", "true, false, true",
        "false, true, true", "false, false, true",
        "true, true, false", "true, false, false",
        "false, true, false", "false, false, false"
    })
    void loadCommitRangeOptionsControlGapValidation(
            boolean validation, boolean failOnDataLoss, boolean bounded, @TempDir Path tempDir)
            throws Exception {
        Path commit0 = writeCatalogManagedV0Table(tempDir);
        Files.move(commit0, tempDir.resolve("_delta_log/00000000000000000000.json"));
        Commit commit2 = catalogCommit(2L, writeCatalogManagedCommit(tempDir, 2L));
        // Version 3 exists in storage but is not yet ratified by UC.
        Files.move(writeCatalogManagedCommit(tempDir, 3L),
            tempDir.resolve("_delta_log/00000000000000000003.json"));
        UCCatalogManagedClient client =
            UCCatalogManagedClient.create(stubUcClient(List.of(commit2), 2L));
        UCLoadCommitRangeOptions options = new UCLoadCommitRangeOptions(
            Optional.of(0L), Optional.empty(), bounded ? Optional.of(2L) : Optional.empty(),
            Optional.empty(), Optional.of(validation), Optional.of(failOnDataLoss));

        try (Engine engine = DefaultEngine.create(tempDir.toString())) {
            if (validation) {
                InvalidTableException error = assertThrows(InvalidTableException.class,
                    () -> client.loadCommitRange(
                        engine, TABLE_ID, tempDir.toString(), tableIdentifier(), options));
                assertTrue(error.getMessage().contains("versions are not contiguous"),
                    error.getMessage());
            } else {
                try (var files = client.loadCommitRange(
                        engine, TABLE_ID, tempDir.toString(), tableIdentifier(), options)
                        .getCommitFiles()) {
                    assertEquals(0L, files.next().getVersion());
                    if (failOnDataLoss) {
                        InvalidTableException error = assertThrows(
                            InvalidTableException.class, files::hasNext);
                        assertTrue(
                            error.getMessage().contains("Table version 1 is missing or unavailable"),
                            error.getMessage());
                    } else {
                        assertEquals(2L, files.next().getVersion());
                    }
                    assertFalse(files.hasNext());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void relaxedLoadCommitRangeUsesPublishedCommitPastEndAsGapEvidence(
            boolean failOnDataLoss, @TempDir Path tempDir) throws Exception {
        Path published0 = tempDir.resolve("_delta_log/00000000000000000000.json");
        Files.move(writeCatalogManagedV0Table(tempDir), published0);
        // Version 1 is missing. Version 2 lies past the end and is already published, so UC
        // returns no commits for [0, 1] while the listing up to the latest version 2 finds it.
        Files.move(writeCatalogManagedCommit(tempDir, 2L),
            tempDir.resolve("_delta_log/00000000000000000002.json"));
        UCCatalogManagedClient client = UCCatalogManagedClient.create(
            rangeFilteringUcClient(List.of(), new AtomicLong(2L), new ArrayList<>()));
        UCLoadCommitRangeOptions options = new UCLoadCommitRangeOptions(
            Optional.of(0L), Optional.empty(), Optional.of(1L), Optional.empty(),
            Optional.of(false), Optional.of(failOnDataLoss));

        try (Engine engine = DefaultEngine.create(tempDir.toString());
             var files = client.loadCommitRange(engine, TABLE_ID, tempDir.toString(),
                 tableIdentifier(), options).getCommitFiles()) {
            CommitFileStatus file0 = files.next();
            assertEquals(0L, file0.getVersion());
            assertEquals(
                FileUris.fromKernelUrl(published0.toUri().toString()),
                file0.getFileStatus().getPath());
            if (failOnDataLoss) {
                InvalidTableException error = assertThrows(
                    InvalidTableException.class, files::hasNext);
                assertTrue(
                    error.getMessage().contains("Table version 1 is missing or unavailable"),
                    error.getMessage());
            }
            assertFalse(files.hasNext(), "version 2 is evidence only and must not be yielded");
        }
    }

    @Test
    void loadSnapshotFromFetchesOnlyNewCommits(@TempDir Path tempDir) throws IOException {
        Path tableDir = tempDir.resolve("incremental_table");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        Commit commit1 = catalogCommit(1L, writeCatalogManagedCommit(tableDir, 1L));
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0, commit1), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();

        try (Engine engine = DefaultEngine.create(tablePath)) {
            UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
            try (Snapshot existing = client.loadSnapshot(
                engine,
                TABLE_ID,
                tablePath,
                tableIdentifier(),
                Optional.empty(),
                Optional.empty())) {
                assertEquals(0L, existing.getVersion());
                latestVersion.set(1L);

                try (Snapshot updated = client.loadSnapshotFrom(
                    engine, existing, TABLE_ID, tableIdentifier())) {
                    assertEquals(1L, updated.getVersion());
                    assertEquals(0L, existing.getVersion());
                    assertInstanceOf(io.delta.kernel.internal.SnapshotImpl.class, updated);
                }
            }
        }

        assertEquals(
            List.of(Optional.empty(), Optional.of(1L)), requestedStartVersions);
    }

    @Test
    void loadSnapshotFromSupportsForwardTimeTravel(@TempDir Path tempDir) throws IOException {
        Path tableDir = tempDir.resolve("incremental_time_travel_table");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        Commit commit1 = catalogCommit(1L, writeCatalogManagedCommit(tableDir, 1L));
        Commit commit2 = catalogCommit(2L, writeCatalogManagedCommit(tableDir, 2L));
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0, commit1, commit2), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();

        try (Engine engine = DefaultEngine.create(tablePath)) {
            UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
            try (Snapshot existing = client.loadSnapshot(
                engine,
                TABLE_ID,
                tablePath,
                tableIdentifier(),
                Optional.empty(),
                Optional.empty())) {
                latestVersion.set(2L);

                try (Snapshot updated = client.loadSnapshotFrom(
                    engine,
                    existing,
                    TABLE_ID,
                    tableIdentifier(),
                    Optional.of(1L))) {
                    assertEquals(1L, updated.getVersion());
                    assertEquals(0L, existing.getVersion());

                    try (Snapshot sameVersion = client.loadSnapshotFrom(
                        engine,
                        updated,
                        TABLE_ID,
                        tableIdentifier(),
                        Optional.of(1L))) {
                        assertEquals(1L, sameVersion.getVersion());
                    }

                    IllegalArgumentException error = assertThrows(
                        IllegalArgumentException.class,
                        () -> client.loadSnapshotFrom(
                            engine,
                            updated,
                            TABLE_ID,
                            tableIdentifier(),
                            Optional.of(0L)));
                    assertTrue(error.getMessage().contains("from existing version 1"));
                }
            }
        }

        assertEquals(
            List.of(Optional.empty(), Optional.of(1L)), requestedStartVersions);
    }

    @ParameterizedTest
    @ValueSource(longs = {1L, 5L})
    void loadSnapshotFromRejectsVersionPastCatalogMax(long version, @TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("future_version");
        Commit commit = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        UCCatalogManagedClient client =
            UCCatalogManagedClient.create(stubUcClient(List.of(commit), 0L));
        String tablePath = tableDir.toString();

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot existing = client.loadSnapshot(
                 engine, TABLE_ID, tablePath, tableIdentifier(),
                 Optional.empty(), Optional.empty())) {
            VersionToLoadAfterLatestCommitException error = assertThrows(
                VersionToLoadAfterLatestCommitException.class,
                () -> client.loadSnapshotFrom(
                    engine, existing, TABLE_ID, tableIdentifier(), Optional.of(version)));
            assertEquals(
                "[" + TABLE_ID + "] Cannot load table version " + version
                    + " as the latest version ratified by UC is 0",
                error.getMessage());
            assertEquals(0L, existing.getVersion(),
                "failed refresh must leave the snapshot usable");
        }
    }

    @Test
    void loadSnapshotFromReusesCurrentVersionWhenCatalogHasNotAdvanced(@TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("unchanged_table");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();

        try (Engine engine = DefaultEngine.create(tablePath)) {
            UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
            try (Snapshot existing = client.loadSnapshot(
                    engine,
                    TABLE_ID,
                    tablePath,
                    tableIdentifier(),
                    Optional.empty(),
                    Optional.empty());
                 Snapshot updated = client.loadSnapshotFrom(
                    engine, existing, TABLE_ID, tableIdentifier())) {
                assertEquals(0L, updated.getVersion());
            }
        }

        assertEquals(
            List.of(Optional.empty(), Optional.of(1L)), requestedStartVersions);
    }

    @Test
    void loadSnapshotFromRejectsClosedSnapshotBeforeFetchingCommits(@TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("closed_snapshot_table");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();

        try (Engine engine = DefaultEngine.create(tablePath)) {
            UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
            Snapshot existing = client.loadSnapshot(
                engine,
                TABLE_ID,
                tablePath,
                tableIdentifier(),
                Optional.empty(),
                Optional.empty());
            existing.close();

            assertThrows(
                io.delta.kernel.exceptions.APIException.class,
                () -> client.loadSnapshotFrom(
                    engine, existing, TABLE_ID, tableIdentifier()));
        }

        assertEquals(List.of(Optional.empty()), requestedStartVersions);
    }

    @Test
    void loadSnapshotFromRejectsRegressingCatalogVersion(@TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("regressing_catalog_table");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        Commit commit1 = catalogCommit(1L, writeCatalogManagedCommit(tableDir, 1L));
        AtomicLong latestVersion = new AtomicLong(1L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0, commit1), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot existing = client.loadSnapshot(
                 engine,
                 TABLE_ID,
                 tablePath,
                 tableIdentifier(),
                 Optional.empty(),
                 Optional.empty())) {
            assertEquals(1L, existing.getVersion());
            latestVersion.set(0L);

            IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> client.loadSnapshotFrom(
                    engine, existing, TABLE_ID, tableIdentifier()));
            assertTrue(error.getMessage().contains("latest version ratified by UC is 0"));
        }

        assertEquals(
            List.of(Optional.empty(), Optional.of(2L)), requestedStartVersions);
    }

    @Test
    void loadSnapshotFromRejectsMismatchedTableIdBeforeFetchingCommits(@TempDir Path tempDir)
            throws IOException {
        Path tableDir = tempDir.resolve("mismatched_table_id");
        Commit commit0 = catalogCommit(0L, writeCatalogManagedV0Table(tableDir));
        AtomicLong latestVersion = new AtomicLong(0L);
        List<Optional<Long>> requestedStartVersions = new ArrayList<>();
        UCClient ucClient = rangeFilteringUcClient(
            List.of(commit0), latestVersion, requestedStartVersions);
        String tablePath = tableDir.toString();
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot existing = client.loadSnapshot(
                 engine,
                 TABLE_ID,
                 tablePath,
                 tableIdentifier(),
                 Optional.empty(),
                 Optional.empty())) {
            IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> client.loadSnapshotFrom(
                    engine, existing, OTHER_TABLE_ID, tableIdentifier()));
            assertTrue(error.getMessage().contains(OTHER_TABLE_ID));
            assertTrue(error.getMessage().contains(TABLE_ID));
        }

        assertEquals(List.of(Optional.empty()), requestedStartVersions);
    }

    @Test
    void buildCreateTableTransactionReturnsConfiguredBuilder(@TempDir Path tempDir)
            throws IOException {
        String tablePath = tempDir.resolve("staging").toString();
        UCClient ucClient = stubUcClient(Collections.emptyList(), 0L);
        io.delta.kernel.types.StructType schema =
            new io.delta.kernel.types.StructType()
                .add("id", io.delta.kernel.types.LongType.LONG);

        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
        io.delta.kernel.transaction.CreateTableTransactionBuilder builder =
            client.buildCreateTableTransaction(
                TABLE_ID, tablePath, schema, "engine", tableIdentifier());

        assertTrue(
            builder instanceof CreateTableTransactionBuilderImpl,
            "expected dropin builder wrapper");

        try (Engine engine = DefaultEngine.create(tablePath)) {
            io.delta.kernel.Transaction txn = builder.build(engine);
            try {
                assertInstanceOf(JnrCreateTableTransaction.class, txn);
            } finally {
                txn.close();
            }
        }
    }

    private static UCTableIdentifier tableIdentifier() {
        return new UCTableIdentifier("catalog", "schema", "table");
    }

    private static UCClient stubUcClient(List<Commit> commits, long latestVersion) {
        return recordingUcClient(new AtomicReference<>(), commits, latestVersion);
    }

    private static UCClient recordingUcClient(AtomicReference<String> tableIdOut, Commit commit) {
        return recordingUcClient(tableIdOut, Collections.singletonList(commit), 0L);
    }

    static UCClient recordingUcClient(
            AtomicReference<String> tableIdOut, List<Commit> commits, long latestVersion) {
        Class<?> ucClientClass = UCClient.class;
        return (UCClient) Proxy.newProxyInstance(
            ucClientClass.getClassLoader(),
            new Class<?>[] {ucClientClass},
            (proxy, method, args) -> {
                switch (method.getName()) {
                    case "equals":
                        return proxy == args[0];
                    case "hashCode":
                        return System.identityHashCode(proxy);
                    case "toString":
                        return "stub UCClient";
                    case "close":
                        return null;
                    case "getCommits":
                        if (tableIdOut != null && args.length > 0) {
                            tableIdOut.set((String) args[0]);
                        }
                        return new GetCommitsResponse(commits, latestVersion);
                    default:
                        throw new AssertionError("Unexpected UCClient call: " + method);
                }
            });
    }

    private static UCClient rangeFilteringUcClient(
            List<Commit> commits,
            AtomicLong latestVersion,
            List<Optional<Long>> requestedStartVersions) {
        Class<?> ucClientClass = UCClient.class;
        return (UCClient) Proxy.newProxyInstance(
            ucClientClass.getClassLoader(),
            new Class<?>[] {ucClientClass},
            (proxy, method, args) -> {
                switch (method.getName()) {
                    case "equals":
                        return proxy == args[0];
                    case "hashCode":
                        return System.identityHashCode(proxy);
                    case "toString":
                        return "range-filtering UCClient";
                    case "close":
                        return null;
                    case "getCommits":
                        Optional<Long> startVersion = optionalLongArg(args[3]);
                        Optional<Long> endVersion = optionalLongArg(args[4]);
                        requestedStartVersions.add(startVersion);
                        long latest = latestVersion.get();
                        long start = startVersion.orElse(0L);
                        long end = Math.min(endVersion.orElse(latest), latest);
                        List<Commit> responseCommits = new ArrayList<>();
                        for (Commit commit : commits) {
                            if (commit.getVersion() >= start && commit.getVersion() <= end) {
                                responseCommits.add(commit);
                            }
                        }
                        return new GetCommitsResponse(responseCommits, latest);
                    default:
                        throw new AssertionError("Unexpected UCClient call: " + method);
                }
            });
    }

    private static Optional<Long> optionalLongArg(Object value) {
        Optional<?> optional = (Optional<?>) value;
        return optional.map(element -> (Long) element);
    }

    static Commit catalogCommit(long version, Path commitPath) throws IOException {
        long modificationTime = Files.getLastModifiedTime(commitPath).toMillis();
        FileStatus fileStatus = new FileStatus(
            Files.size(commitPath),
            false,
            1,
            128 * 1024 * 1024,
            modificationTime,
            modificationTime,
            org.apache.hadoop.fs.permission.FsPermission.getFileDefault(),
            "unknown",
            "unknown",
            new org.apache.hadoop.fs.Path(commitPath.toUri()));
        return new Commit(version, fileStatus, modificationTime);
    }

    private static SnapshotHint snapshotHint(
            Snapshot snapshot, Path deltaFile, boolean latest) throws IOException {
        return new SnapshotHint(
            snapshot.getVersion(),
            latest,
            List.of(io.delta.kernel.utils.FileStatus.of(
                deltaFile.toString(),
                Files.size(deltaFile),
                Files.getLastModifiedTime(deltaFile).toMillis())),
            snapshot.getProtocol(),
            snapshot.getMetadata(),
            Optional.empty(),
            Optional.empty());
    }

    /**
     * Write a v0 catalog-managed commit as a <em>staged</em> commit file
     * ({@code _delta_log/_staged_commits/<version>.<uuid>.json}); the kernel rejects a
     * published {@code NNN.json} name when wrapping a ratified UC commit. Returns the
     * staged file path so callers can build the {@link Commit} FileStatus from it.
     */
    static Path writeCatalogManagedV0Table(Path tableDir) throws IOException {
        Path stagedDir = tableDir.resolve("_delta_log").resolve("_staged_commits");
        Files.createDirectories(stagedDir);

        String schemaJson =
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}";
        String schemaStringEscaped = schemaJson.replace("\"", "\\\"");

        String commitInfo =
            "{\"commitInfo\":{\"timestamp\":1612345678,\"inCommitTimestamp\":1612345678,"
                + "\"operation\":\"CREATE TABLE\",\"operationParameters\":{},"
                + "\"isBlindAppend\":true}}";
        String protocol =
            "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                + "\"readerFeatures\":[\"catalogManaged\",\"vacuumProtocolCheck\"],"
                + "\"writerFeatures\":[\"inCommitTimestamp\",\"catalogManaged\","
                + "\"vacuumProtocolCheck\"]}}";
        String metadata =
            "{\"metaData\":{\"id\":\"test_id\",\"format\":{\"provider\":\"parquet\","
                + "\"options\":{}},\"schemaString\":\"" + schemaStringEscaped + "\","
                + "\"partitionColumns\":[],\"configuration\":{"
                + "\"delta.enableInCommitTimestamps\":\"true\","
                + "\"delta.inCommitTimestampEnablementVersion\":\"0\","
                + "\"delta.inCommitTimestampEnablementTimestamp\":\"1612345678\","
                + "\"io.unitycatalog.tableId\":\"" + TABLE_ID
                + "\"},\"createdTime\":1677811175819}}";

        String contents = commitInfo + "\n" + protocol + "\n" + metadata + "\n";
        Path stagedCommit = stagedDir.resolve(stagedCommitFileName(0L));
        Files.write(stagedCommit, contents.getBytes(StandardCharsets.UTF_8));
        return stagedCommit;
    }

    static Path writeCatalogManagedCommit(Path tableDir, long version) throws IOException {
        Path stagedDir = tableDir.resolve("_delta_log").resolve("_staged_commits");
        Files.createDirectories(stagedDir);
        long timestamp = 1612345678L + version;
        String commitInfo =
            "{\"commitInfo\":{\"timestamp\":" + timestamp + ",\"inCommitTimestamp\":"
                + timestamp + ","
                + "\"operation\":\"WRITE\",\"operationParameters\":{},"
                + "\"isBlindAppend\":true}}";
        String add =
            "{\"add\":{\"path\":\"part-" + version + ".parquet\",\"partitionValues\":{},"
                + "\"size\":1,\"modificationTime\":" + timestamp
                + ",\"dataChange\":true}}";
        Path stagedCommit = stagedDir.resolve(stagedCommitFileName(version));
        Files.write(
            stagedCommit,
            (commitInfo + "\n" + add + "\n").getBytes(StandardCharsets.UTF_8));
        return stagedCommit;
    }

    private static String stagedCommitFileName(long version) {
        return String.format("%020d.%s.json", version, STAGED_COMMIT_UUID);
    }
}
