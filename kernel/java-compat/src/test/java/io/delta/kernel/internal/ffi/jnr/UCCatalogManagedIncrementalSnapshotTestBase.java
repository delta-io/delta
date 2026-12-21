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

import io.delta.kernel.Snapshot;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCTableIdentifier;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicLong;
import java.util.stream.Stream;

import io.delta.kernel.util.TestResourceUtil;

import kerneljvm.io.delta.storage.commit.Commit;
import kerneljvm.io.delta.storage.commit.GetCommitsResponse;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient;

import org.apache.hadoop.fs.FileStatus;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Reusable CCv2 snapshot-loading scenarios. Concrete subclasses select the backend under test.
 */
abstract class UCCatalogManagedIncrementalSnapshotTestBase {

    private static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
    private static final UCTableIdentifier TABLE_IDENTIFIER =
        new UCTableIdentifier("catalog", "schema", "table");
    private static final int MATRIX_LATEST_VERSION = 4;
    private static final String CHECKPOINT_RESOURCE =
        TestResourceUtil.getResourcePath(
            UCCatalogManagedIncrementalSnapshotTestBase.class,
            "/catalog_managed_checkpoint.parquet");

    protected UCCatalogManagedClient createClient(UCClient ucClient) {
        return UCCatalogManagedClient.create(ucClient);
    }

    @Test
    void noLogTailDoesNotAdvance(@TempDir Path tempDir) throws IOException {
        CatalogManagedTable table = new CatalogManagedTable(tempDir.resolve("no_log_tail"), 0);
        UCCatalogManagedClient client = createClient(table.ucClient());

        try (Engine engine = DefaultEngine.create(table.tablePath());
             Snapshot initial = loadInitial(client, engine, table);
             Snapshot unchanged = client.loadSnapshotFrom(
                 engine, initial, TABLE_ID, TABLE_IDENTIFIER)) {
            assertSnapshot(unchanged, 0);
        }

        assertEquals(
            List.of(new RequestedRange(Optional.empty(), Optional.empty()),
                new RequestedRange(Optional.of(1L), Optional.empty())),
            table.requestedRanges());
    }

    @ParameterizedTest(name = "latest: {0}")
    @MethodSource("snapshotLayouts")
    void loadsLatestAcrossCatalogManagedLayouts(Layout layout, @TempDir Path tempDir)
            throws IOException {
        CatalogManagedTable table = matrixTable(tempDir, layout);
        UCCatalogManagedClient client = createClient(table.ucClient());

        try (Engine engine = DefaultEngine.create(table.tablePath());
             Snapshot initial = loadInitial(client, engine, table)) {
            table.advanceTo(MATRIX_LATEST_VERSION);
            try (Snapshot updated = client.loadSnapshotFrom(
                    engine, initial, TABLE_ID, TABLE_IDENTIFIER)) {
                assertSnapshot(updated, MATRIX_LATEST_VERSION);
                assertEquals(0L, initial.getVersion());
            }
        }

        assertEquals(
            new RequestedRange(Optional.of(1L), Optional.empty()),
            table.requestedRanges().get(1));
    }

    @ParameterizedTest(name = "time travel: {0}")
    @MethodSource("snapshotLayouts")
    void timeTravelBisectsCatalogManagedLayouts(Layout layout, @TempDir Path tempDir)
            throws IOException {
        CatalogManagedTable table = matrixTable(tempDir, layout);
        UCCatalogManagedClient client = createClient(table.ucClient());
        long targetVersion = 2L;

        try (Engine engine = DefaultEngine.create(table.tablePath());
             Snapshot initial = loadInitial(client, engine, table)) {
            table.advanceTo(MATRIX_LATEST_VERSION);
            try (Snapshot timeTravel = client.loadSnapshotFrom(
                    engine,
                    initial,
                    TABLE_ID,
                    TABLE_IDENTIFIER,
                    Optional.of(targetVersion))) {
                assertSnapshot(timeTravel, targetVersion);
            }
        }

        assertEquals(
            new RequestedRange(Optional.of(1L), Optional.of(targetVersion)),
            table.requestedRanges().get(1));
    }

    @Test
    void repeatedLoadsLeapfrogAndReuseCheckpoints(@TempDir Path tempDir) throws IOException {
        CatalogManagedTable table = new CatalogManagedTable(tempDir.resolve("multi_hop"), 8);
        UCCatalogManagedClient client = createClient(table.ucClient());

        try (Engine engine = DefaultEngine.create(table.tablePath());
             Snapshot version0 = loadInitial(client, engine, table)) {
            table.promoteThrough(1);
            table.writeCrc(3);
            table.advanceTo(3);
            try (Snapshot version3 = client.loadSnapshotFrom(
                    engine, version0, TABLE_ID, TABLE_IDENTIFIER)) {
                assertSnapshot(version3, 3);

                table.promoteThrough(5);
                table.writeCheckpoint(4);
                table.writeCrc(4);
                table.advanceTo(5);
                try (Snapshot version5 = client.loadSnapshotFrom(
                        engine, version3, TABLE_ID, TABLE_IDENTIFIER)) {
                    assertSnapshot(version5, 5);

                    table.advanceTo(6);
                    try (Snapshot version6 = client.loadSnapshotFrom(
                            engine, version5, TABLE_ID, TABLE_IDENTIFIER)) {
                        assertSnapshot(version6, 6);

                        table.promoteThrough(8);
                        table.writeCheckpoint(7);
                        table.writeCrc(8);
                        table.advanceTo(8);
                        try (Snapshot version8 = client.loadSnapshotFrom(
                                engine, version6, TABLE_ID, TABLE_IDENTIFIER)) {
                            assertSnapshot(version8, 8);
                        }
                    }
                }
            }
        }

        assertEquals(
            List.of(
                new RequestedRange(Optional.empty(), Optional.empty()),
                new RequestedRange(Optional.of(1L), Optional.empty()),
                new RequestedRange(Optional.of(4L), Optional.empty()),
                new RequestedRange(Optional.of(6L), Optional.empty()),
                new RequestedRange(Optional.of(7L), Optional.empty())),
            table.requestedRanges());
    }

    private static CatalogManagedTable matrixTable(Path tempDir, Layout layout)
            throws IOException {
        CatalogManagedTable table =
            new CatalogManagedTable(tempDir.resolve(layout.name()), MATRIX_LATEST_VERSION);
        table.promoteThrough(layout.publishedThrough());
        if (layout.checkpointVersion() != null) {
            table.writeCheckpoint(layout.checkpointVersion());
        }
        if (layout.newCrcVersion() != null) {
            table.writeCrc(layout.newCrcVersion());
        }
        return table;
    }

    private static Snapshot loadInitial(
            UCCatalogManagedClient client, Engine engine, CatalogManagedTable table) {
        table.advanceTo(0);
        return client.loadSnapshot(
            engine,
            TABLE_ID,
            table.tablePath(),
            TABLE_IDENTIFIER,
            Optional.empty(),
            Optional.empty());
    }

    private static void assertSnapshot(Snapshot snapshot, long expectedVersion) {
        assertEquals(expectedVersion, snapshot.getVersion());
        assertEquals(TABLE_ID, snapshot.getTableProperties().get("io.unitycatalog.tableId"));
        assertTrue(snapshot.getSchema().toJson().contains("\"name\":\"id\""));
    }

    private static Stream<Arguments> snapshotLayouts() {
        return Stream.of(
            new Layout("all-staged-no-new-crc", -1, null, null),
            new Layout("all-staged-crc-at-unpublished", -1, 4L, null),
            new Layout("partial-no-crc-no-checkpoint", 2, null, null),
            new Layout("partial-crc-at-unpublished", 2, 4L, null),
            new Layout("partial-crc-at-published", 2, 2L, null),
            new Layout("partial-no-crc-with-checkpoint", 3, null, 2L),
            new Layout("partial-crc-at-unpublished-with-checkpoint", 3, 4L, 2L),
            new Layout("partial-crc-at-published-with-checkpoint", 3, 3L, 2L),
            new Layout("fully-promoted-no-crc-no-checkpoint", 4, null, null),
            new Layout("fully-promoted-crc-no-checkpoint", 4, 4L, null),
            new Layout("fully-promoted-no-crc-with-checkpoint", 4, null, 2L),
            new Layout("fully-promoted-crc-with-checkpoint", 4, 4L, 2L))
            .map(Arguments::of);
    }

    private record Layout(
        String name,
        int publishedThrough,
        Long newCrcVersion,
        Long checkpointVersion) {

        @Override
        public String toString() {
            return name;
        }
    }

    private record RequestedRange(Optional<Long> start, Optional<Long> end) {}

    /** Mutable table/catalog fixture used to model asynchronous commit promotion. */
    private static final class CatalogManagedTable {
        private final Path tableDir;
        private final Path logDir;
        private final Path stagedDir;
        private final List<Path> stagedCommits;
        private final AtomicLong latestVersion = new AtomicLong(0L);
        private final List<RequestedRange> requestedRanges = new ArrayList<>();
        private final UCClient ucClient;

        CatalogManagedTable(Path tableDir, int maxVersion) throws IOException {
            this.tableDir = tableDir;
            this.logDir = tableDir.resolve("_delta_log");
            this.stagedDir = logDir.resolve("_staged_commits");
            Files.createDirectories(stagedDir);
            this.stagedCommits = new ArrayList<>(maxVersion + 1);
            for (int version = 0; version <= maxVersion; version++) {
                stagedCommits.add(writeStagedCommit(version));
            }
            writeCrc(0);
            this.ucClient = newUcClient();
        }

        String tablePath() {
            return tableDir.toString();
        }

        UCClient ucClient() {
            return ucClient;
        }

        List<RequestedRange> requestedRanges() {
            return requestedRanges;
        }

        void advanceTo(long version) {
            latestVersion.set(version);
        }

        void promoteThrough(int version) throws IOException {
            for (int current = 0; current <= version; current++) {
                Files.copy(
                    stagedCommits.get(current),
                    publishedCommit(current),
                    StandardCopyOption.REPLACE_EXISTING);
            }
        }

        void writeCheckpoint(long version) throws IOException {
            Files.copy(
                Path.of(CHECKPOINT_RESOURCE),
                logDir.resolve(String.format("%020d.checkpoint.parquet", version)),
                StandardCopyOption.REPLACE_EXISTING);
        }

        void writeCrc(long version) throws IOException {
            Files.writeString(
                logDir.resolve(String.format("%020d.crc", version)),
                crcJson(),
                StandardCharsets.UTF_8);
        }

        private UCClient newUcClient() {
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
                            return "catalog-managed layout UCClient";
                        case "close":
                            return null;
                        case "getCommits":
                            return getCommits(args);
                        default:
                            throw new AssertionError("Unexpected UCClient call: " + method);
                    }
                });
        }

        private GetCommitsResponse getCommits(Object[] args) throws IOException {
            Optional<Long> startVersion = optionalLongArg(args[3]);
            Optional<Long> endVersion = optionalLongArg(args[4]);
            requestedRanges.add(new RequestedRange(startVersion, endVersion));
            long latest = latestVersion.get();
            long start = startVersion.orElse(0L);
            long end = Math.min(endVersion.orElse(latest), latest);
            List<Commit> commits = new ArrayList<>();
            for (long version = start; version <= end; version++) {
                // UC continues returning the ratified staged URI after asynchronous promotion.
                // The published copy is discovered independently through the filesystem listing.
                commits.add(catalogCommit(
                    version, stagedCommits.get(Math.toIntExact(version))));
            }
            return new GetCommitsResponse(commits, latest);
        }

        private Path writeStagedCommit(long version) throws IOException {
            Path path = stagedDir.resolve(
                String.format("%020d.%s.json", version, UUID.randomUUID()));
            String contents = version == 0 ? versionZeroCommit() : dataCommit(version);
            Files.writeString(path, contents, StandardCharsets.UTF_8);
            return path;
        }

        private Path publishedCommit(long version) {
            return logDir.resolve(String.format("%020d.json", version));
        }
    }

    private static Optional<Long> optionalLongArg(Object value) {
        Optional<?> optional = (Optional<?>) value;
        return optional.map(element -> (Long) element);
    }

    private static Commit catalogCommit(long version, Path commitPath) throws IOException {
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
            new org.apache.hadoop.fs.Path(commitPath.toString()));
        return new Commit(version, fileStatus, modificationTime);
    }

    private static String versionZeroCommit() {
        return commitInfo(0)
            + "\n" + protocolJson()
            + "\n" + metadataJson()
            + "\n";
    }

    private static String dataCommit(long version) {
        return commitInfo(version) + "\n";
    }

    private static String commitInfo(long version) {
        long timestamp = 1612345678L + version;
        String operation = version == 0 ? "CREATE TABLE" : "WRITE";
        return "{\"commitInfo\":{\"timestamp\":" + timestamp
            + ",\"inCommitTimestamp\":" + timestamp
            + ",\"operation\":\"" + operation + "\",\"operationParameters\":{},"
            + "\"isBlindAppend\":true}}";
    }

    private static String protocolJson() {
        return "{\"protocol\":{" + protocolFields() + "}}";
    }

    private static String protocolFields() {
        return "\"minReaderVersion\":3,\"minWriterVersion\":7,"
            + "\"readerFeatures\":[\"catalogManaged\",\"vacuumProtocolCheck\"],"
            + "\"writerFeatures\":[\"inCommitTimestamp\",\"catalogManaged\","
            + "\"vacuumProtocolCheck\"]";
    }

    private static String metadataJson() {
        return "{\"metaData\":{" + metadataFields() + "}}";
    }

    private static String metadataFields() {
        String schema = "{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{"
            + "\\\"name\\\":\\\"id\\\",\\\"type\\\":\\\"long\\\","
            + "\\\"nullable\\\":true,\\\"metadata\\\":{}}]}";
        return "\"id\":\"test_id\",\"format\":{\"provider\":\"parquet\",\"options\":{}},"
            + "\"schemaString\":\"" + schema + "\",\"partitionColumns\":[],"
            + "\"configuration\":{\"delta.enableInCommitTimestamps\":\"true\","
            + "\"delta.inCommitTimestampEnablementVersion\":\"0\","
            + "\"delta.inCommitTimestampEnablementTimestamp\":\"1612345678\","
            + "\"io.unitycatalog.tableId\":\"" + TABLE_ID + "\"},"
            + "\"createdTime\":1677811175819";
    }

    private static String crcJson() {
        return "{\"tableSizeBytes\":0,\"numFiles\":0,\"numMetadata\":1,"
            + "\"numProtocol\":1,\"protocol\":{" + protocolFields() + "},"
            + "\"metadata\":{" + metadataFields() + "}}";
    }
}
