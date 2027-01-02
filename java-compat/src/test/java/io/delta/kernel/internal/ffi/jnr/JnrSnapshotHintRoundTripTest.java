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

import io.delta.kernel.PublicationWatermark;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.Scan;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import io.delta.unified_kernel.DeletionVectorDescriptor.StorageType;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import java.io.IOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.ArrayList;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import kerneljvm.io.delta.storage.commit.Commit;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.TABLE_ID;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.catalogCommit;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.recordingUcClient;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.writeCatalogManagedCommit;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.writeCatalogManagedV0Table;

@JnrOnly
class JnrSnapshotHintRoundTripTest {
    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(JnrSnapshotHintRoundTripTest.class, "/basic_append/delta");
    private static final String CRC_FULL_PATH =
        TestResourceUtil.getResourcePath(JnrSnapshotHintRoundTripTest.class, "/crc_full/delta");

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void compactedHintsRetainStagedReadsAndMissingOriginalErrors(
            boolean published, @TempDir Path temp)
            throws Exception {
        Path table = temp.resolve("catalog_table");
        Path first = writeCatalogManagedV0Table(table);
        Path second = writeCatalogManagedCommit(table, 1);
        Path staged = writeCatalogManagedCommit(table, 2);
        Path log = table.resolve("_delta_log");
        first = Files.move(first, log.resolve("00000000000000000000.json"));
        second = Files.move(second, log.resolve("00000000000000000001.json"));
        Files.writeString(staged, "{\"txn\":{\"appId\":\"staged-app\",\"version\":7}}\n",
            StandardOpenOption.APPEND);
        Path compaction = log.resolve("00000000000000000000.00000000000000000001.compacted.json");
        var actions = new ArrayList<String>();
        var mapper = new ObjectMapper();
        for (Path commit : List.of(first, second)) {
            for (String line : Files.readAllLines(commit)) {
                if (!mapper.readTree(line).has("commitInfo")) actions.add(line);
            }
        }
        Files.writeString(compaction, String.join("\n", actions) + "\n");
        var tail = FileStatus.of(staged.toString(), Files.size(staged), 99);
        var client = UCCatalogManagedClient.create(recordingUcClient(
            new AtomicReference<>(), List.of(catalogCommit(2, staged)), 2));
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table.toString());
             var source = client.loadSnapshot(engine, TABLE_ID, table.toString(),
                 new UCTableIdentifier("catalog", "schema", "table"),
                 Optional.empty(), Optional.empty())) {
            var captured = source.toSnapshotHint(engine);
            if (published) Files.copy(staged, log.resolve("00000000000000000002.json"));
            var hint = new SnapshotHint(2, false, List.of(FileStatus.of(
                compaction.toString(), Files.size(compaction), 99), tail), captured.getProtocol(),
                captured.getMetadata(), Optional.empty(), Optional.empty(),
                published ? PublicationWatermark.publishedThrough(2)
                    : captured.getPublicationWatermark());
            try (var builder = TableManager.builder(engine, table.toString());
                 var snapshot = builder.withMaxCatalogVersion(2).withSnapshotHint(hint).build()) {
                assertEquals(OptionalLong.empty(), snapshot.getNumDeltaFilesOpt());
                var error = assertThrows(KernelException.class,
                    () -> snapshot.getLatestTransactionVersion(engine, "staged-app"));
                assertEquals(KernelError.OriginalCommitsUnavailable,
                    assertInstanceOf(RustKernelException.class, error.getCause()).kind());
                assertEquals(source.getTimestamp(engine), snapshot.getTimestamp(engine));
                assertEquals(scanFiles(source, engine), scanFiles(snapshot, engine));
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void compactedHintsPreserveMissingOriginalErrors(
            boolean externalize, boolean removeOriginals, @TempDir Path temp) throws Exception {
        String table = FixtureSeeder.copyDirectory(BASIC_APPEND_PATH, temp.resolve("table"));
        Path log = Path.of(table, "_delta_log");
        Path first = log.resolve("00000000000000000000.json");
        Path latest = log.resolve("00000000000000000001.json");
        Files.writeString(first, Files.readString(first).replace(
            "\"minWriterVersion\":2", "\"minWriterVersion\":7,"
                + "\"writerFeatures\":[\"domainMetadata\"]"));
        Files.writeString(latest, "{\"txn\":{\"appId\":\"app\",\"version\":7}}\n"
            + "{\"domainMetadata\":{\"domain\":\"user.test\","
            + "\"configuration\":\"old\",\"removed\":false}}\n",
            StandardOpenOption.APPEND);
        var mapper = new ObjectMapper();
        var actions = new ArrayList<String>();
        for (Path commit : List.of(first, latest)) {
            for (String line : Files.readAllLines(commit)) {
                var action = mapper.readTree(line);
                if (!action.has("commitInfo")) actions.add(line);
            }
        }
        Path compaction = log.resolve("00000000000000000000.00000000000000000001.compacted.json");
        Files.writeString(compaction, String.join("\n", actions) + "\n");
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table);
             Snapshot source = TableManager.loadSnapshot(engine, table)) {
            var captured = source.toSnapshotHint(engine);
            var expectedFiles = scanFiles(source, engine);
            var hint = new SnapshotHint(1, false, List.of(FileStatus.of(
                compaction.toString(), Files.size(compaction), 99)), captured.getProtocol(),
                captured.getMetadata(), Optional.empty(), Optional.empty());
            Files.writeString(log.resolve("00000000000000000002.json"),
                "{\"txn\":{\"appId\":\"app\",\"version\":8}}\n"
                    + "{\"domainMetadata\":{\"domain\":\"user.test\","
                    + "\"configuration\":\"new\",\"removed\":false}}\n");
            if (removeOriginals) {
                Files.delete(first);
                Files.delete(latest);
            }
            try (var builder = TableManager.builder(engine, table);
                 var snapshot = builder.withSnapshotHint(hint).build()) {
                if (externalize) assertTrue(snapshot.externalize());
                var reader = snapshot.reader().withCorrelationId("compacted-hint-test");
                assertEquals(OptionalLong.empty(), reader.getNumDeltaFilesOpt());
                assertEquals(OptionalLong.empty(), reader.getTotalDeltaFilesByteSizeOpt());
                assertEquals(OptionalLong.empty(), snapshot.getNumDeltaFilesOpt());
                assertEquals(OptionalLong.empty(), snapshot.getTotalDeltaFilesByteSizeOpt());
                assertEquals(expectedFiles, scanFiles(snapshot, engine));
                for (Executable read : List.<Executable>of(
                        () -> snapshot.getTimestamp(engine),
                        () -> snapshot.getLatestTransactionVersion(engine, "app"),
                        () -> snapshot.getLatestTransactionVersion(engine, "absent"),
                        () -> snapshot.getDomainMetadata("user.test"),
                        snapshot::getActiveDomainMetadataMap,
                        () -> reader.getTimestamp(engine),
                        reader::getActiveDomainMetadataMap)) {
                    var error = assertThrows(KernelException.class, read);
                    assertEquals(KernelError.OriginalCommitsUnavailable,
                        assertInstanceOf(RustKernelException.class, error.getCause()).kind());
                }
                assertEquals(1, snapshot.getVersion());
                assertEquals(expectedFiles, scanFiles(snapshot, engine));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void exportedHintOutlivesSnapshotAndEngine(boolean latest) throws Exception {
        SnapshotHint hint;
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            if (!latest) {
                builder.atVersion(0);
            }
            try (Snapshot snapshot = builder.build()) {
                hint = snapshot.toSnapshotHint(engine);
                assertEquals(snapshot.getVersion(), hint.getVersion());
                assertEquals(latest, hint.isLatest());
                assertEquals(snapshot.getMetadata().getId(), hint.getMetadata().getId());
                assertEquals(snapshot.getSchema(), hint.getMetadata().getSchema());
                assertTrue(hint.getPublicationWatermark().getKind()
                    != PublicationWatermark.Kind.INFER_FROM_LOG_PATHS);
            }
        }
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
             Snapshot rebuilt = builder.withSnapshotHint(hint).build()) {
            SnapshotHint exportedAgain = rebuilt.toSnapshotHint(engine);
            assertEquals(hint.getVersion(), rebuilt.getVersion());
            assertEquals(hint.isLatest(), exportedAgain.isLatest());
            assertEquals(hint.getPublicationWatermark(), exportedAgain.getPublicationWatermark());
            assertEquals(hint.getMetadata().getSchemaString(),
                exportedAgain.getMetadata().getSchemaString());
            assertEquals(hint.getLogFiles().stream().map(FileStatus::getPath).sorted().toList(),
                exportedAgain.getLogFiles().stream().map(FileStatus::getPath).sorted().toList());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"u", "i", "p"})
    void crcDeletionVectorsRoundTripThroughNative(String storage, @TempDir Path temp)
            throws Exception {
        String table = FixtureSeeder.copyDirectory(CRC_FULL_PATH, temp.resolve("table"));
        Path crcPath = Path.of(table, "_delta_log", "00000000000000000000.crc");
        ObjectMapper mapper = new ObjectMapper();
        ObjectNode crc = (ObjectNode) mapper.readTree(Files.readString(crcPath));
        ObjectNode dv = mapper.createObjectNode();
        dv.put("storageType", storage);
        dv.put("pathOrInlineDv", switch (storage) {
            case "u" -> "vBn[lx{q8@P<9BNH/isA";
            case "i" -> "00000";
            default -> "file:///table/deletion_vector.bin";
        });
        if (!storage.equals("i")) dv.put("offset", 1);
        dv.put("sizeInBytes", 4);
        dv.put("cardinality", 1);
        ((ObjectNode) crc.get("allFiles").get(0)).set("deletionVector", dv);
        crc.put("numDeletionVectorsOpt", 1);
        crc.put("numDeletedRecordsOpt", 1);
        ((ObjectNode) crc.get("deletedRecordCountsHistogramOpt")).set(
            "deletedRecordCounts", mapper.valueToTree(new long[] {9, 1, 0, 0, 0, 0, 0, 0, 0, 0}));
        Files.writeString(crcPath, mapper.writeValueAsString(crc));

        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table);
             Snapshot source = TableManager.loadSnapshot(engine, table)) {
            SnapshotHint hint = source.toSnapshotHint(engine);
            var files = hint.toKernel().getCrc()
                .orElseThrow(() -> new AssertionError("CRC must be loaded"))
                .getAllFiles().orElseThrow(() -> new AssertionError("CRC must retain allFiles"));
            var expected = files.get(0).deletionVector().orElseThrow();
            assertEquals(switch (storage) {
                case "u" -> StorageType.PERSISTED_RELATIVE;
                case "i" -> StorageType.INLINE;
                default -> StorageType.PERSISTED_ABSOLUTE;
            }, expected.storageType());
            assertEquals(dv.get("pathOrInlineDv").asText(), expected.pathOrInlineDv());
            assertEquals(4, expected.sizeInBytes());
            assertEquals(1L, expected.cardinality());
            try (SnapshotBuilder builder = TableManager.builder(engine, table);
                 Snapshot rebuilt = builder.withSnapshotHint(hint).build()) {
                assertEquals(files, rebuilt.toSnapshotHint(engine).toKernel()
                    .getCrc().orElseThrow().getAllFiles().orElseThrow());
            }
        }
    }

    @Test
    void exportAndRebuildDoNotReadDeletedLog(@TempDir Path temp) throws Exception {
        Path source = Path.of(BASIC_APPEND_PATH);
        Path table = temp.resolve("table");
        try (Stream<Path> paths = Files.walk(source)) {
            for (Path path : paths.toList()) {
                Path target = table.resolve(source.relativize(path));
                if (Files.isDirectory(path)) {
                    Files.createDirectories(target);
                } else {
                    Files.copy(path, target);
                }
            }
        }
        String tablePath = table.toString();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            try (Stream<Path> paths = Files.walk(table.resolve("_delta_log"))) {
                for (Path path : paths.sorted(Comparator.reverseOrder()).toList()) {
                    Files.delete(path);
                }
            }
            SnapshotHint hint = snapshot.toSnapshotHint(engine);
            try (SnapshotBuilder builder = TableManager.builder(engine, tablePath);
                 Snapshot rebuilt = builder.withSnapshotHint(hint).build()) {
                assertEquals(snapshot.getVersion(), rebuilt.getVersion());
                assertEquals(snapshot.getSchema(), rebuilt.getSchema());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void publicationModesRemainDistinctWithPublishedPaths(int mode) throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             SnapshotBuilder sourceBuilder = TableManager.builder(engine, BASIC_APPEND_PATH);
             Snapshot source = sourceBuilder.atVersion(0).build()) {
            SnapshotHint captured = source.toSnapshotHint(engine);
            assertEquals(PublicationWatermark.publishedThrough(0),
                captured.getPublicationWatermark());
            PublicationWatermark explicit = mode == 1
                ? PublicationWatermark.noPublishedCommits()
                : PublicationWatermark.publishedThrough(0);
            SnapshotHint hint = mode == 0
                ? new SnapshotHint(0, false, captured.getLogFiles(), captured.getProtocol(),
                    captured.getMetadata(), captured.getLastCheckpoint(), captured.getCrc())
                : new SnapshotHint(0, false, captured.getLogFiles(), captured.getProtocol(),
                    captured.getMetadata(), captured.getLastCheckpoint(), captured.getCrc(),
                    explicit);
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
                 Snapshot rebuilt = builder.withSnapshotHint(hint).build()) {
                SnapshotHint exported = rebuilt.toSnapshotHint(engine);
                assertEquals(explicit, exported.getPublicationWatermark());
                try (SnapshotBuilder next = TableManager.builder(engine, BASIC_APPEND_PATH);
                     Snapshot rebuiltAgain = next.withSnapshotHint(exported).build()) {
                    assertEquals(explicit,
                        rebuiltAgain.toSnapshotHint(engine).getPublicationWatermark());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitPublicationWatermarkSurvivesWithoutPublishedPaths(boolean present)
            throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             Snapshot source = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            PublicationWatermark watermark = present
                ? PublicationWatermark.publishedThrough(8)
                : PublicationWatermark.noPublishedCommits();
            SnapshotHint hint = new SnapshotHint(10, true,
                List.of(FileStatus.of(
                    source.getLogPath() + "/00000000000000000010.checkpoint.parquet", 123, 456)),
                new Protocol(1, 2), source.getMetadata(), Optional.empty(), Optional.empty(),
                watermark);
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
                 Snapshot hinted = builder.withSnapshotHint(hint).build()) {
                SnapshotHint exported = hinted.toSnapshotHint(engine);
                assertEquals(watermark, exported.getPublicationWatermark());
                try (SnapshotBuilder next = TableManager.builder(engine, BASIC_APPEND_PATH);
                     Snapshot rebuilt = next.withSnapshotHint(exported).build()) {
                    assertEquals(watermark,
                        rebuilt.toSnapshotHint(engine).getPublicationWatermark());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void catalogBackedHintOutlivesSourceAndPreservesStagedCommits(
            boolean publishVersionZero, @TempDir Path temp) throws Exception {
        Path table = temp.resolve("catalog_table");
        Path versionZero = writeCatalogManagedV0Table(table);
        Commit versionOne = catalogCommit(1, writeCatalogManagedCommit(table, 1));
        List<Commit> catalogCommits;
        if (publishVersionZero) {
            Files.move(versionZero, table.resolve("_delta_log/00000000000000000000.json"));
            catalogCommits = List.of(versionOne);
        } else {
            catalogCommits = List.of(catalogCommit(0, versionZero), versionOne);
        }
        AtomicReference<String> requestedTableId = new AtomicReference<>();
        // Only the catalog transport is stubbed; snapshot loading and hint conversion are native.
        UCClient ucClient = recordingUcClient(requestedTableId, catalogCommits, 1);
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);
        SnapshotHint hint;
        List<ScannedAdd> expectedFiles;
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table.toString());
             Snapshot source = client.loadSnapshot(
                 engine, TABLE_ID, table.toString(),
                 new UCTableIdentifier("catalog", "schema", "table"),
                 Optional.empty(), Optional.empty())) {
            assertEquals(1, source.getVersion());
            assertEquals(TABLE_ID, requestedTableId.get());
            hint = source.toSnapshotHint(engine);
            assertTrue(hint.isLatest());
            assertEquals(publishVersionZero ? PublicationWatermark.publishedThrough(0)
                    : PublicationWatermark.noPublishedCommits(),
                hint.getPublicationWatermark());
            assertEquals(TABLE_ID, hint.getMetadata().getConfiguration()
                .get("io.unitycatalog.tableId"));
            assertEquals(publishVersionZero ? 1 : 2, hint.getLogFiles().stream()
                .filter(file -> file.getPath().contains("/_staged_commits/")).count());
            expectedFiles = scanFiles(source, engine);
            assertEquals(List.of("part-1.parquet"),
                expectedFiles.stream().map(ScannedAdd::path).toList());
        }
        requestedTableId.set(null);
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table.toString());
             SnapshotBuilder builder = TableManager.builder(engine, table.toString());
             Snapshot rebuilt = builder.withMaxCatalogVersion(1).withSnapshotHint(hint).build()) {
            SnapshotHint exportedAgain = rebuilt.toSnapshotHint(engine);
            assertEquals(hint.getVersion(), rebuilt.getVersion());
            assertEquals(hint.isLatest(), exportedAgain.isLatest());
            assertEquals(hint.getPublicationWatermark(), exportedAgain.getPublicationWatermark());
            assertEquals(hint.getProtocol().getMinReaderVersion(),
                exportedAgain.getProtocol().getMinReaderVersion());
            assertEquals(hint.getProtocol().getMinWriterVersion(),
                exportedAgain.getProtocol().getMinWriterVersion());
            assertEquals(hint.getProtocol().getReaderFeatures(),
                exportedAgain.getProtocol().getReaderFeatures());
            assertEquals(hint.getProtocol().getWriterFeatures(),
                exportedAgain.getProtocol().getWriterFeatures());
            assertEquals(hint.getMetadata().getId(), exportedAgain.getMetadata().getId());
            assertEquals(hint.getMetadata().getSchemaString(),
                exportedAgain.getMetadata().getSchemaString());
            assertEquals(hint.getMetadata().getConfiguration(),
                exportedAgain.getMetadata().getConfiguration());
            assertEquals(hint.getLogFiles().stream().map(FileStatus::getPath).sorted().toList(),
                exportedAgain.getLogFiles().stream().map(FileStatus::getPath).sorted().toList());
            assertEquals(expectedFiles, scanFiles(rebuilt, engine));
            assertNull(requestedTableId.get(), "rebuild must not fetch catalog commits");
        }
    }

    @Test
    void retainedTransactionReadDoesNotRequireAnOpenEngine() throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(CRC_FULL_PATH);
             Snapshot snapshot = TableManager.loadSnapshot(engine, CRC_FULL_PATH)) {
            var schema = snapshot.getSchema();
            OptionalLong watermark = snapshot.getRowTrackingHighWaterMark(engine);
            assertTrue(snapshot.externalize());
            engine.close();
            assertEquals(Optional.of(42L),
                snapshot.getLatestTransactionVersion(engine, "spark-app-1"));
            assertEquals(Optional.empty(), snapshot.getLatestTransactionVersion(engine, "missing"));
            assertEquals(watermark, snapshot.getRowTrackingHighWaterMark(engine));
            assertEquals(schema, snapshot.getSchema());
        }
    }

    @Test
    void missingRetainedTransactionReconstructsBeforeReplay() throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            var expectedSchema = snapshot.getSchema();
            assertTrue(snapshot.externalize());
            assertEquals(Optional.empty(), snapshot.getLatestTransactionVersion(engine, "missing"));
            assertEquals(expectedSchema, snapshot.getSchema());
        }
    }

    @Test
    void crcStateSurvivesExportAndRebuild() throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(CRC_FULL_PATH)) {
            SnapshotHint hint;
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, CRC_FULL_PATH)) {
                hint = snapshot.toSnapshotHint(engine);
                assertTrue(hint.getCrc().isPresent());
            }
            try (SnapshotBuilder builder = TableManager.builder(engine, CRC_FULL_PATH);
                 Snapshot rebuilt = builder.withSnapshotHint(hint).build()) {
                assertEquals(OptionalLong.of(10), rebuilt.getNumOfFilesOpt());
                assertEquals(OptionalLong.of(5259), rebuilt.getTableSizeBytesOpt());
                assertEquals(Optional.of(42L),
                    rebuilt.getLatestTransactionVersion(engine, "spark-app-1"));
                assertEquals(Optional.of("{\"key\":\"value\"}"),
                    rebuilt.getDomainMetadata(engine, "myApp.metadata"));
                assertArrayEquals(hint.getCrc().orElseThrow().getFileStatsState()
                        .getFileSizeHistogram().orElseThrow().getFileCounts(),
                    rebuilt.getFileSizeHistogramOpt().orElseThrow()
                        .captureFileSizeHistogramResult().getFileCounts());
            }
        }
    }

    @Test
    void closedSnapshotRejectsExport() throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH)) {
            Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
            snapshot.close();
            assertThrows(IllegalStateException.class, () -> snapshot.toSnapshotHint(engine));
        }
    }

    @Test
    void repeatedExportKeepsSnapshotUsable() throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            SnapshotHint first = snapshot.toSnapshotHint(engine);
            SnapshotHint second = snapshot.toSnapshotHint(engine);
            assertEquals(first.getVersion(), snapshot.getVersion());
            assertEquals(first.getVersion(), second.getVersion());
            assertEquals(first.getPublicationWatermark(), second.getPublicationWatermark());
            assertEquals(first.getMetadata().getSchemaString(),
                second.getMetadata().getSchemaString());
            assertEquals(first.getLogFiles().stream().map(FileStatus::getPath).toList(),
                second.getLogFiles().stream().map(FileStatus::getPath).toList());
            assertFalse(scanFiles(snapshot, engine).isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "00000000000000000000.json",
        "_staged_commits/00000000000000000000.00000000-0000-0000-0000-000000000000.json",
        "00000000000000000000.checkpoint.parquet",
        "00000000000000000000.checkpoint.0000000001.0000000002.parquet",
        "00000000000000000000.crc"
    })
    void rejectsForeignPathsEvenWhenCheckpointSelectionDiscardsThem(
            String foreignFile, @TempDir Path temp) throws Exception {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
             Snapshot source = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            SnapshotHint captured = source.toSnapshotHint(engine);
            SnapshotHint hint = new SnapshotHint(10, true, List.of(
                FileStatus.of(source.getLogPath()
                    + "/00000000000000000010.checkpoint.parquet", 123, 456),
                FileStatus.of(temp.resolve("_delta_log").resolve(foreignFile).toUri().toString(),
                    123, 456)),
                captured.getProtocol(), captured.getMetadata(), Optional.empty(), Optional.empty());
            builder.withSnapshotHint(hint);
            KernelException error = assertThrows(KernelException.class, builder::build);
            assertTrue(error.getMessage().contains("not beneath log root"), error.getMessage());
        }
    }

    private static List<ScannedAdd> scanFiles(Snapshot snapshot, Engine engine) throws IOException {
        List<ScannedAdd> files = new ArrayList<>();
        try (Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> batches = scan.getScanFiles(engine)) {
            while (batches.hasNext()) {
                try (CloseableIterator<Row> rows = batches.next().getRows()) {
                    while (rows.hasNext()) {
                        Row row = rows.next();
                        AddFile add = new AddFile(row.getStruct(row.getSchema().indexOf("add")));
                        files.add(new ScannedAdd(
                            add.getPath(), add.getSize(), add.getModificationTime(),
                            add.getDataChange(), Map.copyOf(
                                VectorUtils.toJavaMap(add.getPartitionValues()))));
                    }
                }
            }
        }
        files.sort(Comparator.comparing(ScannedAdd::path));
        return files;
    }

    private record ScannedAdd(
        String path, long size, long modificationTime,
        boolean dataChange, Map<String, String> partitionValues) {}
}
