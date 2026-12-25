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

package io.delta.kernel.nativeapi;

import io.delta.kernel.IncrementalReplay;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.actions.SetTransaction;
import io.delta.kernel.internal.checkpoints.CheckpointMetadata;
import io.delta.kernel.internal.checkpoints.CheckpointNonFileAction;
import io.delta.kernel.internal.checkpoints.LastCheckpointHint;
import io.delta.kernel.internal.checkpoints.LastCheckpointV2;
import io.delta.kernel.internal.checkpoints.Sidecar;
import io.delta.kernel.internal.checksum.Crc;
import io.delta.kernel.metrics.FileSizeHistogramResult;
import io.delta.kernel.metrics.KernelMetricEvent;
import io.delta.kernel.metrics.KernelMetrics;
import io.delta.kernel.utils.FileStatus;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Stream;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link SnapshotBuilder} obtained via {@link Snapshot#builder} and
 * {@link Snapshot#builderFrom}.
 */
@BackendParameterized
class SnapshotBuilderTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(SnapshotBuilderTest.class, "/basic_append/delta");
    private static final String CRC_FULL_PATH =
        TestResourceUtil.getResourcePath(SnapshotBuilderTest.class, "/crc_full/delta");

    // === Helpers ===============================================================

    private static Engine makeEngine() {
        return DefaultEngine.create(BASIC_APPEND_PATH);
    }

    private static Path copyTableToTempDir(String sourceTablePath) throws IOException {
        Path source = Path.of(sourceTablePath);
        Path tempRoot = Files.createTempDirectory("snapshot-builder-test-");
        Path target = tempRoot.resolve("table");
        try (Stream<Path> paths = Files.walk(source)) {
            paths.forEach(path -> {
                Path relative = source.relativize(path);
                Path destination = target.resolve(relative);
                try {
                    if (Files.isDirectory(path)) {
                        Files.createDirectories(destination);
                    } else {
                        Files.createDirectories(destination.getParent());
                        Files.copy(path, destination, StandardCopyOption.REPLACE_EXISTING);
                    }
                } catch (IOException e) {
                    throw new UncheckedIOException(e);
                }
            });
        } catch (UncheckedIOException e) {
            deleteRecursively(tempRoot);
            throw e.getCause();
        }
        return target;
    }

    private static void deleteRecursively(Path root) {
        if (root == null || !Files.exists(root)) {
            return;
        }
        try (Stream<Path> paths = Files.walk(root)) {
            paths
                .sorted(Comparator.reverseOrder())
                .forEach(path -> {
                    try {
                        Files.deleteIfExists(path);
                    } catch (IOException ignored) {
                        // best-effort cleanup in tests
                    }
                });
        } catch (IOException ignored) {
            // best-effort cleanup in tests
        }
    }

    // === Tests =================================================================

    @Test
    @JnrOnly
    void deferredSnapshotBuilderForwardsCorrelationIntoMetrics() {
        List<KernelMetricEvent.SnapshotBuildSuccess> reports = new CopyOnWriteArrayList<>();
        KernelMetrics.bind(event -> {
            if (event instanceof KernelMetricEvent.SnapshotBuildSuccess report) {
                reports.add(report);
            }
        });
        try (Engine engine = makeEngine();
             SnapshotBuilder builder = TableManager.loadSnapshot(BASIC_APPEND_PATH)) {
            assertThrows(NullPointerException.class, () -> builder.withCorrelationId(null));
            try (Snapshot snapshot = builder.withCorrelationId("replaced")
                    .withCorrelationId("request").atVersion(0).build(engine)) {
                assertEquals(0, snapshot.getVersion());
            }
            assertThrows(IllegalStateException.class,
                () -> builder.withCorrelationId("after-build"));
        }
        assertEquals(1, reports.size());
        assertEquals(Optional.of("request"), reports.get(0).correlationId());
    }

    @Test
    void testBuilderLatestSnapshot() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot expected = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
             Snapshot snapshot = builder.build()) {
            assertEquals(expected.getVersion(), snapshot.getVersion());
        }
    }

    @Test
    void testBuilderAtVersion() throws Exception {
        Engine engine = makeEngine();
        try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            try (Snapshot snapshot = builder.atVersion(0).build()) {
                assertEquals(0, snapshot.getVersion());
            }
        }
    }

    @Test
    void testBuilderAtVersionLastCallWins() throws Exception {
        Engine engine = makeEngine();
        try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            try (Snapshot snapshot = builder.atVersion(0).atVersion(1).build()) {
                assertEquals(1, snapshot.getVersion());
            }
        }
    }

    @Test
    void testBuilderFromExisting() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            try (SnapshotBuilder builder = TableManager.builderFrom(engine, existing)) {
                try (Snapshot updated = builder.build()) {
                    assertEquals(existing.getVersion(), updated.getVersion());
                }
            }
        }
    }

    @Test
    @JnrOnly
    void testIncrementalCrcReplayForFreshAndSeededBuilders() throws Exception {
        Path copiedTable = copyTableToTempDir(CRC_FULL_PATH);
        try {
            Path nextCommit = copiedTable.resolve("_delta_log/00000000000000000001.json");
            Files.writeString(nextCommit,
                "{\"commitInfo\":{\"timestamp\":1694758258000,\"operation\":\"WRITE\"}}\n"
                    + "{\"add\":{\"path\":\"replayed.parquet\",\"partitionValues\":{},"
                    + "\"size\":123,\"modificationTime\":1694758258000,"
                    + "\"dataChange\":true}}\n");
            String tablePath = copiedTable.toString();
            Engine engine = DefaultEngine.create(tablePath);
            try (Snapshot base = TableManager.builder(engine, tablePath).atVersion(0).build()) {
                assertEquals(OptionalLong.of(10), base.getNumOfFilesOpt());
                assertEquals(OptionalLong.of(5259), base.getTableSizeBytesOpt());
                IncrementalReplay[] modes = {
                    IncrementalReplay.disabled(),
                    IncrementalReplay.upToCommits(0),
                    IncrementalReplay.upToCommits(1),
                    IncrementalReplay.unlimited(),
                    IncrementalReplay.upToCommits(Long.MAX_VALUE)
                };
                for (boolean seeded : new boolean[] {false, true}) {
                    for (int i = 0; i < modes.length; i++) {
                        try (SnapshotBuilder builder = seeded
                                ? TableManager.builderFrom(engine, base)
                                : TableManager.builder(engine, tablePath);
                             Snapshot snapshot = builder.atVersion(1)
                                 .withIncrementalCrcReplay(modes[i]).build()) {
                            assertEquals(1, snapshot.getVersion());
                            assertEquals(i < 2 ? OptionalLong.empty() : OptionalLong.of(11),
                                snapshot.getNumOfFilesOpt());
                            assertEquals(i < 2 ? OptionalLong.empty() : OptionalLong.of(5382),
                                snapshot.getTableSizeBytesOpt());
                        }
                    }
                }
            }
        } finally {
            deleteRecursively(copiedTable.getParent());
        }
    }

    @Test
    @JnrOnly
    void testIncrementalCrcReplayRejectsSnapshotHint() throws Exception {
        Engine engine = DefaultEngine.create(CRC_FULL_PATH);
        try (Snapshot existing = TableManager.loadSnapshot(engine, CRC_FULL_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, CRC_FULL_PATH)) {
            SnapshotHint hint = completeCrcSnapshotHint(existing);
            KernelException error = assertThrows(KernelException.class,
                () -> builder.withSnapshotHint(hint)
                    .withIncrementalCrcReplay(IncrementalReplay.upToCommits(1))
                    .build());
            assertInstanceOf(RustKernelException.class, error.getCause());
        }
    }

    @Test
    void testIncrementalCrcReplayBudgetValidation() {
        assertThrows(IllegalArgumentException.class,
            () -> IncrementalReplay.upToCommits(-1));
    }

    @Test
    void testBuilderFromExistingWithAtVersion() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builderFrom(engine, existing);
             Snapshot snapshot = builder.atVersion(existing.getVersion()).build()) {
            assertEquals(existing.getVersion(), snapshot.getVersion());
        }
    }

    @Test
    @JnrOnly
    void testBuilderFromRejectsSnapshotHintDuringBuild() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builderFrom(engine, existing)) {
            assertThrows(
                KernelException.class,
                () -> builder.withSnapshotHint(snapshotHint(existing.getVersion())).build());
        }
    }

    @Test
    @JnrOnly
    void testSnapshotHintRejectsConflictingLogDataDuringBuild() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            long version = existing.getVersion();
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
                builder.withSnapshotHint(snapshotHint(version));
                builder.withLogData(Collections.emptyList());
                assertThrows(KernelException.class, builder::build);
            }
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
                builder.withLogData(Collections.emptyList());
                builder.withSnapshotHint(snapshotHint(version));
                assertThrows(KernelException.class, builder::build);
            }
        }
    }

    @Test
    @JnrOnly
    void testSnapshotHintDoesNotValidateVersionsEagerly() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            long version = existing.getVersion();
            SnapshotHint hint = completeSnapshotHint(existing);
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
                assertDoesNotThrow(() -> builder.withSnapshotHint(hint).atVersion(version + 1));
                assertSnapshotHintVersionMismatch(builder);
            }
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
                assertDoesNotThrow(
                    () -> builder.withMaxCatalogVersion(version + 1).withSnapshotHint(hint));
                assertSnapshotHintVersionMismatch(builder);
            }
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
                assertDoesNotThrow(
                    () -> builder.withSnapshotHint(hint).withMaxCatalogVersion(version + 1));
                assertSnapshotHintVersionMismatch(builder);
            }
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
                assertDoesNotThrow(
                    () -> builder.atVersion(version)
                        .withMaxCatalogVersion(version + 1)
                        .withSnapshotHint(hint));
                try (Snapshot bounded = builder.build()) {
                    assertEquals(version, bounded.getVersion());
                }
            }
        }
    }

    @Test
    @JnrOnly
    void testBuildWithCompleteSnapshotHint() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            SnapshotHint hint = completeSnapshotHint(existing);
            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
                 Snapshot hinted = builder.withSnapshotHint(hint).build()) {
                assertEquals(existing.getVersion(), hinted.getVersion());
                assertEquals(existing.getMetadata().getId(), hinted.getMetadata().getId());
                assertEquals(existing.getMetadata().getName(), hinted.getMetadata().getName());
                assertEquals(
                    existing.getMetadata().getDescription(), hinted.getMetadata().getDescription());
                assertEquals(existing.getMetadata().getFormat(), hinted.getMetadata().getFormat());
                assertEquals(
                    existing.getMetadata().getSchemaString(),
                    hinted.getMetadata().getSchemaString());
                assertEquals(
                    existing.getMetadata().getCreatedTime(),
                    hinted.getMetadata().getCreatedTime());
                assertEquals(
                    existing.getMetadata().getConfiguration(),
                    hinted.getMetadata().getConfiguration());
                assertEquals(
                    existing.getPartitionColumnNames(), hinted.getPartitionColumnNames());
                assertEquals(
                    existing.getProtocol().getMinReaderVersion(),
                    hinted.getProtocol().getMinReaderVersion());
                assertEquals(
                    existing.getProtocol().getMinWriterVersion(),
                    hinted.getProtocol().getMinWriterVersion());
                assertEquals(
                    existing.getProtocol().getReaderFeatures(),
                    hinted.getProtocol().getReaderFeatures());
                assertEquals(
                    existing.getProtocol().getWriterFeatures(),
                    hinted.getProtocol().getWriterFeatures());
                assertEquals(OptionalLong.of(2L), hinted.getNumOfFilesOpt());
                assertEquals(OptionalLong.of(1980L), hinted.getTableSizeBytesOpt());
            }
        }
    }

    @Test
    @JnrOnly
    void testDeferredBuilderForwardsSnapshotHint() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot latest = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder versionZeroBuilder =
                 TableManager.builder(engine, BASIC_APPEND_PATH).atVersion(0L);
             Snapshot versionZero = versionZeroBuilder.build();
             SnapshotBuilder deferred = TableManager.loadSnapshot(BASIC_APPEND_PATH);
             Snapshot hinted = deferred
                 .withSnapshotHint(snapshotHintWithoutCrc(versionZero))
                 .build(engine)) {
            assertTrue(latest.getVersion() > versionZero.getVersion());
            assertEquals(0L, hinted.getVersion());
        }
    }

    @Test
    void testBuildWithV2CheckpointHintActions() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            SnapshotHint base = completeSnapshotHint(existing);
            LastCheckpointV2 v2 = new LastCheckpointV2(
                String.format("%020d.checkpoint.test.parquet", existing.getVersion()),
                OptionalLong.of(100L),
                OptionalLong.of(200L),
                Optional.of(Collections.singletonList(
                    new Sidecar(
                        "_sidecars/part.parquet",
                        50L,
                        150L,
                        Optional.of(Collections.emptyMap())))),
                Optional.of(Arrays.asList(
                    CheckpointNonFileAction.metadata(base.getMetadata()),
                    CheckpointNonFileAction.protocol(base.getProtocol()),
                    CheckpointNonFileAction.transaction(
                        new SetTransaction("app", 1L, Optional.empty())),
                    CheckpointNonFileAction.domainMetadata(
                        new DomainMetadata("app.domain", "", false)),
                    CheckpointNonFileAction.checkpointMetadata(
                        new CheckpointMetadata(
                            existing.getVersion(), Optional.of(Collections.emptyMap()))))));
            LastCheckpointHint lastCheckpoint = new LastCheckpointHint(
                existing.getVersion(),
                0L,
                OptionalLong.empty(),
                OptionalLong.of(100L),
                OptionalLong.empty(),
                Optional.empty(),
                Optional.empty(),
                Optional.of(Collections.emptyMap()),
                Optional.of(v2));
            SnapshotHint hint = new SnapshotHint(
                base.getVersion(),
                base.isLatest(),
                base.getLogFiles(),
                base.getProtocol(),
                base.getMetadata(),
                Optional.of(lastCheckpoint),
                base.getCrc());

            try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
                 Snapshot hinted = builder.withSnapshotHint(hint).build()) {
                assertEquals(existing.getVersion(), hinted.getVersion());
            }
        }
    }

    @Test
    @JnrOnly
    void testBuildWithSnapshotHintPreservesCrcState() throws Exception {
        Engine engine = DefaultEngine.create(CRC_FULL_PATH);
        try (Snapshot existing = TableManager.loadSnapshot(engine, CRC_FULL_PATH)) {
            SnapshotHint hint = completeCrcSnapshotHint(existing);
            try (SnapshotBuilder builder = TableManager.builder(engine, CRC_FULL_PATH);
                 Snapshot hinted = builder.withSnapshotHint(hint).build()) {
                assertEquals(OptionalLong.of(10L), hinted.getNumOfFilesOpt());
                assertEquals(OptionalLong.of(5259L), hinted.getTableSizeBytesOpt());

                FileSizeHistogramResult expectedHistogram = existing.getFileSizeHistogramOpt()
                    .orElseThrow()
                    .captureFileSizeHistogramResult();
                FileSizeHistogramResult hintedHistogram = hinted.getFileSizeHistogramOpt()
                    .orElseThrow()
                    .captureFileSizeHistogramResult();
                assertArrayEquals(
                    expectedHistogram.getSortedBinBoundaries(),
                    hintedHistogram.getSortedBinBoundaries());
                assertArrayEquals(
                    expectedHistogram.getFileCounts(), hintedHistogram.getFileCounts());
                assertArrayEquals(
                    expectedHistogram.getTotalBytes(), hintedHistogram.getTotalBytes());

                assertEquals(
                    Optional.of(42L),
                    hinted.getLatestTransactionVersion(engine, "spark-app-1"));
                assertEquals(
                    Optional.of(100L),
                    hinted.getLatestTransactionVersion(engine, "streaming-job-abc"));
                assertEquals(
                    Optional.empty(),
                    hinted.getLatestTransactionVersion(engine, "missing-application"));
                assertEquals(
                    Optional.of("{\"key\":\"value\"}"),
                    hinted.getDomainMetadata(engine, "myApp.metadata"));
            }
        }
    }

    @Test
    @JnrOnly
    void testBuildRejectsSnapshotHintWithMismatchedCrcVersion() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            assertTrue(existing.getVersion() > 0);
            SnapshotHint hint = completeSnapshotHint(existing, existing.getVersion() - 1);

            KernelException error = assertThrows(
                KernelException.class, () -> builder.withSnapshotHint(hint).build());
            RustKernelException cause =
                assertInstanceOf(RustKernelException.class, error.getCause());
            assertEquals(50, cause.etype());
            assertEquals("snapshot_builder_build", cause.op());
            assertTrue(cause.getMessage().contains("CRC version"), cause.getMessage());
        }
    }

    @Test
    void testBuilderFromExistingWithOlderVersionThrows() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builderFrom(engine, existing)) {
            assertTrue(existing.getVersion() > 0);
            long olderVersion = existing.getVersion() - 1;
            // The build failure has no typed Java equivalent, so it surfaces as a generic
            // KernelException carrying the low-level RustKernelException as its cause.
            KernelException error = assertThrows(
                KernelException.class, () -> builder.atVersion(olderVersion).build());
            assertInstanceOf(RustKernelException.class, error.getCause());
        }
    }

    @Test
    void testBuilderFromExistingAfterCommitAdvancesVersion() throws Exception {
        Path copiedTable = copyTableToTempDir(BASIC_APPEND_PATH);
        String tablePath = copiedTable.toString();
        try {
            Engine engine = DefaultEngine.create(tablePath);
            try (Snapshot existing = TableManager.loadSnapshot(engine, tablePath)) {
                long existingVersion = existing.getVersion();
                long committedVersion;
                // Use the public SPI-dispatched Transaction factory so the test runs on
                // the JNR backend without depending on backend-internal transaction types.
                try (Snapshot s2 = TableManager.loadSnapshot(engine, tablePath);
                     Transaction txn = s2.buildUpdateTableTransaction(
                         "Spark-Delta-IO", Operation.WRITE).build(engine)) {
                    committedVersion = txn.commit(engine);
                }
                assertEquals(existingVersion + 1, committedVersion);

                try (SnapshotBuilder builder = TableManager.builderFrom(engine, existing);
                     Snapshot updated = builder.build();
                     Snapshot latest = TableManager.loadSnapshot(engine, tablePath)) {
                    assertEquals(committedVersion, updated.getVersion());
                    assertEquals(latest.getVersion(), updated.getVersion());
                    assertNotNull(updated.getProtocol());
                    assertNotNull(updated.getMetadata());
                }
            }
        } finally {
            deleteRecursively(copiedTable.getParent());
        }
    }

    @Test
    void testBuilderFromNonRustSnapshotThrows() {
        Engine engine = makeEngine();
        Snapshot nonRustSnapshot = new NonRustSnapshot();
        APIException ex = assertThrows(
            APIException.class, () -> TableManager.builderFrom(engine, nonRustSnapshot));
        assertTrue(ex.getMessage().contains("TableManager.builderFrom requires"));
    }

    @Test
    void testBuilderFromClosedSnapshotThrows() throws Exception {
        Engine engine = makeEngine();
        Snapshot existing = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
        existing.close();
        APIException ex = assertThrows(
            APIException.class, () -> TableManager.builderFrom(engine, existing));
        assertTrue(ex.getMessage().contains("snapshot is closed"));
    }

    @Test
    void testBuilderDoubleClose() {
        Engine engine = makeEngine();
        SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
        builder.close();
        builder.close(); // should be safe no-op
    }

    @Test
    void testBuilderBuildThenClose() throws Exception {
        Engine engine = makeEngine();
        try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            try (Snapshot snapshot = builder.build()) {
                assertTrue(snapshot.getVersion() >= 0);
            }
            // close() after build() should be safe no-op
        }
    }

    @Test
    void testBuilderBuildFailureConsumesBuilder() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot latest = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            long invalidVersion = latest.getVersion() + 1;
            // No typed Java equivalent -> generic KernelException, RustKernelException as cause.
            KernelException error = assertThrows(
                KernelException.class, () -> builder.atVersion(invalidVersion).build());
            assertInstanceOf(RustKernelException.class, error.getCause());
            assertThrows(IllegalStateException.class, builder::build);
            assertThrows(IllegalStateException.class, () -> builder.atVersion(0));
        }
    }

    @Test
    void testBuilderAtVersionNegativeThrows() {
        Engine engine = makeEngine();
        try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            IllegalArgumentException negOne = assertThrows(
                IllegalArgumentException.class, () -> builder.atVersion(-1));
            assertTrue(negOne.getMessage().contains("version >= 0"));
            IllegalArgumentException minValue = assertThrows(
                IllegalArgumentException.class, () -> builder.atVersion(Long.MIN_VALUE));
            assertTrue(minValue.getMessage().contains("version >= 0"));
        }
    }

    @Test
    void testBuilderBuildAfterBuildThrows() throws Exception {
        Engine engine = makeEngine();
        try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            builder.build().close();
            assertThrows(IllegalStateException.class, builder::build);
        }
    }

    @Test
    void testBuilderAtVersionAfterBuildThrows() throws Exception {
        Engine engine = makeEngine();
        try (SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH)) {
            builder.build().close();
            assertThrows(IllegalStateException.class, () -> builder.atVersion(0));
        }
    }

    @Test
    void testBuilderBuildAfterCloseThrows() {
        Engine engine = makeEngine();
        SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
        builder.close();
        assertThrows(IllegalStateException.class, builder::build);
    }

    @Test
    void testBuilderAtVersionAfterCloseThrows() {
        Engine engine = makeEngine();
        SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
        builder.close();
        assertThrows(IllegalStateException.class, () -> builder.atVersion(0));
    }

    private static SnapshotHint snapshotHint(long version) {
        Protocol protocol = new Protocol(1, 2);
        String schemaString = "{\"type\":\"struct\",\"fields\":[]}";
        Metadata metadata = new Metadata(
            "table-id",
            Optional.empty(),
            Optional.empty(),
            new Format(),
            schemaString,
            new io.delta.kernel.types.StructType(),
            Collections.emptyList(),
            Optional.empty(),
            Collections.emptyMap());
        return new SnapshotHint(
            version,
            false,
            Collections.emptyList(),
            protocol,
            metadata,
            Optional.empty(),
            Optional.empty());
    }

    private static void assertSnapshotHintVersionMismatch(SnapshotBuilder builder) {
        assertNativeBuildFails(builder, "does not match snapshot hint version");
    }

    private static RustKernelException assertNativeBuildFails(
            SnapshotBuilder builder, String expectedMessage) {
        KernelException error = assertThrows(KernelException.class, builder::build);
        RustKernelException cause = assertInstanceOf(RustKernelException.class, error.getCause());
        assertTrue(cause.getMessage().contains(expectedMessage), cause.getMessage());
        return cause;
    }

    private static SnapshotHint completeSnapshotHint(Snapshot snapshot) throws IOException {
        return completeSnapshotHint(snapshot, snapshot.getVersion());
    }

    private static SnapshotHint snapshotHintWithoutCrc(Snapshot snapshot) throws IOException {
        return new SnapshotHint(
            snapshot.getVersion(),
            false,
            logFilesThrough(BASIC_APPEND_PATH, snapshot.getVersion()),
            snapshot.getProtocol(),
            snapshot.getMetadata(),
            Optional.empty(),
            Optional.empty());
    }

    private static SnapshotHint completeSnapshotHint(Snapshot snapshot, long crcVersion)
            throws IOException {
        Protocol hintProtocol = snapshot.getProtocol();
        Metadata hintMetadata = snapshot.getMetadata();
        Crc crc = Crc.builder(crcVersion)
            .withMetadata(hintMetadata)
            .withProtocol(hintProtocol)
            .withFileStats(Crc.FileStatsState.complete(2L, 1980L, Optional.empty()))
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.PARTIAL, Collections.emptyList()))
            .build();
        return new SnapshotHint(
            snapshot.getVersion(),
            false,
            logFilesThrough(BASIC_APPEND_PATH, snapshot.getVersion()),
            hintProtocol,
            hintMetadata,
            Optional.empty(),
            Optional.of(crc));
    }

    private static SnapshotHint completeCrcSnapshotHint(Snapshot snapshot) throws IOException {
        Protocol hintProtocol = snapshot.getProtocol();
        Metadata hintMetadata = snapshot.getMetadata();
        FileSizeHistogramResult histogram = snapshot.getFileSizeHistogramOpt()
            .orElseThrow()
            .captureFileSizeHistogramResult();
        Crc crc = Crc.builder(snapshot.getVersion())
            .withMetadata(hintMetadata)
            .withProtocol(hintProtocol)
            .withFileStats(Crc.FileStatsState.complete(
                10L,
                5259L,
                Optional.of(histogram)))
            .withInCommitTimestamp(OptionalLong.of(1694758257000L))
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE,
                Arrays.asList(
                    new SetTransaction("spark-app-1", 42L, Optional.of(1694758250000L)),
                    new SetTransaction(
                        "streaming-job-abc", 100L, Optional.of(1694758255000L)))))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.COMPLETE,
                Arrays.asList(
                    new DomainMetadata(
                        "delta.clustering",
                        "{\"clusteringColumns\":[[\"col1\"],[\"user\",\"address\",\"city\"]]}",
                        false),
                    new DomainMetadata(
                        "delta.rowTracking", "{\"rowIdHighWaterMark\":9}", false),
                    new DomainMetadata(
                        "myApp.metadata", "{\"key\":\"value\"}", false))))
            .withTransactionId(Optional.of("29ebf587-9705-4bb4-ac40-2f02324065c8"))
            .withNumDeletedRecords(OptionalLong.of(0L))
            .withNumDeletionVectors(OptionalLong.of(0L))
            .withDeletedRecordCountsHistogram(Optional.of(
                new Crc.DeletedRecordCountsHistogram(
                    new long[] {10L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L, 0L})))
            .build();
        return new SnapshotHint(
            snapshot.getVersion(),
            false,
            logFilesThrough(CRC_FULL_PATH, snapshot.getVersion()),
            hintProtocol,
            hintMetadata,
            Optional.empty(),
            Optional.of(crc));
    }

    private static List<FileStatus> logFilesThrough(String tablePath, long version)
            throws IOException {
        List<FileStatus> files = new ArrayList<>();
        for (long current = 0; current <= version; current++) {
            Path path = Path.of(
                tablePath,
                "_delta_log",
                String.format("%020d.json", current));
            files.add(FileStatus.of(
                path.toString(),
                Files.size(path),
                Files.getLastModifiedTime(path).toMillis()));
        }
        return files;
    }

    private static final class NonRustSnapshot implements Snapshot {
        @Override
        public long getVersion() {
            return 0L;
        }

        @Override
        public io.delta.kernel.types.StructType getSchema() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public Optional<String> getDomainMetadata(Engine engine, String domain) {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public Optional<String> getDomainMetadata(String domain) {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public List<String> getPartitionColumnNames() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public Protocol getProtocol() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public Metadata getMetadata() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public Map<String, String> getTableProperties() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public String getPath() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public String getLogPath() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public long getTimestamp(Engine engine) {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public io.delta.kernel.ScanBuilder getScanBuilder() {
            throw new UnsupportedOperationException("Not used in this test");
        }

        @Override
        public void close() {
            // no-op
        }
    }
}
