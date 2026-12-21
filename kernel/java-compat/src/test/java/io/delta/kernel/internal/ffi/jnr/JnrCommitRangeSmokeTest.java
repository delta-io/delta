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
import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.CommitRangeNotFoundException;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.KernelEngineException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.StartVersionNotFoundException;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.internal.util.FileUris;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.MockFilesystemPlanExecutor;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.nio.file.attribute.FileTime;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.List;
import java.util.Locale;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end smoke test for the JNR backend's commit-range read path, driving the FFI
 * marshalling round-trip against the Rust kernel through the public
 * {@link TableManager#loadCommitRange(String, CommitRangeBuilder.CommitBoundary)} entry point:
 * {@code TableManager.loadCommitRange(...)} &rarr; {@link JnrCommitRange} &rarr; the commit
 * iterator ({@code JnrCommitActionsIter} / {@link JnrCommitActions}) &rarr; the per-commit action
 * batches ({@code JnrActionBatchIter}).
 */
@JnrOnly
class JnrCommitRangeSmokeTest {

    /**
     * Add-only table: commits 0 and 1, both WRITE/append.
     * Commit v0 also has add, commitInfo, metaData, and protocol actions.
     */
    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(JnrCommitRangeSmokeTest.class, "/basic_append/delta");

    /** Table whose v1 commit removes a file: v0 = add, v1 = add + remove. */
    private static final String DV_TABLE_PATH =
        TestResourceUtil.getResourcePath(JnrCommitRangeSmokeTest.class, "/table_with_dv_small");

    private static final io.delta.unified_kernel.CommitRange.DeltaAction ADD =
        io.delta.unified_kernel.CommitRange.DeltaAction.ADD;
    private static final io.delta.unified_kernel.CommitRange.DeltaAction REMOVE =
        io.delta.unified_kernel.CommitRange.DeltaAction.REMOVE;
    private static final io.delta.unified_kernel.CommitRange.DeltaAction COMMIT_INFO =
        io.delta.unified_kernel.CommitRange.DeltaAction.COMMIT_INFO;

    private static void copyCommit(Path log, int version) throws IOException {
        Path source = Path.of(BASIC_APPEND_PATH, "_delta_log",
                version == 0 ? "00000000000000000000.json" : "00000000000000000001.json");
        Files.copy(source, log.resolve(String.format(Locale.ROOT, "%020d.json", version)));
    }

    @Test
    void snapshotLoadsPastTheFirstListingPage(@TempDir Path table) throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        Path fixture = Path.of(TestResourceUtil.getResourcePath(
                JnrCommitRangeSmokeTest.class, "/crc_full/delta"), "_delta_log");
        Files.copy(fixture.resolve("00000000000000000000.json"),
                log.resolve("00000000000000000000.json"));
        for (int version = 1; version < 130; version++) {
            Files.writeString(log.resolve(String.format(Locale.ROOT, "%020d.json", version)),
                    "{\"commitInfo\":{\"operation\":\"WRITE\"}}\n");
        }
        // The intervening commits leave table state unchanged. Supply P&M from the latest CRC.
        Files.copy(fixture.resolve("00000000000000000000.crc"),
                log.resolve("00000000000000000129.crc"));
        try (var engine = io.delta.unified_kernel.engine.Engine.planBasedEngine(new MockFilesystemPlanExecutor());
             var builder = io.delta.unified_kernel.SnapshotBuilder.forTable(engine, table.toUri().toString());
             var snapshot = builder.build()) {
            assertEquals(129, snapshot.version());
        }
    }

    @Test
    void openEndedActionRangeListsOnceAndPinsTheObservedEnd(@TempDir Path table)
            throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        copyCommit(log, 0);
        copyCommit(log, 1);
        var listings = new AtomicInteger();
        var storage = new MockFilesystemPlanExecutor() {
            @Override
            public io.delta.kernel.nativeapi.CloseableIterator<FileMeta> listFiles(String start) {
                listings.incrementAndGet();
                return super.listFiles(start);
            }
        };
        try (var engine = io.delta.unified_kernel.engine.Engine.planBasedEngine(storage);
             var builder = io.delta.unified_kernel.CommitRangeBuilder.forTable(
                     engine, table.toUri().toString(), 0);
             var range = builder.build()) {
            assertEquals(1, listings.get());
            copyCommit(log, 2);
            try (var actions = range.commits(Set.of(ADD))) {
                for (long version = 0; version < 2; version++) {
                    try (var commit = actions.next()) {
                        assertEquals(version, commit.version());
                    }
                }
                assertFalse(actions.hasNext());
            }
            assertEquals(1, listings.get());
        }
    }

    @Test
    void actionOnlyBuiltRangeDoesNotCaptureCommitFiles() throws Exception {
        var storage = new ListingStorage();
        try (var engine = JnrPlanBasedEngine.createWithoutFallback(storage)) {
            var range = (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0, 1);
            assertEquals(1, storage.opened);
            try (range;
                 var actions = range.getCommitActions(
                     engine, Set.of(DeltaLogActionUtils.DeltaAction.ADD))) {
                assertEquals(List.of(0L, 1L), collectCommitVersions(actions));
            }
            assertEquals(1, storage.opened);
            assertEquals(1, storage.closed);
            assertThrows(IllegalStateException.class, range::getCommitFiles);
            assertEquals(1, storage.opened, "closing an unused file view must not list");
        }
    }

    @Test
    void unvalidatedRangeRejectsActionsWithoutListing() throws Exception {
        var storage = new ListingStorage();
        try (var engine = JnrPlanBasedEngine.createWithoutFallback(storage);
             var range = (JnrCommitRange) boundedBuilder(BASIC_APPEND_PATH, 0, 1)
                 .withCommitRangeValidation(false).build(engine)) {
            assertEquals(0, storage.opened);
            var error = assertThrows(KernelException.class,
                () -> range.getCommitActions(engine, Set.of(DeltaLogActionUtils.DeltaAction.ADD)));
            assertTrue(error.getMessage().contains("validation"));
            assertThrows(KernelException.class, () -> range.commits(Set.of(ADD)));
            assertEquals(0, storage.opened, "rejected action reads must not list");
            try (var files = range.getCommitFiles()) {
                assertEquals(List.of(0L, 1L), drainCommitFiles(files).stream()
                    .map(CommitFileStatus::getVersion).toList());
            }
            assertEquals(1, storage.opened);
            assertEquals(1, storage.closed);
        }
    }

    @Test
    void unvalidatedRangeRejectsSummaries() throws Exception {
        String expected = "This operation requires commit range validation to be enabled";
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot latest = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             var range = (JnrCommitRange) boundedBuilder(BASIC_APPEND_PATH, 0, 1)
                 .withCommitRangeValidation(false).build(engine)) {
            var withSnapshot = assertThrows(
                KernelException.class, () -> range.getCommitSummaries(latest));
            assertEquals(expected, withSnapshot.getMessage());
            var fromVersionZero = assertThrows(
                KernelException.class, range::getCommitSummariesFromVersionZero);
            assertEquals(expected, fromVersionZero.getMessage());
        }
    }

    @Test
    void loadCommitRange_buildsCommitRange() {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH)) {
            // Public entry point: TableManager.loadCommitRange dispatches to JnrTableManagerSpi.
            CommitRangeBuilder builder = TableManager
                .loadCommitRange(BASIC_APPEND_PATH, CommitRangeBuilder.CommitBoundary.atVersion(0L))
                .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(1L));
            try (JnrCommitRange range = (JnrCommitRange) builder.build(engine)) {
                assertNotNull(range, "builder.build(engine) must return a JnrCommitRange");
                assertEquals(1, range.getDeltaFiles().size(),
                    "getDeltaFiles() tunnels a singleton list containing the range");
                assertSame(range, range.getDeltaFiles().get(0),
                    "the tunneled element must be the range itself");
            }
        }
    }

    @Test
    void loadCommitRange_buildsOpenEndedRange() {
        // No end boundary: the range is open-ended from the start version.
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range = (JnrCommitRange) TableManager
                 .loadCommitRange(
                     BASIC_APPEND_PATH,
                     CommitRangeBuilder.CommitBoundary.atVersion(0L))
                 .build(engine)) {
            assertNotNull(range, "an open-ended range must build");
        }
    }

    @Test
    void commitFilesExposeMetadata() throws Exception {
        List<CommitFileStatus> files;
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             var iterator = openCommitFiles(engine, BASIC_APPEND_PATH, 0L, 1L, true)) {
            files = drainCommitFiles(iterator);
        }

        assertEquals(2, files.size());
        for (int version = 0; version < files.size(); version++) {
            Path path = Paths.get(
                BASIC_APPEND_PATH, "_delta_log", String.format("%020d.json", version));
            CommitFileStatus file = files.get(version);
            assertEquals(version, file.getVersion());
            assertEquals(
                FileUris.fromKernelUrl(path.toUri().toString()),
                file.getFileStatus().getPath());
            assertEquals(
                Files.getLastModifiedTime(path).toMillis(),
                file.getFileStatus().getModificationTime());
            assertEquals(Files.size(path), file.getFileStatus().getSize());
        }
    }

    @Test
    void withLogDataEncodesDecodedStagedCommitPath(@TempDir Path tempDir)
            throws Exception {
        Path tablePath = tempDir.resolve("table with space");
        copyRecursively(Paths.get(BASIC_APPEND_PATH), tablePath);

        Path publishedV1 = tablePath.resolve(
            "_delta_log/00000000000000000001.json");
        Path stagedDir = tablePath.resolve("_delta_log/_staged_commits");
        Files.createDirectories(stagedDir);
        Path stagedV1 = stagedDir.resolve(
            String.format("%020d.%s.json", 1L, UUID.randomUUID()));
        Files.move(
            publishedV1, stagedV1, StandardCopyOption.REPLACE_EXISTING);

        ParsedLogData logData = ParsedLogData.forFileStatus(FileStatus.of(
            stagedV1.toString(),
            Files.size(stagedV1),
            Files.getLastModifiedTime(stagedV1).toMillis()));

        List<CommitFileStatus> files;
        try (Engine engine = newJnrEngine(tablePath.toString());
             var iterator = TableManager.loadCommitRange(
                     tablePath.toString(), CommitRangeBuilder.CommitBoundary.atVersion(0L))
                 .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(1L))
                 .withLogData(List.of(logData))
                 .withMaxCatalogVersion(1L)
                 .withCommitRangeValidation(false)
                 .build(engine).getCommitFiles()) {
            files = drainCommitFiles(iterator);
        }

        assertEquals(2, files.size());
        CommitFileStatus staged = files.get(1);
        assertEquals(1L, staged.getVersion());
        String stagedPath = staged.getFileStatus().getPath();
        assertEquals(FileUris.fromKernelUrl(stagedV1.toUri().toString()), stagedPath);
        assertTrue(stagedPath.contains("table with space"));
        assertFalse(stagedPath.contains("%2520"));
        assertEquals(
            FileUris.normalize(stagedV1.toUri().toString()),
            FileUris.toKernelUrl(stagedPath, FileUris.PathEncoding.DECODED_PATH));
        assertEquals(Files.size(stagedV1), staged.getFileStatus().getSize());
        assertEquals(
            Files.getLastModifiedTime(stagedV1).toMillis(),
            staged.getFileStatus().getModificationTime());
    }

    @Test
    void commitFilesSkipGapsWhenDataLossIsAllowed(@TempDir Path tempDir) throws Exception {
        String tablePath = copyBasicAppendWithMidGap(tempDir).toString();
        List<CommitFileStatus> files;
        try (Engine engine = newJnrEngine(tablePath);
             var iterator = openCommitFiles(engine, tablePath, 0L, 2L, false)) {
            files = drainCommitFiles(iterator);
        }

        List<Long> versions = files.stream().map(CommitFileStatus::getVersion).toList();
        assertEquals(List.of(0L, 2L), versions);
    }

    @Test
    void commitFilesReportLazyGapWithRangeContextAndFuse(@TempDir Path tempDir)
            throws Exception {
        String tablePath = copyBasicAppendWithMidGap(tempDir).toString();
        try (Engine engine = newJnrEngine(tablePath);
             var iterator = openCommitFiles(engine, tablePath, 0L, 2L, true)) {
            assertEquals(0L, iterator.next().getVersion());

            InvalidTableException error = assertThrows(
                InvalidTableException.class, iterator::hasNext);
            assertTrue(error.getMessage().contains(tablePath));
            RustKernelException rust = rustKernelCause(error);
            assertEquals(15, rust.etype());

            assertFalse(iterator.hasNext(), "the iterator must remain fused after a gap error");
            assertThrows(NoSuchElementException.class, iterator::next);
        }
    }

    @Test
    void commitFilesReportMissingStartLazilyWithResolvedBounds(@TempDir Path tempDir)
            throws Exception {
        String tablePath = copyBasicAppendWithMidGap(tempDir).toString();
        try (Engine engine = newJnrEngine(tablePath);
             var iterator = openCommitFiles(engine, tablePath, 1L, 2L, true)) {
            StartVersionNotFoundException error = assertThrows(
                StartVersionNotFoundException.class, iterator::hasNext);
            assertEquals(1L, error.getStartVersionRequested());
            assertEquals(Optional.of(2L), error.getEarliestAvailableVersion());
            assertEquals(51, rustKernelCause(error).etype());
            assertFalse(iterator.hasNext(), "the iterator must remain fused after a start error");
        }
    }

    /**
     * The cursor follows DeltaLog's raw commit-file listing: empty and reversed ranges open,
     * and with {@code failOnDataLoss} a missing version is reported from {@code hasNext} only when
     * a later listed commit proves it. basic_append lists versions {0, 1}; the gap table lists
     * {0, 2}.
     */
    @ParameterizedTest(name = "{0} [{1}, {2}] failOnDataLoss={3}")
    @MethodSource("relaxedCommitFileCases")
    void relaxedCommitFilesMatchDeltaLogListing(
            RangeFixture fixture,
            long startVersion,
            Long endVersion,
            boolean failOnDataLoss,
            List<Long> expectedVersions,
            Long expectedMissingVersion,
            Long expectedEarliestVersion,
            @TempDir Path tempDir) throws Exception {
        String tablePath = fixture == RangeFixture.MID_GAP
            ? copyBasicAppendWithMidGap(tempDir).toString()
            : BASIC_APPEND_PATH;
        CommitRangeBuilder builder = TableManager
            .loadCommitRange(tablePath, CommitRangeBuilder.CommitBoundary.atVersion(startVersion))
            .withCommitRangeValidation(false)
            .withFailOnDataLoss(failOnDataLoss);
        if (endVersion != null) {
            builder = builder.withEndBoundary(
                CommitRangeBuilder.CommitBoundary.atVersion(endVersion));
        }

        List<CommitFileStatus> files = new ArrayList<>();
        AtomicReference<RuntimeException> errorRef = new AtomicReference<>();
        // Gap errors surface only while iterating: open must succeed for every case.
        try (Engine engine = newJnrEngine(tablePath);
             var iterator = builder.build(engine).getCommitFiles()) {
            try {
                while (iterator.hasNext()) {
                    files.add(iterator.next());
                }
            } catch (RuntimeException e) {
                errorRef.set(e);
                assertFalse(iterator.hasNext(), "the iterator must remain fused after an error");
            }
        }

        RuntimeException error = errorRef.get();
        assertEquals(
            expectedVersions,
            files.stream().map(CommitFileStatus::getVersion).toList(),
            () -> "iteration error: " + error);
        for (CommitFileStatus file : files) {
            Path path = Paths.get(
                tablePath, "_delta_log", String.format("%020d.json", file.getVersion()));
            assertEquals(
                FileUris.fromKernelUrl(path.toUri().toString()),
                file.getFileStatus().getPath());
        }
        if (expectedMissingVersion != null) {
            InvalidTableException gap = assertInstanceOf(InvalidTableException.class, error);
            assertTrue(gap.getMessage().contains("versions are not contiguous"), gap.getMessage());
            RustKernelException rust = rustKernelCause(gap);
            assertEquals(15, rust.etype());
            assertTrue(
                rust.getMessage().contains(
                    "Table version " + expectedMissingVersion + " is missing or unavailable"),
                rust.getMessage());
        } else if (expectedEarliestVersion != null) {
            StartVersionNotFoundException start =
                assertInstanceOf(StartVersionNotFoundException.class, error);
            assertEquals(startVersion, start.getStartVersionRequested());
            assertEquals(
                Optional.of(expectedEarliestVersion), start.getEarliestAvailableVersion());
            assertEquals(51, rustKernelCause(start).etype());
        } else {
            assertNull(error, () -> "unexpected iteration error: " + error);
        }
    }

    /**
     * Each case runs with {@code failOnDataLoss} on and off. With it off, the same files are
     * yielded and no error is expected.
     */
    private static Stream<Arguments> relaxedCommitFileCases() {
        // fixture, start, end (null = open-ended), versions, missing version, earliest version
        List<Object[]> cases = List.of(
            // A missing suffix with no later commit ends the range.
            new Object[] {RangeFixture.BASIC_APPEND, 0L, 2L, List.of(0L, 1L), null, null},
            // The first commit past the end proves the end version is missing.
            new Object[] {RangeFixture.MID_GAP, 0L, 1L, List.of(0L), 1L, null},
            // No commit at or after the start: the range is empty.
            new Object[] {RangeFixture.BASIC_APPEND, 5L, 7L, List.of(), null, null},
            new Object[] {RangeFixture.BASIC_APPEND, 5L, null, List.of(), null, null},
            // A reversed range selects no commits...
            new Object[] {RangeFixture.BASIC_APPEND, 1L, 0L, List.of(), null, null},
            // ...but a later commit still proves that its start version is missing.
            new Object[] {RangeFixture.MID_GAP, 1L, 0L, List.of(), null, 2L},
            // No commit in [1, 1]; the later commit 2 proves the start version is missing.
            new Object[] {RangeFixture.MID_GAP, 1L, 1L, List.of(), null, 2L});
        return Stream.of(true, false).flatMap(failOnDataLoss -> cases.stream().map(c ->
            Arguments.of(
                c[0], c[1], c[2], failOnDataLoss, c[3],
                failOnDataLoss ? c[4] : null,
                failOnDataLoss ? c[5] : null)));
    }

    @ParameterizedTest(name = "[{0}, {1}] -> {2} etype {3}")
    @CsvSource({
        "0, 2, io.delta.kernel.exceptions.InvalidTableException, 15, version 2 is missing",
        "5, 7, io.delta.kernel.exceptions.CommitRangeNotFoundException, 49, ",
        "1, 0, io.delta.kernel.exceptions.KernelException, 55, "
    })
    void validatedRangeRejectsIncompleteRangesAtBuild(
            long startVersion,
            long endVersion,
            Class<? extends RuntimeException> expectedType,
            int expectedEtype,
            String expectedMessageFragment) {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH)) {
            RuntimeException error = assertThrows(
                expectedType,
                () -> buildRange(engine, BASIC_APPEND_PATH, startVersion, endVersion));
            RustKernelException rust = rustKernelCause(error);
            assertEquals(expectedEtype, rust.etype());
            if (expectedMessageFragment != null) {
                assertTrue(
                    rust.getMessage().contains(expectedMessageFragment), rust.getMessage());
            }
        }
    }

    @Test
    void closingPrefetchedCommitFileIteratorIsIdempotent() throws Exception {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             var iterator = openCommitFiles(engine, BASIC_APPEND_PATH, 0L, 1L, true)) {
            assertTrue(iterator.hasNext());
            assertDoesNotThrow(iterator::close);
            assertDoesNotThrow(iterator::close);
            assertThrows(IllegalStateException.class, iterator::hasNext);
        }
    }

    @Test
    void commits_emptyActionSet_throws() {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range =
                 (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L)) {
            assertThrows(IllegalArgumentException.class, () -> range.commits(Set.of()),
                "an empty action set must be rejected");
        }
    }

    @ParameterizedTest
    @CsvSource({"true", "false"})
    void builtRangeOpensIndependentFreshListings(
            boolean validate, @TempDir Path table) throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        copyCommit(log, 0);
        copyCommit(log, 1);
        String path = table.toString();
        var storage = new ListingStorage();
        try (var engine = JnrPlanBasedEngine.createWithoutFallback(storage);
             JnrCommitRange range = (JnrCommitRange) TableManager.loadCommitRange(
                     path, CommitRangeBuilder.CommitBoundary.atVersion(0))
                 .withCommitRangeValidation(validate).build(engine)) {
            int validationListings = validate ? 1 : 0;
            assertEquals(validationListings, storage.opened);
            try (var first = range.getCommitFiles()) {
                assertEquals(0L, first.next().getVersion());
                copyCommit(log, 2);
                try (var second = range.getCommitFiles()) {
                    range.close();
                    assertEquals(List.of(1L), drainCommitFiles(first).stream()
                        .map(CommitFileStatus::getVersion).toList());
                    assertEquals(List.of(0L, 1L, 2L), drainCommitFiles(second).stream()
                        .map(CommitFileStatus::getVersion).toList());
                }
            }
            assertEquals(validationListings + 2, storage.opened);
            assertEquals(storage.opened, storage.closed);
        }
    }

    @Test
    void relaxedFileIteratorsKeepIndependentGapEvidence(@TempDir Path table) throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        copyCommit(log, 0);
        copyCommit(log, 2);
        String path = table.toString();
        var storage = new ListingStorage();
        try (var engine = JnrPlanBasedEngine.createWithoutFallback(storage);
             JnrCommitRange range = (JnrCommitRange) boundedBuilder(path, 0, 1)
                 .withCommitRangeValidation(false).build(engine)) {
            try (var first = range.getCommitFiles()) {
                assertEquals(0L, first.next().getVersion());
                Files.delete(log.resolve("00000000000000000002.json"));
                copyCommit(log, 1);
                try (var second = range.getCommitFiles()) {
                    range.close();
                    assertThrows(InvalidTableException.class, first::hasNext);
                    assertFalse(first.hasNext());
                    assertEquals(List.of(0L, 1L), drainCommitFiles(second).stream()
                        .map(CommitFileStatus::getVersion).toList());
                }
            }
            assertEquals(2, storage.opened);
            assertEquals(2, storage.closed);
        }
    }

    @Test
    void relaxedFileGetterDoesNotMaterializeTheBacklog(@TempDir Path table) throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        for (int version = 0; version < 10000; version++) copyCommit(log, version);
        var storage = new ListingStorage();
        try (var engine = JnrPlanBasedEngine.createWithoutFallback(storage);
             var range = (JnrCommitRange) boundedBuilder(table.toString(), 0, 9999)
                 .withCommitRangeValidation(false).build(engine)) {
            assertEquals(0, storage.opened);
            try (var files = range.getCommitFiles()) {
                assertEquals(0L, files.next().getVersion());
                assertTrue(storage.yielded <= 2000,
                    "one file must not pull the full 10000-commit backlog");
            }
            assertEquals(1, storage.opened);
            assertEquals(1, storage.closed);
        }
    }

    @Test
    void deferredCommitFilesUseOptionsCapturedAtBuild(@TempDir Path table) throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        copyCommit(log, 0);
        copyCommit(log, 2);
        Path staged = Files.createDirectory(log.resolve("_staged_commits"))
            .resolve(String.format(Locale.ROOT, "%020d.%s.json", 3L, UUID.randomUUID()));
        Files.copy(Path.of(BASIC_APPEND_PATH, "_delta_log/00000000000000000001.json"), staged);
        var tail = new ArrayList<>(List.of(ParsedLogData.forFileStatus(FileStatus.of(
            staged.toString(), Files.size(staged), Files.getLastModifiedTime(staged).toMillis()))));
        var builder = boundedBuilder(table.toString(), 0, 3)
            .withCommitRangeValidation(false).withFailOnDataLoss(false)
            .withLogData(tail).withMaxCatalogVersion(3);
        try (Engine engine = newJnrEngine(table.toString());
             var range = (JnrCommitRange) builder.build(engine)) {
            tail.clear();
            builder.withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(0))
                .withCommitRangeValidation(true).withFailOnDataLoss(true)
                .withLogData(List.of()).withMaxCatalogVersion(0);
            try (var files = range.getCommitFiles()) {
                assertEquals(List.of(0L, 2L, 3L), drainCommitFiles(files).stream()
                    .map(CommitFileStatus::getVersion).toList());
            }
        }
    }

    @Test
    void failedFileIteratorClosesListingAndCanBeReopened(@TempDir Path table)
            throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        for (int version = 0; version < 1002; version++) copyCommit(log, version);
        var storage = new ListingStorage();
        try (var engine = JnrPlanBasedEngine.createWithoutFallback(storage);
             var range = (JnrCommitRange) buildRange(engine, table.toString(), 0, 1001)) {
            storage.failAfter = 1000;
            try (var files = range.getCommitFiles()) {
                for (long version = 0; version < 1000; version++) {
                    assertEquals(version, files.next().getVersion());
                }
                var error = assertThrows(RuntimeException.class, files::hasNext);
                assertTrue(Stream.iterate((Throwable) error, Objects::nonNull, Throwable::getCause)
                    .anyMatch(cause -> cause == storage.failure), error::toString);
                assertFalse(files.hasNext());
            }
            assertEquals(2, storage.opened);
            assertEquals(2, storage.closed);
            storage.failAfter = -1;
            try (var files = range.getCommitFiles()) {
                for (long version = 0; version < 1002; version++) {
                    assertEquals(version, files.next().getVersion());
                }
                assertFalse(files.hasNext());
            }
            assertEquals(3, storage.opened);
            assertEquals(3, storage.closed);
        }
    }

    @Test
    void deferredNativeStorageErrorsAreTranslatedAndRetryable(@TempDir Path table)
            throws Exception {
        Path log = Files.createDirectory(table.resolve("_delta_log"));
        copyCommit(log, 0);
        copyCommit(log, 1);
        try (Engine engine = newJnrEngine(table.toString());
             var range = (JnrCommitRange) buildRange(engine, table.toString(), 0, 1)) {
            Path savedLog = Files.move(log, table.resolve("saved_log"));
            // A missing directory lists as empty; a symlink loop produces a native storage error.
            Files.createSymbolicLink(log, log.getFileName());
            var error = assertThrows(KernelEngineException.class, () -> {
                try (var files = range.getCommitFiles()) {
                    files.hasNext();
                }
            });
            assertNotNull(rustKernelCause(error));
            Files.delete(log);
            Files.move(savedLog, log);
            try (var files = range.getCommitFiles()) {
                assertEquals(List.of(0L, 1L), drainCommitFiles(files).stream()
                    .map(CommitFileStatus::getVersion).toList());
            }
        }
    }

    @Test
    void loadCommitRange_nullBoundary_throws() {
        assertThrows(
            NullPointerException.class,
            () -> TableManager.loadCommitRange(BASIC_APPEND_PATH, null),
            "a null start boundary must be rejected");
        assertThrows(
            NullPointerException.class,
            () -> TableManager
                .loadCommitRange(BASIC_APPEND_PATH, CommitRangeBuilder.CommitBoundary.atVersion(0L))
                .withEndBoundary(null),
            "a null end boundary must be rejected");
    }

    @Test
    void loadCommitRange_timestampBoundaryWithForeignSnapshot_throws() {
        // A timestamp boundary resolves through the snapshot it carries, so a snapshot from
        // another backend cannot be used to clamp a JNR range.
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH)) {
            IllegalArgumentException error = assertThrows(
                IllegalArgumentException.class,
                () -> TableManager
                    .loadCommitRange(
                        BASIC_APPEND_PATH,
                        CommitRangeBuilder.CommitBoundary.atTimestamp(1234L, snapshotProxy()))
                    .build(engine));
            assertTrue(error.getMessage().contains("requires a JnrSnapshot"),
                "the error must name the expected snapshot type; got: " + error.getMessage());
        }
    }

    // === 2. Traversal =======================================================

    @Test
    void commits_traversesAllCommitVersions() throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(ADD, COMMIT_INFO);
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range = (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L);
             CloseableIterator<CommitActions> commits = range.commits(actions)) {
            assertEquals(Arrays.asList(0L, 1L), collectCommitVersions(commits),
                "basic_append's range spans commits 0 and 1, in ascending order");
        }
    }

    @Test
    void closingPrefetchedCommitReleasesItAndIsIdempotent() throws Exception {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range =
                 (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L)) {
            CloseableIterator<CommitActions> commits = range.commits(Set.of(ADD));
            assertTrue(commits.hasNext());
            assertDoesNotThrow(commits::close);
            assertDoesNotThrow(commits::close);
            assertThrows(IllegalStateException.class, commits::hasNext);
        }
    }

    @Test
    void concurrentCommitAdvanceAndCloseAreSerialized() throws Exception {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range =
                 (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L)) {
            CloseableIterator<CommitActions> commits = range.commits(Set.of(ADD));
            assertTrue(commits.hasNext());

            CountDownLatch start = new CountDownLatch(1);
            AtomicReference<CommitActions> advanced = new AtomicReference<>();
            AtomicReference<Throwable> failure = new AtomicReference<>();
            Thread advanceThread = new Thread(() -> {
                await(start);
                try {
                    advanced.set(commits.next());
                } catch (IllegalStateException expectedIfCloseWon) {
                    // Either serialized ordering is valid.
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "commit iterator advance");
            Thread closeThread = new Thread(() -> {
                await(start);
                try {
                    commits.close();
                } catch (Throwable t) {
                    failure.compareAndSet(null, t);
                }
            }, "commit iterator close");

            advanceThread.start();
            closeThread.start();
            start.countDown();
            advanceThread.join(TimeUnit.SECONDS.toMillis(5));
            closeThread.join(TimeUnit.SECONDS.toMillis(5));
            assertNull(failure.get());
            assertFalse(advanceThread.isAlive());
            assertFalse(closeThread.isAlive());
            if (advanced.get() != null) {
                advanced.get().close();
            }
        }
    }

    @Test
    void getCommitActions_publicApiTraversesSingleVersionRange() throws Exception {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             AutoCloseable rangeResource =
                 (AutoCloseable) buildRange(engine, BASIC_APPEND_PATH, 1L, 1L)) {
            CommitRange range = (CommitRange) rangeResource;
            try (CloseableIterator<CommitActions> commits =
                    range.getCommitActions(
                        engine,
                        Set.of(DeltaLogActionUtils.DeltaAction.ADD))) {
                assertEquals(List.of(1L), collectCommitVersions(commits),
                    "a range with matching start/end versions must expose only that commit");
            }
        }
    }

    @Test
    void getCommitActions_seededThroughDeclaredTypeSelectsActionsPerVersion() throws Exception {
        Set<DeltaLogActionUtils.DeltaAction> actions =
            Set.of(DeltaLogActionUtils.DeltaAction.ADD, DeltaLogActionUtils.DeltaAction.REMOVE);
        List<Long> versions = new ArrayList<>();
        List<Boolean> sawRemove = new ArrayList<>();
        try (Engine engine = newJnrEngine(DV_TABLE_PATH)) {
            CloseableIterator<CommitActions> commits;
            // Call through the io.delta.kernel types, not the Jnr classes.
            Snapshot seed = TableManager.loadSnapshot(DV_TABLE_PATH).atVersion(0L).build(engine);
            CommitRange range = buildRange(engine, DV_TABLE_PATH, 0L, 1L);
            try {
                commits = range.getCommitActions(engine, seed, actions);
            } finally {
                ((AutoCloseable) range).close();
                seed.close();
            }
            try (commits) {
                while (commits.hasNext()) {
                    try (CommitActions commit = commits.next();
                         CloseableIterator<ColumnarBatch> batches = commit.getActions()) {
                        versions.add(commit.getVersion());
                        boolean remove = false;
                        while (batches.hasNext()) {
                            ColumnarBatch batch = batches.next();
                            StructType schema = batch.getSchema();
                            assertEquals(Set.of("add", "remove"), Set.copyOf(schema.fieldNames()));
                            remove |= hasNonNullRow(
                                batch.getColumnVector(schema.indexOf("remove")));
                        }
                        sawRemove.add(remove);
                    }
                }
            }
        }
        assertEquals(List.of(0L, 1L), versions,
            "seeded iteration must survive closing its range and seed");
        assertEquals(List.of(false, true), sawRemove,
            "table_with_dv_small removes a file only in v1");
    }

    @Test
    void getActions_seededFlattensCommitsWithVersionAndTimestamp() throws Exception {
        Set<DeltaLogActionUtils.DeltaAction> actions =
            Set.of(DeltaLogActionUtils.DeltaAction.ADD, DeltaLogActionUtils.DeltaAction.REMOVE);
        List<List<Long>> expected = new ArrayList<>();
        List<List<Long>> actual = new ArrayList<>();
        try (Engine engine = newJnrEngine(DV_TABLE_PATH)) {
            CommitRange range = buildRange(engine, DV_TABLE_PATH, 0L, 1L);
            CloseableIterator<ColumnarBatch> batches;
            try (CloseableIterator<CommitActions> commits =
                    range.getCommitActions(engine, actions)) {
                while (commits.hasNext()) {
                    try (CommitActions commit = commits.next()) {
                        expected.add(List.of(commit.getVersion(), commit.getTimestamp()));
                    }
                }
            }
            Snapshot seed = TableManager.loadSnapshot(DV_TABLE_PATH).atVersion(0L).build(engine);
            try {
                batches = range.getActions(engine, seed, actions);
            } finally {
                ((AutoCloseable) range).close();
                seed.close();
            }
            try (batches) {
                while (batches.hasNext()) {
                    ColumnarBatch batch = batches.next();
                    StructType schema = batch.getSchema();
                    assertEquals(List.of("version", "timestamp"),
                        schema.fieldNames().subList(0, 2));
                    assertEquals(Set.of("add", "remove"),
                        Set.copyOf(schema.fieldNames().subList(2, schema.length())));
                    long version = batch.getColumnVector(0).getLong(0);
                    long timestamp = batch.getColumnVector(1).getLong(0);
                    for (int row = 0; row < batch.getSize(); row++) {
                        assertEquals(version, batch.getColumnVector(0).getLong(row));
                        assertEquals(timestamp, batch.getColumnVector(1).getLong(row));
                    }
                    List<Long> versionAndTimestamp = List.of(version, timestamp);
                    if (actual.isEmpty()
                            || !actual.get(actual.size() - 1).equals(versionAndTimestamp)) {
                        actual.add(versionAndTimestamp);
                    }
                }
            }
        }
        assertEquals(expected, actual,
            "flattened batches must carry each commit's version and timestamp in order");
    }

    @Test
    void getCommitActions_seededFromLaterStartVersion() throws Exception {
        try (Engine engine = newJnrEngine(DV_TABLE_PATH);
             Snapshot seed = TableManager.loadSnapshot(DV_TABLE_PATH).atVersion(1L).build(engine);
             AutoCloseable rangeResource =
                 (AutoCloseable) buildRange(engine, DV_TABLE_PATH, 1L, 1L)) {
            CommitRange range = (CommitRange) rangeResource;
            try (CloseableIterator<CommitActions> commits = range.getCommitActions(
                    engine, seed, Set.of(DeltaLogActionUtils.DeltaAction.REMOVE))) {
                assertEquals(List.of(1L), collectCommitVersions(commits));
            }
        }
    }

    @Test
    void getCommitActions_seededRejectsInvalidSeeds() throws Exception {
        Set<DeltaLogActionUtils.DeltaAction> actions = Set.of(DeltaLogActionUtils.DeltaAction.ADD);
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot wrongVersion =
                 TableManager.loadSnapshot(BASIC_APPEND_PATH).atVersion(1L).build(engine);
             Snapshot wrongTable =
                 TableManager.loadSnapshot(DV_TABLE_PATH).atVersion(0L).build(engine);
             AutoCloseable rangeResource =
                 (AutoCloseable) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L)) {
            CommitRange range = (CommitRange) rangeResource;
            IllegalArgumentException mismatch = assertThrows(IllegalArgumentException.class,
                () -> range.getCommitActions(engine, wrongVersion, actions));
            assertTrue(mismatch.getMessage().contains("start version 0"), mismatch.getMessage());
            KernelException error = assertThrows(KernelException.class,
                () -> range.getCommitActions(engine, wrongTable, actions));
            assertEquals(KernelError.CommitRangeError, rustKernelCause(error).kind());
            IllegalArgumentException foreign = assertThrows(IllegalArgumentException.class,
                () -> range.getCommitActions(engine, snapshotProxy(), actions));
            assertTrue(foreign.getMessage().contains("requires a JnrSnapshot"),
                foreign.getMessage());

            Snapshot closed =
                TableManager.loadSnapshot(BASIC_APPEND_PATH).atVersion(0L).build(engine);
            closed.close();
            assertThrows(IllegalStateException.class,
                () -> range.getCommitActions(engine, closed, actions));

            try (CloseableIterator<CommitActions> commits =
                    range.getCommitActions(engine, actions)) {
                assertEquals(List.of(0L, 1L), collectCommitVersions(commits),
                    "failed seeded calls must leave the unseeded API usable");
            }
        }
    }

    @Test
    void commitActionsAndActionsRejectNullEngine() throws Exception {
        Set<DeltaLogActionUtils.DeltaAction> actions = Set.of(DeltaLogActionUtils.DeltaAction.ADD);
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot seed =
                 TableManager.loadSnapshot(BASIC_APPEND_PATH).atVersion(0L).build(engine);
             AutoCloseable rangeResource =
                 (AutoCloseable) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L)) {
            CommitRange range = (CommitRange) rangeResource;
            assertThrows(NullPointerException.class,
                () -> range.getCommitActions(null, actions));
            assertThrows(NullPointerException.class,
                () -> range.getCommitActions(null, seed, actions));
            assertThrows(NullPointerException.class, () -> range.getActions(null, actions));
            assertThrows(NullPointerException.class,
                () -> range.getActions(null, seed, actions));
        }
    }

    @Test
    void getCommitSummaries_publicApiReportsKernelErrorsAsTheDropInLayersException()
            throws Exception {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot latest = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             AutoCloseable rangeResource =
                 (AutoCloseable) buildRange(engine, BASIC_APPEND_PATH, 1L, 1L)) {
            CommitRange range = (CommitRange) rangeResource;
            // A snapshot at another version than the one before the range is a kernel-rs error.
            KernelException notBeforeStart = assertThrows(
                KernelException.class, () -> range.getCommitSummaries(latest));
            assertEquals(KernelError.CommitRangeError, rustKernelCause(notBeforeStart).kind());
            // No version precedes version 0, so only a range that starts there takes no snapshot.
            // Both errors are of the same kind, so the message tells this one apart.
            KernelException withoutSnapshot = assertThrows(
                KernelException.class, range::getCommitSummariesFromVersionZero);
            assertEquals(KernelError.CommitRangeError, rustKernelCause(withoutSnapshot).kind());
            assertTrue(withoutSnapshot.getMessage().contains("needs the table state"),
                withoutSnapshot.getMessage());
        }
    }

    @Test
    void actionIteratorRemainsUsableAfterSourceCommitCloses() throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(ADD, COMMIT_INFO);
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range =
                 (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0L, 0L);
            CloseableIterator<CommitActions> commits = range.commits(actions)) {
            CommitActions commit = commits.next();
            CloseableIterator<ColumnarBatch> batches = commit.getActions();
            commit.close();
            try (batches) {
                assertTrue(batches.hasNext(),
                    "the native action iterator must outlive its source commit");
            }
        }
    }

    @Test
    void loadCommitRange_startTimestampBeforeFirst_traversesFromVersionZero() throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(COMMIT_INFO);
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH);
             JnrCommitRange range = (JnrCommitRange) TableManager
                 .loadCommitRange(
                     BASIC_APPEND_PATH,
                     CommitRangeBuilder.CommitBoundary.atTimestamp(0L, snapshot))
                 .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(1L))
                 .build(engine);
             CloseableIterator<CommitActions> commits = range.commits(actions)) {
            assertEquals(Arrays.asList(0L, 1L), collectCommitVersions(commits),
                "a start timestamp before the first commit must clamp to version 0");
        }
    }

    @Test
    void loadCommitRange_startTimestampBetweenCommits_startsAtFollowingCommit(
            @TempDir Path tempDir) throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(COMMIT_INFO);
        String tablePath = copyBasicAppendWithCommitMtimes(tempDir).toString();
        try (Engine engine = newJnrEngine(tablePath);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, tablePath)) {
            long betweenCommits = midpoint(
                JnrHistory.firstVersionAfter(snapshot, 0L, false),
                JnrHistory.latestVersionAsOf(snapshot, Long.MAX_VALUE, false));

            try (JnrCommitRange range = (JnrCommitRange) TableManager
                     .loadCommitRange(
                         tablePath,
                         CommitRangeBuilder.CommitBoundary.atTimestamp(betweenCommits, snapshot))
                     .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(1L))
                     .build(engine);
                 CloseableIterator<CommitActions> commits = range.commits(actions)) {
                assertEquals(Arrays.asList(1L), collectCommitVersions(commits),
                    "a start timestamp between commits must resolve to the following commit");
            }
        }
    }

    @Test
    void loadCommitRange_startTimestampAfterLatest_throws() {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            KernelException error = assertThrows(
                KernelException.class,
                () -> TableManager
                    .loadCommitRange(
                        BASIC_APPEND_PATH,
                        CommitRangeBuilder.CommitBoundary.atTimestamp(Long.MAX_VALUE, snapshot))
                    .build(engine));
            assertTrue(error.getMessage().contains("after the latest available version"));
        }
    }

    @Test
    void loadCommitRange_endTimestampAfterLatest_traversesThroughLatest() throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(COMMIT_INFO);
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH);
             JnrCommitRange range = (JnrCommitRange) TableManager
                 .loadCommitRange(
                     BASIC_APPEND_PATH,
                     CommitRangeBuilder.CommitBoundary.atVersion(0L))
                 .withEndBoundary(
                     CommitRangeBuilder.CommitBoundary.atTimestamp(Long.MAX_VALUE, snapshot))
                 .build(engine);
             CloseableIterator<CommitActions> commits = range.commits(actions)) {
            assertEquals(Arrays.asList(0L, 1L), collectCommitVersions(commits),
                "an end timestamp after the latest commit must clamp to latest");
        }
    }

    @Test
    void loadCommitRange_endTimestampBeforeEarliest_throws() {
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            assertThrows(
                KernelException.class,
                () -> TableManager
                    .loadCommitRange(
                        BASIC_APPEND_PATH,
                        CommitRangeBuilder.CommitBoundary.atVersion(0L))
                    .withEndBoundary(
                        CommitRangeBuilder.CommitBoundary.atTimestamp(0L, snapshot))
                    .build(engine));
        }
    }

    @Test
    void loadCommitRange_startVersionPastLatest_throwsCommitRangeNotFound() {
        // basic_append has only versions 0 and 1; listing from start=5 yields nothing.
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH)) {
            CommitRangeNotFoundException error = assertThrows(
                CommitRangeNotFoundException.class,
                () -> TableManager
                    .loadCommitRange(
                        BASIC_APPEND_PATH, CommitRangeBuilder.CommitBoundary.atVersion(5L))
                    .build(engine));
            assertEquals(BASIC_APPEND_PATH, error.getTablePath());
            assertEquals(5L, error.getStartVersion(),
                "the requested (unavailable) start version must be reported");
            assertEquals(Optional.empty(), error.getEndVersion());
            RustKernelException rust = rustKernelCause(error);
            assertEquals(49, rust.etype());
        }
    }

    @Test
    void loadCommitRange_startVersionBeforeLaterCommits_throwsStartVersionNotFound(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyBasicAppendWithMidGap(tempDir).toString();
        try (Engine engine = newJnrEngine(tablePath)) {
            StartVersionNotFoundException error = assertThrows(
                StartVersionNotFoundException.class,
                () -> TableManager
                    .loadCommitRange(tablePath, CommitRangeBuilder.CommitBoundary.atVersion(1L))
                    .build(engine));
            assertEquals(1L, error.getStartVersionRequested());
            assertEquals(Optional.of(2L), error.getEarliestAvailableVersion());
            RustKernelException rust = rustKernelCause(error);
            assertEquals(51, rust.etype());
            assertTrue(
                rust.getMessage().contains("earliest available version is 2"),
                "unexpected kernel message: " + rust.getMessage());
        }
    }

    @Test
    void loadCommitRange_midRangeGap_throwsInvalidTable(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyBasicAppendWithMidGap(tempDir).toString();
        try (Engine engine = newJnrEngine(tablePath)) {
            InvalidTableException error = assertThrows(
                InvalidTableException.class,
                () -> TableManager
                    .loadCommitRange(tablePath, CommitRangeBuilder.CommitBoundary.atVersion(0L))
                    .build(engine));
            assertTrue(error.getMessage().contains("versions are not contiguous"),
                "a mid-range gap must carry the JVM kernel's wording; got: "
                    + error.getMessage());
            RustKernelException rust = rustKernelCause(error);
            assertTrue(
                rust.getMessage().contains("Table version 1 is missing or unavailable"),
                "the gap's first missing version (1) must be named; got: " + rust.getMessage());
        }
    }

    // === 3. Action-batch content ===========================================

    @Test
    void getActions_exposesAddColumn() throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(ADD);
        boolean sawAddRow = false;
        try (Engine engine = newJnrEngine(BASIC_APPEND_PATH);
             JnrCommitRange range = (JnrCommitRange) buildRange(engine, BASIC_APPEND_PATH, 0L, 1L);
             CloseableIterator<CommitActions> commits = range.commits(actions)) {
            while (commits.hasNext()) {
                try (CommitActions commit = commits.next();
                     CloseableIterator<ColumnarBatch> batches = commit.getActions()) {
                    while (batches.hasNext()) {
                        ColumnarBatch batch = batches.next();
                        StructType schema = batch.getSchema();
                        int addOrdinal = schema.indexOf("add");
                        assertTrue(addOrdinal >= 0,
                            "an add-projected batch must carry an 'add' column");
                        if (hasNonNullRow(batch.getColumnVector(addOrdinal))) {
                            sawAddRow = true;
                        }
                    }
                }
            }
        }
        assertTrue(sawAddRow, "basic_append must yield at least one non-null add-file row");
    }

    @Test
    void getActions_exposesAddAndRemoveColumns() throws Exception {
        Set<io.delta.unified_kernel.CommitRange.DeltaAction> actions = Set.of(ADD, REMOVE);
        boolean sawAddRow = false;
        boolean sawRemoveRow = false;
        try (Engine engine = newJnrEngine(DV_TABLE_PATH);
             JnrCommitRange range = (JnrCommitRange) buildRange(engine, DV_TABLE_PATH, 0L, 1L);
             CloseableIterator<CommitActions> commits = range.commits(actions)) {
            while (commits.hasNext()) {
                try (CommitActions commit = commits.next();
                     CloseableIterator<ColumnarBatch> batches = commit.getActions()) {
                    while (batches.hasNext()) {
                        ColumnarBatch batch = batches.next();
                        StructType schema = batch.getSchema();
                        int addOrdinal = schema.indexOf("add");
                        int removeOrdinal = schema.indexOf("remove");
                        assertTrue(addOrdinal >= 0,
                            "an add+remove-projected batch must carry an 'add' column");
                        assertTrue(removeOrdinal >= 0,
                            "an add+remove-projected batch must carry a 'remove' column");
                        if (hasNonNullRow(batch.getColumnVector(addOrdinal))) {
                            sawAddRow = true;
                        }
                        if (hasNonNullRow(batch.getColumnVector(removeOrdinal))) {
                            sawRemoveRow = true;
                        }
                    }
                }
            }
        }
        assertTrue(sawAddRow, "table_with_dv_small must yield at least one non-null add-file row");
        assertTrue(sawRemoveRow,
            "table_with_dv_small's v1 commit removes a file, so a non-null remove row must appear");
    }

    // === helpers ============================================================

    // Instrument storage callbacks to check listing work and deterministic cleanup.
    private static final class ListingStorage extends MockFilesystemPlanExecutor {
        int opened;
        int closed;
        int yielded;
        int failAfter = -1;
        final RuntimeException failure = new IllegalStateException("listing page failed");

        @Override
        public io.delta.kernel.nativeapi.CloseableIterator<FileMeta> listFiles(String start) {
            opened++;
            var listing = super.listFiles(start);
            return new io.delta.kernel.nativeapi.CloseableIterator<>() {
                private int delivered;

                @Override
                public boolean hasNext() {
                    return listing.hasNext();
                }

                @Override
                public FileMeta next() {
                    if (delivered++ == failAfter) throw failure;
                    yielded++;
                    return listing.next();
                }

                @Override
                public void close() {
                    listing.close();
                    closed++;
                }
            };
        }
    }

    private enum RangeFixture { BASIC_APPEND, MID_GAP }

    /**
     * Build a version-bounded commit range through the public
     * {@link TableManager#loadCommitRange(String, CommitRangeBuilder.CommitBoundary)} entry point.
     * The returned {@link CommitRange} is a {@link JnrCommitRange} under {@code @JnrOnly}; callers
     * downcast to reach {@code commits(Set)}.
     */
    private static CommitRange buildRange(
            Engine engine, String tablePath, long startVersion, long endVersion) {
        return boundedBuilder(tablePath, startVersion, endVersion).build(engine);
    }

    private static CloseableIterator<CommitFileStatus> openCommitFiles(
            Engine engine, String path, long startVersion, long endVersion, boolean failOnLoss) {
        return boundedBuilder(path, startVersion, endVersion)
            .withCommitRangeValidation(false).withFailOnDataLoss(failOnLoss)
            .build(engine).getCommitFiles();
    }

    private static CommitRangeBuilder boundedBuilder(String path, long start, long end) {
        return TableManager.loadCommitRange(path, CommitRangeBuilder.CommitBoundary.atVersion(start))
            .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(end));
    }

    private static List<CommitFileStatus> drainCommitFiles(
            CloseableIterator<CommitFileStatus> iterator) throws Exception {
        List<CommitFileStatus> files = new ArrayList<>();
        while (iterator.hasNext()) {
            files.add(iterator.next());
        }
        return files;
    }

    private static List<Long> collectCommitVersions(CloseableIterator<CommitActions> commits)
            throws Exception {
        List<Long> versions = new ArrayList<>();
        while (commits.hasNext()) {
            try (CommitActions commit = commits.next()) {
                versions.add(commit.getVersion());
                assertTrue(commit.getTimestamp() > 0L,
                    "commit timestamp should be a positive epoch-millis value");
            }
        }
        return versions;
    }

    private static long midpoint(
            DeltaHistoryManager.Commit lower, DeltaHistoryManager.Commit upper) {
        assertEquals(0L, lower.getVersion(), "fixture lower commit");
        assertEquals(1L, upper.getVersion(), "fixture upper commit");
        assertTrue(lower.getTimestamp() < upper.getTimestamp(),
            "fixture history timestamps must be strictly increasing");
        return lower.getTimestamp() + (upper.getTimestamp() - lower.getTimestamp()) / 2;
    }

    private static Path copyBasicAppendWithCommitMtimes(Path tempDir) throws IOException {
        Path source = Paths.get(BASIC_APPEND_PATH);
        Path target = tempDir.resolve("basic_append");
        copyRecursively(source, target);
        Files.setLastModifiedTime(
            target.resolve("_delta_log/00000000000000000000.json"),
            FileTime.fromMillis(1000L));
        Files.setLastModifiedTime(
            target.resolve("_delta_log/00000000000000000001.json"),
            FileTime.fromMillis(2000L));
        return target;
    }

    private static void copyRecursively(Path source, Path target) throws IOException {
        try (Stream<Path> paths = Files.walk(source)) {
            Iterator<Path> iter = paths.iterator();
            while (iter.hasNext()) {
                Path path = iter.next();
                Path dest = target.resolve(source.relativize(path).toString());
                if (Files.isDirectory(path)) {
                    Files.createDirectories(dest);
                } else {
                    Files.createDirectories(dest.getParent());
                    Files.copy(
                        path, dest,
                        StandardCopyOption.REPLACE_EXISTING,
                        StandardCopyOption.COPY_ATTRIBUTES);
                }
            }
        }
    }

    /**
     * Copy basic_append and rename its v1 commit to v2, producing a log that lists versions
     * [0, 2] -- a contiguous-from-start listing with a hole at version 1. Any v1 sidecar files
     * are dropped so only versions {0, 2} remain.
     */
    static Path copyBasicAppendWithMidGap(Path tempDir) throws IOException {
        Path target = tempDir.resolve("basic_append_gap");
        copyRecursively(Paths.get(BASIC_APPEND_PATH), target);
        Path log = target.resolve("_delta_log");
        Files.move(
            log.resolve("00000000000000000001.json"),
            log.resolve("00000000000000000002.json"),
            StandardCopyOption.REPLACE_EXISTING);
        try (Stream<Path> entries = Files.list(log)) {
            for (Path entry : (Iterable<Path>) entries::iterator) {
                if (entry.getFileName().toString().startsWith("00000000000000000001.")) {
                    Files.delete(entry);
                }
            }
        }
        return target;
    }

    /** Walk the cause chain to the low-level {@link RustKernelException} the kernel raised. */
    private static RustKernelException rustKernelCause(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current instanceof RustKernelException) {
                return (RustKernelException) current;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        throw new AssertionError(
            "expected a RustKernelException in the cause chain of " + error, error);
    }

    /** A {@link Snapshot} from no backend at all; any method call on it is a test failure. */
    private static Snapshot snapshotProxy() {
        return (Snapshot) Proxy.newProxyInstance(
            Snapshot.class.getClassLoader(),
            new Class<?>[] { Snapshot.class },
            (proxy, method, args) -> {
                throw new AssertionError("Unexpected Snapshot method: " + method.getName());
            });
    }

    /** True if {@code vector} has a non-null value in any row. */
    private static boolean hasNonNullRow(ColumnVector vector) {
        for (int row = 0; row < vector.getSize(); row++) {
            if (!vector.isNullAt(row)) {
                return true;
            }
        }
        return false;
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(5, TimeUnit.SECONDS), "timed out waiting for concurrent start");
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new AssertionError(e);
        }
    }

    private static Engine newJnrEngine(String tablePath) {
        return new JnrDefaultEngineSpi().createForPath(tablePath);
    }
}
