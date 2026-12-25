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

package io.delta.kernel.integration;

import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.FfiOrJnrOnly;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.SyntheticFiles;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.DataFileStatus;

import io.delta.kernel.exceptions.APIException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests for {@link Transaction#addFiles(Engine, List, List)} that exercise the
 * full path: typed {@link DataFileStatus} -> Arrow batch -> Rust kernel commit.
 *
 * <p>Uses the existing {@code basic_partitioned} fixture so the schema/partition columns
 * are pre-existing on disk; the tests only care that {@code addFiles} -> {@code commit}
 * round-trips through the FFI and produces a version-bumped commit. They do not verify
 * the on-disk data files themselves (which the kernel never writes; that's the
 * engine's job).
 */
@BackendParameterized
@FfiOrJnrOnly
class TransactionAddFilesTest {

    /** Source fixture path; never written to. Copied into a fresh temp dir per test. */
    private static final String PARTITIONED_FIXTURE =
        TestResourceUtil.getResourcePath(
            TransactionAddFilesTest.class, "/basic_partitioned/delta");
    private static final String UNPARTITIONED_FIXTURE =
        TestResourceUtil.getResourcePath(
            TransactionAddFilesTest.class, "/basic_append/delta");
    private static final Map<String, String> PARTITION_VALUES = Map.of("letter", "a");

    // === Per-test fixture isolation ==============================================

    /**
     * Per-test isolated copy of the {@code basic_partitioned} table. Each test commits to its
     * own copy so JUnit's TempDir teardown trivially undoes any state. Eliminates cross-test
     * pollution that would otherwise leave the shared checked-in fixture at non-zero versions
     * when a test fails between commit and cleanup, or across repeated test runs.
     */
    @TempDir Path tempDir;
    private String tablePath;

    @BeforeEach
    void copyFixtureToTempDir() throws IOException {
        tablePath = FixtureSeeder.copyDirectory(
            PARTITIONED_FIXTURE, tempDir.resolve("basic_partitioned/delta"));
    }

    /**
     * Engine-agnostic factory: opens an existing-table transaction via the
     * public {@link Snapshot#buildUpdateTableTransaction} API, which the SPI
     * dispatches to the JNR backend under
     * {@code -Ddelta.kernel.engine=jnr}.
     */
    private static Transaction openTransaction(Engine engine, String tablePath) {
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        return snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);
    }

    // === Tests ===================================================================

    @Test
    void singleFileAddFilesAndCommit() {
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        txn.addFiles(
            engine,
            List.of(SyntheticFiles.withNumRecords("part-00000.parquet", 1024L, 10L)),
            List.of(PARTITION_VALUES));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);
    }

    @Test
    void numRecordsFromStatisticsFlowsIntoCommitLog() throws IOException {
        // Round-trip the numRecords extraction path end-to-end: build a DataFileStatus with a
        // populated DataFileStatistics(numRecords=123), commit, then read the commit JSON back
        // and assert the `add` action's stats string carries that value. This is the core
        // value proposition of the typed addFiles API (DataFileStatus.getStatistics()
        // .getNumRecords() -> Arrow stats column -> Delta add action).
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();
        long expectedNumRecords = 123L;

        Transaction txn = openTransaction(engine, tablePath);
        txn.addFiles(
            engine,
            List.of(SyntheticFiles.withNumRecords(
                "part-numrecs.parquet", 2048L, expectedNumRecords)),
            List.of(PARTITION_VALUES));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);

        // Verify by reading the commit JSON back. Lines with an "add" object include a
        // "stats" field with JSON-encoded stats struct containing numRecords.
        Path commitPath = Paths.get(
            String.format("%s/_delta_log/%020d.json", tablePath, newVersion));
        String commitBody = Files.readString(commitPath);
        assertTrue(
            commitBody.contains("\"path\":\"part-numrecs.parquet\""),
            "commit log should reference the staged file: " + commitBody);
        assertTrue(
            commitBody.contains("\\\"numRecords\\\":" + expectedNumRecords)
                || commitBody.contains("\"numRecords\":" + expectedNumRecords),
            "commit log add action should carry numRecords=" + expectedNumRecords
                + ": " + commitBody);
    }

    @Test
    void absentStatisticsDoNotWriteZeroNumRecords() throws IOException {
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        txn.addFiles(
            engine,
            List.of(SyntheticFiles.withoutStats("part-no-stats.parquet", 2048L)),
            List.of(PARTITION_VALUES));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);

        Path commitPath = Paths.get(
            String.format("%s/_delta_log/%020d.json", tablePath, newVersion));
        String commitBody = Files.readString(commitPath);
        assertTrue(
            commitBody.contains("\"path\":\"part-no-stats.parquet\""),
            "commit log should reference the staged file: " + commitBody);
        assertFalse(
            commitBody.contains("numRecords"),
            "missing statistics should not be serialized as numRecords=0: " + commitBody);
    }

    @Test
    void multipleFilesInOneCall() {
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        txn.addFiles(
            engine,
            List.of(
                SyntheticFiles.withNumRecords("part-00000.parquet", 1024L, 10L),
                SyntheticFiles.withNumRecords("part-00001.parquet", 2048L, 20L),
                SyntheticFiles.withNumRecords("part-00002.parquet", 3072L, 30L)),
            Collections.nCopies(3, PARTITION_VALUES));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);
    }

    @Test
    void multipleAddFilesCallsAccumulate() {
        // Two addFiles invocations on the same txn must both end up in the commit -- the
        // kernel maintains an internal accumulator; multiple FFI calls just append.
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        txn.addFiles(
            engine,
            List.of(SyntheticFiles.withNumRecords("a.parquet", 100L, 1L)),
            List.of(PARTITION_VALUES));
        txn.addFiles(
            engine,
            List.of(SyntheticFiles.withNumRecords("b.parquet", 200L, 2L)),
            List.of(PARTITION_VALUES));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);
    }

    @Test
    void unpartitionedShortcutOverload() throws IOException {
        // Verifies the no-partition-values overload defaults each file to an empty
        // partitionValues map and round-trips through FFI without error.
        String unpartitionedTablePath = FixtureSeeder.copyDirectory(
            UNPARTITIONED_FIXTURE, tempDir.resolve("basic_append/delta"));
        Engine engine = DefaultEngine.create(unpartitionedTablePath);
        long oldVersion =
            TableManager.loadSnapshot(engine, unpartitionedTablePath).getVersion();

        Transaction txn = openTransaction(engine, unpartitionedTablePath);
        txn.addFiles(engine, List.of(SyntheticFiles.withNumRecords("plain.parquet", 512L, 5L)));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);
    }

    @Test
    void mismatchedPartitionListSizeThrows() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            assertThrows(IllegalArgumentException.class, () ->
                txn.addFiles(
                    engine,
                    List.of(SyntheticFiles.withNumRecords("a.parquet", 100L, 1L)),
                    List.of()));  // wrong size
        } finally {
            txn.close();
        }
    }

    @Test
    void addFilesAfterCommitThrows() {
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        txn.commit(engine);
        assertThrows(APIException.class, () -> txn.addFiles(
            engine,
            List.of(SyntheticFiles.withNumRecords("late.parquet", 100L, 1L)),
            List.of(PARTITION_VALUES)));
    }

    @Test
    void addFilesAfterCloseThrows() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        txn.close();
        assertThrows(APIException.class, () -> txn.addFiles(
            engine,
            List.of(SyntheticFiles.withNumRecords("a.parquet", 100L, 1L)),
            List.of(PARTITION_VALUES)));
    }
}
