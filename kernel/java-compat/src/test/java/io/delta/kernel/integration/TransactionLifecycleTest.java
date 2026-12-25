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

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.utils.FileStatus;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.io.IOException;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.FfiOrJnrOnly;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.SyntheticFiles;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Engine-agnostic transaction-lifecycle tests: open, addFiles, commit,
 * post-commit gating, post-close gating. Runs under
 * {@code -Ddelta.kernel.engine=jnr} via the public
 * {@link Snapshot#buildUpdateTableTransaction} SPI dispatch.
 */
@BackendParameterized
@FfiOrJnrOnly
class TransactionLifecycleTest {

    private static final Map<String, String> PARTITION_VALUES = Map.of("letter", "a");

    private static final Path PARTITIONED_SEED = Paths.get(
        TestResourceUtil.getResourcePath(
            TransactionLifecycleTest.class, "/basic_partitioned/delta"));

    private static String seedPartitionedTable(Path tempDir) throws IOException {
        return FixtureSeeder.copyDirectory(
            PARTITIONED_SEED.toAbsolutePath(), tempDir.resolve("partitioned"));
    }

    private static Transaction openTransaction(Engine engine, String tablePath) {
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        return snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);
    }

    // === Tests ============================================================

    @Test
    void testEmptyCommit(@TempDir Path tempDir) throws IOException {
        String tablePath = seedPartitionedTable(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);
    }

    /** Hammer addFiles + commit under repeated GC -- exercises Arena/handle cleanup. */
    @Test
    void testAddDataRepeatedWithGc(@TempDir Path tempDir) throws IOException {
        String tablePath = seedPartitionedTable(tempDir);
        Engine engine = DefaultEngine.create(tablePath);

        for (int i = 0; i < 10; i++) {
            long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

            Transaction txn = openTransaction(engine, tablePath);
            txn.addFiles(
                engine,
                List.of(SyntheticFiles.withNumRecords(
                    "test-" + i + ".parquet", 100L, 256L)),
                List.of(PARTITION_VALUES));
            long newVersion = txn.commit(engine);
            assertEquals(oldVersion + 1, newVersion);

            System.gc();
        }
    }

    /** Larger batch (1024 files) verifies Arrow batch construction holds up. */
    @Test
    void testAddDataMultiFile(@TempDir Path tempDir) throws IOException {
        String tablePath = seedPartitionedTable(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        int batchSize = 1024;

        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();
        Transaction txn = openTransaction(engine, tablePath);
        DataFileStatus[] files = new DataFileStatus[batchSize];
        for (int i = 0; i < batchSize; i++) {
            files[i] = SyntheticFiles.withNumRecords(
                "part-" + i + ".parquet", 1024L * (i + 1), batchSize);
        }
        txn.addFiles(
            engine,
            List.of(files),
            Collections.nCopies(files.length, PARTITION_VALUES));
        long newVersion = txn.commit(engine);
        assertEquals(oldVersion + 1, newVersion);
    }

    /** Lifecycle parameterisation for "method must reject after commit/close". */
    @FunctionalInterface
    private interface TxnOp {
        void run(Engine engine, String path, Transaction txn);
    }

    private static Stream<Arguments> postLifecycleTxnOps() {
        return Stream.of(
            Arguments.of("setDataChange",
                (TxnOp) (engine, path, txn) -> txn.setDataChange(true)),
            Arguments.of("addFiles",
                (TxnOp) (engine, path, txn) -> txn.addFiles(
                    engine,
                    List.of(SyntheticFiles.withNumRecords("late.parquet", 100L, 1L)),
                    List.of(PARTITION_VALUES))),
            Arguments.of("updateDeletionVectors",
                (TxnOp) (engine, path, txn) -> {
                    io.delta.kernel.Snapshot snap = TableManager.loadSnapshot(engine, path);
                    try (io.delta.kernel.Scan scan = snap.getScanBuilder().build()) {
                        txn.updateDeletionVectors(
                            engine, java.util.Collections.emptyMap(), scan);
                    }
                }));
    }

    @ParameterizedTest(name = "{0} after commit throws")
    @MethodSource("postLifecycleTxnOps")
    void testCallAfterCommit(String opName, TxnOp op, @TempDir Path tempDir) throws IOException {
        String tablePath = seedPartitionedTable(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        txn.commit(engine);
        assertThrows(APIException.class, () -> op.run(engine, tablePath, txn));
    }

    @ParameterizedTest(name = "{0} after close throws")
    @MethodSource("postLifecycleTxnOps")
    void testCallAfterClose(String opName, TxnOp op, @TempDir Path tempDir) throws IOException {
        String tablePath = seedPartitionedTable(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        txn.close();
        assertThrows(APIException.class, () -> op.run(engine, tablePath, txn));
    }

    @Test
    void testV4ManifestOpsUnsupported(@TempDir Path tempDir) throws IOException {
        String tablePath = seedPartitionedTable(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        assertThrows(UnsupportedOperationException.class, txn::withManifestCommit);
        txn.close();
        assertThrows(APIException.class,
            () -> txn.withExplicitRootManifest(
                engine, FileStatus.of(tablePath + "/_manifest/root.parquet", 0L, 0L)));
        engine.close();
    }
}
