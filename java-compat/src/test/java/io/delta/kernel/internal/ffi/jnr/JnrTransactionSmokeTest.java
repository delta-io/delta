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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.nativeapi.CatalogCommitterFactory;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.internal.ffi.EngineDataImpl;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.MockFilesystemPlanExecutor;
import io.delta.kernel.util.SyntheticFiles;
import io.delta.kernel.util.TestResourceUtil;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.UnsupportedTableFeatureException;
import io.delta.kernel.utils.DataFileStatus;

import jnr.ffi.Pointer;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.function.Function;

/**
 * JNR-backend smoke test: drives the JNR-native write path
 * ({@link JnrTransaction} + {@link EngineDataImpl} + the shared converters)
 * end-to-end through the public {@link Snapshot#buildUpdateTableTransaction}
 * SPI dispatch. Keeps coverage focused on the integration -- {@link
 * io.delta.kernel.integration.TransactionAddFilesTest} runs the broader matrix of
 * add semantics under both backends.
 */
@JnrOnly
class JnrTransactionSmokeTest {

    private static final String PARTITIONED_FIXTURE =
        TestResourceUtil.getResourcePath(
            JnrTransactionSmokeTest.class, "/basic_partitioned/delta");

    private static String copyFixture(Path tempDir) throws IOException {
        return FixtureSeeder.copyDirectory(
            PARTITIONED_FIXTURE, tempDir.resolve("basic_partitioned/delta"));
    }

    @Test
    void buildUpdateTableTransactionReturnsJnrImpl(@TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        Transaction txn = snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);
        try {
            assertInstanceOf(JnrTransaction.class, txn,
                "JNR backend must produce a JnrTransaction, got: " + txn.getClass());
        } finally {
            txn.close();
        }
    }

    @Test
    void eagerTransactionBuildsFromSnapshotAndRetainsTransactionId(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        String tableUrl = Path.of(tablePath).toUri().toString();
        try (Engine engine = DefaultEngine.create(tablePath);
                Transaction transaction = JnrTransaction.transaction(
                        engine, tableUrl, "eager-test", Operation.WRITE, "eager-app", 7)) {
            long version = transaction.commit(engine);
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
                assertEquals(version, snapshot.getVersion());
                assertEquals(Optional.of(7L), snapshot.getLatestTransactionVersion(
                        engine, "eager-app"));
            }
        }
    }

    @ParameterizedTest
    @EnumSource(value = Operation.class, names = {"CREATE_TABLE", "REPLACE_TABLE"})
    void eagerTransactionValidatesBeforeReturning(Operation operation, @TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        String tableUrl = Path.of(tablePath).toUri().toString();
        try (Engine engine = DefaultEngine.create(tablePath)) {
            KernelException failure = assertThrows(KernelException.class,
                    () -> JnrTransaction.transaction(
                            engine, tableUrl, "eager-test", operation, null, 0));
            assertInstanceOf(RustKernelException.class, failure.getCause());
            assertTrue(failure.getMessage().contains(operation.getDescription()),
                    failure.getMessage());
            try (Transaction transaction = JnrTransaction.transaction(
                    engine, tableUrl, "eager-test", Operation.WRITE, null, 0)) {
                assertTrue(transaction.getTopLevelColumnDefaults(engine).isEmpty());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void transactionBuilderMaterializesEngineWithEncodedSnapshotUrl(
            boolean catalogCommitter, @TempDir Path tempDir) throws IOException {
        Path reservedPath = Files.createDirectory(tempDir.resolve("spaces +#?"));
        String tablePath = copyFixture(reservedPath);
        try (Engine snapshotEngine = DefaultEngine.create(tablePath);
                SnapshotBuilder snapshotBuilder = TableManager.builder(snapshotEngine, tablePath)) {
            if (catalogCommitter) {
                snapshotBuilder.withCommitter(CatalogCommitterFactory.fromCallback(
                        "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d",
                        "test_catalog", "test_schema", "test_table", tablePath,
                        request -> {
                            throw new AssertionError("Building must not invoke the committer");
                        }));
            }
            try (Snapshot snapshot = snapshotBuilder.build()) {
                JnrSnapshot nativeSnapshot = assertInstanceOf(JnrSnapshot.class, snapshot);
                String expectedUrl = nativeSnapshot.tableRootUrl();
                assertTrue(expectedUrl.contains("%20") && expectedUrl.contains("%23")
                        && expectedUrl.contains("%3F"), expectedUrl);
                try (var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE);
                        EncodedUrlCheckingEngine transactionEngine =
                                new EncodedUrlCheckingEngine(expectedUrl)) {
                    assertSame(builder, builder.withTransactionId("before-close", 3));
                    snapshotEngine.close();
                    assertSame(builder, builder.withTransactionId("after-close", 4));
                    assertSame(builder, builder.withDataChange(false));
                    try (Transaction transaction = builder.build(transactionEngine)) {
                        assertInstanceOf(JnrTransaction.class, transaction);
                        assertTrue(transaction.getTopLevelColumnDefaults(transactionEngine)
                                .isEmpty());
                        assertTrue(transactionEngine.materialized,
                                "The builder must exercise the engine materialization boundary");
                    }
                    assertThrows(IllegalStateException.class,
                            () -> builder.build(transactionEngine));
                }
            }
        }
    }

    @Test
    void buildOnStaleSnapshotUsesSuppliedVersion(@TempDir Path tempDir) throws IOException {
        Path reservedPath = Files.createDirectory(tempDir.resolve("spaces +#?"));
        String tablePath = copyFixture(reservedPath);
        try (Engine engine = DefaultEngine.create(tablePath);
                Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            long nextVersion = snapshot.getVersion() + 1;
            try (Transaction transaction = snapshot
                    .buildUpdateTableTransaction("test", Operation.WRITE).build(engine)) {
                assertEquals(nextVersion, transaction.commit(engine));
            }
            try (Engine transactionEngine = DefaultEngine.create(tablePath);
                    Transaction transaction = snapshot
                            .buildUpdateTableTransaction("test", Operation.WRITE)
                            .build(transactionEngine)) {
                assertThrows(ConcurrentWriteException.class,
                        () -> transaction.commit(transactionEngine));
            }
            try (Snapshot latest = TableManager.loadSnapshot(engine, tablePath)) {
                assertEquals(nextVersion, latest.getVersion());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nativeValidationFailureIsTranslatedAtBuild(boolean planBased, @TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath)) {
            long version;
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
                version = snapshot.getVersion() + 1;
                Files.writeString(Paths.get(tablePath, "_delta_log",
                        String.format("%020d.json", version)),
                        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":7,"
                                + "\"writerFeatures\":[\"unknownWriterFeature\"]}}\n");
            }
            try (Engine transactionEngine = planBased
                            ? JnrPlanBasedEngine.createWithoutFallback(
                                    new MockFilesystemPlanExecutor())
                            : DefaultEngine.create(tablePath);
                    Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                    var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE)) {
                builder.withDataChange(false);
                UnsupportedTableFeatureException failure = assertThrows(
                        UnsupportedTableFeatureException.class,
                        () -> builder.build(transactionEngine));
                assertTrue(failure.getMessage().contains("unknownWriterFeature"));
                assertInstanceOf(RustKernelException.class, failure.getCause());
                assertEquals(version, snapshot.getVersion());
                assertThrows(IllegalStateException.class, () -> builder.build(transactionEngine));
                assertThrows(IllegalStateException.class,
                        () -> builder.withTransactionId("app", 1));
                assertThrows(IllegalStateException.class, () -> builder.withDataChange(true));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void postBuildDataChangeFailsWithoutInvalidatingTheTransaction(
            boolean dataChange, @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath);
                Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            Transaction transaction =
                    snapshot.buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                            .build(engine);
            try {
                assertThrows(
                        io.delta.kernel.exceptions.APIException.class,
                        () -> transaction.setDataChange(dataChange));
                assertTrue(transaction.getTopLevelColumnDefaults(engine).isEmpty());
            } finally {
                transaction.close();
            }
        }
    }

    @Test
    void buildUpdateTableTransactionThreadsNonWriteOperationToCommitInfo(@TempDir Path tempDir)
            throws IOException {
        // A non-WRITE operation is threaded through the with_operation FFI and recorded in
        // commitInfo.operation, rather than being rejected as it was before the FFI surface
        // exposed with_operation.
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        for (Operation op : new Operation[]{
                Operation.STREAMING_UPDATE, Operation.MANUAL_UPDATE}) {
            Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
            long newVersion;
            Transaction txn = snapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", op)
                .build(engine);
            try {
                assertInstanceOf(JnrTransaction.class, txn,
                    "[" + op + "] JNR backend must produce a JnrTransaction");
                newVersion = txn.commit(engine);
            } finally {
                txn.close();
            }
            Path commitPath = Paths.get(
                String.format("%s/_delta_log/%020d.json", tablePath, newVersion));
            String commitBody = Files.readString(commitPath);
            assertTrue(
                commitBody.contains("\"operation\":\"" + op.getDescription() + "\""),
                "[" + op + "] commitInfo.operation should record '" + op.getDescription()
                    + "'; got: " + commitBody);
        }
    }

    @Test
    void buildUpdateTableTransactionRejectsCreateAndReplaceTableAtConstruction(
            @TempDir Path tempDir) throws IOException {
        // CREATE_TABLE / REPLACE_TABLE are not existing-table operations, so the JNR
        // builder rejects them at construction. The build(engine) call should not be
        // reached.
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        for (Operation op : new Operation[]{Operation.CREATE_TABLE, Operation.REPLACE_TABLE}) {
            IllegalArgumentException e = assertThrows(
                IllegalArgumentException.class,
                () -> snapshot.buildUpdateTableTransaction("Spark-Delta-IO", op),
                "expected IllegalArgumentException for operation=" + op);
            assertTrue(e.getMessage().contains(op.toString()),
                "[" + op + "] message should reference " + op + ": " + e.getMessage());
        }
    }

    @Test
    void emptyCommitBumpsVersion(@TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        Transaction txn = snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);
        try {
            long newVersion = txn.commit(engine);
            assertEquals(oldVersion + 1, newVersion);
        } finally {
            txn.close();
        }
    }

    @Test
    void getLatestTransactionVersionReadsSetTransaction(@TempDir Path tempDir) throws IOException {
        // Seed a SetTransaction (txn) action into a fresh commit on the copied fixture, then
        // read it back through the FFI get_app_id_version path.
        String tablePath = copyFixture(tempDir);
        String appId = "streaming-query-abc";
        long txnVersion = 7L;
        Path commit2 = Paths.get(tablePath, "_delta_log",
            String.format("%020d.json", 2L));
        String commitBody =
            "{\"commitInfo\":{\"timestamp\":1712091411999,\"operation\":\"STREAMING UPDATE\"}}\n"
                + "{\"txn\":{\"appId\":\"" + appId + "\",\"version\":" + txnVersion
                + ",\"lastUpdated\":1712091411999}}\n";
        Files.writeString(commit2, commitBody);

        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        try {
            assertEquals(Optional.of(txnVersion),
                snapshot.getLatestTransactionVersion(engine, appId),
                "seeded SetTransaction version should be read back");
            assertEquals(Optional.empty(),
                snapshot.getLatestTransactionVersion(engine, "never-committed-app"),
                "unknown app id should return empty");
        } finally {
            snapshot.close();
        }
    }

    @Test
    void snapshotOperationsIgnoreUnrelatedEngineArgument(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             JnrDefaultEngine unrelatedEngine = new JnrDefaultEngine()) {
            unrelatedEngine.close();
            assertEquals(
                Optional.empty(), snapshot.getDomainMetadata(unrelatedEngine, "missing-domain"));
            assertEquals(
                Optional.empty(),
                snapshot.getLatestTransactionVersion(unrelatedEngine, "missing-app-id"));
        }
    }

    @Test
    void withTransactionIdRoundTripsThroughCommit(@TempDir Path tempDir) throws IOException {
        // Write a SetTransaction via the FFI with_transaction_id path (withTransactionId ->
        // build -> commit), then read it back via get_app_id_version. Round-trips both the
        // write side (this fix) and the read side (getLatestTransactionVersion).
        String tablePath = copyFixture(tempDir);
        String appId = "streaming-query-roundtrip";
        long txnVersion = 11L;
        Engine engine = DefaultEngine.create(tablePath);

        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        Transaction txn = snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.STREAMING_UPDATE)
            .withTransactionId(appId, txnVersion)
            .build(engine);
        try {
            txn.commit(engine);
        } finally {
            txn.close();
        }

        Snapshot after = TableManager.loadSnapshot(engine, tablePath);
        try {
            assertEquals(Optional.of(txnVersion),
                after.getLatestTransactionVersion(engine, appId),
                "committed SetTransaction version should round-trip");
        } finally {
            after.close();
        }
    }

    @Test
    void addFilesAndCommit(@TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        Transaction txn = snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);
        try {
            DataFileStatus added =
                SyntheticFiles.withNumRecords("smoke-test.parquet", 1024L, 42L);
            txn.addFiles(
                engine, List.of(added), List.of(Map.of("letter", "a")));
            long newVersion = txn.commit(engine);
            assertEquals(oldVersion + 1, newVersion);
            assertAddDataChange(tablePath, newVersion, true);
        } finally {
            txn.close();
        }
    }

    @ParameterizedTest
    @CsvSource({"true,", "false,", "true,true", "true,false", "false,true", "false,false"})
    void snapshotDataChangeIntentAndSetterOverrideReachCommittedAddAndTransactionId(
            boolean initialDataChange, Boolean overriddenDataChange, @TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        Path existingDataFile;
        try (var partitionFiles = Files.list(Path.of(tablePath, "letter=a"))) {
            existingDataFile = partitionFiles
                    .filter(partitionFile -> partitionFile.toString().endsWith(".parquet"))
                    .findFirst().orElseThrow();
        }
        DataFileStatus existingLogicalFile = new DataFileStatus(
                "letter=a/" + existingDataFile.getFileName(),
                Files.size(existingDataFile),
                Files.getLastModifiedTime(existingDataFile).toMillis(),
                Optional.empty());
        boolean committedDataChange =
                overriddenDataChange == null ? initialDataChange : overriddenDataChange;
        try (Engine engine = DefaultEngine.create(tablePath);
                Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                var builder = snapshot.buildUpdateTableTransaction(
                        "Spark-Delta-IO", Operation.WRITE, initialDataChange)) {
            if (overriddenDataChange != null) {
                assertSame(builder, builder.withDataChange(overriddenDataChange));
            }
            builder.withTransactionId("data-change-test", 7L);
            try (Transaction transaction = builder.build(engine)) {
                transaction.addFiles(engine,
                        List.of(existingLogicalFile), List.of(Map.of("letter", "a")));
                long committedVersion = transaction.commit(engine);
                assertEquals(snapshot.getVersion() + 1, committedVersion);
                assertAddDataChange(tablePath, committedVersion, committedDataChange);
            }
            try (Snapshot committedSnapshot = TableManager.loadSnapshot(engine, tablePath)) {
                assertEquals(Optional.of(7L),
                        committedSnapshot.getLatestTransactionVersion(engine, "data-change-test"));
            }
        }
    }

    private static void assertAddDataChange(String tablePath, long version, boolean expected)
            throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        int addCount = 0;
        Path commit = Paths.get(tablePath, "_delta_log", String.format("%020d.json", version));
        for (String action : Files.readAllLines(commit)) {
            JsonNode add = mapper.readTree(action).get("add");
            if (add != null) {
                assertEquals(expected, add.get("dataChange").booleanValue());
                addCount++;
            }
        }
        assertEquals(1, addCount);
    }

    private static final class EncodedUrlCheckingEngine implements JnrEngine {
        private final JnrEngine delegate = new JnrDefaultEngine();
        private final String expectedUrl;
        private boolean materialized;

        private EncodedUrlCheckingEngine(String expectedUrl) {
            this.expectedUrl = expectedUrl;
        }

        @Override
        public <R> R withMaterializedHandle(
                String tablePath, PathEncoding encoding, Function<Pointer, R> operation) {
            assertEquals(expectedUrl, tablePath);
            assertEquals(PathEncoding.ENCODED_URL, encoding);
            materialized = true;
            return delegate.withMaterializedHandle(tablePath, encoding, operation);
        }

        @Override
        public <R> R withHandle(Function<Pointer, R> operation) {
            return delegate.withHandle(operation);
        }

        @Override
        public Optional<RustException> lastEngineError(String operation) {
            return delegate.lastEngineError(operation);
        }

        @Override
        public boolean isClosed() {
            return delegate.isClosed();
        }

        @Override
        public void close() {
            delegate.close();
        }
    }
}
