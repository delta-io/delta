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

package io.delta.kernel.internal.ffi.jnr.transaction;

import io.delta.kernel.nativeapi.CatalogCommitterFactory;
import io.delta.kernel.util.JnrOnly;

import io.delta.kernel.Operation;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.*;

/** Unit + integration tests for the drop-in JNR {@link UpdateTableTransactionBuilderImpl}. */
@JnrOnly
class UpdateTableTransactionBuilderImplTest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true);

    // === Construction (no native call required) =====================================

    @Test
    void ctorRejectsNullSnapshot() {
        assertThrows(NullPointerException.class,
            () -> new UpdateTableTransactionBuilderImpl(null, "info", Operation.WRITE));
    }

    @Test
    void ctorRejectsNullEngineInfo() {
        assertThrows(NullPointerException.class,
            () -> new UpdateTableTransactionBuilderImpl(
                stubSnapshot(), null, Operation.WRITE));
    }

    @Test
    void ctorRejectsNullOperation() {
        assertThrows(NullPointerException.class,
            () -> new UpdateTableTransactionBuilderImpl(
                stubSnapshot(), "info", null));
    }

    @Test
    void ctorRejectsCreateTableOperation() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> new UpdateTableTransactionBuilderImpl(
                stubSnapshot(), "info", Operation.CREATE_TABLE));
        assertTrue(e.getMessage().contains("CREATE_TABLE"),
            "message should reference CREATE_TABLE: " + e.getMessage());
    }

    @Test
    void ctorRejectsReplaceTableOperation() {
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> new UpdateTableTransactionBuilderImpl(
                stubSnapshot(), "info", Operation.REPLACE_TABLE));
        assertTrue(e.getMessage().contains("REPLACE_TABLE"),
            "message should reference REPLACE_TABLE: " + e.getMessage());
    }

    @ParameterizedTest
    @EnumSource(value = Operation.class, names = {"WRITE", "STREAMING_UPDATE", "MANUAL_UPDATE"})
    void preNativeGuardsPreserveConfiguredBuilder(Operation operation, @TempDir Path tempDir)
            throws Exception {
        try (Engine engine = DefaultEngine.create(tempDir.toString())) {
            var create = new CreateTableTransactionBuilderImpl(tempDir.toString(), SCHEMA, "info");
            try (Transaction transaction = create.build(engine)) {
                transaction.commit(engine);
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tempDir.toString());
                    UpdateTableTransactionBuilder builder =
                            snapshot.buildUpdateTableTransaction("info", operation)) {
                assertSame(builder, builder.withTransactionId("app-1", 3L));
                assertSame(builder, builder.withDataChange(false));
                assertThrows(NullPointerException.class, () -> builder.withTransactionId(null, 4L));
                assertThrows(NullPointerException.class, () -> builder.build(null));
                assertThrows(NullPointerException.class, () -> builder.build(null));
                var failure = assertThrows(IllegalArgumentException.class,
                        () -> builder.build(stubEngine()));
                assertTrue(failure.getMessage().contains("JNR-backed Engine"));
                try (Transaction transaction = builder.build(engine)) {
                    transaction.commit(engine);
                }
            }
            try (Snapshot latest = TableManager.loadSnapshot(engine, tempDir.toString())) {
                assertEquals(Optional.of(3L), latest.getLatestTransactionVersion(engine, "app-1"));
            }
        }
    }

    // === end-to-end (native lib required) ===========================================

    @Test
    void endToEndBuildOnExistingTable(@TempDir Path tempDir) throws Exception {
        Path table = Files.createDirectory(tempDir.resolve("end2end"));
        Engine engine = DefaultEngine.create(table.toString());

        // Set up: create an unpartitioned Delta table so transaction() has something
        // to open.
        CreateTableTransactionBuilderImpl create = new CreateTableTransactionBuilderImpl(
            table.toString(), SCHEMA, "info");
        try (Transaction createTxn = create.build(engine)) {
            createTxn.commit(engine);
        }

        try (Snapshot snapshot = TableManager.loadSnapshot(engine, table.toString())) {
            UpdateTableTransactionBuilderImpl b = new UpdateTableTransactionBuilderImpl(
                snapshot, "info", Operation.WRITE);
            try (Transaction txn = b.build(engine)) {
                assertNotNull(txn);
            }
        }
    }

    @Test
    void spiRoutesSnapshotBuildUpdateTableToNativeImpl(@TempDir Path tempDir) throws Exception {
        // Locks the JnrTableManagerSpi.buildUpdateTableTransaction override -- every other
        // test constructs the impl directly, so a deletion of that override would go
        // unnoticed here. The SPI returns its own JNR builder (not the default-throws stub).
        Path table = Files.createDirectory(tempDir.resolve("spi_route"));
        Engine engine = DefaultEngine.create(table.toString());

        CreateTableTransactionBuilderImpl create = new CreateTableTransactionBuilderImpl(
            table.toString(), SCHEMA, "info");
        try (Transaction createTxn = create.build(engine)) {
            createTxn.commit(engine);
        }

        try (Snapshot snapshot = TableManager.loadSnapshot(engine, table.toString())) {
            UpdateTableTransactionBuilder b =
                snapshot.buildUpdateTableTransaction("info", Operation.WRITE);
            // The SPI override must return a working builder, not the default-throws stub.
            try (Transaction txn = b.build(engine)) {
                assertNotNull(txn);
            }
        }
    }

    @Test
    void buildTwiceThrowsIllegalState(@TempDir Path tempDir) throws Exception {
        Path table = Files.createDirectory(tempDir.resolve("twice"));
        Engine engine = DefaultEngine.create(table.toString());

        CreateTableTransactionBuilderImpl create = new CreateTableTransactionBuilderImpl(
            table.toString(), SCHEMA, "info");
        try (Transaction createTxn = create.build(engine)) {
            createTxn.commit(engine);
        }

        try (Snapshot snapshot = TableManager.loadSnapshot(engine, table.toString())) {
            UpdateTableTransactionBuilderImpl b = new UpdateTableTransactionBuilderImpl(
                snapshot, "info", Operation.WRITE);
            try (Transaction txn = b.build(engine)) {
                assertNotNull(txn);
            }
            IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> b.build(engine));
            assertTrue(e.getMessage().contains("consumed"), e.getMessage());
            assertThrows(IllegalStateException.class, () -> b.withTransactionId("app", 1));
            assertThrows(IllegalStateException.class, () -> b.withDataChange(false));
        }
    }

    @Test
    void constructorRejectsNonJnrSnapshotBeforeAllocatingBuilder() {
        for (Snapshot snapshot : List.of(stubSnapshot(), stubSnapshotWithCommitter())) {
            var failure = assertThrows(IllegalArgumentException.class,
                    () -> new UpdateTableTransactionBuilderImpl(snapshot, "info", Operation.WRITE));
            assertTrue(failure.getMessage().contains("JnrSnapshot"), failure.getMessage());
        }
    }

    @Test
    void closeUnbuiltBuilderRejectsConfigurationWithoutClosingSnapshot(@TempDir Path tempDir)
            throws Exception {
        try (Engine engine = DefaultEngine.create(tempDir.toString())) {
            var create = new CreateTableTransactionBuilderImpl(tempDir.toString(), SCHEMA, "info");
            try (Transaction transaction = create.build(engine)) {
                transaction.commit(engine);
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tempDir.toString());
                    UpdateTableTransactionBuilder builder =
                            snapshot.buildUpdateTableTransaction("info", Operation.WRITE)) {
                builder.withTransactionId("unused", 1);
                builder.close();
                builder.close();
                assertThrows(IllegalStateException.class, () -> builder.build(engine));
                assertThrows(IllegalStateException.class,
                        () -> builder.withTransactionId("app", 1));
                assertThrows(IllegalStateException.class, () -> builder.withDataChange(true));
                assertThrows(IllegalStateException.class, () -> builder.withDataChange(false));
                assertEquals(0L, snapshot.getVersion());
                try (UpdateTableTransactionBuilder next =
                                snapshot.buildUpdateTableTransaction("info", Operation.WRITE);
                        Transaction transaction = next.build(engine)) {
                    assertEquals(1L, transaction.commit(engine));
                }
            }
        }
    }

    // === Helpers ====================================================================

    /**
     * Non-native Snapshot stub for constructor validation; methods throw AssertionError so
     * accidental use surfaces as a test failure rather than a silent success.
     */
    private static Snapshot stubSnapshot() {
        return new Snapshot() {
            @Override public long getVersion() {
                throw new AssertionError("stubSnapshot.getVersion should not be called");
            }
            @Override public long getTimestamp(Engine engine) {
                throw new AssertionError("stubSnapshot.getTimestamp should not be called");
            }
            @Override public StructType getSchema() {
                throw new AssertionError("stubSnapshot.getSchema should not be called");
            }
            @Override public List<String> getPartitionColumnNames() {
                throw new AssertionError("stubSnapshot.getPartitionColumnNames should not be called");
            }
            @Override public Optional<String> getDomainMetadata(Engine engine, String domain) {
                throw new AssertionError("stubSnapshot.getDomainMetadata should not be called");
            }
            @Override public Optional<String> getDomainMetadata(String domain) {
                throw new AssertionError("stubSnapshot.getDomainMetadata should not be called");
            }
            @Override public Protocol getProtocol() {
                throw new AssertionError("stubSnapshot.getProtocol should not be called");
            }
            @Override public Metadata getMetadata() {
                throw new AssertionError("stubSnapshot.getMetadata should not be called");
            }
            @Override public Map<String, String> getTableProperties() {
                throw new AssertionError("stubSnapshot.getTableProperties should not be called");
            }
            @Override public ScanBuilder getScanBuilder() {
                throw new AssertionError("stubSnapshot.getScanBuilder should not be called");
            }
            @Override public String getPath() {
                throw new AssertionError("stubSnapshot.getPath should not be called");
            }
            @Override public String getLogPath() {
                throw new AssertionError("stubSnapshot.getLogPath should not be called");
            }
            @Override public void close() {}
        };
    }

    private static Snapshot stubSnapshotWithCommitter() {
        Committer committer = CatalogCommitterFactory.fromCallback(
            "9f8e7d6c-5b4a-4392-8170-6f5e4d3c2b1a", "stub_catalog", "stub_schema", "stub_table",
            "file:/tmp/stub-table",
            req -> null);
        return new Snapshot() {
            @Override public Committer getCommitter() {
                return committer;
            }
            @Override public long getVersion() {
                throw new AssertionError("stubSnapshotWithCommitter.getVersion should not be called");
            }
            @Override public long getTimestamp(Engine engine) {
                throw new AssertionError("stubSnapshotWithCommitter.getTimestamp should not be called");
            }
            @Override public StructType getSchema() {
                throw new AssertionError("stubSnapshotWithCommitter.getSchema should not be called");
            }
            @Override public List<String> getPartitionColumnNames() {
                throw new AssertionError(
                    "stubSnapshotWithCommitter.getPartitionColumnNames should not be called");
            }
            @Override public Optional<String> getDomainMetadata(Engine engine, String domain) {
                throw new AssertionError(
                    "stubSnapshotWithCommitter.getDomainMetadata should not be called");
            }
            @Override public Optional<String> getDomainMetadata(String domain) {
                throw new AssertionError(
                    "stubSnapshotWithCommitter.getDomainMetadata should not be called");
            }
            @Override public Protocol getProtocol() {
                throw new AssertionError("stubSnapshotWithCommitter.getProtocol should not be called");
            }
            @Override public Metadata getMetadata() {
                throw new AssertionError("stubSnapshotWithCommitter.getMetadata should not be called");
            }
            @Override public Map<String, String> getTableProperties() {
                throw new AssertionError(
                    "stubSnapshotWithCommitter.getTableProperties should not be called");
            }
            @Override public ScanBuilder getScanBuilder() {
                throw new AssertionError("stubSnapshotWithCommitter.getScanBuilder should not be called");
            }
            @Override public String getPath() {
                return "/unused";
            }
            @Override public String getLogPath() {
                throw new AssertionError("stubSnapshotWithCommitter.getLogPath should not be called");
            }
            @Override public void close() {}
        };
    }

    /** Stub engine for guards that never reach the native call site. */
    private static Engine stubEngine() {
        return new Engine() {
            @Override public void close() {}
        };
    }
}
