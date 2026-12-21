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

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.MaxCatalogVersionException;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.nativeapi.CatalogCommitCallback;
import io.delta.kernel.nativeapi.CatalogCommitRequest;
import io.delta.kernel.nativeapi.CatalogCommitterFactory;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke tests for the catalog committer FFI path. Requires {@code delta-kernel-unity-catalog}
 * in the kernel build.
 */
@JnrOnly
class JnrCatalogCommitterSmokeTest {

    // UC clients parse the table id as a UUID, so the committer requires one.
    private static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
    private static final String CATALOG = "test_catalog";
    private static final String SCHEMA = "test_schema";
    private static final String TABLE_NAME = "test_table";

    private static final String FIXTURE =
        TestResourceUtil.getResourcePath(
            JnrCatalogCommitterSmokeTest.class, "/basic_partitioned/delta");

    private static String copyFixture(Path tempDir) throws IOException {
        return FixtureSeeder.copyDirectory(
            FIXTURE, tempDir.resolve("basic_partitioned/delta"));
    }

    private static Transaction openUpdateTransaction(
            Engine engine, Snapshot snapshot, String engineInfo) {
        return snapshot.buildUpdateTableTransaction(engineInfo, Operation.WRITE).build(engine);
    }

    @Test
    void loadCatalogManagedTableWithoutMaxCatalogVersionThrowsTypedError(@TempDir Path tempDir)
            throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Engine engine = DefaultEngine.create(tablePath);

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)) {
            MaxCatalogVersionException error =
                assertThrows(MaxCatalogVersionException.class, builder::build);
            RustKernelException cause =
                assertInstanceOf(RustKernelException.class, error.getCause());
            assertEquals(53, cause.etype());
            assertTrue(cause.getMessage().contains(
                "Max catalog version is required when loading the latest "
                    + "catalog-managed snapshot"));
        }
    }

    @Test
    void maxCatalogVersionBoundsPathBasedTable(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        Files.writeString(Path.of(tablePath, "_delta_log", "00000000000000000001.json"),
            "{\"commitInfo\":{\"timestamp\":1,\"operation\":\"WRITE\"}}\n");
        Engine engine = DefaultEngine.create(tablePath);

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withMaxCatalogVersion(0);
             Snapshot snapshot = builder.build()) {
            assertEquals(0, snapshot.getVersion());
        }
        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath);
             Snapshot snapshot = builder.build()) {
            assertEquals(1, snapshot.getVersion());
        }
        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .atVersion(1).withMaxCatalogVersion(0)) {
            assertThrows(MaxCatalogVersionException.class, builder::build);
        }
    }

    @Test
    void explicitCatalogManagedVersionDoesNotRequireMaxCatalogVersion(@TempDir Path tempDir)
            throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Engine engine = DefaultEngine.create(tablePath);
        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath).atVersion(0);
             Snapshot snapshot = builder.build()) {
            assertEquals(0, snapshot.getVersion());
        }
    }

    @Test
    void commitRoutesThroughCatalogCommitterAndRejectsNonCatalogManagedTable(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        AtomicInteger callbackInvocations = new AtomicInteger(0);
        CatalogCommitCallback callback = req -> {
            callbackInvocations.incrementAndGet();
            return null;
        };
        Committer committer = CatalogCommitterFactory.fromCallback(
            TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, tablePath, callback);
        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withCommitter(committer);
             Snapshot snapshot = builder.build()) {
            Transaction txn = openUpdateTransaction(engine, snapshot, "test");
            try {
                assertInstanceOf(JnrTransaction.class, txn,
                    "Catalog committer path must produce a JnrTransaction, got: " + txn.getClass());
                KernelException e = assertThrows(
                    KernelException.class,
                    () -> txn.commit(engine),
                    "commit on a non-catalog-managed table must be rejected by the catalog "
                        + "committer");
                assertInstanceOf(RustKernelException.class, e.getCause(),
                    "the kernel's rejection should remain the cause");
                assertTrue(e.getMessage().contains("catalog committer"),
                    "commit error should surface the kernel's catalog-committer rejection "
                        + "message; got: " + e.getMessage());
                assertEquals(0, callbackInvocations.get(),
                    "callback must not be invoked when catalog-managed validation fails "
                        + "first");
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void versionOneCommitFiresCallbackWithCommitRequest(@TempDir Path tempDir) throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Engine engine = DefaultEngine.create(tablePath);

        AtomicInteger invocations = new AtomicInteger(0);
        AtomicReference<CatalogCommitRequest> captured = new AtomicReference<>();
        CatalogCommitCallback callback = req -> {
            invocations.incrementAndGet();
            captured.set(req);
            return null;
        };

        long committedVersion;
        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withMaxCatalogVersion(0)
                .withCommitter(CatalogCommitterFactory.fromCallback(
                    TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, tablePath, callback));
             Snapshot snapshot = builder.build()) {
            assertEquals(0, snapshot.getVersion(), "fixture should load at version 0");

            Transaction txn = openUpdateTransaction(engine, snapshot, "test");
            try {
                committedVersion = txn.commit(engine);
            } finally {
                txn.close();
            }
        }

        assertEquals(1, committedVersion, "an empty commit on v0 should produce v1");
        assertEquals(1, invocations.get(), "the catalog commit callback must fire exactly once");

        CatalogCommitRequest req = captured.get();
        assertNotNull(req, "callback should have captured a CommitRequest");
        assertEquals(TABLE_ID, req.getTableId(), "table id should match the committer's");
        assertEquals(tablePath, req.getTableUri(), "table uri should match the committer's");
        assertEquals(CATALOG, req.getCatalog(), "catalog should match the committer's");
        assertEquals(SCHEMA, req.getSchema(), "schema should match the committer's");
        assertEquals(TABLE_NAME, req.getTableName(), "table name should match the committer's");
        assertTrue(req.getStagedCommit().isPresent(),
            "version>=1 commit should carry staged commit info");
        assertEquals(1, req.getStagedCommit().get().getVersion(),
            "staged commit version should be the new version");
        assertNotNull(req.getStagedCommit().get().getFileName(),
            "staged commit should carry the staged commit file name");
        assertTrue(req.getStagedCommit().get().getFileName().endsWith(".json"),
            "staged commit file should be a .json: "
                + req.getStagedCommit().get().getFileName());
    }

    @Test
    void versionOneCommitCallbackThrowAbortsCommitWithoutCrashing(@TempDir Path tempDir)
            throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Engine engine = DefaultEngine.create(tablePath);

        CatalogCommitCallback callback = req -> {
            throw new RuntimeException("catalog RPC failed");
        };

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withMaxCatalogVersion(0)
                .withCommitter(CatalogCommitterFactory.fromCallback(
                    TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, tablePath, callback));
             Snapshot snapshot = builder.build()) {
            Transaction txn = openUpdateTransaction(engine, snapshot, "test");
            try {
                KernelException e = assertThrows(
                    KernelException.class,
                    () -> txn.commit(engine),
                    "a throwing callback must abort the commit");
                assertInstanceOf(RustKernelException.class, e.getCause(),
                    "a Rust kernel failure should remain the cause");
                assertTrue(e.getMessage().contains("catalog commit callback threw"),
                    "commit error should surface the throw guard message; got: " + e.getMessage());
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void borrowedSnapshotRemainsUsableAfterTxnClose(@TempDir Path tempDir) throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Engine engine = DefaultEngine.create(tablePath);

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withMaxCatalogVersion(0)
                .withCommitter(CatalogCommitterFactory.fromCallback(
                    TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, tablePath, req -> null));
             Snapshot snapshot = builder.build()) {
            Transaction txn = openUpdateTransaction(engine, snapshot, "test");
            try {
                txn.commit(engine);
            } finally {
                txn.close();
            }
            assertEquals(0, snapshot.getVersion(),
                "borrowed snapshot must remain open and readable after txn.close()");
            assertDoesNotThrow(snapshot::getSchema,
                "borrowed snapshot schema must remain readable after txn.close()");
        }
    }

    @ParameterizedTest
    @CsvSource({"false,catalogManaged", "true,catalogManaged",
        "false,catalogOwned-preview", "true,catalogOwned-preview"})
    void publishIsNoOpWhenAllCatalogCommitsArePublished(
            boolean externalize, String feature, @TempDir Path tempDir) throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Path commit = Path.of(tablePath, "_delta_log", "00000000000000000000.json");
        Files.writeString(commit, Files.readString(commit).replace("catalogManaged", feature));
        Engine engine = DefaultEngine.create(tablePath);

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withMaxCatalogVersion(0)
                .withCommitter(CatalogCommitterFactory.fromCallback(
                    TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, tablePath, req -> null));
             Snapshot snapshot = builder.build()) {
            var schema = snapshot.getSchema();
            if (externalize) {
                snapshot.externalize();
                snapshot.internalize();
            }
            assertEquals(schema, snapshot.getSchema());
            try (var scanBuilder = snapshot.getScanBuilder(); var scan = scanBuilder.build()) {
                assertNotNull(scan.getScanState(engine));
            }
            try (Snapshot published = snapshot.publish(engine)) {
                assertEquals(0L, published.getVersion());
                assertInstanceOf(JnrSnapshot.class, published);
            }
        }
    }

    @Test
    void versionOneCommitCallbackErrorAbortsCommitAndSurfacesMessage(@TempDir Path tempDir)
            throws IOException {
        String tablePath = writeCatalogManagedV0Table(tempDir.resolve("uc_table"));
        Engine engine = DefaultEngine.create(tablePath);

        AtomicInteger invocations = new AtomicInteger(0);
        String catalogError = "catalog rejected: version conflict";
        CatalogCommitCallback callback = req -> {
            invocations.incrementAndGet();
            return catalogError;
        };
        Engine unrelatedEngine = new Engine() {
            @Override public void close() {}
        };

        try (SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                .withMaxCatalogVersion(0)
                .withCommitter(CatalogCommitterFactory.fromCallback(
                    TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, tablePath, callback));
             Snapshot snapshot = builder.build()) {
            Transaction txn = openUpdateTransaction(engine, snapshot, "test");
            try {
                KernelException e = assertThrows(
                    KernelException.class,
                    () -> txn.commit(unrelatedEngine),
                    "a non-null callback result must abort the commit");
                assertInstanceOf(RustKernelException.class, e.getCause(),
                    "a Rust kernel failure should remain the cause");
                assertEquals(1, invocations.get(), "callback should have been invoked once");
                assertTrue(e.getMessage().contains(catalogError),
                    "commit error should carry the callback's message; got: " + e.getMessage());
            } finally {
                txn.close();
            }
        }
    }

    /** Minimal catalog-managed v0 table for callback tests. */
    private static String writeCatalogManagedV0Table(Path tableDir) throws IOException {
        Path logDir = tableDir.resolve("_delta_log");
        Files.createDirectories(logDir);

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
        Files.write(
            logDir.resolve("00000000000000000000.json"),
            contents.getBytes(StandardCharsets.UTF_8));
        return tableDir.toString();
    }

}
