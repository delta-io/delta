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


import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.LinkedHashMap;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.JnrOnly;

/**
 * Unit + integration tests for the drop-in FFI
 * {@link CreateTableTransactionBuilderImpl}.
 */
@JnrOnly
class CreateTableTransactionBuilderImplTest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true);

    // === Construction ===============================================================

    @Test
    void ctorRejectsNullTablePath() {
        assertThrows(NullPointerException.class,
            () -> new CreateTableTransactionBuilderImpl(null, SCHEMA, "info"));
    }

    @Test
    void ctorRejectsNullSchema() {
        assertThrows(NullPointerException.class,
            () -> new CreateTableTransactionBuilderImpl("/tmp/x", null, "info"));
    }

    @Test
    void ctorRejectsNullEngineInfo() {
        assertThrows(NullPointerException.class,
            () -> new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, null));
    }

    // === withTableProperties ========================================================

    @Test
    void withTablePropertiesNullIsNoOp() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        assertSame(b, b.withTableProperties(null));
    }

    @Test
    void withTablePropertiesAccumulatesAcrossCalls(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("props")).toString();
        Engine engine = DefaultEngine.create(path);

        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl(path, SCHEMA, "info");
        b.withTableProperties(mapOf("k1", "v1"));
        b.withTableProperties(mapOf("k2", "v2"));

        try (Transaction txn = b.build(engine)) {
            assertEquals(0L, txn.commit(engine));
        }
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
            Map<String, String> props = snapshot.getTableProperties();
            assertEquals("v1", props.get("k1"));
            assertEquals("v2", props.get("k2"));
        }
    }

    @Test
    void withTablePropertiesConflictThrows() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        b.withTableProperties(mapOf("k", "v1"));
        IllegalArgumentException e = assertThrows(IllegalArgumentException.class,
            () -> b.withTableProperties(mapOf("k", "v2")));
        assertTrue(e.getMessage().contains("'k'"),
            "message should mention the conflicting key: " + e.getMessage());
    }

    @Test
    void withTablePropertiesSameValueIsAccepted() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        b.withTableProperties(mapOf("k", "v"));
        assertDoesNotThrow(() -> b.withTableProperties(mapOf("k", "v")));
    }

    // === withDataLayoutSpec =========================================================

    @Test
    void withDataLayoutSpecNullRejected() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        assertThrows(NullPointerException.class, () -> b.withDataLayoutSpec(null));
    }

    @Test
    void withDataLayoutSpecNoDataLayoutIsNoOp() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        assertSame(b, b.withDataLayoutSpec(DataLayoutSpec.noDataLayout()));
    }

    @Test
    void withDataLayoutSpecStagesNestedClustering() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        DataLayoutSpec clustered = DataLayoutSpec.clustered(
            List.of(new Column(new String[] {"parent", "child"})));
        assertSame(b, b.withDataLayoutSpec(clustered));
    }

    // === build ======================================================================

    @Test
    void buildRejectsNullEngine() {
        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl("/tmp/x", SCHEMA, "info");
        assertThrows(NullPointerException.class, () -> b.build(null));
    }

    @Test
    void buildTwiceThrowsIllegalState(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("twice")).toString();
        Engine engine = DefaultEngine.create(path);

        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl(path, SCHEMA, "info");
        try (Transaction txn = b.build(engine)) {
            txn.commit(engine);
        }
        IllegalStateException e = assertThrows(IllegalStateException.class,
            () -> b.build(engine));
        assertTrue(e.getMessage().contains("already built"));
    }

    @Test
    void withTablePropertiesAfterBuildThrowsIllegalState(@TempDir Path tempDir)
            throws Exception {
        String path = Files.createDirectory(tempDir.resolve("seal")).toString();
        Engine engine = DefaultEngine.create(path);

        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl(path, SCHEMA, "info");
        try (Transaction txn = b.build(engine)) {
            txn.commit(engine);
        }
        assertThrows(IllegalStateException.class,
            () -> b.withTableProperties(mapOf("a", "b")));
    }

    @Test
    void preFfiFailureLeavesBuilderReusable() {
        // `built = true` is set only after the FFI work succeeds, so a null-engine NPE
        // (which happens before any native allocation) must not permanently seal the
        // builder. Guards against accidental tightening of the `ensureNotBuilt` contract.
        CreateTableTransactionBuilderImpl b = new CreateTableTransactionBuilderImpl(
            "/tmp/nonexistent", SCHEMA, "info");
        assertThrows(NullPointerException.class, () -> b.build(null));
        // A second call must surface the SAME NPE, not an IllegalStateException saying
        // the builder was already built.
        assertThrows(NullPointerException.class, () -> b.build(null));
    }

    @Test
    void endToEndCreateTableRoundTripsSchemaAndCommit(@TempDir Path tempDir)
            throws Exception {
        String path = Files.createDirectory(tempDir.resolve("basic")).toString();
        Engine engine = DefaultEngine.create(path);

        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl(path, SCHEMA, "info");
        try (Transaction txn = b.build(engine)) {
            try (TransactionCommitResult result =
                txn.commit(engine, CloseableIterable.emptyIterable())) {
                assertEquals(0L, result.getVersion());
            }
        }
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
            assertEquals(0L, snapshot.getVersion());
            assertEquals(SCHEMA, snapshot.getSchema());
        }
    }

    @Test
    void buildOnMissingLocalDirectoryAutoCreates(@TempDir Path tempDir) throws Exception {
        // Point at a sub-path that does NOT yet exist; the mkdirs workaround should
        // create it before the Rust FFI validates the URI. Must use the lazy Hadoop
        // engine variant (not DefaultEngine.create(String)) because the eager-by-path
        // variant materializes the native engine against the target at construction
        // time, which would fail before the builder's mkdir runs.
        Path target = tempDir.resolve("autocreate");
        assertFalse(Files.exists(target));
        Engine engine = DefaultEngine.create(new org.apache.hadoop.conf.Configuration());

        CreateTableTransactionBuilderImpl b =
            new CreateTableTransactionBuilderImpl(target.toString(), SCHEMA, "info");
        try (Transaction txn = b.build(engine)) {
            assertEquals(0L, txn.commit(engine));
        }
        assertTrue(Files.isDirectory(target));
    }

    // === Helpers ====================================================================

    private static Map<String, String> mapOf(String k, String v) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put(k, v);
        return m;
    }
}
