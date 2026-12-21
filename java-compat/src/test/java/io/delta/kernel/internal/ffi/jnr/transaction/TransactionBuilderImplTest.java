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


import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Table;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.JnrOnly;

/** Unit + integration tests for the drop-in FFI {@link TransactionBuilderImpl}. */
@JnrOnly
class TransactionBuilderImplTest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true);

    // === Construction ===============================================================

    @Test
    void ctorRejectsNullTablePath() {
        assertThrows(NullPointerException.class,
            () -> new TransactionBuilderImpl(null, "info", Operation.CREATE_TABLE));
    }

    @Test
    void ctorRejectsNullEngineInfo() {
        assertThrows(NullPointerException.class,
            () -> new TransactionBuilderImpl("/tmp/x", null, Operation.CREATE_TABLE));
    }

    @Test
    void ctorRejectsNullOperation() {
        assertThrows(NullPointerException.class,
            () -> new TransactionBuilderImpl("/tmp/x", "info", null));
    }

    // === Fluent guards ==============================================================

    @Test
    void withSchemaRejectsNull() {
        TransactionBuilderImpl b =
            new TransactionBuilderImpl("/tmp/x", "info", Operation.CREATE_TABLE);
        assertThrows(NullPointerException.class, () -> b.withSchema(null, null));
    }

    @Test
    void withTablePropertiesNullIsNoOp() {
        TransactionBuilderImpl b =
            new TransactionBuilderImpl("/tmp/x", "info", Operation.CREATE_TABLE);
        assertSame(b, b.withTableProperties(null, null));
    }

    // === build guards ===============================================================

    @Test
    void buildRejectsNullEngine() {
        TransactionBuilderImpl b =
            new TransactionBuilderImpl("/tmp/x", "info", Operation.CREATE_TABLE);
        assertThrows(NullPointerException.class, () -> b.build(null));
    }

    @Test
    void buildWithNonCreateTableOperationThrowsUnsupported() {
        for (Operation op : new Operation[] {
                Operation.WRITE, Operation.STREAMING_UPDATE,
                Operation.REPLACE_TABLE, Operation.MANUAL_UPDATE }) {
            TransactionBuilderImpl b = new TransactionBuilderImpl("/tmp/x", "info", op);
            UnsupportedOperationException e = assertThrows(
                UnsupportedOperationException.class,
                () -> b.build(stubEngine()),
                "Operation " + op + " should fail");
            assertTrue(e.getMessage().contains(op.toString()),
                "message should mention " + op + ": " + e.getMessage());
        }
    }

    @Test
    void buildWithoutSchemaThrowsIllegalState() {
        TransactionBuilderImpl b =
            new TransactionBuilderImpl("/tmp/x", "info", Operation.CREATE_TABLE);
        IllegalStateException e = assertThrows(IllegalStateException.class,
            () -> b.build(stubEngine()));
        assertTrue(e.getMessage().contains("schema is required"),
            "message should mention schema: " + e.getMessage());
    }

    @Test
    void buildWithPartitionColumnsRoundTrips(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("partitioned")).toString();
        try (Engine engine = DefaultEngine.create(path)) {
            var builder = Table.forPath(engine, path)
                .createTransactionBuilder(engine, "info", Operation.CREATE_TABLE);
            builder.withSchema(engine, SCHEMA).withPartitionColumns(engine, List.of("id"));
            try (Transaction txn = builder.build(engine)) {
                assertEquals(0L, txn.commit(engine));
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(List.of("id"), snapshot.getPartitionColumnNames());
            }
        }
    }

    @Test
    void buildWithEmptyPartitionColumnsIsAccepted(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("empty_parts")).toString();
        Engine engine = DefaultEngine.create(path);

        TransactionBuilderImpl b =
            new TransactionBuilderImpl(path, "info", Operation.CREATE_TABLE);
        b.withSchema(engine, SCHEMA);
        b.withPartitionColumns(engine, Collections.emptyList());
        try (Transaction txn = b.build(engine)) {
            try (var result = txn.commit(engine, CloseableIterable.emptyIterable())) {
                assertEquals(0L, result.getVersion());
            }
        }
    }

    @Test
    void buildWithNullPartitionColumnsIsAccepted(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("null_parts")).toString();
        Engine engine = DefaultEngine.create(path);

        TransactionBuilderImpl b =
            new TransactionBuilderImpl(path, "info", Operation.CREATE_TABLE);
        b.withSchema(engine, SCHEMA);
        b.withPartitionColumns(engine, null);
        try (Transaction txn = b.build(engine)) {
            assertEquals(0L, txn.commit(engine));
        }
    }

    @Test
    void buildTwiceThrowsIllegalState(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("twice")).toString();
        Engine engine = DefaultEngine.create(path);

        TransactionBuilderImpl b =
            new TransactionBuilderImpl(path, "info", Operation.CREATE_TABLE);
        b.withSchema(engine, SCHEMA);
        try (Transaction txn = b.build(engine)) {
            txn.commit(engine);
        }
        IllegalStateException e = assertThrows(IllegalStateException.class,
            () -> b.build(engine));
        assertTrue(e.getMessage().contains("already built"));
    }

    @Test
    void endToEndCreateTable(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("end2end")).toString();
        Engine engine = DefaultEngine.create(path);

        TransactionBuilderImpl b =
            new TransactionBuilderImpl(path, "info", Operation.CREATE_TABLE);
        b.withSchema(engine, SCHEMA)
            .withPartitionColumns(engine, Collections.emptyList())
            .withTableProperties(engine, mapOf("delta.appendOnly", "true"));
        try (Transaction txn = b.build(engine)) {
            try (var result = txn.commit(engine, CloseableIterable.emptyIterable())) {
                assertEquals(0L, result.getVersion());
            }
        }
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
            assertEquals(0L, snapshot.getVersion());
            assertEquals(SCHEMA, snapshot.getSchema());
            assertEquals("true", snapshot.getTableProperties().get("delta.appendOnly"));
        }
    }

    // === Helpers ====================================================================

    /**
     * Stub engine passed to guards that never reach an FFI call site. Real FFI paths
     * use a DefaultEngine instance directly.
     */
    private static Engine stubEngine() {
        return new Engine() {
            @Override public void close() {}
        };
    }

    private static Map<String, String> mapOf(String k, String v) {
        Map<String, String> m = new LinkedHashMap<>();
        m.put(k, v);
        return m;
    }
}
