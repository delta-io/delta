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

import io.delta.unified_kernel.internal.ffi.CreateTableFFI;

import io.delta.unified_kernel.internal.ffi.ExternResult;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.VoidType;

import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import org.apache.hadoop.conf.Configuration;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl;
import io.delta.kernel.nativeapi.CreateTableTransaction;
import io.delta.kernel.nativeapi.CreateTableTransactionBuilder;
import io.delta.kernel.util.JnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end smoke test for the JNR-native CREATE TABLE flow. Drives
 * {@link CreateTableTransactionBuilderImpl} (the dropin builder that
 * dispatches on engine type) with a {@link JnrDefaultEngine} so the JNR
 * branch routes through {@link JnrCreateTableTransactionBuilder} +
 * {@link CreateTableFFI}; that walks the kernel's
 * {@code new_create_table_txn_builder} -> {@code create_table_txn_builder_build} ->
 * {@code create_table_txn_commit} sequence including the schema-visitor upcall.
 */
@JnrOnly
class JnrCreateTableSmokeTest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true);

    private static final StructType VOID_SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("missing", VoidType.VOID, true);

    @Test
    void createTableEndToEnd(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-table")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = b.build(engine)) {
                long version = txn.commit(engine);
                assertEquals(0L, version, "first commit on a fresh table should be version 0");
            }

            // Reload via JNR and verify the schema round-trips.
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(0L, snapshot.getVersion());
                assertEquals(SCHEMA.toJson(), snapshot.getSchema().toJson());
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void createTablePreservesFieldMetadata(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-metadata")).toString();
        FieldMetadata metadata = FieldMetadata.builder()
            .putLong("delta.columnMapping.id", 1L)
            .putString("delta.columnMapping.physicalName", "col-abc123")
            .build();
        StructType schema = new StructType()
            .add(new StructField("id", IntegerType.INTEGER, false, metadata));
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl builder =
                new CreateTableTransactionBuilderImpl(path, schema, "Spark-Delta-IO");
            builder.withTableProperties(Map.of("delta.columnMapping.mode", "name"));
            try (Transaction transaction = builder.build(engine)) {
                assertEquals(0L, transaction.commit(engine));
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                FieldMetadata actualMetadata =
                    snapshot.getSchema().fields().get(0).getMetadata();
                assertEquals(
                    Long.valueOf(1L),
                    actualMetadata.getLong("delta.columnMapping.id"));
                assertEquals(
                    "col-abc123",
                    actualMetadata.getString("delta.columnMapping.physicalName"));
                assertEquals(metadata.getEntries(), actualMetadata.getEntries());
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void createTableAndApplyReadSchemaWithVoid(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-table-void")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl builder =
                new CreateTableTransactionBuilderImpl(path, VOID_SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = builder.build(engine)) {
                assertEquals(0L, txn.commit(engine));
            }

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path);
                 ScanBuilder scanBuilder = snapshot.getScanBuilder()) {
                assertEquals(VOID_SCHEMA.toJson(), snapshot.getSchema().toJson());
                scanBuilder.withReadSchema(snapshot.getSchema());
                try (Scan scan = scanBuilder.build()) {
                    assertNotNull(scan);
                }
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void createTableWithGeometryEnablesGeospatialFeature(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-table-geo")).toString();
        StructType schema = new StructType().add("geom", GeometryType.ofDefault(), true);
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl builder =
                new CreateTableTransactionBuilderImpl(path, schema, "Spark-Delta-IO");
            try (Transaction txn = builder.build(engine)) {
                assertEquals(0L, txn.commit(engine));
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(schema.toJson(), snapshot.getSchema().toJson());
                assertTrue(snapshot.getProtocol().getReaderFeatures().contains("geospatial"));
                assertTrue(snapshot.getProtocol().getWriterFeatures().contains("geospatial"));
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void createTableWithLazyHadoopEngine(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-table-lazy")).toString();
        Engine engine = new JnrDefaultEngineSpi().createLazy(new Configuration(false));
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = b.build(engine)) {
                assertSame(JnrCreateTableTransaction.class, txn.getClass(),
                    "JNR lazy Hadoop engine must materialize into the JNR-native CREATE TABLE "
                        + "impl");
                assertEquals(0L, txn.commit(engine));
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(SCHEMA.toJson(), snapshot.getSchema().toJson());
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void createTableWithProperties(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-with-props")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            // User-defined property only -- a delta.* protocol property would be
            // validated by the kernel and may require additional builder setup
            // (writer features, protocol upgrade) we do not yet expose.
            b.withTableProperties(java.util.Map.of(
                "custom.tag", "jnr-create-table-test"));
            try (Transaction txn = b.build(engine)) {
                long version = txn.commit(engine);
                assertEquals(0L, version);
            }

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                java.util.Map<String, String> props = snapshot.getTableProperties();
                assertNotNull(props);
                assertEquals("jnr-create-table-test", props.get("custom.tag"));
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void createTableWithDomainMetadata(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-create-with-domain")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            b.withTableProperties(Map.of("delta.feature.domainMetadata", "supported"));
            try (Transaction txn = b.build(engine)) {
                txn.withDomainMetadataAdded("test.domain", "{\"key\":\"value\"}");
                assertEquals(0L, txn.commit(engine));
            }

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(
                    "{\"key\":\"value\"}",
                    snapshot.getDomainMetadata(engine, "test.domain").orElseThrow());
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void buildTwiceThrowsIllegalState(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-twice")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = b.build(engine)) {
                txn.commit(engine);
            }
            IllegalStateException e = assertThrows(IllegalStateException.class,
                () -> b.build(engine));
            assertTrue(e.getMessage().contains("already built"));
        } finally {
            engine.close();
        }
    }

    @Test
    void engineCloseBeforeConsumingBuilderLeavesBuilderRetryable(@TempDir Path tempDir)
            throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-engine-close")).toString();
        JnrDefaultEngine engine = new JnrDefaultEngine();
        CreateTableTransactionBuilder builder =
            JnrCreateTableTransactionBuilder.create(engine, path, SCHEMA, "Spark-Delta-IO");

        engine.close();
        APIException first = assertThrows(APIException.class, () -> builder.build(engine));
        APIException retry = assertThrows(APIException.class, () -> builder.build(engine));
        assertFalse(first.getMessage().contains("invalidated"));
        assertFalse(retry.getMessage().contains("invalidated"));
        builder.close();
    }

    @Test
    void engineCloseBeforeCreateTableCommitLeavesTransactionRetryable(@TempDir Path tempDir)
            throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-commit-engine-close")).toString();
        JnrDefaultEngine engine = new JnrDefaultEngine();
        CreateTableTransactionBuilder builder =
            JnrCreateTableTransactionBuilder.create(engine, path, SCHEMA, "Spark-Delta-IO");
        CreateTableTransaction transaction = builder.build(engine);

        engine.close();
        APIException first = assertThrows(APIException.class, () -> transaction.commit(engine));
        APIException retry = assertThrows(APIException.class, () -> transaction.commit(engine));
        assertFalse(first.getMessage().contains("already been committed"));
        assertFalse(retry.getMessage().contains("already been committed"));
        transaction.close();
        builder.close();
    }

    @Test
    void engineDispatchProducesJnrInternalBuilder(@TempDir Path tempDir) throws Exception {
        // Validates the dropin engine-type dispatch: a JnrDefaultEngine routes through the
        // JNR-native builder. The internal builder is hidden behind the public Transaction,
        // so we validate via the type of the materialized transaction.
        String path = Files.createDirectory(tempDir.resolve("jnr-dispatch")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = b.build(engine)) {
                assertSame(JnrCreateTableTransaction.class, txn.getClass(),
                    "JNR engine must dispatch to the JNR-native CREATE TABLE impl");
                txn.commit(engine);
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void nativeBuildErrorInvalidatesBuilderWithoutDoubleFree(@TempDir Path tempDir)
            throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-failed-build")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        Runtime runtime = JnrEnv.runtime();
        AtomicInteger javaFrees = new AtomicInteger();
        AtomicInteger kernelConsumes = new AtomicInteger();
        OwnedHandle<Pointer> owner = OwnedHandle.acquire(
            Memory.allocateDirect(runtime, Long.BYTES),
            ignored -> javaFrees.incrementAndGet(),
            "synthetic create-table builder");
        try {
            ((JnrEngine) engine).withMaterializedHandle(path, ignored -> null);
            var nativeBuilder =
                new io.delta.unified_kernel.internal.ffi.CreateTableTransactionBuilderImpl(
                    owner, ((JnrEngine) engine).unifiedEngine());
            JnrCreateTableTransactionBuilder builder =
                new JnrCreateTableTransactionBuilder(nativeBuilder);
            ExternResultHandleExclusiveCreateTableTransaction errorResult =
                createTransactionError(runtime, 5);

            assertThrows(KernelException.class, () -> builder.buildForTest(
                engine,
                (handle, engineHandle) -> handle.consume(pointer -> {
                    kernelConsumes.incrementAndGet();
                    return errorResult;
                }),
                CreateTableFFI::unwrapBuilderBuild));
            APIException invalidated = assertThrows(APIException.class, () ->
                builder.buildForTest(
                    engine,
                    (handle, engineHandle) -> errorResult,
                    CreateTableFFI::unwrapBuilderBuild));
            assertTrue(invalidated.getMessage().contains("invalidated"));
            assertDoesNotThrow(builder::close);
            assertDoesNotThrow(builder::close);
        } finally {
            engine.close();
        }

        assertEquals(1, kernelConsumes.get());
        assertEquals(0, javaFrees.get());
    }

    private static ExternResultHandleExclusiveCreateTableTransaction createTransactionError(
            Runtime runtime, int etype) {
        ExternResultHandleExclusiveCreateTableTransaction result =
            new ExternResultHandleExclusiveCreateTableTransaction(runtime);
        Pointer error = Memory.allocateDirect(runtime, Integer.BYTES);
        error.putInt(0, etype);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error);
        return result;
    }
}
