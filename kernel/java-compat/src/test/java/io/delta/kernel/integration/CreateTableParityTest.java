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

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.ArrayList;
import java.util.Map;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.BackendTestSupport;
import io.delta.kernel.util.FfiOrJnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Backend-parameterized CREATE TABLE smoke: an empty CREATE TABLE must
 * round-trip through both backends to the same version 0 snapshot.
 */
@BackendParameterized
class CreateTableParityTest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true);

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void createTableWithLayout(boolean clustering, @TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("layout")).toString();
        List<Column> columns = List.of(new Column("name"));
        DataLayoutSpec layout = clustering
            ? DataLayoutSpec.clustered(columns) : DataLayoutSpec.partitioned(columns);
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            CreateTableTransactionBuilder builder =
                TableManager.buildCreateTableTransaction(path, SCHEMA, "layout-test")
                    .withDataLayoutSpec(layout);
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                if (clustering) {
                    assertTrue(snapshot.getPartitionColumnNames().isEmpty());
                    assertEquals(columns, snapshot.getClusteringColumnInfos().orElseThrow()
                        .stream().map(info -> info.getLogicalColumn()).toList());
                } else {
                    assertEquals(List.of("name"), snapshot.getPartitionColumnNames());
                    assertTrue(snapshot.getClusteringColumnInfos().isEmpty());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void nestedClusteringRoundTripsWithLiteralDots(
            boolean columnMapping, @TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("nested-clustering")).toString();
        StructType schema = new StructType()
            .add("parent", new StructType().add("child", StringType.STRING, true), true)
            .add("literal.name", IntegerType.INTEGER, true);
        List<Column> columns = List.of(
            new Column(new String[] {"parent", "child"}), new Column("literal.name"));
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            CreateTableTransactionBuilder builder = TableManager
                .buildCreateTableTransaction(path, schema, "layout-test")
                .withDataLayoutSpec(DataLayoutSpec.partitioned(List.of(new Column("literal.name"))))
                .withDataLayoutSpec(DataLayoutSpec.clustered(columns));
            if (columnMapping) {
                builder.withTableProperties(Map.of("delta.columnMapping.mode", "name"));
            }
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                var actual = snapshot.getClusteringColumnInfos().orElseThrow();
                assertEquals(columns,
                    actual.stream().map(info -> info.getLogicalColumn()).toList());
                assertTrue(snapshot.getPartitionColumnNames().isEmpty());
                for (var column : actual) {
                    assertEquals(column.getLogicalColumn().getNames().length,
                        column.getPhysicalColumn().getNames().length);
                    if (columnMapping) {
                        assertNotEquals(column.getLogicalColumn(), column.getPhysicalColumn());
                    } else {
                        assertEquals(column.getLogicalColumn(), column.getPhysicalColumn());
                    }
                }
            }
        }
    }

    @Test
    void emptyClusteringReplacesPartitionLayoutAndCommits(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("empty-clustering")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            var builder = TableManager.buildCreateTableTransaction(path, SCHEMA, "layout-test")
                .withDataLayoutSpec(DataLayoutSpec.partitioned(List.of(new Column("name"))))
                .withDataLayoutSpec(DataLayoutSpec.clustered(List.of()));
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(List.of(), snapshot.getClusteringColumnInfos().orElseThrow());
                assertTrue(snapshot.getPartitionColumnNames().isEmpty());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void layoutColumnCaseIsNormalizedToSchema(boolean clustering, @TempDir Path tempDir)
            throws Exception {
        String path = Files.createDirectory(tempDir.resolve("case")).toString();
        List<Column> columns = List.of(new Column("NAME"));
        DataLayoutSpec layout = clustering
            ? DataLayoutSpec.clustered(columns) : DataLayoutSpec.partitioned(columns);
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            try (Transaction txn = TableManager
                    .buildCreateTableTransaction(path, SCHEMA, "layout-test")
                    .withDataLayoutSpec(layout).build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                if (clustering) {
                    assertEquals(List.of(new Column("name")), snapshot.getClusteringColumnInfos()
                        .orElseThrow().stream().map(info -> info.getLogicalColumn()).toList());
                } else {
                    assertEquals(List.of("name"), snapshot.getPartitionColumnNames());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void layoutRejectsMissingColumn(boolean clustering, @TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("missing")).toString();
        List<Column> columns = List.of(new Column("missing"));
        DataLayoutSpec layout = clustering
            ? DataLayoutSpec.clustered(columns) : DataLayoutSpec.partitioned(columns);
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            var builder = TableManager.buildCreateTableTransaction(path, SCHEMA, "layout-test")
                .withDataLayoutSpec(layout);
            RuntimeException error = assertThrows(RuntimeException.class,
                () -> builder.build(engine));
            assertTrue(error.getMessage().contains("missing"));
        }
    }

    @Test
    void partitioningAllColumnsDiffersByBackend(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("all-partitions")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            var builder = TableManager.buildCreateTableTransaction(path, SCHEMA, "layout-test")
                .withDataLayoutSpec(DataLayoutSpec.partitioned(
                    List.of(new Column("id"), new Column("name"))));
            if (BackendTestSupport.currentBackend() == KernelBackend.JNR) {
                var error = assertThrows(KernelException.class, () -> builder.build(engine));
                assertTrue(error.getMessage().contains("at least one non-partition column"));
            } else {
                try (Transaction txn = builder.build(engine)) {
                    txn.commit(engine, CloseableIterable.emptyIterable()).close();
                }
                try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                    assertEquals(List.of("id", "name"), snapshot.getPartitionColumnNames());
                }
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void layoutBuildFailureLeavesWrapperReusable(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("retry-layout")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            var builder = TableManager.buildCreateTableTransaction(path, SCHEMA, "layout-test")
                .withDataLayoutSpec(DataLayoutSpec.partitioned(List.of(new Column("missing"))));
            assertThrows(KernelException.class, () -> builder.build(engine));
            builder.withDataLayoutSpec(DataLayoutSpec.partitioned(List.of(new Column("name"))));
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(List.of("name"), snapshot.getPartitionColumnNames());
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void stagedLayoutCopiesCallerColumns(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("copied-layout")).toString();
        Column column = new Column("name");
        List<Column> columns = new ArrayList<>(List.of(column));
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            var builder = TableManager.buildCreateTableTransaction(path, SCHEMA, "layout-test")
                .withDataLayoutSpec(DataLayoutSpec.partitioned(columns));
            column.getNames()[0] = "id";
            columns.clear();
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(List.of("name"), snapshot.getPartitionColumnNames());
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void layoutCanBeReplacedAndResetBeforeBuild(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("reset-layout")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            try (Transaction txn = TableManager
                    .buildCreateTableTransaction(path, SCHEMA, "layout-test")
                    .withDataLayoutSpec(DataLayoutSpec.partitioned(List.of(new Column("name"))))
                    .withDataLayoutSpec(DataLayoutSpec.clustered(List.of(new Column("id"))))
                    .withDataLayoutSpec(DataLayoutSpec.noDataLayout())
                    .build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertTrue(snapshot.getPartitionColumnNames().isEmpty());
                assertTrue(snapshot.getClusteringColumnInfos().isEmpty());
            }
        }
    }

    @Test
    void createEmptyTableAndReload(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("parity")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            CreateTableTransactionBuilder builder =
                TableManager.buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = builder.build(engine)) {
                try (TransactionCommitResult result =
                        txn.commit(engine, CloseableIterable.emptyIterable())) {
                    assertEquals(0L, result.getVersion());
                }
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(0L, snapshot.getVersion());
                assertEquals(SCHEMA.toJson(), snapshot.getSchema().toJson());
            }
        }
    }

    @Test
    void createTableWithProperty(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("parity-prop")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            CreateTableTransactionBuilder builder =
                TableManager.buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO");
            builder.withTableProperties(Map.of("custom.tag", "parity-test"));
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                Map<String, String> props = snapshot.getTableProperties();
                assertNotNull(props);
                assertEquals("parity-test", props.get("custom.tag"));
            }
        }
    }

    @Test
    void createTableEmitsProtocolAndMetadata(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("parity-meta")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            try (Transaction txn = TableManager
                    .buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO")
                    .build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                // Protocol versions: kernel may pick any version >= 1 based on
                // features required by the CREATE; assert the floor only.
                assertTrue(snapshot.getMinReaderVersion() >= 1,
                    "fresh CREATE TABLE should produce minReaderVersion >= 1; got: "
                        + snapshot.getMinReaderVersion());
                assertTrue(snapshot.getMinWriterVersion() >= 2,
                    "fresh CREATE TABLE should produce minWriterVersion >= 2; got: "
                        + snapshot.getMinWriterVersion());
                List<String> partCols = snapshot.getPartitionColumnNames();
                assertNotNull(partCols);
                assertTrue(partCols.isEmpty(),
                    "unpartitioned schema must report no partition columns; got: " + partCols);
                // FFI normalizes getPath() with a trailing slash, JVM does not.
                // Assert the suffix rather than concatenation equality.
                assertTrue(snapshot.getLogPath().endsWith("/_delta_log"),
                    "logPath must end with /_delta_log; got: " + snapshot.getLogPath());
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void commitTwiceThrows(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("commit-twice")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            try (Transaction txn = TableManager
                    .buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO")
                    .build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
                APIException ex = assertThrows(APIException.class,
                    () -> txn.commit(engine, CloseableIterable.emptyIterable()),
                    "second commit must throw on all backends");
                assertTrue(ex.getMessage().contains("already been committed"),
                    "wrong error for second commit: " + ex.getMessage());
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void commitAfterCloseThrows(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("close-then-commit")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            Transaction txn = TableManager
                .buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO")
                .build(engine);
            txn.close();
            APIException ex = assertThrows(APIException.class,
                () -> txn.commit(engine, CloseableIterable.emptyIterable()),
                "commit after close must throw on all backends");
            assertTrue(ex.getMessage().contains("already been closed"),
                "wrong error for commit after close: " + ex.getMessage());
        }
    }

    @Test
    @FfiOrJnrOnly
    void builderBuildTwiceThrows(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("build-twice")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            CreateTableTransactionBuilder b =
                TableManager.buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction first = b.build(engine)) {
                // Kernel consumed the builder handle on the first build.
                RuntimeException ex = assertThrows(RuntimeException.class, () -> b.build(engine));
                assertTrue(ex.getMessage().contains("already built"),
                    "wrong error for build after build: " + ex.getMessage());
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void createTableOnExistingPathThrows(@TempDir Path tempDir) throws Exception {
        // A second CREATE TABLE on a path with an existing _delta_log/ must
        // surface a kernel error with a non-null message.
        String path = Files.createDirectory(tempDir.resolve("conflict")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            try (Transaction first = TableManager
                    .buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO")
                    .build(engine)) {
                first.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            RuntimeException ex = assertThrows(RuntimeException.class, () -> {
                try (Transaction second = TableManager
                        .buildCreateTableTransaction(path, SCHEMA, "Spark-Delta-IO")
                        .build(engine)) {
                    second.commit(engine, CloseableIterable.emptyIterable()).close();
                }
            });
            assertNotNull(ex.getMessage(),
                "kernel error must carry a non-null message; got null");
        }
    }
}
