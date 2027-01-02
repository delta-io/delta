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
package org.apache.spark.sql.delta.v2.ddl;

import static org.junit.jupiter.api.Assertions.*;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.utils.CloseableIterable;
import java.io.File;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;
import java.util.Optional;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.TableCatalog;
import org.apache.spark.sql.connector.expressions.Expressions;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

/**
 * Integration tests for the full prepare → build → commit flow. Exercises path-based tables without
 * requiring a live Unity Catalog server.
 */
public class CreateTableIntegrationTest {

  @Test
  public void testCreateTable_basic(@TempDir File tempDir) {
    String tablePath = new File(tempDir, "basic").getAbsolutePath();
    StructType schema =
        new StructType()
            .add("id", DataTypes.IntegerType, false)
            .add("name", DataTypes.StringType, true);

    DDLRequestContext request = prepareRequest(tablePath, schema, new Transform[0]);
    TransactionCommitResult result = commitCreateTable(request);

    assertEquals(0, result.getVersion());
    Snapshot snapshot = result.getPostCommitSnapshot().orElseThrow();

    StructField idField = snapshot.getSchema().at(0);
    assertEquals("id", idField.getName());
    assertInstanceOf(IntegerType.class, idField.getDataType());
    assertFalse(idField.isNullable());

    StructField nameField = snapshot.getSchema().at(1);
    assertEquals("name", nameField.getName());
    assertInstanceOf(StringType.class, nameField.getDataType());
    assertTrue(nameField.isNullable());

    assertTrue(snapshot.getPartitionColumnNames().isEmpty());
    assertTrue(getDescription(snapshot).isEmpty());
    Snapshot reloaded = TableManager.loadSnapshot(tablePath).build(request.engine());
    assertTrue(getDescription(reloaded).isEmpty());
    assertTrue(
        Files.exists(Path.of(tablePath, "_delta_log", "00000000000000000000.json")),
        "Version 0 commit file should exist");
  }

  @Test
  public void testCreateTable_withPartitionsAndProperties(@TempDir File tempDir) {
    String tablePath = new File(tempDir, "partitioned").getAbsolutePath();
    StructType schema =
        new StructType()
            .add("id", DataTypes.IntegerType, false)
            .add("year", DataTypes.IntegerType, false)
            .add("name", DataTypes.StringType, true);
    Map<String, String> properties = new HashMap<>();
    properties.put("location", tablePath);
    properties.put("Foo", "Bar");
    properties.put("provider", "delta");
    properties.put("comment", "test comment");

    DDLRequestContext request =
        CreateTableBuilder.prepare(
            ident("parts"),
            "test_catalog",
            schema,
            new Transform[] {Expressions.identity("year")},
            properties,
            new Configuration(),
            Optional.empty());

    TransactionCommitResult result = commitCreateTable(request);
    Snapshot snapshot = result.getPostCommitSnapshot().orElseThrow();

    assertEquals(1, snapshot.getPartitionColumnNames().size());
    assertEquals("year", snapshot.getPartitionColumnNames().get(0));
    assertEquals("Bar", snapshot.getTableProperties().get("Foo"));
    assertNull(snapshot.getTableProperties().get("provider"));
    assertNull(snapshot.getTableProperties().get("comment"));
    assertEquals(Optional.of("test comment"), request.comment());
    assertEquals(Optional.of("test comment"), getDescription(snapshot));
    Snapshot reloaded = TableManager.loadSnapshot(tablePath).build(request.engine());
    assertEquals(Optional.of("test comment"), getDescription(reloaded));
  }

  @Test
  public void testCreateTable_withCommentOnly(@TempDir File tempDir) {
    String tablePath = new File(tempDir, "comment_only").getAbsolutePath();
    StructType schema = new StructType().add("id", DataTypes.IntegerType, false);
    Map<String, String> properties = new HashMap<>();
    properties.put(TableCatalog.PROP_LOCATION, tablePath);
    properties.put(TableCatalog.PROP_COMMENT, "table description");

    DDLRequestContext request =
        CreateTableBuilder.prepare(
            ident("commented"),
            "test_catalog",
            schema,
            new Transform[0],
            properties,
            new Configuration(),
            Optional.empty());
    assertTrue(request.properties().isEmpty());
    assertTrue(request.dataLayoutSpec().hasNoDataLayoutSpec());
    assertEquals(Optional.of("table description"), request.comment());

    TransactionCommitResult result = commitCreateTable(request);
    assertEquals(0, result.getVersion());

    Snapshot snapshot = result.getPostCommitSnapshot().orElseThrow();
    assertEquals(Optional.of("table description"), getDescription(snapshot));
    assertNull(snapshot.getTableProperties().get(TableCatalog.PROP_COMMENT));

    Snapshot reloaded = TableManager.loadSnapshot(tablePath).build(request.engine());
    assertEquals(Optional.of("table description"), getDescription(reloaded));
    assertNull(reloaded.getTableProperties().get(TableCatalog.PROP_COMMENT));
  }

  @Test
  public void testCreateTable_withClustering(@TempDir File tempDir) {
    String tablePath = new File(tempDir, "clustered").getAbsolutePath();
    StructType schema =
        new StructType()
            .add("id", DataTypes.IntegerType, false)
            .add("year", DataTypes.IntegerType, false)
            .add("name", DataTypes.StringType, true);
    Transform[] clusterBy = new Transform[] {DDLTestUtils.clusterByTransform("year", "id")};

    DDLRequestContext request = prepareRequest(tablePath, schema, clusterBy);
    assertTrue(request.dataLayoutSpec().hasClustering());

    TransactionCommitResult result = commitCreateTable(request);
    assertEquals(0, result.getVersion());

    Snapshot snapshot = result.getPostCommitSnapshot().orElseThrow();
    assertEquals(3, snapshot.getSchema().length());
    assertTrue(snapshot.getPartitionColumnNames().isEmpty());
    // Verify clustering columns survived the round-trip through the Delta log
    Optional<String> clusteringDomain = snapshot.getDomainMetadata("delta.clustering");
    assertTrue(clusteringDomain.isPresent(), "clustering domain metadata should be persisted");
    assertTrue(clusteringDomain.get().contains("year"));
    assertTrue(clusteringDomain.get().contains("id"));
    assertTrue(Files.exists(Path.of(tablePath, "_delta_log")));
  }

  // ── helpers ────────────────────────────────────────────────────────

  private static TransactionCommitResult commitCreateTable(DDLRequestContext request) {
    Transaction txn = CreateTableBuilder.buildTransaction(request);
    return txn.commit(request.engine(), CloseableIterable.emptyIterable());
  }

  private static DDLRequestContext prepareRequest(
      String tablePath, StructType schema, Transform[] partitions) {
    Map<String, String> properties = new HashMap<>();
    properties.put("location", tablePath);
    return CreateTableBuilder.prepare(
        ident("test"),
        "test_catalog",
        schema,
        partitions,
        properties,
        new Configuration(),
        Optional.empty());
  }

  private static Optional<String> getDescription(Snapshot snapshot) {
    return ((SnapshotImpl) snapshot).getMetadata().getDescription();
  }

  private static Identifier ident(String name) {
    return Identifier.of(new String[] {"default"}, name);
  }
}
