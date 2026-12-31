/*
 * Copyright (2025) The Delta Lake Project Authors.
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
package org.apache.spark.sql.delta.v2.catalog;

import static org.apache.spark.sql.connector.catalog.TableCapability.BATCH_READ;
import static org.apache.spark.sql.connector.catalog.TableCapability.BATCH_WRITE;
import static org.apache.spark.sql.connector.catalog.TableCapability.STREAMING_WRITE;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.mockConstruction;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.File;
import java.lang.reflect.Method;
import java.net.URI;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.Callable;
import java.util.function.BiFunction;
import java.util.stream.Stream;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.expressions.FileSourceConstantMetadataStructField;
import org.apache.spark.sql.connector.catalog.Column;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.catalog.MetadataColumn;
import org.apache.spark.sql.connector.catalog.SupportsWrite;
import org.apache.spark.sql.connector.expressions.Transform;
import org.apache.spark.sql.connector.write.LogicalWriteInfo;
import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.DeltaOptions;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.catalog.DeltaTableV2;
import org.apache.spark.sql.delta.sources.DeltaSQLConf;
import org.apache.spark.sql.delta.sources.DeltaSourceMetadataTrackingLog;
import org.apache.spark.sql.delta.sources.PersistedMetadata;
import org.apache.spark.sql.delta.v2.DeltaV2TestBase;
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext;
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext$;
import org.apache.spark.sql.delta.v2.read.cdc.CDCSchemaContext;
import org.apache.spark.sql.delta.v2.snapshot.PathBasedSnapshotManager;
import org.apache.spark.sql.delta.v2.tablemanager.CachedSnapshotManager;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManager;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManagerCache$;
import org.apache.spark.sql.execution.datasources.FileFormat$;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedConstruction;
import scala.Option;

public class DeltaV2TableTest extends DeltaV2TestBase {

  @ParameterizedTest(name = "{0} - {1}")
  @MethodSource("tableTestCases")
  public void testDeltaKernelTable(
      TableTestCase testCase, ConstructionMethod method, @TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    String tableName =
        "test_" + testCase.name.toLowerCase().replace(" ", "_") + "_" + method.name().toLowerCase();
    testCase.createTableSql.apply(tableName, path);
    Identifier identifier = Identifier.of(new String[] {"default"}, tableName);

    // Create DeltaV2Table based on construction method
    DeltaV2Table kernelTable;
    CatalogTable catalogTable = null;

    switch (method) {
      case FROM_PATH:
        kernelTable = new DeltaV2Table(identifier, path);
        break;
      case FROM_CATALOG_TABLE:
        catalogTable =
            spark.sessionState().catalog().getTableMetadata(new TableIdentifier(tableName));
        kernelTable = new DeltaV2Table(identifier, catalogTable, Collections.emptyMap());
        break;
      default:
        throw new IllegalArgumentException("Unknown construction method: " + method);
    }

    // ===== Test table name =====
    String expectedName;
    switch (method) {
      case FROM_PATH:
        expectedName = "delta.`" + path + "`";
        break;
      case FROM_CATALOG_TABLE:
        // Catalog table should return fully qualified name: spark_catalog.default.tableName
        expectedName = "spark_catalog.default." + tableName;
        break;
      default:
        throw new IllegalArgumentException("Unknown method: " + method);
    }
    assertEquals(expectedName, kernelTable.name());

    // ===== Test schema =====
    StructType sparkSchema = kernelTable.schema();
    Column[] actualColumns = kernelTable.columns();
    assertEquals(testCase.expectedColumns.size(), sparkSchema.fields().length);
    for (int i = 0; i < testCase.expectedColumns.size(); i++) {
      Column expectedCol = testCase.expectedColumns.get(i);
      assertEquals(
          expectedCol.name(),
          sparkSchema.fields()[i].name(),
          "Column name mismatch at position " + i);
      assertEquals(
          expectedCol.dataType(),
          sparkSchema.fields()[i].dataType(),
          "Data type mismatch for column: " + expectedCol.name());
      // Check column object from table.columns()
      assertEquals(expectedCol, actualColumns[i], "Column mismatch at position " + i);
    }

    // ===== Verify schema consistency with DeltaTableV2 =====
    // This ensures DeltaV2Table (Kernel-based) returns the same schema as DeltaTableV2 (V1-based)
    // Both should properly remove internal Delta metadata (e.g., column mapping physical names)
    DeltaTableV2 deltaTableV2;
    switch (method) {
      case FROM_PATH:
        deltaTableV2 =
            DeltaTableV2.apply(
                spark,
                new Path(path),
                Option.empty(),
                Option.empty(),
                scala.collection.immutable.Map$.MODULE$.empty(),
                Option.empty());
        break;
      case FROM_CATALOG_TABLE:
        deltaTableV2 =
            DeltaTableV2.apply(
                spark,
                new Path(path),
                Option.apply(catalogTable),
                Option.apply(tableName),
                scala.collection.immutable.Map$.MODULE$.empty(),
                Option.empty());
        break;
      default:
        throw new IllegalArgumentException("Unknown method: " + method);
    }

    // Verify schemas are equal (including field names, types, and metadata)
    assertEquals(
        deltaTableV2.schema(),
        sparkSchema,
        "DeltaV2Table schema should match DeltaTableV2 schema for test case: " + testCase.name);

    // ===== Test partitioning =====
    Transform[] partitioning = kernelTable.partitioning();
    assertEquals(testCase.expectedPartitionColumns.length, partitioning.length);
    for (int i = 0; i < testCase.expectedPartitionColumns.length; i++) {
      assertEquals(
          testCase.expectedPartitionColumns[i],
          partitioning[i].references()[0].describe(),
          "Partition column mismatch at position " + i);
    }

    // ===== Test properties =====
    Map<String, String> properties = kernelTable.properties();
    testCase.expectedProperties.forEach(
        (key, value) -> {
          assertTrue(properties.containsKey(key), "Property not found: " + key);
          assertEquals(value, properties.get(key), "Property value mismatch for: " + key);
        });

    // ===== Test capabilities =====
    assertTrue(kernelTable.capabilities().contains(BATCH_READ));
    assertTrue(kernelTable.capabilities().contains(BATCH_WRITE));
    assertTrue(kernelTable instanceof SupportsWrite);

    // ===== Test getCatalogTable based on construction method =====
    Optional<CatalogTable> retrievedCatalogTable = kernelTable.getCatalogTable();
    switch (method) {
      case FROM_PATH:
        assertFalse(
            retrievedCatalogTable.isPresent(),
            "Path-based DeltaV2Table should not have catalog table");
        break;
      case FROM_CATALOG_TABLE:
        assertTrue(
            retrievedCatalogTable.isPresent(),
            "CatalogTable-based DeltaV2Table should have catalog table");
        assertEquals(
            catalogTable,
            retrievedCatalogTable.get(),
            "Retrieved catalog table should match the original");
        break;
    }

    // ===== Test getTablePath returns Path from tablePath =====
    // A catalog table keeps the scheme of its location; a path-based table keeps the given path.
    Path expectedPath =
        method == ConstructionMethod.FROM_CATALOG_TABLE
            ? new Path(catalogTable.location())
            : new Path(path);
    Path retrievedPath = kernelTable.getTablePath();
    assertEquals(expectedPath, retrievedPath, "getTablePath should return Path from tablePath");
  }

  /** Enum to represent different construction methods for DeltaV2Table */
  enum ConstructionMethod {
    FROM_PATH("Path"),
    FROM_CATALOG_TABLE("CatalogTable");

    private final String displayName;

    ConstructionMethod(String displayName) {
      this.displayName = displayName;
    }

    @Override
    public String toString() {
      return displayName;
    }
  }

  /** Represents a test case configuration for Delta tables */
  private static class TableTestCase {
    final String name;
    final BiFunction<String, String, Void> createTableSql;
    final List<Column> expectedColumns;
    final String[] expectedPartitionColumns;
    final Map<String, String> expectedProperties;

    public TableTestCase(
        String name,
        BiFunction<String, String, Void> createTableSql,
        List<Column> expectedColumns,
        String[] expectedPartitionColumns,
        Map<String, String> expectedProperties) {

      this.name = name;
      this.createTableSql = createTableSql;
      this.expectedColumns = expectedColumns;
      this.expectedPartitionColumns = expectedPartitionColumns;
      this.expectedProperties = expectedProperties;
    }

    @Override
    public String toString() {
      return name;
    }
  }

  /** Provides different test cases for Delta tables combined with construction methods */
  static Stream<Arguments> tableTestCases() {

    // ===== Partitioned Table =====
    List<Column> partitionedTableColumns = new ArrayList<>();
    partitionedTableColumns.add(Column.create("id", DataTypes.IntegerType));
    partitionedTableColumns.add(Column.create("data", DataTypes.StringType));
    partitionedTableColumns.add(Column.create("part", DataTypes.IntegerType));

    // ===== Unpartitioned Table =====
    List<Column> unPartitionedTableColumns = new ArrayList<>();
    unPartitionedTableColumns.add(Column.create("id", DataTypes.IntegerType));
    unPartitionedTableColumns.add(Column.create("data", DataTypes.StringType));

    // ===== Setup Single Properties =====
    Map<String, String> basicProps = new HashMap<>();
    basicProps.put("foo", "bar");

    // ===== Setup Multiple Properties =====
    Map<String, String> multiProps = new HashMap<>();
    multiProps.put("prop1", "value1");
    multiProps.put("prop2", "value2");
    multiProps.put("delta.enableChangeDataFeed", "true");

    List<Column> singleColumn = new ArrayList<>();
    singleColumn.add(Column.create("id", DataTypes.IntegerType));

    // ===== Name Mapping Table =====
    List<Column> nameMappingTableColumns = new ArrayList<>();
    nameMappingTableColumns.add(Column.create("id", DataTypes.IntegerType));
    nameMappingTableColumns.add(Column.create("name", DataTypes.StringType));
    nameMappingTableColumns.add(Column.create("value", DataTypes.DoubleType));

    Map<String, String> nameMappingProps = new HashMap<>();
    nameMappingProps.put("delta.columnMapping.mode", "name");

    List<TableTestCase> testCases =
        Arrays.asList(
            new TableTestCase(
                "Partitioned Table",
                (tableName, path) -> {
                  spark.sql(
                      String.format(
                          "CREATE TABLE %s (id INT, data STRING, part INT) USING delta "
                              + "PARTITIONED BY (part) TBLPROPERTIES ('foo'='bar') LOCATION '%s'",
                          tableName, path));
                  return null;
                },
                partitionedTableColumns,
                new String[] {"part"},
                basicProps),
            new TableTestCase(
                "UnPartitioned Table",
                (tableName, path) -> {
                  spark.sql(
                      String.format(
                          "CREATE TABLE %s (id INT, data STRING) USING delta LOCATION '%s'",
                          tableName, path));
                  return null;
                },
                unPartitionedTableColumns,
                new String[] {},
                new HashMap<>()),
            new TableTestCase(
                "Multiple Properties",
                (tableName, path) -> {
                  spark.sql(
                      String.format(
                          "CREATE TABLE %s (id INT) USING delta "
                              + "TBLPROPERTIES ('prop1'='value1', 'prop2'='value2', 'delta.enableChangeDataFeed'='true') "
                              + "LOCATION '%s'",
                          tableName, path));
                  return null;
                },
                singleColumn,
                new String[] {},
                multiProps),
            new TableTestCase(
                "Name Mapping Table",
                (tableName, path) -> {
                  spark.sql(
                      String.format(
                          "CREATE TABLE %s (id INT, name STRING, value DOUBLE) USING delta "
                              + "TBLPROPERTIES ('delta.columnMapping.mode'='name') "
                              + "LOCATION '%s'",
                          tableName, path));
                  spark.sql(String.format("INSERT INTO %s VALUES (1, 'test', 100.0)", tableName));
                  return null;
                },
                nameMappingTableColumns,
                new String[] {},
                nameMappingProps));

    // Create cartesian product of test cases and construction methods
    return testCases.stream()
        .flatMap(
            testCase ->
                Stream.of(ConstructionMethod.FROM_PATH, ConstructionMethod.FROM_CATALOG_TABLE)
                    .map(method -> Arguments.of(testCase, method)));
  }

  /**
   * Partition columns are top-level fields, so each identity transform must reference the exact
   * column name as a single part, in partition-column order, even when the name would need quoting
   * in SQL (dots, spaces, backticks, leading digits, mixed case).
   */
  @ParameterizedTest(name = "{0} - {4}")
  @MethodSource("quotedPartitionNameTestCases")
  public void testPartitioningKeepsNamesRequiringQuotingAsSinglePart(
      String layout,
      String columnsAndPartitioning,
      String tableProperties,
      String[] expectedPartitionColumns,
      ConstructionMethod method,
      @TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tableName = "quoted_partitions_" + layout + "_" + method.name().toLowerCase();
    spark.sql(
        String.format(
            "CREATE TABLE %s %s %s LOCATION '%s'",
            tableName, columnsAndPartitioning, tableProperties, path));
    Identifier identifier = Identifier.of(new String[] {"default"}, tableName);
    DeltaV2Table table;
    switch (method) {
      case FROM_PATH:
        table = new DeltaV2Table(identifier, path);
        break;
      case FROM_CATALOG_TABLE:
        table =
            new DeltaV2Table(
                identifier,
                spark.sessionState().catalog().getTableMetadata(new TableIdentifier(tableName)),
                Collections.emptyMap());
        break;
      default:
        throw new IllegalArgumentException("Unknown construction method: " + method);
    }

    Transform[] partitioning = table.partitioning();
    assertEquals(expectedPartitionColumns.length, partitioning.length);
    for (int i = 0; i < expectedPartitionColumns.length; i++) {
      assertEquals("identity", partitioning[i].name());
      assertEquals(1, partitioning[i].references().length);
      assertArrayEquals(
          new String[] {expectedPartitionColumns[i]},
          partitioning[i].references()[0].fieldNames(),
          "Partition column reference mismatch at position " + i);
    }
  }

  static Stream<Arguments> quotedPartitionNameTestCases() {
    // Without column mapping, names may still contain dots and start with digits. Spaces and
    // backticks are only allowed under column mapping.
    List<Arguments> layouts =
        Arrays.asList(
            Arguments.of(
                "no_column_mapping",
                "(id INT, `customer.id` STRING, `123_part` INT, Region STRING) USING delta "
                    + "PARTITIONED BY (Region, `customer.id`, `123_part`)",
                "",
                new String[] {"Region", "customer.id", "123_part"}),
            Arguments.of(
                "name_column_mapping",
                "(id INT, `order date` STRING, `a``b` STRING, `x.y z` STRING) USING delta "
                    + "PARTITIONED BY (`order date`, `a``b`, `x.y z`)",
                "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
                new String[] {"order date", "a`b", "x.y z"}));
    return layouts.stream()
        .flatMap(
            layout ->
                Stream.of(ConstructionMethod.FROM_PATH, ConstructionMethod.FROM_CATALOG_TABLE)
                    .map(
                        method -> {
                          Object[] args = layout.get();
                          return Arguments.of(args[0], args[1], args[2], args[3], method);
                        }));
  }

  /**
   * Test that getDecodedPath handles various URI schemes correctly, not just file:// URIs. This
   * verifies the fix for supporting cloud storage paths (s3, abfss, gs) and HDFS.
   */
  @ParameterizedTest(name = "URI scheme: {0}")
  @MethodSource("uriSchemeTestCases")
  public void testGetDecodedPathSupportsVariousUriSchemes(String scheme, String uriString)
      throws Exception {
    // Access the private static method via reflection
    Method getDecodedPath =
        DeltaV2Table.class.getDeclaredMethod("getDecodedPath", java.net.URI.class);
    getDecodedPath.setAccessible(true);

    URI uri = new URI(uriString);
    String result = (String) getDecodedPath.invoke(null, uri);

    // Verify the path is decoded correctly
    // The result should contain the path portion without URL encoding issues
    assertTrue(
        result.contains("/path/to/table"),
        "Decoded path should contain the expected path. Got: " + result);
  }

  /** Test that URL-encoded characters are properly decoded */
  @Test
  public void testGetDecodedPathDecodesUrlEncodedCharacters() throws Exception {
    // Access the private static method via reflection
    Method getDecodedPath =
        DeltaV2Table.class.getDeclaredMethod("getDecodedPath", java.net.URI.class);
    getDecodedPath.setAccessible(true);

    // Test URL-encoded path: "spark%25dir%25prefix" should decode to "spark%dir%prefix"
    // %25 is the URL encoding for %
    URI uri = new URI("file:///data/spark%25dir%25prefix/table");
    String result = (String) getDecodedPath.invoke(null, uri);

    // The file scheme is kept, so the path does not resolve against the default filesystem
    assertEquals(
        "file:/data/spark%dir%prefix/table",
        result, "URL-encoded characters should be properly decoded");
  }

  /** Provides test cases for different URI schemes */
  static Stream<Arguments> uriSchemeTestCases() {
    return Stream.of(
        Arguments.of("file", "file:///path/to/table"),
        Arguments.of("s3", "s3://bucket/path/to/table"),
        Arguments.of("s3a", "s3a://bucket/path/to/table"),
        Arguments.of("abfss", "abfss://container@account.dfs.core.windows.net/path/to/table"),
        Arguments.of("gs", "gs://bucket/path/to/table"),
        Arguments.of("hdfs", "hdfs://namenode:8020/path/to/table"));
  }

  @Test
  public void testEqualsAndHashCode(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(String.format("CREATE TABLE test_equals (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_equals");
    Map<String, String> options = Collections.singletonMap("key", "value");

    DeltaV2Table table1 = new DeltaV2Table(identifier, path, options);
    DeltaV2Table table2 = new DeltaV2Table(identifier, path, options);
    DeltaV2Table table3 = new DeltaV2Table(identifier, path, Collections.emptyMap());

    // Same identifier, path, and options should be equal
    assertEquals(table1, table2);
    assertEquals(table1.hashCode(), table2.hashCode());

    // Different options should not be equal and hashCodes should differ
    assertNotEquals(table1, table3);
    assertNotEquals(table1.hashCode(), table3.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithCatalogTable(@TempDir File tempDir) throws Exception {
    String path1 = new File(tempDir, "table1").getAbsolutePath();
    String path2 = new File(tempDir, "table2").getAbsolutePath();
    spark.sql(
        String.format("CREATE TABLE test_catalog1 (id INT) USING delta LOCATION '%s'", path1));
    spark.sql(
        String.format("CREATE TABLE test_catalog2 (id INT) USING delta LOCATION '%s'", path2));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_catalog");

    // Create table1 and table2 with separately fetched CatalogTable objects (not same instance)
    DeltaV2Table table1 =
        new DeltaV2Table(
            identifier,
            spark.sessionState().catalog().getTableMetadata(new TableIdentifier("test_catalog1")),
            Collections.emptyMap());
    DeltaV2Table table2 =
        new DeltaV2Table(
            identifier,
            spark.sessionState().catalog().getTableMetadata(new TableIdentifier("test_catalog1")),
            Collections.emptyMap());

    // Same identifier, catalogTable, and options should be equal
    assertEquals(table1, table2);
    assertEquals(table1.hashCode(), table2.hashCode());

    // Different catalogTable should not be equal
    DeltaV2Table table3 =
        new DeltaV2Table(
            identifier,
            spark.sessionState().catalog().getTableMetadata(new TableIdentifier("test_catalog2")),
            Collections.emptyMap());
    assertNotEquals(table1, table3);
    assertNotEquals(table1.hashCode(), table3.hashCode());

    // Path-based table (no catalogTable) should not equal catalog-based table
    DeltaV2Table table4 = new DeltaV2Table(identifier, path1, Collections.emptyMap());
    assertNotEquals(table1, table4);
    assertNotEquals(table1.hashCode(), table4.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithDifferentSnapshotVersions(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(String.format("CREATE TABLE test_snapshot (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_snapshot");

    // Create first DeltaV2Table instance at version 0
    DeltaV2Table table1 = new DeltaV2Table(identifier, path);

    // Modify the table to create a new version
    spark.sql("INSERT INTO test_snapshot VALUES (1)");

    // Create second DeltaV2Table instance at version 1
    DeltaV2Table table2 = new DeltaV2Table(identifier, path);

    // Same identifier and path but different snapshot versions should not be equal
    assertNotEquals(
        table1,
        table2,
        "DeltaV2Table instances with different snapshot versions should not be equal");
    assertNotEquals(
        table1.hashCode(),
        table2.hashCode(),
        "Hash codes should differ for different snapshot versions");
  }

  @Test
  public void testVersionReturnsSnapshotVersion(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(String.format("CREATE TABLE test_version (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_version");

    // CREATE commit produces version 0.
    DeltaV2Table tableAtV0 = new DeltaV2Table(identifier, path);
    assertEquals(
        "0", tableAtV0.version(), "version() should report the snapshot version as a String");

    // Table loaded after an insert pins the newer snapshot.
    spark.sql("INSERT INTO test_version VALUES (1)");
    DeltaV2Table tableAtV1 = new DeltaV2Table(identifier, path);
    assertEquals(
        "1", tableAtV1.version(), "version() should reflect the snapshot loaded at construction");

    // Earlier instance still reports the version it was constructed at.
    assertEquals(
        "0",
        tableAtV0.version(),
        "version() should remain pinned to the construction-time snapshot");
  }

  @ParameterizedTest(name = "{0}")
  @EnumSource(ConstructionMethod.class)
  public void testUsesTableManagerKernelContextAndLoadsSnapshotsAcrossSessions(
      ConstructionMethod method, @TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    String tableName = "test_table_manager_" + method.name().toLowerCase();
    spark.sql(String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tableName, path));
    Identifier identifier = Identifier.of(new String[] {"default"}, tableName);
    SparkSession sessionA = spark.newSession();
    SparkSession sessionB = spark.newSession();
    Map<String, String> tableOptions = recordingFileSystemOptions(sessionA, sessionB);

    DeltaV2TableManagerCache$.MODULE$.clearCache();
    try {
      CatalogTable catalogTableA =
          withActiveSession(
              sessionA,
              () ->
                  sessionA
                      .sessionState()
                      .catalog()
                      .getTableMetadata(new TableIdentifier(tableName)));
      CatalogTable catalogTableB =
          withActiveSession(
              sessionB,
              () ->
                  sessionB
                      .sessionState()
                      .catalog()
                      .getTableMetadata(new TableIdentifier(tableName)));
      Option<CatalogTable> catalogTableOptA =
          method == ConstructionMethod.FROM_PATH ? Option.empty() : Option.apply(catalogTableA);
      Option<CatalogTable> catalogTableOptB =
          method == ConstructionMethod.FROM_PATH ? Option.empty() : Option.apply(catalogTableB);
      DeltaV2Table tableA =
          withActiveSession(
              sessionA,
              () ->
                  method == ConstructionMethod.FROM_PATH
                      ? new DeltaV2Table(identifier, path, tableOptions)
                      : new DeltaV2Table(identifier, catalogTableA, tableOptions));
      DeltaV2Table tableB =
          withActiveSession(
              sessionB,
              () ->
                  method == ConstructionMethod.FROM_PATH
                      ? new DeltaV2Table(identifier, path, tableOptions)
                      : new DeltaV2Table(identifier, catalogTableB, tableOptions));
      DeltaV2TableManager managerA =
          DeltaV2TableManagerCache$.MODULE$.forTable(
              sessionA, path, tableOptions, catalogTableOptA);
      DeltaV2TableManager managerB =
          DeltaV2TableManagerCache$.MODULE$.forTable(
              sessionB, path, tableOptions, catalogTableOptB);

      assertTrue(tableA.getSnapshotManager() instanceof CachedSnapshotManager);
      assertTrue(tableB.getSnapshotManager() instanceof CachedSnapshotManager);
      assertSame(managerA, tableA.getTableManager());
      assertSame(managerB, tableB.getTableManager());
      assertSame(managerA, managerB);
      assertSame(managerA.kernelContext(), managerB.kernelContext());
      assertSame(tableA.getSnapshotManager(), tableB.getSnapshotManager());
      assertEquals("0", tableA.version());
      assertEquals("0", tableB.version());

      withActiveSession(
          sessionA,
          () -> {
            sessionA.sql(String.format("INSERT INTO %s VALUES (1)", tableName));
            assertLatestSnapshot(tableA, sessionA, 1L, 1L);
            return null;
          });
      withActiveSession(
          sessionB,
          () -> {
            sessionB.sql(String.format("INSERT INTO %s VALUES (2)", tableName));
            assertLatestSnapshot(tableB, sessionB, 2L, 2L);
            return null;
          });
    } finally {
      DeltaV2TableManagerCache$.MODULE$.clearCache();
      spark.sql(String.format("DROP TABLE IF EXISTS %s", tableName));
    }
  }

  @Test
  public void testNamedTableQueryLoadsSnapshotWithItsQueryContext(@TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tableName = "test_query_context_snapshot_load";
    spark.sql(String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tableName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1), (2)", tableName));
    CatalogTable catalogTable =
        spark.sessionState().catalog().getTableMetadata(new TableIdentifier(tableName));
    TableIdentifier expectedIdentifier = catalogTable.identifier();

    Snapshot realSnapshot =
        new PathBasedSnapshotManager(path, createKernelContext()).loadLatestSnapshot();
    AssertionError legacyApiError =
        new AssertionError("DeltaV2Table query used the legacy snapshot API");
    DeltaV2TableManagerCache$.MODULE$.clearCache();
    try (MockedConstruction<CachedSnapshotManager> mockedManagers =
        mockConstruction(
            CachedSnapshotManager.class,
            (mock, context) -> {
              when(mock.loadLatestSnapshot(any(DeltaV2QueryContext.class), anyBoolean()))
                  .thenReturn(realSnapshot);
              when(mock.loadLatestSnapshot()).thenThrow(legacyApiError);
            })) {
      ThrowingRunnable checkQuery =
          () ->
              withSQLConf(
                  "spark.sql.catalog.query_context_test",
                  QueryContextTestCatalog.class.getName(),
                  () -> {
                    String query =
                        String.format(
                            "SELECT id FROM query_context_test.default.%s ORDER BY id", tableName);
                    List<Row> rows = spark.sql(query).collectAsList();
                    assertEquals(Arrays.asList(RowFactory.create(1), RowFactory.create(2)), rows);
                  });
      checkQuery.run();

      assertEquals(1, mockedManagers.constructed().size());
      CachedSnapshotManager manager = mockedManagers.constructed().get(0);
      ArgumentCaptor<DeltaV2QueryContext> queryContextCaptor =
          ArgumentCaptor.forClass(DeltaV2QueryContext.class);
      verify(manager, atLeastOnce()).loadLatestSnapshot(queryContextCaptor.capture(), anyBoolean());
      verify(manager, never()).loadLatestSnapshot();
      DeltaV2QueryContext queryContext = queryContextCaptor.getValue();
      assertTrue(queryContext.catalogTableOpt().isDefined());
      TableIdentifier capturedIdentifier = queryContext.catalogTableOpt().get().identifier();
      assertEquals(expectedIdentifier, capturedIdentifier);
    } finally {
      DeltaV2TableManagerCache$.MODULE$.clearCache();
      spark.sql(String.format("DROP TABLE IF EXISTS %s", tableName));
    }
  }

  /** Loads session-catalog metadata through V2 for query-context propagation tests. */
  public static class QueryContextTestCatalog extends TestCatalog {
    @Override
    public DeltaV2Table loadTable(Identifier identifier) {
      TableIdentifier tableIdentifier =
          new TableIdentifier(identifier.name(), Option.apply(identifier.namespace()[0]));
      try {
        CatalogTable catalogTable =
            SparkSession.active().sessionState().catalog().getTableMetadata(tableIdentifier);
        return new DeltaV2Table(identifier, catalogTable, Collections.emptyMap());
      } catch (Exception e) {
        throw new RuntimeException("Failed to load table: " + identifier, e);
      }
    }
  }

  private static Map<String, String> recordingFileSystemOptions(
      SparkSession sessionA, SparkSession sessionB) {
    return Collections.emptyMap();
  }

  private static void assertLatestSnapshot(
      DeltaV2Table table, SparkSession activeSession, long expectedVersion, long expectedFiles) {
    DeltaV2QueryContext queryContext = DeltaV2QueryContext$.MODULE$.apply(table.getCatalogTable());
    Snapshot snapshot = table.getTableManager().loadLatestSnapshot(queryContext, false);
    Dataset<?> allFiles = snapshot.allFiles();
    assertEquals(expectedVersion, snapshot.version());
    assertSame(activeSession, allFiles.sparkSession());
    assertEquals(expectedFiles, allFiles.count());
  }

  private static <T> T withActiveSession(SparkSession session, Callable<T> body) throws Exception {
    Option<SparkSession> originalSession = SparkSession.getActiveSession();
    SparkSession.setActiveSession(session);
    try {
      return body.call();
    } finally {
      if (originalSession.isDefined()) {
        SparkSession.setActiveSession(originalSession.get());
      } else {
        SparkSession.clearActiveSession();
      }
    }
  }

  @Test
  public void testNewWriteBuilderReturnsWriteBuilder(@TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format("CREATE TABLE test_write_builder (id INT) USING delta LOCATION '%s'", path));

    DeltaV2Table table =
        new DeltaV2Table(Identifier.of(new String[] {"default"}, "test_write_builder"), path);
    LogicalWriteInfo writeInfo =
        new LogicalWriteInfo() {
          @Override
          public String queryId() {
            return "test-query-id";
          }

          @Override
          public StructType schema() {
            return new StructType().add("id", DataTypes.IntegerType);
          }

          @Override
          public CaseInsensitiveStringMap options() {
            return new CaseInsensitiveStringMap(Collections.emptyMap());
          }
        };

    assertNotNull(table.newWriteBuilder(writeInfo), "newWriteBuilder should return non-null");
  }

  @Test
  public void testWriteBuilderAcceptsColumnMappedTable(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format(
            "CREATE TABLE test_cm_write (id INT, name STRING) USING delta "
                + "TBLPROPERTIES ('delta.columnMapping.mode'='name') "
                + "LOCATION '%s'",
            path));

    DeltaV2Table table =
        new DeltaV2Table(Identifier.of(new String[] {"default"}, "test_cm_write"), path);
    LogicalWriteInfo writeInfo =
        new LogicalWriteInfo() {
          @Override
          public String queryId() {
            return "test-query-id";
          }

          @Override
          public StructType schema() {
            return new StructType()
                .add("id", DataTypes.IntegerType)
                .add("name", DataTypes.StringType);
          }

          @Override
          public CaseInsensitiveStringMap options() {
            return new CaseInsensitiveStringMap(Collections.emptyMap());
          }
        };

    assertNotNull(table.newWriteBuilder(writeInfo).build());
  }

  @Test
  public void testWriteBuilderAcceptsIdMappedTable(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format(
            "CREATE TABLE test_id_write (id INT, name STRING) USING delta "
                + "TBLPROPERTIES ('delta.columnMapping.mode'='id') "
                + "LOCATION '%s'",
            path));

    DeltaV2Table table =
        new DeltaV2Table(Identifier.of(new String[] {"default"}, "test_id_write"), path);
    LogicalWriteInfo writeInfo =
        new LogicalWriteInfo() {
          @Override
          public String queryId() {
            return "test-query-id";
          }

          @Override
          public StructType schema() {
            return new StructType()
                .add("id", DataTypes.IntegerType)
                .add("name", DataTypes.StringType);
          }

          @Override
          public CaseInsensitiveStringMap options() {
            return new CaseInsensitiveStringMap(Collections.emptyMap());
          }
        };

    assertNotNull(table.newWriteBuilder(writeInfo).build());
  }

  @Test
  public void testMetadataColumnsExposeSparkBaseFieldsWhenRowTrackingDisabled(
      @TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format(
            "CREATE TABLE test_metadata_disabled (id INT) USING delta "
                + "TBLPROPERTIES ('delta.enableRowTracking' = 'false') LOCATION '%s'",
            path));

    DeltaV2Table table =
        new DeltaV2Table(Identifier.of(new String[] {"default"}, "test_metadata_disabled"), path);

    MetadataColumn[] metadataColumns = table.metadataColumns();
    assertEquals(1, metadataColumns.length, "Expected a single _metadata column");
    assertEquals("_metadata", metadataColumns[0].name());

    StructType metadataType = (StructType) metadataColumns[0].dataType();
    assertArrayEquals(
        new String[] {
          FileFormat$.MODULE$.FILE_PATH(),
          FileFormat$.MODULE$.FILE_NAME(),
          FileFormat$.MODULE$.FILE_SIZE(),
          FileFormat$.MODULE$.FILE_BLOCK_START(),
          FileFormat$.MODULE$.FILE_BLOCK_LENGTH(),
          FileFormat$.MODULE$.FILE_MODIFICATION_TIME()
        },
        metadataType.fieldNames(),
        "Expected Spark base metadata fields (without row tracking) in FileFormat order");
    assertTrue(
        FileSourceConstantMetadataStructField.isValid(
            metadataType.fields()[0].dataType(), metadataType.fields()[0].metadata()),
        "file_path should be surfaced as a file-source constant metadata field");
  }

  @Test
  public void testMetadataColumnsAppendRowTrackingAfterSparkBaseFieldsWhenEnabled(
      @TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format(
            "CREATE TABLE test_metadata_enabled (id INT) USING delta "
                + "TBLPROPERTIES ('delta.enableRowTracking' = 'true') LOCATION '%s'",
            path));

    DeltaV2Table table =
        new DeltaV2Table(Identifier.of(new String[] {"default"}, "test_metadata_enabled"), path);

    StructType metadataType = (StructType) table.metadataColumns()[0].dataType();
    assertArrayEquals(
        new String[] {
          FileFormat$.MODULE$.FILE_PATH(),
          FileFormat$.MODULE$.FILE_NAME(),
          FileFormat$.MODULE$.FILE_SIZE(),
          FileFormat$.MODULE$.FILE_BLOCK_START(),
          FileFormat$.MODULE$.FILE_BLOCK_LENGTH(),
          FileFormat$.MODULE$.FILE_MODIFICATION_TIME(),
          "row_id",
          "row_commit_version"
        },
        metadataType.fieldNames(),
        "Row-tracking fields should follow the Spark base metadata fields");
  }

  @Test
  public void testSchemaWithReadChangeFeedIncludesCDCColumns(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(String.format("CREATE TABLE test_cdc_on (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_cdc_on");
    Map<String, String> options = Collections.singletonMap("readChangeFeed", "true");
    DeltaV2Table table = new DeltaV2Table(identifier, path, options);

    StructType schema = table.schema();
    List<String> names = Arrays.asList(schema.fieldNames());
    assertTrue(names.contains("id"), "physical column missing: " + names);
    assertTrue(names.contains(CDCSchemaContext.CDC_TYPE_COLUMN), "missing _change_type: " + names);
    assertTrue(
        names.contains(CDCSchemaContext.CDC_COMMIT_VERSION), "missing _commit_version: " + names);
    assertTrue(
        names.contains(CDCSchemaContext.CDC_COMMIT_TIMESTAMP),
        "missing _commit_timestamp: " + names);

    // Spark Table contract: columns() must agree with schema().
    List<String> columnNames =
        Arrays.stream(table.columns())
            .map(Column::name)
            .collect(java.util.stream.Collectors.toList());
    assertEquals(names, columnNames, "columns() must agree with schema()");
  }

  @Test
  public void testSchemaWithoutReadChangeFeedExcludesCDCColumns(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(String.format("CREATE TABLE test_cdc_off (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_cdc_off");
    DeltaV2Table table = new DeltaV2Table(identifier, path, Collections.emptyMap());

    StructType schema = table.schema();
    List<String> names = Arrays.asList(schema.fieldNames());
    assertFalse(names.contains(CDCSchemaContext.CDC_TYPE_COLUMN), "unexpected _change_type");
    assertFalse(names.contains(CDCSchemaContext.CDC_COMMIT_VERSION), "unexpected _commit_version");
    assertFalse(
        names.contains(CDCSchemaContext.CDC_COMMIT_TIMESTAMP), "unexpected _commit_timestamp");
  }

  // ---------------------------------------------------------------------------
  // Schema-tracking-aware schema construction
  // ---------------------------------------------------------------------------

  /** Empty schema-tracking log: snapshot schema is used as fallback. */
  @Test
  public void testSchemaTracking_emptyLogFallsBackToSnapshotSchema(@TempDir File tempDir) {
    String tablePath = new File(tempDir, "table").getAbsolutePath();
    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    String tableName =
        "test_schema_tracking_empty_log_" + UUID.randomUUID().toString().replace('-', '_');
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'",
            tableName, tablePath));

    Identifier identifier = Identifier.of(new String[] {"default"}, tableName);
    Map<String, String> options = new HashMap<>();
    options.put(DeltaOptions.SCHEMA_TRACKING_LOCATION(), schemaLogPath);

    DeltaV2Table table = new DeltaV2Table(identifier, tablePath, options);

    StructType schema = table.schema();
    assertEquals(2, schema.fields().length);
    assertEquals("id", schema.fields()[0].name());
    assertEquals("name", schema.fields()[1].name());
  }

  @ParameterizedTest(name = "firstRemainingCommitHasFiles={0}")
  @ValueSource(booleans = {false, true})
  public void schemaTrackingAfterTrackedCommitCleanup(
      boolean firstRemainingCommitHasFiles, @TempDir File tempDir) throws Exception {
    withSQLConf(
        DeltaSQLConf.DELTA_STREAMING_ENABLE_SCHEMA_TRACKING().key(),
        "true",
        () ->
            withSQLConf(
                DeltaSQLConf.DELTA_STREAMING_ENABLE_SCHEMA_TRACKING_MERGE_CONSECUTIVE_CHANGES()
                    .key(),
                "true",
                () -> checkTrackedCommitCleanup(firstRemainingCommitHasFiles, tempDir)));
  }

  private void checkTrackedCommitCleanup(boolean firstRemainingCommitHasFiles, File tempDir)
      throws Exception {
    String path = new File(tempDir, "table").getAbsolutePath();
    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    String tableName = "schema_merge_" + System.nanoTime();
    try {
      spark.sql(
          String.format(
              "CREATE TABLE %s (id INT, name STRING) USING delta PARTITIONED BY (id) LOCATION '%s' "
                  + "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
              tableName, path));
      PathBasedSnapshotManager manager = new PathBasedSnapshotManager(path, createKernelContext());
      Snapshot initial = manager.loadSnapshotAt(0L);
      DeltaSourceMetadataTrackingLog log =
          DeltaSourceMetadataTrackingLog.create(
              spark,
              schemaLogPath,
              initial.metadata().id(),
              path,
              scala.collection.immutable.Map$.MODULE$.empty(),
              Option.empty(),
              /* mergeConsecutiveSchemaChanges= */ false,
              /* consecutiveSchemaChangesMerger= */ Option.empty(),
              /* initMetadataLogEagerly= */ true);
      log.writeNewMetadata(
          PersistedMetadata.apply(
              initial.metadata().id(),
              0L,
              initial.metadata(),
              initial.protocol(),
              path + "/_delta_log/_streaming_metadata"),
          /* replaceCurrent= */ false);

      spark.sql(
          String.format(
              firstRemainingCommitHasFiles
                  ? "INSERT INTO %s VALUES (1, 'Alice')"
                  : "ALTER TABLE %s ADD COLUMNS (c3 INT)",
              tableName));
      // Keep the earliest remaining snapshot reconstructable after removing the tracked commit.
      DeltaLog.forTable(spark, new Path(path)).createCheckpointAtVersion(1L);
      spark.sql(String.format("ALTER TABLE %s RENAME COLUMN id TO id_renamed", tableName));
      Snapshot expected = firstRemainingCommitHasFiles ? initial : manager.loadSnapshotAt(2L);
      Files.delete(new File(path, "_delta_log/00000000000000000000.json").toPath());

      // Analysis must skip the missing commit, but cannot merge past a file action.
      DeltaV2Table table =
          new DeltaV2Table(
              Identifier.of(new String[] {"default"}, tableName),
              path,
              Map.of(DeltaOptions.SCHEMA_TRACKING_LOCATION(), schemaLogPath));
      assertEquals(Set.of(expected.schema().fieldNames()), Set.of(table.schema().fieldNames()));
      PersistedMetadata latest = log.getLatestMetadata().get();
      assertEquals(expected.version(), latest.deltaCommitVersion());
      assertEquals(expected.metadata().schema(), latest.dataSchema());
      assertEquals(expected.metadata().partitionSchema(), latest.partitionSchema());
      assertEquals(
          PersistedMetadata.toProtocolJson(expected.protocol()), latest.protocolJson().get());
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + tableName);
    }
  }

  /**
   * Verifies that pre-seeded persisted metadata (older snapshot, fewer columns) overrides the
   * current snapshot schema (which has been evolved with ALTER TABLE).
   */
  private void verifyPersistedEntryDrivesDeltaV2TableSchema(
      File tempDir, String optionKey, String tableNameSuffix, boolean usePathBasedConstructor) {
    String tablePath = new File(tempDir, "table").getAbsolutePath();
    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    String tableName =
        "test_schema_tracking_persisted_override_"
            + tableNameSuffix
            + "_"
            + UUID.randomUUID().toString().replace('-', '_');
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta "
                + "PARTITIONED BY (name) LOCATION '%s'",
            tableName, tablePath));

    // Capture v0 metadata BEFORE evolving the table.
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext());
    Snapshot snapshotV0 =
        snapshotManager.loadSnapshotAt(0L, DeltaV2QueryContext$.MODULE$.apply(Optional.empty()));
    String tableId = snapshotV0.metadata().id();

    // Seed the schema log with v0's metadata (id INT data, name STRING partition).
    DeltaSourceMetadataTrackingLog trackingLog =
        DeltaSourceMetadataTrackingLog.create(
            spark,
            schemaLogPath,
            tableId,
            tablePath,
            scala.collection.immutable.Map$.MODULE$.empty(),
            scala.Option.empty(),
            /* mergeConsecutiveSchemaChanges= */ false,
            /* consecutiveSchemaChangesMerger= */ scala.Option.empty(),
            /* initMetadataLogEagerly= */ true);
    PersistedMetadata seededEntry =
        PersistedMetadata.apply(
            tableId,
            0L,
            snapshotV0.metadata(),
            snapshotV0.protocol(),
            tablePath + "/_delta_log/_streaming_metadata");
    trackingLog.writeNewMetadata(seededEntry, false);

    // INSERT at v1 acts as a file-action barrier so the consecutive-schema-change merger (on by
    // default) cannot fast-forward the seeded v0 entry past the upcoming v2 ALTER TABLE.
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a')", tableName));

    // Evolve the table: version 1 has an extra non-partition column.
    spark.sql(String.format("ALTER TABLE %s ADD COLUMNS (value DOUBLE)", tableName));

    // Construct DeltaV2Table with the schema-tracking option pointing at the seeded log. The
    // snapshot is at v1 (3 columns) but the persisted entry is at v0 (2 columns). Default to
    // the catalog-table constructor since that's how production code typically loads the table.
    Identifier identifier = Identifier.of(new String[] {"default"}, tableName);
    Map<String, String> options = new HashMap<>();
    options.put(optionKey, schemaLogPath);
    DeltaV2Table table;
    if (usePathBasedConstructor) {
      table = new DeltaV2Table(identifier, tablePath, options);
    } else {
      CatalogTable catalogTable;
      try {
        catalogTable =
            spark.sessionState().catalog().getTableMetadata(new TableIdentifier(tableName));
      } catch (Exception e) {
        throw new RuntimeException(e);
      }
      table = new DeltaV2Table(identifier, catalogTable, options);
    }

    // Persisted metadata wins: schema reflects v0 (2 columns), not v1 (3 columns).
    // Public schema layout is data fields followed by partition fields, so [id, name].
    StructType schema = table.schema();
    assertEquals(2, schema.fields().length, "Persisted entry should override snapshot schema");
    assertEquals("id", schema.fields()[0].name());
    assertEquals("name", schema.fields()[1].name());

    // Partition column from the persisted entry's partitionSchema is also honored.
    Transform[] partitioning = table.partitioning();
    assertEquals(
        1, partitioning.length, "Should have one partition column from the persisted entry");
    assertEquals(
        "name",
        partitioning[0].references()[0].describe(),
        "Partition column should be 'name' from the persisted entry");
  }

  /** Persisted entry overrides the snapshot schema when SCHEMA_TRACKING_LOCATION is set. */
  @Test
  public void testSchemaTracking_persistedEntryOverridesSnapshotSchema(@TempDir File tempDir) {
    verifyPersistedEntryDrivesDeltaV2TableSchema(
        tempDir,
        DeltaOptions.SCHEMA_TRACKING_LOCATION(),
        "primary_key",
        /* usePathBasedConstructor= */ false);
  }

  /** Alias key triggers the same code path. */
  @Test
  public void testSchemaTracking_persistedEntryOverridesSnapshotSchemaWithAliasKey(
      @TempDir File tempDir) {
    verifyPersistedEntryDrivesDeltaV2TableSchema(
        tempDir,
        DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS(),
        "alias_key",
        /* usePathBasedConstructor= */ false);
  }

  /** Path-based constructor honors the persisted entry too. */
  @Test
  public void testSchemaTracking_persistedEntryOverridesSnapshotSchemaWithPathBasedConstructor(
      @TempDir File tempDir) {
    verifyPersistedEntryDrivesDeltaV2TableSchema(
        tempDir,
        DeltaOptions.SCHEMA_TRACKING_LOCATION(),
        "path_based_constructor",
        /* usePathBasedConstructor= */ true);
  }

  /** Setting the option while the feature flag is off throws at construction. */
  @Test
  public void testSchemaTracking_throwsWhenFeatureFlagDisabled(@TempDir File tempDir)
      throws Exception {
    String tablePath = new File(tempDir, "table").getAbsolutePath();
    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    String tableName =
        "test_schema_tracking_feature_flag_disabled_"
            + UUID.randomUUID().toString().replace('-', '_');
    spark.sql(
        String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tableName, tablePath));

    Identifier identifier = Identifier.of(new String[] {"default"}, tableName);
    Map<String, String> options = new HashMap<>();
    options.put(DeltaOptions.SCHEMA_TRACKING_LOCATION(), schemaLogPath);

    withSQLConf(
        DeltaSQLConf.DELTA_STREAMING_ENABLE_SCHEMA_TRACKING().key(),
        "false",
        () -> {
          UnsupportedOperationException ex =
              assertThrows(
                  UnsupportedOperationException.class,
                  () -> new DeltaV2Table(identifier, tablePath, options));
          assertEquals(
              "Schema tracking location is not supported for Delta streaming source",
              ex.getMessage());
        });
  }

  /**
   * A table whose reader version Kernel does not support fails at construction with V1's error, so
   * a new query on it fails like V1 before a stream starts.
   */
  @Test
  public void testConstructorFailsLikeV1OnUnsupportedProtocol(@TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tableName = "unsupported_protocol_table";
    withTable(
        new String[] {tableName},
        () -> {
          spark.sql(
              String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tableName, path));
          spark.sql(String.format("INSERT INTO %s VALUES (1)", tableName));
          Identifier identifier = Identifier.of(new String[] {"default"}, tableName);
          assertFailsLikeV1OnUnsupportedProtocol(tempDir, () -> new DeltaV2Table(identifier, path));
        });
  }

  // ---------------------------------------------------------------------------
  // Time travel: withVersion(long)
  // ---------------------------------------------------------------------------

  /** withVersion(N) returns a copy pinned to the snapshot at version N. */
  @Test
  public void testWithVersionPinsToHistoricalSnapshot(@TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format("CREATE TABLE test_with_version (id INT) USING delta LOCATION '%s'", path));
    spark.sql("ALTER TABLE test_with_version ADD COLUMNS (name STRING)");

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_with_version");
    CatalogTable catalogTable =
        spark.sessionState().catalog().getTableMetadata(new TableIdentifier("test_with_version"));
    DeltaV2Table latest = new DeltaV2Table(identifier, catalogTable, Collections.emptyMap());
    assertEquals(2, latest.schema().fields().length);

    // withVersion(0) pins to the historical snapshot.
    DeltaV2Table pinned = latest.withVersion(0L);
    assertEquals(1, pinned.schema().fields().length, "pinned table should see the v0 schema");
    assertEquals("id", pinned.schema().fields()[0].name());

    // The original table is unaffected.
    assertEquals(2, latest.schema().fields().length);
    assertNotEquals(latest, pinned);
    assertEquals("1", latest.version(), "latest table should resolve to v1");
    assertEquals("0", pinned.version(), "pinned table should report v0");
  }

  /** A time travel pinned table is read-only (it drops its write capabilities). */
  @Test
  public void testTimeTravelPinnedTableIsReadOnly(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format("CREATE TABLE test_pin_readonly (id INT) USING delta LOCATION '%s'", path));
    spark.sql("INSERT INTO test_pin_readonly VALUES (1)");

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_pin_readonly");
    DeltaV2Table latest = new DeltaV2Table(identifier, path);
    assertTrue(latest.capabilities().contains(BATCH_WRITE), "latest table is writable");
    assertTrue(latest.capabilities().contains(STREAMING_WRITE), "latest table is writable");

    DeltaV2Table pinned = latest.withVersion(0L);
    assertTrue(pinned.capabilities().contains(BATCH_READ), "pinned table stays readable");
    assertFalse(pinned.capabilities().contains(BATCH_WRITE), "pinned table drops batch write");
    assertFalse(pinned.capabilities().contains(STREAMING_WRITE), "pinned table drops stream write");
  }

  /** withVersion fails when the requested version is out of range. */
  @Test
  public void testWithVersionRejectsOutOfRangeVersion(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format(
            "CREATE TABLE test_with_version_oor (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_with_version_oor");
    DeltaV2Table table = new DeltaV2Table(identifier, path);

    assertThrows(RuntimeException.class, () -> table.withVersion(5L));
    assertThrows(RuntimeException.class, () -> table.withVersion(-1L));
  }

  // ---------------------------------------------------------------------------
  // Time travel: withTimestamp(long)
  // ---------------------------------------------------------------------------

  /** withTimestamp(t) resolves to the commit active at t and pins to that snapshot. */
  @Test
  public void testWithTimestampPinsToHistoricalSnapshot(@TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format("CREATE TABLE test_with_timestamp (id INT) USING delta LOCATION '%s'", path));
    spark.sql("ALTER TABLE test_with_timestamp ADD COLUMNS (name STRING)");

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_with_timestamp");
    CatalogTable catalogTable =
        spark.sessionState().catalog().getTableMetadata(new TableIdentifier("test_with_timestamp"));
    DeltaV2Table latest = new DeltaV2Table(identifier, catalogTable, Collections.emptyMap());
    assertEquals(2, latest.schema().fields().length);

    // The timestamp of the v0 commit resolves back to v0.
    long v0Micros =
        spark
                .sql("DESCRIBE HISTORY test_with_timestamp")
                .filter("version = 0")
                .select("timestamp")
                .head()
                .getTimestamp(0)
                .getTime()
            * 1000L;

    DeltaV2Table pinned = latest.withTimestamp(v0Micros);
    assertEquals(1, pinned.schema().fields().length, "pinned table should see the v0 schema");
    assertEquals("id", pinned.schema().fields()[0].name());

    // The original table is unaffected.
    assertEquals(2, latest.schema().fields().length);
    assertNotEquals(latest, pinned);
    assertEquals("0", pinned.version(), "pinned table should report v0");
  }

  /** withTimestamp fails when the requested timestamp is out of range. */
  @Test
  public void testWithTimestampRejectsOutOfRangeTimestamp(@TempDir File tempDir) {
    String path = tempDir.getAbsolutePath();
    spark.sql(
        String.format(
            "CREATE TABLE test_with_timestamp_oor (id INT) USING delta LOCATION '%s'", path));

    Identifier identifier = Identifier.of(new String[] {"default"}, "test_with_timestamp_oor");
    DeltaV2Table table = new DeltaV2Table(identifier, path);

    long farFutureMicros = (System.currentTimeMillis() + 365L * 24 * 60 * 60 * 1000) * 1000L;
    assertThrows(RuntimeException.class, () -> table.withTimestamp(farFutureMicros));
    assertThrows(RuntimeException.class, () -> table.withTimestamp(0L));
  }
}
