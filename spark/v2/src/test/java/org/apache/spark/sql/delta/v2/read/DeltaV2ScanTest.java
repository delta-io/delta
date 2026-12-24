package org.apache.spark.sql.delta.v2.read;

import static org.apache.spark.sql.delta.v2.read.metadata.MetadataColumnTestUtils.metadataColumnStructField;
import static org.apache.spark.sql.delta.v2.read.metadata.MetadataColumnTestUtils.renamedMetadataColumnStructField;
import static org.junit.jupiter.api.Assertions.*;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.same;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.lang.reflect.Field;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.stream.Collectors;
import org.apache.hadoop.conf.Configuration;
import org.apache.spark.sql.catalyst.TableIdentifier;
import org.apache.spark.sql.catalyst.catalog.CatalogColumnStat;
import org.apache.spark.sql.catalyst.catalog.CatalogStatistics;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.expressions.Expression;
import org.apache.spark.sql.connector.expressions.FieldReference;
import org.apache.spark.sql.connector.expressions.LiteralValue;
import org.apache.spark.sql.connector.expressions.NamedReference;
import org.apache.spark.sql.connector.expressions.filter.Predicate;
import org.apache.spark.sql.connector.read.Scan;
import org.apache.spark.sql.connector.read.ScanBuilder;
import org.apache.spark.sql.connector.read.Statistics;
import org.apache.spark.sql.connector.read.colstats.ColumnStatistics;
import org.apache.spark.sql.connector.read.streaming.Offset;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.sources.DeltaSQLConf;
import org.apache.spark.sql.delta.stats.DeltaScan;
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table;
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext;
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext$;
import org.apache.spark.sql.delta.v2.interop.DeltaV2Snapshot;
import org.apache.spark.sql.delta.v2.interop.DeltaV2Snapshot$;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManager;
import org.apache.spark.sql.delta.v2.utils.ScalaUtils;
import org.apache.spark.sql.execution.datasources.FilePartition;
import org.apache.spark.sql.execution.datasources.PartitionedFile;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import scala.Function0;
import scala.Option;

public class DeltaV2ScanTest extends DeltaV2PartitionedTableTestBase {

  @BeforeAll
  public static void setupPartitionedTable(@TempDir File tempDir) {
    setUpSharedPartitionedTable("deltatbl_partitioned", tempDir);
  }

  protected static final Predicate cityPredicate =
      new Predicate(
          "=",
          new Expression[] {
            FieldReference.apply("city"), LiteralValue.apply("hz", DataTypes.StringType)
          });

  protected static final Predicate datePredicate =
      new Predicate(
          "=",
          new Expression[] {
            FieldReference.apply("date"), LiteralValue.apply("20180520", DataTypes.StringType)
          });

  protected static final Predicate partPredicate =
      new Predicate(
          ">",
          new Expression[] {
            FieldReference.apply("part"), LiteralValue.apply(1, DataTypes.IntegerType)
          });

  protected static final Predicate dataPredicate =
      new Predicate(
          ">",
          new Expression[] {
            FieldReference.apply("cnt"), LiteralValue.apply(10, DataTypes.IntegerType)
          });

  protected static final Predicate negativeCityPredicate =
      new Predicate(
          "=",
          new Expression[] {
            FieldReference.apply("city"), LiteralValue.apply("zz", DataTypes.StringType)
          });

  protected static final Predicate interColPredicate =
      new Predicate(
          "!=", new Expression[] {FieldReference.apply("city"), FieldReference.apply("date")});

  protected static final Predicate negativeInterColPredicate =
      new Predicate(
          "=", new Expression[] {FieldReference.apply("city"), FieldReference.apply("date")});

  // a full set of cities in the golden table, repsents all partitions
  protected static final List<String> allCities =
      Arrays.asList("city=hz", "city=sh", "city=bj", "city=sz");

  // ===============================================================================================
  // Tests for columnarSupportMode
  // ===============================================================================================

  @Test
  public void testColumnarSupportModeReturnsSupported() {
    // Table schema uses simple types (INT, STRING) which are batch-read-compatible
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    assertEquals(
        Scan.ColumnarSupportMode.SUPPORTED,
        scan.columnarSupportMode(),
        "columnarSupportMode should return SUPPORTED for batch-compatible schema");
  }

  @Test
  public void testColumnarSupportModeDoesNotTriggerPlanning() throws Exception {
    // Calling columnarSupportMode() must NOT trigger file planning (the whole point of the
    // override is to avoid the early planInputPartitions() call that PARTITION_DEFINED causes).
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    // Call columnarSupportMode before any planning
    scan.columnarSupportMode();

    // Verify the scan has not been planned yet
    Field plannedField = DeltaV2Scan.class.getDeclaredField("planned");
    plannedField.setAccessible(true);
    assertFalse(
        (boolean) plannedField.get(scan), "columnarSupportMode() should not trigger file planning");
  }

  @Test
  public void testColumnarSupportModeWithUnsupportedSchema(@TempDir File tempDir) throws Exception {
    // Create a table with a MAP column and disable nested column vectorized reading
    // to ensure the schema is not batch-read-compatible
    String path = tempDir.getAbsolutePath();
    String mapTableName = "columnar_map_table";

    withTable(
        new String[] {mapTableName},
        () -> {
          spark.sql(
              String.format(
                  "CREATE TABLE %s (id INT, tags MAP<STRING, STRING>) USING delta LOCATION '%s'",
                  mapTableName, path));
          spark.sql(String.format("INSERT INTO %s VALUES (1, map('k', 'v'))", mapTableName));

          withSQLConf(
              "spark.sql.parquet.enableNestedColumnVectorizedReader",
              "false",
              () -> {
                DeltaV2Table mapTable =
                    new DeltaV2Table(
                        Identifier.of(new String[] {"spark_catalog", "default"}, mapTableName),
                        path,
                        options);
                DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) mapTable.newScanBuilder(options);
                DeltaV2Scan scan = asDeltaV2Scan(builder.build());

                assertEquals(
                    Scan.ColumnarSupportMode.UNSUPPORTED,
                    scan.columnarSupportMode(),
                    "columnarSupportMode should return UNSUPPORTED for schema with MAP type"
                        + " when nested column vectorized reader is disabled");
              });
        });
  }

  @Test
  public void testColumnarSupportModeWithVectorizedReaderDisabled() throws Exception {
    // When spark.sql.parquet.enableVectorizedReader is false, columnarSupportMode should
    // return UNSUPPORTED even for batch-compatible schemas.
    withSQLConf(
        "spark.sql.parquet.enableVectorizedReader",
        "false",
        () -> {
          DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          assertEquals(
              Scan.ColumnarSupportMode.UNSUPPORTED,
              scan.columnarSupportMode(),
              "columnarSupportMode should return UNSUPPORTED when vectorized reader is disabled");
        });
  }

  @Test
  public void testColumnarSupportModeWithMetadataColumnPruned() {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    StructType prunedSchema =
        new StructType()
            .add("name", DataTypes.StringType)
            .add(metadataColumnStructField(new StructType().add("file_path", DataTypes.StringType)))
            .add("date", DataTypes.StringType)
            .add("city", DataTypes.StringType)
            .add("part", DataTypes.IntegerType);
    builder.pruneColumns(prunedSchema);

    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    assertEquals(
        Scan.ColumnarSupportMode.UNSUPPORTED,
        scan.columnarSupportMode(),
        "columnarSupportMode should return UNSUPPORTED when _metadata is requested");
  }

  @Test
  public void testColumnarSupportModeWithCollisionRenamedMetadataColumn() throws Exception {
    withSQLConf(
        "spark.sql.parquet.enableVectorizedReader",
        "true",
        () ->
            withSQLConf(
                "spark.sql.parquet.enableNestedColumnVectorizedReader",
                "true",
                () -> {
                  // Omit a stored _metadata field so the old physical-name check cannot pass.
                  DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
                  StructType prunedSchema =
                      new StructType()
                          .add("name", DataTypes.StringType)
                          .add(
                              renamedMetadataColumnStructField(
                                  "__metadata",
                                  new StructType().add("file_path", DataTypes.StringType)))
                          .add("date", DataTypes.StringType)
                          .add("city", DataTypes.StringType)
                          .add("part", DataTypes.IntegerType);
                  builder.pruneColumns(prunedSchema);

                  DeltaV2Scan scan = asDeltaV2Scan(builder.build());

                  assertEquals(
                      Scan.ColumnarSupportMode.UNSUPPORTED,
                      scan.columnarSupportMode(),
                      "Renamed metadata must disable columnar reads "
                          + "even with vectorization enabled");
                }));
  }

  @Test
  public void testColumnarSupportModeWithUserMetadataColumnOnly() throws Exception {
    // A user column literally named `_metadata` (no metadata-column marker) and no metadata struct
    // must NOT be mistaken for the metadata column: columnarSupportMode stays SUPPORTED. This
    // guards the false positive the old physical-name check produced.
    withSQLConf(
        "spark.sql.parquet.enableVectorizedReader",
        "true",
        () -> {
          DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
          StructType prunedSchema =
              new StructType()
                  .add("name", DataTypes.StringType)
                  .add("_metadata", DataTypes.StringType)
                  .add("date", DataTypes.StringType)
                  .add("city", DataTypes.StringType)
                  .add("part", DataTypes.IntegerType);
          builder.pruneColumns(prunedSchema);

          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          assertEquals(
              Scan.ColumnarSupportMode.SUPPORTED,
              scan.columnarSupportMode(),
              "columnarSupportMode should stay SUPPORTED for a user _metadata column "
                  + "with no struct");
        });
  }

  @Test
  public void testColumnarSupportModeWithDeletionVectors(@TempDir File tempDir) throws Exception {
    // For a DV-enabled table with a batch-compatible schema, columnarSupportMode should still
    // return SUPPORTED because the DV internal column (__delta_internal_is_row_deleted, ByteType)
    // is also batch-compatible. This verifies consistency with PartitionUtils reader factory.
    String dvPath = tempDir.getAbsolutePath();
    String dvTableName = "columnar_dv_table";

    withTable(
        new String[] {dvTableName},
        () -> {
          spark.sql(
              String.format(
                  "CREATE TABLE %s (id INT, value STRING) USING delta "
                      + "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true') "
                      + "LOCATION '%s'",
                  dvTableName, dvPath));
          spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", dvTableName));

          DeltaV2Table dvTable =
              new DeltaV2Table(
                  Identifier.of(new String[] {"spark_catalog", "default"}, dvTableName),
                  dvPath,
                  options);
          DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) dvTable.newScanBuilder(options);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          // DV-enabled table with simple types should still return SUPPORTED because the
          // DV column (ByteType) is batch-compatible
          assertEquals(
              Scan.ColumnarSupportMode.SUPPORTED,
              scan.columnarSupportMode(),
              "columnarSupportMode should return SUPPORTED for DV-enabled table with"
                  + " batch-compatible schema");
        });
  }

  // ===============================================================================================
  // Tests for getDataSchema, getPartitionSchema, getReadDataSchema, getOptions, getConfiguration
  // ===============================================================================================

  @Test
  public void testGetDataSchemaPartitionSchemaReadDataSchemaOptionsConfiguration() {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    // Table schema: (part INT, date STRING, city STRING, name STRING, cnt INT)
    // Partition columns: (date STRING, city STRING, part INT)
    // Data columns: (name STRING, cnt INT)
    StructType dataSchema = scan.getDataSchema();
    StructType partitionSchema = scan.getPartitionSchema();
    StructType readDataSchema = scan.getReadDataSchema();
    CaseInsensitiveStringMap scanOptions = scan.getOptions();
    Configuration configuration = scan.getConfiguration();

    assertEquals(2, dataSchema.fields().length, "dataSchema should have 2 fields (name, cnt)");
    assertNotNull(dataSchema.fieldNames());
    assertTrue(
        Arrays.asList(dataSchema.fieldNames()).containsAll(Arrays.asList("name", "cnt")),
        "dataSchema should contain name and cnt");

    assertEquals(
        3,
        partitionSchema.fields().length,
        "partitionSchema should have 3 fields (date, city, part)");
    assertTrue(
        Arrays.asList(partitionSchema.fieldNames())
            .containsAll(Arrays.asList("date", "city", "part")),
        "partitionSchema should contain date, city, part");

    assertEquals(
        dataSchema,
        readDataSchema,
        "readDataSchema should equal dataSchema without column pruning");

    assertNotNull(scanOptions, "options should not be null");
    assertEquals(options, scanOptions, "options should match the scan options");

    assertNotNull(configuration, "configuration should not be null");
    // Verify configuration matches expected: built from same options via Spark session
    Configuration expectedConf =
        spark.sessionState().newHadoopConfWithOptions(ScalaUtils.toScalaMap(options));
    assertEquals(
        expectedConf.get("fs.defaultFS"),
        configuration.get("fs.defaultFS"),
        "fs.defaultFS should match expected");
    assertEquals(
        expectedConf.get("fs.default.name"),
        configuration.get("fs.default.name"),
        "fs.default.name should match expected");
  }

  @Test
  public void testGetTablePathReturnsTablePath() {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    String retrievedPath = scan.getTablePath();
    assertNotNull(retrievedPath, "getTablePath should not return null");
    // getTablePath returns file URI with trailing slash; tablePath is from tempDir
    String expectedUri = new File(tablePath).toURI().toString();
    String expectedPath = expectedUri.endsWith("/") ? expectedUri : expectedUri + "/";
    assertEquals(
        expectedPath,
        retrievedPath,
        "getTablePath should return path matching table location (with trailing slash)");
  }

  @Test
  public void testGetConfigurationWithHadoopOptions() {
    // Pass Hadoop options and verify they appear in the returned Configuration
    Map<String, String> optionsWithHadoop = new HashMap<>();
    optionsWithHadoop.put("fs.file.impl.disable.cache", "true");
    optionsWithHadoop.put("dfs.replication", "2");
    CaseInsensitiveStringMap optionsWithHadoopMap = new CaseInsensitiveStringMap(optionsWithHadoop);

    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(optionsWithHadoopMap);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    Configuration configuration = scan.getConfiguration();

    assertEquals(
        "true",
        configuration.get("fs.file.impl.disable.cache"),
        "Hadoop option fs.file.impl.disable.cache should flow through to Configuration");
    assertEquals(
        "2",
        configuration.get("dfs.replication"),
        "Hadoop option dfs.replication should flow through to Configuration");
  }

  @Test
  public void testGetReadDataSchemaWithColumnPruning() {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);

    StructType prunedSchema =
        new StructType()
            .add("name", DataTypes.StringType)
            .add("date", DataTypes.StringType)
            .add("city", DataTypes.StringType)
            .add("part", DataTypes.IntegerType);
    builder.pruneColumns(prunedSchema);

    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    StructType dataSchema = scan.getDataSchema();
    StructType readDataSchema = scan.getReadDataSchema();

    assertEquals(2, dataSchema.fields().length, "dataSchema should still have 2 fields");
    assertEquals(
        1,
        readDataSchema.fields().length,
        "readDataSchema should have 1 field (name) after pruning cnt");
    assertEquals("name", readDataSchema.fields()[0].name());
  }

  @Test
  public void testDPP_singleFilter() throws Exception {
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {cityPredicate}, Arrays.asList("city=hz"));

    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {datePredicate}, Arrays.asList("date=20180520"));

    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {partPredicate}, Arrays.asList("part=2"));
  }

  @Test
  public void testDPP_multiFilters() throws Exception {
    checkSupportsRuntimeFilters(
        table,
        options,
        new Predicate[] {cityPredicate, datePredicate},
        Arrays.asList("date=20180520/city=hz"));
  }

  @Test
  public void testDPP_ANDFilters() throws Exception {
    Predicate andPredicate = new Predicate("AND", new Expression[] {cityPredicate, datePredicate});
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {andPredicate}, Arrays.asList("date=20180520/city=hz"));
  }

  @Test
  public void testDPP_ORFilters() throws Exception {
    Predicate orPredicate = new Predicate("OR", new Expression[] {cityPredicate, datePredicate});
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {orPredicate}, Arrays.asList("city=hz", "date=20180520"));
  }

  @Test
  public void testDPP_NOTFilter() throws Exception {
    Predicate notPredicate = new Predicate("NOT", new Expression[] {cityPredicate});
    checkSupportsRuntimeFilters(
        table,
        options,
        new Predicate[] {notPredicate},
        Arrays.asList("city=sh", "city=bj", "city=sz"));
  }

  @Test
  public void testDPP_INFilter() throws Exception {
    Predicate inPredicate =
        new Predicate(
            "IN",
            new Expression[] {
              FieldReference.apply("city"),
              LiteralValue.apply("hz", DataTypes.StringType),
              LiteralValue.apply("sh", DataTypes.StringType)
            });
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {inPredicate}, Arrays.asList("city=hz", "city=sh"));
  }

  @Test
  public void testDPP_negativeFilter() throws Exception {
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {negativeCityPredicate}, Arrays.asList());
  }

  @Test
  public void testDPP_ANDNegativeFilter() throws Exception {
    Predicate andPredicate =
        new Predicate("AND", new Expression[] {cityPredicate, negativeCityPredicate});
    checkSupportsRuntimeFilters(table, options, new Predicate[] {andPredicate}, Arrays.asList());
  }

  @Test
  public void testDPP_ORNegativeFilter() throws Exception {
    Predicate orPredicate =
        new Predicate("OR", new Expression[] {cityPredicate, negativeCityPredicate});
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {orPredicate}, Arrays.asList("city=hz"));
  }

  @Test
  public void testDPP_nonPartitionColumnFilter() throws Exception {
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {cityPredicate, dataPredicate}, Arrays.asList("city=hz"));
  }

  @Test
  public void testDPP_nonPartitionColumnFilterOnly() throws Exception {
    checkSupportsRuntimeFilters(table, options, new Predicate[] {dataPredicate}, allCities);
  }

  @Test
  public void testDPP_ANDDataPredicate() throws Exception {
    Predicate andPredicate = new Predicate("AND", new Expression[] {cityPredicate, dataPredicate});
    checkSupportsRuntimeFilters(table, options, new Predicate[] {andPredicate}, allCities);
  }

  @Test
  public void testDPP_ORDataPredicate() throws Exception {
    Predicate orPredicate = new Predicate("OR", new Expression[] {cityPredicate, dataPredicate});
    checkSupportsRuntimeFilters(table, options, new Predicate[] {orPredicate}, allCities);
  }

  @Test
  public void testDPP_interColumnFilter() throws Exception {
    checkSupportsRuntimeFilters(table, options, new Predicate[] {interColPredicate}, allCities);
  }

  @Test
  public void testDPP_negativeInterColumnFilter() throws Exception {
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {negativeInterColPredicate}, Arrays.asList());
  }

  @Test
  public void testDPP_integerFilter() throws Exception {
    checkSupportsRuntimeFilters(
        table, options, new Predicate[] {partPredicate}, Arrays.asList("part=2"));
  }

  protected static void checkSupportsRuntimeFilters(
      DeltaV2Table table,
      CaseInsensitiveStringMap scanOptions,
      org.apache.spark.sql.connector.expressions.filter.Predicate[] runtimeFilters,
      List<String> remainingPartitionValueAfterDpp)
      throws Exception {
    ScanBuilder newBuilder = table.newScanBuilder(scanOptions);
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) newBuilder;
    Scan scan = builder.build();
    DeltaV2Scan deltaV2Scan = asDeltaV2Scan(scan);

    List<PartitionedFile> beforeDppFiles = getPartitionedFiles(deltaV2Scan);
    // make a copy for comparison after DPP
    beforeDppFiles = new ArrayList<>(beforeDppFiles);
    long beforeDppTotalBytes = getTotalBytes(deltaV2Scan);
    long beforeDppEstimatedSize = getEstimatedSizeInBytes(deltaV2Scan);
    assert (beforeDppFiles.size() == 5);
    // Snappy tables use the selected-file byte sum directly.
    assertEquals(beforeDppTotalBytes, beforeDppEstimatedSize);

    deltaV2Scan.filter(runtimeFilters);
    List<PartitionedFile> afterDppFiles = getPartitionedFiles(deltaV2Scan);
    long afterDppTotalBytes = getTotalBytes(deltaV2Scan);
    long afterDppEstimatedSize = getEstimatedSizeInBytes(deltaV2Scan);
    // Compare by file path: each getPartitionedFiles call rebuilds fresh PartitionedFile instances
    // (physical input partitions are materialized on demand), so the surviving files are a subset
    // by path rather than by object identity.
    assert (partitionedFilePaths(beforeDppFiles).containsAll(partitionedFilePaths(afterDppFiles)));
    assert (beforeDppTotalBytes >= afterDppTotalBytes);

    List<PartitionedFile> expectedPartitionFilesAfterDpp = new ArrayList<>();
    long expectedTotalBytesAfterDpp = 0;
    for (PartitionedFile pf : beforeDppFiles) {
      for (String partitionValue : remainingPartitionValueAfterDpp) {
        if (pf.filePath().toString().contains(partitionValue)) {
          expectedPartitionFilesAfterDpp.add(pf);
          expectedTotalBytesAfterDpp += pf.fileSize();
          break;
        }
      }
    }

    assertEquals(expectedPartitionFilesAfterDpp.size(), afterDppFiles.size());
    assertEquals(
        partitionedFilePaths(expectedPartitionFilesAfterDpp), partitionedFilePaths(afterDppFiles));
    assertEquals(expectedTotalBytesAfterDpp, afterDppTotalBytes);
    // Runtime filtering updates the selected-file byte sum used by the size API.
    assertEquals(afterDppTotalBytes, afterDppEstimatedSize);
  }

  private static List<PartitionedFile> getPartitionedFiles(DeltaV2Scan scan) throws Exception {
    return Arrays.stream(scan.toBatch().planInputPartitions())
        .flatMap(partition -> Arrays.stream(((FilePartition) partition).files()))
        .collect(Collectors.toList());
  }

  private static List<String> partitionedFilePaths(List<PartitionedFile> files) {
    return files.stream().map(pf -> pf.filePath().toString()).sorted().collect(Collectors.toList());
  }

  @Test
  public void testSelectedFilesTracksPlannedAndRuntimeFilteredFiles() throws Exception {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    List<PartitionedFile> plannedFiles = getPartitionedFiles(scan);
    List<AddFile> selectedFiles =
        scala.jdk.javaapi.CollectionConverters.asJava(scan.preparedScan().files());
    assertEquals(plannedFiles.size(), selectedFiles.size());
    assertEquals(5, selectedFiles.size(), "test table should start with all selected files");
    assertTrue(
        selectedFiles.stream().allMatch(file -> file.path().contains("city=")),
        "selected file descriptors should expose Delta-relative AddFile paths");
    assertTrue(
        selectedFiles.stream().allMatch(file -> file.size() > 0),
        "selected file descriptors should expose file sizes");

    scan.filter(new Predicate[] {cityPredicate});

    List<PartitionedFile> filteredFiles = getPartitionedFiles(scan);
    List<AddFile> filteredSelectedFiles =
        scala.jdk.javaapi.CollectionConverters.asJava(scan.preparedScan().files());
    assertEquals(filteredFiles.size(), filteredSelectedFiles.size());
    assertEquals(2, filteredSelectedFiles.size(), "city=hz runtime filter should keep two files");
    assertTrue(
        filteredSelectedFiles.stream().allMatch(file -> file.path().contains("city=hz")),
        "selected files should be pruned with runtime partition filters");
  }

  @Test
  public void testPlannedSnapshotTriggersPlanningAndReturnsSameSnapshot() throws Exception {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    assertFalse(getPlanned(scan), "build() should leave file planning lazy");

    Snapshot plannedSnapshot = scan.preparedScan().scannedSnapshot();

    assertTrue(getPlanned(scan), "preparedScan() should trigger file planning");
    assertSame(
        plannedSnapshot,
        scan.preparedScan().scannedSnapshot(),
        "repeated preparedScan() calls should return the same planned snapshot");
  }

  private static long getTotalBytes(DeltaV2Scan scan) throws Exception {
    scan.preparedScan();
    return getTotalBytesWithoutPlanning(scan);
  }

  private static long getTotalBytesWithoutPlanning(DeltaV2Scan scan) throws Exception {
    if (!getPlanned(scan)) {
      return 0L;
    }
    scala.Option<Object> bytesCompressed = scan.preparedScan().scanned().bytesCompressed();
    if (bytesCompressed.isDefined()) {
      return ((Number) bytesCompressed.get()).longValue();
    }
    // No scanned-bytes aggregate (e.g. a table without file statistics): fall back to the
    // selected-file byte sum, matching estimateSizeInBytes().
    return scala.jdk.javaapi.CollectionConverters.asJava(scan.preparedScan().files()).stream()
        .mapToLong(AddFile::size)
        .sum();
  }

  private static long getEstimatedSizeInBytes(DeltaV2Scan scan) throws Exception {
    return scan.estimateSizeInBytes().getAsLong();
  }

  private static org.apache.spark.sql.catalyst.expressions.Expression[] getDataFilters(
      DeltaV2Scan scan) throws Exception {
    Field field = DeltaV2Scan.class.getDeclaredField("dataFilters");
    field.setAccessible(true);
    return (org.apache.spark.sql.catalyst.expressions.Expression[]) field.get(scan);
  }

  private static boolean getPlanned(DeltaV2Scan scan) throws Exception {
    Field field = DeltaV2Scan.class.getDeclaredField("planned");
    field.setAccessible(true);
    return (boolean) field.get(scan);
  }

  private static long getTotalRows(DeltaV2Scan scan) throws Exception {
    return isRowCountKnown(scan)
        ? ((Number) scan.preparedScan().scanned().rows().get()).longValue()
        : 0L;
  }

  private static boolean isRowCountKnown(DeltaV2Scan scan) throws Exception {
    return scan.preparedScan().scanned().rows().isDefined();
  }

  // ================================================================================================
  // Tests for numRows statistics
  // ================================================================================================

  @Test
  public void testNumRowsEmptyWhenStatsDisabled() throws Exception {
    // Explicitly disable both settings so the test does not depend on environment defaults.
    withSQLConf(
        "spark.sql.cbo.enabled",
        "false",
        () -> {
          withSQLConf(
              "spark.sql.cbo.planStats.enabled",
              "false",
              () -> {
                DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
                DeltaV2Scan scan = asDeltaV2Scan(builder.build());

                assertFalse(
                    isRowCountKnown(scan),
                    "rowCountKnown should be false when CBO and planStats are disabled");
                assertFalse(
                    scan.estimateStatistics().numRows().isPresent(),
                    "numRows() should be empty when CBO and planStats are disabled");
              });
        });
  }

  @Test
  public void testPathStatisticsDoNotReportPerFileNumRows() throws Exception {
    // Table has 5 rows inserted as 5 separate partitions (1 row each), all with stats.
    withSQLConf(
        "spark.sql.cbo.planStats.enabled",
        "true",
        () -> {
          DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          assertFalse(
              isRowCountKnown(scan),
              "retaining per-file stats must not synthesize a missing DeltaScan row count");
          assertFalse(
              scan.estimateStatistics().numRows().isPresent(),
              "path-based optimizer statistics should not expose per-file row counts");
        });
  }

  @Test
  public void testNumRowsAfterRuntimeFiltering() throws Exception {
    // Start with a known aggregate from file selection. Runtime partition filtering recomputes
    // this count, while path-based optimizer statistics intentionally omit numRows().
    withSQLConf(
        "spark.databricks.delta.alwaysCollectStats.enabled",
        "true",
        () -> {
          DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          scan.toBatch();
          assertEquals(5L, getTotalRows(scan), "5 rows before filtering");

          // Two rows in the table have city=hz (Alice and Bob, in different date partitions).
          scan.filter(new Predicate[] {cityPredicate}); // city=hz

          assertFalse(
              scan.estimateStatistics().numRows().isPresent(),
              "path-based optimizer statistics should not expose per-file row counts");
          assertEquals(
              2L,
              getTotalRows(scan),
              "the internal row count should be recomputed after runtime filtering");
        });
  }

  @Test
  public void testNumRowsZeroAfterFilteringOutAllFiles() throws Exception {
    // When runtime filtering prunes every file, the internal totalRows recomputes to 0.
    withSQLConf(
        "spark.databricks.delta.alwaysCollectStats.enabled",
        "true",
        () -> {
          DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          scan.filter(new Predicate[] {negativeCityPredicate}); // city=zz doesn't exist

          assertFalse(
              scan.estimateStatistics().numRows().isPresent(),
              "path-based optimizer statistics should not expose per-file row counts");
          assertEquals(
              0L,
              getTotalRows(scan),
              "the internal row count should be 0 when all files are filtered out");
          assertTrue(
              isRowCountKnown(scan), "an empty selection should retain the known zero count");
        });
  }

  @Test
  public void testNumRowsUnknownWhenSomeFilesLackStats(@TempDir File testDir) throws Exception {
    // Older Delta tables or tables written with stats collection disabled will have AddFile entries
    // without numRecords. When even one file lacks stats, rowCountKnown must be false so that
    // numRows() returns OptionalLong.empty() rather than an incorrect partial count.
    String tblName = "test_mixed_stats_numrows";
    try {
      String path = testDir.getAbsolutePath();
      // First write: stats are collected by default (numRecords is present in AddFile stats JSON).
      spark.sql(
          "CREATE TABLE " + tblName + " (id INT, city STRING) USING delta LOCATION '" + path + "'");
      spark.sql("INSERT INTO " + tblName + " VALUES (1, 'hz')");

      // Disable stats collection via session config so the second AddFile has no numRecords.
      withSQLConf(
          "spark.databricks.delta.stats.collect",
          "false",
          () -> spark.sql("INSERT INTO " + tblName + " VALUES (2, 'sh')"));

      // Table now has two AddFile entries: one with stats (first insert), one without (second).
      DeltaV2Table mixedStatsTable =
          new DeltaV2Table(
              Identifier.of(new String[] {"spark_catalog", "default"}, tblName), path, options);

      withSQLConf(
          "spark.sql.cbo.planStats.enabled",
          "true",
          () -> {
            DeltaV2ScanBuilder builder =
                (DeltaV2ScanBuilder) mixedStatsTable.newScanBuilder(options);
            DeltaV2Scan scan = asDeltaV2Scan(builder.build());

            assertFalse(
                isRowCountKnown(scan), "rowCountKnown should be false when some files lack stats");
            assertFalse(
                scan.estimateStatistics().numRows().isPresent(),
                "numRows() should be OptionalLong.empty() when row count is unknown");
          });
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + tblName);
    }
  }

  @Test
  public void testReadSchema_cdcRead_returnsTableSchemaWithCDCColumns() {
    // When readChangeFeed=true and no pruning is pushed, readSchema() returns
    // readDataSchema + partitionSchema + CDC columns. Without pruneColumns, readDataSchema
    // equals the full data schema, so all table columns appear.
    Map<String, String> cdcOptions = new HashMap<>();
    cdcOptions.put("readChangeFeed", "true");
    CaseInsensitiveStringMap cdcOptionsMap = new CaseInsensitiveStringMap(cdcOptions);

    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(cdcOptionsMap);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    StructType schema = scan.readSchema();

    // Table schema: name STRING, cnt INT, date STRING, city STRING, part INT (logical order)
    // CDC columns: _change_type STRING, _commit_version LONG, _commit_timestamp TIMESTAMP
    assertTrue(schema.fieldIndex("name") >= 0);
    assertTrue(schema.fieldIndex("cnt") >= 0);
    assertTrue(schema.fieldIndex("date") >= 0);
    assertTrue(schema.fieldIndex("city") >= 0);
    assertTrue(schema.fieldIndex("part") >= 0);
    assertTrue(schema.fieldIndex("_change_type") >= 0);
    assertTrue(schema.fieldIndex("_commit_version") >= 0);
    assertTrue(schema.fieldIndex("_commit_timestamp") >= 0);
    assertEquals(8, schema.fields().length);

    // CDC columns should be at the end, after table columns
    assertEquals("_change_type", schema.fields()[5].name());
    assertEquals("_commit_version", schema.fields()[6].name());
    assertEquals("_commit_timestamp", schema.fields()[7].name());
  }

  @Test
  public void testReadSchema_nonCdcRead_returnsDataAndPartitionSchema() {
    // Without readChangeFeed, readSchema() returns readDataSchema + partitionSchema.
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    StructType schema = scan.readSchema();

    // Should have data columns + partition columns, no CDC columns
    assertTrue(schema.fieldIndex("name") >= 0);
    assertTrue(schema.fieldIndex("cnt") >= 0);
    assertTrue(schema.fieldIndex("date") >= 0);
    assertTrue(schema.fieldIndex("city") >= 0);
    assertTrue(schema.fieldIndex("part") >= 0);
    assertThrows(IllegalArgumentException.class, () -> schema.fieldIndex("_change_type"));
    assertThrows(IllegalArgumentException.class, () -> schema.fieldIndex("_commit_version"));
  }

  @Test
  public void testPruneColumns_cdcRead_filtersCDCColumns() {
    // pruneColumns should filter out partition and CDC columns from the data schema, since
    // partition columns are read separately and CDC columns are injected by CDCReadFunction.
    // The remaining data columns are honored - pruning a data column ("cnt") shrinks the
    // underlying parquet read.
    Map<String, String> cdcOptions = new HashMap<>();
    cdcOptions.put("readChangeFeed", "true");
    CaseInsensitiveStringMap cdcOptionsMap = new CaseInsensitiveStringMap(cdcOptions);

    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(cdcOptionsMap);
    StructType requiredSchema =
        new StructType()
            .add("name", DataTypes.StringType)
            .add("_change_type", DataTypes.StringType)
            .add("_commit_version", DataTypes.LongType)
            .add("_commit_timestamp", DataTypes.TimestampType)
            .add("date", DataTypes.StringType);
    builder.pruneColumns(requiredSchema);

    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    // readDataSchema reflects pruning: only "name" remains (cnt dropped, partition + CDC filtered)
    StructType readDataSchema = scan.getReadDataSchema();
    assertEquals(1, readDataSchema.fields().length);
    assertEquals("name", readDataSchema.fields()[0].name());

    // readSchema = readDataSchema + partition + CDC
    StructType readSchema = scan.readSchema();
    assertTrue(readSchema.fieldIndex("name") >= 0);
    assertTrue(readSchema.fieldIndex("date") >= 0);
    assertTrue(readSchema.fieldIndex("_change_type") >= 0);
    assertTrue(readSchema.fieldIndex("_commit_version") >= 0);
    assertTrue(readSchema.fieldIndex("_commit_timestamp") >= 0);
    // Pruned column "cnt" should not appear.
    assertThrows(IllegalArgumentException.class, () -> readSchema.fieldIndex("cnt"));
  }

  @Test
  public void testCdcRead_toBatchRejectsCDCOptions() {
    Map<String, String> cdcOptions = new HashMap<>();
    cdcOptions.put("readChangeFeed", "true");
    CaseInsensitiveStringMap cdcOptionsMap = new CaseInsensitiveStringMap(cdcOptions);

    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(cdcOptionsMap);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    // Sanity: scan still advertises the CDC schema (this is needed for the streaming path).
    StructType advertised = scan.readSchema();
    assertEquals(8, advertised.fields().length, "scan should advertise 5 base + 3 CDC columns");
    assertTrue(advertised.fieldIndex("_change_type") >= 0);

    UnsupportedOperationException e =
        assertThrows(UnsupportedOperationException.class, scan::toBatch);
    assertTrue(
        e.getMessage().contains("CDC"),
        "exception message should mention CDC; was: " + e.getMessage());
  }

  @Test
  public void testCdcRead_toBatchRejectsLegacyCDCOption() {
    Map<String, String> cdcOptions = new HashMap<>();
    cdcOptions.put("readChangeData", "true");
    CaseInsensitiveStringMap cdcOptionsMap = new CaseInsensitiveStringMap(cdcOptions);

    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(cdcOptionsMap);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    assertEquals(8, scan.readSchema().fields().length);
    UnsupportedOperationException e =
        assertThrows(UnsupportedOperationException.class, scan::toBatch);
    assertTrue(e.getMessage().contains("CDC"));
  }

  @Test
  public void testCdcRead_invalidBooleanThrowsOnConstruction() {
    Map<String, String> cdcOptions = new HashMap<>();
    cdcOptions.put("readChangeFeed", "yes");
    CaseInsensitiveStringMap cdcOptionsMap = new CaseInsensitiveStringMap(cdcOptions);

    assertThrows(
        IllegalArgumentException.class,
        () -> ((DeltaV2ScanBuilder) table.newScanBuilder(cdcOptionsMap)).build());
  }

  @Test
  public void testCdcRead_falseDoesNotAdvertiseCDCColumns() {
    Map<String, String> nonCdcOptions = new HashMap<>();
    nonCdcOptions.put("readChangeFeed", "false");
    CaseInsensitiveStringMap nonCdcOptionsMap = new CaseInsensitiveStringMap(nonCdcOptions);

    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(nonCdcOptionsMap);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    StructType schema = scan.readSchema();
    assertThrows(IllegalArgumentException.class, () -> schema.fieldIndex("_change_type"));
    assertNotNull(scan.toBatch());
  }

  // ================================================================================================
  // Tests for equals and hashCode
  // ================================================================================================

  @Test
  public void testEqualsAndHashCode() {
    // Create two scans from the same table with same options
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());

    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    // Same table, same options should be equal
    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsWithDifferentOptions() {
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());

    Map<String, String> differentOptions = new HashMap<>();
    differentOptions.put("customOption", "value");
    CaseInsensitiveStringMap optionsMap = new CaseInsensitiveStringMap(differentOptions);
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(optionsMap);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    // Different options should not be equal and hashCodes should differ
    assertNotEquals(scan1, scan2);
    assertNotEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsWithDifferentOriginalQueryContext() throws Exception {
    DeltaV2Scan scan1 = asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
    DeltaV2Scan scan2 = asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
    assertEquals(scan1, scan2);

    CatalogTable catalogTable =
        spark.sessionState().catalog().getTableMetadata(new TableIdentifier(tableName));
    Field queryContextField = DeltaV2Scan.class.getDeclaredField("originalQueryContext");
    queryContextField.setAccessible(true);
    queryContextField.set(scan2, DeltaV2QueryContext$.MODULE$.apply(Optional.of(catalogTable)));

    assertNotEquals(scan1, scan2);
    assertNotEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testToMicroBatchStreamFailsLikeV1OnUnsupportedProtocol(@TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "stream_unsupported_protocol";
    withTable(
        new String[] {tblName},
        () -> {
          spark.sql(
              String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tblName, path));
          spark.sql(String.format("INSERT INTO %s VALUES (1)", tblName));
          DeltaV2Table v2Table =
              new DeltaV2Table(Identifier.of(new String[] {"default"}, tblName), path);
          DeltaV2Scan scan = asDeltaV2Scan(v2Table.newScanBuilder(options).build());

          // A stream (re)start loads the latest snapshot, whose reader version Kernel rejects.
          assertFailsLikeV1OnUnsupportedProtocol(
              tempDir, () -> scan.toMicroBatchStream(path + "/_checkpoint"));
        });
  }

  @Test
  public void testToMicroBatchStreamFailsLikeV1OnFeatureMismatch(@TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "stream_feature_mismatch";
    withTable(
        new String[] {tblName},
        () -> {
          spark.sql(
              String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tblName, path));
          spark.sql(String.format("INSERT INTO %s VALUES (1)", tblName));
          DeltaV2Table v2Table =
              new DeltaV2Table(Identifier.of(new String[] {"default"}, tblName), path);
          DeltaV2Scan scan = asDeltaV2Scan(v2Table.newScanBuilder(options).build());

          // A stream (re)start loads the latest snapshot, which runs V1's feature-match check.
          assertFailsLikeV1OnFeatureMismatch(
              tempDir, () -> scan.toMicroBatchStream(path + "/_checkpoint"));
        });
  }

  @Test
  public void testToMicroBatchStreamPassesOriginalQueryContext() throws Exception {
    Map<String, String> streamingOptionsMap = new HashMap<>();
    streamingOptionsMap.put("startingVersion", "0");
    CaseInsensitiveStringMap streamingOptions = new CaseInsensitiveStringMap(streamingOptionsMap);

    // A path-backed scan carries a present query context with no catalog metadata.
    DeltaV2Scan pathScan =
        asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(streamingOptions)).build());
    assertStreamUsesOriginalQueryContext(pathScan, tablePath + "/path-checkpoint", false);

    // A catalog-backed scan must retain its original query context through the same execution seam.
    CatalogTable catalogTable =
        spark.sessionState().catalog().getTableMetadata(new TableIdentifier(tableName));
    DeltaV2Table catalogBackedTable =
        new DeltaV2Table(
            Identifier.of(new String[] {"spark_catalog", "default"}, tableName),
            catalogTable,
            Collections.emptyMap());
    DeltaV2Scan catalogScan =
        asDeltaV2Scan(
            ((DeltaV2ScanBuilder) catalogBackedTable.newScanBuilder(streamingOptions)).build());
    assertStreamUsesOriginalQueryContext(catalogScan, tablePath + "/catalog-checkpoint", true);
  }

  private static void assertStreamUsesOriginalQueryContext(
      DeltaV2Scan scan, String checkpointLocation, boolean expectCatalogTable) throws Exception {
    Field queryContextField = DeltaV2Scan.class.getDeclaredField("originalQueryContext");
    queryContextField.setAccessible(true);
    DeltaV2QueryContext expectedContext = (DeltaV2QueryContext) queryContextField.get(scan);
    assertEquals(expectCatalogTable, expectedContext.catalogTableOpt().isDefined());

    DeltaV2TableManager tableManager = spyTableManager(scan);
    DeltaV2MicroBatchStream stream =
        (DeltaV2MicroBatchStream) scan.toMicroBatchStream(checkpointLocation);
    try {
      DeltaV2Snapshot sourceSnapshot =
          assertInstanceOf(DeltaV2Snapshot.class, stream.snapshotAtSourceInit());
      DeltaV2Snapshot cachedSnapshot =
          assertInstanceOf(
              DeltaV2Snapshot.class,
              tableManager.loadSnapshotAt(sourceSnapshot.version(), expectedContext));
      assertEquals(expectedContext.catalogTableOpt(), sourceSnapshot.catalogTable());
      assertEquals(Option.empty(), cachedSnapshot.catalogTable());
      assertSame(
          DeltaV2Snapshot$.MODULE$.getKernelSnapshot(cachedSnapshot),
          DeltaV2Snapshot$.MODULE$.getKernelSnapshot(sourceSnapshot));
      // Verify table-manager calls made by the constructed stream, excluding initialization.
      clearInvocations(tableManager);
      Offset initialOffset = stream.initialOffset();
      stream.latestOffset(initialOffset, ReadLimit.allAvailable());
      ArgumentCaptor<DeltaV2QueryContext> contextCaptor =
          ArgumentCaptor.forClass(DeltaV2QueryContext.class);
      verify(tableManager, atLeastOnce()).loadLatestSnapshot(contextCaptor.capture(), anyBoolean());
      for (DeltaV2QueryContext actualContext : contextCaptor.getAllValues()) {
        assertSame(expectedContext, actualContext);
      }
      verify(tableManager, atLeastOnce())
          .getSingleCommitIterator(anyLong(), any(), same(expectedContext), anyBoolean());
    } finally {
      stream.stop();
    }
  }

  private static DeltaV2TableManager spyTableManager(DeltaV2Scan scan) throws Exception {
    Field tableManagerField = DeltaV2Scan.class.getDeclaredField("tableManager");
    tableManagerField.setAccessible(true);
    DeltaV2TableManager tableManager =
        spy((DeltaV2TableManager) ((Option<?>) tableManagerField.get(scan)).get());
    tableManagerField.set(scan, Option.apply(tableManager));
    return tableManager;
  }

  @Test
  public void testEqualsWithSameFilters() {
    // Both scans with equivalent filters created separately (not same instance)
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder1, new org.apache.spark.sql.sources.EqualTo("city", "hz"));
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());

    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder2, new org.apache.spark.sql.sources.EqualTo("city", "hz"));
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    // Same options and equivalent filters should be equal
    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsWithDifferentFilters() {
    // Scan without filters
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());

    // Scan with filters pushed
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder2, new org.apache.spark.sql.sources.EqualTo("city", "hz"));
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    // Same options but different filters should not be equal and hashCodes should differ
    assertNotEquals(scan1, scan2);
    assertNotEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsWithPushedFiltersInDifferentOrder() {
    org.apache.spark.sql.sources.Filter cityEq =
        new org.apache.spark.sql.sources.EqualTo("city", "hz");
    org.apache.spark.sql.sources.Filter dateEq =
        new org.apache.spark.sql.sources.EqualTo("date", "20180520");

    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder1, new org.apache.spark.sql.sources.Filter[] {cityEq, dateEq});
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());

    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder2, new org.apache.spark.sql.sources.Filter[] {dateEq, cityEq});
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsWithDataFiltersInDifferentOrder() throws Exception {
    // city/date are partition columns, so the test above only exercises pushedToKernelFiltersSet.
    // name and cnt are data columns (per the partitioned table schema), so per
    // ExpressionUtils.classifyFilter these filters have isDataFilter=true and flow into
    // DeltaV2Scan.dataFilters, exercising the dataFiltersSet branch of equals/hashCode.
    org.apache.spark.sql.sources.Filter nameEq =
        new org.apache.spark.sql.sources.EqualTo("name", "x");
    org.apache.spark.sql.sources.Filter cntGt =
        new org.apache.spark.sql.sources.GreaterThan("cnt", 10);

    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder1, new org.apache.spark.sql.sources.Filter[] {nameEq, cntGt});
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());

    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder2, new org.apache.spark.sql.sources.Filter[] {cntGt, nameEq});
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    // Sanity check that dataFilters is actually populated, otherwise this test would trivially
    // pass without exercising the dataFiltersSet path it's intended to cover.
    assertEquals(2, getDataFilters(scan1).length);
    assertEquals(2, getDataFilters(scan2).length);

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  // ================================================================================================
  // Tests for selected-file size estimates
  // ================================================================================================

  @Test
  public void testEstimatedSizeMatchesStatistics() throws Exception {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    long estimatedSizeFromStats = scan.estimateStatistics().sizeInBytes().getAsLong();
    long estimatedSizeFromSizeOnlyApi = scan.estimateSizeInBytes().getAsLong();

    assertEquals(estimatedSizeFromSizeOnlyApi, estimatedSizeFromStats);
  }

  @Test
  public void testUnfilteredOrdinaryStatisticsDoNotTriggerFilePlanning() throws Exception {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    int[] supplierCalls = instrumentDeltaScanSupplier(scan);

    OptionalLong sizeOnly = scan.estimateSizeInBytes();
    Statistics fullStatistics = scan.estimateStatistics();

    assertTrue(sizeOnly.isPresent(), "the snapshot checksum should contain the table size");
    assertEquals(sizeOnly, fullStatistics.sizeInBytes());
    assertEquals(0, supplierCalls[0], "unfiltered ordinary stats must not select files");
    assertFalse(getPlanned(scan), "unfiltered ordinary stats must leave planning lazy");

    scan.toBatch();

    assertEquals(1, supplierCalls[0], "physical planning should select files exactly once");
    assertTrue(getPlanned(scan), "physical planning should still plan the scan");
    assertEquals(
        5, getPartitionedFiles(scan).size(), "the unfiltered scan should select all files");
    assertEquals(sizeOnly, scan.estimateSizeInBytes());
    assertEquals(1, supplierCalls[0], "reading planned statistics must reuse the selection");
  }

  @Test
  public void testFilteredOrdinaryStatisticsPlanFilesOnce() throws Exception {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    pushFilters(builder, new org.apache.spark.sql.sources.EqualTo("city", "hz"));
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    int[] supplierCalls = instrumentDeltaScanSupplier(scan);

    OptionalLong sizeOnly = scan.estimateSizeInBytes();

    assertTrue(sizeOnly.isPresent());
    assertTrue(getPlanned(scan), "filtered ordinary stats must plan files");
    assertEquals(1, supplierCalls[0], "filtered ordinary stats should plan exactly once");
    assertEquals(2, getPartitionedFiles(scan).size(), "the pushed filter should select two files");
    assertEquals(sizeOnly, scan.estimateStatistics().sizeInBytes());
    assertEquals(1, supplierCalls[0], "repeated filtered stats must reuse file selection");
  }

  @Test
  public void testMissingChecksumFallsBackToFilePlanning(@TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_without_checksum";
    withTable(
        new String[] {tblName},
        () -> {
          withSQLConf(
              DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED().key(),
              "false",
              () -> {
                spark.sql(
                    String.format(
                        "CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tblName, path));
                spark.sql(String.format("INSERT INTO %s VALUES (1)", tblName));
              });

          Identifier id = Identifier.of(new String[] {"default"}, tblName);
          DeltaV2Table tableWithoutChecksum = new DeltaV2Table(id, path);
          DeltaV2ScanBuilder builder =
              (DeltaV2ScanBuilder) tableWithoutChecksum.newScanBuilder(options);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());
          int[] supplierCalls = instrumentDeltaScanSupplier(scan);

          OptionalLong sizeOnly = scan.estimateSizeInBytes();

          assertTrue(sizeOnly.isPresent(), "file planning should provide the missing size");
          assertTrue(getPlanned(scan), "missing checksum bytes must fall back to file planning");
          assertEquals(1, supplierCalls[0], "missing checksum bytes should plan exactly once");
          assertEquals(sizeOnly, scan.estimateStatistics().sizeInBytes());
          assertEquals(1, supplierCalls[0], "all later statistics must reuse file selection");
        });
  }

  @Test
  public void testPositiveLimitStatisticsPlanFilesOnce() throws Exception {
    DeltaV2Scan scan = buildScanWithLimit(1);
    int[] supplierCalls = instrumentDeltaScanSupplier(scan);

    OptionalLong sizeOnly = scan.estimateSizeInBytes();

    assertTrue(sizeOnly.isPresent());
    assertTrue(getPlanned(scan), "positive-limit statistics must plan files");
    assertEquals(1, supplierCalls[0], "positive-limit statistics should plan exactly once");
    assertEquals(1, getPartitionedFiles(scan).size(), "LIMIT 1 should select one file");
    assertEquals(sizeOnly, scan.estimateStatistics().sizeInBytes());
    assertEquals(1, supplierCalls[0], "repeated limit statistics must reuse file selection");
  }

  @SuppressWarnings("unchecked")
  private static int[] instrumentDeltaScanSupplier(DeltaV2Scan scan) throws Exception {
    Field supplierField = DeltaV2Scan.class.getDeclaredField("deltaScanSupplier");
    supplierField.setAccessible(true);
    Function0<DeltaScan> originalSupplier = (Function0<DeltaScan>) supplierField.get(scan);
    int[] supplierCalls = new int[] {0};
    supplierField.set(
        scan,
        (Function0<DeltaScan>)
            () -> {
              supplierCalls[0]++;
              return originalSupplier.apply();
            });
    return supplierCalls;
  }

  @Test
  public void testEstimateSizeInBytesUsesCheapFileSizePath() throws Exception {
    withSQLConf(
        "spark.sql.cbo.enabled",
        "false",
        () ->
            withSQLConf(
                "spark.sql.cbo.planStats.enabled",
                "false",
                () -> {
                  DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
                  builder.pruneColumns(new StructType().add("name", DataTypes.StringType));
                  DeltaV2Scan scan = asDeltaV2Scan(builder.build());

                  long sizeInBytes = scan.estimateSizeInBytes().getAsLong();
                  assertFalse(getPlanned(scan), "size estimation must not plan Delta files");
                  assertEquals(getTotalBytes(scan), sizeInBytes);
                  assertTrue(sizeInBytes > 0, "post-pruning size should be positive");
                  assertFalse(
                      isRowCountKnown(scan),
                      "the size-only path must not request per-file row statistics");
                }));
  }

  @Test
  public void testStatisticsRequireSparkPostPushdownFilterAdjustment() {
    DeltaV2Scan scan = asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
    assertFalse(scan.reflectsFullyPushedDownFilters());
  }

  @Test
  public void testEstimatedSizeZeroAfterFilteringOutAllFiles() throws Exception {
    // Test that filtering out all files results in zero for both sizes
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    // Apply filter that matches nothing
    scan.filter(new Predicate[] {negativeCityPredicate}); // city=zz doesn't exist

    long afterFilterTotalBytes = getTotalBytes(scan);
    long afterFilterEstimatedSize = getEstimatedSizeInBytes(scan);

    assertEquals(0, afterFilterTotalBytes, "totalBytes should be 0 after filtering out all files");
    assertEquals(
        0, afterFilterEstimatedSize, "estimatedSize should be 0 after filtering out all files");
    assertEquals(
        0,
        scan.estimateStatistics().sizeInBytes().getAsLong(),
        "Statistics sizeInBytes should be 0 after filtering out all files");
  }

  // ================================================================================================
  // Tests for equals and hashCode with runtime filters
  // ================================================================================================

  @Test
  public void testEqualsAndHashCodeWithSameRuntimeFilter() {
    // Same filter applied to both scans (same instance)
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate});
    scan2.filter(new Predicate[] {cityPredicate});

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithEquivalentRuntimeFilters() {
    // Equivalent filters (different instances)
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate});

    Predicate cityPredicateCopy =
        new Predicate(
            "=",
            new Expression[] {
              FieldReference.apply("city"), LiteralValue.apply("hz", DataTypes.StringType)
            });
    scan2.filter(new Predicate[] {cityPredicateCopy});

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithMultipleRuntimeFiltersInSameOrder() {
    // Multiple filters in same order
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate, datePredicate});
    scan2.filter(new Predicate[] {cityPredicate, datePredicate});

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithIdempotentRuntimeFilters() {
    // Filter idempotency - applying same filter once vs twice
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate});
    scan2.filter(new Predicate[] {cityPredicate});
    scan2.filter(new Predicate[] {cityPredicate}); // Apply same filter twice

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithSeparateRuntimeFilterCalls() {
    // Multiple separate filter() calls vs single call with multiple filters
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate});
    scan1.filter(new Predicate[] {datePredicate});
    scan2.filter(new Predicate[] {cityPredicate, datePredicate});

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithRuntimeFiltersInDifferentOrder() {
    // Same filters in different order (order-independent)
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate, datePredicate});
    scan2.filter(new Predicate[] {datePredicate, cityPredicate});

    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testEqualsAndHashCodeWithNonPartitionColumnRuntimeFilters() {
    // Non-partition column predicates should not affect equality
    // Only partition column predicates should be tracked
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    // cityPredicate is on partition column, dataPredicate is on non-partition column (cnt)
    scan1.filter(new Predicate[] {cityPredicate});
    scan2.filter(new Predicate[] {cityPredicate, dataPredicate});

    // They should be equal because dataPredicate doesn't produce an evaluator
    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testNotEqualsWithDifferentRuntimeFilters() {
    // Different filters
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan1.filter(new Predicate[] {cityPredicate});
    scan2.filter(new Predicate[] {datePredicate});

    assertNotEquals(scan1, scan2);
    assertNotEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testNotEqualsWithAndWithoutRuntimeFilter() {
    // One with filter, one without
    DeltaV2ScanBuilder builder1 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan1 = asDeltaV2Scan(builder1.build());
    DeltaV2ScanBuilder builder2 = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan2 = asDeltaV2Scan(builder2.build());

    scan2.filter(new Predicate[] {cityPredicate});

    assertNotEquals(scan1, scan2);
    assertNotEquals(scan1.hashCode(), scan2.hashCode());
  }

  // ================================================================================================
  // Tests for catalog statistics propagation
  // ================================================================================================

  /**
   * Helper to inject CatalogStatistics into a catalog table via alterTableStats. This is needed
   * because ANALYZE TABLE is not supported for V2 tables in the test environment.
   */
  private CatalogTable injectCatalogStats(String tblName, CatalogStatistics stats)
      throws Exception {
    TableIdentifier tableId = new TableIdentifier(tblName);
    spark.sessionState().catalog().alterTableStats(tableId, scala.Option.apply(stats));
    return spark.sessionState().catalog().getTableMetadata(tableId);
  }

  @Test
  public void testEstimateStatisticsWithCatalogStats(@TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "catalog_stats";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING, value DOUBLE) USING delta LOCATION '%s'",
            tblName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a', 1.0), (2, 'b', 2.0)", tblName));

    // Inject catalog stats with column stats for "id"
    CatalogColumnStat idColStat =
        new CatalogColumnStat(
            scala.Option.apply(scala.math.BigInt.apply(2L)), // distinctCount
            scala.Option.apply("1"), // min
            scala.Option.apply("2"), // max
            scala.Option.apply(scala.math.BigInt.apply(0L)), // nullCount
            scala.Option.apply((Object) 4L), // avgLen
            scala.Option.apply((Object) 4L), // maxLen
            scala.Option.empty(), // histogram
            CatalogColumnStat.VERSION());

    CatalogStatistics catalogStats =
        new CatalogStatistics(
            scala.math.BigInt.apply(1024L),
            scala.Option.apply(scala.math.BigInt.apply(2L)),
            buildColStatsMap(new String[] {"id"}, new CatalogColumnStat[] {idColStat}));

    CatalogTable catalogTable = injectCatalogStats(tblName, catalogStats);

    Identifier id = Identifier.of(new String[] {"default"}, tblName);
    DeltaV2Table sparkTable = new DeltaV2Table(id, catalogTable, Collections.emptyMap());

    DeltaV2ScanBuilder builder =
        (DeltaV2ScanBuilder)
            sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    Statistics stats = scan.estimateStatistics();

    // Catalog rows and columns are returned without an explicit size so Spark can derive a
    // projection-aware size from the retained output.
    assertTrue(stats.numRows().isPresent(), "numRows should be present");
    assertEquals(2L, stats.numRows().getAsLong(), "numRows should be 2");
    assertFalse(stats.sizeInBytes().isPresent(), "Spark should derive projected size");

    Map<NamedReference, ColumnStatistics> colStats = stats.columnStats();
    assertNotNull(colStats, "columnStats should not be null");
    assertFalse(colStats.isEmpty(), "columnStats should not be empty");

    ColumnStatistics idStats = colStats.get(FieldReference.apply("id"));
    assertNotNull(idStats, "id column stats should be present");
    assertTrue(idStats.nullCount().isPresent(), "id nullCount should be present");
    assertTrue(idStats.distinctCount().isPresent(), "id distinctCount should be present");
    assertTrue(idStats.min().isPresent(), "id min should be present");
    assertTrue(idStats.max().isPresent(), "id max should be present");
    assertEquals(1, idStats.min().get(), "id min should be 1");
    assertEquals(2, idStats.max().get(), "id max should be 2");
  }

  @Test
  public void testCatalogNumRowsPreferredForFullStatistics(@TempDir File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_per_file_wins";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'", tblName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tblName));

    // Inject catalog stats claiming 999 rows (distinguishable from the actual per-file count of 2)
    CatalogStatistics catalogStats =
        new CatalogStatistics(
            scala.math.BigInt.apply(1024L),
            scala.Option.apply(scala.math.BigInt.apply(999L)),
            buildColStatsMap(new String[] {}, new CatalogColumnStat[] {}));
    CatalogTable catalogTable = injectCatalogStats(tblName, catalogStats);

    Identifier id = Identifier.of(new String[] {"default"}, tblName);
    DeltaV2Table sparkTable = new DeltaV2Table(id, catalogTable, Collections.emptyMap());
    DeltaV2ScanBuilder builder =
        (DeltaV2ScanBuilder)
            sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    Statistics stats = scan.estimateStatistics();

    assertTrue(stats.numRows().isPresent(), "numRows should be present");
    assertEquals(999L, stats.numRows().getAsLong(), "numRows should come from catalog statistics");
    assertFalse(getPlanned(scan), "catalog full statistics should not plan Delta files");
  }

  @Test
  public void testEstimateStatisticsWithoutCatalogStats(@TempDir File tempDir) throws Exception {
    // Path-based table has no catalog stats
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_no_catalog";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'", tblName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a')", tblName));

    // Path-based table - no catalog table, no ANALYZE TABLE stats
    Identifier id = Identifier.of(new String[] {"default"}, tblName);
    DeltaV2Table sparkTable = new DeltaV2Table(id, path);

    DeltaV2ScanBuilder builder =
        (DeltaV2ScanBuilder)
            sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    Statistics stats = scan.estimateStatistics();

    assertFalse(
        stats.numRows().isPresent(),
        "path-based full statistics should not expose per-file row counts");
    assertTrue(stats.sizeInBytes().isPresent(), "sizeInBytes should be present");
    assertTrue(stats.sizeInBytes().getAsLong() > 0, "sizeInBytes should be positive");
  }

  @Test
  public void testEstimateStatisticsWithPartitionedTableAndCatalogStats(@TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_partitioned";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING, part INT) USING delta "
                + "PARTITIONED BY (part) LOCATION '%s'",
            tblName, path));
    spark.sql(
        String.format("INSERT INTO %s VALUES (1, 'a', 1), (2, 'b', 1), (3, 'c', 2)", tblName));

    // Inject catalog stats with column stats for both data and partition columns
    CatalogColumnStat idColStat =
        new CatalogColumnStat(
            scala.Option.apply(scala.math.BigInt.apply(3L)),
            scala.Option.apply("1"),
            scala.Option.apply("3"),
            scala.Option.apply(scala.math.BigInt.apply(0L)),
            scala.Option.empty(),
            scala.Option.empty(),
            scala.Option.empty(),
            CatalogColumnStat.VERSION());

    CatalogColumnStat partColStat =
        new CatalogColumnStat(
            scala.Option.apply(scala.math.BigInt.apply(2L)),
            scala.Option.apply("1"),
            scala.Option.apply("2"),
            scala.Option.apply(scala.math.BigInt.apply(0L)),
            scala.Option.empty(),
            scala.Option.empty(),
            scala.Option.empty(),
            CatalogColumnStat.VERSION());

    CatalogStatistics catalogStats =
        new CatalogStatistics(
            scala.math.BigInt.apply(2048L),
            scala.Option.apply(scala.math.BigInt.apply(3L)),
            buildColStatsMap(
                new String[] {"id", "part"}, new CatalogColumnStat[] {idColStat, partColStat}));

    CatalogTable catalogTable = injectCatalogStats(tblName, catalogStats);

    Identifier id = Identifier.of(new String[] {"default"}, tblName);
    DeltaV2Table sparkTable = new DeltaV2Table(id, catalogTable, Collections.emptyMap());

    DeltaV2ScanBuilder builder =
        (DeltaV2ScanBuilder)
            sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    Statistics stats = scan.estimateStatistics();

    assertTrue(stats.numRows().isPresent(), "numRows should be present");
    assertEquals(3L, stats.numRows().getAsLong(), "numRows should be 3");

    // Verify column stats include both data and partition columns
    Map<NamedReference, ColumnStatistics> colStats = stats.columnStats();
    assertNotNull(colStats.get(FieldReference.apply("id")), "id stats should be present");
    assertNotNull(colStats.get(FieldReference.apply("part")), "part stats should be present");

    ColumnStatistics partStats = colStats.get(FieldReference.apply("part"));
    assertTrue(partStats.min().isPresent(), "part min should be present");
    assertTrue(partStats.max().isPresent(), "part max should be present");
    assertEquals(1, partStats.min().get(), "part min should be 1");
    assertEquals(2, partStats.max().get(), "part max should be 2");
  }

  @Test
  public void testSizeOnlyEstimateDoesNotUseCatalogColumnStats(@TempDir File tempDir)
      throws Exception {
    // The size-only API should return the catalog size directly without consulting column stats or
    // planning Delta files.
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_avglen";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'", tblName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'bb'), (3, 'ccc')", tblName));

    // Create column stats with avgLen=5 for 'name' (STRING defaultSize is 20)
    CatalogColumnStat nameColStat =
        new CatalogColumnStat(
            scala.Option.empty(),
            scala.Option.empty(),
            scala.Option.empty(),
            scala.Option.empty(),
            scala.Option.apply((Object) 5L), // avgLen = 5 (vs STRING defaultSize 20)
            scala.Option.empty(),
            scala.Option.empty(),
            CatalogColumnStat.VERSION());

    CatalogStatistics catalogStats =
        new CatalogStatistics(
            scala.math.BigInt.apply(1024L),
            scala.Option.apply(scala.math.BigInt.apply(3L)),
            buildColStatsMap(new String[] {"name"}, new CatalogColumnStat[] {nameColStat}));

    CatalogTable catalogTable = injectCatalogStats(tblName, catalogStats);

    Identifier id = Identifier.of(new String[] {"default"}, tblName);
    DeltaV2Table sparkTable = new DeltaV2Table(id, catalogTable, Collections.emptyMap());
    DeltaV2ScanBuilder builder =
        (DeltaV2ScanBuilder)
            sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));

    // Pruning must not affect the catalog size fast path.
    StructType prunedSchema = new StructType().add("name", DataTypes.StringType);
    builder.pruneColumns(prunedSchema);

    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    assertFalse(getPlanned(scan));
    assertEquals(OptionalLong.of(1024L), scan.estimateSizeInBytes());
    assertFalse(getPlanned(scan), "catalog size lookup should not plan Delta files");

    Statistics stats = scan.estimateStatistics();
    assertFalse(stats.sizeInBytes().isPresent());
    assertEquals(OptionalLong.of(3L), stats.numRows());
    assertTrue(
        stats.columnStats().containsKey(FieldReference.apply("name")),
        "full statistics should preserve catalog column statistics");
    assertFalse(getPlanned(scan), "catalog full statistics should not plan Delta files");
  }

  @Test
  public void testEstimateStatisticsWithCatalogStats_noNumRows(@TempDir File tempDir)
      throws Exception {
    // Catalog stats with sizeInBytes but no numRows: the size-only API should use the catalog
    // size without planning files, while full statistics should use the snapshot size and leave
    // row and column statistics empty.
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_no_numrows";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'", tblName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b')", tblName));

    // Catalog stats with sizeInBytes only, no numRows
    CatalogStatistics catalogStats =
        new CatalogStatistics(
            scala.math.BigInt.apply(99999L),
            scala.Option.empty(), // no numRows
            scala.collection.immutable.Map$.MODULE$.empty());

    CatalogTable catalogTable = injectCatalogStats(tblName, catalogStats);

    Identifier id = Identifier.of(new String[] {"default"}, tblName);
    DeltaV2Table sparkTable = new DeltaV2Table(id, catalogTable, Collections.emptyMap());

    DeltaV2ScanBuilder builder =
        (DeltaV2ScanBuilder)
            sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());

    assertFalse(getPlanned(scan));
    assertEquals(
        OptionalLong.of(99999L),
        scan.estimateSizeInBytes(),
        "size-only statistics should use the catalog size");
    assertFalse(getPlanned(scan), "reading the catalog size should not plan Delta files");

    Statistics stats = scan.estimateStatistics();

    // A catalog entry without rowCount stays on the size-only branch.
    assertFalse(stats.numRows().isPresent(), "numRows should be absent without catalog rows");
    assertTrue(stats.sizeInBytes().isPresent(), "sizeInBytes should be present");
    assertTrue(stats.sizeInBytes().getAsLong() > 0, "sizeInBytes should be positive");

    assertNotEquals(
        99999L,
        stats.sizeInBytes().getAsLong(),
        "sizeInBytes should come from snapshot metadata, not catalog stats");
    assertTrue(
        stats.columnStats().isEmpty(),
        "columnStats should be empty when catalog stats have no column stats");
  }

  @SuppressWarnings({"rawtypes", "unchecked"})
  private static scala.collection.immutable.Map<String, CatalogColumnStat> buildColStatsMap(
      String[] keys, CatalogColumnStat[] values) {
    scala.collection.mutable.Builder b = scala.collection.immutable.Map$.MODULE$.newBuilder();
    for (int i = 0; i < keys.length; i++) {
      b.$plus$eq(new scala.Tuple2<>(keys[i], values[i]));
    }
    return (scala.collection.immutable.Map<String, CatalogColumnStat>) b.result();
  }

  // Limit Pushdown Tests

  @Test
  public void testLimitPushdown_descriptionIncludesLimit() {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    builder.pushLimit(10);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    assertTrue(
        scan.description().contains("PushedLimit: 10"),
        "description should include the pushed limit");
  }

  @Test
  public void testLimitPushdown_descriptionOmitsLimitWhenAbsent() {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    assertFalse(
        scan.description().contains("PushedLimit"),
        "description should not mention PushedLimit when no limit is pushed");
  }

  @Test
  public void testLimitPushdown_equalHashCodeWithSameLimit() {
    DeltaV2Scan scan1 = buildScanWithLimit(10);
    DeltaV2Scan scan2 = buildScanWithLimit(10);
    assertEquals(scan1, scan2);
    assertEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testLimitPushdown_notEqualWithDifferentLimit() {
    DeltaV2Scan scan1 = buildScanWithLimit(5);
    DeltaV2Scan scan2 = buildScanWithLimit(100);
    assertNotEquals(scan1, scan2);
    assertNotEquals(scan1.hashCode(), scan2.hashCode());
  }

  @Test
  public void testLimitPushdown_notEqualWithAndWithoutLimit() {
    DeltaV2Scan withoutLimit =
        asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
    DeltaV2Scan withLimit = buildScanWithLimit(10);
    assertNotEquals(withoutLimit, withLimit);
    assertNotEquals(withoutLimit.hashCode(), withLimit.hashCode());
  }

  @Test
  public void testLimitPushdown_noLimitPlansAllFiles() throws Exception {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    DeltaV2Scan scan = asDeltaV2Scan(builder.build());
    // The shared partitioned test table has 5 single-row files.
    assertEquals(
        5, getPartitionedFiles(scan).size(), "all files should be planned without a limit");
  }

  @Test
  public void testLimitPushdown_limit0PlansNoFiles() throws Exception {
    DeltaV2Scan scan = buildScanWithLimit(0);
    assertEquals(0, getPartitionedFiles(scan).size(), "LIMIT 0 should plan zero files");
    assertEquals(0, getTotalBytes(scan), "LIMIT 0 should read zero bytes");
    assertEquals(0, getEstimatedSizeInBytes(scan), "LIMIT 0 should estimate zero size");
  }

  @Test
  public void testLimitPushdown_prunesFilesForSmallLimit() throws Exception {
    // The partitioned test table has 5 one-row files. LIMIT 1 needs exactly one.
    DeltaV2Scan scan = buildScanWithLimit(1);
    List<PartitionedFile> files = getPartitionedFiles(scan);
    assertEquals(1, files.size(), "LIMIT 1 over single-row files should plan exactly one file");

    DeltaV2Scan unlimited =
        asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
    assertTrue(
        getTotalBytes(scan) <= getTotalBytes(unlimited),
        "planned bytes with a limit should not exceed the full-scan bytes");
  }

  @Test
  public void testLimitPushdown_getterReflectsBuilder() {
    assertEquals(Option.apply(7), buildScanWithLimit(7).getPushedLimit());
    DeltaV2Scan noLimit =
        asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
    assertEquals(Option.empty(), noLimit.getPushedLimit());
  }

  @Test
  public void testLimitPushdown_limit0ReportsZeroNumRowsNotStaleCatalog(@TempDir File tempDir)
      throws Exception {
    // The LIMIT 0 short-circuit reads no files and reports exact zero statistics instead of stale
    // table-level catalog values.
    String path = tempDir.getAbsolutePath();
    String tblName = "stats_limit0_numrows";
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'", tblName, path));
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a'), (2, 'b'), (3, 'c')", tblName));

    // Catalog stats claim 999 rows - distinguishable from the correct LIMIT 0 answer of 0.
    CatalogStatistics catalogStats =
        new CatalogStatistics(
            scala.math.BigInt.apply(1024L),
            scala.Option.apply(scala.math.BigInt.apply(999L)),
            buildColStatsMap(new String[] {}, new CatalogColumnStat[] {}));
    CatalogTable catalogTable = injectCatalogStats(tblName, catalogStats);

    withSQLConf(
        "spark.sql.cbo.enabled",
        "true",
        () -> {
          Identifier id = Identifier.of(new String[] {"default"}, tblName);
          DeltaV2Table sparkTable = new DeltaV2Table(id, catalogTable, Collections.emptyMap());
          DeltaV2ScanBuilder builder =
              (DeltaV2ScanBuilder)
                  sparkTable.newScanBuilder(new CaseInsensitiveStringMap(new HashMap<>()));
          builder.pushLimit(0);
          DeltaV2Scan scan = asDeltaV2Scan(builder.build());

          assertFalse(getPlanned(scan), "LIMIT 0 statistics should not plan Delta files");
          Statistics stats = scan.estimateStatistics();
          assertTrue(stats.numRows().isPresent(), "numRows should be present under CBO");
          assertEquals(
              0L,
              stats.numRows().getAsLong(),
              "LIMIT 0 must report 0 rows, not the stale catalog count (999)");
          assertEquals(
              0L,
              getTotalBytesWithoutPlanning(scan),
              "LIMIT 0 should read zero bytes even with catalog stats");
          assertFalse(getPlanned(scan), "LIMIT 0 statistics should remain on the fast path");
        });
  }

  @Test
  public void testLimitPushdown_numRowsRemainsInternalUnderPlanStats() throws Exception {
    // Delta retains aggregate row counts for its internal scan statistics, but the
    // generic SupportsReportStatistics handoff intentionally exposes only scan-local size when
    // catalog row statistics are absent.
    withSQLConf(
        "spark.sql.cbo.planStats.enabled",
        "true",
        () -> {
          // Without a limit, retaining numRecords does not populate an aggregate row count.
          DeltaV2Scan noLimit =
              asDeltaV2Scan(((DeltaV2ScanBuilder) table.newScanBuilder(options)).build());
          assertFalse(isRowCountKnown(noLimit), "missing aggregate row count should stay unknown");
          assertFalse(noLimit.estimateStatistics().numRows().isPresent());

          // With a pushed limit, the per-file counts are gone but the aggregate still reports the
          // rows the limited scan will read.
          DeltaV2Scan withLimit = buildScanWithLimit(3);
          assertTrue(
              isRowCountKnown(withLimit),
              "row count must stay known for a pushed limit (DeltaScan aggregate)");
          assertEquals(3L, getTotalRows(withLimit));
          assertFalse(
              withLimit.estimateStatistics().numRows().isPresent(),
              "generic relation statistics must not expose the internal limited row count");
        });
  }

  @Test
  public void testLimitPushdown_numRowsEmptyWhenPlanStatsDisabled() throws Exception {
    // Scan metadata preserves the aggregate independently of CBO/planStats. The generic
    // optimizer statistics still do not expose it as numRows for a path-based table.
    withSQLConf(
        "spark.sql.cbo.enabled",
        "false",
        () -> {
          withSQLConf(
              "spark.sql.cbo.planStats.enabled",
              "false",
              () -> {
                DeltaV2Scan scan = buildScanWithLimit(3);
                assertTrue(
                    isRowCountKnown(scan),
                    "scan metadata should retain the row count collected by limit selection");
                assertEquals(3L, getTotalRows(scan));
                assertFalse(
                    scan.estimateStatistics().numRows().isPresent(),
                    "numRows must be empty when CBO and planStats are both disabled");
              });
        });
  }

  @Test
  public void testLimitPushdown_numRowsInvalidatedByRuntimeFiltering() throws Exception {
    // An aggregate row count describes the pre-prune file set. Runtime partition filtering has no
    // per-file breakdown to re-derive from, so the count must become unknown rather than overstate
    // what the pruned scan reads. (Without a limit the per-file counts survive pruning -- see
    // testNumRowsAfterRuntimeFiltering.)
    withSQLConf(
        "spark.sql.cbo.planStats.enabled",
        "true",
        () -> {
          DeltaV2Scan scan = buildScanWithLimit(3);
          assertTrue(isRowCountKnown(scan), "precondition: count known before runtime filtering");

          scan.filter(new Predicate[] {cityPredicate}); // city=hz prunes files

          assertFalse(
              scan.estimateStatistics().numRows().isPresent(),
              "an aggregate-derived count must not survive runtime file pruning");
        });
  }

  @Test
  public void testLimitPushdown_missingNumRecordsPlansAllFiles(@TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String tblName = "limit_missing_numrecords";
    try {
      spark.sql(String.format("CREATE TABLE %s (id INT) USING delta LOCATION '%s'", tblName, path));
      withSQLConf(
          "spark.databricks.delta.stats.collect",
          "false",
          () -> {
            // Separate appends create two files, neither with numRecords in its AddFile action.
            spark.sql(String.format("INSERT INTO %s VALUES (1)", tblName));
            spark.sql(String.format("INSERT INTO %s VALUES (2)", tblName));
          });

      DeltaV2Table tableWithoutStats =
          new DeltaV2Table(
              Identifier.of(new String[] {"spark_catalog", "default"}, tblName), path, options);
      DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) tableWithoutStats.newScanBuilder(options);
      assertTrue(builder.pushLimit(1));
      DeltaV2Scan scan = asDeltaV2Scan(builder.build());

      assertEquals(
          2,
          getPartitionedFiles(scan).size(),
          "Files without numRecords must not count toward the limit; all must be planned");
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + tblName);
    }
  }

  private DeltaV2Scan buildScanWithLimit(int limit) {
    DeltaV2ScanBuilder builder = (DeltaV2ScanBuilder) table.newScanBuilder(options);
    builder.pushLimit(limit);
    return asDeltaV2Scan(builder.build());
  }
}
