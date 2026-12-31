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
package org.apache.spark.sql.delta.v2.read;

import static org.junit.jupiter.api.Assertions.*;

import io.delta.storage.HDFSLogStore;
import java.io.File;
import java.io.IOException;
import java.nio.file.Files;
import java.time.ZoneId;
import java.util.*;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.spark.sql.AnalysisException;
import org.apache.spark.sql.SparkSession;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.apache.spark.sql.delta.DeltaIllegalStateException;
import org.apache.spark.sql.delta.DeltaLog;
import org.apache.spark.sql.delta.DeltaOptions;
import org.apache.spark.sql.delta.DeltaRuntimeException;
import org.apache.spark.sql.delta.DeltaSingleCommit;
import org.apache.spark.sql.delta.DeltaUnsupportedTableFeatureException;
import org.apache.spark.sql.delta.DomainMetadataTableFeature$;
import org.apache.spark.sql.delta.InvalidProtocolVersionException;
import org.apache.spark.sql.delta.Snapshot;
import org.apache.spark.sql.delta.actions.Action;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.CommitInfo;
import org.apache.spark.sql.delta.actions.Protocol;
import org.apache.spark.sql.delta.actions.Protocol$;
import org.apache.spark.sql.delta.commands.cdc.CDCReader;
import org.apache.spark.sql.delta.sources.DeltaSource;
import org.apache.spark.sql.delta.sources.DeltaSourceMetadataEvolutionSupport$;
import org.apache.spark.sql.delta.sources.DeltaSourceOffset;
import org.apache.spark.sql.delta.sources.DeltaSourceOffset$;
import org.apache.spark.sql.delta.sources.IndexedFile;
import org.apache.spark.sql.delta.sources.PersistedMetadata;
import org.apache.spark.sql.delta.storage.ClosableIterator;
import org.apache.spark.sql.delta.storage.ClosableIterator.IteratorCloseOps;
import org.apache.spark.sql.delta.storage.LogStore;
import org.apache.spark.sql.delta.storage.LogStoreAdaptor;
import org.apache.spark.sql.delta.v2.DeltaV2TestBase;
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext$;
import org.apache.spark.sql.delta.v2.snapshot.PathBasedSnapshotManager;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManager;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManagerCache$;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManagerImpl;
import org.apache.spark.sql.delta.v2.utils.PartitionUtils;
import org.apache.spark.sql.delta.v2.utils.PartitionValueCaster;
import org.apache.spark.sql.delta.v2.utils.ScalaUtils;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import scala.Option;
import scala.Tuple2;
import scala.Tuple3;
import scala.collection.Iterator;
import scala.collection.JavaConverters;
import scala.collection.immutable.Map$;
import scala.collection.immutable.Seq;

/** Tests for DeltaV2MicroBatchStream CDC (Change Data Capture) support and DSv1/DSv2 parity. */
class DeltaV2MicroBatchStreamCDCTest extends DeltaV2TestBase {

  // TODO(cdf3): Add test for CDF enabled in initial snapshot but disabled in a later commit.

  @Test
  public void testValidateCDFEnabled_throwsWhenNotEnabled(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_not_enabled_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1')", tableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    AnalysisException exception =
        assertThrows(
            AnalysisException.class,
            () -> {
              try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
                  flattenCDCFiles(
                      stream.getFileChangesWithRateLimitForCDC(
                          /* fromVersion= */ 0L,
                          /* fromIndex= */ DeltaSourceOffset.BASE_INDEX(),
                          /* isInitialSnapshot= */ false,
                          /* limits= */ Optional.empty(),
                          /* endOffset= */ Optional.empty()))) {
                while (iter.hasNext()) iter.next();
              }
            });
    assertEquals(
        "DELTA_MISSING_CHANGE_DATA",
        exception.getErrorClass(),
        "Expected DELTA_MISSING_CHANGE_DATA error class");
  }

  @Test
  public void testValidateCDFEnabled_passesWhenEnabledAtStartVersionEqualToInit(
      @TempDir File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdf_init_version_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')", tableName);
    sql("INSERT INTO %s VALUES (1, 'User1')", tableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    long initVersion = snapshotManager.loadLatestSnapshot().version();
    assertDoesNotThrow(() -> stream.validateCDFEnabledOnTable(initVersion));
  }

  @Test
  public void testValidateCDFEnabled_throwsWhenCDFOffAtStartVersionButOnAtInit(
      @TempDir File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdf_off_at_start_" + System.nanoTime();
    // v0: CREATE (CDF off). v1: INSERT (CDF still off). v2: ALTER enable CDF. v3: INSERT.
    createEmptyTestTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1')", tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')", tableName);
    sql("INSERT INTO %s VALUES (2, 'User2')", tableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    // Init snapshot has CDF=on (v3), but startVersion=0 had CDF=off. The check must use the
    // metadata at startVersion, not at source-init time.
    AnalysisException exception =
        assertThrows(AnalysisException.class, () -> stream.validateCDFEnabledOnTable(0L));
    assertEquals("DELTA_MISSING_CHANGE_DATA", exception.getErrorClass());
  }

  @Test
  public void testValidateCDFEnabled_swallowsForUnmaterializedStartVersion(@TempDir File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdf_future_version_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')", tableName);
    sql("INSERT INTO %s VALUES (1, 'User1')", tableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    long latestVersion = snapshotManager.loadLatestSnapshot().version();

    // startingVersion=latest resolves to latest+1, which is not materialized. The KernelException
    // is swallowed and the validator returns without throwing.
    assertDoesNotThrow(() -> stream.validateCDFEnabledOnTable(latestVersion + 1));
  }

  @Test
  public void testValidateCDFEnabled_passesWhenOnlyLegacyPropertyIsSet(@TempDir File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdf_legacy_property_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataCapture' = 'true')", tableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    // V1 reads the legacy delta.enableChangeDataCapture key when delta.enableChangeDataFeed is
    // not set.
    Snapshot latestSnapshot = snapshotManager.loadLatestSnapshot();
    assertFalse(latestSnapshot.metadata().configuration().contains("delta.enableChangeDataFeed"));
    long latestVersion = latestSnapshot.version();
    assertDoesNotThrow(() -> stream.validateCDFEnabledOnTable(latestVersion));
  }

  @Test
  public void testValidateCDFEnabled_throwsOnMalformedProperty(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdf_malformed_property_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')", tableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    long alterVersion = snapshotManager.loadLatestSnapshot().version();
    // Delta Spark rejects a malformed value at write time, so write the commit directly.
    writeCommitWithCDFProperty(tablePath, alterVersion, "yes");
    long malformedVersion = alterVersion + 1;
    // Like V1, loading the snapshot parses the property for the table-feature check.
    IllegalArgumentException loadException =
        assertThrows(
            IllegalArgumentException.class, () -> snapshotManager.loadSnapshotAt(malformedVersion));
    assertTrue(loadException.getMessage().contains("yes"), loadException.getMessage());

    // Like V1, a value that is not a boolean fails instead of reading as "CDF disabled", both in
    // the start version check and in the check of each commit's metadata action.
    IllegalArgumentException startVersionException =
        assertThrows(
            IllegalArgumentException.class,
            () -> stream.validateCDFEnabledOnTable(malformedVersion));
    assertTrue(
        startVersionException.getMessage().contains("yes"), startVersionException.getMessage());
    DeltaSingleCommit commit = getCommit(tablePath, malformedVersion);
    IllegalArgumentException commitException =
        assertThrows(
            IllegalArgumentException.class,
            () -> {
              try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
                  flattenCDCFiles(
                      stream.processCommitToIndexedFilesForCDC(
                          commit,
                          /* startVersion= */ malformedVersion,
                          /* limits= */ Optional.empty(),
                          /* endOffsetOpt= */ Optional.empty(),
                          /* lastProcessedVersion= */ malformedVersion,
                          /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
                collectAll(iter);
              }
            });
    assertTrue(commitException.getMessage().contains("yes"), commitException.getMessage());
  }

  @Test
  public void testValidateCDFEnabled_throwsOnMalformedPropertyOnLegacyProtocol(
      @TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    // Write version 0 directly: CREATE TABLE can add default table features, which would give
    // the table a table-features protocol instead of the legacy (1,4) protocol this test needs.
    java.nio.file.Path logDir = tempDir.toPath().resolve("_delta_log");
    java.nio.file.Files.createDirectories(logDir);
    java.nio.file.Files.writeString(
        logDir.resolve(String.format("%020d.json", 0L)),
        "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":4}}\n"
            + "{\"metaData\":{\"id\":\""
            + java.util.UUID.randomUUID()
            + "\","
            + "\"format\":{\"provider\":\"parquet\",\"options\":{}},"
            + "\"schemaString\":\"{\\\"type\\\":\\\"struct\\\",\\\"fields\\\":[{\\\"name\\\":"
            + "\\\"id\\\",\\\"type\\\":\\\"integer\\\",\\\"nullable\\\":true,"
            + "\\\"metadata\\\":{}}]}\",\"partitionColumns\":[],"
            + "\"configuration\":{\"delta.enableChangeDataFeed\":\"true\"},"
            + "\"createdTime\":1}}\n");

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    long alterVersion = snapshotManager.loadLatestSnapshot().version();
    writeCommitWithCDFProperty(tablePath, alterVersion, "yes");
    long malformedVersion = alterVersion + 1;
    // On a legacy protocol the feature-match check returns early, so the snapshot loads and the
    // start version check reaches CDCReader.isCDCEnabledOnTable.
    assertDoesNotThrow(() -> snapshotManager.loadSnapshotAt(malformedVersion));
    IllegalArgumentException startVersionException =
        assertThrows(
            IllegalArgumentException.class,
            () -> stream.validateCDFEnabledOnTable(malformedVersion));
    assertTrue(
        startVersionException.getMessage().contains("yes"), startVersionException.getMessage());
  }

  /**
   * Copies the commit at {@code version} to {@code version + 1}, with {@code
   * delta.enableChangeDataFeed} set to {@code value}. The copied commit must contain the metadata
   * action that set the property.
   */
  private static void writeCommitWithCDFProperty(String tablePath, long version, String value)
      throws Exception {
    java.nio.file.Path logDir = java.nio.file.Paths.get(tablePath, "_delta_log");
    String commit =
        java.nio.file.Files.readString(logDir.resolve(String.format("%020d.json", version)));
    String property = "\"delta.enableChangeDataFeed\":\"true\"";
    assertTrue(commit.contains(property), commit);
    String newCommit =
        commit
            .replace(property, "\"delta.enableChangeDataFeed\":\"" + value + "\"")
            // Keep in-commit timestamps increasing, in case they are enabled.
            .replaceAll(
                "\"inCommitTimestamp\":\\d+",
                "\"inCommitTimestamp\":" + (System.currentTimeMillis() + 1000));
    java.nio.file.Files.writeString(
        logDir.resolve(String.format("%020d.json", version + 1)), newCommit);
  }

  private static final DeltaV2MicroBatchStreamTest.ScenarioSetup CDC_TWO_INSERT_SETUP =
      (tableName, tempDir) -> {
        sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
        sql("INSERT INTO %s VALUES (3, 'User3')", tableName);
      };

  static Stream<Arguments> cdcFileChangesParameters() {
    Optional<Integer> noMaxFiles = Optional.empty();
    Optional<Long> noMaxBytes = Optional.empty();

    return Stream.of(
        // Initial snapshot path (snapshot files + delta logs)
        Arguments.of(
            "Initial snapshot (all inserts)",
            CDC_TWO_INSERT_SETUP,
            /* isInitialSnapshot= */ true,
            noMaxFiles,
            noMaxBytes),
        Arguments.of(
            "Empty table (no data files)",
            (DeltaV2MicroBatchStreamTest.ScenarioSetup) (t, d) -> {},
            /* isInitialSnapshot= */ true,
            noMaxFiles,
            noMaxBytes),
        Arguments.of(
            "Multiple inserts (5 versions)",
            (DeltaV2MicroBatchStreamTest.ScenarioSetup)
                (t, d) -> {
                  for (int i = 1; i <= 5; i++) {
                    sql("INSERT INTO %s VALUES (%d, 'V%d')", t, i, i);
                  }
                },
            /* isInitialSnapshot= */ true,
            noMaxFiles,
            noMaxBytes),
        Arguments.of(
            "Rate limited (maxFiles=1)",
            CDC_TWO_INSERT_SETUP,
            /* isInitialSnapshot= */ true,
            Optional.of(1),
            noMaxBytes),
        Arguments.of(
            "Rate limited (maxBytes=1)",
            CDC_TWO_INSERT_SETUP,
            /* isInitialSnapshot= */ true,
            noMaxFiles,
            Optional.of(1L)),
        // Delta log path only (isInitialSnapshot=false, exercises filterDeltaLogsForCDC directly)
        Arguments.of(
            "Delta log (two inserts)",
            CDC_TWO_INSERT_SETUP,
            /* isInitialSnapshot= */ false,
            noMaxFiles,
            noMaxBytes),
        Arguments.of(
            "Delta log rate limited (maxFiles=1)",
            CDC_TWO_INSERT_SETUP,
            /* isInitialSnapshot= */ false,
            Optional.of(1),
            noMaxBytes),
        Arguments.of(
            "Delta log rate limited (maxBytes=1)",
            CDC_TWO_INSERT_SETUP,
            /* isInitialSnapshot= */ false,
            noMaxFiles,
            Optional.of(1L)));
  }

  @ParameterizedTest(name = "{0}")
  @MethodSource("cdcFileChangesParameters")
  public void testGetFileChangesForCDC(
      String testDescription,
      DeltaV2MicroBatchStreamTest.ScenarioSetup setup,
      boolean isInitialSnapshot,
      Optional<Integer> maxFiles,
      Optional<Long> maxBytes,
      @TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName =
        "test_cdc_compare_" + (testDescription.hashCode() & 0x7fffffff) + "_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true', "
            + "'delta.enableInCommitTimestamps' = 'true')",
        tableName);
    setup.setup(tableName, tempDir);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    long latestVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();
    // For non-initial-snapshot, start from v2 (v0=CREATE, v1=ALTER CDF, v2+=INSERTs)
    long fromVersion = isInitialSnapshot ? latestVersion : 2;

    // DSv1: consume each group's files before advancing its shared admission budget.
    scala.collection.immutable.Map<String, String> cdcOptionsMap =
        Map$.MODULE$.<String, String>empty().updated("readChangeFeed", "true");
    DeltaOptions cdcOptions = new DeltaOptions(cdcOptionsMap, spark.sessionState().conf());
    DeltaSource deltaSource = createDeltaSource(deltaLog, tablePath, cdcOptions);
    List<IndexedFile> dsv1Files = new ArrayList<>();
    Map<Long, Option<CommitInfo>> dsv1CommitInfos = new LinkedHashMap<>();
    try {
      Iterator<Tuple3<Object, Iterator<IndexedFile>, Option<CommitInfo>>> groups =
          deltaSource.getFileChangesForCDC(
              fromVersion,
              DeltaSourceOffset.BASE_INDEX(),
              isInitialSnapshot,
              ScalaUtils.toScalaOption(createAdmissionLimits(maxFiles, maxBytes)),
              Option.empty(),
              /* verifyMetadataAction= */ true);
      while (groups.hasNext()) {
        Tuple3<Object, Iterator<IndexedFile>, Option<CommitInfo>> group = groups.next();
        dsv1CommitInfos.put((long) group._1(), group._3());
        Iterator<IndexedFile> files = group._2();
        while (files.hasNext()) dsv1Files.add(files.next());
      }
    } finally {
      deltaSource.stop();
    }

    // DSv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Files = new ArrayList<>();
    try (ClosableIterator<
            Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>>>
        groups =
            stream.getFileChangesWithRateLimitForCDC(
                fromVersion,
                DeltaSourceOffset.BASE_INDEX(),
                isInitialSnapshot,
                createAdmissionLimits(maxFiles, maxBytes),
                Optional.empty())) {
      long previous = fromVersion - 1;
      while (groups.hasNext()) {
        Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>> group =
            groups.next();
        long version = (long) group._1();
        assertTrue(version > previous);
        assertEquals(dsv1CommitInfos.get(version), group._3(), "CommitInfo at v" + version);
        assertTrue(group._3().isDefined());
        assertTrue(group._3().get().inCommitTimestamp().isDefined());
        if (isInitialSnapshot && version == fromVersion) {
          CommitInfo info = group._3().get();
          assertEquals(-1L, info.version().get());
          assertNull(info.timestamp());
          assertNull(info.operation());
        }
        Iterator<Tuple2<IndexedFile, CDCDataFile>> files = group._2();
        while (files.hasNext()) {
          Tuple2<IndexedFile, CDCDataFile> entry = files.next();
          assertEquals(version, entry._1().version());
          dsv2Files.add(entry);
        }
        previous = version;
      }
    }

    if (isInitialSnapshot) {
      assertCDCFileChangesMatch(dsv1Files, dsv2Files);
    } else {
      compareFileChanges(dsv1Files, dsv2Files);
    }
  }

  private DeltaV2MicroBatchStream createStreamWithOneThenTwoFiles(File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_partial_group_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (2, 'before')", tableName); // v2: one file
    // v3: two files in a single commit.
    spark
        .range(2)
        .selectExpr("CAST(id AS INT) AS id", "'row' AS name")
        .coalesce(1)
        .write()
        .format("delta")
        .mode("append")
        .option("maxRecordsPerFile", 1)
        .save(tablePath);
    return createStream(tablePath);
  }

  @Test
  void testGetFileChangesForCDC_snapshotSharesFileLimitWithLog(@TempDir File tempDir)
      throws Exception {
    DeltaV2MicroBatchStream stream = createStreamWithOneThenTwoFiles(tempDir);
    try {
      Map<Long, List<Tuple2<IndexedFile, CDCDataFile>>> groups =
          collectCDCFilesByVersion(
              stream.getFileChangesWithRateLimitForCDC(
                  2L,
                  DeltaSourceOffset.BASE_INDEX(),
                  /* isInitialSnapshot= */ true,
                  createAdmissionLimits(Optional.of(2), Optional.empty()),
                  Optional.empty()));
      assertEquals(List.of(2L, 3L), new ArrayList<>(groups.keySet()));
      assertEquals(1L, groups.get(2L).stream().filter(file -> file._1().hasFileAction()).count());
      // The snapshot spent one slot, so v3 cannot admit its second file or emit END_INDEX.
      assertEquals(
          List.of(DeltaSourceOffset.BASE_INDEX(), 0L),
          groups.get(3L).stream().map(file -> file._1().index()).collect(Collectors.toList()));
      assertTrue(groups.get(3L).get(1)._1().hasFileAction());
    } finally {
      stream.stop();
    }
  }

  @Test
  void testGetFileChangesForCDC_partialEndGroup(@TempDir File tempDir) throws Exception {
    DeltaV2MicroBatchStream stream = createStreamWithOneThenTwoFiles(tempDir);
    DeltaSourceOffset endOffset = DeltaSourceOffset$.MODULE$.apply("test-reservoir", 3L, 0L, false);
    try {
      Map<Long, List<Tuple2<IndexedFile, CDCDataFile>>> groups =
          collectCDCFilesByVersion(
              stream.getFileChangesWithRateLimitForCDC(
                  2L,
                  DeltaSourceOffset.BASE_INDEX(),
                  false,
                  Optional.empty(),
                  Optional.of(endOffset)));
      assertEquals(List.of(2L, 3L), new ArrayList<>(groups.keySet()));
      assertEquals(
          DeltaSourceOffset.END_INDEX(),
          groups.get(2L).get(groups.get(2L).size() - 1)._1().index());
      assertEquals(
          List.of(DeltaSourceOffset.BASE_INDEX(), 0L),
          groups.get(3L).stream().map(file -> file._1().index()).collect(Collectors.toList()));
      assertTrue(groups.get(3L).get(1)._1().hasFileAction());
    } finally {
      stream.stop();
    }
  }

  /**
   * Tests that version-level takeWhile stops processing commits once rate limit capacity is
   * exhausted. With maxFiles=1 and two commits, only the first commit's files should be returned.
   */
  @Test
  public void testGetFileChangesForCDC_versionLevelTakeWhile(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_takewhile_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'V1')", tableName);
    sql("INSERT INTO %s VALUES (2, 'V2')", tableName);
    // v0=CREATE, v1=ALTER CDF, v2=INSERT, v3=INSERT

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    deltaLog.update(false, Option.empty(), Option.empty());

    // Unlimited: DSv1/DSv2 parity, should see data files from both commits (v2 and v3)
    List<IndexedFile> dsv1Unlimited =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Unlimited =
        getDsv2FileChanges(
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.empty());
    compareFileChanges(dsv1Unlimited, dsv2Unlimited);

    Set<Long> unlimitedVersions = new HashSet<>();
    for (Tuple2<IndexedFile, CDCDataFile> f : dsv2Unlimited) {
      if (f._1().hasFileAction()) unlimitedVersions.add(f._1().version());
    }
    assertTrue(
        unlimitedVersions.size() >= 2,
        "Expected data files from at least 2 versions, got: " + unlimitedVersions);

    // Rate-limited (maxFiles=1): takeWhile(hasCapacity) should stop after first commit
    List<IndexedFile> dsv1Limited =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.of(1),
            /* maxBytes= */ Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Limited =
        getDsv2FileChanges(
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.of(1),
            /* maxBytes= */ Optional.empty());
    compareFileChanges(dsv1Limited, dsv2Limited);

    Set<Long> limitedVersions = new HashSet<>();
    for (Tuple2<IndexedFile, CDCDataFile> f : dsv2Limited) {
      if (f._1().hasFileAction()) limitedVersions.add(f._1().version());
    }
    assertEquals(
        1,
        limitedVersions.size(),
        "With maxFiles=1, version-level takeWhile should stop after first commit. "
            + "Got versions: "
            + limitedVersions);
  }

  /**
   * Tests that partial admission on a CDC commit doesn't skip files. Without the conditional END
   * sentinel fix, the END sentinel after partial admission would advance the offset past the
   * remaining files.
   */
  @Test
  public void testGetFileChangesForCDC_partialCommitAdmission(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_partial_admit_" + System.nanoTime();
    // Partition by name so each distinct value produces a separate file in one commit.
    createEmptyPartitionedTestTable(tablePath, tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')", tableName);
    sql("INSERT INTO %s VALUES (1, 'A'), (2, 'B')", tableName);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    long latestVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();
    long insertVersion = latestVersion;

    // Read all files without rate limit for reference
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2All =
        getDsv2FileChanges(
            tablePath,
            insertVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.empty());
    long totalDataFiles = dsv2All.stream().filter(f -> f._2() != null).count();
    assertTrue(totalDataFiles > 1, "Partitioned insert should produce multiple files");

    // Read with maxFiles=1: should get partial results
    List<IndexedFile> dsv1Call1 =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            insertVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.of(1),
            /* maxBytes= */ Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Call1 =
        getDsv2FileChanges(
            tablePath,
            insertVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.of(1),
            /* maxBytes= */ Optional.empty());
    compareFileChanges(dsv1Call1, dsv2Call1);

    // Verify no END sentinel in partial result
    boolean dsv2HasEnd =
        dsv2Call1.stream()
            .anyMatch(f -> f._1().index() == DeltaSourceOffset.END_INDEX() && f._2() == null);
    assertFalse(dsv2HasEnd, "Partial admission should not produce END sentinel");
  }

  /**
   * Tests that a batch-rejected explicit CDC commit exhausts the admission budget, preventing
   * subsequent commits from being admitted. AdmissionLimits.admit(Seq) consumes the budget even on
   * reject, so the version-level takeWhile(hasCapacity) stops the iteration.
   */
  @Test
  public void testGetFileChangesForCDC_batchRejectExhaustsBudget(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_batch_reject_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'A')", tableName); // v2
    sql("DELETE FROM %s WHERE id = 1", tableName); // v3: explicit CDC
    sql("INSERT INTO %s VALUES (2, 'B')", tableName); // v4

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    deltaLog.update(false, Option.empty(), Option.empty());

    // Probe file sizes to craft a byte budget that admits v2 but rejects v3's batch.
    List<Tuple2<IndexedFile, CDCDataFile>> probeFiles =
        getDsv2FileChanges(
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.empty());

    long v2Size = 0;
    long v3BatchSize = 0;
    for (Tuple2<IndexedFile, CDCDataFile> f : probeFiles) {
      if (f._1().version() == 2 && f._1().hasFileAction()) v2Size += f._1().getFileSize();
      if (f._1().version() == 3 && f._1().hasFileAction()) v3BatchSize += f._1().getFileSize();
    }
    assertTrue(v3BatchSize > 0, "DELETE should produce data files");

    // Budget enough for v2 but 1 byte short for v3's batch.
    long maxBytes = v2Size + v3BatchSize - 1;

    List<IndexedFile> dsv1Files =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.of(maxBytes));
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Files =
        getDsv2FileChanges(
            tablePath,
            /* fromVersion= */ 2L,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.of(maxBytes));
    compareFileChanges(dsv1Files, dsv2Files);

    long v2DataFiles =
        dsv2Files.stream().filter(f -> f._1().version() == 2 && f._1().hasFileAction()).count();
    assertTrue(v2DataFiles > 0, "Version 2 should be admitted");

    long v3DataFiles =
        dsv2Files.stream().filter(f -> f._1().version() == 3 && f._1().hasFileAction()).count();
    assertEquals(0, v3DataFiles, "Version 3 should be batch-rejected");

    long v4DataFiles =
        dsv2Files.stream().filter(f -> f._1().version() == 4 && f._1().hasFileAction()).count();
    assertEquals(0, v4DataFiles, "Version 4 should not be admitted after batch-reject");
  }

  @ParameterizedTest
  @MethodSource("cdcPartitionValues")
  public void testCDCPartitionValuesAfterCommitReaderCloses(
      boolean explicitCDC,
      String partitionJson,
      Map<String, String> expected,
      @TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String partitionDefinition = expected.isEmpty() ? "" : ", p STRING";
    String partitionClause = expected.isEmpty() ? "" : "PARTITIONED BY (p)";
    sql(
        "CREATE TABLE delta.`%s` (id INT%s) USING DELTA %s "
            + "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')",
        tablePath, partitionDefinition, partitionClause);
    String actions =
        explicitCDC
            ? createTestCDCFile("_change_data/cdc.parquet", 10L, expected).json()
            : "{\"add\":{\"path\":\"added.parquet\",\"partitionValues\":"
                + partitionJson
                + ",\"size\":10,\"modificationTime\":1,\"dataChange\":true}}\n"
                + "{\"remove\":{\"path\":\"removed.parquet\",\"partitionValues\":"
                + partitionJson
                + ",\"size\":10,\"extendedFileMetadata\":true,\"dataChange\":true}}";
    Files.writeString(tempDir.toPath().resolve("_delta_log/00000000000000000001.json"), actions);

    Configuration hadoopConf = new Configuration();
    TrackingCDCLogStore store = new TrackingCDCLogStore(hadoopConf);
    // Substitute only the I/O boundary; use the real table manager and CDC stream.
    DeltaV2TableManager tableManager =
        new DeltaV2TableManagerImpl(
            new Path(tablePath),
            ScalaUtils.toScalaMap(Collections.<String, String>emptyMap()),
            Option.empty()) {
          @Override
          public LogStore createLogStore(SparkSession session) {
            return store;
          }
        };
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, tableManager.kernelContext());
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(
            snapshotManager, hadoopConf, emptyDeltaOptions(), tableManager);
    stream.validateCDFEnabledOnTable(1L);
    DeltaSourceOffset endOffset =
        DeltaSourceOffset$.MODULE$.apply(
            snapshotManager.loadLatestSnapshot().metadata().id(),
            1L,
            DeltaSourceOffset.END_INDEX(),
            false);
    store.opens = 0;
    store.closes = 0;
    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.getFileChangesWithRateLimitForCDC(
                1L,
                DeltaSourceOffset.BASE_INDEX(),
                false,
                Optional.empty(),
                Optional.of(endOffset)))) {
      files = collectAll(iter);
    }

    // The JVM Kernel action reader bypasses LogStore. Reading the commit through V1 must use it.
    assertTrue(store.opens > 0, "CDC commit actions must be read through LogStore");
    assertEquals(store.opens, store.closes, "Commit readers must close before files are consumed");
    List<CDCDataFile> dataFiles =
        files.stream().map(Tuple2::_2).filter(Objects::nonNull).collect(Collectors.toList());
    assertEquals(explicitCDC ? 1 : 2, dataFiles.size());
    PartitionValueCaster caster =
        new PartitionValueCaster(
            snapshotManager.loadLatestSnapshot().metadata().partitionSchema(), ZoneId.of("UTC"));
    for (CDCDataFile file : dataFiles) {
      InternalRow partitionRow =
          PartitionUtils.buildCDCPartitionedFile(file, 1L, caster, tablePath).partitionValues();
      assertEquals(expected.size(), partitionRow.numFields());
      if (!expected.isEmpty()) {
        assertEquals(
            expected.get("p"),
            partitionRow.isNullAt(0) ? null : partitionRow.getUTF8String(0).toString());
      }
      assertEquals(explicitCDC, file.isAddCDCFile());
    }
  }

  @Test
  public void testProcessCommit_inferredInsert(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_insert_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);

    long commitVersion = 2;
    DeltaV2MicroBatchStream stream = createStream(tablePath);
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);

    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                /* endOffsetOpt= */ Optional.empty(),
                /* lastProcessedVersion= */ commitVersion,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    // BEGIN sentinel is filtered (at start boundary). Only data files + END remain.
    assertTrue(files.size() >= 2, "Expected at least data + END, got " + files.size());

    Tuple2<IndexedFile, CDCDataFile> end = files.get(files.size() - 1);
    assertEquals(commitVersion, end._1().version());
    assertEquals(DeltaSourceOffset.END_INDEX(), end._1().index());
    assertNull(end._2());

    List<Tuple2<IndexedFile, CDCDataFile>> dataFiles = new ArrayList<>();
    for (Tuple2<IndexedFile, CDCDataFile> f : files) {
      if (f._2() != null) dataFiles.add(f);
    }
    assertFalse(dataFiles.isEmpty(), "Expected at least one data file");

    for (Tuple2<IndexedFile, CDCDataFile> f : dataFiles) {
      assertEquals("insert", f._2().getChangeType(), "Change type should be 'insert'");
      assertTrue(f._2().getCommitTimestamp() > 0, "Commit timestamp should be positive");
      assertEquals(commitVersion, f._1().version());
    }
  }

  @Test
  public void testProcessCommit_explicitCDCFromDelete(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_delete_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
    sql("DELETE FROM %s WHERE id = 1", tableName);

    long commitVersion = 3;
    DeltaV2MicroBatchStream stream = createStream(tablePath);
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);

    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                /* endOffsetOpt= */ Optional.empty(),
                /* lastProcessedVersion= */ commitVersion,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    // BEGIN sentinel is filtered (at start boundary). Only data files + END remain.
    assertTrue(files.size() >= 2, "Expected at least data + END, got " + files.size());

    List<Tuple2<IndexedFile, CDCDataFile>> dataFiles = new ArrayList<>();
    for (Tuple2<IndexedFile, CDCDataFile> f : files) {
      if (f._2() != null) dataFiles.add(f);
    }
    assertFalse(dataFiles.isEmpty(), "Expected at least one data file from DELETE");

    for (Tuple2<IndexedFile, CDCDataFile> f : dataFiles) {
      assertNotNull(f._1().cdc(), "Data file should be an explicit CDC file");
      assertNotNull(f._2(), "CDCDataFile should be present");
      assertTrue(f._2().isAddCDCFile(), "Should be an explicit CDC file");
      assertEquals(commitVersion, f._1().version());
    }
  }

  @Test
  public void testProcessCommit_noopMergeSkipsInferredFiles(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_noop_merge_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);

    // Spark optimizes away truly no-op MERGEs (no commit produced), so we write a
    // synthetic commit that simulates what a copy-on-write no-op MERGE looks like:
    // AddFile + RemoveFile (file rewrite) with CommitInfo showing zero rows changed.
    long commitVersion = 3;
    writeSyntheticNoopMergeCommit(tablePath, commitVersion);

    DeltaV2MicroBatchStream stream = createStream(tablePath);

    // Verify the commit has file actions (the synthetic commit has Add + Remove).
    DeltaSingleCommit rawCommit = getCommit(tablePath, commitVersion);
    int addFileCount = 0;
    try (ClosableIterator<Action> iter = rawCommit.getActionsIterator(0L)) {
      while (iter.hasNext()) {
        Action action = iter.next();
        if (action instanceof AddFile && ((AddFile) action).dataChange()) {
          addFileCount++;
        }
      }
    }
    assertTrue(addFileCount > 0, "Synthetic commit should have AddFile actions");

    // Process through CDC — no-op MERGE should discard all inferred files.
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);
    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                /* endOffsetOpt= */ Optional.empty(),
                /* lastProcessedVersion= */ commitVersion,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    // BEGIN sentinel filtered (at start boundary). Only END sentinel remains.
    assertEquals(1, files.size(), "Expected only END sentinel for no-op merge");
    assertEquals(DeltaSourceOffset.END_INDEX(), files.get(0)._1().index());
    assertNull(files.get(0)._2());
  }

  /**
   * Tests that inferred CDC preserves delta-log action order for index assignment. A synthetic
   * UPDATE commit writes RemoveFile before AddFile (in that order in the log JSON); DSv1 preserves
   * that order via zipWithIndex. DSv2 must assign indices in the same order to maintain
   * offset/checkpoint compatibility.
   *
   * <p>Regression test: a prior implementation collected AddFile and RemoveFile into separate
   * lists, then emitted all adds before all removes, which reordered indices vs DSv1.
   */
  @Test
  public void testProcessCommit_inferredCDCPreservesDeltaLogActionOrder(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_inferred_order_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);

    // Write a synthetic UPDATE commit with RemoveFile BEFORE AddFile and non-zero metrics
    // (so shouldSkip=false). This exercises the inferred CDC path (no AddCDCFile) with both
    // action types, where action order determines index assignment.
    long commitVersion = 3;
    writeSyntheticInferredCDCCommit(tablePath, commitVersion);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    deltaLog.update(false, Option.empty(), Option.empty());

    // DSv1/DSv2 parity: index assignment must match DSv1's zipWithIndex ordering
    List<IndexedFile> dsv1Files =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            commitVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Files =
        getDsv2FileChanges(
            tablePath,
            commitVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* maxFiles= */ Optional.empty(),
            /* maxBytes= */ Optional.empty());
    compareFileChanges(dsv1Files, dsv2Files);

    // Verify ordering: RemoveFile (delete) before AddFile (insert) in delta log
    List<Tuple2<IndexedFile, CDCDataFile>> dataFiles = new ArrayList<>();
    for (Tuple2<IndexedFile, CDCDataFile> f : dsv2Files) {
      if (f._2() != null) dataFiles.add(f);
    }
    assertEquals(2, dataFiles.size(), "Expected exactly 2 data files (one remove + one add)");

    assertEquals(
        "delete",
        dataFiles.get(0)._2().getChangeType(),
        "First data file should be 'delete' (RemoveFile appears first in delta log)");
    assertEquals(
        "insert",
        dataFiles.get(1)._2().getChangeType(),
        "Second data file should be 'insert' (AddFile appears second in delta log)");
  }

  @Test
  public void testProcessCommit_endOffsetAtBaseIndex(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_baseindex_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'User1')", tableName);

    long commitVersion = 2;
    DeltaV2MicroBatchStream stream = createStream(tablePath);
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);

    DeltaSourceOffset endOffset =
        DeltaSourceOffset$.MODULE$.apply(
            "test-reservoir",
            commitVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false);

    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<
            Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>>>
        groups =
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                Optional.of(endOffset),
                /* lastProcessedVersion= */ commitVersion,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX())) {
      assertTrue(groups.hasNext());
      Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>> group =
          groups.next();
      assertEquals(commitVersion, (long) group._1());
      assertTrue(group._3().isEmpty(), "A boundary-only group does not read CommitInfo");
      files = collectAll(group._2());
      assertFalse(groups.hasNext());
    }

    assertEquals(2, files.size(), "Expected exactly BEGIN + END sentinels");
    assertEquals(DeltaSourceOffset.BASE_INDEX(), files.get(0)._1().index());
    assertEquals(DeltaSourceOffset.END_INDEX(), files.get(1)._1().index());
    assertNull(files.get(0)._2());
    assertNull(files.get(1)._2());
  }

  /**
   * Tests that resuming a rate-limited initial snapshot CDC read makes progress. Without the
   * boundary pre-filter fix, already-processed files would consume the admission budget on the
   * second call, causing the stream to stall.
   */
  @Test
  public void testGetFileChangesForCDC_snapshotResumeWithRateLimit(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_snapshot_resume_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName);
    // Insert multiple rows so the snapshot has multiple files
    sql("INSERT INTO %s VALUES (1, 'A')", tableName);
    sql("INSERT INTO %s VALUES (2, 'B')", tableName);
    sql("INSERT INTO %s VALUES (3, 'C')", tableName);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    long latestVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();
    Optional<Integer> maxFiles = Optional.of(1);

    // Call 1: from BASE_INDEX, should get 1 file
    List<IndexedFile> dsv1Call1 =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            latestVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ true,
            maxFiles,
            /* maxBytes= */ Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Call1 =
        getDsv2FileChanges(
            tablePath,
            latestVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ true,
            maxFiles,
            /* maxBytes= */ Optional.empty());
    assertCDCFileChangesMatch(dsv1Call1, dsv2Call1);
    long dsv1DataCount1 = dsv1Call1.stream().filter(f -> f.add() != null).count();
    assertTrue(dsv1DataCount1 > 0, "Call 1 should return at least 1 data file");

    // Find the last data file index from call 1
    long lastIndex1 =
        dsv2Call1.stream()
            .filter(file -> file._1().hasFileAction())
            .mapToLong(file -> file._1().index())
            .max()
            .orElse(DeltaSourceOffset.BASE_INDEX());

    // Call 2: resume from lastIndex1, should get the next file (not stall)
    List<IndexedFile> dsv1Call2 =
        getDsv1FileChanges(
            deltaLog,
            tablePath,
            latestVersion,
            lastIndex1,
            /* isInitialSnapshot= */ true,
            maxFiles,
            /* maxBytes= */ Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> dsv2Call2 =
        getDsv2FileChanges(
            tablePath,
            latestVersion,
            lastIndex1,
            /* isInitialSnapshot= */ true,
            maxFiles,
            /* maxBytes= */ Optional.empty());
    assertCDCFileChangesMatch(dsv1Call2, dsv2Call2);
    long dsv2DataCount2 = dsv2Call2.stream().filter(file -> file._1().hasFileAction()).count();
    assertTrue(dsv2DataCount2 > 0, "Call 2 should return new data files (not stall)");
  }

  /**
   * Per-commit barrier emission: a metadata-only commit on a CDC stream with schema tracking must
   * produce a barrier sentinel (METADATA_CHANGE_INDEX) as element [0], followed by an END sentinel
   * (limits=empty branch appends END after the barrier).
   *
   * <p>Setup: v0=CREATE, v1=ALTER ENABLE CDF, v2=INSERT, v3=ALTER ADD COLUMNS (metadata-only).
   * Tracking log is seeded at v2, so v3 diverges from source-init.
   */
  @Test
  public void testProcessCommit_emitsBarrierAtSchemaChange(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_process_barrier_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName); // v0=CREATE, v1=ALTER ENABLE CDF
    sql("INSERT INTO %s VALUES (1, 'a')", tableName); // v2 data
    sql("ALTER TABLE %s ADD COLUMNS (c3 INT)", tableName); // v3 metadata-only

    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    DeltaV2MicroBatchStream stream =
        createStreamWithSeededTrackingLog(tablePath, schemaLogPath, /* seededVersion= */ 2L);

    long commitVersion = 3L;
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);
    List<Tuple2<IndexedFile, CDCDataFile>> files;
    // lastProcessedVersion = commitVersion - 1: fresh process, the start-boundary filter
    // doesn't run, so the barrier (which has index < BASE_INDEX) is preserved.
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                /* endOffsetOpt= */ Optional.empty(),
                /* lastProcessedVersion= */ commitVersion - 1,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    // limits=empty branch appends an END sentinel after the barrier.
    assertEquals(2, files.size(), "Expected [barrier, END], got " + files.size());
    Tuple2<IndexedFile, CDCDataFile> barrier = files.get(0);
    assertEquals(commitVersion, barrier._1().version(), "Barrier must be at v3");
    assertEquals(
        DeltaSourceOffset.METADATA_CHANGE_INDEX(),
        barrier._1().index(),
        "First entry must be the schema-change barrier sentinel");
    assertFalse(barrier._1().hasFileAction(), "Barrier must not carry a file action");

    Tuple2<IndexedFile, CDCDataFile> end = files.get(1);
    assertEquals(DeltaSourceOffset.END_INDEX(), end._1().index(), "Second entry must be END");
  }

  /**
   * On a CDC stream with schema tracking, a metadata-change commit must emit a barrier sentinel
   * (METADATA_CHANGE_INDEX) and the iterator must truncate after it — no files from later commits
   * appear in the same batch. Exercises four pieces of the CDC schema-tracking wiring at once:
   *
   * <ol>
   *   <li>Metadata/protocol capture in {@code collectAndBuildCDCIndexedFiles}.
   *   <li>Barrier emission via {@code getMetadataOrProtocolChangeIndexedFileIterator}.
   *   <li>Barrier passthrough in {@code applyPerCommitCDCAdmission}.
   *   <li>{@code stopCDCFileIteratorAtSchemaChangeBarrier} truncating across commits.
   * </ol>
   *
   * <p>Setup: v0=CREATE, v1=ALTER ENABLE CDF, v2=INSERT, v3=ALTER ADD COLUMNS (metadata-only),
   * v4=DISABLE CDF. The tracking log is seeded at v2, so the scan must finish at the v3 barrier.
   * Reading v4 would fail CDC validation.
   */
  @ParameterizedTest(name = "rateLimited={0}")
  @ValueSource(booleans = {false, true})
  public void testGetFileChangesForCDC_emitsBarrierAtSchemaChange(
      boolean rateLimited, @TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_barrier_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName); // v0=CREATE, v1=ALTER ENABLE CDF
    sql("INSERT INTO %s VALUES (1, 'a')", tableName); // v2 data
    sql("ALTER TABLE %s ADD COLUMNS (c3 INT)", tableName); // v3 metadata-only
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'false')", tableName);

    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    DeltaV2MicroBatchStream stream =
        createStreamWithSeededTrackingLog(tablePath, schemaLogPath, /* seededVersion= */ 2L);

    // With admission limits, v3 ends at the barrier. Keep enough budget to reach v4 if the
    // iterator reads ahead. Without limits, v3 also contains an END sentinel after the barrier.
    Optional<DeltaSource.AdmissionLimits> limits =
        createAdmissionLimits(rateLimited ? Optional.of(10) : Optional.empty(), Optional.empty());
    // Drive the stream from v2. The v2 BASE is the exclusive start offset.
    //   v2: CDC data + END
    //   v3: barrier at METADATA_CHANGE_INDEX
    //   v4: never read
    Map<Long, List<Tuple2<IndexedFile, CDCDataFile>>> groups =
        collectCDCFilesByVersion(
            stream.getFileChangesWithRateLimitForCDC(
                /* fromVersion= */ 2L,
                /* fromIndex= */ DeltaSourceOffset.BASE_INDEX(),
                /* isInitialSnapshot= */ false,
                limits,
                /* endOffset= */ Optional.empty()));
    assertEquals(List.of(2L, 3L), new ArrayList<>(groups.keySet()));
    assertEquals(1, groups.get(3L).size(), "The last group must contain only the barrier");
    List<Tuple2<IndexedFile, CDCDataFile>> result =
        groups.values().stream().flatMap(List::stream).collect(Collectors.toList());

    assertTrue(
        result.stream()
            .anyMatch(
                entry ->
                    entry._1().version() == 2L && entry._1().hasFileAction() && entry._2() != null),
        () -> "Expected CDC data from v2 (rateLimited=" + rateLimited + "), got " + result);
    Tuple2<IndexedFile, CDCDataFile> last = result.get(result.size() - 1);
    assertEquals(
        DeltaSourceOffset.METADATA_CHANGE_INDEX(),
        last._1().index(),
        "Last entry must be the schema-change barrier sentinel");
    assertEquals(3L, last._1().version(), "Barrier must be at v3 (the ALTER commit)");

    for (Tuple2<IndexedFile, CDCDataFile> f : result) {
      assertNotEquals(
          4L, f._1().version(), "v4 must not appear - stopIterator truncates at the barrier");
    }
  }

  @ParameterizedTest
  @ValueSource(strings = {"unsupportedVersion", "unsupportedReaderFeature", "writerOnlyFeature"})
  void testGetFileChangesForCDC_validatesMergedProtocols(String scenario, @TempDir File tempDir)
      throws Exception {
    withSQLConf(
        "spark.databricks.delta.streaming.schemaTracking.enabled",
        "true",
        () -> {
          String tablePath = tempDir.getAbsolutePath();
          String tableName = "test_cdc_merged_protocol_" + System.nanoTime();
          createCDFEnabledTable(tablePath, tableName);
          sql("ALTER TABLE %s ADD COLUMNS (c3 INT)", tableName);
          PathBasedSnapshotManager snapshotManager =
              new PathBasedSnapshotManager(tablePath, createKernelContext());
          Snapshot trackedSnapshot = snapshotManager.loadLatestSnapshot();
          PersistedMetadata current =
              PersistedMetadata.apply(
                  trackedSnapshot.metadata().id(),
                  2L,
                  trackedSnapshot.metadata(),
                  trackedSnapshot.protocol(),
                  tablePath + "/_delta_log/_streaming_metadata");

          Protocol protocol;
          if (scenario.equals("unsupportedVersion")) {
            protocol = Protocol$.MODULE$.apply(99, 7);
          } else {
            String readerFeatures =
                scenario.equals("unsupportedReaderFeature") ? "[\"unknownFeature\"]" : "[]";
            protocol =
                (Protocol)
                    Action.fromJson(
                        "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                            + "\"readerFeatures\":"
                            + readerFeatures
                            + ",\"writerFeatures\":[\"unknownFeature\"]}}");
          }
          Files.writeString(
              new File(tempDir, "_delta_log/00000000000000000003.json").toPath(),
              protocol.json() + "\n");
          // Keep snapshot loading readable so only historical protocol validation can fail.
          Files.writeString(
              new File(tempDir, "_delta_log/00000000000000000004.json").toPath(),
              trackedSnapshot.protocol().json() + "\n");
          DeltaLog.clearCache();
          sql("INSERT INTO %s VALUES (1, 'a', 10)", tableName);

          DeltaV2TableManager tableManager =
              DeltaV2TableManagerCache$.MODULE$.forTable(
                  spark, tablePath, Collections.emptyMap(), Option.empty());
          PersistedMetadata merged =
              DeltaSourceMetadataEvolutionSupport$.MODULE$
                  .getMergedConsecutiveMetadataChanges(
                      spark,
                      current,
                      tableManager.getSingleCommitIterator(
                          current.deltaCommitVersion(),
                          Option.empty(),
                          DeltaV2QueryContext$.MODULE$.empty(),
                          /* failOnDataLoss= */ false))
                  .get();
          assertEquals(4L, merged.deltaCommitVersion());
          assertEquals(trackedSnapshot.metadata().schema(), merged.dataSchema());
          assertEquals(trackedSnapshot.protocol().json(), merged.protocolJson().get());

          String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
          DeltaV2MicroBatchStream stream =
              createStreamWithSeededTrackingLog(
                  tablePath, schemaLogPath, merged.deltaCommitVersion());
          try {
            Executable readV1 =
                () ->
                    getDsv1FileChanges(
                        DeltaLog.forTable(spark, new Path(tablePath)),
                        tablePath,
                        2L,
                        DeltaSourceOffset.BASE_INDEX(),
                        false,
                        Optional.empty(),
                        Optional.empty());
            Executable readV2 =
                () -> {
                  try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
                      flattenCDCFiles(
                          stream.getFileChangesWithRateLimitForCDC(
                              2L,
                              DeltaSourceOffset.BASE_INDEX(),
                              false,
                              Optional.empty(),
                              Optional.empty()))) {
                    assertTrue(
                        collectAll(iter).stream()
                            .map(Tuple2::_1)
                            .anyMatch(file -> file.version() == 5L && file.hasFileAction()));
                  }
                };
            for (Executable read : List.of(readV1, readV2)) {
              if (scenario.equals("unsupportedVersion")) {
                assertThrows(InvalidProtocolVersionException.class, read);
              } else if (scenario.equals("unsupportedReaderFeature")) {
                DeltaUnsupportedTableFeatureException error =
                    assertThrows(DeltaUnsupportedTableFeatureException.class, read);
                assertEquals("DELTA_UNSUPPORTED_FEATURES_FOR_READ", error.getErrorClass());
              } else {
                assertDoesNotThrow(read);
              }
            }
          } finally {
            stream.stop();
          }
        });
  }

  @Test
  public void cdcCommitPersistsProtocolOnlyChange(@TempDir File tempDir) throws Exception {
    withSQLConf(
        "spark.databricks.delta.streaming.schemaTracking.enabled",
        "true",
        () ->
            withSQLConf(
                "spark.databricks.delta.streaming."
                    + "unsafeReadOnIncompatibleColumnMappingSchemaChanges.enabled",
                "false",
                () -> checkProtocolOnlyCommit(tempDir)));
  }

  private void checkProtocolOnlyCommit(File tempDir) throws Exception {
    String path = new File(tempDir, "table").getAbsolutePath();
    String table = "cdc_protocol_only_" + System.nanoTime();
    try {
      createCDFEnabledTable(path, table);
      sql("INSERT INTO %s VALUES (1, 'a')", table);
      DeltaLog log = DeltaLog.forTable(spark, new Path(path));
      Snapshot initial = log.snapshot();
      // Add only a writer feature so both Kernel backends can read the upgraded table.
      Protocol feature = Protocol$.MODULE$.forTableFeature(DomainMetadataTableFeature$.MODULE$);
      Protocol upgraded =
          initial.protocol().merge(ScalaUtils.toScalaList(new Protocol[] {feature}));
      assertNotEquals(initial.protocol(), upgraded);
      log.upgradeProtocol(Option.empty(), initial, upgraded);

      DeltaV2MicroBatchStream stream =
          createStreamWithSeededTrackingLog(
              path, new File(tempDir, "schema_log").getAbsolutePath(), initial.version());
      try {
        DeltaSourceOffset start =
            DeltaSourceOffset$.MODULE$.apply(
                initial.metadata().id(), initial.version(), DeltaSourceOffset.BASE_INDEX(), false);
        DeltaSourceOffset barrier =
            (DeltaSourceOffset) stream.latestOffset(start, ReadLimit.allAvailable());
        assertEquals(initial.version() + 1, barrier.reservoirVersion());
        assertEquals(DeltaSourceOffset.METADATA_CHANGE_INDEX(), barrier.index());

        DeltaRuntimeException error =
            assertThrows(DeltaRuntimeException.class, () -> stream.commit(barrier));
        assertEquals("DELTA_STREAMING_METADATA_EVOLUTION", error.getCondition());
        assertEquals("22000", error.getSqlState());
        assertEquals(upgraded.simpleString(), error.getMessageParameters().get("protocol"));
        PersistedMetadata current = stream.metadataTrackingLog().get().getLatestMetadata().get();
        assertEquals(barrier.reservoirVersion(), current.deltaCommitVersion());
        assertEquals(upgraded, current.protocol().get());
        assertEquals(initial.metadata().schema(), current.dataSchema());
      } finally {
        stream.stop();
      }
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + table);
    }
  }

  /**
   * Same as {@link #testProcessCommit_emitsBarrierAtSchemaChange} but the divergence is a
   * protocol-only ALTER (minReaderVersion/minWriterVersion bump). Targets the protocol-capture
   * branch in {@code collectAndBuildCDCIndexedFiles} — without it, protocol-only commits would not
   * fire the barrier.
   *
   * <p>Setup: v0=CREATE, v1=ALTER ENABLE CDF, v2=INSERT, v3=ALTER reader/writer protocol versions.
   */
  @Test
  public void testProcessCommit_emitsBarrierAtProtocolChange(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_process_protocol_barrier_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName); // v0, v1
    sql("INSERT INTO %s VALUES (1, 'a')", tableName); // v2 data
    sql(
        "ALTER TABLE %s SET TBLPROPERTIES "
            + "('delta.minReaderVersion' = '2', 'delta.minWriterVersion' = '5')",
        tableName); // v3 protocol-only

    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    DeltaV2MicroBatchStream stream =
        createStreamWithSeededTrackingLog(tablePath, schemaLogPath, /* seededVersion= */ 2L);

    long commitVersion = 3L;
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);
    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                /* endOffsetOpt= */ Optional.empty(),
                /* lastProcessedVersion= */ commitVersion - 1,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    assertEquals(2, files.size(), "Expected [barrier, END], got " + files.size());
    Tuple2<IndexedFile, CDCDataFile> barrier = files.get(0);
    assertEquals(commitVersion, barrier._1().version());
    assertEquals(
        DeltaSourceOffset.METADATA_CHANGE_INDEX(),
        barrier._1().index(),
        "First entry must be the schema-change barrier sentinel (fired by protocol change)");
  }

  /**
   * The barrier sentinel must survive {@code applyPerCommitCDCAdmission} when limits are set —
   * admission is bypassed for barrier-only commits. Without that bypass, admission would treat the
   * barrier as a normal file action and either lose it or count it against the budget.
   *
   * <p>Setup: v0=CREATE, v1=ALTER ENABLE CDF, v2=INSERT, v3=ALTER ADD COLUMNS (metadata-only).
   */
  @Test
  public void testProcessCommit_barrierSurvivesAdmissionLimit(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_barrier_admission_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName); // v0, v1
    sql("INSERT INTO %s VALUES (1, 'a')", tableName); // v2 data
    sql("ALTER TABLE %s ADD COLUMNS (c3 INT)", tableName); // v3 metadata-only

    String schemaLogPath = new File(tempDir, "schema_log").getAbsolutePath();
    DeltaV2MicroBatchStream stream =
        createStreamWithSeededTrackingLog(tablePath, schemaLogPath, /* seededVersion= */ 2L);

    long commitVersion = 3L;
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);
    Optional<DeltaSource.AdmissionLimits> limits =
        createAdmissionLimits(/* maxFiles= */ Optional.of(1), /* maxBytes= */ Optional.empty());

    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ limits,
                /* endOffsetOpt= */ Optional.empty(),
                /* lastProcessedVersion= */ commitVersion - 1,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    // With limits set, applyPerCommitCDCAdmission returns the barrier list unchanged (no END
    // appended — END is only added in the no-limits branch).
    assertEquals(
        1, files.size(), "Barrier must pass through admission unchanged (1 entry expected)");
    Tuple2<IndexedFile, CDCDataFile> barrier = files.get(0);
    assertEquals(commitVersion, barrier._1().version());
    assertEquals(
        DeltaSourceOffset.METADATA_CHANGE_INDEX(),
        barrier._1().index(),
        "Barrier sentinel must survive admission");
  }

  /**
   * Verifies both connectors report the same error for a forward additive schema change on a change
   * data feed stream, and that the schemas in the error include the CDC columns.
   *
   * <p>Setup: v0=CREATE, v1=ALTER ENABLE CDF, both sources start, v2=ALTER ADD COLUMNS, v3=INSERT.
   */
  @Test
  public void testGetFileChangesForCDC_onForwardAdditiveChange_throwsSameErrorAsV1(
      @TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_forward_additive_" + System.nanoTime();
    createCDFEnabledTable(tablePath, tableName); // v0, v1
    scala.collection.immutable.Map<String, String> cdcOptionsMap =
        Map$.MODULE$.<String, String>empty().updated("readChangeFeed", "true");
    DeltaOptions cdcOptions = new DeltaOptions(cdcOptionsMap, spark.sessionState().conf());

    // Create both sources before the schema change, so that the change is a forward change.
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, tablePath, cdcOptions);
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, cdcOptions);

    sql("ALTER TABLE %s ADD COLUMNS (age INT)", tableName); // v2
    sql("INSERT INTO %s VALUES (1, 'User1', 30)", tableName); // v3
    long fromVersion = 2L;

    DeltaIllegalStateException dsv1Exception =
        assertThrows(
            DeltaIllegalStateException.class,
            () -> {
              ClosableIterator<org.apache.spark.sql.delta.sources.IndexedFile> iter =
                  deltaSource.getFileChangesWithRateLimit(
                      fromVersion,
                      DeltaSourceOffset.BASE_INDEX(),
                      /* isInitialSnapshot= */ false,
                      /* limits= */ Option.empty());
              try {
                while (iter.hasNext()) iter.next();
              } finally {
                iter.close();
              }
            },
            "DSv1 should throw on the forward additive schema change");

    DeltaIllegalStateException dsv2Exception =
        assertThrows(
            DeltaIllegalStateException.class,
            () -> {
              try (ClosableIterator<?> iter =
                  stream.getFileChangesWithRateLimitForCDC(
                      fromVersion,
                      DeltaSourceOffset.BASE_INDEX(),
                      /* isInitialSnapshot= */ false,
                      /* limits= */ Optional.empty(),
                      /* endOffset= */ Optional.empty())) {
                while (iter.hasNext()) iter.next();
              }
            },
            "DSv2 should throw on the forward additive schema change");

    assertEquals(dsv1Exception.getClass(), dsv2Exception.getClass());
    assertEquals("DELTA_SCHEMA_CHANGED_WITH_VERSION", dsv1Exception.getErrorClass());
    assertEquals(dsv1Exception.getErrorClass(), dsv2Exception.getErrorClass());
    Map<String, String> dsv2Parameters = dsv2Exception.getMessageParameters();
    assertEquals(dsv1Exception.getMessageParameters(), dsv2Parameters);
    for (String schemaParameter : List.of("readSchema", "dataSchema")) {
      for (String cdcColumn :
          List.of(
              CDCReader.CDC_TYPE_COLUMN_NAME(),
              CDCReader.CDC_COMMIT_VERSION(),
              CDCReader.CDC_COMMIT_TIMESTAMP())) {
        assertTrue(
            dsv2Parameters.get(schemaParameter).contains(cdcColumn),
            schemaParameter + " should contain " + cdcColumn + ": " + dsv2Parameters);
      }
    }
  }

  /**
   * Builds a stream where the schema-tracking log has been seeded with the table's metadata at
   * {@code seededVersion}. Omitting the commit reader keeps later metadata out of the seeded entry
   * so the test can choose the divergence point.
   */
  private DeltaV2MicroBatchStream createStreamWithSeededTrackingLog(
      String tablePath, String schemaLogPath, long seededVersion) {
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));

    Map<String, String> javaOptions = new HashMap<>();
    javaOptions.put(DeltaOptions.SCHEMA_TRACKING_LOCATION(), schemaLogPath);
    javaOptions.put("readChangeFeed", "true");
    scala.collection.immutable.Map<String, String> scalaOptions =
        ScalaUtils.toScalaMap(javaOptions);
    DeltaOptions deltaOptions = new DeltaOptions(scalaOptions, spark.sessionState().conf());

    Snapshot latestSnapshot = snapshotManager.loadLatestSnapshot();
    Snapshot seededSnapshot = snapshotManager.loadSnapshotAt(seededVersion);
    DeltaV2TableManager tableManager =
        DeltaV2TableManagerCache$.MODULE$.forTable(spark, tablePath, javaOptions, Option.empty());

    org.apache.spark.sql.delta.sources.DeltaSourceMetadataTrackingLog trackingLog =
        DeltaSourceMetadataEvolutionSupport$.MODULE$
            .getMetadataTrackingLog(
                spark,
                latestSnapshot,
                scalaOptions,
                Option.empty(),
                /* commitsReader= */ Option.empty())
            .get();
    org.apache.spark.sql.delta.sources.PersistedMetadata seeded =
        org.apache.spark.sql.delta.sources.PersistedMetadata.apply(
            seededSnapshot.metadata().id(),
            seededVersion,
            seededSnapshot.metadata(),
            seededSnapshot.protocol(),
            tablePath + "/_delta_log/_streaming_metadata");
    trackingLog.writeNewMetadata(seeded, /* replaceCurrent= */ false);

    StructType tableSchema = seededSnapshot.metadata().schema();
    return new DeltaV2MicroBatchStream(
        tableManager,
        latestSnapshot,
        hadoopConf,
        spark,
        deltaOptions,
        tablePath,
        tableSchema,
        /* partitionSchema= */ new StructType(),
        /* readDataSchema= */ tableSchema,
        /* ddlOrderedReadOutputSchema= */ tableSchema,
        /* dataFilters= */ new org.apache.spark.sql.sources.Filter[0],
        scalaOptions,
        Option.apply(trackingLog),
        tablePath + "/_checkpoint",
        DeltaV2QueryContext$.MODULE$.empty());
  }

  /**
   * Helper: get DSv1 CDC file changes for given offset. Creates a fresh {@link
   * DeltaSource.AdmissionLimits} internally so the stateful budget is not shared across calls.
   */
  private List<IndexedFile> getDsv1FileChanges(
      DeltaLog deltaLog,
      String tablePath,
      long fromVersion,
      long fromIndex,
      boolean isInitialSnapshot,
      Optional<Integer> maxFiles,
      Optional<Long> maxBytes)
      throws Exception {
    scala.collection.immutable.Map<String, String> cdcOptionsMap =
        Map$.MODULE$.<String, String>empty().updated("readChangeFeed", "true");
    DeltaOptions cdcOptions = new DeltaOptions(cdcOptionsMap, spark.sessionState().conf());
    DeltaSource deltaSource = createDeltaSource(deltaLog, tablePath, cdcOptions);
    List<IndexedFile> files = new ArrayList<>();
    try (ClosableIterator<IndexedFile> iter =
        deltaSource.getFileChangesWithRateLimit(
            fromVersion,
            fromIndex,
            isInitialSnapshot,
            ScalaUtils.toScalaOption(createAdmissionLimits(maxFiles, maxBytes)))) {
      while (iter.hasNext()) files.add(iter.next());
    }
    return files;
  }

  /**
   * Helper: get DSv2 CDC file changes for given offset. Creates a fresh {@link
   * DeltaSource.AdmissionLimits} internally so the stateful budget is not shared across calls.
   */
  private List<Tuple2<IndexedFile, CDCDataFile>> getDsv2FileChanges(
      String tablePath,
      long fromVersion,
      long fromIndex,
      boolean isInitialSnapshot,
      Optional<Integer> maxFiles,
      Optional<Long> maxBytes)
      throws Exception {
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    List<Tuple2<IndexedFile, CDCDataFile>> files = new ArrayList<>();
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.getFileChangesWithRateLimitForCDC(
                fromVersion,
                fromIndex,
                isInitialSnapshot,
                createAdmissionLimits(maxFiles, maxBytes),
                Optional.empty()))) {
      while (iter.hasNext()) files.add(iter.next());
    }
    return files;
  }

  private static Stream<Arguments> cdcPartitionValues() {
    return Stream.of(false, true)
        .flatMap(
            explicit ->
                Stream.of(
                    Arguments.of(explicit, "{\"p\":\"US\"}", Collections.singletonMap("p", "US")),
                    Arguments.of(explicit, "{\"p\":\"\"}", Collections.singletonMap("p", "")),
                    Arguments.of(explicit, "{\"p\":null}", Collections.singletonMap("p", null)),
                    Arguments.of(explicit, "{}", Collections.emptyMap())));
  }

  private static class TrackingCDCLogStore extends LogStoreAdaptor {
    private int opens;
    private int closes;

    TrackingCDCLogStore(Configuration conf) {
      super(new HDFSLogStore(conf));
    }

    @Override
    public ClosableIterator<String> readAsIterator(FileStatus status, Configuration conf) {
      ClosableIterator<String> delegate = super.readAsIterator(status, conf);
      boolean track = status.getPath().getName().equals("00000000000000000001.json");
      if (track) opens++;
      class Reader extends scala.collection.AbstractIterator<String>
          implements ClosableIterator<String> {
        private boolean closed;

        @Override
        public boolean hasNext() {
          assertFalse(closed, "Read after commit reader closed");
          return delegate.hasNext();
        }

        @Override
        public String next() {
          assertFalse(closed, "Read after commit reader closed");
          return delegate.next();
        }

        @Override
        public void close() throws IOException {
          if (!closed) {
            closed = true;
            if (track) closes++;
            delegate.close();
          }
        }
      }
      return new Reader();
    }
  }

  private static void sql(String query, Object... args) {
    DeltaV2TestBase.spark.sql(String.format(query, args));
  }

  private DeltaOptions emptyDeltaOptions() {
    return new DeltaOptions(Map$.MODULE$.empty(), spark.sessionState().conf());
  }

  private void createCDFEnabledTable(String tablePath, String tableName) {
    createEmptyTestTable(tablePath, tableName);
    sql("ALTER TABLE %s SET TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')", tableName);
  }

  private Optional<DeltaSource.AdmissionLimits> createAdmissionLimits(
      Optional<Integer> maxFiles, Optional<Long> maxBytes) {
    Option<Object> scalaMaxFiles = ScalaUtils.toScalaOption(maxFiles.map(i -> (Object) i));
    Option<Object> scalaMaxBytes = ScalaUtils.toScalaOption(maxBytes.map(l -> (Object) l));

    if (scalaMaxFiles.isEmpty() && scalaMaxBytes.isEmpty()) {
      return Optional.empty();
    }
    DeltaOptions options = emptyDeltaOptions();
    return Optional.of(new DeltaSource.AdmissionLimits(options, scalaMaxFiles, scalaMaxBytes));
  }

  private DeltaSource createDeltaSource(DeltaLog deltaLog, String tablePath, DeltaOptions options) {
    Seq<Expression> emptySeq = JavaConverters.asScalaBuffer(new ArrayList<Expression>()).toList();
    Snapshot snapshot =
        deltaLog.update(
            /* isForce= */ false, /* timestamp= */ Option.empty(), /* version= */ Option.empty());
    return new DeltaSource(
        spark,
        deltaLog,
        /* catalogTableOpt= */ Option.empty(),
        options,
        /* snapshotAtSourceInit= */ snapshot,
        /* metadataPath= */ tablePath + "/_checkpoint",
        /* metadataTrackingLog= */ Option.empty(),
        /* filters= */ emptySeq);
  }

  private DeltaV2MicroBatchStream createTestStreamWithDefaults(
      PathBasedSnapshotManager snapshotManager, Configuration hadoopConf, DeltaOptions options) {
    return createTestStreamWithDefaults(
        snapshotManager,
        hadoopConf,
        options,
        DeltaV2TableManagerCache$.MODULE$.forTable(
            spark,
            snapshotManager.loadLatestSnapshot().dataPath().toString(),
            Collections.emptyMap(),
            Option.empty()));
  }

  private DeltaV2MicroBatchStream createTestStreamWithDefaults(
      PathBasedSnapshotManager snapshotManager,
      Configuration hadoopConf,
      DeltaOptions options,
      DeltaV2TableManager tableManager) {
    Snapshot snapshot = snapshotManager.loadLatestSnapshot();
    // Split the table schema into data and partition columns, as DeltaV2Table does at analysis.
    StructType partitionSchema = snapshot.metadata().partitionSchema();
    Set<String> partitionColNames =
        Arrays.stream(partitionSchema.fieldNames()).collect(Collectors.toSet());
    StructType dataSchema =
        new StructType(
            Arrays.stream(snapshot.schema().fields())
                .filter(field -> !partitionColNames.contains(field.name()))
                .toArray(StructField[]::new));
    return new DeltaV2MicroBatchStream(
        tableManager,
        snapshot,
        hadoopConf,
        spark,
        options,
        /* tablePath= */ "",
        dataSchema,
        partitionSchema,
        /* readDataSchema= */ new StructType(),
        /* ddlOrderedReadOutputSchema= */ new StructType(),
        /* dataFilters= */ new org.apache.spark.sql.sources.Filter[0],
        /* scalaOptions= */ scala.collection.immutable.Map$.MODULE$.<String, String>empty(),
        /* metadataTrackingLog= */ scala.Option.empty(),
        /* metadataPath= */ "",
        DeltaV2QueryContext$.MODULE$.empty());
  }

  private DeltaV2MicroBatchStream createStream(String tablePath) {
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    return createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
  }

  private DeltaSingleCommit getCommit(String tablePath, long version) {
    DeltaV2TableManager tableManager =
        DeltaV2TableManagerCache$.MODULE$.forTable(
            spark, tablePath, Collections.emptyMap(), Option.empty());
    try (ClosableIterator<DeltaSingleCommit> iter =
        tableManager.getSingleCommitIterator(
            version,
            Option.apply((Object) version),
            DeltaV2QueryContext$.MODULE$.empty(),
            /* failOnDataLoss= */ true)) {
      assertTrue(iter.hasNext(), "Expected at least one commit at version " + version);
      return iter.next();
    } catch (Exception e) {
      throw new RuntimeException("Failed to get commit actions at version " + version, e);
    }
  }

  private static ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> flattenCDCFiles(
      ClosableIterator<
              Tuple3<
                  Object,
                  scala.collection.Iterator<Tuple2<IndexedFile, CDCDataFile>>,
                  Option<CommitInfo>>>
          commits) {
    return new IteratorCloseOps<>(commits).withClose(groups -> groups.flatMap(group -> group._2()));
  }

  private static Map<Long, List<Tuple2<IndexedFile, CDCDataFile>>> collectCDCFilesByVersion(
      ClosableIterator<
              Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>>>
          groups)
      throws IOException {
    Map<Long, List<Tuple2<IndexedFile, CDCDataFile>>> result = new LinkedHashMap<>();
    try (ClosableIterator<
            Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>>>
        commits = groups) {
      while (commits.hasNext()) {
        Tuple3<Object, Iterator<Tuple2<IndexedFile, CDCDataFile>>, Option<CommitInfo>> group =
            commits.next();
        assertNull(result.put((long) group._1(), collectAll(group._2())), "Duplicate commit group");
      }
    }
    return result;
  }

  private static List<Tuple2<IndexedFile, CDCDataFile>> collectAll(
      Iterator<Tuple2<IndexedFile, CDCDataFile>> iter) {
    List<Tuple2<IndexedFile, CDCDataFile>> result = new ArrayList<>();
    while (iter.hasNext()) {
      result.add(iter.next());
    }
    return result;
  }

  /**
   * Writes a synthetic delta log commit that simulates a copy-on-write no-op MERGE: the commit has
   * AddFile + RemoveFile actions (file rewrite) but CommitInfo metrics show zero rows changed.
   *
   * <p>We write this directly because Spark optimizes away truly no-op MERGEs (skips the commit
   * when no data changes).
   */
  private void writeSyntheticNoopMergeCommit(String tablePath, long version) throws Exception {
    String logDir = tablePath + "/_delta_log";
    String filename = String.format("%020d.json", version);
    java.nio.file.Path commitFile = java.nio.file.Paths.get(logDir, filename);

    String commitInfo =
        "{\"commitInfo\":{"
            + "\"timestamp\":"
            + System.currentTimeMillis()
            + ","
            + "\"operation\":\"MERGE\","
            + "\"operationParameters\":{},"
            + "\"isBlindAppend\":false,"
            + "\"operationMetrics\":{"
            + "\"numTargetRowsInserted\":\"0\","
            + "\"numTargetRowsUpdated\":\"0\","
            + "\"numTargetRowsDeleted\":\"0\","
            + "\"numTargetFilesAdded\":\"1\","
            + "\"numTargetFilesRemoved\":\"1\""
            + "}}}";
    String remove =
        "{\"remove\":{"
            + "\"path\":\"noop-merge-old.parquet\","
            + "\"deletionTimestamp\":"
            + System.currentTimeMillis()
            + ","
            + "\"dataChange\":true,"
            + "\"partitionValues\":{},"
            + "\"size\":100"
            + "}}";
    String add =
        "{\"add\":{"
            + "\"path\":\"noop-merge-new.parquet\","
            + "\"partitionValues\":{},"
            + "\"size\":100,"
            + "\"modificationTime\":"
            + System.currentTimeMillis()
            + ","
            + "\"dataChange\":true"
            + "}}";

    java.nio.file.Files.writeString(commitFile, commitInfo + "\n" + remove + "\n" + add + "\n");
  }

  /**
   * Writes a synthetic UPDATE commit with RemoveFile before AddFile (different paths) and non-zero
   * operation metrics. This produces the inferred CDC path (no AddCDCFile) with both action types
   * where the RemoveFile precedes the AddFile in the delta log.
   */
  private void writeSyntheticInferredCDCCommit(String tablePath, long version) throws Exception {
    String logDir = tablePath + "/_delta_log";
    String filename = String.format("%020d.json", version);
    java.nio.file.Path commitFile = java.nio.file.Paths.get(logDir, filename);

    long ts = System.currentTimeMillis();
    String commitInfo =
        "{\"commitInfo\":{"
            + "\"timestamp\":"
            + ts
            + ","
            + "\"operation\":\"UPDATE\","
            + "\"operationParameters\":{},"
            + "\"isBlindAppend\":false,"
            + "\"operationMetrics\":{"
            + "\"numTargetRowsUpdated\":\"1\","
            + "\"numTargetFilesAdded\":\"1\","
            + "\"numTargetFilesRemoved\":\"1\""
            + "}}}";
    // RemoveFile first, then AddFile — different paths so they are not a same-path DV pair
    String remove =
        "{\"remove\":{"
            + "\"path\":\"update-old.parquet\","
            + "\"deletionTimestamp\":"
            + ts
            + ","
            + "\"dataChange\":true,"
            + "\"partitionValues\":{},"
            + "\"size\":100"
            + "}}";
    String add =
        "{\"add\":{"
            + "\"path\":\"update-new.parquet\","
            + "\"partitionValues\":{},"
            + "\"size\":100,"
            + "\"modificationTime\":"
            + ts
            + ","
            + "\"dataChange\":true"
            + "}}";

    java.nio.file.Files.writeString(commitFile, commitInfo + "\n" + remove + "\n" + add + "\n");
  }

  @Test
  public void testProcessCommit_samePath_noDV_emitsPlainInsertDelete(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_cdc_samepath_nodv_" + (System.nanoTime() & 0x7fffffff);
    createCDFEnabledTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'A'), (2, 'B')", tableName);

    // Write a synthetic commit where Add and Remove reference the same path but neither has a DV.
    // This exercises the non-DV same-path branch that emits plain insert + delete.
    long commitVersion = 3;
    writeSyntheticSamePathNoDVCommit(tablePath, commitVersion);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    deltaLog.update(false, Option.empty(), Option.empty());

    DeltaV2MicroBatchStream stream = createStream(tablePath);
    DeltaSingleCommit commit = getCommit(tablePath, commitVersion);

    List<Tuple2<IndexedFile, CDCDataFile>> files;
    try (ClosableIterator<Tuple2<IndexedFile, CDCDataFile>> iter =
        flattenCDCFiles(
            stream.processCommitToIndexedFilesForCDC(
                commit,
                /* startVersion= */ commitVersion,
                /* limits= */ Optional.empty(),
                Optional.empty(),
                /* lastProcessedVersion= */ commitVersion,
                /* lastProcessedIndex= */ DeltaSourceOffset.BASE_INDEX()))) {
      files = collectAll(iter);
    }

    List<Tuple2<IndexedFile, CDCDataFile>> dataFiles = new ArrayList<>();
    for (Tuple2<IndexedFile, CDCDataFile> f : files) {
      if (f._2() != null) dataFiles.add(f);
    }
    assertEquals(2, dataFiles.size(), "Expected exactly 2 CDC data files (insert + delete)");
    for (Tuple2<IndexedFile, CDCDataFile> f : dataFiles) {
      assertFalse(
          f._2().getEffectiveDv().isPresent(),
          "Plain same-path pair must not produce a DV-diff CDCDataFile");
    }
    long inserts =
        dataFiles.stream()
            .filter(f -> CDCReader.CDC_TYPE_INSERT().equals(f._2().getChangeType()))
            .count();
    long deletes =
        dataFiles.stream()
            .filter(f -> CDCReader.CDC_TYPE_DELETE().equals(f._2().getChangeType()))
            .count();
    assertEquals(1, inserts, "Expected 1 insert");
    assertEquals(1, deletes, "Expected 1 delete");
  }

  /**
   * Writes a synthetic UPDATE commit where AddFile and RemoveFile reference the same path and
   * neither has a DV. This exercises the non-DV same-path CDC branch.
   */
  private void writeSyntheticSamePathNoDVCommit(String tablePath, long version) throws Exception {
    String logDir = tablePath + "/_delta_log";
    String filename = String.format("%020d.json", version);
    java.nio.file.Path commitFile = java.nio.file.Paths.get(logDir, filename);

    long ts = System.currentTimeMillis();
    String commitInfo =
        "{\"commitInfo\":{"
            + "\"timestamp\":"
            + ts
            + ","
            + "\"operation\":\"UPDATE\","
            + "\"operationParameters\":{},"
            + "\"isBlindAppend\":false,"
            + "\"operationMetrics\":{"
            + "\"numTargetRowsUpdated\":\"1\","
            + "\"numTargetFilesAdded\":\"1\","
            + "\"numTargetFilesRemoved\":\"1\""
            + "}}}";
    // Same path on both Remove and Add, no deletionVector on either side.
    String remove =
        "{\"remove\":{"
            + "\"path\":\"same-file.parquet\","
            + "\"deletionTimestamp\":"
            + ts
            + ","
            + "\"dataChange\":true,"
            + "\"partitionValues\":{},"
            + "\"size\":100"
            + "}}";
    String add =
        "{\"add\":{"
            + "\"path\":\"same-file.parquet\","
            + "\"partitionValues\":{},"
            + "\"size\":100,"
            + "\"modificationTime\":"
            + ts
            + ","
            + "\"dataChange\":true"
            + "}}";

    java.nio.file.Files.writeString(commitFile, commitInfo + "\n" + remove + "\n" + add + "\n");
  }

  @Test
  public void testApplyPerCommitCDCAdmission_dvDiffNoDvOnAdd_batchAdmitted(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_admission_gap_" + (System.nanoTime() & 0x7fffffff);
    createEmptyTestTable(tablePath, tableName);
    sql("INSERT INTO %s VALUES (1, 'A')", tableName);

    DeltaV2MicroBatchStream stream = createStream(tablePath);

    // Simulate a "Some+None" DV-diff result: the CDCDataFile is from fromDVDiff but the backing
    // AddFile has NO deletion vector (restore case). hasDeletionVector() returns false.
    AddFile addFileNoDv = createTestAddFile("restore-file.parquet", 1024, 100L);

    CDCDataFile dvDiffFile =
        CDCDataFile.fromDVDiff(
            addFileNoDv,
            CDCReader.CDC_TYPE_INSERT(),
            /* commitTimestamp= */ 1000L,
            /* dvBase64= */ "some-inline-dv==");
    CDCDataFile plainInsert = CDCDataFile.fromAddFile(addFileNoDv, /* commitTimestamp= */ 1000L);

    long version = 2;
    List<Tuple2<IndexedFile, CDCDataFile>> commitFiles = new ArrayList<>();
    commitFiles.add(
        new Tuple2<>(
            DeltaV2MicroBatchStreamUtils.sentinel(version, DeltaSourceOffset.BASE_INDEX()), null));
    commitFiles.add(DeltaV2MicroBatchStreamUtils.indexCDCFile(version, 0, dvDiffFile));
    commitFiles.add(DeltaV2MicroBatchStreamUtils.indexCDCFile(version, 1, plainInsert));

    // With maxFilesPerTrigger=1: if batch admission is NOT triggered, the two files are split
    // across batches. The bug: dvDiffFile.hasDeletionVector() == false because addFileNoDv has
    // no DV, so requiresBatchAdmission is false and DSv2 allows splitting.
    Optional<DeltaSource.AdmissionLimits> limits =
        createAdmissionLimits(Optional.of(1), Optional.empty());
    List<Tuple2<IndexedFile, CDCDataFile>> result =
        stream.applyPerCommitCDCAdmission(commitFiles, limits.get(), version);

    // Both files must be admitted together: any DV-diff file (getEffectiveDv().isPresent())
    // signals that the commit cannot be split, even when the backing AddFile has no DV.
    long admittedData = result.stream().filter(file -> file._1().hasFileAction()).count();
    assertEquals(
        2,
        admittedData,
        "DV-diff CDCDataFile must trigger batch admission even when AddFile has no DV");
  }

  private static void compareFileChanges(
      List<IndexedFile> expected, List<Tuple2<IndexedFile, CDCDataFile>> actual) {
    DeltaV2MicroBatchStreamTest.compareFileChanges(
        expected, actual.stream().map(Tuple2::_1).collect(Collectors.toList()));
  }

  private void assertCDCFileChangesMatch(
      List<IndexedFile> dsv1Files, List<Tuple2<IndexedFile, CDCDataFile>> dsv2Files) {
    compareFileChanges(dsv1Files, dsv2Files);

    // CDC metadata (only on DSv2 data files, not sentinels)
    for (int i = 0; i < dsv2Files.size(); i++) {
      Tuple2<IndexedFile, CDCDataFile> d2 = dsv2Files.get(i);
      assertEquals(
          d2._1().hasFileAction(), d2._2() != null, "CDC payload presence mismatch at index " + i);
      if (d2._2() != null) {
        assertEquals(d2._2().getPath(), d2._1().getFileAction().path());
        assertEquals("insert", d2._2().getChangeType(), "changeType mismatch at index " + i);
        assertTrue(d2._2().getCommitTimestamp() > 0, "commitTimestamp should be > 0 at index " + i);
      }
    }
  }
}
