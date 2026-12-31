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
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.atLeastOnce;
import static org.mockito.Mockito.clearInvocations;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;

import java.io.File;
import java.io.FileNotFoundException;
import java.nio.channels.ClosedByInterruptException;
import java.nio.file.Files;
import java.sql.Timestamp;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.stream.Collectors;
import java.util.stream.Stream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.Path;
import org.apache.spark.SparkThrowable;
import org.apache.spark.sql.Dataset;
import org.apache.spark.sql.Row;
import org.apache.spark.sql.RowFactory;
import org.apache.spark.sql.catalyst.InternalRow;
import org.apache.spark.sql.catalyst.catalog.CatalogTable;
import org.apache.spark.sql.catalyst.expressions.Expression;
import org.apache.spark.sql.connector.catalog.Identifier;
import org.apache.spark.sql.connector.read.InputPartition;
import org.apache.spark.sql.connector.read.PartitionReader;
import org.apache.spark.sql.connector.read.PartitionReaderFactory;
import org.apache.spark.sql.connector.read.streaming.Offset;
import org.apache.spark.sql.connector.read.streaming.ReadLimit;
import org.apache.spark.sql.connector.read.streaming.SupportsAdmissionControl;
import org.apache.spark.sql.delta.*;
import org.apache.spark.sql.delta.actions.Action;
import org.apache.spark.sql.delta.actions.AddFile;
import org.apache.spark.sql.delta.actions.FileAction;
import org.apache.spark.sql.delta.actions.Metadata;
import org.apache.spark.sql.delta.actions.Protocol;
import org.apache.spark.sql.delta.actions.Protocol$;
import org.apache.spark.sql.delta.amt.AMTTriggerMode;
import org.apache.spark.sql.delta.files.DeltaSourceSnapshot;
import org.apache.spark.sql.delta.sources.DeltaSQLConf;
import org.apache.spark.sql.delta.sources.DeltaSource;
import org.apache.spark.sql.delta.sources.DeltaSourceMetadataTrackingLog;
import org.apache.spark.sql.delta.sources.DeltaSourceOffset;
import org.apache.spark.sql.delta.sources.IndexedFile;
import org.apache.spark.sql.delta.sources.PersistedMetadata;
import org.apache.spark.sql.delta.sources.ReadMaxBytes;
import org.apache.spark.sql.delta.storage.ClosableIterator;
import org.apache.spark.sql.delta.storage.LogStore;
import org.apache.spark.sql.delta.util.JsonUtils;
import org.apache.spark.sql.delta.v2.DeltaV2TestBase;
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table;
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext$;
import org.apache.spark.sql.delta.v2.snapshot.PathBasedSnapshotManager;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManager;
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManagerCache$;
import org.apache.spark.sql.delta.v2.utils.ScalaUtils;
import org.apache.spark.sql.delta.v2.utils.SchemaUtils;
import org.apache.spark.sql.execution.datasources.LogicalRelation;
import org.apache.spark.sql.types.DataTypes;
import org.apache.spark.sql.types.StructField;
import org.apache.spark.sql.types.StructType;
import org.apache.spark.sql.util.CaseInsensitiveStringMap;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.mockito.verification.VerificationMode;
import scala.Option;
import scala.collection.JavaConverters;
import scala.collection.immutable.Map$;
import scala.collection.immutable.Seq;

public class DeltaV2MicroBatchStreamTest extends DeltaV2TestBase {

  /** Helper method to create a minimal DeltaV2MicroBatchStream instance. */
  private DeltaV2MicroBatchStream createTestStream(File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_unsupported_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    return createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
  }

  /** A stream on the given table manager, so that a test can spy on its reads. */
  private DeltaV2MicroBatchStream createTestStream(
      DeltaV2TableManager tableManager, Snapshot snapshot) {
    return createTestStream(tableManager, snapshot, Option.empty());
  }

  private DeltaV2MicroBatchStream createTestStream(
      DeltaV2TableManager tableManager,
      Snapshot snapshot,
      Option<DeltaSourceMetadataTrackingLog> metadataTrackingLog) {
    String snapshotPath = snapshot.dataPath().toString();
    return new DeltaV2MicroBatchStream(
        tableManager,
        snapshot,
        spark.sessionState().newHadoopConf(),
        spark,
        emptyDeltaOptions(),
        snapshotPath,
        snapshot.schema(),
        new StructType(),
        new StructType(),
        new StructType(),
        new org.apache.spark.sql.sources.Filter[0],
        Map$.MODULE$.empty(),
        metadataTrackingLog,
        snapshotPath + "/_checkpoint",
        DeltaV2QueryContext$.MODULE$.empty());
  }

  private DeltaOptions emptyDeltaOptions() {
    return new DeltaOptions(Map$.MODULE$.empty(), spark.sessionState().conf());
  }

  @ParameterizedTest
  @CsvSource({"unsupportedVersion", "unsupportedReaderFeature", "writerOnlyFeature"})
  void fileChangesValidateProtocolsBeforeReturningFiles(String scenario, @TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    createEmptyTestTable(tablePath, "stream_protocol_" + System.nanoTime());
    DeltaV2TableManager tableManager =
        spy(
            DeltaV2TableManagerCache$.MODULE$.forTable(
                spark, tablePath, Collections.emptyMap(), Option.empty()));
    Snapshot snapshot =
        tableManager.loadLatestSnapshot(DeltaV2QueryContext$.MODULE$.empty(), false);
    String snapshotPath = snapshot.dataPath().toString();
    DeltaV2MicroBatchStream stream = createTestStream(tableManager, snapshot);
    Protocol protocol;
    if (scenario.equals("unsupportedVersion")) {
      protocol = Protocol$.MODULE$.apply(99, 7);
    } else {
      String readerFeatures =
          scenario.equals("unsupportedReaderFeature") ? "[\"unknownFeature\"]" : "[]";
      protocol =
          (Protocol)
              Action.fromJson(
                  "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,\"readerFeatures\":"
                      + readerFeatures
                      + ",\"writerFeatures\":[\"unknownFeature\"]}}");
    }
    Files.writeString(
        new File(tempDir, "_delta_log/00000000000000000001.json").toPath(),
        "{\"add\":{\"path\":\"data.parquet\",\"partitionValues\":{},\"size\":1,"
            + "\"modificationTime\":0,\"dataChange\":true}}\n"
            + protocol.json()
            + "\n");
    // A readable latest snapshot ensures only the per-commit check can reject version 1.
    Files.writeString(
        new File(tempDir, "_delta_log/00000000000000000002.json").toPath(),
        snapshot.protocol().json() + "\n");
    LogStore logStore = spy(tableManager.logStore());
    List<ClosableIterator<String>> readers = new ArrayList<>();
    doAnswer(
            invocation -> {
              @SuppressWarnings("unchecked")
              ClosableIterator<String> reader =
                  spy((ClosableIterator<String>) invocation.callRealMethod());
              readers.add(reader);
              return reader;
            })
        .when(logStore)
        .readAsIterator(any(FileStatus.class), any(Configuration.class));
    doReturn(logStore).when(tableManager).logStore();

    try {
      try (ClosableIterator<IndexedFile> changes =
          stream.getFileChanges(1L, DeltaSourceOffset.BASE_INDEX(), false, Optional.empty())) {
        assertTrue(readers.isEmpty(), "Commit validation must wait for iteration");
        if (scenario.equals("unsupportedVersion")) {
          InvalidProtocolVersionException error =
              assertThrows(InvalidProtocolVersionException.class, changes::hasNext);
          assertEquals(snapshotPath, error.tableNameOrPath());
        } else if (scenario.equals("unsupportedReaderFeature")) {
          DeltaUnsupportedTableFeatureException error =
              assertThrows(DeltaUnsupportedTableFeatureException.class, changes::hasNext);
          assertEquals("DELTA_UNSUPPORTED_FEATURES_FOR_READ", error.getErrorClass());
        } else {
          int files = 0;
          while (changes.hasNext()) {
            if (changes.next().hasFileAction()) {
              files++;
            }
          }
          assertEquals(1, files);
        }
      }
      assertFalse(readers.isEmpty());
      for (ClosableIterator<String> reader : readers) {
        verify(reader, atLeastOnce()).close();
      }
    } finally {
      stream.stop();
    }
  }

  @ParameterizedTest(name = "inMemory={0}, endAtLastCommitStart={1}")
  @CsvSource({"true, false", "true, true", "false, false", "false, true"})
  void fileChangesReadEachCommitOnceWhenItFitsInMemory(
      boolean inMemory, boolean endAtLastCommitStart, @TempDir File tempDir) throws Exception {
    int readsPerCommit = inMemory ? 1 : 2;
    // The production default keeps small commits in memory, and 0 streams every commit.
    withSQLConf(
        DeltaSQLConf.LOG_SIZE_IN_MEMORY_THRESHOLD().key(),
        inMemory ? DeltaSQLConf.LOG_SIZE_IN_MEMORY_THRESHOLD().defaultValueString() : "0",
        () -> checkCommitReads(readsPerCommit, endAtLastCommitStart, tempDir));
  }

  private void checkCommitReads(int readsPerCommit, boolean endAtLastCommitStart, File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    createEmptyTestTable(tablePath, "stream_reads_" + System.nanoTime());
    DeltaV2TableManager tableManager =
        spy(
            DeltaV2TableManagerCache$.MODULE$.forTable(
                spark, tablePath, Collections.emptyMap(), Option.empty()));
    Snapshot snapshot =
        tableManager.loadLatestSnapshot(DeltaV2QueryContext$.MODULE$.empty(), false);
    DeltaV2MicroBatchStream stream = createTestStream(tableManager, snapshot);
    long firstVersion = snapshot.version() + 1;
    long lastVersion = firstVersion + 1;
    spark.sql(String.format("INSERT INTO delta.`%s` VALUES (1, 'first')", tablePath));
    spark.sql(String.format("INSERT INTO delta.`%s` VALUES (2, 'second')", tablePath));
    String tableId = DeltaLog.forTable(spark, new Path(tablePath)).tableId();
    long baseIndex = DeltaSourceOffset.BASE_INDEX();
    DeltaSourceOffset lastCommitStart =
        new DeltaSourceOffset(tableId, lastVersion, baseIndex, /* isInitialSnapshot= */ false);
    LogStore logStore = spy(tableManager.logStore());
    List<String> readFiles = new ArrayList<>();
    doAnswer(
            invocation -> {
              readFiles.add(invocation.<FileStatus>getArgument(0).getPath().getName());
              return invocation.callRealMethod();
            })
        .when(logStore)
        .readAsIterator(any(FileStatus.class), any(Configuration.class));
    doReturn(logStore).when(tableManager).logStore();

    try {
      List<Long> fileVersions = new ArrayList<>();
      try (ClosableIterator<IndexedFile> changes =
          stream.getFileChanges(
              firstVersion,
              baseIndex,
              /* isInitialSnapshot= */ false,
              endAtLastCommitStart ? Optional.of(lastCommitStart) : Optional.empty())) {
        while (changes.hasNext()) {
          IndexedFile file = changes.next();
          if (file.hasFileAction()) {
            fileVersions.add(file.version());
          }
        }
      }
      assertEquals(
          endAtLastCommitStart ? List.of(firstVersion) : List.of(firstVersion, lastVersion),
          fileVersions.stream().distinct().collect(Collectors.toList()));
      // As in V1, a commit below the threshold is read once and replayed from memory, and a
      // larger one is read again. A batch that ends at the start of a commit also reads that
      // commit, so an error anywhere in it fails the batch.
      List<String> expected = new ArrayList<>();
      for (long version = firstVersion; version <= lastVersion; version++) {
        for (int read = 0; read < readsPerCommit; read++) {
          expected.add(String.format("%020d.json", version));
        }
      }
      assertEquals(expected, readFiles);
    } finally {
      stream.stop();
    }
  }

  @Test
  public void testLatestOffset_throwsUnsupportedOperationException(@TempDir File tempDir) {
    DeltaV2MicroBatchStream microBatchStream = createTestStream(tempDir);
    IllegalStateException exception =
        assertThrows(IllegalStateException.class, () -> microBatchStream.latestOffset());
  }

  @Test
  public void testInitialOffset_withInitialSnapshot(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_initial_snapshot_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Insert some data to create versions
    insertVersions(
        testTableName,
        /* numVersions= */ 3,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ false);

    // Create stream without startingVersion (emptyDeltaOptions)
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    // Get the latest version
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    long latestVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();

    // Call initialOffset - should create initial snapshot at latest version
    Offset initialOffset = stream.initialOffset();
    assertNotNull(initialOffset, "Initial offset should not be null");

    DeltaSourceOffset deltaOffset = (DeltaSourceOffset) initialOffset;
    assertEquals(
        latestVersion,
        deltaOffset.reservoirVersion(),
        "Initial offset should be at latest version");
    assertEquals(
        DeltaSourceOffset.BASE_INDEX(),
        deltaOffset.index(),
        "Initial offset should start at BASE_INDEX");
    assertTrue(
        deltaOffset.isInitialSnapshot(), "Initial offset should be marked as initial snapshot");
  }

  @Test
  public void testInitialOffset_returnsTheSameOffsetOnEachCall(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_idempotent_initial_offset_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    Offset initialOffset = stream.initialOffset();
    Offset firstEndOffset = stream.latestOffset(initialOffset, ReadLimit.allAvailable());
    assertNotNull(firstEndOffset);

    // MicroBatchExecution calls initialOffset again while constructing the first batch's scan.
    assertEquals(initialOffset, stream.initialOffset());

    // With no new data, a subsequent batch returns its start offset rather than null.
    assertEquals(firstEndOffset, stream.latestOffset(firstEndOffset, ReadLimit.allAvailable()));

    // A new commit does not move the initial offset.
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);
    assertEquals(initialOffset, stream.initialOffset());
  }

  private static Stream<Arguments> firstBatchReadLimits() {
    return Stream.of(
        Arguments.of(ReadLimit.maxFiles(1), 1), Arguments.of(ReadLimit.allAvailable(), 3));
  }

  /** Spark reruns batch 0 with a fresh initial offset but the original end offset. */
  @ParameterizedTest
  @MethodSource("firstBatchReadLimits")
  public void testPlanInputPartitions_rerunFirstBatchAfterNewCommits(
      ReadLimit limit, int expectedRows, @TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_replay_first_batch_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    insertVersions(
        tableName, /* numVersions= */ 3, /* rowsPerVersion= */ 1, /* includeEmptyVersion= */ false);

    DeltaV2MicroBatchStream stream = createStreamForReadingIds(tablePath, emptyDeltaOptions());
    Offset start;
    Offset end;
    List<Integer> plannedIds;
    try {
      start = stream.initialOffset();
      end = stream.latestOffset(start, limit);
      plannedIds = readIdsBetweenOffsets(stream, start, end);
      assertEquals(expectedRows, plannedIds.size());
    } finally {
      stream.stop();
    }

    sql("INSERT INTO %s VALUES (3, 'User3')", tableName);
    DeltaV2MicroBatchStream restarted = createStreamForReadingIds(tablePath, emptyDeltaOptions());
    try {
      Offset newStart = restarted.initialOffset();
      assertNotEquals(start, newStart);
      assertEquals(plannedIds, readIdsBetweenOffsets(restarted, newStart, end));
    } finally {
      restarted.stop();
    }
  }

  /** V1 reads the snapshot just before the end version, which already excludes the deleted row. */
  @Test
  public void testPlanInputPartitions_firstBatchMatchesV1AfterSkippedChangeCommits(
      @TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "test_first_batch_skip_change_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    insertVersions(
        tableName, /* numVersions= */ 3, /* rowsPerVersion= */ 1, /* includeEmptyVersion= */ false);

    DeltaOptions options = createDeltaOptions("skipChangeCommits", "true");
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    DeltaSource source = createDeltaSource(deltaLog, tablePath, options);
    DeltaV2MicroBatchStream stream = createStreamForReadingIds(tablePath, options);
    try {
      Offset start = stream.initialOffset();
      sql("OPTIMIZE %s", tableName);
      sql("DELETE FROM %s WHERE id = 0", tableName);

      Offset v1End = source.latestOffset(/* startOffset= */ null, ReadLimit.allAvailable());
      Offset end = stream.latestOffset(start, ReadLimit.allAvailable());
      compareOffsets(v1End, end, "firstBatchAfterSkippedChangeCommits");
      assertFalse(((DeltaSourceOffset) end).isInitialSnapshot());
      assertEquals(DeltaSourceOffset.BASE_INDEX(), ((DeltaSourceOffset) end).index());

      Dataset<Row> v1Rows = readSingleV1Scan(source, v1End);
      assertEquals(
          Arrays.asList(1, 2),
          v1Rows.collectAsList().stream()
              .map(row -> row.getInt(0))
              .sorted()
              .collect(Collectors.toList()));

      assertEquals(Arrays.asList(1, 2), readIdsBetweenOffsets(stream, start, end));
    } finally {
      stream.stop();
      source.stop();
    }
  }

  /** An append before the first offset request makes both rows inserts from snapshot 2. */
  @ParameterizedTest(name = "useV2={0}")
  @ValueSource(booleans = {false, true})
  public void testCdfFirstBatchUsesSnapshotAfterAppend(boolean useV2, @TempDir File tempDir)
      throws Exception {
    String path = tempDir.getAbsolutePath();
    String name = "test_cdc_first_batch_" + System.nanoTime();
    sql(
        "CREATE TABLE %s (id INT) USING delta LOCATION '%s' "
            + "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')",
        name, path);
    sql("INSERT INTO %s VALUES (0)", name);

    Map<String, String> options = Collections.singletonMap("readChangeFeed", "true");
    List<Row> rows = new ArrayList<>();
    if (useV2) {
      DeltaV2Table table = new DeltaV2Table(Identifier.of(new String[] {"default"}, name), path);
      DeltaV2Scan scan =
          asDeltaV2Scan(table.newScanBuilder(new CaseInsensitiveStringMap(options)).build());
      DeltaV2MicroBatchStream stream =
          (DeltaV2MicroBatchStream) scan.toMicroBatchStream(path + "/_checkpoint");
      try {
        Offset start = stream.initialOffset();
        DeltaSourceOffset end = firstEndAfterAppend(name, stream, start);
        StructType schema = scan.readSchema();
        for (InternalRow row : readRowsBetweenOffsets(stream, start, end)) {
          rows.add(
              RowFactory.create(
                  row.getInt(schema.fieldIndex("id")),
                  row.getUTF8String(schema.fieldIndex("_change_type")).toString(),
                  row.getLong(schema.fieldIndex("_commit_version"))));
        }
      } finally {
        stream.stop();
      }
    } else {
      DeltaSource source =
          createDeltaSource(
              DeltaLog.forTable(spark, new Path(path)), path, createDeltaOptions(options));
      try {
        DeltaSourceOffset end = firstEndAfterAppend(name, source, /* start= */ null);
        rows.addAll(
            readSingleV1Scan(source, end)
                .select("id", "_change_type", "_commit_version")
                .collectAsList());
      } finally {
        source.stop();
      }
    }
    rows.sort(Comparator.comparingInt(row -> row.getInt(0)));
    assertEquals(
        Arrays.asList(RowFactory.create(0, "insert", 2L), RowFactory.create(1, "insert", 2L)),
        rows);
  }

  private static DeltaSourceOffset firstEndAfterAppend(
      String name, SupportsAdmissionControl source, Offset start) {
    sql("INSERT INTO %s VALUES (1)", name);
    DeltaSourceOffset end =
        (DeltaSourceOffset) source.latestOffset(start, ReadLimit.allAvailable());
    assertFalse(end.isInitialSnapshot());
    assertEquals(DeltaSourceOffset.BASE_INDEX(), end.index());
    return end;
  }

  @Test
  public void testLatestOffset_afterRerunOfUncommittedFirstBatch_noNewData(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_rerun_first_batch_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream firstRun =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    Offset firstEndOffset;
    try {
      firstEndOffset = firstRun.latestOffset(firstRun.initialOffset(), ReadLimit.allAvailable());
    } finally {
      firstRun.stop();
    }
    assertNotNull(firstEndOffset);

    // On restart, Spark reruns the uncommitted first batch: it calls initialOffset() on the new
    // source, then asks for the next batch from the first batch's end offset.
    DeltaV2MicroBatchStream restarted =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    try {
      restarted.initialOffset();
      // With no new data, the source returns the start offset, as V1 does, and not null.
      assertEquals(
          firstEndOffset, restarted.latestOffset(firstEndOffset, ReadLimit.allAvailable()));
    } finally {
      restarted.stop();
    }

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    assertEquals(
        firstEndOffset, deltaSource.latestOffset(firstEndOffset, ReadLimit.allAvailable()));
  }

  @Test
  public void testLatestOffset_afterRerunOfUncommittedFirstBatch_availableNowBoundHolds(
      @TempDir File tempDir) throws Exception {
    // Pin the async-update staleness limit to 0 so each lookup reads a fresh snapshot; with a
    // positive limit the bounded lookup after the append could reuse the pre-append snapshot and
    // pass even without the bound.
    withSQLConf(
        DeltaSQLConf.DELTA_ASYNC_UPDATE_STALENESS_TIME_LIMIT().key(),
        "0",
        () -> {
          String testTablePath = tempDir.getAbsolutePath();
          String testTableName = "test_rerun_first_batch_an_" + System.nanoTime();
          createEmptyTestTable(testTablePath, testTableName);
          insertVersions(
              testTableName,
              /* numVersions= */ 1,
              /* rowsPerVersion= */ 1,
              /* includeEmptyVersion= */ false);

          Configuration hadoopConf = new Configuration();
          PathBasedSnapshotManager snapshotManager =
              new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
          DeltaV2MicroBatchStream firstRun =
              createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
          Offset firstEndOffset;
          try {
            firstEndOffset =
                firstRun.latestOffset(firstRun.initialOffset(), ReadLimit.allAvailable());
          } finally {
            firstRun.stop();
          }
          assertNotNull(firstEndOffset);

          // Restart under Trigger.AvailableNow and capture the bound while there is no new data.
          DeltaV2MicroBatchStream restarted =
              createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
          try {
            restarted.initialOffset();
            restarted.prepareForTriggerAvailableNow();
            // The first call captures the bound: with no new data, the next batch after the rerun
            // of batch 0 returns its start offset, batch 0's saved end offset.
            assertEquals(
                firstEndOffset, restarted.latestOffset(firstEndOffset, ReadLimit.allAvailable()));

            // A commit that lands after the bound was captured must not extend this run.
            insertVersions(
                testTableName,
                /* numVersions= */ 1,
                /* rowsPerVersion= */ 1,
                /* includeEmptyVersion= */ false);
            assertEquals(
                firstEndOffset, restarted.latestOffset(firstEndOffset, ReadLimit.allAvailable()));
          } finally {
            restarted.stop();
          }

          // Control: without the AvailableNow bound the stream sees the new commit and advances
          // past batch 0's end, so the assertions above guard the bound, not just missing data.
          PathBasedSnapshotManager freshManager =
              new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
          DeltaV2MicroBatchStream unbounded =
              createTestStreamWithDefaults(freshManager, hadoopConf, emptyDeltaOptions());
          try {
            Offset advanced = unbounded.latestOffset(firstEndOffset, ReadLimit.allAvailable());
            assertNotNull(advanced, "the unbounded stream should see the new commit");
            assertNotEquals(
                firstEndOffset, advanced, "the unbounded stream should advance past batch 0's end");
          } finally {
            unbounded.stop();
          }
        });
  }

  @Test
  public void testLatestOffset_unsupportedProtocolFailsLikeV1(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_unsupported_protocol_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    Configuration hadoopConf = new Configuration();
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(
            new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf)),
            hadoopConf,
            emptyDeltaOptions());
    Offset firstEndOffset = stream.latestOffset(stream.initialOffset(), ReadLimit.allAvailable());

    // A later commit sets a reader version that Kernel rejects. The stream must fail with V1's
    // error.
    assertFailsLikeV1OnUnsupportedProtocol(
        tempDir, () -> stream.latestOffset(firstEndOffset, ReadLimit.allAvailable()));
  }

  @Test
  public void testPlanInputPartitions_unsupportedProtocolFailsLikeV1(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_plan_unsupported_protocol_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    Configuration hadoopConf = new Configuration();
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(
            new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf)),
            hadoopConf,
            createDeltaOptions("startingVersion", "0"));
    Offset startOffset = stream.initialOffset();
    Offset endOffset = stream.latestOffset(startOffset, ReadLimit.allAvailable());
    // The batch ends after version 1, at the start of version 2, which is newer than the version
    // that the stream started at, so planning the batch loads the latest snapshot.
    assertEquals(2L, ((DeltaSourceOffset) endOffset).reservoirVersion());

    // A commit after `latestOffset` sets a reader version that Kernel rejects. Planning the batch
    // must fail with V1's error.
    assertFailsLikeV1OnUnsupportedProtocol(
        tempDir, () -> stream.planInputPartitions(startOffset, endOffset));
  }

  @Test
  public void testInitialOffset_unsupportedProtocolFailsLikeV1(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_initial_unsupported_protocol_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    // With the protocol check of the starting version off, `initialOffset` checks that the
    // version exists, which loads the latest snapshot.
    withSQLConf(
        DeltaSQLConf.FAST_DROP_FEATURE_STREAMING_ALWAYS_VALIDATE_PROTOCOL().key(),
        "false",
        () -> {
          Configuration hadoopConf = new Configuration();
          DeltaV2MicroBatchStream stream =
              createTestStreamWithDefaults(
                  new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf)),
                  hadoopConf,
                  createDeltaOptions("startingVersion", "1"));

          // A commit before the stream starts sets a reader version that Kernel rejects.
          assertFailsLikeV1OnUnsupportedProtocol(tempDir, stream::initialOffset);
        });
  }

  @Test
  public void testInitialOffset_startingTimestamp_unsupportedProtocolFailsLikeV1(
      @TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_initial_ts_unsupported_protocol_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    String beforeVersion1 = new Timestamp(System.currentTimeMillis()).toString();
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    // A starting timestamp makes `initialOffset` look up the commit at that time, which loads the
    // latest snapshot.
    Configuration hadoopConf = new Configuration();
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(
            new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf)),
            hadoopConf,
            createDeltaOptions("startingTimestamp", beforeVersion1));

    // A commit before the stream starts sets a reader version that Kernel rejects.
    assertFailsLikeV1OnUnsupportedProtocol(tempDir, stream::initialOffset);
  }

  @Test
  public void testValidateCDFEnabled_unsupportedProtocolFailsLikeV1(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_cdf_check_unsupported_protocol_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 1,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);
    Configuration hadoopConf = new Configuration();
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(
            new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf)),
            hadoopConf,
            emptyDeltaOptions());

    // The start version check skips a version that does not exist yet, but a start version whose
    // protocol Kernel rejects must fail with V1's error.
    assertFailsLikeV1OnUnsupportedProtocol(tempDir, () -> stream.validateCDFEnabledOnTable(2L));
  }

  @Test
  public void testLatestOffset_columnMappingRestart_unsupportedProtocolFailsLikeV1(
      @TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_cm_restart_unsupported_protocol_" + System.nanoTime();
    // Version 0 creates a column-mapping table and version 1 inserts rows.
    createSchemaEvolutionTestTable(testTablePath, testTableName);
    Configuration hadoopConf = new Configuration();
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(
            new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf)),
            hadoopConf,
            emptyDeltaOptions());
    String tableId = DeltaLog.forTable(spark, testTablePath).tableId();
    Files.writeString(
        new File(tempDir, "_delta_log/00000000000000000002.json").toPath(),
        "{\"protocol\":{\"minReaderVersion\":4,\"minWriterVersion\":2}}\n");

    // A restart in version 2 checks the column-mapping schema at version 2. Its snapshot needs a
    // reader version that Kernel rejects, so the check fails, with V1's protocol error as the
    // cause, as in V1.
    DeltaSourceOffset restartOffset = new DeltaSourceOffset(tableId, 2L, 0L, false);
    DeltaAnalysisException error =
        assertThrows(
            DeltaAnalysisException.class,
            () -> stream.latestOffset(restartOffset, ReadLimit.allAvailable()));
    assertEquals("DELTA_STREAMING_CHECK_COLUMN_MAPPING_NO_SNAPSHOT", error.getCondition());
    InvalidProtocolVersionException cause =
        assertInstanceOf(InvalidProtocolVersionException.class, error.getCause());
    assertEquals(4, cause.readerRequiredVersion());
  }

  @Test
  public void testInitialOffset_noDataRemainsFirstBatch(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_initial_offset_no_data_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    scala.collection.immutable.Map<String, String> scalaOptions =
        Map$.MODULE$.<String, String>empty().updated("startingVersion", "latest");
    DeltaOptions options = new DeltaOptions(scalaOptions, spark.sessionState().conf());
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, options);

    Offset initialOffset = stream.initialOffset();
    assertNull(stream.latestOffset(initialOffset, ReadLimit.allAvailable()));

    Offset cachedInitialOffset = stream.initialOffset();
    assertEquals(initialOffset, cachedInitialOffset);
    assertNull(stream.latestOffset(cachedInitialOffset, ReadLimit.allAvailable()));
  }

  @Test
  public void testDeserializeOffset_ValidJson(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    String tableId = deltaLog.tableId();
    DeltaSourceOffset expected = new DeltaSourceOffset(tableId, 5L, 10L, false);
    String json = org.apache.spark.sql.delta.util.JsonUtils.mapper().writeValueAsString(expected);

    Offset result = stream.deserializeOffset(json);
    DeltaSourceOffset actual = (DeltaSourceOffset) result;

    assertEquals(expected.reservoirId(), actual.reservoirId());
    assertEquals(expected.reservoirVersion(), actual.reservoirVersion());
    assertEquals(expected.index(), actual.index());
    assertEquals(expected.isInitialSnapshot(), actual.isInitialSnapshot());
  }

  @Test
  public void testDeserializeOffset_MismatchedTableId(@TempDir File tempDir) throws Exception {
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);

    // Create offset with wrong tableId
    String wrongTableId = "wrong-table-id";
    DeltaSourceOffset offset =
        new DeltaSourceOffset(
            wrongTableId,
            /* reservoirVersion= */ 1L,
            /* index= */ 0L,
            /* isInitialSnapshot= */ false);
    String json = JsonUtils.mapper().writeValueAsString(offset);
    RuntimeException exception =
        assertThrows(RuntimeException.class, () -> stream.deserializeOffset(json));

    assertTrue(
        exception
            .getMessage()
            .contains("streaming query was reading from an unexpected Delta table"));
  }

  @Test
  public void testDeserializeOffset_InvalidJson(@TempDir File tempDir) {
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);
    String invalidJson = "{this is not valid json}";
    assertThrows(RuntimeException.class, () -> stream.deserializeOffset(invalidJson));
  }

  @Test
  public void testDeserializeOffset_WithInitialSnapshot(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    String tableId = deltaLog.tableId();
    long baseIndex = DeltaSourceOffset.BASE_INDEX();
    DeltaSourceOffset expected =
        new DeltaSourceOffset(
            tableId, /* reservoirVersion= */ 0L, baseIndex, /* isInitialSnapshot= */ true);
    String json = org.apache.spark.sql.delta.util.JsonUtils.mapper().writeValueAsString(expected);

    Offset result = stream.deserializeOffset(json);
    DeltaSourceOffset actual = (DeltaSourceOffset) result;

    assertTrue(actual.isInitialSnapshot());
    assertEquals(0L, actual.reservoirVersion());
    assertEquals(baseIndex, actual.index());
  }

  @Test
  public void testCommit_NoOp(@TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(tablePath));
    String tableId = deltaLog.tableId();
    DeltaSourceOffset offset = new DeltaSourceOffset(tableId, 1L, 0L, false);

    assertDoesNotThrow(() -> stream.commit(offset));
  }

  @Test
  public void testStop_NoOp(@TempDir File tempDir) {
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);
    assertDoesNotThrow(() -> stream.stop());
  }

  // ================================================================================================
  // Tests for initialOffset parity between DSv1 and DSv2
  // ================================================================================================

  @ParameterizedTest
  @MethodSource("initialOffsetParameters")
  public void testInitialOffset_firstBatchParity(
      String startingVersion,
      ReadLimitConfig limitConfig,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_initial_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ false);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    ReadLimit readLimit = limitConfig.toReadLimit();
    DeltaOptions options;
    if (startingVersion == null) {
      options = emptyDeltaOptions();
    } else {
      scala.collection.immutable.Map<String, String> scalaMap =
          Map$.MODULE$.<String, String>empty().updated("startingVersion", startingVersion);
      options = new DeltaOptions(scalaMap, spark.sessionState().conf());
    }

    // DSv1
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath, options);
    // DSv1 sources don't have an initialOffset() method.
    // Batch 0 is called with startOffset=null.
    Offset dsv1Offset = deltaSource.latestOffset(/* startOffset= */ null, readLimit);

    // DSv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, options);
    Offset initialOffset = stream.initialOffset();
    Offset dsv2Offset = stream.latestOffset(initialOffset, readLimit);

    compareOffsets(dsv1Offset, dsv2Offset, testDescription);
  }

  /** Provides test parameters for the initialOffset parity test. */
  private static Stream<Arguments> initialOffsetParameters() {
    return Stream.of(
        // Initial snapshot cases (no startingVersion)
        Arguments.of(null, ReadLimitConfig.noLimit(), "InitialSnapshot_NoLimit"),
        Arguments.of(null, ReadLimitConfig.maxFiles(5), "InitialSnapshot_MaxFiles"),
        Arguments.of(null, ReadLimitConfig.maxBytes(1000), "InitialSnapshot_MaxBytes"),
        // Specific version cases
        Arguments.of("0", ReadLimitConfig.noLimit(), "NoLimit1"),
        Arguments.of("1", ReadLimitConfig.noLimit(), "NoLimit2"),
        Arguments.of("3", ReadLimitConfig.noLimit(), "NoLimit3"),
        Arguments.of("latest", ReadLimitConfig.noLimit(), "LatestNoLimit"),
        Arguments.of("latest", ReadLimitConfig.maxFiles(1000), "LatestMaxFiles"),
        Arguments.of("latest", ReadLimitConfig.maxBytes(1000), "LatestMaxBytes"),
        Arguments.of("0", ReadLimitConfig.maxFiles(5), "MaxFiles1"),
        Arguments.of("1", ReadLimitConfig.maxFiles(10), "MaxFiles2"),
        Arguments.of("0", ReadLimitConfig.maxBytes(1000), "MaxBytes1"),
        Arguments.of("1", ReadLimitConfig.maxBytes(2000), "MaxBytes2"));
  }

  // ================================================================================================
  // Tests for getFileChanges parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Parameterized test that verifies parity between DSv1 DeltaSource.getFileChanges and DSv2
   * DeltaV2MicroBatchStream.getFileChanges using Delta Kernel APIs.
   *
   * <p>Tests both regular delta log streaming and initial snapshot scenarios.
   *
   * <p>TODO(#5319): consider adding a test similar to SparkGoldenTableTest.java.
   *
   * <p>TODO(#5318): add tests for ccv2 tables once we fully support them.
   */
  @ParameterizedTest
  @MethodSource("getFileChangesParameters")
  public void testGetFileChanges(
      long fromVersion,
      long fromIndex,
      boolean isInitialSnapshot,
      Optional<Long> endVersion,
      Optional<Long> endIndex,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    // Use unique table name per test instance to avoid conflicts
    String testTableName =
        "test_file_changes_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Create 5 versions of data (versions 1-5, version 0 is the CREATE TABLE)
    // Insert 100 rows per commit to potentially trigger multiple batches
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 100,
        /* includeEmptyVersion= */ false);

    // dsv1 DeltaSource
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);

    Option<DeltaSourceOffset> scalaEndOffset = Option.empty();
    if (endVersion.isPresent()) {
      long offsetIndex = endIndex.orElse(DeltaSourceOffset.END_INDEX());
      scalaEndOffset =
          Option.apply(
              new DeltaSourceOffset(
                  deltaLog.tableId(), endVersion.get(), offsetIndex, isInitialSnapshot));
    }
    ClosableIterator<IndexedFile> deltaChanges =
        deltaSource.getFileChanges(
            fromVersion,
            fromIndex,
            isInitialSnapshot,
            scalaEndOffset,
            /* verifyMetadataAction= */ true);
    List<IndexedFile> deltaFilesList = new ArrayList<>();
    while (deltaChanges.hasNext()) {
      deltaFilesList.add(deltaChanges.next());
    }
    deltaChanges.close();

    // Delta V2 micro-batch stream
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    Optional<DeltaSourceOffset> endOffsetOption = ScalaUtils.toJavaOptional(scalaEndOffset);
    try (ClosableIterator<IndexedFile> kernelChanges =
        stream.getFileChanges(fromVersion, fromIndex, isInitialSnapshot, endOffsetOption)) {
      List<IndexedFile> kernelFilesList = new ArrayList<>();
      while (kernelChanges.hasNext()) {
        kernelFilesList.add(kernelChanges.next());
      }
      compareFileChangesAndStats(deltaFilesList, kernelFilesList);
    }
  }

  /** Provides test parameters for the parameterized getFileChanges test. */
  private static Stream<Arguments> getFileChangesParameters() {
    boolean notInitialSnapshot = false;
    boolean isInitialSnapshot = true;
    long BASE_INDEX = DeltaSourceOffset.BASE_INDEX();
    long END_INDEX = DeltaSourceOffset.END_INDEX();
    Optional<Long> noEndVersion = Optional.empty();
    Optional<Long> noEndIndex = Optional.empty();

    // Arguments: (fromVersion, fromIndex, isInitialSnapshot, endVersion, endIndex, testDescription)
    return Stream.of(
        // With FromVersion: start with BASE_INDEX, no endVersion
        Arguments.of(
            0L, BASE_INDEX, notInitialSnapshot, noEndVersion, noEndIndex, "With FromVersion 1"),
        Arguments.of(
            3L, BASE_INDEX, notInitialSnapshot, noEndVersion, noEndIndex, "With FromVersion 2"),

        // With FromIndex: start with specific fromIndex, no endVersion
        Arguments.of(0L, 0L, notInitialSnapshot, noEndVersion, noEndIndex, "With FromIndex 1"),
        Arguments.of(1L, 5L, notInitialSnapshot, noEndVersion, noEndIndex, "With FromIndex 2"),

        // With EndVersion
        Arguments.of(
            1L, BASE_INDEX, notInitialSnapshot, Optional.of(3L), noEndIndex, "With EndVersion 1"),
        Arguments.of(
            1L,
            BASE_INDEX,
            notInitialSnapshot,
            Optional.of(2L),
            Optional.of(5L),
            "With EndVersion 2"),
        Arguments.of(
            1L,
            5L,
            notInitialSnapshot,
            Optional.of(3L),
            Optional.of(END_INDEX),
            "With EndVersion 3"),
        Arguments.of(
            1L,
            END_INDEX,
            notInitialSnapshot,
            Optional.of(2L),
            Optional.of(END_INDEX),
            "With EndVersion 4"),

        // Empty Range
        Arguments.of(2L, 50L, notInitialSnapshot, Optional.of(2L), Optional.of(40L), "Empty Range"),

        // Initial Snapshot: snapshot only (no subsequent delta changes to combine)
        Arguments.of(
            0L,
            BASE_INDEX,
            isInitialSnapshot,
            noEndVersion,
            noEndIndex,
            "InitialSnapshot_Version0_NoDelta"),
        Arguments.of(
            2L,
            BASE_INDEX,
            isInitialSnapshot,
            noEndVersion,
            noEndIndex,
            "InitialSnapshot_Version2_NoDelta"),

        // Initial Snapshot: snapshot + delta changes (tests combine logic)
        // Note: These assume the table has 5 versions (latest=5), so snapshot at version 0-2 will
        // have delta changes to combine
        Arguments.of(
            0L,
            BASE_INDEX,
            isInitialSnapshot,
            Optional.of(5L),
            Optional.of(END_INDEX),
            "InitialSnapshot_Version0_WithDelta_ToEnd"),
        Arguments.of(
            1L,
            BASE_INDEX,
            isInitialSnapshot,
            Optional.of(3L),
            Optional.of(END_INDEX),
            "InitialSnapshot_Version1_WithDelta_ToVersion3"),
        Arguments.of(
            2L,
            BASE_INDEX,
            isInitialSnapshot,
            Optional.of(4L),
            noEndIndex,
            "InitialSnapshot_Version2_WithDelta_ToVersion4"),

        // Initial Snapshot: with specific endIndex
        Arguments.of(
            0L,
            BASE_INDEX,
            isInitialSnapshot,
            Optional.of(2L),
            Optional.of(5L),
            "InitialSnapshot_Version0_WithEndIndex"),

        // Initial Snapshot: at latest version (latestVersion == fromVersion, no delta to combine)
        Arguments.of(
            5L,
            BASE_INDEX,
            isInitialSnapshot,
            noEndVersion,
            noEndIndex,
            "InitialSnapshot_LatestVersion_NoDelta"),
        Arguments.of(
            5L,
            1L,
            isInitialSnapshot,
            Optional.of(5L),
            Optional.of(3L),
            "InitialSnapshot_MidSnapshotRange"));
  }

  // ================================================================================================
  // Tests for getFileChangesWithRateLimit parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Test that verifies parity between DSv1 DeltaSource.getFileChangesWithRateLimit and DSv2
   * DeltaV2MicroBatchStream.getFileChangesWithRateLimit.
   *
   * <p>Tests both regular delta log streaming and initial snapshot scenarios with rate limiting.
   */
  @ParameterizedTest
  @MethodSource("getFileChangesWithRateLimitParameters")
  public void testGetFileChangesWithRateLimit(
      long fromVersion,
      boolean isInitialSnapshot,
      Optional<Integer> maxFiles,
      Optional<Long> maxBytes,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_rate_limit_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Create 5 versions with 10 rows each (versions 1-5)
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ false);

    // dsv1 DeltaSource
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    DeltaOptions options = emptyDeltaOptions();

    Optional<DeltaSource.AdmissionLimits> dsv1Limits =
        createAdmissionLimits(deltaSource, maxFiles, maxBytes);

    ClosableIterator<IndexedFile> deltaChanges =
        deltaSource.getFileChangesWithRateLimit(
            fromVersion,
            DeltaSourceOffset.BASE_INDEX(),
            isInitialSnapshot,
            ScalaUtils.toScalaOption(dsv1Limits));
    List<IndexedFile> deltaFilesList = new ArrayList<>();
    while (deltaChanges.hasNext()) {
      deltaFilesList.add(deltaChanges.next());
    }
    deltaChanges.close();

    // Delta V2 micro-batch stream
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    // We need a separate AdmissionLimits object for DSv2 because the method is stateful.
    Optional<DeltaSource.AdmissionLimits> dsv2Limits =
        createAdmissionLimits(deltaSource, maxFiles, maxBytes);

    try (ClosableIterator<IndexedFile> kernelChanges =
        stream.getFileChangesWithRateLimit(
            fromVersion, DeltaSourceOffset.BASE_INDEX(), isInitialSnapshot, dsv2Limits)) {
      List<IndexedFile> kernelFilesList = new ArrayList<>();
      while (kernelChanges.hasNext()) {
        kernelFilesList.add(kernelChanges.next());
      }
      compareFileChangesAndStats(deltaFilesList, kernelFilesList);
    }
  }

  /** Provides test parameters for the parameterized getFileChangesWithRateLimit test. */
  private static Stream<Arguments> getFileChangesWithRateLimitParameters() {
    boolean notInitialSnapshot = false;
    boolean isInitialSnapshot = true;
    Optional<Integer> noMaxFiles = Optional.empty();
    Optional<Long> noMaxBytes = Optional.empty();

    // Arguments: (fromVersion, isInitialSnapshot, maxFiles, maxBytes, testDescription)
    return Stream.of(
        // Regular delta log streaming (not initial snapshot)
        Arguments.of(0L, notInitialSnapshot, noMaxFiles, noMaxBytes, "DeltaLog_NoLimits"),
        Arguments.of(0L, notInitialSnapshot, Optional.of(5), noMaxBytes, "DeltaLog_MaxFiles"),
        Arguments.of(0L, notInitialSnapshot, noMaxFiles, Optional.of(5000L), "DeltaLog_MaxBytes"),
        Arguments.of(
            0L,
            notInitialSnapshot,
            Optional.of(10),
            Optional.of(10000L),
            "DeltaLog_MaxFilesAndMaxBytes"),

        // Initial snapshot with rate limiting
        Arguments.of(
            0L, isInitialSnapshot, noMaxFiles, noMaxBytes, "InitialSnapshot_Version0_NoLimits"),
        Arguments.of(
            0L, isInitialSnapshot, Optional.of(5), noMaxBytes, "InitialSnapshot_Version0_MaxFiles"),
        Arguments.of(
            0L,
            isInitialSnapshot,
            noMaxFiles,
            Optional.of(5000L),
            "InitialSnapshot_Version0_MaxBytes"),
        Arguments.of(
            0L,
            isInitialSnapshot,
            Optional.of(10),
            Optional.of(10000L),
            "InitialSnapshot_Version0_MaxFilesAndMaxBytes"),
        Arguments.of(
            2L, isInitialSnapshot, Optional.of(5), noMaxFiles, "InitialSnapshot_Version2_MaxFiles"),
        Arguments.of(
            2L,
            isInitialSnapshot,
            noMaxFiles,
            Optional.of(3000L),
            "InitialSnapshot_Version2_MaxBytes"));
  }

  /** Package-private so CDC tests can reuse without duplication. */
  static void compareFileChanges(
      List<IndexedFile> deltaSourceFiles, List<IndexedFile> kernelFiles) {
    assertEquals(
        deltaSourceFiles.size(),
        kernelFiles.size(),
        String.format(
            "Number of file changes should match between dsv1 (%d) and dsv2 (%d)",
            deltaSourceFiles.size(), kernelFiles.size()));

    for (int i = 0; i < deltaSourceFiles.size(); i++) {
      IndexedFile deltaFile = deltaSourceFiles.get(i);
      IndexedFile kernelFile = kernelFiles.get(i);

      assertEquals(
          deltaFile.version(),
          kernelFile.version(),
          String.format(
              "Version mismatch at index %d: dsv1=%d, dsv2=%d",
              i, deltaFile.version(), kernelFile.version()));

      assertEquals(
          deltaFile.index(),
          kernelFile.index(),
          String.format(
              "Index mismatch at index %d: dsv1=%d, dsv2=%d",
              i, deltaFile.index(), kernelFile.index()));

      FileAction deltaAction = deltaFile.getFileAction();
      FileAction kernelAction = kernelFile.getFileAction();
      assertEquals(
          deltaAction != null ? deltaAction.getClass() : null,
          kernelAction != null ? kernelAction.getClass() : null,
          "File action type mismatch at index " + i);
      assertEquals(
          deltaAction != null ? deltaAction.path() : null,
          kernelAction != null ? kernelAction.path() : null,
          "File path mismatch at index " + i);
    }
  }

  /**
   * Like {@link #compareFileChanges}, and also checks that dsv1 and dsv2 keep the same {@code
   * AddFile.stats} (both clear them). Not for CDC, where dsv2 keeps the stats.
   */
  private static void compareFileChangesAndStats(
      List<IndexedFile> deltaSourceFiles, List<IndexedFile> kernelFiles) {
    compareFileChanges(deltaSourceFiles, kernelFiles);
    for (int i = 0; i < deltaSourceFiles.size(); i++) {
      AddFile deltaAdd = deltaSourceFiles.get(i).add();
      AddFile kernelAdd = kernelFiles.get(i).add();
      assertEquals(
          deltaAdd != null ? deltaAdd.stats() : null,
          kernelAdd != null ? kernelAdd.stats() : null,
          "AddFile stats mismatch at index " + i);
    }
  }

  /**
   * Checks that dsv2 getSnapshotAt returns the same in-commit timestamp as dsv1, and that the
   * initial-snapshot read of getFileChanges gives the same files. Without a CRC file, the Kernel
   * must read the in-commit timestamp from the commit file.
   */
  @ParameterizedTest(name = "ict={0}, withCrc={1}")
  @CsvSource({"true, true", "true, false", "false, true"})
  public void getSnapshotAtReturnsInCommitTimestampLikeDsv1(
      boolean ictEnabled, boolean withCrc, @TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_snapshot_ict_" + System.nanoTime();
    sql(
        "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'"
            + " TBLPROPERTIES ('delta.enableInCommitTimestamps' = '%s')",
        testTableName, testTablePath, ictEnabled);
    insertVersions(
        testTableName,
        /* numVersions= */ 2,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ false);
    long version = 2L;
    java.nio.file.Path crcFile =
        java.nio.file.Paths.get(testTablePath, "_delta_log", String.format("%020d.crc", version));
    assertTrue(Files.exists(crcFile), "Expected a CRC file at " + crcFile);
    if (!withCrc) {
      Files.delete(crcFile);
    }

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    Option<Object> expectedTimestamp =
        ictEnabled
            ? Option.apply(
                (Object)
                    deltaLog
                        .history()
                        .getHistory(version, scala.Option.apply(version), scala.Option.empty())
                        .apply(0)
                        .timestamp()
                        .getTime())
            : Option.empty();

    // dsv1
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    scala.Tuple2<scala.collection.Iterator<IndexedFile>, Option<Object>> dsv1Snapshot =
        deltaSource.getSnapshotAt(version);
    assertEquals(expectedTimestamp, dsv1Snapshot._2(), "dsv1 in-commit timestamp");
    List<IndexedFile> dsv1SnapshotFiles = drain(dsv1Snapshot._1());
    List<IndexedFile> dsv1Changes;
    try (ClosableIterator<IndexedFile> changes =
        deltaSource.getFileChanges(
            version,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ true,
            /* endOffset= */ Option.empty(),
            /* verifyMetadataAction= */ true)) {
      dsv1Changes = drain(changes);
    }

    // dsv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    scala.Tuple2<scala.collection.Iterator<IndexedFile>, Option<Object>> dsv2Snapshot =
        stream.getSnapshotAt(version);
    assertEquals(expectedTimestamp, dsv2Snapshot._2(), "dsv2 in-commit timestamp");
    compareFileChanges(dsv1SnapshotFiles, drain(dsv2Snapshot._1()));
    try (ClosableIterator<IndexedFile> dsv2Changes =
        stream.getFileChanges(
            version,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ true,
            /* endOffset= */ Optional.empty())) {
      compareFileChanges(dsv1Changes, drain(dsv2Changes));
    }
  }

  private static List<IndexedFile> drain(scala.collection.Iterator<IndexedFile> files) {
    List<IndexedFile> result = new ArrayList<>();
    while (files.hasNext()) {
      result.add(files.next());
    }
    return result;
  }

  // ================================================================================================
  // Tests for commits with no data file changes
  // ================================================================================================

  /**
   * Parameterized test that verifies both DSv1 and DSv2 handle commits with no ADD or REMOVE
   * actions correctly. Such commits only contain METADATA, PROTOCOL, or other non-data changes.
   */
  @ParameterizedTest
  @MethodSource("emptyVersionScenarios")
  public void testGetFileChanges_emptyVersions(
      ScenarioSetup scenarioSetup,
      List<Long> expectedEmptyVersions,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_empty_versions_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Execute the scenario-specific setup
    scenarioSetup.setup(testTableName, tempDir);

    // Read from version 0 (start of the table) to capture all changes
    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    boolean isInitialSnapshot = false;
    Option<DeltaSourceOffset> endOffset = Option.empty();

    // Test DSv1 DeltaSource
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);

    ClosableIterator<IndexedFile> deltaChanges =
        deltaSource.getFileChanges(
            fromVersion, fromIndex, isInitialSnapshot, endOffset, /* verifyMetadataAction= */ true);
    List<IndexedFile> deltaFilesList = new ArrayList<>();
    while (deltaChanges.hasNext()) {
      deltaFilesList.add(deltaChanges.next());
    }
    deltaChanges.close();

    // Test Delta V2 micro-batch stream
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    try (ClosableIterator<IndexedFile> kernelChanges =
        stream.getFileChanges(
            fromVersion, fromIndex, isInitialSnapshot, ScalaUtils.toJavaOptional(endOffset))) {
      List<IndexedFile> kernelFilesList = new ArrayList<>();
      while (kernelChanges.hasNext()) {
        kernelFilesList.add(kernelChanges.next());
      }

      // Compare results
      compareFileChangesAndStats(deltaFilesList, kernelFilesList);
    }
  }

  /** Provides test scenarios with various types of empty versions (no ADD/REMOVE actions). */
  private static Stream<Arguments> emptyVersionScenarios() {
    return Stream.of(
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
                  sql("ALTER TABLE %s SET TBLPROPERTIES ('test.property' = 'value1')", tableName);
                  sql("INSERT INTO %s VALUES (3, 'User3')", tableName);
                },
            Arrays.asList(2L),
            "Single metadata-only version"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1')", tableName);
                  sql("ALTER TABLE %s SET TBLPROPERTIES ('p1' = 'v1')", tableName);
                  sql("ALTER TABLE %s SET TBLPROPERTIES ('p2' = 'v2')", tableName);
                  sql("ALTER TABLE %s SET TBLPROPERTIES ('p3' = 'v3')", tableName);
                },
            Arrays.asList(2L),
            "Multiple consecutive metadata-only versions"));
  }

  @Test
  public void testGetFileChanges_lazyLoading(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_lazy_loading_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Keep both rows in one file so DELETE rewrites a file instead of only removing one.
    for (int version = 1; version <= 3; version++) {
      sql(
          "INSERT INTO %s SELECT /*+ COALESCE(1) */ id, 'User' "
              + "FROM VALUES (%d), (%d) AS t(id)",
          testTableName, 2 * version - 1, 2 * version);
    }

    sql("DELETE FROM %s WHERE id = 1", testTableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    // The later DELETE must not prevent iteration over the earlier valid commits.
    try (ClosableIterator<IndexedFile> changes =
        stream.getFileChanges(
            /* fromVersion= */ 0L,
            /* fromIndex= */ DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* endOffset= */ Optional.empty())) {
      // The starting position excludes version 0's BEGIN marker, and CREATE adds no files.
      assertSentinel(changes, 0L, DeltaSourceOffset.END_INDEX());
      for (int version = 1; version <= 3; version++) {
        assertSingleFileCommit(changes, version);
      }

      DeltaUnsupportedOperationException deleteException =
          assertThrows(
              DeltaUnsupportedOperationException.class,
              () -> {
                if (changes.hasNext()) {
                  changes.next();
                }
              },
              "Advancing to version 4 must reject the DELETE before returning an entry");
      assertEquals("DELTA_SOURCE_TABLE_IGNORE_CHANGES", deleteException.getErrorClass());
      assertEquals("DELETE", extractOperationName(deleteException.getMessage()));
      assertEquals("4", deleteException.getMessageParameters().get("version"));
    }
  }

  /**
   * Verifies that DSv1 and DSv2 throw the same ignore-changes error for a commit that adds and
   * removes data files, also when its commitInfo has no operation name.
   */
  @ParameterizedTest
  @CsvSource({"withOperation", "withoutOperation"})
  public void testGetFileChanges_changeCommitErrorMatchesDsv1(
      String scenario, @TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    createEmptyTestTable(testTablePath, "test_change_error_" + System.nanoTime());
    String commitInfo =
        scenario.equals("withOperation")
            ? "{\"commitInfo\":{\"timestamp\":0,\"operation\":\"UPDATE\",\"operationParameters\":"
                + "{\"predicate\":\"[\\\"(id = 1)\\\"]\",\"mode\":\"Overwrite\"}}}"
            : "{\"commitInfo\":{\"timestamp\":0}}";
    Files.writeString(
        new File(tempDir, "_delta_log/00000000000000000001.json").toPath(),
        commitInfo
            + "\n{\"add\":{\"path\":\"new.parquet\",\"partitionValues\":{},\"size\":1,"
            + "\"modificationTime\":0,\"dataChange\":true}}\n"
            + "{\"remove\":{\"path\":\"old.parquet\",\"deletionTimestamp\":0,"
            + "\"dataChange\":true}}\n");

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    Option<DeltaSourceOffset> endOffset = Option.empty();
    DeltaUnsupportedOperationException dsv1Error =
        assertThrows(
            DeltaUnsupportedOperationException.class,
            () -> {
              ClosableIterator<IndexedFile> changes =
                  deltaSource.getFileChanges(
                      1L,
                      DeltaSourceOffset.BASE_INDEX(),
                      false,
                      endOffset,
                      /* verifyMetadataAction= */ true);
              try {
                while (changes.hasNext()) {
                  changes.next();
                }
              } finally {
                changes.close();
              }
            });

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    DeltaUnsupportedOperationException dsv2Error =
        assertThrows(
            DeltaUnsupportedOperationException.class,
            () -> {
              try (ClosableIterator<IndexedFile> changes =
                  stream.getFileChanges(
                      1L, DeltaSourceOffset.BASE_INDEX(), false, Optional.empty())) {
                while (changes.hasNext()) {
                  changes.next();
                }
              }
            });

    assertEquals("DELTA_SOURCE_TABLE_IGNORE_CHANGES", dsv2Error.getErrorClass());
    assertEquals(dsv1Error.getMessage(), dsv2Error.getMessage());
    String changeInfo = dsv2Error.getMessageParameters().get("changeInfo");
    String expectedPrefix = scenario.equals("withOperation") ? "UPDATE (Map(" : "null (";
    assertTrue(changeInfo.startsWith(expectedPrefix), changeInfo);
  }

  private void assertSentinel(ClosableIterator<IndexedFile> changes, long version, long index) {
    assertTrue(changes.hasNext(), "Expected a commit boundary marker");
    IndexedFile sentinel = changes.next();
    assertEquals(version, sentinel.version());
    assertEquals(index, sentinel.index());
    assertNull(sentinel.add());
  }

  private void assertSingleFileCommit(ClosableIterator<IndexedFile> changes, long version) {
    assertSentinel(changes, version, DeltaSourceOffset.BASE_INDEX());
    assertTrue(changes.hasNext(), "Expected the file added by the INSERT");
    IndexedFile file = changes.next();
    assertEquals(version, file.version());
    assertEquals(0L, file.index());
    assertNotNull(file.add());
    assertSentinel(changes, version, DeltaSourceOffset.END_INDEX());
  }

  // ================================================================================================
  // Tests for REMOVE file handling
  // ================================================================================================

  /**
   * Parameterized test that verifies both DSv1 and DSv2 throw UnsupportedOperationException when
   * encountering REMOVE actions (from DELETE, UPDATE, MERGE operations).
   */
  @ParameterizedTest
  @MethodSource("removeFileScenarios")
  public void testGetFileChanges_onRemoveFile_throwError(
      ScenarioSetup scenarioSetup, String testDescription, @TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_remove_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Execute the scenario-specific setup (which will generate REMOVE actions)
    scenarioSetup.setup(testTableName, tempDir);

    // Try to read from version 0, which should include commits with REMOVE actions
    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    boolean isInitialSnapshot = false;
    Option<DeltaSourceOffset> endOffset = Option.empty();

    // Test DSv1 DeltaSource
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);

    AtomicInteger dsv1SuccessfulCalls = new AtomicInteger(0);
    UnsupportedOperationException dsv1Exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              ClosableIterator<IndexedFile> deltaChanges =
                  deltaSource.getFileChanges(
                      fromVersion,
                      fromIndex,
                      isInitialSnapshot,
                      endOffset,
                      /* verifyMetadataAction= */ true);
              try {
                while (deltaChanges.hasNext()) {
                  deltaChanges.next(); // Should throw when hitting REMOVE file
                  dsv1SuccessfulCalls.incrementAndGet();
                }
              } finally {
                deltaChanges.close();
              }
            },
            String.format("DSv1 should throw on REMOVE for scenario: %s", testDescription));

    // Test Delta V2 micro-batch stream
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    AtomicInteger dsv2SuccessfulCalls = new AtomicInteger(0);
    UnsupportedOperationException dsv2Exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              ClosableIterator<IndexedFile> kernelChanges =
                  stream.getFileChanges(
                      fromVersion,
                      fromIndex,
                      isInitialSnapshot,
                      ScalaUtils.toJavaOptional(endOffset));
              try {
                while (kernelChanges.hasNext()) {
                  kernelChanges.next(); // Should throw when hitting REMOVE file
                  dsv2SuccessfulCalls.incrementAndGet();
                }
              } finally {
                kernelChanges.close();
              }
            },
            String.format("DSv2 should throw on REMOVE for scenario: %s", testDescription));

    // Verify both threw at the exact same point
    assertEquals(
        dsv1SuccessfulCalls.get(),
        dsv2SuccessfulCalls.get(),
        String.format(
            "DSv1 and DSv2 should throw after the same number of next() calls for scenario: %s. "
                + "DSv1=%d, DSv2=%d",
            testDescription, dsv1SuccessfulCalls.get(), dsv2SuccessfulCalls.get()));

    // Verify both error messages reference the same CommitInfo operation name.
    // testGetFileChanges_changeCommitErrorMatchesDsv1 compares the full messages.
    String dsv1Op = extractOperationName(dsv1Exception.getMessage());
    String dsv2Op = extractOperationName(dsv2Exception.getMessage());
    assertEquals(
        dsv1Op,
        dsv2Op,
        String.format(
            "DSv1 and DSv2 should report the same operation name for scenario: %s",
            testDescription));
  }

  /** Provides test scenarios that generate REMOVE actions through various DML operations. */
  private static Stream<Arguments> removeFileScenarios() {
    return Stream.of(
        // Simple DELETE scenario
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
                  sql("INSERT INTO %s VALUES (3, 'User3'), (4, 'User4')", tableName);
                  sql("DELETE FROM %s WHERE id = 1", tableName);
                },
            "DELETE: Simple delete"),

        // Many ADDs followed by REMOVE
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  // Create 10 versions with ADDs (50 rows each)
                  for (int i = 0; i < 10; i++) {
                    StringBuilder values = new StringBuilder();
                    for (int j = 0; j < 50; j++) {
                      if (j > 0) values.append(", ");
                      int id = i * 50 + j;
                      values.append(String.format("(%d, 'User%d')", id, id));
                    }
                    sql("INSERT INTO %s VALUES %s", tableName, values);
                  }
                  sql("DELETE FROM %s WHERE id < 100", tableName);
                },
            "DELETE: Many ADDs (10 versions) followed by REMOVE"),

        // UPDATE scenario (generates REMOVE + ADD pairs)
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql(
                      "INSERT INTO %s VALUES (1, 'User1'), (2, 'User2'), (3, 'User3'), (4,"
                          + " 'User4'), (5, 'User5')",
                      tableName);
                  sql("INSERT INTO %s VALUES (6, 'User6'), (7, 'User7'), (8, 'User8')", tableName);
                  sql("UPDATE %s SET name = 'UpdatedUser' WHERE id <= 3", tableName);
                },
            "UPDATE: Update multiple rows (generates REMOVE + ADD)"),

        // MERGE scenario (generates REMOVE + ADD for matched, ADD for not matched)
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2'), (3, 'User3')", tableName);

                  // Create a source table for MERGE
                  String sourceTableName = "merge_source_" + System.nanoTime();
                  sql(
                      "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'",
                      sourceTableName, new File(tempDir, "source").getAbsolutePath());
                  sql("INSERT INTO %s VALUES (2, 'UpdatedUser2'), (4, 'User4')", sourceTableName);

                  // Perform MERGE operation
                  sql(
                      "MERGE INTO %s AS target USING %s AS source ON target.id = source.id WHEN"
                          + " MATCHED THEN UPDATE SET target.name = source.name WHEN NOT MATCHED"
                          + " THEN INSERT (id, name) VALUES (source.id, source.name)",
                      tableName, sourceTableName);

                  sql("DROP TABLE IF EXISTS %s", sourceTableName);
                },
            "MERGE: Matched (REMOVE+ADD) and not matched (ADD)"),

        // Full table delete (only RemoveFiles, no AddFiles)
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
                  sql("DELETE FROM %s", tableName);
                },
            "DELETE: Full table delete (removes only, no adds)"));
  }

  // ================================================================================================
  // Shared helpers for ignoreDeletes / skipChangeCommits / ignoreChanges parity tests
  // ================================================================================================

  /**
   * Extracts the operation name (e.g. "DELETE", "MERGE", "UPDATE") from a
   * deltaSourceIgnoreChangesError message. Returns null if no operation name is found (e.g. for
   * delete-only commits where the message contains a file path instead).
   */
  private static String extractOperationName(String errorMessage) {
    java.util.regex.Matcher matcher =
        java.util.regex.Pattern.compile("for example ([A-Z_ ]+?)\\s*\\(").matcher(errorMessage);
    return matcher.find() ? matcher.group(1).trim() : null;
  }

  /**
   * Runs a parity test: verifies that DSv1 and DSv2 produce identical file changes for the given
   * option and scenario.
   */
  private void runFileChangeParityTest(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      File tempDir,
      String optionName,
      boolean usePartitionedTable)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_" + optionName + "_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    if (usePartitionedTable) {
      createEmptyPartitionedTestTable(testTablePath, testTableName);
    } else {
      createEmptyTestTable(testTablePath, testTableName);
    }

    scenarioSetup.setup(testTableName, tempDir);

    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    DeltaOptions options = createDeltaOptions(optionName, "true");

    // DSv1
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath, options);
    Option<DeltaSourceOffset> endOffset = Option.empty();
    ClosableIterator<IndexedFile> deltaChanges =
        deltaSource.getFileChanges(
            fromVersion, fromIndex, isInitialSnapshot, endOffset, /* verifyMetadataAction= */ true);
    List<IndexedFile> deltaFilesList = new ArrayList<>();
    while (deltaChanges.hasNext()) {
      deltaFilesList.add(deltaChanges.next());
    }
    deltaChanges.close();

    // DSv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, options);
    try (ClosableIterator<IndexedFile> kernelChanges =
        stream.getFileChanges(fromVersion, fromIndex, isInitialSnapshot, Optional.empty())) {
      List<IndexedFile> kernelFilesList = new ArrayList<>();
      while (kernelChanges.hasNext()) {
        kernelFilesList.add(kernelChanges.next());
      }
      compareFileChanges(deltaFilesList, kernelFilesList);
    }
  }

  /**
   * Runs a throws-parity test: verifies that both DSv1 and DSv2 throw UnsupportedOperationException
   * after the same number of next() calls.
   */
  private void runFileChangeThrowsParityTest(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      File tempDir,
      String optionName)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_" + optionName + "_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    scenarioSetup.setup(testTableName, tempDir);

    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    Option<DeltaSourceOffset> endOffset = Option.empty();
    DeltaOptions options = createDeltaOptions(optionName, "true");

    // DSv1
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath, options);

    AtomicInteger dsv1SuccessfulCalls = new AtomicInteger(0);
    UnsupportedOperationException dsv1Exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              ClosableIterator<IndexedFile> deltaChanges =
                  deltaSource.getFileChanges(
                      fromVersion,
                      fromIndex,
                      isInitialSnapshot,
                      endOffset,
                      /* verifyMetadataAction= */ true);
              try {
                while (deltaChanges.hasNext()) {
                  deltaChanges.next();
                  dsv1SuccessfulCalls.incrementAndGet();
                }
              } finally {
                deltaChanges.close();
              }
            },
            String.format(
                "DSv1 should throw on change commit with %s for: %s", optionName, testDescription));

    // DSv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, options);

    AtomicInteger dsv2SuccessfulCalls = new AtomicInteger(0);
    UnsupportedOperationException dsv2Exception =
        assertThrows(
            UnsupportedOperationException.class,
            () -> {
              ClosableIterator<IndexedFile> kernelChanges =
                  stream.getFileChanges(
                      fromVersion, fromIndex, isInitialSnapshot, Optional.empty());
              try {
                while (kernelChanges.hasNext()) {
                  kernelChanges.next();
                  dsv2SuccessfulCalls.incrementAndGet();
                }
              } finally {
                kernelChanges.close();
              }
            },
            String.format(
                "DSv2 should throw on change commit with %s for: %s", optionName, testDescription));

    assertEquals(
        dsv1SuccessfulCalls.get(),
        dsv2SuccessfulCalls.get(),
        String.format(
            "DSv1 and DSv2 should throw after the same number of next() calls for: %s. "
                + "DSv1=%d, DSv2=%d",
            testDescription, dsv1SuccessfulCalls.get(), dsv2SuccessfulCalls.get()));

    // Verify both error messages reference the same CommitInfo operation name.
    String dsv1Op = extractOperationName(dsv1Exception.getMessage());
    String dsv2Op = extractOperationName(dsv2Exception.getMessage());
    assertEquals(
        dsv1Op,
        dsv2Op,
        String.format(
            "DSv1 and DSv2 should report the same operation name for: %s", testDescription));
  }

  // ================================================================================================
  // Tests for ignoreDeletes parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Verifies that with ignoreDeletes=true, both DSv1 and DSv2 produce the same file changes for
   * delete-only commits (commits with only RemoveFile actions, no AddFile actions). The delete-only
   * commit should be silently skipped (only sentinels emitted, no data files).
   */
  @ParameterizedTest
  @MethodSource("deleteOnlyScenarios")
  public void testGetFileChanges_withIgnoreDeletes_deleteOnlyParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "ignoreDeletes", true);
  }

  /**
   * Verifies that with ignoreDeletes=true, both DSv1 and DSv2 still throw on commits containing
   * both adds and removes (e.g., UPDATE, MERGE), since ignoreDeletes only suppresses delete-only
   * commits.
   */
  @ParameterizedTest
  @MethodSource("changeCommitScenarios")
  public void testGetFileChanges_withIgnoreDeletes_changeCommitStillThrows(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeThrowsParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "ignoreDeletes");
  }

  // ================================================================================================
  // Tests for skipChangeCommits parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Verifies that with skipChangeCommits=true, both DSv1 and DSv2 produce the same file changes for
   * delete-only commits. Since skipChangeCommits suppresses all commits containing RemoveFile
   * actions, these commits should be silently skipped (only sentinels emitted, no data files).
   */
  @ParameterizedTest
  @MethodSource("deleteOnlyScenarios")
  public void testGetFileChanges_withSkipChangeCommits_deleteOnlyParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "skipChangeCommits", true);
  }

  /**
   * Verifies that with skipChangeCommits=true, both DSv1 and DSv2 silently skip commits containing
   * both adds and removes (e.g., UPDATE, MERGE), instead of throwing. This is the key behavioral
   * difference from ignoreDeletes, which throws on such commits.
   */
  @ParameterizedTest
  @MethodSource("changeCommitScenarios")
  public void testGetFileChanges_withSkipChangeCommits_changeCommitParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "skipChangeCommits", false);
  }

  // ================================================================================================
  // Tests for ignoreChanges parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Verifies that with ignoreChanges=true, both DSv1 and DSv2 produce the same file changes for
   * delete-only commits. Since ignoreChanges implies shouldAllowDeletes, these commits should be
   * silently skipped (only sentinels emitted, no data files).
   */
  @ParameterizedTest
  @MethodSource("deleteOnlyScenarios")
  public void testGetFileChanges_withIgnoreChanges_deleteOnlyParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "ignoreChanges", true);
  }

  /**
   * Verifies that with ignoreChanges=true, both DSv1 and DSv2 produce the same file changes for
   * change commits (commits containing both AddFile and RemoveFile actions). Unlike ignoreDeletes,
   * ignoreChanges allows these commits through and emits their AddFiles.
   */
  @ParameterizedTest
  @MethodSource("changeCommitScenarios")
  public void testGetFileChanges_withIgnoreChanges_changeCommitParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "ignoreChanges", false);
  }

  // ================================================================================================
  // Tests for ignoreFileDeletion parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Verifies that with ignoreFileDeletion=true, both DSv1 and DSv2 produce the same file changes
   * for delete-only commits. Since ignoreFileDeletion implies shouldAllowDeletes, these commits
   * should be silently skipped (only sentinels emitted, no data files).
   */
  @ParameterizedTest
  @MethodSource("deleteOnlyScenarios")
  public void testGetFileChanges_withIgnoreFileDeletion_deleteOnlyParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "ignoreFileDeletion", true);
  }

  /**
   * Verifies that with ignoreFileDeletion=true, both DSv1 and DSv2 produce the same file changes
   * for change commits (commits containing both AddFile and RemoveFile actions). Unlike
   * ignoreDeletes, ignoreFileDeletion allows these commits through and emits their AddFiles.
   */
  @ParameterizedTest
  @MethodSource("changeCommitScenarios")
  public void testGetFileChanges_withIgnoreFileDeletion_changeCommitParity(
      ScenarioSetup scenarioSetup,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    runFileChangeParityTest(
        scenarioSetup, isInitialSnapshot, testDescription, tempDir, "ignoreFileDeletion", false);
  }

  // TODO(#5319): test the combinations of ignoreDeletes, skipChangeCommits, and ignoreChanges
  // ================================================================================================
  // Shared scenario providers for ignoreDeletes, skipChangeCommits, ignoreChanges, and
  // ignoreFileDeletion tests
  // ================================================================================================

  /**
   * Provides delete-only scenarios: commits with only RemoveFile actions and no AddFile actions.
   * Used by ignoreDeletes, skipChangeCommits, ignoreChanges, and ignoreFileDeletion tests.
   *
   * <p>Arguments: (ScenarioSetup, isInitialSnapshot, testDescription)
   */
  private static Stream<Arguments> deleteOnlyScenarios() {
    return Stream.of(
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
                  sql("INSERT INTO %s VALUES (3, 'User3'), (4, 'User4')", tableName);
                  sql("DELETE FROM %s", tableName);
                },
            false,
            "Full table delete"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
                  sql("DELETE FROM %s", tableName);
                  sql("INSERT INTO %s VALUES (3, 'User3'), (4, 'User4')", tableName);
                },
            false,
            "Insert-Delete-Insert: data resumes after delete"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'PartA'), (2, 'PartA'), (3, 'PartB')", tableName);
                  sql("DELETE FROM %s WHERE name = 'PartA'", tableName);
                },
            false,
            "Partitioned table: delete entire partition"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql(
                      "ALTER TABLE %s SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)",
                      tableName);
                  sql(
                      "INSERT INTO %s SELECT /*+ COALESCE(1) */ * FROM VALUES "
                          + "(1, 'User1'), (2, 'User2'), (3, 'User3') AS t(id, name)",
                      tableName);
                  sql("DELETE FROM %s WHERE id >= 1", tableName);
                },
            false,
            "Full DELETE with DV: full file delete via WHERE clause"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2')", tableName);
                  sql("INSERT INTO %s VALUES (3, 'User3'), (4, 'User4')", tableName);
                  sql("DELETE FROM %s", tableName);
                },
            true,
            "Full table delete with initial snapshot"));
  }

  /**
   * Provides change-commit scenarios: commits containing both AddFile and RemoveFile actions (e.g.,
   * UPDATE, MERGE). Used by ignoreDeletes, skipChangeCommits, ignoreChanges, and ignoreFileDeletion
   * tests — ignoreDeletes expects these to throw, skipChangeCommits expects them to be silently
   * skipped, and ignoreChanges/ignoreFileDeletion expect them to pass through with AddFiles
   * emitted.
   *
   * <p>Arguments: (ScenarioSetup, isInitialSnapshot, testDescription)
   */
  private static Stream<Arguments> changeCommitScenarios() {
    return Stream.of(
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2'), (3, 'User3')", tableName);
                  sql("UPDATE %s SET name = 'Updated' WHERE id = 1", tableName);
                },
            false,
            "UPDATE: AddFile + RemoveFile"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2'), (3, 'User3')", tableName);
                  String sourceTableName = "merge_src_" + System.nanoTime();
                  sql(
                      "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'",
                      sourceTableName, new File(tempDir, "source").getAbsolutePath());
                  sql("INSERT INTO %s VALUES (2, 'UpdatedUser2'), (4, 'User4')", sourceTableName);
                  sql(
                      "MERGE INTO %s AS target USING %s AS source ON target.id = source.id "
                          + "WHEN MATCHED THEN UPDATE SET target.name = source.name "
                          + "WHEN NOT MATCHED THEN INSERT (id, name) "
                          + "VALUES (source.id, source.name)",
                      tableName, sourceTableName);
                  sql("DROP TABLE IF EXISTS %s", sourceTableName);
                },
            false,
            "MERGE: AddFile + RemoveFile"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql(
                      "ALTER TABLE %s SET TBLPROPERTIES ('delta.enableDeletionVectors' = true)",
                      tableName);
                  // Coalesce to to ensure DV is partial delete
                  sql(
                      "INSERT INTO %s SELECT /*+ COALESCE(1) */ * FROM VALUES "
                          + "(1, 'User1'), (2, 'User2'), (3, 'User3') AS t(id, name)",
                      tableName);
                  sql("DELETE FROM %s WHERE id = 1", tableName);
                },
            false,
            "Partial DELETE with DV: AddFile(with DV) + RemoveFile"),
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("INSERT INTO %s VALUES (1, 'User1'), (2, 'User2'), (3, 'User3')", tableName);
                  sql("UPDATE %s SET name = 'Updated' WHERE id = 1", tableName);
                },
            true,
            "UPDATE with initial snapshot: AddFile + RemoveFile"));
  }

  @Test
  public void testGetFileChanges_startingVersionAfterCheckpointAndLogCleanup(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_checkpoint_cleanup_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Insert 5 versions
    for (int i = 1; i <= 5; i++) {
      sql("INSERT INTO %s VALUES (%d, 'User%d')", testTableName, i, i);
    }

    // Create checkpoint at version 5
    DeltaLog.forTable(spark, new Path(testTablePath)).checkpoint();

    // Delete 0.json to simulate log cleanup
    Path logPath = new Path(testTablePath, "_delta_log");
    Path logFile0 = new Path(logPath, "00000000000000000000.json");
    File file0 = new File(logFile0.toUri().getPath());
    if (file0.exists()) {
      file0.delete();
    }

    // Now test with startingVersion=1
    Configuration hadoopConf = spark.sessionState().newHadoopConf();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

    // Get file changes from version 1 onwards
    try (ClosableIterator<IndexedFile> kernelChanges =
        stream.getFileChanges(
            /* fromVersion= */ 1L,
            /* fromIndex= */ DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* endOffset= */ Optional.empty())) {

      List<IndexedFile> kernelFilesList = new ArrayList<>();
      while (kernelChanges.hasNext()) {
        kernelFilesList.add(kernelChanges.next());
      }

      // Filter to get only actual data files (addFile != null)
      long actualFileCount = kernelFilesList.stream().filter(f -> f.add() != null).count();

      // Should be able to read 5 data files from versions 1-5
      assertEquals(
          5,
          actualFileCount,
          "Should read 5 data files from versions 1-5 even though version 0 log is deleted");
    }
  }

  // ================================================================================================
  // Tests for latestOffset parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Parameterized test that verifies parity between DSv1 DeltaSource.latestOffset and DSv2
   * DeltaV2MicroBatchStream.latestOffset.
   */
  @ParameterizedTest
  @MethodSource("latestOffsetParameters")
  public void testLatestOffset_notInitialSnapshot(
      Long startVersion,
      Long startIndex,
      ReadLimitConfig limitConfig,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_latest_offset_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ true);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    String tableId = deltaLog.tableId();
    Offset startOffset =
        new DeltaSourceOffset(tableId, startVersion, startIndex, /* isInitialSnapshot= */ false);
    ReadLimit readLimit = limitConfig.toReadLimit();

    // dsv1
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    Offset v1EndOffset = deltaSource.latestOffset(startOffset, readLimit);

    // dsv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    Offset v2EndOffset = stream.latestOffset(startOffset, readLimit);

    compareOffsets(v1EndOffset, v2EndOffset, testDescription);
  }

  /** Provides test parameters for the parameterized latestOffset test. */
  private static Stream<Arguments> latestOffsetParameters() {
    long BASE_INDEX = DeltaSourceOffset.BASE_INDEX();
    long END_INDEX = DeltaSourceOffset.END_INDEX();

    // TODO(#5318): Add tests for initial offset & latestOffset(null, ReadLimit)
    return Stream.of(
        // No limits
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.noLimit(),
            "NoLimits1"),
        Arguments.of(
            /* startVersion= */ 2L, /* startIndex= */ 5L, ReadLimitConfig.noLimit(), "NoLimits2"),
        Arguments.of(
            /* startVersion= */ 3L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.noLimit(),
            "NoLimits3"),
        Arguments.of(
            /* startVersion= */ 5L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.noLimit(),
            "NoLimits4"),

        // Max files
        Arguments.of(
            /* startVersion= */ 3L,
            /* startIndex= */ 5L,
            ReadLimitConfig.maxFiles(10),
            "MaxFiles1"),
        Arguments.of(
            /* startVersion= */ 4L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(5),
            "MaxFiles2"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.maxFiles(1),
            "MaxFiles3"),
        Arguments.of(
            /* startVersion= */ 5L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.maxFiles(1),
            "MaxFiles4"),

        // Max bytes
        Arguments.of(
            /* startVersion= */ 3L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxBytes(1000),
            "MaxBytes1"),
        Arguments.of(
            /* startVersion= */ 3L,
            /* startIndex= */ 5L,
            ReadLimitConfig.maxBytes(1000),
            "MaxBytes2"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.maxBytes(1000),
            "MaxBytes3"),
        Arguments.of(
            /* startVersion= */ 5L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.maxBytes(1000),
            "MaxBytes4"));
  }

  /**
   * Parameterized test that verifies sequential batch advancement produces identical offset
   * sequences for DSv1 and DSv2. This simulates real streaming where latestOffset is called
   * multiple times, each using the previous offset as the starting point.
   */
  @ParameterizedTest
  @MethodSource("sequentialBatchAdvancementParameters")
  public void testLatestOffset_sequentialBatchAdvancement(
      long startVersion,
      long startIndex,
      ReadLimitConfig limitConfig,
      int numIterations,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_sequential_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ true);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    String tableId = deltaLog.tableId();

    DeltaSourceOffset startOffset =
        new DeltaSourceOffset(tableId, startVersion, startIndex, /* isInitialSnapshot= */ false);

    // dsv1
    ReadLimit readLimit = limitConfig.toReadLimit();
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    List<Offset> dsv1Offsets =
        advanceOffsetSequenceDsv1(deltaSource, startOffset, numIterations, readLimit);

    // dsv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    List<Offset> dsv2Offsets =
        advanceOffsetSequenceDsv2(stream, startOffset, numIterations, readLimit);

    compareOffsetSequence(dsv1Offsets, dsv2Offsets, testDescription);
  }

  /** Provides test parameters for sequential batch advancement test. */
  private static Stream<Arguments> sequentialBatchAdvancementParameters() {
    long BASE_INDEX = DeltaSourceOffset.BASE_INDEX();
    long END_INDEX = DeltaSourceOffset.END_INDEX();

    return Stream.of(
        // No limits
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits1"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits2"),
        Arguments.of(
            /* startVersion= */ 4L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits3"),
        Arguments.of(
            /* startVersion= */ 4L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits4"),

        // Max files
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(5),
            /* numIterations= */ 5,
            "MaxFiles1"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(5),
            /* numIterations= */ 3,
            "MaxFiles2"),
        Arguments.of(
            /* startVersion= */ 4L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.maxFiles(1),
            /* numIterations= */ 10,
            "MaxFiles3"),
        // Max bytes
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxBytes(1000),
            /* numIterations= */ 3,
            "MaxBytes1"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ 5L,
            ReadLimitConfig.maxBytes(1000),
            /* numIterations= */ 3,
            "MaxBytes2"),
        Arguments.of(
            /* startVersion= */ 4L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.maxBytes(1000),
            /* numIterations= */ 3,
            "MaxBytes3"));
  }

  /**
   * Parameterized test that verifies behavior when calling latestOffset but no new data is
   * available (we're already at the latest version).
   */
  @ParameterizedTest
  @MethodSource("noNewDataAtLatestVersionParameters")
  public void testLatestOffset_noNewDataAtLatestVersion(
      long startIndex,
      Long expectedVersionOffset,
      Long expectedIndex,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_no_new_data_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    String tableId = deltaLog.tableId();
    long latestVersion =
        deltaLog
            .update(
                /* isForce= */ false,
                /* timestamp= */ scala.Option.empty(),
                /* version= */ scala.Option.empty())
            .version();

    DeltaSourceOffset startOffset =
        new DeltaSourceOffset(tableId, latestVersion, startIndex, /* isInitialSnapshot= */ false);
    ReadLimit readLimit = ReadLimit.allAvailable();

    // dsv1
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    org.apache.spark.sql.connector.read.streaming.Offset dsv1Offset =
        deltaSource.latestOffset(startOffset, readLimit);

    // dsv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    Offset dsv2Offset = stream.latestOffset(startOffset, readLimit);

    compareOffsets(dsv1Offset, dsv2Offset, testDescription);

    // Verify expected offset
    if (expectedVersionOffset == null) {
      assertNull(
          dsv1Offset,
          String.format(
              "Test: %s | Expected null offset but got: %s", testDescription, dsv1Offset));
    } else {
      assertNotNull(
          dsv1Offset,
          String.format("Test: %s | Expected non-null offset but got null", testDescription));
      DeltaSourceOffset dsv1DeltaOffset = (DeltaSourceOffset) dsv1Offset;
      long expectedVersion = latestVersion + expectedVersionOffset;
      assertEquals(
          expectedVersion,
          dsv1DeltaOffset.reservoirVersion(),
          String.format(
              "Test: %s | Expected version: %d, Actual version: %d",
              testDescription, expectedVersion, dsv1DeltaOffset.reservoirVersion()));
      assertEquals(
          expectedIndex,
          dsv1DeltaOffset.index(),
          String.format(
              "Test: %s | Expected index: %d, Actual index: %d",
              testDescription, expectedIndex, dsv1DeltaOffset.index()));
    }
  }

  /** Provides test parameters for no new data at latest version test. */
  private static Stream<Arguments> noNewDataAtLatestVersionParameters() {
    long BASE_INDEX = DeltaSourceOffset.BASE_INDEX();
    long END_INDEX = DeltaSourceOffset.END_INDEX();

    // Arguments: (startIndex, expectedVersionOffset, expectedIndex, testDescription)
    // expectedVersionOffset is relative to latestVersion (null means expect null offset)
    return Stream.of(
        Arguments.of(BASE_INDEX, 1L, BASE_INDEX, "Latest version BASE_INDEX, no new data"),
        Arguments.of(END_INDEX, 0L, END_INDEX, "Latest version END_INDEX, no new data"),
        Arguments.of(0L, 1L, BASE_INDEX, "Latest version index=0, no new data"));
  }

  // ================================================================================================
  // Tests for availableNow parity between DSv1 and DSv2
  // ================================================================================================

  @ParameterizedTest
  @MethodSource("availableNowParameters")
  public void testAvailableNow_SequentialBatchAdvancement(
      Long startVersion,
      Long startIndex,
      ReadLimitConfig limitConfig,
      int numIterations,
      String testDescription,
      @TempDir File tempDir) {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_availableNow_sequential"
            + Math.abs(testDescription.hashCode())
            + "_"
            + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ true);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    String tableId = deltaLog.tableId();

    DeltaSourceOffset startOffset =
        new DeltaSourceOffset(tableId, startVersion, startIndex, /* isInitialSnapshot= */ false);
    ReadLimit readLimit = limitConfig.toReadLimit();

    // dsv1 source
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    // Enable availableNow
    deltaSource.prepareForTriggerAvailableNow();
    // Advance through multiple batches using dsv1, collecting offset after each batch
    List<Offset> dsv1Offsets =
        advanceOffsetSequenceDsv1(deltaSource, startOffset, numIterations, readLimit);

    // dsv2 source
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    // Enable availableNow
    stream.prepareForTriggerAvailableNow();
    // Advance through multiple batches using dsv2, collecting offset after each batch
    List<Offset> dsv2Offsets =
        advanceOffsetSequenceDsv2(stream, startOffset, numIterations, readLimit);

    // Ensure dsv1 and dsv2 produce identical offset sequences
    compareOffsetSequence(dsv1Offsets, dsv2Offsets, testDescription);
  }

  private static Stream<Arguments> availableNowParameters() {
    long BASE_INDEX = DeltaSourceOffset.BASE_INDEX();
    long END_INDEX = DeltaSourceOffset.END_INDEX();

    return Stream.of(
        // No limits respects availableNow
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits1"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits2"),
        Arguments.of(
            /* startVersion= */ 4L,
            /* startIndex= */ END_INDEX,
            ReadLimitConfig.noLimit(),
            /* numIterations= */ 3,
            "NoLimits3"),

        // Max files respects availableNow
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(1),
            /* numIterations= */ 10,
            "MaxFiles1"),
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(1000),
            /* numIterations= */ 3,
            "MaxFiles2"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(2),
            /* numIterations= */ 10,
            "MaxFiles3"),
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxFiles(0),
            /* numIterations= */ 3,
            "MaxFiles4"),

        // Max bytes respects availableNow
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxBytes(1),
            /* numIterations= */ 100,
            "MaxBytes1"),
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxBytes(1000000), // ensure larger than total file size
            /* numIterations= */ 3,
            "MaxBytes2"),
        Arguments.of(
            /* startVersion= */ 1L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxBytes(1000),
            /* numIterations= */ 100,
            "MaxBytes3"),
        Arguments.of(
            /* startVersion= */ 0L,
            /* startIndex= */ BASE_INDEX,
            ReadLimitConfig.maxBytes(0),
            /* numIterations= */ 3,
            "MaxBytes4"));
  }

  // ================================================================================================
  // Tests for planInputPartitions
  // ================================================================================================

  @ParameterizedTest
  @MethodSource("planInputPartitionsParameters")
  public void testPlanInputPartitions_dataParity(
      long fromVersion,
      long toVersion,
      Optional<Integer> maxFiles,
      Optional<Long> maxBytes,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_plan_partitions_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 10,
        /* includeEmptyVersion= */ true);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSourceOffset startOffset =
        new DeltaSourceOffset(
            deltaLog.tableId(),
            fromVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false);
    DeltaSourceOffset planPartitionsEndOffset =
        new DeltaSourceOffset(
            deltaLog.tableId(),
            toVersion,
            DeltaSourceOffset.END_INDEX(),
            /* isInitialSnapshot= */ false);

    // Ground truth: Read directly from Delta table
    List<Row> expectedRows = new ArrayList<>();
    Dataset<Row> toVersionData =
        spark.read().format("delta").option("versionAsOf", toVersion).load(testTablePath);
    if (fromVersion > 0) {
      Dataset<Row> beforeFromVersionData =
          spark.read().format("delta").option("versionAsOf", fromVersion - 1).load(testTablePath);
      toVersionData = toVersionData.except(beforeFromVersionData);
    }
    expectedRows.addAll(toVersionData.collectAsList());

    // DSv2: planInputPartitions + createReaderFactory
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext());

    org.apache.spark.sql.delta.Snapshot deltaSnapshot = deltaLog.unsafeVolatileSnapshot();
    StructType dataSchema = deltaSnapshot.metadata().schema();
    StructType partitionSchema = deltaSnapshot.metadata().partitionSchema();

    DeltaV2MicroBatchStream stream =
        new DeltaV2MicroBatchStream(
            DeltaV2TableManagerCache$.MODULE$.forTable(
                spark, testTablePath, Collections.emptyMap(), Option.empty()),
            snapshotManager.loadLatestSnapshot(),
            spark.sessionState().newHadoopConf(),
            spark,
            emptyDeltaOptions(),
            testTablePath,
            dataSchema,
            partitionSchema,
            dataSchema,
            SchemaUtils.ddlOrderedOutputSchema(
                snapshotManager.loadLatestSnapshot().schema(), dataSchema, partitionSchema),
            new org.apache.spark.sql.sources.Filter[0],
            Map$.MODULE$.empty(),
            Option.empty(),
            testTablePath + "/_checkpoint",
            DeltaV2QueryContext$.MODULE$.empty());

    InputPartition[] partitions = stream.planInputPartitions(startOffset, planPartitionsEndOffset);
    PartitionReaderFactory readerFactory = stream.createReaderFactory();

    // Simulates how Spark calls the reader factory and reads the data
    List<Row> dsv2Rows = new ArrayList<>();
    for (InputPartition partition : partitions) {
      if (readerFactory.supportColumnarReads(partition)) {
        PartitionReader<org.apache.spark.sql.vectorized.ColumnarBatch> reader =
            readerFactory.createColumnarReader(partition);
        while (reader.next()) {
          org.apache.spark.sql.vectorized.ColumnarBatch batch = reader.get();
          // Convert ColumnarBatch to Rows
          org.apache.spark.sql.catalyst.expressions.UnsafeProjection projection =
              org.apache.spark.sql.catalyst.expressions.UnsafeProjection.create(dataSchema);
          for (int rowId = 0; rowId < batch.numRows(); rowId++) {
            InternalRow internalRow = batch.getRow(rowId);
            Row row = convertInternalRowToRow(internalRow, dataSchema);
            dsv2Rows.add(row);
          }
        }
        reader.close();
      } else {
        PartitionReader<InternalRow> reader = readerFactory.createReader(partition);
        while (reader.next()) {
          InternalRow internalRow = reader.get();
          // Convert InternalRow to Row for comparison using the dataSchema we already have
          Row row = convertInternalRowToRow(internalRow, dataSchema);
          dsv2Rows.add(row);
        }
        reader.close();
      }
    }

    // Compare results
    compareDataResults(expectedRows, dsv2Rows, testDescription);
  }

  /** Provides test parameters for the planInputPartitions data parity test. */
  private static Stream<Arguments> planInputPartitionsParameters() {
    Optional<Integer> noMaxFiles = Optional.empty();
    Optional<Long> noMaxBytes = Optional.empty();

    return Stream.of(
        // Basic version range tests
        Arguments.of(
            /* fromVersion= */ 1L,
            /* toVersion= */ 2L,
            noMaxFiles,
            noMaxBytes,
            "Single version (1 to 2)"),
        Arguments.of(
            /* fromVersion= */ 1L,
            /* toVersion= */ 3L,
            noMaxFiles,
            noMaxBytes,
            "Multiple versions (1 to 3)"),
        Arguments.of(
            /* fromVersion= */ 0L,
            /* toVersion= */ 5L,
            noMaxFiles,
            noMaxBytes,
            "From version 0 to 5"),
        Arguments.of(
            /* fromVersion= */ 2L,
            /* toVersion= */ 4L,
            noMaxFiles,
            noMaxBytes,
            "Mid-range versions (2 to 4)"),

        // Rate limiting tests
        Arguments.of(
            /* fromVersion= */ 1L,
            /* toVersion= */ 5L,
            Optional.of(5),
            noMaxFiles,
            "With maxFiles limit"),
        Arguments.of(
            /* fromVersion= */ 1L,
            /* toVersion= */ 5L,
            noMaxFiles,
            Optional.of(5000L),
            "With maxBytes limit"),
        Arguments.of(
            /* fromVersion= */ 1L,
            /* toVersion= */ 5L,
            Optional.of(10),
            Optional.of(10000L),
            "With both limits"),

        // start and end version equals
        Arguments.of(
            /* fromVersion= */ 3L,
            /* toVersion= */ 3L,
            noMaxFiles,
            noMaxBytes,
            "Same version (3 to 3)"));
  }

  // ================================================================================================
  // Tests for planInputPartitions with excludeRegex
  // ================================================================================================

  /**
   * Parameterized test that verifies planInputPartitions correctly applies the excludeRegex read
   * option.
   *
   * <p>Uses a partitioned table so file paths contain partition directory names (e.g.
   * "category=alpha/..."), making it straightforward to craft regex patterns that target specific
   * subsets of files.
   *
   * <p>Verifies correctness by extracting the {@code id} column (always at ordinal 0) from the
   * reader output and comparing the resulting set of IDs against the expected set.
   */
  @ParameterizedTest
  @MethodSource("excludeRegexPlanInputPartitionsParameters")
  public void testPlanInputPartitions_excludeRegex(
      String excludeRegexPattern,
      long fromVersion,
      long toVersion,
      int[] expectedIds,
      boolean isInitialSnapshot,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_exclude_regex_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();

    // Create table partitioned by category with 4 versions of data.
    // Version 0: CREATE TABLE (empty)
    // Version 1: ids {1,2} in category=alpha
    // Version 2: ids {3,4} in category=beta
    // Version 3: ids {5,6} in category=alpha
    // Version 4: ids {7,8} in category=gamma
    sql(
        "CREATE TABLE %s (id INT, name STRING, category STRING) "
            + "USING delta LOCATION '%s' PARTITIONED BY (category)",
        testTableName, testTablePath);
    sql("INSERT INTO %s VALUES (1, 'Alice', 'alpha'), (2, 'Bob', 'alpha')", testTableName);
    sql("INSERT INTO %s VALUES (3, 'Charlie', 'beta'), (4, 'David', 'beta')", testTableName);
    sql("INSERT INTO %s VALUES (5, 'Eve', 'alpha'), (6, 'Frank', 'alpha')", testTableName);
    sql("INSERT INTO %s VALUES (7, 'Grace', 'gamma'), (8, 'Harry', 'gamma')", testTableName);

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSourceOffset startOffset =
        new DeltaSourceOffset(
            deltaLog.tableId(), fromVersion, DeltaSourceOffset.BASE_INDEX(), isInitialSnapshot);
    DeltaSourceOffset endOffset =
        new DeltaSourceOffset(
            deltaLog.tableId(), toVersion, DeltaSourceOffset.END_INDEX(), isInitialSnapshot);

    DeltaOptions options = createDeltaOptions("excludeRegex", excludeRegexPattern);

    // DSv2: planInputPartitions + createReaderFactory
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext());
    org.apache.spark.sql.delta.Snapshot deltaSnapshot = deltaLog.unsafeVolatileSnapshot();
    StructType fullSchema = deltaSnapshot.metadata().schema();
    StructType partitionSchema = deltaSnapshot.metadata().partitionSchema();
    Set<String> partitionColNames =
        Arrays.stream(partitionSchema.fieldNames()).collect(Collectors.toSet());
    StructType dataSchema =
        new StructType(
            Arrays.stream(fullSchema.fields())
                .filter(f -> !partitionColNames.contains(f.name()))
                .toArray(StructField[]::new));

    DeltaV2MicroBatchStream stream =
        new DeltaV2MicroBatchStream(
            DeltaV2TableManagerCache$.MODULE$.forTable(
                spark, testTablePath, Collections.emptyMap(), Option.empty()),
            snapshotManager.loadLatestSnapshot(),
            spark.sessionState().newHadoopConf(),
            spark,
            options,
            testTablePath,
            dataSchema,
            partitionSchema,
            dataSchema,
            SchemaUtils.ddlOrderedOutputSchema(
                snapshotManager.loadLatestSnapshot().schema(), dataSchema, partitionSchema),
            new org.apache.spark.sql.sources.Filter[0],
            Map$.MODULE$.empty(),
            Option.empty(),
            testTablePath + "/_checkpoint",
            DeltaV2QueryContext$.MODULE$.empty());

    InputPartition[] partitions = stream.planInputPartitions(startOffset, endOffset);
    PartitionReaderFactory readerFactory = stream.createReaderFactory();

    // Extract IDs (column ordinal 0) from reader output.
    // We read only the id to avoid schema complications with partitioned tables where
    // the vectorized reader may not include partition columns in the InternalRow.
    List<Integer> dsv2Ids = new ArrayList<>();
    for (InputPartition partition : partitions) {
      if (readerFactory.supportColumnarReads(partition)) {
        PartitionReader<org.apache.spark.sql.vectorized.ColumnarBatch> reader =
            readerFactory.createColumnarReader(partition);
        while (reader.next()) {
          org.apache.spark.sql.vectorized.ColumnarBatch batch = reader.get();
          for (int rowId = 0; rowId < batch.numRows(); rowId++) {
            dsv2Ids.add(batch.getRow(rowId).getInt(0));
          }
        }
        reader.close();
      } else {
        PartitionReader<InternalRow> reader = readerFactory.createReader(partition);
        while (reader.next()) {
          dsv2Ids.add(reader.get().getInt(0));
        }
        reader.close();
      }
    }

    List<Integer> expected =
        Arrays.stream(expectedIds).sorted().boxed().collect(Collectors.toList());
    Collections.sort(dsv2Ids);

    assertEquals(
        expected,
        dsv2Ids,
        String.format("[%s] ID mismatch: expected=%s, got=%s", testDescription, expected, dsv2Ids));
  }

  /** Provides test parameters for the excludeRegex planInputPartitions test. */
  private static Stream<Arguments> excludeRegexPlanInputPartitionsParameters() {
    return Stream.of(
        Arguments.of(
            /* excludeRegexPattern= */ (String) null,
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {1, 2, 3, 4, 5, 6, 7, 8},
            /* isInitialSnapshot= */ false,
            "No excludeRegex - all versions"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=alpha",
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {3, 4, 7, 8},
            /* isInitialSnapshot= */ false,
            "Exclude alpha category"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=beta",
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {1, 2, 5, 6, 7, 8},
            /* isInitialSnapshot= */ false,
            "Exclude beta category"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=gamma",
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {1, 2, 3, 4, 5, 6},
            /* isInitialSnapshot= */ false,
            "Exclude gamma category"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=(alpha|beta)",
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {7, 8},
            /* isInitialSnapshot= */ false,
            "Exclude alpha and beta categories"),
        Arguments.of(
            /* excludeRegexPattern= */ "nonexistent_xyz_pattern",
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {1, 2, 3, 4, 5, 6, 7, 8},
            /* isInitialSnapshot= */ false,
            "Regex matching no files"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=",
            /* fromVersion= */ 1L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {},
            /* isInitialSnapshot= */ false,
            "Regex matching all files"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=alpha",
            /* fromVersion= */ 2L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {3, 4, 7, 8},
            /* isInitialSnapshot= */ false,
            "Exclude alpha versions 2 to 4"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=beta",
            /* fromVersion= */ 2L,
            /* toVersion= */ 2L,
            /* expectedIds= */ new int[] {},
            /* isInitialSnapshot= */ false,
            "Exclude beta version 2 only"),
        Arguments.of(
            /* excludeRegexPattern= */ (String) null,
            /* fromVersion= */ 0L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {1, 2, 3, 4, 5, 6, 7, 8},
            /* isInitialSnapshot= */ true,
            "Initial snapshot - no excludeRegex"),
        Arguments.of(
            /* excludeRegexPattern= */ "category=alpha",
            /* fromVersion= */ 0L,
            /* toVersion= */ 4L,
            /* expectedIds= */ new int[] {3, 4, 7, 8},
            /* isInitialSnapshot= */ true,
            "Initial snapshot - exclude alpha"));
  }

  /**
   * Helper method to convert InternalRow to Row for comparison.
   *
   * @param internalRow The InternalRow to convert
   * @param schema The schema of the row
   * @return A Row object
   */
  private Row convertInternalRowToRow(InternalRow internalRow, StructType schema) {
    // Use Spark's built-in conversion from InternalRow to Row
    scala.collection.Seq<Object> seq = internalRow.toSeq(schema);
    Object[] values = scala.collection.JavaConverters.seqAsJavaList(seq).toArray();
    return new org.apache.spark.sql.catalyst.expressions.GenericRowWithSchema(values, schema);
  }

  /**
   * Helper method to compare data results between expected (ground truth) and DSv2.
   *
   * @param expectedRows Rows from ground truth (batch read from Delta table)
   * @param dsv2Rows Rows from DSv2's planInputPartitions()
   * @param testDescription Description of the test case for error messages
   */
  private void compareDataResults(
      List<Row> expectedRows, List<Row> dsv2Rows, String testDescription) {
    assertEquals(
        expectedRows.size(),
        dsv2Rows.size(),
        String.format(
            "[%s] Number of rows should match: Expected=%d, DSv2=%d",
            testDescription, expectedRows.size(), dsv2Rows.size()));

    // Sort both lists for consistent comparison (order may differ due to partitioning)
    Comparator<Row> rowComparator =
        (r1, r2) -> {
          // Compare by id field (first column)
          int id1 = r1.getInt(0);
          int id2 = r2.getInt(0);
          return Integer.compare(id1, id2);
        };

    List<Row> sortedExpected =
        expectedRows.stream().sorted(rowComparator).collect(Collectors.toList());
    List<Row> sortedDsv2 = dsv2Rows.stream().sorted(rowComparator).collect(Collectors.toList());

    // Compare each row
    for (int i = 0; i < sortedExpected.size(); i++) {
      Row expectedRow = sortedExpected.get(i);
      Row dsv2Row = sortedDsv2.get(i);

      assertEquals(
          expectedRow.length(),
          dsv2Row.length(),
          String.format(
              "[%s] Row %d length mismatch: Expected=%d, DSv2=%d",
              testDescription, i, expectedRow.length(), dsv2Row.length()));

      // Compare each field
      for (int fieldIdx = 0; fieldIdx < expectedRow.length(); fieldIdx++) {
        Object expectedValue = expectedRow.get(fieldIdx);
        Object dsv2Value = dsv2Row.get(fieldIdx);

        // Convert both values to strings for comparison to handle UTF8String vs String
        String expectedStr = expectedValue == null ? null : expectedValue.toString();
        String dsv2Str = dsv2Value == null ? null : dsv2Value.toString();

        assertEquals(
            expectedStr,
            dsv2Str,
            String.format(
                "[%s] Row %d, field %d mismatch: Expected=%s, DSv2=%s",
                testDescription, i, fieldIdx, expectedStr, dsv2Str));
      }
    }
  }

  // ================================================================================================
  // Tests for getStartingVersion parity between DSv1 and DSv2
  // ================================================================================================

  /**
   * Parameterized test that verifies parity between DSv1 DeltaSource.getStartingVersion and DSv2
   * DeltaV2MicroBatchStream.getStartingVersion.
   */
  @ParameterizedTest
  @MethodSource("getStartingVersionParameters")
  public void testGetStartingVersion(
      String startingVersion, Optional<Long> expectedVersion, @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_starting_version_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Create 5 versions (version 0 = CREATE TABLE, versions 1-5 = INSERTs)
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    testAndCompareStartingVersion(
        testTablePath, startingVersion, expectedVersion, "startingVersion=" + startingVersion);
  }

  /** Provides test parameters for the parameterized getStartingVersion test. */
  private static Stream<Arguments> getStartingVersionParameters() {
    return Stream.of(
        Arguments.of(/* startingVersion= */ "0", /* expectedVersion= */ Optional.of(0L)),
        Arguments.of(/* startingVersion= */ "1", /* expectedVersion= */ Optional.of(1L)),
        Arguments.of(/* startingVersion= */ "3", /* expectedVersion= */ Optional.of(3L)),
        Arguments.of(/* startingVersion= */ "5", /* expectedVersion= */ Optional.of(5L)),
        Arguments.of(/* startingVersion= */ "latest", /* expectedVersion= */ Optional.of(6L)),
        Arguments.of(/* startingVersion= */ null, /* expectedVersion= */ Optional.empty()));
  }

  /**
   * Test that verifies both DSv1 and DSv2 handle the case where no DeltaOptions are provided. DSv1
   * receives an empty DeltaOptions (no parameters), while DSv2 receives Optional.empty(). This
   * tests the equivalence between these two approaches.
   */
  @Test
  public void testGetStartingVersion_noOptions(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_no_options_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Create 5 versions (version 0 = CREATE TABLE, versions 1-5 = INSERTs)
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    // dsv1
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaOptions emptyOptions = emptyDeltaOptions();
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath, emptyOptions);
    scala.Option<Object> dsv1Result = deltaSource.getStartingVersion();

    // dsv2
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(new Configuration()));
    DeltaV2MicroBatchStream dsv2Stream =
        createTestStreamWithDefaults(snapshotManager, new Configuration(), emptyDeltaOptions());
    scala.Option<Object> dsv2Result = dsv2Stream.getStartingVersion();

    compareStartingVersionResults(dsv1Result, dsv2Result, Optional.empty(), "No options provided");
  }

  /** Test that verifies both DSv1 and DSv2 handle negative startingVersion values identically. */
  @Test
  public void testGetStartingVersion_negativeVersion_throwsError(@TempDir File tempDir)
      throws Exception {
    // Negative values are rejected during DeltaOptions parsing, before getStartingVersion is
    // called.
    assertThrows(IllegalArgumentException.class, () -> createDeltaOptions("startingVersion", "-1"));
  }

  /**
   * Parameterized test that verifies both DSv1 and DSv2 handle the protocol validation behavior
   * identically with the validation flag on/off.
   *
   * <p>When protocol validation is enabled, validateProtocolAt is called and must succeed. When
   * disabled, the code immediately falls back to checkVersionExists without protocol validation.
   */
  @ParameterizedTest
  @MethodSource("protocolValidationParameters")
  public void testGetStartingVersion_protocolValidationFlag(
      boolean enableProtocolValidation,
      String startingVersion,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_protocol_fallback_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Create 5 versions (version 0 = CREATE TABLE, versions 1-5 = INSERTs)
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    // Test with protocol validation enabled/disabled
    String configKey = DeltaSQLConf.FAST_DROP_FEATURE_STREAMING_ALWAYS_VALIDATE_PROTOCOL().key();
    try {
      spark.conf().set(configKey, String.valueOf(enableProtocolValidation));
      testAndCompareStartingVersion(
          testTablePath,
          startingVersion,
          Optional.of(Long.parseLong(startingVersion)),
          testDescription);
    } finally {
      spark.conf().unset(configKey);
    }
  }

  /** Provides test parameters for protocol validation scenarios. */
  private static Stream<Arguments> protocolValidationParameters() {
    return Stream.of(
        Arguments.of(
            /* enableProtocolValidation= */ true,
            /* startingVersion= */ "2",
            "Protocol validation enabled"),
        Arguments.of(
            /* enableProtocolValidation= */ false,
            /* startingVersion= */ "3",
            "Protocol validation disabled"));
  }

  // TODO(#5320): Add test for unsupported table feature
  // Test case where protocol validation encounters an unsupported table feature and throws
  // (does NOT fall back to checkVersionExists). This is difficult to test reliably as it
  // requires creating a table with features that Kernel doesn't support, which Spark SQL
  // validates upfront. This scenario is tested through integration tests.

  /**
   * Test case where protocol validation fails with a non-feature exception (snapshot cannot be
   * recreated), but checkVersionExists succeeds (commit logically exists).
   *
   * <p>Scenario: After creating a checkpoint at version 10, old log files 0-5 are deleted
   * (simulating log cleanup by timestamp). This makes version 7 non-recreatable (it exists between
   * the deleted logs and the checkpoint). Protocol validation fails when trying to build snapshot
   * at version 7, but checkVersionExists succeeds because the commit still logically exists.
   */
  @Test
  public void testGetStartingVersion_protocolValidationNonFeatureExceptionFallback(
      @TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_non_recreatable_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // Create 10 versions (version 0 = CREATE TABLE, versions 1-10 = INSERTs)
    insertVersions(
        testTableName,
        /* numVersions= */ 10,
        /* rowsPerVersion= */ 1,
        /* includeEmptyVersion= */ false);

    // Create checkpoint at version 10
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    Snapshot snapshotV10 =
        deltaLog.getSnapshotAt(
            10, Option.<CheckpointInstance>empty(), Option.<CatalogTable>empty(), false);
    deltaLog.checkpoint(snapshotV10, Option.<CatalogTable>empty(), Option.<AMTTriggerMode>empty());

    // Simulate log cleanup by timestamp: delete logs 0-5
    // This makes version 7 non-recreatable while allowing DeltaLog to load the latest snapshot
    Path logPath = new Path(testTablePath, "_delta_log");
    for (long version = 0; version <= 5; version++) {
      Path logFile = new Path(logPath, String.format("%020d.json", version));
      File file = new File(logFile.toUri().getPath());
      if (file.exists()) {
        file.delete();
      }
    }

    // Test with startingVersion=7 (a version that's no longer recreatable but logically exists)
    String startingVersion = "7";

    // dsv1
    DeltaLog freshDeltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource =
        createDeltaSource(
            freshDeltaLog, testTablePath, createDeltaOptions("startingVersion", startingVersion));
    scala.Option<Object> dsv1Result = deltaSource.getStartingVersion();

    // dsv2
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(new Configuration()));
    DeltaV2MicroBatchStream dsv2Stream =
        createTestStreamWithDefaults(
            snapshotManager,
            new Configuration(),
            createDeltaOptions("startingVersion", startingVersion));
    scala.Option<Object> dsv2Result = dsv2Stream.getStartingVersion();

    compareStartingVersionResults(
        dsv1Result,
        dsv2Result,
        Optional.of(Long.parseLong(startingVersion)),
        "Protocol validation fallback with non-recreatable version");
  }

  /**
   * Test that verifies parity between DSv1 DeltaSource.getStartingVersion and DSv2
   * DeltaV2MicroBatchStream.getStartingVersion when using startingTimestamp option.
   *
   * <p>Uses ICT (In-Commit Timestamps) so we can read exact commit timestamps from the delta log
   * and test the boundary case where startingTimestamp exactly equals a commit time.
   */
  @Test
  public void testGetStartingVersionFromTimestamp(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_starting_timestamp_" + System.nanoTime();

    // Enable ICT so commit timestamps are deterministic and stored in the delta log
    sql(
        "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s'"
            + " TBLPROPERTIES ('delta.enableInCommitTimestamps' = 'true')",
        testTableName, testTablePath); // Version 0

    String beforeV1TS = new Timestamp(System.currentTimeMillis()).toString();
    // Version 1
    sql("INSERT INTO %s VALUES (1, 'User1')", testTableName);
    Thread.sleep(10);
    String betweenV1V2TS = new Timestamp(System.currentTimeMillis()).toString();
    // Version 2
    sql("INSERT INTO %s VALUES (2, 'User2')", testTableName);
    Thread.sleep(10);
    String afterV2TS = new Timestamp(System.currentTimeMillis()).toString();

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));

    // Read exact commit timestamps from the delta log for boundary testing
    scala.collection.Seq<DeltaHistory> history =
        deltaLog.history().getHistory(0L, scala.Option.apply(2L), scala.Option.empty());
    java.util.Map<Long, Timestamp> versionTimestamps = new java.util.HashMap<>();
    for (int i = 0; i < history.size(); i++) {
      DeltaHistory entry = history.apply(i);
      long version = (long) entry.version().get();
      versionTimestamps.put(version, entry.timestamp());
    }
    String v1ExactTS = versionTimestamps.get(1L).toString();
    String v2ExactTS = versionTimestamps.get(2L).toString();

    class TimestampTestCase {
      final String timestamp;
      final long expectedVersion;
      final String message;

      TimestampTestCase(String timestamp, long expectedVersion, String message) {
        this.timestamp = timestamp;
        this.expectedVersion = expectedVersion;
        this.message = message;
      }
    }

    TimestampTestCase[] testCases = {
      new TimestampTestCase(beforeV1TS, 1L, "timestamp between v0 and v1 should return version 1"),
      new TimestampTestCase(
          v1ExactTS, 1L, "timestamp exactly at v1 commit time should return version 1"),
      new TimestampTestCase(
          betweenV1V2TS, 2L, "timestamp between v1 and v2 should return version 2"),
      new TimestampTestCase(
          v2ExactTS, 2L, "timestamp exactly at v2 commit time should return version 2")
    };
    for (TimestampTestCase testCase : testCases) {
      String timestamp = testCase.timestamp;
      long expectedVersion = testCase.expectedVersion;
      String message = testCase.message;

      // dsv1
      DeltaSource deltaSource =
          createDeltaSource(
              deltaLog, testTablePath, createDeltaOptions("startingTimestamp", timestamp));
      scala.Option<Object> dsv1Result = deltaSource.getStartingVersion();

      // dsv2
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(new Configuration()));
      DeltaV2MicroBatchStream dsv2Stream =
          createTestStreamWithDefaults(
              snapshotManager,
              new Configuration(),
              createDeltaOptions("startingTimestamp", timestamp));
      scala.Option<Object> dsv2Result = dsv2Stream.getStartingVersion();

      compareStartingVersionResults(dsv1Result, dsv2Result, Optional.of(expectedVersion), message);
    }

    // dsv1
    DeltaSource deltaSource =
        createDeltaSource(
            deltaLog, testTablePath, createDeltaOptions("startingTimestamp", afterV2TS));
    DeltaAnalysisException dsv1Exception =
        assertThrows(
            DeltaAnalysisException.class,
            deltaSource::getStartingVersion,
            String.format(
                "DSv1 should throw when no commit after timestamp and not allow out of range"));

    // dsv2
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(new Configuration()));
    DeltaV2MicroBatchStream dsv2Stream =
        createTestStreamWithDefaults(
            snapshotManager,
            new Configuration(),
            createDeltaOptions("startingTimestamp", afterV2TS));
    DeltaAnalysisException dsv2Exception =
        assertThrows(
            DeltaAnalysisException.class,
            dsv2Stream::getStartingVersion,
            String.format(
                "DSv2 should throw when no commit after timestamp and not allow out of range"));

    assertEquals(
        dsv1Exception.getErrorClass(),
        dsv2Exception.getErrorClass(),
        "v1 connector and v2 connector should throw the same error class when no commit after timestamp and not allow out of range");
    assertEquals(
        dsv1Exception.getMessageParameters(),
        dsv2Exception.getMessageParameters(),
        "v1 connector and v2 connector should throw the same error messages when no commit after timestamp and not allow out of range");
  }

  // ================================================================================================
  // Tests for checkReadIncompatibleSchemaChanges parity between v1 connector vs v2 connector
  // ================================================================================================

  // TODO(#5319): Tests on RESTORE on delta table after applying an additive schema change

  /**
   * Parameterized test that verifies both DSv1 and DSv2 throw DeltaIllegalStateException when
   * encountering forward-fill additive schema change actions.
   */
  @ParameterizedTest
  @MethodSource("additiveSchemaEvolutionScenarios")
  public void testSchemaEvolution_onForwardAdditiveChanges_throwsError(
      ScenarioSetup scenarioSetup,
      Map<String, String> sparkConf,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_forward_additive_changes"
            + Math.abs(testDescription.hashCode())
            + "_"
            + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);

    // Try to read from version 0, which should include commits with METADATA actions
    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    boolean isInitialSnapshot = false;
    Option<DeltaSourceOffset> endOffset = Option.empty();

    try {
      // setup specific spark config
      sparkConf.forEach((key, value) -> spark.conf().set(key, value));

      // Create DSv1 DeltaSource
      DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
      DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);

      // Create Delta V2 micro-batch stream
      Configuration hadoopConf = new Configuration();
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
      DeltaV2MicroBatchStream stream =
          createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

      // Execute schema change after source initialization to ensure forward change
      scenarioSetup.setup(testTableName, tempDir);

      DeltaIllegalStateException dsv1Exception =
          assertThrows(
              DeltaIllegalStateException.class,
              () -> {
                ClosableIterator<IndexedFile> deltaChanges =
                    deltaSource.getFileChanges(
                        fromVersion,
                        fromIndex,
                        isInitialSnapshot,
                        endOffset,
                        /* verifyMetadataAction= */ true);
                // Consume the iterator to trigger validation
                while (deltaChanges.hasNext()) {
                  // Exception is thrown by .next() when it encounters a REMOVE
                  deltaChanges.next();
                }
                deltaChanges.close();
              },
              String.format("DSv1 should throw on METADATA for scenario: %s", testDescription));

      DeltaIllegalStateException dsv2Exception =
          assertThrows(
              DeltaIllegalStateException.class,
              () -> {
                ClosableIterator<IndexedFile> kernelChanges =
                    stream.getFileChanges(
                        fromVersion,
                        fromIndex,
                        isInitialSnapshot,
                        ScalaUtils.toJavaOptional(endOffset));
                try {
                  // Consume the iterator to trigger validation (if not already triggered)
                  while (kernelChanges.hasNext()) {
                    kernelChanges.next();
                  }
                  kernelChanges.close();
                } finally {
                  // Make sure to close the iterator even if exception occurs
                  if (kernelChanges != null) {
                    try {
                      kernelChanges.close();
                    } catch (Exception ignored) {
                    }
                  }
                }
              },
              String.format("DSv2 should throw on METADATA for scenario: %s", testDescription));

      assertEquals(
          dsv1Exception.getErrorClass(),
          dsv2Exception.getErrorClass(),
          "v1 connector and v2 connector should throw the same error class on forward-fill additive schema changes");
      assertEquals(
          dsv1Exception.getMessageParameters(),
          dsv2Exception.getMessageParameters(),
          "v1 connector and v2 connector should throw the same error messages on forward-fill additive schema changes");
    } finally {
      // recover spark config to original state
      sparkConf.forEach((key, value) -> spark.conf().unset(key));
    }
  }

  /**
   * Parameterized test that verifies both DSv1 and DSv2 return the same file changes when
   * encountering backfill additive schema change actions.
   */
  @ParameterizedTest
  @MethodSource("additiveSchemaEvolutionScenarios")
  public void testSchemaEvolution_onBackfillAdditiveChanges(
      ScenarioSetup scenarioSetup,
      Map<String, String> sparkConf,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_backfill_additive_changes"
            + Math.abs(testDescription.hashCode())
            + "_"
            + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);

    // Execute schema change before source initialization to ensure backfill change
    scenarioSetup.setup(testTableName, tempDir);

    // Try to read from version 0, which should include commits with METADATA actions
    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    boolean isInitialSnapshot = false;
    Option<DeltaSourceOffset> endOffset = Option.empty();

    try {
      // setup specific spark config
      sparkConf.forEach((key, value) -> spark.conf().set(key, value));

      // Test DSv1 DeltaSource
      DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
      DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
      ClosableIterator<IndexedFile> deltaChanges =
          deltaSource.getFileChanges(
              fromVersion,
              fromIndex,
              isInitialSnapshot,
              endOffset,
              /* verifyMetadataAction= */ true);
      List<IndexedFile> deltaFilesList = new ArrayList<>();
      while (deltaChanges.hasNext()) {
        deltaFilesList.add(deltaChanges.next());
      }
      deltaChanges.close();

      // Test Delta V2 micro-batch stream
      Configuration hadoopConf = new Configuration();
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
      DeltaV2MicroBatchStream stream =
          createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
      try (ClosableIterator<IndexedFile> kernelChanges =
          stream.getFileChanges(
              fromVersion, fromIndex, isInitialSnapshot, ScalaUtils.toJavaOptional(endOffset))) {
        List<IndexedFile> kernelFilesList = new ArrayList<>();
        while (kernelChanges.hasNext()) {
          kernelFilesList.add(kernelChanges.next());
        }
        compareFileChanges(deltaFilesList, kernelFilesList);
      }
    } finally {
      // recover spark config to original state
      sparkConf.forEach((key, value) -> spark.conf().unset(key));
    }
  }

  /**
   * Parameterized test that verifies both DSv1 and DSv2 throw Exception when encountering
   * forward-fill non-additive schema change actions.
   */
  @ParameterizedTest
  @MethodSource("nonAdditiveSchemaEvolutionScenarios")
  public void testSchemaEvolution_onForwardNonAdditiveChanges_throwsError(
      ScenarioSetup scenarioSetup,
      Map<String, String> sparkConf,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_forward_non_additive_changes"
            + Math.abs(testDescription.hashCode())
            + "_"
            + System.nanoTime();

    createSchemaEvolutionTestTable(testTablePath, testTableName);

    // Try to read from version 0, which should include commits with METADATA actions
    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    boolean isInitialSnapshot = false;
    Option<DeltaSourceOffset> endOffset = Option.empty();

    try {
      // setup specific spark config
      sparkConf.forEach((key, value) -> spark.conf().set(key, value));

      // Create DSv1 DeltaSource
      DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
      DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);

      // Create Delta V2 micro-batch stream
      Configuration hadoopConf = new Configuration();
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
      DeltaV2MicroBatchStream stream =
          createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

      // Execute schema change after source initialization to ensure forward change
      scenarioSetup.setup(testTableName, tempDir);

      DeltaUnsupportedOperationException dsv1Exception =
          assertThrows(
              DeltaUnsupportedOperationException.class,
              () -> {
                ClosableIterator<IndexedFile> deltaChanges =
                    deltaSource.getFileChanges(
                        fromVersion,
                        fromIndex,
                        isInitialSnapshot,
                        endOffset,
                        /* verifyMetadataAction= */ true);
                // Consume the iterator to trigger validation
                while (deltaChanges.hasNext()) {
                  // Exception is thrown by .next() when it encounters a REMOVE
                  deltaChanges.next();
                }
                deltaChanges.close();
              },
              String.format("DSv1 should throw on METADATA for scenario: %s", testDescription));

      DeltaUnsupportedOperationException dsv2Exception =
          assertThrows(
              DeltaUnsupportedOperationException.class,
              () -> {
                ClosableIterator<IndexedFile> kernelChanges =
                    stream.getFileChanges(
                        fromVersion,
                        fromIndex,
                        isInitialSnapshot,
                        ScalaUtils.toJavaOptional(endOffset));
                try {
                  // Consume the iterator to trigger validation (if not already triggered)
                  while (kernelChanges.hasNext()) {
                    kernelChanges.next();
                  }
                  kernelChanges.close();
                } finally {
                  // Make sure to close the iterator even if exception occurs
                  if (kernelChanges != null) {
                    try {
                      kernelChanges.close();
                    } catch (Exception ignored) {
                    }
                  }
                }
              },
              String.format("DSv2 should throw on METADATA for scenario: %s", testDescription));

      assertEquals(
          dsv1Exception.getErrorClass(),
          dsv2Exception.getErrorClass(),
          "v1 connector and v2 connector should throw the same error class on forward-fill non-additive schema changes");
      assertEquals(
          dsv1Exception.getMessageParameters(),
          dsv2Exception.getMessageParameters(),
          "v1 connector and v2 connector should throw the same error messages on forward-fill non-additive schema changes");
    } finally {
      // recover spark config to original state
      sparkConf.forEach((key, value) -> spark.conf().unset(key));
    }
  }

  /**
   * Parameterized test that verifies both DSv1 and DSv2 throw Exception when encountering backfill
   * non-additive schema change actions.
   */
  @ParameterizedTest
  @MethodSource("nonAdditiveSchemaEvolutionScenarios")
  public void testSchemaEvolution_onBackfillNonAdditiveChanges_throwsError(
      ScenarioSetup scenarioSetup,
      Map<String, String> sparkConf,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_backfill_non_additive_changes"
            + Math.abs(testDescription.hashCode())
            + "_"
            + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);

    // Try to read from version 0, which should include commits with METADATA actions
    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    boolean isInitialSnapshot = false;
    Option<DeltaSourceOffset> endOffset = Option.empty();

    try {
      // setup specific spark config
      sparkConf.forEach((key, value) -> spark.conf().set(key, value));

      // Execute schema change before source initialization to ensure backfill change
      scenarioSetup.setup(testTableName, tempDir);

      // Create DSv1 DeltaSource
      DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
      DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);

      // Create Delta V2 micro-batch stream
      Configuration hadoopConf = new Configuration();
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
      DeltaV2MicroBatchStream stream =
          createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());

      DeltaUnsupportedOperationException dsv1Exception =
          assertThrows(
              DeltaUnsupportedOperationException.class,
              () -> {
                ClosableIterator<IndexedFile> deltaChanges =
                    deltaSource.getFileChanges(
                        fromVersion,
                        fromIndex,
                        isInitialSnapshot,
                        endOffset,
                        /* verifyMetadataAction= */ true);
                // Consume the iterator to trigger validation
                while (deltaChanges.hasNext()) {
                  // Exception is thrown by .next() when it encounters a REMOVE
                  deltaChanges.next();
                }
                deltaChanges.close();
              },
              String.format("DSv1 should throw on METADATA for scenario: %s", testDescription));

      DeltaUnsupportedOperationException dsv2Exception =
          assertThrows(
              DeltaUnsupportedOperationException.class,
              () -> {
                ClosableIterator<IndexedFile> kernelChanges =
                    stream.getFileChanges(
                        fromVersion,
                        fromIndex,
                        isInitialSnapshot,
                        ScalaUtils.toJavaOptional(endOffset));
                try {
                  // Consume the iterator to trigger validation (if not already triggered)
                  while (kernelChanges.hasNext()) {
                    kernelChanges.next();
                  }
                  kernelChanges.close();
                } finally {
                  // Make sure to close the iterator even if exception occurs
                  if (kernelChanges != null) {
                    try {
                      kernelChanges.close();
                    } catch (Exception ignored) {
                    }
                  }
                }
              },
              String.format("DSv2 should throw on METADATA for scenario: %s", testDescription));

      assertEquals(
          dsv1Exception.getErrorClass(),
          dsv2Exception.getErrorClass(),
          "v1 connector and v2 connector should throw the same error class on backfill non-additive schema changes");
      assertEquals(
          dsv1Exception.getMessageParameters(),
          dsv2Exception.getMessageParameters(),
          "v1 connector and v2 connector should throw the same error messages on backfill non-additive schema changes");
    } finally {
      // recover spark config to original state
      sparkConf.forEach((key, value) -> spark.conf().unset(key));
    }
  }

  /**
   * Test that verifies DSv1 and DSv2 throw errors when the starting snapshot has an incompatible
   * schema change that gets reverted before the latest version.
   *
   * <p>Scenario: checkReadIncompatibleSchemaChange only checks metadata actions, so it misses the
   * incompatible intermediate state (id → userId → id). The
   * checkReadIncompatibleSchemaChangeOnStreamStartOnce method catches this by validating each
   * snapshot in the range.
   */
  @Test
  public void testSchemaEvolution_onStreamStartOnce(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testDescription = "testSchemaEvolution_onStreamStartOnce";
    String testTableName =
        "test_schema_changes_on_stream_start_once"
            + Math.abs(testDescription.hashCode())
            + "_"
            + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);

    // Execute schema change before source initialization to ensure backfill change
    spark.sql(String.format("ALTER table %s RENAME COLUMN id TO userId", testTableName));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES (3, 'Cathy', 5, named_struct('col1', 18, 'col2', 'SF'))",
            testTableName));
    // Record the version prior to reverting schema change
    long incompatibleSchemaVersion =
        DeltaLog.forTable(spark, new Path(testTablePath))
            .update(false, Option.empty(), Option.empty())
            .version();
    // Revert the schema change
    spark.sql(String.format("ALTER table %s RENAME COLUMN userId TO id", testTableName));
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES (4, 'David', 8, named_struct('col1', 47, 'col2', 'DC'))",
            testTableName));

    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    String tableId = deltaLog.tableId();
    // Try to read from version 0 without readLimit to check all commits
    DeltaSourceOffset startOffset =
        new DeltaSourceOffset(
            tableId,
            incompatibleSchemaVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false);
    ReadLimit readLimit = ReadLimitConfig.noLimit().toReadLimit();

    // Test DSv1 DeltaSource
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath);
    DeltaUnsupportedOperationException dsv1Exception =
        assertThrows(
            DeltaUnsupportedOperationException.class,
            () -> deltaSource.latestOffset(startOffset, readLimit),
            String.format(
                "DSv1 should throw error on stream start for scenario: %s", testDescription));
    assertTrue(
        Arrays.stream(dsv1Exception.getStackTrace())
            .map(StackTraceElement::toString)
            .anyMatch(
                frame -> frame.contains("checkReadIncompatibleSchemaChangeOnStreamStartOnce")),
        "Error should be thrown by 'checkReadIncompatibleSchemaChangeOnStreamStartOnce'");

    // Test Delta V2 micro-batch stream
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    DeltaUnsupportedOperationException dsv2Exception =
        assertThrows(
            DeltaUnsupportedOperationException.class,
            () -> stream.latestOffset(startOffset, readLimit),
            String.format(
                "DSv2 should throw error on stream start for scenario: %s", testDescription));
    assertTrue(
        Arrays.stream(dsv2Exception.getStackTrace())
            .map(StackTraceElement::toString)
            .anyMatch(
                frame -> frame.contains("checkReadIncompatibleSchemaChangeOnStreamStartOnce")),
        "Error should be thrown by 'checkReadIncompatibleSchemaChangeOnStreamStartOnce'");

    assertEquals(
        dsv1Exception.getErrorClass(),
        dsv2Exception.getErrorClass(),
        "v1 connector and v2 connector should throw the same error class on stream start schema changes");
    assertEquals(
        dsv1Exception.getMessageParameters(),
        dsv2Exception.getMessageParameters(),
        "v1 connector and v2 connector should throw the same error messages on stream start schema changes");
  }

  /**
   * Restart after a committed batch, with schema tracking off. The batch ended just before a
   * metadata-only column rename, and nothing was committed after the rename. The next-offset
   * computation checks only the offset's version, which already has the new name. Only the restart
   * check in {@code restoreSchemaTrackingAtCommittedVersion} sees the old name that the batch read,
   * and it must raise the error that V1 raises in its recovery getBatch.
   */
  @Test
  public void testSchemaEvolution_restartCheckSeesSchemaOfCommittedBatch(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_restart_check_committed_batch_" + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    long lastReadVersion = deltaLog.unsafeVolatileSnapshot().version();
    // The committed batch read all files up to lastReadVersion, so it ended at the next version.
    DeltaSourceOffset committedEndOffset =
        new DeltaSourceOffset(
            deltaLog.tableId(),
            lastReadVersion + 1,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false);
    // A metadata-only rename at lastReadVersion + 1; then the query restarts.
    spark.sql(String.format("ALTER table %s RENAME COLUMN id TO userId", testTableName));

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    // Without the restart check, the next-offset computation finds no file change and throws
    // nothing.
    DeltaStreamingNonAdditiveSchemaIncompatibleException e =
        assertThrows(
            DeltaStreamingNonAdditiveSchemaIncompatibleException.class,
            () -> stream.latestOffset(committedEndOffset, ReadLimitConfig.noLimit().toReadLimit()));
    // The error class depends on the schema-tracking config; both variants have this SQLSTATE.
    assertTrue(
        Arrays.asList(
                "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE",
                "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE_USE_SCHEMA_LOG")
            .contains(e.getErrorClass()),
        "Unexpected error class: " + e.getErrorClass());
    assertEquals("42KD4", e.getSqlState());
    // The error carries the schema of the committed batch (old name) and the schema at restart
    // (new name).
    List<String> committedBatchColumns = Arrays.asList(e.readSchema().fieldNames());
    assertTrue(committedBatchColumns.contains("id") && !committedBatchColumns.contains("userId"));
    assertTrue(Arrays.asList(e.incompatibleSchema().fieldNames()).contains("userId"));
  }

  /**
   * Pass the offsets of an initial snapshot planned before a column rename to a source opened after
   * the rename. The planner must reject the range because the snapshot still has the old column
   * name.
   */
  @Test
  public void testPlanInputPartitions_checksSchemaAtPlannedBatchStart(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_planned_batch_check_" + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    long plannedVersion = deltaLog.unsafeVolatileSnapshot().version();
    // The planned batch read the initial snapshot at plannedVersion and ended at the next version.
    DeltaSourceOffset plannedStart =
        new DeltaSourceOffset(
            deltaLog.tableId(),
            plannedVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ true);
    DeltaSourceOffset plannedEnd =
        new DeltaSourceOffset(
            deltaLog.tableId(),
            plannedVersion + 1,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false);
    // Rename the column before constructing the source.
    spark.sql(String.format("ALTER table %s RENAME COLUMN id TO userId", testTableName));

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    try {
      DeltaStreamingNonAdditiveSchemaIncompatibleException e =
          assertThrows(
              DeltaStreamingNonAdditiveSchemaIncompatibleException.class,
              () -> stream.planInputPartitions(plannedStart, plannedEnd));
      // The error class depends on the schema-tracking config; both variants have this SQLSTATE.
      assertTrue(
          Arrays.asList(
                  "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE",
                  "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE_USE_SCHEMA_LOG")
              .contains(e.getErrorClass()),
          "Unexpected error class: " + e.getErrorClass());
      assertEquals("42KD4", e.getSqlState());
      List<String> plannedBatchColumns = Arrays.asList(e.readSchema().fieldNames());
      assertTrue(
          plannedBatchColumns.contains("id") && !plannedBatchColumns.contains("userId"),
          "Planned batch columns: " + plannedBatchColumns);
      List<String> incompatibleColumns = Arrays.asList(e.incompatibleSchema().fieldNames());
      assertTrue(
          incompatibleColumns.contains("userId"), "Incompatible columns: " + incompatibleColumns);
    } finally {
      stream.stop();
    }
  }

  /**
   * A start offset at the beginning of an initial snapshot restores the schema tracking state at
   * that snapshot's version, not at the version before it.
   */
  @Test
  public void testLatestOffset_restoresSchemaTrackingAtInitialSnapshotVersion(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_restore_initial_snapshot_" + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    long plannedVersion = deltaLog.unsafeVolatileSnapshot().version();
    DeltaSourceOffset plannedStart =
        new DeltaSourceOffset(
            deltaLog.tableId(),
            plannedVersion,
            DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ true);
    // A new commit lands before the restart.
    spark.sql(
        String.format(
            "INSERT INTO %s VALUES (3, 'Carol', 1.5, named_struct('col1', 41, 'col2', 'SF'))",
            testTableName));

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    String checkpointLocation = new File(tempDir, "checkpoint").getAbsolutePath();
    DeltaSourceMetadataTrackingLog trackingLog =
        createTrackingLog(
            snapshotManager,
            new File(tempDir, "schema_tracking").getAbsolutePath(),
            checkpointLocation,
            Collections.emptyMap());
    DeltaV2MicroBatchStream stream =
        createSchemaTrackingTestStream(
            snapshotManager,
            hadoopConf,
            emptyDeltaOptions(),
            testTablePath,
            snapshotManager.loadLatestSnapshot().schema(),
            Option.apply(trackingLog),
            checkpointLocation);
    try {
      stream.latestOffset(plannedStart, ReadLimitConfig.noLimit().toReadLimit());
      assertEquals(
          plannedVersion, trackingLog.getCurrentTrackedMetadata().get().deltaCommitVersion());
    } finally {
      stream.stop();
    }
  }

  /** Both tracking-log write paths load the latest table id before writing an entry. */
  @ParameterizedTest(name = "atBarrier={0}, failLookup={1}")
  @CsvSource({"true, false", "false, false", "true, true", "false, true"})
  void schemaLogEntryNamesTheLatestTableId(
      boolean atBarrier, boolean failLookup, @TempDir File tempDir) throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "schema_log_table_id_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    withSQLConf(
        DeltaSQLConf.DELTA_ASYNC_UPDATE_STALENESS_TIME_LIMIT().key(),
        "0",
        () -> {
          PathBasedSnapshotManager manager =
              new PathBasedSnapshotManager(
                  tablePath, createKernelContext(spark.sessionState().newHadoopConf()));
          Snapshot initial = manager.loadLatestSnapshot();
          String checkpoint = initial.dataPath() + "/_checkpoint";
          DeltaSourceMetadataTrackingLog log =
              createTrackingLog(
                  manager,
                  new File(tempDir, "schema_tracking").getAbsolutePath(),
                  checkpoint,
                  Collections.emptyMap());
          PersistedMetadata seed =
              log.writeNewMetadata(
                  PersistedMetadata.apply(
                      initial.metadata().id(),
                      initial.version(),
                      initial.metadata(),
                      initial.protocol(),
                      checkpoint),
                  false);
          DeltaV2TableManager tableManager =
              spy(
                  DeltaV2TableManagerCache$.MODULE$.forTable(
                      spark, tablePath, Collections.emptyMap(), Option.empty()));
          DeltaV2MicroBatchStream stream =
              createTestStream(tableManager, initial, Option.apply(log));
          try {
            spark.sql("ALTER TABLE " + tableName + " ADD COLUMNS (age INT)");
            Metadata changed = stream.streamingBackend().getSnapshotAt(1L).metadata();
            String replacementId = UUID.randomUUID().toString();
            // Replace the table id at v2 after the stream has pinned v0 for reading.
            Files.writeString(
                new File(tempDir, "_delta_log/00000000000000000002.json").toPath(),
                changed.json().replace(changed.id(), replacementId) + "\n");

            long barrier = DeltaSourceOffset.METADATA_CHANGE_INDEX();
            DeltaSourceOffset offset = DeltaSourceOffset.apply(changed.id(), 1L, barrier, false);
            Executable writeEntry =
                () -> {
                  if (atBarrier) {
                    stream.commit(offset);
                  } else {
                    stream.getSnapshotAt(2L);
                  }
                };
            if (failLookup) {
              IllegalStateException failure =
                  new IllegalStateException("latest snapshot unavailable");
              doThrow(failure).when(tableManager).loadLatestSnapshot(any(), eq(false));
              assertSame(failure, assertThrows(IllegalStateException.class, writeEntry));
              assertEquals(0L, log.getCurrentTrackedSeqNum());
              assertEquals(seed, log.getLatestMetadata().get());
            } else {
              DeltaRuntimeException error = assertThrows(DeltaRuntimeException.class, writeEntry);
              // The config parameter lists table properties in map iteration order.
              Set<String> expectedProperties =
                  ScalaUtils.toJavaMap(changed.configuration()).entrySet().stream()
                      .map(entry -> entry.getKey() + ":" + entry.getValue())
                      .collect(Collectors.toSet());
              String config = error.getMessageParameters().getOrDefault("config", "");
              assertEquals(
                  expectedProperties, config.isEmpty() ? Set.of() : Set.of(config.split(", ")));
              checkError(
                  error,
                  "DELTA_STREAMING_METADATA_EVOLUTION",
                  "22000",
                  Map.of(
                      "schema", changed.schema().treeString(),
                      "config", config,
                      "protocol", initial.protocol().simpleString()));
              assertEquals(replacementId, log.getCurrentTrackedMetadata().get().tableId());
            }
          } finally {
            stream.stop();
          }
        });
  }

  @ParameterizedTest(name = "plannedEndVersion={0}")
  @ValueSource(booleans = {false, true})
  void logInitializationTranslatesAMissingStartSnapshotFile(
      boolean plannedEndVersion, @TempDir File tempDir) {
    FileNotFoundException missing = new FileNotFoundException("missing commit file");
    DeltaV2MicroBatchStream stream =
        streamWithFailingSnapshotLoad(tempDir, "missing_start_snapshot_", missing);
    try {
      Option<Object> endVersion = plannedEndVersion ? Option.apply(0L) : Option.empty();
      DeltaFileNotFoundException error =
          assertThrows(
              DeltaFileNotFoundException.class,
              () -> stream.initializeMetadataTrackingAndExitStream(0L, endVersion, false));
      checkError(error, "DELTA_LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE", "42K03", Map.of());
      assertSame(missing, error.getCause());
    } finally {
      stream.stop();
    }
  }

  /**
   * Like V1: a missing log file while the initial snapshot loads fails with
   * DELTA_LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE, caused by the file error.
   */
  @Test
  void initialSnapshotTranslatesAMissingSnapshotFile(@TempDir File tempDir) {
    FileNotFoundException missing = new FileNotFoundException("missing commit file");
    DeltaV2MicroBatchStream stream =
        streamWithFailingSnapshotLoad(tempDir, "missing_initial_snapshot_", missing);
    try {
      DeltaFileNotFoundException error =
          assertThrows(DeltaFileNotFoundException.class, () -> stream.getSnapshotAt(0L));
      checkError(error, "DELTA_LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE", "42K03", Map.of());
      assertSame(missing, error.getCause());
    } finally {
      stream.stop();
    }
  }

  /**
   * Returns a stream over a new empty table whose table manager throws {@code missing} when it
   * loads the snapshot at version 0, after the stream has captured its snapshot.
   */
  private DeltaV2MicroBatchStream streamWithFailingSnapshotLoad(
      File tempDir, String tableNamePrefix, FileNotFoundException missing) {
    String tablePath = tempDir.getAbsolutePath();
    createEmptyTestTable(tablePath, tableNamePrefix + System.nanoTime());
    // Inject a raw file error at the backend boundary, after the stream captures its snapshot.
    DeltaV2TableManager manager =
        spy(
            DeltaV2TableManagerCache$.MODULE$.forTable(
                spark, tablePath, Collections.emptyMap(), Option.empty()));
    Snapshot snapshot = manager.loadLatestSnapshot(DeltaV2QueryContext$.MODULE$.empty(), false);
    DeltaV2MicroBatchStream stream = createTestStream(manager, snapshot);
    doAnswer(
            invocation -> {
              throw missing;
            })
        .when(manager)
        .loadSnapshotAt(eq(0L), any());
    return stream;
  }

  private static void checkError(
      SparkThrowable error, String condition, String sqlState, Map<String, String> parameters) {
    assertEquals(condition, error.getCondition());
    assertEquals(sqlState, error.getSqlState());
    assertEquals(parameters, error.getMessageParameters());
  }

  /**
   * Like V1: when the start snapshot of a column mapping table does not load, latestOffset fails
   * with DELTA_STREAMING_CHECK_COLUMN_MAPPING_NO_SNAPSHOT from the stream-start schema check,
   * caused by the load failure. A non-fatal Error, such as an AssertionError, is a load failure
   * too.
   */
  @ParameterizedTest(name = "loadFailureIsAnError={0}")
  @CsvSource({"false", "true"})
  void streamStartCheckFailsWhenTheColumnMappingStartSnapshotDoesNotLoad(
      boolean loadFailureIsAnError, @TempDir File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "stream_start_check_cm_" + System.nanoTime();
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s' "
                + "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')",
            tableName, tablePath));
    insertTwoCommits(tableName);
    DeltaV2TableManager tableManager = spyTableManager(tablePath);
    DeltaV2MicroBatchStream stream = createStreamOnLatestSnapshot(tableManager);
    try {
      Throwable loadFailure =
          loadFailureIsAnError
              ? new AssertionError("injected snapshot load failure")
              : new IllegalStateException("injected snapshot load failure");
      doThrow(loadFailure).when(tableManager).loadSnapshotAt(anyLong(), any());

      DeltaAnalysisException error =
          assertThrows(
              DeltaAnalysisException.class,
              () -> stream.latestOffset(offsetAtVersion(tablePath, 1L), ReadLimit.allAvailable()));
      String unsafeColumnMappingRead =
          DeltaSQLConf.DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES()
              .key();
      checkError(
          error,
          "DELTA_STREAMING_CHECK_COLUMN_MAPPING_NO_SNAPSHOT",
          "KD002",
          Map.of("config", unsafeColumnMappingRead));
      assertSame(loadFailure, error.getCause());
    } finally {
      stream.stop();
    }
  }

  /**
   * Like V1: the stream-start schema check in latestOffset loads the start snapshot only when one
   * of its checks needs it. With the unsafe column mapping read and the unsafe stream-start read
   * on, and type widening off, no check runs. Control: with the defaults, the same call loads it.
   */
  @Test
  void streamStartCheckDoesNotLoadTheStartSnapshotWhenNoCheckRuns(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "stream_start_check_lazy_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    insertTwoCommits(tableName);
    String unsafeColumnMappingRead =
        DeltaSQLConf.DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES()
            .key();
    String unsafeStreamStartRead =
        DeltaSQLConf
            .DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_SCHEMA_CHANGES_DURING_STREAM_START()
            .key();
    String typeWidening = DeltaSQLConf.DELTA_ALLOW_TYPE_WIDENING_STREAMING_SOURCE().key();
    withSQLConf(
        unsafeColumnMappingRead,
        "true",
        () ->
            withSQLConf(
                unsafeStreamStartRead,
                "true",
                () ->
                    withSQLConf(
                        typeWidening,
                        "false",
                        () -> assertStartSnapshotLoads(tablePath, /* expectedLoads= */ never()))));
    assertStartSnapshotLoads(tablePath, /* expectedLoads= */ atLeastOnce());
  }

  /**
   * Like V1: with the unsafe column mapping read and the unsafe stream-start read on, the type
   * widening check still needs the start snapshot, so latestOffset loads it on a table with type
   * widening.
   */
  @Test
  void streamStartCheckLoadsTheStartSnapshotForTypeWidening(@TempDir File tempDir)
      throws Exception {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "stream_start_check_type_widening_" + System.nanoTime();
    spark.sql(
        String.format(
            "CREATE TABLE %s (id INT, name STRING) USING delta LOCATION '%s' "
                + "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')",
            tableName, tablePath));
    insertTwoCommits(tableName);
    String unsafeColumnMappingRead =
        DeltaSQLConf.DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES()
            .key();
    String unsafeStreamStartRead =
        DeltaSQLConf
            .DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_SCHEMA_CHANGES_DURING_STREAM_START()
            .key();
    String typeWidening = DeltaSQLConf.DELTA_ALLOW_TYPE_WIDENING_STREAMING_SOURCE().key();
    withSQLConf(
        unsafeColumnMappingRead,
        "true",
        () ->
            withSQLConf(
                unsafeStreamStartRead,
                "true",
                () ->
                    withSQLConf(
                        typeWidening,
                        "true",
                        () ->
                            assertStartSnapshotLoads(
                                tablePath, /* expectedLoads= */ atLeastOnce()))));
  }

  /**
   * Runs latestOffset from version 1 on a new stream over the table at {@code tablePath} and checks
   * how often the stream loads a snapshot. On this path only the stream-start check loads one.
   */
  private void assertStartSnapshotLoads(String tablePath, VerificationMode expectedLoads) {
    DeltaV2TableManager tableManager = spyTableManager(tablePath);
    DeltaV2MicroBatchStream stream = createStreamOnLatestSnapshot(tableManager);
    try {
      clearInvocations(tableManager);
      stream.latestOffset(offsetAtVersion(tablePath, 1L), ReadLimit.allAvailable());
      verify(tableManager, expectedLoads).loadSnapshotAt(anyLong(), any());
    } finally {
      stream.stop();
    }
  }

  /**
   * Like V1: the stream-start schema check in latestOffset catches only non-fatal errors of the
   * start snapshot load, so a raw InterruptedException (a query stop) is not swallowed.
   */
  @Test
  void streamStartCheckRethrowsAnInterruptedStartSnapshotLoad(@TempDir File tempDir) {
    String tablePath = tempDir.getAbsolutePath();
    String tableName = "stream_start_check_interrupt_" + System.nanoTime();
    createEmptyTestTable(tablePath, tableName);
    insertTwoCommits(tableName);
    DeltaV2TableManager tableManager = spyTableManager(tablePath);
    DeltaV2MicroBatchStream stream = createStreamOnLatestSnapshot(tableManager);
    try {
      InterruptedException interrupt = new InterruptedException("injected interrupt");
      // Version 0: the restart hook checks from the version before the offset at version 1.
      doAnswer(
              invocation -> {
                throw interrupt;
              })
          .when(tableManager)
          .loadSnapshotAt(eq(0L), any());

      InterruptedException error =
          assertThrows(
              InterruptedException.class,
              () -> stream.latestOffset(offsetAtVersion(tablePath, 1L), ReadLimit.allAvailable()));
      assertSame(interrupt, error);
    } finally {
      stream.stop();
    }
  }

  /** Adds versions 1 and 2 to {@code tableName}, so latestOffset from version 1 finds files. */
  private void insertTwoCommits(String tableName) {
    spark.sql(String.format("INSERT INTO %s VALUES (1, 'a')", tableName));
    spark.sql(String.format("INSERT INTO %s VALUES (2, 'b')", tableName));
  }

  /** The offset at the start of {@code version} of the table at {@code tablePath}. */
  private DeltaSourceOffset offsetAtVersion(String tablePath, long version) {
    String tableId = DeltaLog.forTable(spark, new Path(tablePath)).tableId();
    boolean isInitialSnapshot = false;
    return new DeltaSourceOffset(
        tableId, version, DeltaSourceOffset.BASE_INDEX(), isInitialSnapshot);
  }

  /** A spy of the table manager of the table at {@code tablePath}, so a test can stub its loads. */
  private DeltaV2TableManager spyTableManager(String tablePath) {
    return spy(
        DeltaV2TableManagerCache$.MODULE$.forTable(
            spark, tablePath, Collections.emptyMap(), Option.empty()));
  }

  /** A stream on the latest snapshot that reads the table through {@code tableManager}. */
  private DeltaV2MicroBatchStream createStreamOnLatestSnapshot(DeltaV2TableManager tableManager) {
    return createTestStream(
        tableManager, tableManager.loadLatestSnapshot(DeltaV2QueryContext$.MODULE$.empty(), false));
  }

  @Test
  public void initialSnapshotReplacesStaleTrackedSchema(@TempDir File tempDir) throws Exception {
    String unsafeRead =
        DeltaSQLConf.DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES()
            .key();
    withSQLConf(unsafeRead, "false", () -> checkInitialSnapshotReplacement(tempDir));
  }

  private void checkInitialSnapshotReplacement(File tempDir) throws Exception {
    String path = tempDir.getAbsolutePath();
    String table = "initial_snapshot_" + System.nanoTime();
    try {
      createSchemaEvolutionTestTable(path, table);
      Configuration conf = new Configuration();
      PathBasedSnapshotManager manager =
          new PathBasedSnapshotManager(path, createKernelContext(conf));
      Snapshot initial = manager.loadLatestSnapshot();
      String checkpoint = new File(tempDir, "checkpoint").getAbsolutePath();
      DeltaSourceMetadataTrackingLog log =
          createTrackingLog(
              manager,
              new File(tempDir, "schema_tracking").getAbsolutePath(),
              checkpoint,
              Collections.emptyMap());
      // The first attempt persisted a schema but never returned a starting offset.
      log.writeNewMetadata(
          PersistedMetadata.apply(
              initial.metadata().id(),
              initial.version(),
              initial.metadata(),
              initial.protocol(),
              checkpoint),
          /* replaceCurrent= */ false);

      spark.sql("ALTER TABLE " + table + " RENAME COLUMN id TO userId");
      Snapshot renamed = manager.loadLatestSnapshot();
      DeltaV2MicroBatchStream stream =
          createSchemaTrackingTestStream(
              manager,
              conf,
              emptyDeltaOptions(),
              path,
              initial.schema(),
              Option.apply(log),
              checkpoint);
      try {
        Offset start = stream.initialOffset();
        assertTrue(((DeltaSourceOffset) start).isInitialSnapshot());
        DeltaRuntimeException error =
            assertThrows(
                DeltaRuntimeException.class,
                () -> stream.latestOffset(start, ReadLimit.allAvailable()));
        assertMetadataEvolutionException(error, "when restarting on a changed initial snapshot");
        PersistedMetadata current = log.getCurrentTrackedMetadata().get();
        assertEquals(renamed.version(), current.deltaCommitVersion());
        assertEquals(renamed.metadata().schema(), current.dataSchema());
        assertTrue(log.getPreviousTrackedMetadata().isEmpty());
      } finally {
        stream.stop();
      }
    } finally {
      spark.sql("DROP TABLE IF EXISTS " + table);
    }
  }

  /**
   * Forward counterpart: schema change is applied AFTER stream construction, so the source's
   * snapshot-at-init is pre-change. Only one restart is needed:
   *
   * <ol>
   *   <li>First {@code latestOffset} runs the eager-init path, which writes the pre-change schema
   *       to the empty log. No throw, because the fresh stream's read schema matches what
   *       eager-init wrote. {@code latestOffset} then scans forward and stops at the barrier.
   *   <li>{@code commit(barrier)} writes the post-change entry to the log and throws.
   *   <li>Restart with post-change schema: barrier advances to {@code POST_METADATA_CHANGE_INDEX}
   *       and {@code commit} succeeds. A row written after the schema change is then read through
   *       the evolved stream to confirm the new schema is honored end-to-end.
   * </ol>
   */
  @ParameterizedTest
  @MethodSource("nonAdditiveSchemaEvolutionLifecycleScenarios")
  public void testSchemaTrackingLifecycle_forward(
      ScenarioSetup scenarioSetup,
      Map<String, String> sparkConf,
      ScenarioSetup insertPostChangeRow,
      Consumer<StructType> assertPostChangeSchema,
      Consumer<InternalRow> assertPostInsertRow,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_forward_lifecycle_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();

    try {
      sparkConf.forEach((k, v) -> spark.conf().set(k, v));

      createSchemaEvolutionTestTable(testTablePath, testTableName);
      DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
      long startVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();
      // createSchemaEvolutionTestTable inserts 2 rows.
      long preChangeRowCount = 2L;

      Configuration hadoopConf = new Configuration();
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
      String schemaTrackingLocation = new File(tempDir, "schema_tracking").getAbsolutePath();
      String checkpointLocation = new File(tempDir, "checkpoint").getAbsolutePath();
      java.util.Map<String, String> optionMap =
          Collections.singletonMap("startingVersion", String.valueOf(startVersion));
      DeltaOptions options = createDeltaOptions(optionMap);
      DeltaSourceMetadataTrackingLog trackingLog =
          createTrackingLog(snapshotManager, schemaTrackingLocation, checkpointLocation, optionMap);

      // Stream constructed BEFORE the schema change — pre-change snapshot is still the latest.
      StructType preChangeSchema = loadSparkSchemaAtVersion(snapshotManager, startVersion);
      DeltaV2MicroBatchStream streamPreChange =
          createSchemaTrackingTestStream(
              snapshotManager,
              hadoopConf,
              options,
              testTablePath,
              preChangeSchema,
              Option.apply(trackingLog),
              checkpointLocation);

      // Apply non-additive schema change AFTER stream init.
      scenarioSetup.setup(testTableName, tempDir);
      long schemaChangeVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();

      Offset startOffset = streamPreChange.initialOffset();
      DeltaSourceOffset startDelta = (DeltaSourceOffset) startOffset;
      assertEquals(startVersion, startDelta.reservoirVersion());
      assertEquals(DeltaSourceOffset.BASE_INDEX(), startDelta.index());
      assertFalse(startDelta.isInitialSnapshot());

      // First latestOffset eagerly initializes the log to the pre-change schema (no throw because
      // the fresh stream's read schema matches). Then it scans forward and stops at the barrier.
      Offset barrierOffset = streamPreChange.latestOffset(startOffset, ReadLimit.allAvailable());
      DeltaSourceOffset barrierDelta = (DeltaSourceOffset) barrierOffset;
      assertEquals(schemaChangeVersion, barrierDelta.reservoirVersion());
      assertEquals(DeltaSourceOffset.METADATA_CHANGE_INDEX(), barrierDelta.index());

      PersistedMetadata initialized = trackingLog.getCurrentTrackedMetadata().get();
      assertEquals(startVersion, initialized.deltaCommitVersion());

      assertEquals(
          preChangeRowCount, countRowsBetweenOffsets(streamPreChange, startOffset, barrierOffset));

      // Insert the post-change row now: a source that reads past POST_METADATA_CHANGE_INDEX while
      // it still has the pre-change schema would then return an offset that includes the row.
      insertPostChangeRow.setup(testTableName, tempDir);
      Offset preChangePostBarrierOffset =
          streamPreChange.latestOffset(barrierOffset, ReadLimit.allAvailable());
      DeltaSourceOffset preChangePostBarrierDelta = (DeltaSourceOffset) preChangePostBarrierOffset;
      assertEquals(schemaChangeVersion, preChangePostBarrierDelta.reservoirVersion());
      assertEquals(
          DeltaSourceOffset.POST_METADATA_CHANGE_INDEX(), preChangePostBarrierDelta.index());
      assertEquals(
          preChangePostBarrierOffset,
          streamPreChange.latestOffset(preChangePostBarrierOffset, ReadLimit.allAvailable()),
          "The pre-change source must stay at POST_METADATA_CHANGE_INDEX");

      DeltaRuntimeException barrierEx =
          assertThrows(DeltaRuntimeException.class, () -> streamPreChange.commit(barrierOffset));
      assertMetadataEvolutionException(barrierEx, "on barrier commit (forward)");

      PersistedMetadata evolved = trackingLog.getCurrentTrackedMetadata().get();
      assertEquals(schemaChangeVersion, evolved.deltaCommitVersion());
      assertPostChangeSchema.accept(evolved.dataSchema());

      // Restart with the post-change schema (same trackingLog: it now carries the evolved entry).
      StructType postChangeSchema = snapshotManager.loadLatestSnapshot().schema();
      DeltaV2MicroBatchStream streamPostChange =
          createSchemaTrackingTestStream(
              snapshotManager,
              hadoopConf,
              options,
              testTablePath,
              postChangeSchema,
              Option.apply(trackingLog),
              checkpointLocation);

      Offset postBarrierOffset =
          streamPostChange.latestOffset(barrierOffset, ReadLimit.allAvailable());
      DeltaSourceOffset postBarrierDelta = (DeltaSourceOffset) postBarrierOffset;
      assertEquals(schemaChangeVersion, postBarrierDelta.reservoirVersion());
      assertEquals(DeltaSourceOffset.POST_METADATA_CHANGE_INDEX(), postBarrierDelta.index());
      assertEquals(0L, countRowsBetweenOffsets(streamPostChange, barrierOffset, postBarrierOffset));
      assertDoesNotThrow(() -> streamPostChange.commit(postBarrierOffset));

      // Successful commit must leave the evolved entry in place — not roll back or double-evolve.
      PersistedMetadata afterPostBarrierCommit = trackingLog.getCurrentTrackedMetadata().get();
      assertEquals(schemaChangeVersion, afterPostBarrierCommit.deltaCommitVersion());
      assertPostChangeSchema.accept(afterPostBarrierCommit.dataSchema());

      // Read the row inserted above (shaped to the post-change schema) through the evolved stream.
      // Asserting a column value (not just the row count) verifies the projection actually honors
      // the evolved schema — a stale-schema read would also produce 1 row.
      Offset postInsertOffset =
          streamPostChange.latestOffset(postBarrierOffset, ReadLimit.allAvailable());
      List<InternalRow> postInsertRows =
          readRowsBetweenOffsets(streamPostChange, postBarrierOffset, postInsertOffset);
      assertEquals(1, postInsertRows.size());
      assertPostInsertRow.accept(postInsertRows.get(0));
      assertDoesNotThrow(() -> streamPostChange.commit(postInsertOffset));
    } finally {
      sparkConf.keySet().forEach(k -> spark.conf().unset(k));
    }
  }

  /**
   * Backfill counterpart: schema change is applied BEFORE stream construction, so the source's
   * snapshot-at-init is post-change but the streaming starts at a pre-change version. Three
   * restarts are needed:
   *
   * <ol>
   *   <li>First {@code latestOffset} runs the eager-init path, which writes the pre-change schema
   *       to the empty log and throws (post-change ≠ pre-change).
   *   <li>Restart with pre-change schema: {@code latestOffset} returns the barrier; pre-change rows
   *       are read; {@code commit(barrier)} writes the post-change entry and throws.
   *   <li>Restart with post-change schema: barrier advances to {@code POST_METADATA_CHANGE_INDEX}
   *       and {@code commit} succeeds. A row written after the schema change is then read through
   *       the evolved stream to confirm the new schema is honored end-to-end.
   * </ol>
   */
  @ParameterizedTest
  @MethodSource("nonAdditiveSchemaEvolutionLifecycleScenarios")
  public void testSchemaTrackingLifecycle_backfill(
      ScenarioSetup scenarioSetup,
      Map<String, String> sparkConf,
      ScenarioSetup insertPostChangeRow,
      Consumer<StructType> assertPostChangeSchema,
      Consumer<InternalRow> assertPostInsertRow,
      String testDescription,
      @TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName =
        "test_backfill_lifecycle_" + Math.abs(testDescription.hashCode()) + "_" + System.nanoTime();

    try {
      sparkConf.forEach((k, v) -> spark.conf().set(k, v));

      createSchemaEvolutionTestTable(testTablePath, testTableName);
      DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
      long startVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();
      long preChangeRowCount = 2L;

      // Apply non-additive schema change BEFORE stream construction.
      scenarioSetup.setup(testTableName, tempDir);
      long schemaChangeVersion = deltaLog.update(false, Option.empty(), Option.empty()).version();

      Configuration hadoopConf = new Configuration();
      PathBasedSnapshotManager snapshotManager =
          new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
      String schemaTrackingLocation = new File(tempDir, "schema_tracking").getAbsolutePath();
      String checkpointLocation = new File(tempDir, "checkpoint").getAbsolutePath();
      java.util.Map<String, String> optionMap =
          Collections.singletonMap("startingVersion", String.valueOf(startVersion));
      DeltaOptions options = createDeltaOptions(optionMap);
      DeltaSourceMetadataTrackingLog trackingLog =
          createTrackingLog(snapshotManager, schemaTrackingLocation, checkpointLocation, optionMap);

      StructType preChangeSchema = loadSparkSchemaAtVersion(snapshotManager, startVersion);
      StructType postChangeSchema = snapshotManager.loadLatestSnapshot().schema();

      // Round 1: post-change schema (analysis would bind to the latest snapshot since the log
      // is empty). First latestOffset runs eager-init and throws.
      DeltaV2MicroBatchStream streamForEagerInit =
          createSchemaTrackingTestStream(
              snapshotManager,
              hadoopConf,
              options,
              testTablePath,
              postChangeSchema,
              Option.apply(trackingLog),
              checkpointLocation);
      Offset eagerInitStartOffset = streamForEagerInit.initialOffset();
      DeltaRuntimeException initEx =
          assertThrows(
              DeltaRuntimeException.class,
              () ->
                  streamForEagerInit.latestOffset(eagerInitStartOffset, ReadLimit.allAvailable()));
      assertMetadataEvolutionException(initEx, "during backfill log initialization");

      PersistedMetadata afterInit = trackingLog.getCurrentTrackedMetadata().get();
      assertEquals(startVersion, afterInit.deltaCommitVersion());

      // Round 2: pre-change schema (the log entry now carries it).
      DeltaV2MicroBatchStream streamForBarrier =
          createSchemaTrackingTestStream(
              snapshotManager,
              hadoopConf,
              options,
              testTablePath,
              preChangeSchema,
              Option.apply(trackingLog),
              checkpointLocation);
      Offset barrierStartOffset = streamForBarrier.initialOffset();
      DeltaSourceOffset barrierStartDelta = (DeltaSourceOffset) barrierStartOffset;
      assertEquals(startVersion, barrierStartDelta.reservoirVersion());
      assertEquals(DeltaSourceOffset.BASE_INDEX(), barrierStartDelta.index());
      assertFalse(barrierStartDelta.isInitialSnapshot());

      Offset barrierOffset =
          streamForBarrier.latestOffset(barrierStartOffset, ReadLimit.allAvailable());
      DeltaSourceOffset barrierDelta = (DeltaSourceOffset) barrierOffset;
      assertEquals(schemaChangeVersion, barrierDelta.reservoirVersion());
      assertEquals(DeltaSourceOffset.METADATA_CHANGE_INDEX(), barrierDelta.index());

      assertEquals(
          preChangeRowCount,
          countRowsBetweenOffsets(streamForBarrier, barrierStartOffset, barrierOffset));

      DeltaRuntimeException barrierEx =
          assertThrows(DeltaRuntimeException.class, () -> streamForBarrier.commit(barrierOffset));
      assertMetadataEvolutionException(barrierEx, "on barrier commit (backfill)");

      PersistedMetadata evolved = trackingLog.getCurrentTrackedMetadata().get();
      assertEquals(schemaChangeVersion, evolved.deltaCommitVersion());
      assertPostChangeSchema.accept(evolved.dataSchema());

      // Round 3: post-change schema. Advance barrier → POST_BARRIER, commit succeeds.
      DeltaV2MicroBatchStream streamForPostBarrier =
          createSchemaTrackingTestStream(
              snapshotManager,
              hadoopConf,
              options,
              testTablePath,
              postChangeSchema,
              Option.apply(trackingLog),
              checkpointLocation);
      Offset postBarrierOffset =
          streamForPostBarrier.latestOffset(barrierOffset, ReadLimit.allAvailable());
      DeltaSourceOffset postBarrierDelta = (DeltaSourceOffset) postBarrierOffset;
      assertEquals(schemaChangeVersion, postBarrierDelta.reservoirVersion());
      assertEquals(DeltaSourceOffset.POST_METADATA_CHANGE_INDEX(), postBarrierDelta.index());
      assertEquals(
          0L, countRowsBetweenOffsets(streamForPostBarrier, barrierOffset, postBarrierOffset));
      assertDoesNotThrow(() -> streamForPostBarrier.commit(postBarrierOffset));

      // Successful commit must leave the evolved entry in place — not roll back or double-evolve.
      PersistedMetadata afterPostBarrierCommit = trackingLog.getCurrentTrackedMetadata().get();
      assertEquals(schemaChangeVersion, afterPostBarrierCommit.deltaCommitVersion());
      assertPostChangeSchema.accept(afterPostBarrierCommit.dataSchema());

      // Insert a row shaped to the post-change schema and read it through the evolved stream.
      // Asserting a column value (not just the row count) verifies the projection actually honors
      // the evolved schema — a stale-schema read would also produce 1 row.
      insertPostChangeRow.setup(testTableName, tempDir);
      Offset postInsertOffset =
          streamForPostBarrier.latestOffset(postBarrierOffset, ReadLimit.allAvailable());
      List<InternalRow> postInsertRows =
          readRowsBetweenOffsets(streamForPostBarrier, postBarrierOffset, postInsertOffset);
      assertEquals(1, postInsertRows.size());
      assertPostInsertRow.accept(postInsertRows.get(0));
      assertDoesNotThrow(() -> streamForPostBarrier.commit(postInsertOffset));
    } finally {
      sparkConf.keySet().forEach(k -> spark.conf().unset(k));
    }
  }

  /**
   * Schema tracking and failOnDataLoss=false are incompatible: log-retention pruning could let the
   * stream skip past a metadata-change commit, desyncing the tracking log from the data schema.
   * Mirrors V1's require() inside filterAndIndexDeltaLogs.
   */
  @Test
  public void testSchemaTrackingRejectsFailOnDataLossFalse(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_schema_tracking_fail_on_data_loss_" + System.nanoTime();
    createSchemaEvolutionTestTable(testTablePath, testTableName);

    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    String schemaTrackingLocation = new File(tempDir, "schema_tracking").getAbsolutePath();
    String checkpointLocation = new File(tempDir, "checkpoint").getAbsolutePath();
    StructType schema =
        loadSparkSchemaAtVersion(snapshotManager, snapshotManager.loadLatestSnapshot().version());
    DeltaSourceMetadataTrackingLog trackingLog =
        createTrackingLog(
            snapshotManager, schemaTrackingLocation, checkpointLocation, Collections.emptyMap());

    // Populate the tracking log via eager init on a default-options stream so that
    // shouldTrackMetadataChange() returns true on the next stream.
    DeltaV2MicroBatchStream streamForInit =
        createSchemaTrackingTestStream(
            snapshotManager,
            hadoopConf,
            emptyDeltaOptions(),
            testTablePath,
            schema,
            Option.apply(trackingLog),
            checkpointLocation);
    Offset initOffset = streamForInit.initialOffset();
    streamForInit.latestOffset(initOffset, ReadLimit.allAvailable());
    assertTrue(
        trackingLog.getCurrentTrackedMetadata().nonEmpty(), "eager init should populate log");

    // With the log populated, a stream configured with failOnDataLoss=false must reject the first
    // change-log scan.
    DeltaOptions failOnDataLossFalse = createDeltaOptions("failOnDataLoss", "false");
    DeltaV2MicroBatchStream stream =
        createSchemaTrackingTestStream(
            snapshotManager,
            hadoopConf,
            failOnDataLossFalse,
            testTablePath,
            schema,
            Option.apply(trackingLog),
            checkpointLocation);
    Offset startOffset = stream.initialOffset();
    IllegalArgumentException ex =
        assertThrows(
            IllegalArgumentException.class,
            () -> stream.latestOffset(startOffset, ReadLimit.allAvailable()));
    assertTrue(
        ex.getMessage().contains("cannot tolerate missing commit files"),
        "Unexpected message: " + ex.getMessage());
  }

  /** Provides test scenarios that generate additive schema changes actions. */
  private static Stream<Arguments> additiveSchemaEvolutionScenarios() {
    return Stream.of(
        // Add nullable INT column
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("ALTER TABLE %s ADD COLUMN age INT", tableName);
                },
            /* sparkConf */ Map.of(),
            "Add nullable INT column"),

        // Add nullable STRING column
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("ALTER TABLE %s ADD COLUMN address STRING", tableName);
                },
            /* sparkConf */ Map.of(),
            "Add nullable STRING column"),

        // Add nullable STRUCT column
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql(
                      "ALTER TABLE %s ADD COLUMN (address STRUCT<country: STRING, zip: INT>)",
                      tableName);
                },
            /* sparkConf */ Map.of(),
            "Add nullable STRUCT column"),

        // Add multiple nullable columns
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql(
                      "ALTER TABLE %s ADD COLUMN (address STRING, zip INT, time TIMESTAMP)",
                      tableName);
                },
            /* sparkConf */ Map.of(),
            "Add multiple nullable columns"),

        // Make non-nullable column nullable
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("ALTER TABLE %s ALTER COLUMN id DROP NOT NULL", tableName);
                },
            /* sparkConf */ Map.of(),
            "Make non-nullable column nullable"),

        // Add nullable column and then make non-nullable column nullable
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("ALTER TABLE %s ALTER COLUMN id DROP NOT NULL", tableName);
                  sql("ALTER TABLE %s ADD COLUMN age INT", tableName);
                },
            /* sparkConf */ Map.of(),
            "Add nullable column and then make non-nullable column nullable"),

        // Make non-nullable column nullable and then add nullable column
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("ALTER TABLE %s ADD COLUMN age INT", tableName);
                  sql("ALTER TABLE %s ALTER COLUMN id DROP NOT NULL", tableName);
                },
            /* sparkConf */ Map.of(),
            "Make non-nullable column nullable and then add nullable column"),

        // Widen INT column to BIGINT
        Arguments.of(
            (ScenarioSetup)
                (tableName, tempDir) -> {
                  sql("ALTER TABLE %s ALTER COLUMN id TYPE BIGINT", tableName);
                },
            // Set enableSchemaTrackingForTypeWidening to be false to treat widening type changes as
            // additive
            /* sparkConf */ Map.of(
                DeltaSQLConf.DELTA_TYPE_WIDENING_ENABLE_STREAMING_SCHEMA_TRACKING().key(), "false"),
            "Widen INT column to BIGINT"));
  }

  /**
   * Single source of truth for non-additive schema-evolution scenarios. Each scenario carries:
   *
   * <ul>
   *   <li>{@code change} — the non-additive ALTER applied to the fixture
   *   <li>{@code sparkConf} — feature flags required for the change to be classified as
   *       non-additive (column-mapping unsafe-read flag, type-widening tracking flag, etc.)
   *   <li>{@code insertPostChangeRow} — INSERT shaped to the post-change schema; used by lifecycle
   *       tests to verify the evolved stream can read freshly-written data
   *   <li>{@code assertPostChangeSchema} — predicate over the persisted schema after the evolve;
   *       used by lifecycle tests
   *   <li>{@code assertPostInsertRow} — predicate over the {@link InternalRow} produced by reading
   *       the post-change INSERT through the evolved stream. Verifies that the projection actually
   *       honors the post-change schema — a row-count check alone can't distinguish "row read with
   *       evolved schema" from "row silently read with the wrong schema."
   *   <li>{@code description} — human-readable label used to disambiguate temp tables / failures
   * </ul>
   *
   * Throws-error tests project {@code (change, sparkConf, description)}; lifecycle tests use the
   * full tuple. Pre-change schema is always the fixture's schema, so it doesn't need to be
   * parameterized.
   */
  private static final class NonAdditiveScenario {
    final ScenarioSetup change;
    final Map<String, String> sparkConf;
    final ScenarioSetup insertPostChangeRow;
    final Consumer<StructType> assertPostChangeSchema;
    final Consumer<InternalRow> assertPostInsertRow;
    final String description;

    NonAdditiveScenario(
        ScenarioSetup change,
        Map<String, String> sparkConf,
        ScenarioSetup insertPostChangeRow,
        Consumer<StructType> assertPostChangeSchema,
        Consumer<InternalRow> assertPostInsertRow,
        String description) {
      this.change = change;
      this.sparkConf = sparkConf;
      this.insertPostChangeRow = insertPostChangeRow;
      this.assertPostChangeSchema = assertPostChangeSchema;
      this.assertPostInsertRow = assertPostInsertRow;
      this.description = description;
    }
  }

  private static List<NonAdditiveScenario> nonAdditiveScenarios() {
    Map<String, String> unsafeReadFalse =
        Map.of(
            DeltaSQLConf.DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES()
                .key(),
            "false");
    Map<String, String> typeWideningTracking =
        Map.of(DeltaSQLConf.DELTA_TYPE_WIDENING_ENABLE_STREAMING_SCHEMA_TRACKING().key(), "true");

    return List.of(
        new NonAdditiveScenario(
            (tableName, tempDir) -> sql("ALTER TABLE %s DROP COLUMNS (value)", tableName),
            unsafeReadFalse,
            (tableName, tempDir) ->
                sql(
                    "INSERT INTO %s VALUES (3, 'Carol', named_struct('col1', 50, 'col2', 'SF'))",
                    tableName),
            schema -> {
              List<String> names = Arrays.asList(schema.fieldNames());
              assertFalse(names.contains("value"), "Unexpected 'value' in schema: " + names);
            },
            // Post-change projection is (id, name, info) — 3 columns, info at ordinal 2.
            row -> {
              assertEquals(3, row.getInt(0));
              assertEquals("Carol", row.getUTF8String(1).toString());
              assertEquals(50, row.getStruct(2, 2).getInt(0));
            },
            "Drop column"),
        new NonAdditiveScenario(
            (tableName, tempDir) -> sql("ALTER TABLE %s DROP COLUMNS (id, value, info)", tableName),
            unsafeReadFalse,
            (tableName, tempDir) -> sql("INSERT INTO %s VALUES ('Carol')", tableName),
            schema -> assertEquals(List.of("name"), Arrays.asList(schema.fieldNames())),
            // Post-change projection is (name) — 1 column.
            row -> assertEquals("Carol", row.getUTF8String(0).toString()),
            "Drop nullable, non-nullable and struct columns"),
        new NonAdditiveScenario(
            (tableName, tempDir) -> sql("ALTER TABLE %s RENAME COLUMN id TO userId", tableName),
            Map.of(),
            (tableName, tempDir) ->
                sql(
                    "INSERT INTO %s VALUES (3, 'Carol', 50.0, "
                        + "named_struct('col1', 50, 'col2', 'SF'))",
                    tableName),
            schema -> {
              List<String> names = Arrays.asList(schema.fieldNames());
              assertTrue(names.contains("userId"), "Missing 'userId' in schema: " + names);
              assertFalse(names.contains("id"), "Unexpected 'id' in schema: " + names);
            },
            // Renamed column keeps physical column id; new logical name "userId" at ordinal 0.
            row -> {
              assertEquals(3, row.getInt(0));
              assertEquals("Carol", row.getUTF8String(1).toString());
            },
            "Rename column"),
        new NonAdditiveScenario(
            (tableName, tempDir) -> sql("ALTER TABLE %s DROP COLUMNS info.col1", tableName),
            unsafeReadFalse,
            (tableName, tempDir) ->
                sql(
                    "INSERT INTO %s VALUES (3, 'Carol', 50.0, named_struct('col2', 'SF'))",
                    tableName),
            schema -> {
              StructType info = (StructType) schema.apply("info").dataType();
              List<String> names = Arrays.asList(info.fieldNames());
              assertFalse(names.contains("col1"), "Unexpected 'col1' in info: " + names);
            },
            // info struct has only col2 after drop — 1 field.
            row -> {
              assertEquals(3, row.getInt(0));
              assertEquals("SF", row.getStruct(3, 1).getUTF8String(0).toString());
            },
            "Drop column in nested struct"),
        new NonAdditiveScenario(
            (tableName, tempDir) ->
                sql("ALTER TABLE %s RENAME COLUMN info.col1 TO newCol1", tableName),
            unsafeReadFalse,
            (tableName, tempDir) ->
                sql(
                    "INSERT INTO %s VALUES (3, 'Carol', 50.0, "
                        + "named_struct('newCol1', 50, 'col2', 'SF'))",
                    tableName),
            schema -> {
              StructType info = (StructType) schema.apply("info").dataType();
              List<String> names = Arrays.asList(info.fieldNames());
              assertTrue(names.contains("newCol1"), "Missing 'newCol1' in info: " + names);
              assertFalse(names.contains("col1"), "Unexpected 'col1' in info: " + names);
            },
            // info struct keeps two fields; newCol1 (renamed from col1) at struct ordinal 0.
            row -> assertEquals(50, row.getStruct(3, 2).getInt(0)),
            "Rename column in nested struct"),
        new NonAdditiveScenario(
            (tableName, tempDir) -> sql("ALTER TABLE %s ALTER COLUMN id TYPE BIGINT", tableName),
            typeWideningTracking,
            (tableName, tempDir) ->
                sql(
                    "INSERT INTO %s VALUES (3, 'Carol', 50.0, "
                        + "named_struct('col1', 50, 'col2', 'SF'))",
                    tableName),
            schema -> assertEquals(DataTypes.LongType, schema.apply("id").dataType()),
            // id is now BIGINT — must be read as long, not int.
            row -> assertEquals(3L, row.getLong(0)),
            "Widen INT column to BIGINT"),
        new NonAdditiveScenario(
            (tableName, tempDir) ->
                sql("ALTER TABLE %s ALTER COLUMN info.col1 TYPE BIGINT", tableName),
            typeWideningTracking,
            (tableName, tempDir) ->
                sql(
                    "INSERT INTO %s VALUES (3, 'Carol', 50.0, "
                        + "named_struct('col1', 50, 'col2', 'SF'))",
                    tableName),
            schema -> {
              StructType info = (StructType) schema.apply("info").dataType();
              assertEquals(DataTypes.LongType, info.apply("col1").dataType());
            },
            // info.col1 is now BIGINT — must be read as long from the struct.
            row -> assertEquals(50L, row.getStruct(3, 2).getLong(0)),
            "Widen INT column to BIGINT in nested struct"));
  }

  /** Provides test scenarios that generate non-additive schema changes actions. */
  private static Stream<Arguments> nonAdditiveSchemaEvolutionScenarios() {
    return nonAdditiveScenarios().stream()
        .map(s -> Arguments.of(s.change, s.sparkConf, s.description));
  }

  /** Same scenarios as {@link #nonAdditiveSchemaEvolutionScenarios}, plus lifecycle-only fields. */
  private static Stream<Arguments> nonAdditiveSchemaEvolutionLifecycleScenarios() {
    return nonAdditiveScenarios().stream()
        .map(
            s ->
                Arguments.of(
                    s.change,
                    s.sparkConf,
                    s.insertPostChangeRow,
                    s.assertPostChangeSchema,
                    s.assertPostInsertRow,
                    s.description));
  }

  // ================================================================================================
  // Tests for failOnDataLoss option
  // ================================================================================================

  /**
   * Helper to simulate log retention by creating a checkpoint and deleting delta log files up to
   * the given version.
   */
  private void simulateLogRetention(String tablePath, long deleteUpToVersion) {
    DeltaLog.forTable(spark, new Path(tablePath)).checkpoint();
    Path logPath = new Path(tablePath, "_delta_log");
    for (long v = 0; v <= deleteUpToVersion; v++) {
      File logFile = new File(new Path(logPath, String.format("%020d.json", v)).toUri().getPath());
      if (logFile.exists()) {
        logFile.delete();
      }
    }
  }

  /** Parity test: failOnDataLoss=false with missing start version skips to earliest available. */
  @Test
  public void testFailOnDataLoss_false_getFileChangesParity(@TempDir File tempDir)
      throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_fdl_false_parity_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 2,
        /* includeEmptyVersion= */ false);

    simulateLogRetention(testTablePath, /* deleteUpToVersion= */ 2);

    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();
    DeltaOptions options = createDeltaOptions("failOnDataLoss", "false");

    // DSv1
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath, options);
    ClosableIterator<IndexedFile> dsv1Changes =
        deltaSource.getFileChanges(
            fromVersion,
            fromIndex,
            /* isInitialSnapshot= */ false,
            Option.empty(),
            /* verifyMetadataAction= */ true);
    List<IndexedFile> dsv1Files = new ArrayList<>();
    while (dsv1Changes.hasNext()) {
      dsv1Files.add(dsv1Changes.next());
    }
    dsv1Changes.close();

    // DSv2
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, options);
    try (ClosableIterator<IndexedFile> dsv2Changes =
        stream.getFileChanges(
            fromVersion, fromIndex, /* isInitialSnapshot= */ false, Optional.empty())) {
      List<IndexedFile> dsv2Files = new ArrayList<>();
      while (dsv2Changes.hasNext()) {
        dsv2Files.add(dsv2Changes.next());
      }
      compareFileChanges(dsv1Files, dsv2Files);
    }
  }

  /** Parity test: failOnDataLoss=true (default) with missing start version throws in both. */
  @Test
  public void testFailOnDataLoss_true_getFileChangesThrowsParity(@TempDir File tempDir) {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_fdl_true_parity_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 2,
        /* includeEmptyVersion= */ false);

    simulateLogRetention(testTablePath, /* deleteUpToVersion= */ 2);

    long fromVersion = 0L;
    long fromIndex = DeltaSourceOffset.BASE_INDEX();

    // DSv1: failOnDataLoss=true throws DeltaIllegalStateException with
    // DELTA_MISSING_FILES_UNEXPECTED_VERSION error class.
    // expectedVersion=0 (startVersion), seenVersion=3 (earliest available after deleting 0-2)
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaOptions defaultOptions = emptyDeltaOptions();
    DeltaSource deltaSource = createDeltaSource(deltaLog, testTablePath, defaultOptions);
    DeltaIllegalStateException dsv1Exception =
        assertThrows(
            DeltaIllegalStateException.class,
            () -> {
              ClosableIterator<IndexedFile> iter =
                  deltaSource.getFileChanges(
                      fromVersion,
                      fromIndex,
                      /* isInitialSnapshot= */ false,
                      Option.empty(),
                      /* verifyMetadataAction= */ true);
              while (iter.hasNext()) {
                iter.next();
              }
              iter.close();
            });
    assertEquals("DELTA_MISSING_FILES_UNEXPECTED_VERSION", dsv1Exception.getErrorClass());
    // Parameters: startVersion=0, earliestVersion=3, option=failOnDataLoss
    Map<String, String> params = dsv1Exception.getMessageParameters();
    assertEquals("0", params.get("startVersion"));
    assertEquals("3", params.get("earliestVersion"));
    assertEquals(DeltaOptions.FAIL_ON_DATA_LOSS_OPTION(), params.get("option"));

    // DSv2: failOnDataLoss=true throws StartVersionNotFoundException with structured fields
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, defaultOptions);
    io.delta.kernel.exceptions.StartVersionNotFoundException dsv2Exception =
        assertThrows(
            io.delta.kernel.exceptions.StartVersionNotFoundException.class,
            () -> {
              try (ClosableIterator<IndexedFile> iter =
                  stream.getFileChanges(
                      fromVersion, fromIndex, /* isInitialSnapshot= */ false, Optional.empty())) {
                while (iter.hasNext()) {
                  iter.next();
                }
              }
            });
    assertEquals(0, dsv2Exception.getStartVersionRequested());
    assertTrue(dsv2Exception.getEarliestAvailableVersion().isPresent());
    assertEquals(3L, dsv2Exception.getEarliestAvailableVersion().get().longValue());
  }

  /** failOnDataLoss=false skips missing commits in the middle of the log. */
  @Test
  public void testFailOnDataLoss_false_midLogGapIsSkipped(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_fdl_mid_gap_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);
    insertVersions(
        testTableName,
        /* numVersions= */ 5,
        /* rowsPerVersion= */ 2,
        /* includeEmptyVersion= */ false);

    // Create checkpoint, then delete only version 3 (mid-log gap, not start)
    DeltaLog.forTable(spark, new Path(testTablePath)).checkpoint();
    Path logPath = new Path(testTablePath, "_delta_log");
    File midFile = new File(new Path(logPath, String.format("%020d.json", 3)).toUri().getPath());
    assertTrue(midFile.delete());

    Configuration hadoopConf = spark.sessionState().newHadoopConf();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaOptions options = createDeltaOptions("failOnDataLoss", "false");
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, options);

    List<Long> versions = new ArrayList<>();
    try (ClosableIterator<IndexedFile> changes =
        stream.getFileChanges(
            /* fromVersion= */ 1L,
            /* fromIndex= */ DeltaSourceOffset.BASE_INDEX(),
            /* isInitialSnapshot= */ false,
            /* endOffset= */ Optional.empty())) {
      while (changes.hasNext()) {
        IndexedFile file = changes.next();
        if (file.hasFileAction()) {
          versions.add(file.version());
        }
      }
    } finally {
      stream.stop();
    }
    assertEquals(
        List.of(1L, 2L, 4L, 5L), versions.stream().distinct().collect(Collectors.toList()));
  }

  // ================================================================================================

  // Helper methods
  // ================================================================================================

  /** Functional interface for setting up test scenarios. */
  @FunctionalInterface
  interface ScenarioSetup {
    /**
     * Set up the test scenario by executing SQL statements.
     *
     * @param tableName The name of the test table
     * @param tempDir The temporary directory for this test
     */
    void setup(String tableName, File tempDir) throws Exception;
  }

  static class ReadLimitConfig {
    private final Optional<Integer> maxFiles;
    private final Optional<Long> maxBytes;

    private ReadLimitConfig(Optional<Integer> maxFiles, Optional<Long> maxBytes) {
      this.maxFiles = maxFiles;
      this.maxBytes = maxBytes;
    }

    static ReadLimitConfig noLimit() {
      return new ReadLimitConfig(Optional.empty(), Optional.empty());
    }

    static ReadLimitConfig maxFiles(int files) {
      return new ReadLimitConfig(Optional.of(files), Optional.empty());
    }

    static ReadLimitConfig maxBytes(long bytes) {
      return new ReadLimitConfig(Optional.empty(), Optional.of(bytes));
    }

    ReadLimit toReadLimit() {
      if (maxFiles.isPresent()) {
        return ReadLimit.maxFiles(maxFiles.get());
      } else if (maxBytes.isPresent()) {
        return new ReadMaxBytes(maxBytes.get());
      } else {
        return ReadLimit.allAvailable();
      }
    }
  }

  private void compareOffsets(Offset dsv1Offset, Offset dsv2Offset, String testDescription) {
    if (dsv1Offset == null && dsv2Offset == null) {
      return; // Both null is valid (no data case)
    }

    // Both should be non-null or both should be null
    if (dsv1Offset == null || dsv2Offset == null) {
      throw new AssertionError(
          String.format(
              "Offset mismatch for test '%s': DSv1=%s, DSv2=%s",
              testDescription, dsv1Offset, dsv2Offset));
    }

    DeltaSourceOffset dsv1DeltaOffset = (DeltaSourceOffset) dsv1Offset;
    DeltaSourceOffset dsv2DeltaOffset = (DeltaSourceOffset) dsv2Offset;

    assertEquals(
        dsv1DeltaOffset.reservoirVersion(),
        dsv2DeltaOffset.reservoirVersion(),
        String.format(
            "Version mismatch for test '%s': DSv1=%d, DSv2=%d",
            testDescription,
            dsv1DeltaOffset.reservoirVersion(),
            dsv2DeltaOffset.reservoirVersion()));

    assertEquals(
        dsv1DeltaOffset.index(),
        dsv2DeltaOffset.index(),
        String.format(
            "Index mismatch for test '%s': DSv1=%d, DSv2=%d",
            testDescription, dsv1DeltaOffset.index(), dsv2DeltaOffset.index()));

    assertEquals(
        dsv1DeltaOffset.isInitialSnapshot(),
        dsv2DeltaOffset.isInitialSnapshot(),
        String.format(
            "isInitialSnapshot mismatch for test '%s': DSv1=%b, DSv2=%b",
            testDescription,
            dsv1DeltaOffset.isInitialSnapshot(),
            dsv2DeltaOffset.isInitialSnapshot()));
  }

  /** Helper method to execute SQL with String.format. */
  private static void sql(String query, Object... args) {
    DeltaV2TestBase.spark.sql(String.format(query, args));
  }

  /**
   * Helper method to insert multiple versions of data into a test table.
   *
   * @param tableName The name of the table to insert into
   * @param numVersions The number of versions (commits) to create
   * @param rowsPerVersion The number of rows to insert per version
   * @param includeEmptyVersion Whether to include an empty version (metadata-only change) at
   *     version 1
   */
  private void insertVersions(
      String tableName, int numVersions, int rowsPerVersion, boolean includeEmptyVersion) {
    for (int i = 0; i < numVersions; i++) {
      if (i == 1 && includeEmptyVersion) {
        sql("ALTER TABLE %s SET TBLPROPERTIES ('test.property' = 'value')", tableName);
      } else {
        StringBuilder values = new StringBuilder();
        for (int j = 0; j < rowsPerVersion; j++) {
          if (j > 0) values.append(", ");
          int id = i * rowsPerVersion + j;
          values.append(String.format("(%d, 'User%d')", id, id));
        }
        sql("INSERT INTO %s VALUES %s", tableName, values.toString());
      }
    }
  }

  private Optional<DeltaSource.AdmissionLimits> createAdmissionLimits(
      DeltaSource deltaSource, Optional<Integer> maxFiles, Optional<Long> maxBytes) {
    Option<Object> scalaMaxFiles = ScalaUtils.toScalaOption(maxFiles.map(i -> (Object) i));
    Option<Object> scalaMaxBytes = ScalaUtils.toScalaOption(maxBytes.map(l -> (Object) l));

    if (scalaMaxFiles.isEmpty() && scalaMaxBytes.isEmpty()) {
      return Optional.empty();
    }
    DeltaOptions options = emptyDeltaOptions();
    return Optional.of(new DeltaSource.AdmissionLimits(options, scalaMaxFiles, scalaMaxBytes));
  }

  /** Helper method to format a DSv1 IndexedFile for debugging. */
  private String formatIndexedFile(IndexedFile file) {
    return String.format(
        "IndexedFile(version=%d, index=%d, hasAdd=%b)",
        file.version(), file.index(), file.add() != null);
  }

  private List<Offset> advanceOffsetSequenceDsv1(
      DeltaSource deltaSource, Offset startOffset, int numIterations, ReadLimit limit) {
    List<Offset> offsets = new ArrayList<>();
    offsets.add(startOffset);

    Offset currentOffset = startOffset;
    for (int i = 0; i < numIterations; i++) {
      Offset nextOffset = deltaSource.latestOffset(currentOffset, limit);
      offsets.add(nextOffset);
      currentOffset = nextOffset;
    }
    return offsets;
  }

  private List<Offset> advanceOffsetSequenceDsv2(
      DeltaV2MicroBatchStream stream, Offset startOffset, int numIterations, ReadLimit limit) {
    List<Offset> offsets = new ArrayList<>();
    offsets.add(startOffset);

    Offset currentOffset = startOffset;
    for (int i = 0; i < numIterations; i++) {
      Offset nextOffset = stream.latestOffset(currentOffset, limit);
      offsets.add(nextOffset);
      currentOffset = nextOffset;
    }
    return offsets;
  }

  private void compareOffsetSequence(
      List<Offset> dsv1Offsets, List<Offset> dsv2Offsets, String testDescription) {
    assertEquals(
        dsv1Offsets.size(),
        dsv2Offsets.size(),
        String.format(
            "Offset sequence length mismatch for test '%s': DSv1=%d, DSv2=%d",
            testDescription, dsv1Offsets.size(), dsv2Offsets.size()));

    for (int i = 0; i < dsv1Offsets.size(); i++) {
      compareOffsets(
          dsv1Offsets.get(i),
          dsv2Offsets.get(i),
          String.format("%s (iteration %d)", testDescription, i));
    }
  }

  private DeltaSource createDeltaSource(DeltaLog deltaLog, String tablePath) {
    DeltaOptions options = emptyDeltaOptions();
    return createDeltaSource(deltaLog, tablePath, options);
  }

  private DeltaSource createDeltaSource(DeltaLog deltaLog, String tablePath, DeltaOptions options) {
    Seq<Expression> emptySeq = JavaConverters.asScalaBuffer(new ArrayList<Expression>()).toList();
    Snapshot snapshot = deltaLog.update(false, Option.empty(), Option.empty());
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

  /** Helper method to create a DeltaV2MicroBatchStream with default values for testing. */
  private DeltaV2MicroBatchStream createTestStreamWithDefaults(
      PathBasedSnapshotManager snapshotManager, Configuration hadoopConf, DeltaOptions options) {
    Snapshot snapshot = snapshotManager.loadLatestSnapshot();
    String tablePath = snapshot.dataPath().toString();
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
        DeltaV2TableManagerCache$.MODULE$.forTable(
            spark, tablePath, Collections.emptyMap(), Option.empty()),
        snapshot,
        hadoopConf,
        spark,
        options,
        /* tablePath= */ tablePath,
        dataSchema,
        partitionSchema,
        /* readDataSchema= */ new StructType(),
        /* ddlOrderedReadOutputSchema= */ new StructType(),
        /* dataFilters= */ new org.apache.spark.sql.sources.Filter[0],
        /* scalaOptions= */ scala.collection.immutable.Map$.MODULE$.empty(),
        /* metadataTrackingLog= */ Option.empty(),
        /* metadataPath= */ tablePath + "/_checkpoint",
        DeltaV2QueryContext$.MODULE$.empty());
  }

  /** Unlike the offset-only tests, these reads need the data columns to verify the planned rows. */
  private DeltaV2MicroBatchStream createStreamForReadingIds(
      String tablePath, DeltaOptions options) {
    Configuration hadoopConf = new Configuration();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(tablePath, createKernelContext(hadoopConf));
    return createSchemaTrackingTestStream(
        snapshotManager,
        hadoopConf,
        options,
        tablePath,
        snapshotManager.loadLatestSnapshot().schema(),
        /* metadataTrackingLog= */ Option.empty(),
        tablePath + "/_checkpoint");
  }

  private DeltaV2MicroBatchStream createSchemaTrackingTestStream(
      PathBasedSnapshotManager snapshotManager,
      Configuration hadoopConf,
      DeltaOptions options,
      String tablePath,
      StructType dataSchema,
      Option<DeltaSourceMetadataTrackingLog> metadataTrackingLog,
      String metadataPath) {
    Snapshot snapshot = snapshotManager.loadLatestSnapshot();
    return new DeltaV2MicroBatchStream(
        DeltaV2TableManagerCache$.MODULE$.forTable(
            spark, tablePath, Collections.emptyMap(), Option.empty()),
        snapshot,
        hadoopConf,
        spark,
        options,
        tablePath,
        dataSchema,
        /* partitionSchema= */ new StructType(),
        /* readDataSchema= */ dataSchema,
        SchemaUtils.ddlOrderedOutputSchema(
            snapshotManager.loadLatestSnapshot().schema(), dataSchema, new StructType()),
        /* dataFilters= */ new org.apache.spark.sql.sources.Filter[0],
        /* scalaOptions= */ scala.collection.immutable.Map$.MODULE$.empty(),
        metadataTrackingLog,
        metadataPath,
        DeltaV2QueryContext$.MODULE$.empty());
  }

  private DeltaSourceMetadataTrackingLog createTrackingLog(
      PathBasedSnapshotManager snapshotManager,
      String schemaTrackingLocation,
      String checkpointLocation,
      java.util.Map<String, String> optionMap) {
    Snapshot snapshot = snapshotManager.loadLatestSnapshot();
    return DeltaSourceMetadataTrackingLog.create(
        spark,
        schemaTrackingLocation,
        snapshot.metadata().getId(),
        snapshot.dataPath().toString(),
        ScalaUtils.toScalaMap(optionMap),
        Option.apply(checkpointLocation),
        /* mergeConsecutiveSchemaChanges= */ false,
        /* consecutiveSchemaChangesMerger= */ Option.empty(),
        /* initMetadataLogEagerly= */ true);
  }

  private StructType loadSparkSchemaAtVersion(
      PathBasedSnapshotManager snapshotManager, long version) {
    return snapshotManager.loadSnapshotAt(version).schema();
  }

  // V1 returns a streaming DataFrame. These batches have one file scan; the CDF plan also
  // includes an empty relation that carries its schema, so the first leaf need not be the scan.
  private Dataset<Row> readSingleV1Scan(DeltaSource source, Offset end) {
    Dataset<Row> batch = source.getBatch(Option.empty(), (DeltaSourceOffset) end);
    List<LogicalRelation> scans =
        JavaConverters.seqAsJavaList(batch.queryExecution().analyzed().collectLeaves()).stream()
            .filter(LogicalRelation.class::isInstance)
            .map(LogicalRelation.class::cast)
            .collect(Collectors.toList());
    assertEquals(1, scans.size());
    return spark.baseRelationToDataFrame(scans.get(0).relation());
  }

  private List<Integer> readIdsBetweenOffsets(
      DeltaV2MicroBatchStream stream, Offset startOffset, Offset endOffset) throws Exception {
    InputPartition[] partitions = stream.planInputPartitions(startOffset, endOffset);
    PartitionReaderFactory readerFactory = stream.createReaderFactory();
    List<Integer> ids = new ArrayList<>();
    for (InputPartition partition : partitions) {
      if (readerFactory.supportColumnarReads(partition)) {
        PartitionReader<org.apache.spark.sql.vectorized.ColumnarBatch> reader =
            readerFactory.createColumnarReader(partition);
        try {
          while (reader.next()) {
            org.apache.spark.sql.vectorized.ColumnarBatch batch = reader.get();
            for (int rowId = 0; rowId < batch.numRows(); rowId++) {
              ids.add(batch.getRow(rowId).getInt(0));
            }
          }
        } finally {
          reader.close();
        }
      } else {
        PartitionReader<InternalRow> reader = readerFactory.createReader(partition);
        try {
          while (reader.next()) {
            ids.add(reader.get().getInt(0));
          }
        } finally {
          reader.close();
        }
      }
    }
    Collections.sort(ids);
    return ids;
  }

  /**
   * Reads rows between offsets and returns each row as an {@link InternalRow}. Columnar batches are
   * materialized via {@code batch.getRow(i).copy()} so callers can hold onto the rows after the
   * reader is closed.
   */
  private List<InternalRow> readRowsBetweenOffsets(
      DeltaV2MicroBatchStream stream, Offset startOffset, Offset endOffset) throws Exception {
    InputPartition[] partitions = stream.planInputPartitions(startOffset, endOffset);
    PartitionReaderFactory readerFactory = stream.createReaderFactory();
    List<InternalRow> rows = new ArrayList<>();
    for (InputPartition partition : partitions) {
      if (readerFactory.supportColumnarReads(partition)) {
        PartitionReader<org.apache.spark.sql.vectorized.ColumnarBatch> reader =
            readerFactory.createColumnarReader(partition);
        try {
          while (reader.next()) {
            org.apache.spark.sql.vectorized.ColumnarBatch batch = reader.get();
            for (int rowId = 0; rowId < batch.numRows(); rowId++) {
              rows.add(batch.getRow(rowId).copy());
            }
          }
        } finally {
          reader.close();
        }
      } else {
        PartitionReader<InternalRow> reader = readerFactory.createReader(partition);
        try {
          while (reader.next()) {
            rows.add(reader.get().copy());
          }
        } finally {
          reader.close();
        }
      }
    }
    return rows;
  }

  /**
   * Reads rows between offsets and returns just the count. Used by lifecycle tests where the
   * specific column values are not the focus and reading by column name/ordinal would break across
   * scenarios that drop or rename the leading column.
   */
  private long countRowsBetweenOffsets(
      DeltaV2MicroBatchStream stream, Offset startOffset, Offset endOffset) throws Exception {
    InputPartition[] partitions = stream.planInputPartitions(startOffset, endOffset);
    PartitionReaderFactory readerFactory = stream.createReaderFactory();
    long count = 0L;
    for (InputPartition partition : partitions) {
      if (readerFactory.supportColumnarReads(partition)) {
        PartitionReader<org.apache.spark.sql.vectorized.ColumnarBatch> reader =
            readerFactory.createColumnarReader(partition);
        try {
          while (reader.next()) {
            count += reader.get().numRows();
          }
        } finally {
          reader.close();
        }
      } else {
        PartitionReader<InternalRow> reader = readerFactory.createReader(partition);
        try {
          while (reader.next()) {
            count++;
          }
        } finally {
          reader.close();
        }
      }
    }
    return count;
  }

  private static void assertMetadataEvolutionException(DeltaRuntimeException ex, String context) {
    assertEquals(
        "DELTA_STREAMING_METADATA_EVOLUTION",
        ex.getErrorClass(),
        "Should throw metadata evolution exception " + context);
    java.util.Map<String, String> params = ex.getMessageParameters();
    assertTrue(params.containsKey("schema"), "Missing 'schema' message parameter");
    assertTrue(params.containsKey("config"), "Missing 'config' message parameter");
    assertTrue(params.containsKey("protocol"), "Missing 'protocol' message parameter");
  }

  /** Helper method to create DeltaOptions with read option for testing. */
  private DeltaOptions createDeltaOptions(String optionName, String optionValue) {
    if (optionName == null || optionValue == null) {
      // Empty options
      return emptyDeltaOptions();
    } else {
      // Create Scala Map with read option
      scala.collection.immutable.Map<String, String> scalaMap =
          Map$.MODULE$.<String, String>empty().updated(optionName, optionValue);
      return new DeltaOptions(scalaMap, spark.sessionState().conf());
    }
  }

  private DeltaOptions createDeltaOptions(java.util.Map<String, String> optionMap) {
    if (optionMap == null || optionMap.isEmpty()) {
      return emptyDeltaOptions();
    }
    return new DeltaOptions(ScalaUtils.toScalaMap(optionMap), spark.sessionState().conf());
  }

  /** Helper method to test and compare getStartingVersion results from DSv1 and DSv2. */
  private void testAndCompareStartingVersion(
      String testTablePath,
      String startingVersion,
      Optional<Long> expectedVersion,
      String testDescription)
      throws Exception {
    // DSv1: Create DeltaSource and get starting version
    DeltaLog deltaLog = DeltaLog.forTable(spark, new Path(testTablePath));
    DeltaSource deltaSource =
        createDeltaSource(
            deltaLog, testTablePath, createDeltaOptions("startingVersion", startingVersion));
    scala.Option<Object> dsv1Result = deltaSource.getStartingVersion();

    // DSv2: Create DeltaV2MicroBatchStream and get starting version
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(new Configuration()));
    DeltaV2MicroBatchStream dsv2Stream =
        createTestStreamWithDefaults(
            snapshotManager,
            new Configuration(),
            createDeltaOptions("startingVersion", startingVersion));
    scala.Option<Object> dsv2Result = dsv2Stream.getStartingVersion();

    compareStartingVersionResults(dsv1Result, dsv2Result, expectedVersion, testDescription);
  }

  /** Helper method to compare getStartingVersion results from DSv1 and DSv2. */
  private void compareStartingVersionResults(
      scala.Option<Object> dsv1Result,
      scala.Option<Object> dsv2Result,
      Optional<Long> expectedVersion,
      String testDescription) {
    assertEquals(
        dsv1Result,
        dsv2Result,
        String.format("DSv1 and DSv2 getStartingVersion should match for %s", testDescription));

    assertEquals(
        expectedVersion,
        ScalaUtils.toJavaOptional(dsv2Result).map(Long.class::cast),
        String.format("DSv2 getStartingVersion should match for %s", testDescription));
  }

  /**
   * Simulates the Kernel integration path where {@code DefaultJsonHandler.hasNext()} wraps a {@link
   * ClosedByInterruptException} inside a {@link io.delta.kernel.exceptions.KernelEngineException}.
   * Verifies that {@code findClosedByInterruptCause} extracts the interrupt cause so {@code
   * latestOffset()} can re-throw it as {@link java.io.UncheckedIOException} for Spark's {@code
   * isInterruptedByStop}.
   */
  @Test
  public void testFindClosedByInterruptCause() {
    // KernelEngineException wrapping ClosedByInterruptException -> present
    ClosedByInterruptException cbie = new ClosedByInterruptException();
    assertEquals(
        Optional.of(cbie),
        DeltaV2MicroBatchStreamUtils.findClosedByInterruptCause(
            new io.delta.kernel.exceptions.KernelEngineException("readJsonFile", cbie)));

    // Plain RuntimeException -> empty
    assertEquals(
        Optional.empty(),
        DeltaV2MicroBatchStreamUtils.findClosedByInterruptCause(new RuntimeException("unrelated")));

    // KernelEngineException wrapping a different IOException -> empty
    assertEquals(
        Optional.empty(),
        DeltaV2MicroBatchStreamUtils.findClosedByInterruptCause(
            new io.delta.kernel.exceptions.KernelEngineException(
                "readJsonFile", new java.io.FileNotFoundException("missing"))));
  }

  // ==========================================================================
  // validateSchemaCompatibilityOnStartup
  // ==========================================================================

  @Test
  public void testValidateSchema_partitionColumnInMiddle_succeeds() {
    // Reproduces the bug fixed in PR #6583: partition column declared in the middle of the
    // table schema must not trip the structural equality check on stream restart.
    StructType dataSchema =
        new StructType().add("id", DataTypes.LongType).add("col3", DataTypes.IntegerType);
    StructType partitionSchema = new StructType().add("part", DataTypes.LongType);
    StructType snapshotSchema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("part", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType);

    assertDoesNotThrow(
        () ->
            DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                dataSchema, partitionSchema, snapshotSchema));
  }

  @Test
  public void testValidateSchema_partitionColumnAtEnd_succeeds() {
    StructType dataSchema =
        new StructType().add("id", DataTypes.LongType).add("col3", DataTypes.IntegerType);
    StructType partitionSchema = new StructType().add("part", DataTypes.LongType);
    StructType snapshotSchema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType)
            .add("part", DataTypes.LongType);

    assertDoesNotThrow(
        () ->
            DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                dataSchema, partitionSchema, snapshotSchema));
  }

  @Test
  public void testValidateSchema_analysisHasExtraColumn_throws() {
    StructType dataSchema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType)
            .add("dropped", DataTypes.StringType);
    StructType partitionSchema = new StructType().add("part", DataTypes.LongType);
    StructType snapshotSchema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("part", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType);

    DeltaIllegalStateException ex =
        assertThrows(
            DeltaIllegalStateException.class,
            () ->
                DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                    dataSchema, partitionSchema, snapshotSchema));
    assertSchemaChangedOnRestart(
        ex,
        new StructType()
            .add("id", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType)
            .add("dropped", DataTypes.StringType)
            .add("part", DataTypes.LongType),
        snapshotSchema);
  }

  @Test
  public void testValidateSchema_snapshotHasExtraColumn_throws() {
    StructType dataSchema =
        new StructType().add("id", DataTypes.LongType).add("col3", DataTypes.IntegerType);
    StructType partitionSchema = new StructType().add("part", DataTypes.LongType);
    StructType snapshotSchema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("part", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType)
            .add("added", DataTypes.StringType);

    DeltaIllegalStateException ex =
        assertThrows(
            DeltaIllegalStateException.class,
            () ->
                DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                    dataSchema, partitionSchema, snapshotSchema));
    assertSchemaChangedOnRestart(
        ex,
        new StructType()
            .add("id", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType)
            .add("part", DataTypes.LongType),
        snapshotSchema);
  }

  @Test
  public void testValidateSchema_columnTypeChanged_throws() {
    StructType dataSchema =
        new StructType().add("id", DataTypes.IntegerType).add("col3", DataTypes.IntegerType);
    StructType partitionSchema = new StructType().add("part", DataTypes.LongType);
    StructType snapshotSchema =
        new StructType()
            .add("id", DataTypes.LongType)
            .add("part", DataTypes.LongType)
            .add("col3", DataTypes.IntegerType);

    DeltaIllegalStateException ex =
        assertThrows(
            DeltaIllegalStateException.class,
            () ->
                DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                    dataSchema, partitionSchema, snapshotSchema));
    assertSchemaChangedOnRestart(
        ex,
        new StructType()
            .add("id", DataTypes.IntegerType)
            .add("col3", DataTypes.IntegerType)
            .add("part", DataTypes.LongType),
        snapshotSchema);
  }

  @Test
  public void testValidateSchema_nestedStructMatches_succeeds() {
    StructType inner = new StructType().add("x", DataTypes.IntegerType);
    StructType dataSchema = new StructType().add("id", DataTypes.LongType).add("data", inner);
    StructType partitionSchema = new StructType();
    StructType snapshotSchema = new StructType().add("id", DataTypes.LongType).add("data", inner);

    assertDoesNotThrow(
        () ->
            DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                dataSchema, partitionSchema, snapshotSchema));
  }

  @Test
  public void testValidateSchema_columnRenamed_throws() {
    StructType dataSchema = new StructType().add("a", DataTypes.IntegerType);
    StructType partitionSchema = new StructType();
    StructType snapshotSchema = new StructType().add("b", DataTypes.IntegerType);

    DeltaIllegalStateException ex =
        assertThrows(
            DeltaIllegalStateException.class,
            () ->
                DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                    dataSchema, partitionSchema, snapshotSchema));
    assertSchemaChangedOnRestart(
        ex, new StructType().add("a", DataTypes.IntegerType), snapshotSchema);
  }

  @Test
  public void testValidateSchema_columnNameCaseDiffers_succeeds() {
    StructType dataSchema = new StructType().add("Id", DataTypes.IntegerType);
    StructType partitionSchema = new StructType();
    StructType snapshotSchema = new StructType().add("id", DataTypes.IntegerType);

    assertDoesNotThrow(
        () ->
            DeltaV2MicroBatchStreamUtils.validateSchemaCompatibilityOnStartup(
                dataSchema, partitionSchema, snapshotSchema));
  }

  /** The query schema lists the data columns first, followed by the partition columns. */
  private static void assertSchemaChangedOnRestart(
      DeltaIllegalStateException ex, StructType querySchema, StructType tableSchema) {
    assertEquals(
        "DELTA_STREAMING_RESTART_REQUIRED_WITH_NEW_DATAFRAME.SCHEMA_CHANGED", ex.getCondition());
    assertEquals("KD007", ex.getSqlState());
    assertEquals(
        Map.of("querySchema", querySchema.treeString(), "tableSchema", tableSchema.treeString()),
        ex.getMessageParameters());
  }

  /** The shared DeltaSourceSnapshot path returns only END sentinel for an empty table. */
  @Test
  public void testDeltaSourceSnapshot_emptyTable(@TempDir File tempDir) throws Exception {
    String testTablePath = tempDir.getAbsolutePath();
    String testTableName = "test_df_empty_table_" + System.nanoTime();
    createEmptyTestTable(testTablePath, testTableName);

    // No insertVersions — table has CREATE TABLE metadata but zero data files

    Configuration hadoopConf = spark.sessionState().newHadoopConf();
    PathBasedSnapshotManager snapshotManager =
        new PathBasedSnapshotManager(testTablePath, createKernelContext(hadoopConf));
    DeltaV2MicroBatchStream stream =
        createTestStreamWithDefaults(snapshotManager, hadoopConf, emptyDeltaOptions());
    try {
      long version = snapshotManager.loadLatestSnapshot().version();
      long fromIndex = DeltaSourceOffset.BASE_INDEX();
      boolean isInitialSnapshot = true;

      List<IndexedFile> files = new ArrayList<>();
      try (ClosableIterator<IndexedFile> iter =
          stream.getFileChanges(version, fromIndex, isInitialSnapshot, Optional.empty())) {
        while (iter.hasNext()) {
          files.add(iter.next());
        }
      }

      // Only END sentinel — no data files, BEGIN filtered by boundary check.
      assertEquals(1, files.size());
      assertEquals(DeltaSourceOffset.END_INDEX(), files.get(0).index());
      assertNull(files.get(0).add());

      assertTrue(files.stream().noneMatch(IndexedFile::hasFileAction));
    } finally {
      stream.stop();
    }
  }

  @Test
  public void testInitialSnapshotIsReleasedByFirstNonInitialCommit(@TempDir File tempDir)
      throws Exception {
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);
    try {
      DeltaSourceOffset initialOffset = (DeltaSourceOffset) stream.initialOffset();
      exhaustInitialSnapshot(stream, initialOffset);
      DeltaSourceSnapshot initialSnapshot = getInitialSnapshot(stream);

      assertNotNull(initialSnapshot);
      assertEquals(initialOffset.reservoirVersion(), initialSnapshot.snapshot().version());

      exhaustInitialSnapshot(stream, initialOffset);
      assertSame(initialSnapshot, getInitialSnapshot(stream));

      stream.commit(initialOffset);
      assertSame(initialSnapshot, getInitialSnapshot(stream));

      DeltaSourceOffset incrementalOffset =
          DeltaSourceOffset.apply(
              initialOffset.reservoirId(),
              initialOffset.reservoirVersion() + 1,
              DeltaSourceOffset.BASE_INDEX(),
              /* isInitialSnapshot= */ false);
      stream.commit(incrementalOffset);
      assertNull(getInitialSnapshot(stream));
    } finally {
      stream.stop();
    }
  }

  @Test
  public void testStopReleasesInitialSnapshot(@TempDir File tempDir) throws Exception {
    DeltaV2MicroBatchStream stream = createTestStream(tempDir);
    try {
      DeltaSourceOffset initialOffset = (DeltaSourceOffset) stream.initialOffset();
      exhaustInitialSnapshot(stream, initialOffset);
      DeltaSourceSnapshot initialSnapshot = getInitialSnapshot(stream);
      assertNotNull(initialSnapshot);

      stream.stop();
      assertNull(getInitialSnapshot(stream));
    } finally {
      stream.stop();
    }
  }

  private static void exhaustInitialSnapshot(
      DeltaV2MicroBatchStream stream, DeltaSourceOffset initialOffset) throws Exception {
    try (ClosableIterator<IndexedFile> files =
        stream.getFileChanges(
            initialOffset.reservoirVersion(),
            initialOffset.index(),
            /* isInitialSnapshot= */ true,
            Optional.empty())) {
      while (files.hasNext()) {
        files.next();
      }
    }
  }

  private static DeltaSourceSnapshot getInitialSnapshot(DeltaV2MicroBatchStream stream) {
    return (DeltaSourceSnapshot) stream.initialSnapshot();
  }
}
