/*
 * Copyright (2021) The Delta Lake Project Authors.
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

package org.apache.spark.sql.delta.amt

import org.apache.spark.sql.delta.{AdaptiveMetadataPreviewTableFeature, AdaptiveMetadataTableFeature, DeltaColumnMapping, DeltaLog, DeltaOperations, DeltaTableProvider, TableFeature}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.DataSkippingDeltaTestsUtils
import org.apache.spark.sql.delta.stats.DeltaStatistics.{MAX, MIN, NULL_COUNT, NUM_RECORDS, TIGHT_BOUNDS, TIGHT_STATS}
import org.apache.spark.sql.delta.util.JsonUtils
import com.fasterxml.jackson.databind.node.ObjectNode

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.sql.Row
import org.apache.spark.sql.functions.{from_json, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BooleanType, IntegerType, LongType, StructType}

/**
 * Tests for the `tightStats` stats flag, which writers of tables with the `adaptiveMetadata` AMT
 * feature emit instead of `tightBounds`.
 */
class AMTTightStatsSuite
  extends AMTCheckpointTestBase
  with DataSkippingDeltaTestsUtils
  with DeltaTableProvider {

  // TODO(v4amt): test tables that gain or lose `adaptiveMetadata` once upgrades and downgrades are
  //   supported. Enabling the feature keeps the legacy stats of existing files. Dropping it must
  //   first give files with only `tightStats` a `tightBounds`, since the table's readers would then
  //   ignore `tightStats` and read those files as tight.

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key, "true")
    // The DELETE cases need DELETE to keep the file and add a deletion vector, not rewrite it.
    .set(DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key, "true")
    // Writers and stats recomputations collect a tightness flag unless this conf disables it.
    .set(DeltaSQLConf.TIGHT_BOUND_COLUMN_ON_FILE_INIT_DISABLED.key, "false")
    // The data skipping cases count the files that stats skipping keeps.
    .set(DeltaSQLConf.DELTA_STATS_SKIPPING.key, "true")

  private val testTable = "amt_tight_stats"

  /**
   * Runs `body` on an AMT table with `amtFeature` whose only data file holds three rows, with
   * `n = 7` in the first and `n = NULL` in the other two.
   */
  private def withNullsTable(
      amtFeature: TableFeature = AdaptiveMetadataTableFeature)(body: DeltaLog => Unit): Unit =
    withTable(testTable) {
      // A large checkpoint interval keeps the file's stats in the delta log, unconverted by AMT.
      createAMTTable(testTable, checkpointInterval = 100, tableSchema = "id INT, n INT",
        amtFeature = amtFeature)
      appendRowsAsSeparateFiles(testTable, numFiles = 1, rowsPerFile = 3,
        columnExprs = Seq("CAST(id AS INT)", "IF(id = 0, 7, NULL)"))
      body(deltaLogForName(testTable))
    }

  private def onlyFile(deltaLog: DeltaLog): AddFile = {
    val files = liveAddFiles(deltaLog.update())
    assert(files.size == 1, s"expected a single file, got $files")
    files.head
  }

  private def parseStats(add: AddFile): ObjectNode =
    JsonUtils.mapper.readTree(add.stats).asInstanceOf[ObjectNode]

  /** `add` with its parsed stats changed by `change`, as a rewrite that changes no data. */
  private def withChangedStats(add: AddFile)(change: ObjectNode => Unit): AddFile = {
    val stats = parseStats(add)
    change(stats)
    add.copy(stats = JsonUtils.mapper.writeValueAsString(stats), dataChange = false)
  }

  /** Commits `add` of the table of `deltaLog` with its stats changed by `change`. */
  private def commitChangedStats(deltaLog: DeltaLog, add: AddFile)(
      change: ObjectNode => Unit): Unit =
    deltaLog.startTransaction().commit(
      Seq(withChangedStats(add)(change)), DeltaOperations.ManualUpdate)

  test("writers of adaptiveMetadata tables collect tightStats stats instead of tightBounds") {
    withNullsTable() { deltaLog =>
      val stats = parseStats(onlyFile(deltaLog))
      assert(stats.get(TIGHT_STATS).asBoolean(false), stats)
      assert(!stats.has(TIGHT_BOUNDS), stats)
    }
  }

  test("writers of adaptiveMetadata-preview tables collect tightBounds stats") {
    withNullsTable(amtFeature = AdaptiveMetadataPreviewTableFeature) { deltaLog =>
      val stats = parseStats(onlyFile(deltaLog))
      assert(stats.get(TIGHT_BOUNDS).asBoolean(false), stats)
      assert(!stats.has(TIGHT_STATS), stats)
    }
  }

  test("writers of tables without an AMT feature collect tightBounds stats") {
    withTable(testTable) {
      sql(s"CREATE TABLE $testTable (id INT) USING DELTA " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
      sql(s"INSERT INTO $testTable VALUES (1)")
      val stats = parseStats(onlyFile(deltaLogForName(testTable)))
      assert(stats.get(TIGHT_BOUNDS).asBoolean(false), stats)
      assert(!stats.has(TIGHT_STATS), stats)
    }
  }

  /**
   * Rewrites the stats of the live files of the table of `deltaLog` to legacy stats, which have
   * `tightBounds` instead of `tightStats`, like the stats of files written before the table's
   * writers collected `tightStats`.
   */
  private def commitLegacyStats(deltaLog: DeltaLog): Unit = {
    val legacyFiles = liveAddFiles(deltaLog.update()).map(withChangedStats(_) { stats =>
      stats.put(TIGHT_BOUNDS, stats.remove(TIGHT_STATS).asBoolean())
    })
    deltaLog.startTransaction().commit(legacyFiles, DeltaOperations.ManualUpdate)
  }

  test("DELETE with deletion vectors widens a tightStats file") {
    withNullsTable() { deltaLog =>
      sql(s"DELETE FROM $testTable WHERE id = 0")

      val widened = onlyFile(deltaLog)
      assert(widened.deletionVector != null)
      val stats = parseStats(widened)
      assert(!stats.get(TIGHT_STATS).asBoolean(true), stats)
      assert(!stats.has(TIGHT_BOUNDS), stats)
      assert(widened.tightBounds.contains(false))
    }
  }

  test("DELETE with deletion vectors widens a tightBounds file of an adaptiveMetadata table") {
    withNullsTable() { deltaLog =>
      commitLegacyStats(deltaLog)
      sql(s"DELETE FROM $testTable WHERE id = 0")

      // The rewrite keeps the file's legacy flag: legacy stats don't gain `tightStats`.
      val stats = parseStats(onlyFile(deltaLog))
      assert(!stats.get(TIGHT_BOUNDS).asBoolean(true), stats)
      assert(!stats.has(TIGHT_STATS), stats)
    }
  }

  test("a metadata-only MIN, MAX and COUNT ignore the stats of a file widened by a DV") {
    withSQLConf(DeltaSQLConf.DELTA_OPTIMIZE_METADATA_QUERY_ENABLED.key -> "true") {
      withNullsTable() { deltaLog =>
        sql(s"DELETE FROM $testTable WHERE id = 0")
        val stats = parseStats(onlyFile(deltaLog))
        assert(!stats.get(TIGHT_STATS).asBoolean(true) && !stats.has(TIGHT_BOUNDS), stats)
        // The stats still hold the deleted row: MIN(id) = 0 and MAX(n) = 7.
        checkAnswer(
          sql(s"SELECT MIN(id), MAX(id), MAX(n), COUNT(*) FROM $testTable"),
          Row(1, 2, null, 2L))
      }
    }
  }

  /** Checks that `query` returns `expected` with metadata-only optimization off and on. */
  private def checkMetadataOnlyAggregate(
      query: String, expected: Row, answeredFromMetadata: Option[Boolean] = None): Unit = {
    withConf(DeltaSQLConf.DELTA_OPTIMIZE_METADATA_QUERY_ENABLED.key -> "false") {
      checkAnswer(sql(query), Seq(expected))
    }
    withConf(DeltaSQLConf.DELTA_OPTIMIZE_METADATA_QUERY_ENABLED.key -> "true") {
      checkAnswer(sql(query), Seq(expected))
    }
  }

  // The DV'd file keeps its wide bounds. COUNT(*) only needs the logical row counts, which stay
  // exact under the DV. MIN, MAX and COUNT of a column need tight bounds, so they scan instead.
  testAcrossAMTCheckpointScenarios(
      "COUNT(*) is answered from metadata and COUNT(column) scans on a tree with a DV",
      "amt_metadata_only_count",
      sqlConfs = leafPackingConfs,
      tableSchema = "id INT, c INT",
      amtFeature = AdaptiveMetadataTableFeature)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles, rowsPerFile = 3,
        columnExprs = Seq("CAST(id AS INT)", "IF(id = 5, NULL, CAST(id AS INT))")),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"DELETE FROM $name WHERE id = 0"))) { context =>
    // The DELETE removes row 0 and c is NULL in row 5.
    val rows = 3 * leafPackedFiles
    checkMetadataOnlyAggregate(
      s"SELECT COUNT(*) FROM ${context.tableName}", Row(rows - 1L),
      answeredFromMetadata = Some(true))
    checkMetadataOnlyAggregate(
      s"SELECT COUNT(c) FROM ${context.tableName}", Row(rows - 2L),
      answeredFromMetadata = Some(false))
  }

  testAcrossAMTCheckpointScenarios(
      "MIN and MAX on a tree with a DV skip the stale bounds of the DV'd file",
      "amt_metadata_only_min_max",
      sqlConfs = leafPackingConfs,
      tableSchema = "id INT, c INT",
      amtFeature = AdaptiveMetadataTableFeature)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles, rowsPerFile = 3,
        columnExprs = Seq("CAST(id AS INT)", "IF(id = 5, NULL, CAST(id AS INT))")),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"DELETE FROM $name WHERE id = 0"))) { context =>
    // The stats of the DV'd file still hold the deleted row 0, so MIN(c) must not be 0.
    val rows = 3 * leafPackedFiles
    checkMetadataOnlyAggregate(
      s"SELECT MIN(c) FROM ${context.tableName}", Row(1), answeredFromMetadata = Some(false))
    checkMetadataOnlyAggregate(
      s"SELECT MAX(c) FROM ${context.tableName}", Row(rows - 1), answeredFromMetadata = Some(false))
  }

  testAcrossAMTCheckpointScenarios(
      "COUNT(*) is answered from metadata, and COUNT, MIN and MAX of a renamed and widened " +
        "column scan on a tree with a DV",
      "amt_metadata_only_renamed_widened",
      sqlConfs = leafPackingConfs,
      tableSchema = "id INT, c INT",
      amtFeature = AdaptiveMetadataTableFeature)(
      setup = name => {
        sql(s"ALTER TABLE $name SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
        appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles, rowsPerFile = 3,
          columnExprs = Seq("CAST(id AS INT)", "IF(id = 5, NULL, CAST(id AS INT))"))
        sql(s"ALTER TABLE $name RENAME COLUMN c TO r")
        sql(s"ALTER TABLE $name ALTER COLUMN r TYPE BIGINT")
        // A value past the INT range, so the bounds of the new file must be read as BIGINT.
        sql(s"INSERT INTO $name VALUES (${3 * leafPackedFiles}, CAST(3000000000 AS BIGINT))")
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"DELETE FROM $name WHERE id = 0"))) { context =>
    val rows = 3 * leafPackedFiles
    checkMetadataOnlyAggregate(
      s"SELECT COUNT(*) FROM ${context.tableName}", Row(rows.toLong),
      answeredFromMetadata = Some(true))
    checkMetadataOnlyAggregate(
      s"SELECT COUNT(r) FROM ${context.tableName}", Row(rows - 1L),
      answeredFromMetadata = Some(false))
    checkMetadataOnlyAggregate(
      s"SELECT MIN(r) FROM ${context.tableName}", Row(1L), answeredFromMetadata = Some(false))
    checkMetadataOnlyAggregate(
      s"SELECT MAX(r) FROM ${context.tableName}", Row(3000000000L),
      answeredFromMetadata = Some(false))
  }

  // Tight files have exact bounds and null counts, so the metadata answers each aggregate.
  testAcrossAMTCheckpointScenarios(
      "metadata-only MIN, MAX and COUNT(column) on a tree of tight files",
      "amt_metadata_only_tight",
      sqlConfs = leafPackingConfs,
      tableSchema = "id INT, c INT",
      amtFeature = AdaptiveMetadataTableFeature)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles, rowsPerFile = 3,
        columnExprs = Seq("CAST(id AS INT)", "IF(id = 5, NULL, CAST(id AS INT))")),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (-1, -1)"))) { context =>
    val rows = 3 * leafPackedFiles
    checkMetadataOnlyAggregate(
      s"SELECT MIN(c) FROM ${context.tableName}", Row(-1), answeredFromMetadata = Some(true))
    checkMetadataOnlyAggregate(
      s"SELECT MAX(c) FROM ${context.tableName}", Row(rows - 1),
      answeredFromMetadata = Some(true))
    // The table has rows + 1 rows, one with a NULL c.
    checkMetadataOnlyAggregate(
      s"SELECT COUNT(c) FROM ${context.tableName}", Row(rows.toLong),
      answeredFromMetadata = Some(true))
  }

  testAcrossAMTCheckpointScenarios(
      "metadata-only MIN, MAX and COUNT(column) of a renamed and widened column on a tree of " +
        "tight files",
      "amt_metadata_only_tight_renamed_widened",
      sqlConfs = leafPackingConfs,
      tableSchema = "id INT, c INT",
      amtFeature = AdaptiveMetadataTableFeature)(
      setup = name => {
        sql(s"ALTER TABLE $name SET TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
        appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles, rowsPerFile = 3,
          columnExprs = Seq("CAST(id AS INT)", "IF(id = 5, NULL, CAST(id AS INT))"))
        sql(s"ALTER TABLE $name RENAME COLUMN c TO r")
        sql(s"ALTER TABLE $name ALTER COLUMN r TYPE BIGINT")
        sql(s"INSERT INTO $name VALUES (${3 * leafPackedFiles}, CAST(3000000000 AS BIGINT))")
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (-1, CAST(7 AS BIGINT))"))) { context =>
    // Non-null values: 3N - 1 from the INT rows of the files, plus the two rows inserted after
    // the widening.
    val nonNull = 3L * leafPackedFiles + 1
    // MIN is the INT row with value 0, written before the widening; MAX is the BIGINT row.
    checkMetadataOnlyAggregate(
      s"SELECT MIN(r) FROM ${context.tableName}", Row(0L), answeredFromMetadata = Some(true))
    checkMetadataOnlyAggregate(
      s"SELECT MAX(r) FROM ${context.tableName}", Row(3000000000L),
      answeredFromMetadata = Some(true))
    checkMetadataOnlyAggregate(
      s"SELECT COUNT(r) FROM ${context.tableName}", Row(nonNull), answeredFromMetadata = Some(true))
  }

  /**
   * Checks that the files `context` holds beyond the setup's files keep tightStats, and that the
   * files with a deletion vector do not.
   */
  private def checkDMLFilesStayTight(context: AMTCheckpointScenarioContext): Unit = {
    val setupPaths = liveAddFiles(context.postSetupSnapshot).map(_.path).toSet
    val files = liveAddFiles(context.postCheckpointSnapshot)
    val written = files.filterNot(file => setupPaths.contains(file.path))
    assert(written.nonEmpty, files)
    written.foreach { file =>
      assert(file.deletionVector == null, file)
      val stats = parseStats(file)
      assert(stats.get(TIGHT_STATS).asBoolean(false), stats)
      assert(!stats.has(TIGHT_BOUNDS), stats)
    }
    val withDV = files.filter(_.deletionVector != null)
    assert(withDV.nonEmpty, files)
    withDV.foreach { file =>
      assert(!parseStats(file).get(TIGHT_STATS).asBoolean(true), file)
    }
  }

  for (dml <- Seq("UPDATE", "MERGE")) {
    val trigger = if (dml == "UPDATE") {
      "UPDATE %s SET n = 9 WHERE id = 4"
    } else {
      "MERGE INTO %s AS t USING (SELECT 4 AS id, 9 AS n) AS s ON t.id = s.id " +
        "WHEN MATCHED THEN UPDATE SET n = s.n"
    }
    testAcrossAMTCheckpointScenarios(
        s"$dml output files of a tree keep tightStats, and the file with a DV does not",
        s"amt_tight_${dml.toLowerCase(java.util.Locale.ROOT)}",
        tableSchema = "id INT, n INT",
        amtFeature = AdaptiveMetadataTableFeature)(
        setup = name => {
          // Two files, so the DELETE leaves a deletion vector on the first one only.
          appendRowsAsSeparateFiles(name, numFiles = 2, rowsPerFile = 3,
            columnExprs = Seq("CAST(id AS INT)", "IF(id = 0, 7, NULL)"))
          sql(s"DELETE FROM $name WHERE id = 0")
        },
        inlineCheckpointTriggerActionsOrSQL = Some(name => Right(trigger.format(name)))) {
      context =>
    // After setup only the first file has a DV, so the file without one holds id = 4.
    val targetPath = liveAddFiles(context.postSetupSnapshot).filter(_.deletionVector == null)
      .map(_.path)
    assert(targetPath.size === 1, targetPath)
    assert(liveAddFiles(context.postCheckpointSnapshot).exists(add =>
      add.path == targetPath.head && add.deletionVector != null))
    checkDMLFilesStayTight(context)
    }
  }

  /** The min and max timestamps of the timestamp test table, with microsecond precision. */
  private val minTimestamp = "2026-10-01 01:02:01.123456"
  private val maxTimestamp = "2026-10-01 01:02:03.456789"

  /**
   * Runs `body` in UTC on an AMT table whose only data file holds two rows, `minTimestamp` and
   * `maxTimestamp`, in a TIMESTAMP and a TIMESTAMP_NTZ column. The literals are read in
   * `writeTimeZone`.
   */
  private def withTimestampTable(writeTimeZone: String = "UTC")(body: DeltaLog => Unit): Unit =
    withTable(testTable) {
      withConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> writeTimeZone) {
        // A large checkpoint interval keeps the file's stats in the delta log, unconverted by AMT.
        createAMTTable(testTable, checkpointInterval = 100,
          tableSchema = "id INT, ts TIMESTAMP, ts_ntz TIMESTAMP_NTZ",
          amtFeature = AdaptiveMetadataTableFeature)
        appendRowsAsSeparateFiles(testTable, numFiles = 1, rowsPerFile = 2, columnExprs = Seq(
          "CAST(id AS INT)",
          s"IF(id = 0, TIMESTAMP'$minTimestamp', TIMESTAMP'$maxTimestamp')",
          s"IF(id = 0, TIMESTAMP_NTZ'$minTimestamp', TIMESTAMP_NTZ'$maxTimestamp')"))
      }
      withConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        body(deltaLogForName(testTable))
      }
    }

  /** The physical name of `column` of the table of `deltaLog`. */
  private def physicalName(deltaLog: DeltaLog, column: String): String =
    DeltaColumnMapping.getPhysicalName(deltaLog.update().metadata.schema(column))

  /** The `statType` stat of `column` in the stats of `add`. */
  private def stat(deltaLog: DeltaLog, add: AddFile, statType: String, column: String): String =
    parseStats(add).get(statType).get(physicalName(deltaLog, column)).asText()

  test("AMT writers collect tightStats stats with microsecond timestamps") {
    // A TIMESTAMP stat keeps the offset of the writer's time zone: Los Angeles is UTC-7 in October.
    withTimestampTable(writeTimeZone = "America/Los_Angeles") { deltaLog =>
      val add = onlyFile(deltaLog)
      assert(parseStats(add).get(TIGHT_STATS).asBoolean(false))
      assert(stat(deltaLog, add, MIN, "ts") == "2026-10-01T01:02:01.123456-07:00")
      assert(stat(deltaLog, add, MAX, "ts") == "2026-10-01T01:02:03.456789-07:00")
      assert(stat(deltaLog, add, MIN, "ts_ntz") == minTimestamp.replace(' ', 'T'))
      assert(stat(deltaLog, add, MAX, "ts_ntz") == maxTimestamp.replace(' ', 'T'))
    }
  }

  test("DELETE with deletion vectors keeps the microsecond timestamps of a tightStats file") {
    withTimestampTable() { deltaLog =>
      val written = onlyFile(deltaLog)
      sql(s"DELETE FROM $testTable WHERE id = 0")
      val widened = onlyFile(deltaLog)
      assert(!parseStats(widened).get(TIGHT_STATS).asBoolean(true))
      Seq(MIN, MAX).foreach(statType =>
        assert(parseStats(widened).get(statType) == parseStats(written).get(statType)))
    }
  }

  private def fileWithStats(stats: String): AddFile =
    AddFile(
      "file.parquet", Map.empty, size = 1L, modificationTime = 1L, dataChange = true, stats = stats)

  test("tightBounds falls back to tightStats when absent") {
    Seq(
      """{"numRecords":1}""" -> None,
      """{"numRecords":1,"tightBounds":false}""" -> Some(false),
      """{"numRecords":1,"tightStats":true}""" -> Some(true),
      """{"numRecords":1,"tightStats":false}""" -> Some(false),
      """{"numRecords":1,"tightBounds":true,"tightStats":false}""" -> Some(true)
    ).foreach { case (stats, expected) =>
      assert(fileWithStats(stats).tightBounds == expected, stats)
    }
  }

  // Production widens with the legacy branch of `withoutTightBoundStats` by default, and tests
  // with the precision-preserving one, so cover both.
  for (preservePrecision <- BOOLEAN_DOMAIN) {
    test("withoutTightBoundStats sets the flags a file has to false, " +
        s"preservePrecision = $preservePrecision") {
      withConf(DeltaSQLConf.DELTA_STATS_WIDEN_BOUNDS_PRESERVE_NUMERIC_PRECISION_ENABLED.key ->
          preservePrecision.toString) {
        // The two branches write the flags in different orders, so compare parsed stats.
        Seq(
          """{"numRecords":1}""" -> """{"numRecords":1,"tightBounds":false}""",
          """{"numRecords":1,"tightBounds":true}""" -> """{"numRecords":1,"tightBounds":false}""",
          """{"numRecords":1,"tightStats":true}""" -> """{"numRecords":1,"tightStats":false}""",
          """{"numRecords":1,"tightBounds":true,"tightStats":true}""" ->
            """{"numRecords":1,"tightBounds":false,"tightStats":false}""",
          """{"numRecords":1,"tightStats":true,"tightBounds":true}""" ->
            """{"numRecords":1,"tightBounds":false,"tightStats":false}""",
          // `tightBounds` takes priority, so this file is tight.
          """{"numRecords":1,"tightStats":false,"tightBounds":true}""" ->
            """{"numRecords":1,"tightBounds":false,"tightStats":false}""",
          // A null flag counts as absent.
          """{"numRecords":1,"tightStats":null}""" ->
            """{"numRecords":1,"tightBounds":false,"tightStats":null}""",
          """{"numRecords":1,"tightBounds":null,"tightStats":true}""" ->
            """{"numRecords":1,"tightBounds":null,"tightStats":false}""",
          // Only the top-level flags change, not the stats of a column named `tightStats`.
          """{"numRecords":1,"minValues":{"tightStats":1},"tightStats":true}""" ->
            """{"numRecords":1,"minValues":{"tightStats":1},"tightStats":false}"""
        ).foreach { case (stats, expected) =>
          val widened = fileWithStats(stats).withoutTightBoundStats.stats
          assert(JsonUtils.mapper.readTree(widened) == JsonUtils.mapper.readTree(expected),
            s"$stats -> $widened")
        }
        Seq(
          """{"numRecords":1,"tightBounds":false}""",
          """{"numRecords":1,"tightStats":false}""",
          """{"numRecords":1,"tightBounds":false,"tightStats":false}"""
        ).foreach { stats =>
          val file = fileWithStats(stats)
          assert(file.withoutTightBoundStats eq file, stats)
        }
        if (preservePrecision) {
          val decimal = "1.2345678901234567890123"
          val widened = fileWithStats(
            s"""{"numRecords":1,"minValues":{"d":$decimal},"tightStats":true}""")
            .withoutTightBoundStats.stats
          assert(widened ==
            s"""{"numRecords":1,"minValues":{"d":$decimal},"tightStats":false}""")
        }
      }
    }
  }

  test("commits reject stats with tightStats = true and tightBounds = false in tests") {
    withNullsTable() { deltaLog =>
      val contradictory = withChangedStats(onlyFile(deltaLog))(_.put(TIGHT_BOUNDS, false))
      val e = intercept[SparkException] {
        deltaLog.startTransaction().commit(Seq(contradictory), DeltaOperations.ManualUpdate)
      }
      checkError(e, condition = "INTERNAL_ERROR", sqlState = "XX000", parameters = Map("message" ->
        (s"AddFile '${contradictory.path}' has tightStats = true but tightBounds = false: a " +
          "rewrite that widened its stats must set tightStats to false too: " +
          contradictory.stats)))
    }
  }

  /**
   * Checks that a commit of the only file of the table of `deltaLog`, with its stats changed by
   * `change` to keep the timestamp `value` of `column`, fails the microsecond timestamp check.
   */
  private def checkCommitRejectsTimestamp(deltaLog: DeltaLog, column: String, value: String)(
      change: ObjectNode => Unit): Unit = {
    val add = withChangedStats(onlyFile(deltaLog))(change)
    val e = intercept[SparkException] {
      deltaLog.startTransaction().commit(Seq(add), DeltaOperations.ManualUpdate)
    }
    checkError(e, condition = "INTERNAL_ERROR", sqlState = "XX000", parameters = Map(
      "message" -> (s"AddFile '${add.path}' has tightStats, but the stats of its column " +
        s"'$column' keep a timestamp at less than microsecond precision or with the wrong " +
        s"zone: $value. Write the stats JSON with DeltaStatsJsonUtils.to_json_for_delta_stats: " +
        add.stats)))
  }

  for (column <- Seq("ts", "ts_ntz")) {
    test(s"commits reject millisecond $column stats of a tightStats file in tests") {
      withTimestampTable() { deltaLog =>
        // The default `to_json` options write the max of the table at millisecond precision.
        val millis = maxTimestamp.replace(' ', 'T').dropRight(3) + (if (column == "ts") "Z" else "")
        checkCommitRejectsTimestamp(deltaLog, column, millis) { stats =>
          stats.get(MAX).asInstanceOf[ObjectNode].put(physicalName(deltaLog, column), millis)
        }
      }
    }

    test(s"commits reject $column stats of a tightStats file with the wrong zone in tests") {
      withTimestampTable() { deltaLog =>
        // A TIMESTAMP stat has a zone offset and a TIMESTAMP_NTZ stat has none.
        val wrongZone = maxTimestamp.replace(' ', 'T') + (if (column == "ts") "" else "Z")
        checkCommitRejectsTimestamp(deltaLog, column, wrongZone) { stats =>
          stats.get(MAX).asInstanceOf[ObjectNode].put(physicalName(deltaLog, column), wrongZone)
        }
      }
    }
  }

  test("commits reject millisecond timestamp stats nested in a struct of a tightStats file") {
    withTable(testTable) {
      withConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
        createAMTTable(testTable, checkpointInterval = 100,
          tableSchema = "id INT, s STRUCT<t: TIMESTAMP>", amtFeature = AdaptiveMetadataTableFeature)
        appendRowsAsSeparateFiles(testTable, numFiles = 1, rowsPerFile = 2, columnExprs = Seq(
          "CAST(id AS INT)", s"named_struct('t', TIMESTAMP'$maxTimestamp')"))
        val deltaLog = deltaLogForName(testTable)
        val structField = deltaLog.update().metadata.schema("s")
        val s = DeltaColumnMapping.getPhysicalName(structField)
        val t = DeltaColumnMapping.getPhysicalName(
          structField.dataType.asInstanceOf[StructType]("t"))
        val millis = maxTimestamp.replace(' ', 'T').dropRight(3) + "Z"
        checkCommitRejectsTimestamp(deltaLog, "t", millis) { stats =>
          stats.get(MAX).get(s).asInstanceOf[ObjectNode].put(t, millis)
        }
      }
    }
  }

  test("commits reject stats with tightStats on tables without adaptiveMetadata in tests") {
    def check(deltaLog: DeltaLog): Unit = {
      val withTightStats = withChangedStats(onlyFile(deltaLog)) { stats =>
        stats.remove(TIGHT_BOUNDS)
        stats.put(TIGHT_STATS, true)
      }
      val e = intercept[SparkException] {
        deltaLog.startTransaction().commit(Seq(withTightStats), DeltaOperations.ManualUpdate)
      }
      checkError(e, condition = "INTERNAL_ERROR", sqlState = "XX000", parameters = Map("message" ->
        (s"AddFile '${withTightStats.path}' has tightStats, but its table doesn't support " +
          s"${AdaptiveMetadataTableFeature.name}: ${withTightStats.stats}")))
    }
    withNullsTable(amtFeature = AdaptiveMetadataPreviewTableFeature)(check)
    // A new name, since the dropped AMT table's cached log would otherwise serve this one.
    val nonAMTTable = "non_amt_tight_stats"
    withTable(nonAMTTable) {
      sql(s"CREATE TABLE $nonAMTTable (id INT) USING DELTA")
      sql(s"INSERT INTO $nonAMTTable VALUES (1)")
      check(deltaLogForName(nonAMTTable))
    }
  }

  for (legacyStats <- BOOLEAN_DOMAIN) {
    testAcrossAMTCheckpointScenarios(
        s"AMT checkpoints keep tightStats and drop tightBounds (legacy stats = $legacyStats)",
        s"amt_tightness_round_trip_$legacyStats",
        tableSchema = "id INT, n INT",
        amtFeature = AdaptiveMetadataTableFeature)(
        setup = { name =>
          // Two files, so that the DELETE leaves a deletion vector on the first one only.
          appendRowsAsSeparateFiles(name, numFiles = 2, rowsPerFile = 3,
            columnExprs = Seq("CAST(id AS INT)", "IF(id = 0, 7, NULL)"))
          if (legacyStats) commitLegacyStats(deltaLogForName(name))
        },
        inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
          s"DELETE FROM $name WHERE id = 0"))) { context =>
      // The DELETE widens the stats of a file, which the checkpoint must keep exactly.
      assertLiveAddFilesRoundTrip(context)
      val files = liveAddFiles(context.postCheckpointSnapshot)
      assert(files.size == 2 && files.count(_.deletionVector != null) == 1, files)
      files.foreach { file =>
        val stats = parseStats(file)
        if (legacyStats) {
          // AMT drops `tightBounds`, so a legacy file reads back not tight.
          assert(stats.has(TIGHT_BOUNDS) && !stats.get(TIGHT_BOUNDS).asBoolean(), file)
          assert(!stats.has(TIGHT_STATS), file)
        } else {
          assert(stats.has(TIGHT_STATS), file)
          assert(stats.get(TIGHT_STATS).asBoolean() == (file.deletionVector == null), file)
          assert(!stats.has(TIGHT_BOUNDS), file)
        }
      }
    }
  }
}
