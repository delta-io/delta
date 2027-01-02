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

import org.apache.spark.sql.delta.AdaptiveMetadataPreviewTableFeature
import org.apache.spark.sql.delta.AdaptiveMetadataTableFeature
import org.apache.spark.sql.delta.DataFrameUtils
import org.apache.spark.sql.delta.DeltaColumnMapping
import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.hadoop.fs.Path

import org.apache.spark.SparkThrowable
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.CreateNamedStruct
import org.apache.spark.sql.catalyst.expressions.GetStructField
import org.apache.spark.sql.catalyst.plans.logical.Filter
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DataType, DateType, DecimalType, DoubleType, FloatType, IntegerType, LongType, MapType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType}

/**
 * Tests for [[AMTPartitionValues]], the converter between Delta's physical-name partition string
 * map and the typed Iceberg partition struct a manifest persists. Covers the conversion in
 * isolation, on hand-built entries, and end to end against a real checkpoint's leaves.
 */
class AMTPartitionValuesSuite extends AMTCheckpointTestBase {

  import testImplicits._

  /** A stand-in table root; the entries here carry no DV, so it is only a path placeholder. */
  private val tableRoot = new Path("file:/tmp/amt-test-table")

  /** A minimal leaf tracking envelope (ADDED status). */
  private def addedTracking: Tracking = Tracking(
    status = Tracking.Status.Added,
    snapshot_id = None,
    modified_snapshot_id = None,
    sequence_number = None,
    file_sequence_number = None,
    first_row_id = None,
    deleted_positions = None,
    replaced_positions = None)

  private def sampleAddFile: AddFile = AddFile(
    path = "part-00000.parquet",
    partitionValues = Map("p" -> "1"),
    size = 1024L,
    modificationTime = 100L,
    dataChange = true,
    stats = """{"numRecords":42}""")

  /** A DataFrame of one wrapped DATA entry carrying `partitionValues`. */
  private def entryWith(partitionValues: Map[String, String]) =
    Seq(sampleAddFile.copy(partitionValues = partitionValues))
      .map(DataEntry.fromAddFile(_, addedTracking, tableRoot).wrap).toDS().toDF()

  /**
   * Asserts the persisted `partition` field for column `name` has exactly the `expected` Iceberg
   * type and the string form of its value.
   */
  private def assertPartitionField(
      persisted: DataFrame,
      name: String,
      expected: (DataType, String)): Unit = {
    val field = persisted.schema("partition").dataType.asInstanceOf[StructType](name)
    val row = persisted.select(s"partition.$name").head()
    val actual = (field.dataType, String.valueOf(row.get(0)))
    assert(actual == expected, s"partition.$name\n  expected=$expected\n  actual=$actual")
  }

  test("forWrite persists partition values as the typed struct, keyed by logical name") {
    withAllTypesTable("amt_partition_write") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_partition_write", numFiles = 1, columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val partitionSchema = snapshot.metadata.partitionSchema
      val add = liveAddFiles(snapshot).head
      val entry = DataEntry.fromAddFile(
        add, AMTWriteHelper.addedTrackingForDataEntry(), deltaLog.dataPath)
      val input = Seq(entry.wrap).toDS().toDF()
      val persisted = AMTPartitionValues.forWrite(input, partitionSchema)

      // The struct keeps the partition columns' *logical* names, though the source map is keyed by
      // physical name -- an Iceberg reader resolves them by field id, so the name is informational.
      val partition = persisted.schema("partition").dataType.asInstanceOf[StructType]
      assert(partition.fieldNames.toSeq == partitionableTestColumns.map("p_" + _.name))

      assertPartitionField(persisted, "p_int", (IntegerType, "0"))
      assertPartitionField(persisted, "p_long", (LongType, "0"))
      assertPartitionField(persisted, "p_short", (ShortType, "0"))
      assertPartitionField(persisted, "p_byte", (ByteType, "0"))
      assertPartitionField(persisted, "p_str", (StringType, "row0"))
      assertPartitionField(persisted, "p_date", (DateType, "2026-07-25"))
      assertPartitionField(persisted, "p_ts", (TimestampType, "2026-07-25 01:02:03.456"))
      assertPartitionField(persisted, "p_ts_ntz", (TimestampNTZType, "2026-07-25T01:02:03.456"))
      assertPartitionField(persisted, "p_dec", (DecimalType(9, 3), "0.000"))
      assertPartitionField(persisted, "p_bool", (BooleanType, "false"))
      assertPartitionField(persisted, "p_float", (FloatType, "0.0"))
      assertPartitionField(persisted, "p_double", (DoubleType, "0.0"))
      // Binary's string form is not stable, so assert only that it keeps its type.
      assert(partition("p_binary").dataType == BinaryType,
        s"p_binary should stay binary: ${partition("p_binary")}")
    }
  }

  for (feature <- Seq(AdaptiveMetadataPreviewTableFeature, AdaptiveMetadataTableFeature)) {
    test("forRead reproduces the partition values the delta log holds, for every type, on " +
        s"${feature.name} tables") {
      withConf(DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true") {
        withAllTypesTable("amt_partition_roundtrip", amtFeature = feature) { deltaLog =>
          appendRowsAsSeparateFiles(
            "amt_partition_roundtrip", numFiles = leafPackedFiles,
            columnExprs = allTypesTableColumnExprs)
          commitCheckpoint(deltaLog, incremental = false)
          val snapshot = deltaLog.update()
          val provider = amtProvider(snapshot).getOrElse(fail("expected AMTCheckpointProvider"))
          val partitionSchema = snapshot.metadata.partitionSchema
          val leaves = provider.liveLeafManifestAbsolutePaths.map(_.toString)
          assert(leaves.nonEmpty, "Expected at least one leaf manifest.")

          // Read the commit json directly rather than going through the snapshot: an AMT snapshot
          // reconstructs its AddFiles through `forRead`, so comparing against it would compare
          // `forRead` with itself and hold even if the conversion were wrong.
          val loggedSchema = StructType(Seq(StructField("add", StructType(Seq(
            StructField("partitionValues", MapType(StringType, StringType)))))))
          val logged = spark.read
            .schema(loggedSchema)
            .json(new Path(deltaLog.logPath, "*.json").toString)
            .where(col("add").isNotNull)
            .select(col("add.partitionValues"))
            .collect()
            .map(_.getMap[String, String](0).toMap)
            .toSet
          assert(logged.size == leafPackedFiles,
            s"Expected one logged add per file, got ${logged.size}.")

          // forRead reconstructs the physical-name partition-value map from the leaves' DATA
          // entries. The dev reader ignores the persisted tuple and derives the values from the
          // entries' content_stats lower bounds (see [[AMTPartitionValues.fromContentStats]]);
          // preview entries pass through unchanged.
          val reconstructed = withManifestDataEntries(leaves) { entries =>
            val derived =
              AMTPartitionValues.fromContentStats(entries, partitionSchema, snapshot.protocol)
            if (feature == AdaptiveMetadataTableFeature) {
              val filtered = derived.where(
                col("partition").getField(partitionSchema.head.name).isNotNull)
              val plan = filtered.queryExecution.optimizedPlan
              val conditions = plan.collect { case filter: Filter => filter.condition }
              // The user predicate reaches the scan as a lower_bound access, not one on
              // `partition`; the stats validation filter reads only the stats structs, never
              // their bounds.
              assert(conditions.exists(_.exists {
                case access: GetStructField => access.extractFieldName == "lower_bound"
                case _ => false
              }), plan)
              assert(!conditions.exists(_.references.exists(_.name == "partition")), plan)
              assert(
                conditions.forall(_.collect { case _: CreateNamedStruct => true }.isEmpty), plan)
            } else {
              assert(derived eq entries, "fromContentStats must not change preview entries")
            }
            AMTPartitionValues.forRead(derived, partitionSchema)
              .select(col("partition"))
              .collect()
              .map(_.getMap[String, String](0).toMap)
              .toSet
          }
          assert(reconstructed == logged,
            s"forRead did not reproduce the logged partition values.\n" +
              s"  logged=$logged\n  reconstructed=$reconstructed")
        }
      }
    }
  }

  test("partition adapter rejects an invalid non-null typed value") {
    val schema = StructType(Seq(StructField("p", IntegerType)))
    val input = entryWith(Map("p" -> "not-an-int"))

    // `forWrite` casts with ANSI on, so an unparseable value fails the write rather than silently
    // persisting a null partition value.
    val error = intercept[Exception] {
      AMTPartitionValues.forWrite(input, schema).collect()
    }
    assert(error.toString.contains("CAST_INVALID_INPUT"))
  }

  test("missing partition stats fail dev DATA reads while null values remain valid") {
    withConf(DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true") {
      withAllTypesTable(
        "amt_partition_values_missing", amtFeature = AdaptiveMetadataTableFeature) { deltaLog =>
        appendRowsAsSeparateFiles(
          "amt_partition_values_missing", numFiles = leafPackedFiles,
          columnExprs = allTypesTableColumnExprs)
        commitCheckpoint(deltaLog, incremental = false)
        val snapshot = deltaLog.update()
        val partitionSchema = snapshot.metadata.partitionSchema
        val protocol = snapshot.protocol
        val provider = amtProvider(snapshot).getOrElse(fail("expected AMTCheckpointProvider"))
        val leaves = provider.liveLeafManifestAbsolutePaths.map(_.toString)
        val field = partitionSchema.head
        val statsName = s"${field.name}_${DeltaColumnMapping.getColumnId(field)}"
        // Through the production entry read ([[AMTManifestReader.dataEntries]]), so the test fails
        // if that read stops validating the partition stats.
        val reader = new AMTManifestReader(deltaLog.dataPath, snapshot.metadata, protocol)
        def read(entries: DataFrame): Array[Row] = reader.dataEntries(entries)
          .select(col("partition." + field.name)).collect()

        withManifestDataEntries(leaves) { entries =>
          val statsType = entries.schema("content_stats").dataType.asInstanceOf[StructType]
            .apply(statsName).dataType
          val contentStats = col("content_stats")
          val values = read(entries)
          assert(values.nonEmpty && values.forall(!_.isNullAt(0)), values.mkString(", "))

          val missingStats = entries.withColumn(
            "content_stats", contentStats.withField(statsName, lit(null).cast(statsType)))
          assertMissingPartitionStats(intercept[Exception](read(missingStats)), field.name)

          val noContentStats = entries.withColumn(
            "content_stats", lit(null).cast(entries.schema("content_stats").dataType))
          assertMissingPartitionStats(intercept[Exception](read(noContentStats)), field.name)

          val nullValue = entries.withColumn("content_stats", contentStats.withField(
            statsName,
            contentStats.getField(statsName)
              .withField("lower_bound", lit(null).cast(field.dataType))
              .withField("upper_bound", lit(null).cast(field.dataType))
              .withField("null_value_count", col("record_count"))))
          val nullValues = read(nullValue)
          assert(nullValues.nonEmpty && nullValues.forall(_.isNullAt(0)), nullValues.mkString(", "))
        }
      }
    }
  }

  test("decodeRootDataRows reads a dev table's partition values from the content stats") {
    withConf(DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true") {
      withAllTypesTable(
        "amt_partition_values_decode", amtFeature = AdaptiveMetadataTableFeature) { deltaLog =>
        appendRowsAsSeparateFiles(
          "amt_partition_values_decode", numFiles = 2, columnExprs = allTypesTableColumnExprs)
        commitCheckpoint(deltaLog, incremental = false)
        val snapshot = deltaLog.update()
        val metadata = snapshot.metadata
        val provider = amtProvider(snapshot).getOrElse(fail("expected AMTCheckpointProvider"))
        val rootRows = provider.readLiveRootDataRows(spark, deltaLog)
        assert(rootRows.rows.nonEmpty)
        def decodedPartitions(rows: AMTRows): Map[String, Option[Map[String, String]]] =
          AMTCheckpointProvider.decodeRootDataRows(spark, rows, metadata, snapshot.protocol)
            .map(entry => entry.location -> entry.partition).toMap
        val decoded = decodedPartitions(rootRows)
        assert(decoded.size == rootRows.rows.size && decoded.values.forall(_.exists(_.nonEmpty)),
          decoded)

        val field = metadata.partitionSchema.head
        val statsName = s"${field.name}_${DeltaColumnMapping.getColumnId(field)}"
        val persisted = DataFrameUtils.ofRows(
          spark, LocalRelation(toAttributes(rootRows.schema), rootRows.rows))
        // With the persisted tuple nulled, only values read from content_stats can match.
        val noTuple =
          persisted.withColumn("partition", lit(null).cast(rootRows.schema("partition").dataType))
        assert(decodedPartitions(
          AMTRows(noTuple.queryExecution.executedPlan.executeCollect().toSeq, noTuple.schema))
          == decoded)

        val statsType = rootRows.schema("content_stats").dataType.asInstanceOf[StructType]
          .apply(statsName).dataType
        val oldStyle = persisted.withColumn(
          "content_stats", col("content_stats").withField(statsName, lit(null).cast(statsType)))
        val oldStyleRows = AMTRows(
          oldStyle.queryExecution.executedPlan.executeCollect().toSeq, oldStyle.schema)
        val error = intercept[Exception] {
          AMTCheckpointProvider.decodeRootDataRows(
            spark, oldStyleRows, metadata, snapshot.protocol)
        }
        assertMissingPartitionStats(error, field.name)
      }
    }
  }

  /** Checks `error` is (or wraps) the read failure for an entry without `field`'s stats. */
  private def assertMissingPartitionStats(error: Throwable, field: String): Unit = {
    val raised = Iterator.iterate(Option(error))(_.flatMap(e => Option(e.getCause)))
      .takeWhile(_.isDefined).flatten
      .collectFirst { case e: SparkThrowable if e.getCondition == "USER_RAISED_EXCEPTION" => e }
    checkError(
      exception = raised.getOrElse(fail("No USER_RAISED_EXCEPTION in " + error)),
      condition = "USER_RAISED_EXCEPTION",
      sqlState = Some("P0001"),
      // The first malformed entry the scan hits, so its location is not deterministic.
      parameters = Map("errorMessage" -> ("Malformed AMT data entry '[^']+': content_stats has " +
        s"no stats for partition column '$field'\\. An adaptiveMetadata-dev DATA entry must " +
        "record the stats of every partition column; a null partition value is a stats struct " +
        "without bounds\\.")),
      matchPVals = true)
  }

  test("a decoded leaf pointer of a dev partitioned table has no partition values") {
    withConf(DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true") {
      withAllTypesTable(
        "amt_partition_values_pointer", amtFeature = AdaptiveMetadataTableFeature) { deltaLog =>
        appendRowsAsSeparateFiles(
          "amt_partition_values_pointer", numFiles = leafPackedFiles,
          columnExprs = allTypesTableColumnExprs)
        commitCheckpoint(deltaLog, incremental = false)
        val provider = amtProvider(deltaLog.update())
          .getOrElse(fail("expected AMTCheckpointProvider"))
        val reloaded = AMTCheckpointProvider.fromCheckpoint(
          spark, deltaLog, provider.checkpointAction, provider.checkpointAction.version)
        assert(reloaded.leaves.nonEmpty)
        assert(reloaded.leaves.forall(_.partition.isEmpty), reloaded.leaves)
      }
    }
  }

  /** The rows `SELECT DISTINCT p, q` and `SHOW PARTITIONS` return for `name`. */
  private def listedPartitions(
      name: String): (Set[Seq[Option[String]]], Set[Seq[Option[String]]]) = {
    def rows(df: DataFrame): Set[Seq[Option[String]]] =
      df.collect().map(_.toSeq.map(v => Option(v).map(_.toString))).toSet
    (rows(sql(s"SELECT DISTINCT p, q FROM $name")), rows(sql(s"SHOW PARTITIONS $name")))
  }

  /** The partitions left after the setup deletes every file of `p = 'y'`; `p` is NULL in some. */
  private val expectedPartitions: Set[Seq[Option[String]]] = Set(
    Seq(Some("x"), Some("1")), Seq(Some("x"), Some("2")),
    Seq(None, Some("1")), Seq(None, Some("2")))

  testAcrossAMTCheckpointScenarios(
      "partition listing on a tree matches the listing before the checkpoint",
      "amt_partition_listing",
      sqlConfs = leafPackingConfs,
      tableSchema = "id INT, p STRING, q INT",
      partitionColumns = Seq("p", "q"))(
      setup = { name =>
        appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles,
          columnExprs = Seq("CAST(id AS INT)",
            "CASE id % 3 WHEN 0 THEN 'x' WHEN 1 THEN NULL ELSE 'y' END",
            "CAST(id % 2 + 1 AS INT)"))
        val deltaLog = deltaLogForName(name)
        commitCheckpoint(deltaLog, incremental = false)
        assert(amtProvider(deltaLog.update()).get.liveLeafManifestAbsolutePaths.nonEmpty)
        sql(s"DELETE FROM $name WHERE p = 'y'")
        assert(listedPartitions(name) == (expectedPartitions, expectedPartitions))
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (100, 'x', 1)"))) { context =>
    assert(context.provider.liveLeafManifestAbsolutePaths.nonEmpty, "expected a tree with leaves")
    DeltaLog.clearCache()
    assert(listedPartitions(context.tableName) == (expectedPartitions, expectedPartitions))
  }

  /** Epoch seconds of 2026-07-25 08:00 UTC, the first hour of the table's timestamps. */
  private val firstPartitionEpochSeconds = 1784966400L

  testAcrossAMTCheckpointScenarios(
      "timestamp partition values written in one session zone are read in another",
      "amt_partition_timestamp_zone",
      sqlConfs = Seq(
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "Asia/Tokyo",
        SQLConf.TIMESTAMP_TYPE.key -> "TIMESTAMP_LTZ",
        DeltaSQLConf.UTC_TIMESTAMP_PARTITION_VALUES.key -> "true") ++ leafPackingConfs,
      tableSchema = "id INT, ts TIMESTAMP",
      partitionColumns = Seq("ts"))(
      setup = { name =>
        // The rows are written in Los Angeles, where hours 1 to 4 are 08:00 to 11:00 UTC.
        withConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
          appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles,
            columnExprs = Seq("CAST(id AS INT)",
              "make_timestamp(2026, 7, 25, CAST(id % 4 AS INT) + 1, 0, 0)"))
        }
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (100, TIMESTAMP'2026-07-25T08:00:00Z')"))) { context =>
    assert(context.provider.liveLeafManifestAbsolutePaths.nonEmpty, "expected a tree with leaves")
    val snapshot = context.postCheckpointSnapshot
    def summary(files: Seq[AddFile]): Set[(String, Map[String, String])] =
      files.map(f => (f.path, f.partitionValues)).toSet
    assert(summary(liveAddFiles(snapshot)) == summary(liveAddFilesFromLog(snapshot.deltaLog)))

    val name = context.tableName
    val expectedRows = ((0 until leafPackedFiles).map { id =>
      (id, firstPartitionEpochSeconds + (id % 4) * 3600L)
    } :+ ((100, firstPartitionEpochSeconds))).sorted
    val readRows = sql(s"SELECT id, unix_seconds(ts) FROM $name").collect()
      .map(row => (row.getInt(0), row.getLong(1))).toSeq.sorted
    assert(readRows == expectedRows, s"read=$readRows\nexpected=$expectedRows")

    val filtered = sql(s"SELECT id FROM $name WHERE ts = TIMESTAMP'2026-07-25T08:00:00Z'")
      .collect().map(_.getInt(0)).toSet
    val expectedFiltered = expectedRows.collect {
      case (id, seconds) if seconds == firstPartitionEpochSeconds => id
    }.toSet
    assert(filtered == expectedFiltered, s"filtered=$filtered\nexpected=$expectedFiltered")
  }

}
