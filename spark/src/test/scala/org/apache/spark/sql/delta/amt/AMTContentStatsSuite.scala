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

import java.util.Objects

import org.apache.spark.sql.delta.{AdaptiveMetadataPreviewTableFeature, AdaptiveMetadataTableFeature, CatalogManagedTableFeature, ColumnMappingTableFeature, DeletionVectorsTableFeature, DeltaColumnMapping, DeltaConfigs, DeltaLog, DomainMetadataTableFeature, RowTrackingFeature, TableFeature}
import org.apache.spark.sql.delta.actions.{AddFile, DeletionVectorDescriptor, Metadata, Protocol}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.DataSkippingDeltaTestsUtils
import org.apache.spark.sql.delta.stats.DeltaStatistics.{TIGHT_BOUNDS, TIGHT_STATS}
import org.apache.spark.sql.delta.util.JsonUtils
import com.fasterxml.jackson.databind.{DeserializationFeature, JsonNode, ObjectMapper}
import com.fasterxml.jackson.databind.node.ObjectNode
import org.apache.hadoop.fs.Path

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.expressions.JsonToStructs
import org.apache.spark.sql.catalyst.optimizer.ConvertToLocalRelation
import org.apache.spark.sql.execution.datasources.parquet.ParquetUtils
import org.apache.spark.sql.functions.{col, lit}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{BinaryType, BooleanType, ByteType, DataType, DateType, DayTimeIntervalType, DecimalType, DoubleType, FloatType, IntegerType, LongType, ShortType, StringType, StructField, StructType, TimestampNTZType, TimestampType, VariantType, YearMonthIntervalType}

/**
 * Tests for [[AMTContentStats]] -- the conversion between Delta's stats JSON string and the typed
 * Iceberg V4 `content_stats` struct. `forWrite` and `forRead` are exercised end to end against a
 * real all-types table (see [[withAllTypesTable]]); the edge cases -- unsupported bound types, a
 * table that collects no statistics, and the file-level tightness flags -- run on synthesized
 * `(Metadata, Protocol)` fixtures (see [[metadataWithColumnIds]]).
 */
class AMTContentStatsSuite extends AMTCheckpointTestBase with DataSkippingDeltaTestsUtils {

  import testImplicits._

  /**
   * The `content_stats` sub-struct field name for logical column `name`. Sub-structs are named by
   * the logical name with the (unique) field id attached (see `StatsColumn.fieldName`) -- e.g.
   * `d_int_1` -- so a test refers to a column by its logical name and this resolves the id suffix.
   * The logical names used here are unique, so exactly one sub-struct matches.
   */
  private def contentStatsField(persisted: DataFrame, name: String): String = {
    val matches = persisted.schema("content_stats").dataType.asInstanceOf[StructType]
      .fieldNames.filter(_.matches(java.util.regex.Pattern.quote(name) + "_\\d+"))
    assert(matches.length == 1,
      s"expected exactly one content_stats sub-struct for $name, got ${matches.toSeq}")
    matches.head
  }

  /** The logical column names of a persisted `content_stats` struct, id suffix stripped. */
  private def contentStatsLogicalNames(persisted: DataFrame): Seq[String] =
    persisted.schema("content_stats").dataType.asInstanceOf[StructType]
      .fieldNames.toSeq.map(_.replaceAll("_\\d+$", ""))

  /**
   * Asserts the `content_stats` sub-struct `forWrite` produced for column `name` has exactly the
   * `expected` stat fields: each maps to its Iceberg type and the string form of its value.
   */
  private def assertStatFields(
      persistedDf: DataFrame,
      columnName: String,
      expectedSubFieldToValueMapping: Map[String, (DataType, String)]): Unit = {
    val fieldName = contentStatsField(persistedDf, columnName)
    val sub = persistedDf.schema("content_stats").dataType.asInstanceOf[StructType](fieldName)
      .dataType.asInstanceOf[StructType]
    val row = persistedDf.select(s"content_stats.$fieldName.*").head()
    val actual = sub.fields.zipWithIndex.map { case (field, i) =>
      field.name -> (field.dataType, String.valueOf(row.get(i)))
    }.toMap
    assert(actual == expectedSubFieldToValueMapping,
      s"content_stats.$columnName\n  expected=$expectedSubFieldToValueMapping\n  actual=$actual")
  }

  private case class PartitionStatsFixture(
      metadata: Metadata,
      typed: DataFrame,
      written: DataFrame)

  // Four entries: the DATA entry `part-00000.parquet` (7 records, stats without `tightStats`),
  // `no-stats` (no Delta stats), `null-values` (every partition value null) and a manifest
  // `pointer`. Every DATA entry must get partition stats; the pointer must get none.
  private def partitionStatsFixture(
      typesAndValues: Seq[(String, DataType, String)]): PartitionStatsFixture = {
    val schema = typesAndValues.foldLeft(new StructType().add("id", LongType)) {
      case (current, (name, dataType, _)) => current.add(name, dataType)
    }
    val metadata = metadataWithColumnIds(schema, typesAndValues.map(_._1))
    val values = typesAndValues.map { case (name, _, value) =>
      DeltaColumnMapping.getPhysicalName(metadata.schema(name)) -> value
    }.toMap
    val add = AddFile("part-00000.parquet", values, 1024L, 100L, dataChange = true,
      stats = """{"numRecords":7,"tightBounds":true}""")
    val entry = DataEntry.fromAddFile(add, AMTWriteHelper.addedTrackingForDataEntry(), tableRoot)
    val nullValues = values.map { case (name, _) => name -> null.asInstanceOf[String] }
    val pointer = DataManifestEntry(
      "pointer", AMTSingleAction.FileFormatParquet, entry.tracking, 7L, 1024L,
      ManifestInfo(AMTSingleAction.FormatVersionV4, 1, 0, 0, 0, 0,
        7L, 0L, 0L, 0L, 0L, 0L, None), partition = Some(values),
      content_stats = entry.content_stats)
    val actions = Seq(
      entry.wrap,
      entry.copy(location = "no-stats", content_stats = None).wrap,
      entry.copy(location = "null-values", partition = Some(nullValues)).wrap,
      pointer.wrap)
    val typed = AMTPartitionValues.forWrite(actions.toDS().toDF(), metadata.partitionSchema)
    val written = AMTContentStats.forWrite(typed, metadata, amtProtocol)
    PartitionStatsFixture(metadata, typed, written)
  }

  private def samePartitionValue(expected: Any, actual: Any): Boolean =
    (expected, actual) match {
      case (expectedBytes: Array[Byte], actualBytes: Array[Byte]) =>
        java.util.Arrays.equals(expectedBytes, actualBytes)
      case _ => expected == actual
    }

  private def partitionValueString(value: Any): String = value match {
    case bytes: Array[Byte] => java.util.Arrays.toString(bytes)
    case _ => String.valueOf(value)
  }

  private def assertPartitionBounds(
      column: String,
      expected: Any,
      lowerBound: Any,
      upperBound: Any): Unit = {
    val boundsMatch = samePartitionValue(expected, lowerBound) &&
      samePartitionValue(expected, upperBound)
    val clue = s"$column expected partition value ${partitionValueString(expected)}, " +
      s"wrote lower_bound=${partitionValueString(lowerBound)} and " +
      s"upper_bound=${partitionValueString(upperBound)}"
    assert(boundsMatch, clue)
  }

  private def assertPartitionNullCount(
      column: String,
      partitionValue: Any,
      nullCount: Long,
      recordCount: Long): Unit = {
    val expected = if (partitionValue == null) recordCount else 0L
    assert(nullCount == expected,
      s"$column expected null_value_count=$expected, wrote $nullCount")
  }

  private def assertFreshPartitionStats(
      typesAndValues: Seq[(String, DataType, String)]): Unit = {
    val fixture = partitionStatsFixture(typesAndValues)
    val metadata = fixture.metadata
    val contentSchema = AMTContentStats.persistedSchema(metadata, amtProtocol)

    val writtenData = fixture.written.where(col("content_type") ===
      AMTSingleAction.ContentType.Type.Data).alias("written")
    val typedData = fixture.typed.where(col("content_type") ===
      AMTSingleAction.ContentType.Type.Data).alias("typed")
    val dataRows = writtenData.join(typedData, Seq("location"))
    typesAndValues.foreach { case (name, dataType, _) =>
      val field = metadata.schema(name)
      val id = DeltaColumnMapping.getColumnId(field).toLong
      val statsName = s"${name}_$id"
      val stats = contentSchema(statsName)
      assert(stats.metadata.getLong(ParquetUtils.FIELD_ID_METADATA_KEY) ==
        AMTContentStats.STATS_ID_START + AMTContentStats.STATS_IDS_PER_FIELD * id)
      val fields = stats.dataType.asInstanceOf[StructType]
      assert(fields("lower_bound").dataType == dataType)
      assert(fields("upper_bound").dataType == dataType)
      val value = col("typed.partition").getField(name)
      val perColumn = col("written.content_stats").getField(statsName)
      val checks = dataRows.select(
        col("location"), value,
        perColumn.getField("lower_bound"), perColumn.getField("upper_bound"),
        perColumn.getField("null_value_count"), col("written.record_count")).collect()
      assert(checks.length == 3, s"expected three DATA entries, got ${checks.length}")
      checks.foreach { row =>
        assertPartitionBounds(name, row.get(1), row.get(2), row.get(3))
        assertPartitionNullCount(name, row.get(1), row.getLong(4), row.getLong(5))
      }
      assert(dataRows.where(col("location") === "no-stats")
        .select(perColumn.isNotNull).head().getBoolean(0),
        s"$name partition stats must be written when Delta data stats are absent")
      val pointers = fixture.written.where(col("content_type") ===
        AMTSingleAction.ContentType.Type.DataManifest)
      val pointerStats = col("content_stats").getField(statsName)
      assert(pointers.select(pointerStats.isNull).head().getBoolean(0),
        s"$name partition stats must not be written for a manifest pointer")
    }
  }

  test("forWrite writes exact typed stats for partition columns") {
    assertFreshPartitionStats(Seq[(String, DataType, String)](
      ("p_bool", BooleanType, "true"),
      ("p_byte", ByteType, "12"),
      ("p_short", ShortType, "123"),
      ("p_int", IntegerType, "1234"),
      ("p_long", LongType, "12345"),
      ("p_float", FloatType, "1.25"),
      ("p_double", DoubleType, "1.25"),
      ("p_decimal", DecimalType(12, 3), "123.456"),
      ("p_string", StringType, "x" * 300),
      ("p_binary", BinaryType, "binary-value"),
      ("p_date", DateType, "2026-07-25"),
      ("p_ts", TimestampType, "2026-07-25 01:02:03.123456"),
      ("p_ntz", TimestampNTZType, "2026-07-25 01:02:03.123456"),
      ("p_ym", YearMonthIntervalType(), "INTERVAL '2-6' YEAR TO MONTH"),
      ("p_dt", DayTimeIntervalType(), "INTERVAL '7 12:34:56.123456' DAY TO SECOND")))
  }

  test("forWrite writes partition stats for a partition column whose name has a dot") {
    assertFreshPartitionStats(Seq[(String, DataType, String)](("p.x", IntegerType, "1234")))
  }

  test("a null partition value counts the live rows only when the entry's stats are tight") {
    val metadata = metadataWithColumnIds(
      new StructType().add("id", LongType).add("p_int", IntegerType), Seq("p_int"))
    val physicalP = DeltaColumnMapping.getPhysicalName(metadata.schema("p_int"))
    val dv = DeletionVectorDescriptor.onDiskWithAbsolutePath(
      path = "s3://bucket/dvs/dv.bin", sizeInBytes = 12, cardinality = 2L, offset = Some(4))
    // 7 physical rows, 2 of them deleted. Stats without `tightStats` leave `tight_stats` null.
    val tightnessByLocation = Map(
      "tight" -> "\"tightStats\":true",
      "wide" -> "\"tightStats\":false",
      "unknown" -> "\"tightBounds\":false")
    val statsName = s"p_int_${DeltaColumnMapping.getColumnId(metadata.schema("p_int"))}"
    val actual = tightnessByLocation.map { case (location, tightness) =>
      val written = writeStats(s"""{"numRecords":7,$tightness}""", metadata, amtProtocol,
        partitionValues = Map(physicalP -> null), deletionVector = dv)
      val row = written.select(col("tight_stats"),
        col(s"content_stats.$statsName.null_value_count")).head()
      location -> (Option(row.get(0)), row.getLong(1))
    }
    assert(actual == Map(
      "tight" -> (Some(true), 5L),
      "wide" -> (Some(false), 7L),
      "unknown" -> (None, 7L)))
  }


  test("preview output and Delta add.stats omit partition stats") {
    val fixture = partitionStatsFixture(Seq[(String, DataType, String)](
      ("p_int", IntegerType, "1234"),
      ("p_binary", BinaryType, "binary-value")))
    val preview = AMTContentStats.forWrite(fixture.typed, fixture.metadata, previewAMTProtocol)
    assert(preview.columns.contains("partition"), "preview tables keep partition values")
    assert(AMTSingleAction.persistedSchema(fixture.metadata, previewAMTProtocol).fieldNames
      .contains("partition"))
    assert(!AMTContentStats.persistedSchema(fixture.metadata, previewAMTProtocol).fieldNames
      .exists(_.startsWith("p_")))
    val expected = AMTContentStats.forRead(preview, fixture.metadata, previewAMTProtocol)
      .select("location", "content_stats").collect().map(row => row.getString(0) ->
        Option(row.getString(1)).map(JsonUtils.mapper.readTree)).toMap
    val actual = AMTContentStats.forRead(fixture.written, fixture.metadata, amtProtocol)
      .select("location", "content_stats").collect().map(row => row.getString(0) ->
        Option(row.getString(1)).map(JsonUtils.mapper.readTree)).toMap
    assert(actual == expected, s"Delta stats changed: expected $expected but wrote $actual")
    val noStatsJson = AMTContentStats.forRead(fixture.written, fixture.metadata, amtProtocol)
      .where(col("location") === "no-stats")
      .select("content_stats").as[String].head()
    assert(noStatsJson == null, s"partition stats became Delta stats: $noStatsJson")
    // Its `content_stats` holds partition stats only, so `tight_stats` has no bounds to describe.
    val noStats = fixture.written.where(col("location") === "no-stats")
    BOOLEAN_DOMAIN.foreach { tightStats =>
      val restored = readStats(
        noStats.withColumn("tight_stats", lit(tightStats)), fixture.metadata, amtProtocol)
      assert(flagOf(restored, TIGHT_BOUNDS).contains(tightStats), restored)
      assert(flagOf(restored, TIGHT_STATS).isEmpty, restored)
    }
    Seq("part-00000.parquet", "no-stats").foreach { location =>
      val previewRow = preview.where(col("location") === location)
      val writtenRow = fixture.written.where(col("location") === location)
      val previewStats = previewRow.select(
        AMTContentStats.addFileStatsJson(spark, fixture.metadata, previewAMTProtocol))
        .as[String].head()
      val writtenStats = writtenRow.select(
        AMTContentStats.addFileStatsJson(spark, fixture.metadata, amtProtocol))
        .as[String].head()
      assert(JsonUtils.mapper.readTree(writtenStats) == JsonUtils.mapper.readTree(previewStats),
        s"$location Delta add.stats changed: preview=$previewStats, written=$writtenStats")
    }
  }

  test("forWrite persists content_stats as the typed struct the delta log's stats fill") {
    withAllTypesTable("amt_content_stats_write") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_content_stats_write", numFiles = 1, columnExprs = allTypesTableColumnExprs)
      val snapshot = deltaLog.update()
      val metadata = snapshot.metadata
      val protocol = snapshot.protocol
      val add = liveAddFiles(snapshot).head
      val entry = DataEntry.fromAddFile(
        add, AMTWriteHelper.addedTrackingForDataEntry(), deltaLog.dataPath)
      val input = Seq(entry.wrap).toDS().toDF()
      val persisted = AMTContentStats.forWrite(input, metadata, protocol)

      assert(contentStatsLogicalNames(persisted) == Seq(
        "d_int", "d_long", "d_short", "d_byte", "d_str", "d_date", "d_ts", "d_ts_ntz", "d_dec",
        "d_bool", "d_float", "d_double", "d_binary", "d_arr", "d_nested_inner"))

      def bounded(name: String, dataType: DataType, value: String): Unit =
        assertStatFields(persisted, name, Map(
          "lower_bound" -> (dataType, value),
          "upper_bound" -> (dataType, value),
          "null_value_count" -> (LongType, "0")))
      def boundless(name: String): Unit =
        assertStatFields(persisted, name, Map("null_value_count" -> (LongType, "0")))

      bounded("d_int", IntegerType, "0")
      bounded("d_long", LongType, "0")
      bounded("d_short", ShortType, "0")
      bounded("d_byte", ByteType, "0")
      bounded("d_str", StringType, "row0")
      bounded("d_date", DateType, "2026-07-25")
      bounded("d_dec", DecimalType(9, 3), "0.000")
      bounded("d_float", FloatType, "0.0")
      bounded("d_double", DoubleType, "0.0")
      bounded("d_nested_inner", IntegerType, "0")
      boundless("d_ts")
      boundless("d_ts_ntz")
      boundless("d_bool")
      boundless("d_binary")
      boundless("d_arr")
      // Delta's `tightStats` is kept as-is, and its legacy `tightBounds` is dropped. Stats without
      // `tightStats`, such as those of this preview AMT table, keep `tight_stats = false`.
      assert(!protocol.isFeatureSupported(AdaptiveMetadataTableFeature))
      assert(flagOf(add.stats, TIGHT_STATS).isEmpty, add.stats)
      assert(persistedTightStats(persisted).contains(false))
    }
  }

  test("forWrite parses each entry's stats JSON once, however many statistics it reads") {
    // Four bounded columns read eight bounds and four null counts out of the parsed stats; all of
    // them must come from one from_json. ConvertToLocalRelation is excluded so the optimized plan
    // keeps the projections instead of precomputing the local input into a new local relation.
    val metadata = metadataWithColumnIds(schema = new StructType()
      .add("a", LongType).add("b", LongType).add("c", StringType).add("d", IntegerType))
    withSQLConf(
      SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> ConvertToLocalRelation.ruleName,
      SQLConf.COLLAPSE_PROJECT_ALWAYS_INLINE.key -> "false") {
      val persisted =
        writeStats(getSampleStatsJson(metadata, tightBounds = true), metadata, amtProtocol)
      val optimizedPlan = persisted.queryExecution.optimizedPlan
      val numJsonParses = optimizedPlan.collect { case node =>
        node.expressions.map(_.collect { case parse: JsonToStructs => parse }.size).sum
      }.sum
      assert(numJsonParses == 1, s"expected one from_json in the plan:\n$optimizedPlan")

      assert(persisted.columns.forall(_ != "__amt_parsed_stats"))
      assertStatFields(persisted, "a", Map(
        "lower_bound" -> (LongType, "1"),
        "upper_bound" -> (LongType, "9"),
        "null_value_count" -> (LongType, "0")))
      assertStatFields(persisted, "c", Map(
        "lower_bound" -> (StringType, "apple"),
        "upper_bound" -> (StringType, "pear"),
        "null_value_count" -> (LongType, "0")))
    }
  }

  test("forRead reconstructs the stats JSON the delta log holds, for every type") {
    withAllTypesTable("amt_content_stats_roundtrip") { deltaLog =>
      appendRowsAsSeparateFiles(
        "amt_content_stats_roundtrip", numFiles = leafPackedFiles,
        columnExprs = allTypesTableColumnExprs)
      commitCheckpoint(deltaLog, incremental = false)
      val snapshot = deltaLog.update()
      val provider = amtProvider(snapshot).getOrElse(fail("expected AMTCheckpointProvider"))
      val metadata = snapshot.metadata
      val protocol = snapshot.protocol
      val leaves = provider.liveLeafManifestAbsolutePaths.map(_.toString)
      assert(leaves.nonEmpty, "Expected at least one leaf manifest.")

      // Read the stats straight from the commit json rather than the snapshot: an AMT snapshot
      // reconstructs its AddFiles through `forRead`, so comparing against it would compare it with
      // itself. Compare as parsed JSON trees so field order and formatting do not matter.
      val loggedSchema = StructType(Seq(StructField("add", StructType(Seq(
        StructField("stats", StringType))))))
      // Two things do not survive AMT, so adjust the logged stats to what forRead reconstructs:
      // AMT persists no timestamp bounds (see `isSupportedBoundType`), so the timestamp min/max are
      // dropped; and AMT drops Delta's legacy `tightBounds`, so a file without `tightStats` reads
      // back with `tightBounds = false`.
      val timestampColumns = metadata.dataSchema.filter(f =>
        f.dataType.isInstanceOf[TimestampType] || f.dataType.isInstanceOf[TimestampNTZType])
      def asReconstructed(stats: JsonNode): JsonNode = {
        Seq("minValues", "maxValues").foreach { stat =>
          val values = stats.get(stat).asInstanceOf[ObjectNode]
          timestampColumns.foreach(f => values.remove(DeltaColumnMapping.getPhysicalName(f)))
        }
        if (!stats.has(TIGHT_STATS)) stats.asInstanceOf[ObjectNode].put(TIGHT_BOUNDS, false)
        stats
      }
      val logged = spark.read.schema(loggedSchema)
        .json(new Path(deltaLog.logPath, "*.json").toString)
        .where(col("add").isNotNull)
        .select(col("add.stats"))
        .as[String].collect()
        .map(json => asReconstructed(JsonUtils.mapper.readTree(json))).toSet
      assert(logged.size == leafPackedFiles,
        s"Expected one logged stats per file, got ${logged.size}.")

      // forRead reconstructs the Delta stats JSON from the leaves' DATA entries; compare as parsed
      // JSON trees so field order and formatting do not matter.
      val reconstructed = withManifestDataEntries(leaves) { entries =>
        AMTContentStats.forRead(entries, metadata, protocol)
          .select(col("content_stats"))
          .as[String].collect()
          .map(JsonUtils.mapper.readTree).toSet
      }
      // Precompute the comparison and message: ScalaTest's `assert` macro fails to expand on Scala
      // 2.12 when its arguments interpolate `Set[JsonNode]` values, so hand it plain Boolean/String
      // values instead ("macro has not been expanded").
      val reconstructedMatchesLogged = reconstructed == logged
      val mismatchClue =
        s"forRead did not reproduce the logged stats.\n  logged=$logged\n" +
          s"  reconstructed=$reconstructed"
      assert(reconstructedMatchesLogged, mismatchClue)
    }
  }

  /**
   * A stand-in table root; synthesized entries carry no DV, so it is only a
   * path placeholder.
   */
  private val tableRoot = new Path("file:/tmp/amt-test-table")

  /**
   * A [[Protocol]] representative of a real AMT table: it carries every
   * feature `AdaptiveMetadataTableFeature` requires. In particular it is
   * DV-capable, so Delta's derived stats schema always carries `tightBounds`, and its stats schema
   * carries `tightStats`.
   */
  private def amtProtocol: Protocol = protocolWith(AdaptiveMetadataTableFeature)

  /** [[amtProtocol]] with the preview AMT feature, whose stats schema has no `tightStats`. */
  private def previewAMTProtocol: Protocol = protocolWith(AdaptiveMetadataPreviewTableFeature)

  private def protocolWith(amtFeature: TableFeature): Protocol =
    Protocol(3, 7)
      .withFeature(amtFeature)
      .withFeature(CatalogManagedTableFeature)
      .withFeature(RowTrackingFeature)
      .withFeature(DomainMetadataTableFeature)
      .withFeature(DeletionVectorsTableFeature)
      .withFeature(ColumnMappingTableFeature)

  /** A [[Metadata]] for `schema` in `id` column-mapping mode, with column ids
   * and physical names assigned the way a real AMT table has them (AMT
   * requires that mode, and the content-stats field ids are derived from those
   * column ids). Stats are keyed by whatever physical name Delta assigns, so
   * it does not matter that the assignment is a fresh UUID per column.
   */
  private def metadataWithColumnIds(
      schema: StructType,
      partitionColumns: Seq[String] = Seq.empty,
      configuration: Map[String, String] = Map.empty
  ): Metadata = {
    val base = Metadata(
      id = "amt-content-stats-test",
      schemaString = schema.json,
      partitionColumns = partitionColumns,
      configuration = configuration +
        (DeltaConfigs.COLUMN_MAPPING_MODE.key -> "id")
    )
    DeltaColumnMapping.assignColumnIdAndPhysicalName(
      newMetadata = base,
      oldMetadata = Metadata(),
      isChangingModeOnExistingTable = false,
      isOverwritingSchema = false
    )
  }

  /**
   * A Delta stats JSON string covering every data column of `metadata` (keyed by physical name, as
   * Delta writes it): a placeholder min/max, a zero null count, and the given file-level
   * `tightBounds`. Boundless types (variant, geometry/geography) get a null count but no min/max.
   */
  private def getSampleStatsJson(metadata: Metadata, tightBounds: Boolean): String = {
    def bounds(dataType: DataType): Option[(String, String)] = dataType match {
      case _: IntegerType | _: LongType => Some(("1", "9"))
      case _: StringType => Some(("\"apple\"", "\"pear\""))
      case _: TimestampType =>
        Some(("\"2020-01-01T00:00:00.000Z\"", "\"2020-12-31T00:00:00.000Z\""))
      case _: TimestampNTZType =>
        Some(("\"2020-01-01T00:00:00.000\"", "\"2020-12-31T00:00:00.000\""))
      case _: VariantType => None
      case other => fail(s"getSampleStatsJson has no placeholder for $other")
    }
    val columns = metadata.dataSchema
    def obj(value: StructField => Option[String]): String =
      columns.flatMap(f =>
        value(f).map(v => s""""${DeltaColumnMapping.getPhysicalName(f)}":$v""")).mkString(",")
    s"""{"numRecords":10,
       |"minValues":{${obj(f => bounds(f.dataType).map(_._1))}},
       |"maxValues":{${obj(f => bounds(f.dataType).map(_._2))}},
       |"nullCount":{${obj(_ => Some("0"))}},
       |"tightBounds":$tightBounds}""".stripMargin
  }

  /**
   * Builds the [[AMTSingleAction]] input for one data file carrying `statsJson`, then runs
   * [[AMTContentStats.forWrite]] to get the persisted, typed `content_stats`.
   */
  private def writeStats(
      statsJson: String,
      metadata: Metadata,
      protocol: Protocol,
      partitionValues: Map[String, String] = Map.empty,
      deletionVector: DeletionVectorDescriptor = null): DataFrame = {
    val addFile = AddFile(
      path = "part-00000.parquet",
      partitionValues = partitionValues,
      size = 1024L,
      modificationTime = 100L,
      dataChange = true,
      stats = statsJson,
      deletionVector = deletionVector)
    val entry = DataEntry.fromAddFile(
      addFile, AMTWriteHelper.addedTrackingForDataEntry(), tableRoot)
    val input = AMTPartitionValues.forWrite(Seq(entry.wrap).toDS().toDF(), metadata.partitionSchema)
    AMTContentStats.forWrite(input, metadata, protocol)
  }

  /**
   * Runs [[AMTContentStats.forRead]] on a persisted DataFrame and returns the single entry's
   * reconstructed Delta stats JSON.
   */
  private def readStats(persisted: DataFrame, metadata: Metadata, protocol: Protocol): String = {
    val decoded = AMTPartitionValues.forRead(persisted, metadata.partitionSchema)
    AMTContentStats.forRead(decoded, metadata, protocol)
      .as[AMTSingleAction].head()
      .unwrap.asInstanceOf[DataEntry].toAddFile(tableRoot).stats
  }

  test("content_stats follows field ids when a partition column precedes a data column") {
    val metadata = metadataWithColumnIds(
      schema = new StructType().add("p", IntegerType).add("id", LongType),
      partitionColumns = Seq("p"))
    val partitionField = metadata.schema("p")
    val dataField = metadata.schema("id")
    val partitionId = DeltaColumnMapping.getColumnId(partitionField)
    val dataId = DeltaColumnMapping.getColumnId(dataField)
    assert(partitionId < dataId, s"p must have the lower id: p=$partitionId, id=$dataId")
    val partitionStats = s"p_$partitionId"
    val dataStats = s"id_$dataId"
    assert(AMTContentStats.persistedSchema(metadata, amtProtocol).fieldNames.toSeq ==
      Seq(partitionStats, dataStats))

    val physicalId = DeltaColumnMapping.getPhysicalName(dataField)
    val stats = s"""{"numRecords":10,"minValues":{"$physicalId":1},""" +
      s""""maxValues":{"$physicalId":9},"nullCount":{"$physicalId":0},"tightStats":true}"""
    val written = writeStats(stats, metadata, amtProtocol,
      partitionValues = Map(DeltaColumnMapping.getPhysicalName(partitionField) -> "5"))
    val writtenFields = written.schema("content_stats").dataType.asInstanceOf[StructType]
    assert(writtenFields.fieldNames.toSeq == Seq(partitionStats, dataStats), writtenFields)
    val row = written.selectExpr(
      Seq(partitionStats, dataStats).flatMap(column =>
        Seq("lower_bound", "upper_bound", "null_value_count").map(s => s"content_stats.$column.$s")
      ): _*).head()
    assertPartitionBounds("p", 5, row.get(0), row.get(1))
    assertPartitionNullCount("p", 5, row.getLong(2), recordCount = 10L)
    assert(Seq(row.getLong(3), row.getLong(4), row.getLong(5)) == Seq(1L, 9L, 0L),
      s"id stats landed in the wrong fields: $row")

    val restored = readStats(written, metadata, amtProtocol)
    assert(JsonUtils.mapper.readTree(restored) == JsonUtils.mapper.readTree(stats),
      s"expected $stats but read back $restored")
  }


  test("variant columns persist a null count but no bounds") {
    // Delta collects min/max for VARIANT, but AMTContentStats has no Iceberg V4 bound
    // representation for it yet, so `isSupportedBoundType` rejects it. It is still counted for
    // nulls, so it surfaces with a `null_value_count` only -- like a plain array column.
    val metadata = metadataWithColumnIds(
      new StructType()
        .add("id", LongType)    // supported bound type: full typed bounds
        .add("v", VariantType)) // unsupported bound type
    val protocol = amtProtocol
    val persisted =
      writeStats(getSampleStatsJson(metadata, tightBounds = true), metadata, protocol)
    assertStatFields(persisted, "id", Map(
      "lower_bound" -> (LongType, "1"),
      "upper_bound" -> (LongType, "9"),
      "null_value_count" -> (LongType, "0")))
    assertStatFields(persisted, "v", Map("null_value_count" -> (LongType, "0")))
  }

  test("timestamp columns persist a null count but no bounds") {
    // Delta truncates timestamp stats to milliseconds, so its max can sit below the file's true
    // max; persisted as-is it would be an unsafe Iceberg upper_bound. `isSupportedBoundType`
    // therefore rejects both timestamp types, which keep only a `null_value_count`, and reading
    // back reconstructs no min/max for them (Delta just does not skip on those columns).
    val metadata = metadataWithColumnIds(
      new StructType()
        .add("id", LongType)
        .add("ts", TimestampType)
        .add("ts_ntz", TimestampNTZType))
    val persisted =
      writeStats(getSampleStatsJson(metadata, tightBounds = true), metadata, amtProtocol)
    assertStatFields(persisted, "ts", Map("null_value_count" -> (LongType, "0")))
    assertStatFields(persisted, "ts_ntz", Map("null_value_count" -> (LongType, "0")))

    val reconstructed = JsonUtils.mapper.readTree(readStats(persisted, metadata, amtProtocol))
    Seq("ts", "ts_ntz").foreach { name =>
      val physical = DeltaColumnMapping.getPhysicalName(metadata.dataSchema(name))
      assert(!reconstructed.get("minValues").has(physical), s"$name must have no min")
      assert(!reconstructed.get("maxValues").has(physical), s"$name must have no max")
      assert(reconstructed.get("nullCount").get(physical).asLong == 0,
        s"$name keeps its null count")
    }
  }

  test("forRead leaves out minValues and maxValues when no column has bounds") {
    // Delta's stats schema has min/max for these columns, but AMT persists no bounds for them, so
    // the groups (here, also the nested struct's) must be left out rather than written as {}.
    val metadata = metadataWithColumnIds(
      new StructType()
        .add("ts", TimestampType)
        .add("nested", new StructType().add("inner_ts", TimestampType)))
    val ts = DeltaColumnMapping.getPhysicalName(metadata.dataSchema("ts"))
    val nestedField = metadata.dataSchema("nested")
    val nested = DeltaColumnMapping.getPhysicalName(nestedField)
    val innerTs = DeltaColumnMapping.getPhysicalName(
      nestedField.dataType.asInstanceOf[StructType]("inner_ts"))
    val nullCount = s"""{"$ts":1,"$nested":{"$innerTs":2}}"""
    val bounds = s"""{"$ts":"2020-01-01T00:00:00.000Z","$nested":""" +
      s"""{"$innerTs":"2020-01-01T00:00:00.000Z"}}"""
    val persisted = writeStats(
      s"""{"numRecords":10,"minValues":$bounds,"maxValues":$bounds,""" +
        s""""nullCount":$nullCount,"tightBounds":true}""",
      metadata, amtProtocol)
    assert(JsonUtils.mapper.readTree(readStats(persisted, metadata, amtProtocol)) ==
      JsonUtils.mapper.readTree(
        s"""{"numRecords":10,"nullCount":$nullCount,"tightBounds":false}"""))
  }

  test("content stats adapter round-trips a table that collects no statistics") {
    // numIndexedCols = 0 means Delta collects only numRecords, so there are no data-column stats.
    // Unpartitioned, `content_stats` is dropped from the schema (an empty struct is not
    // Parquet-writable); partitioned, it holds only the partition stats.
    for (partitioned <- BOOLEAN_DOMAIN) {
      val schema = new StructType().add("id", LongType)
      val metadata = metadataWithColumnIds(
        schema = if (partitioned) schema.add("p", IntegerType) else schema,
        partitionColumns = if (partitioned) Seq("p") else Nil,
        configuration = Map(DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.key -> "0"))
      val protocol = amtProtocol
      val persistedFields = AMTSingleAction.persistedSchema(metadata, protocol).fieldNames

      val persisted = if (partitioned) {
        val partitionField = metadata.schema("p")
        val statsName = s"p_${DeltaColumnMapping.getColumnId(partitionField)}"
        assert(AMTContentStats.persistedSchema(metadata, protocol).fieldNames.toSeq ==
          Seq(statsName))
        assert(persistedFields.contains("content_stats"))
        val written = writeStats("""{"numRecords":7,"tightStats":true}""", metadata, protocol,
          partitionValues = Map(DeltaColumnMapping.getPhysicalName(partitionField) -> "5"))
        val row = written.select(
          col("content_stats").getField(statsName).getField("lower_bound"),
          col("content_stats").getField(statsName).getField("upper_bound"),
          col("content_stats").getField(statsName).getField("null_value_count")).head()
        assertPartitionBounds("p", 5, row.get(0), row.get(1))
        assertPartitionNullCount("p", 5, row.getLong(2), recordCount = 7L)

        val readContentStats = AMTContentStats.forRead(written, metadata, protocol)
          .select("content_stats").as[String].head()
        assert(readContentStats == null,
          s"partition-only stats became Delta data stats: $readContentStats")
        // Without the tuple `writeStats` persists, so keeping it cannot pass.
        val withoutTuple =
          written.withColumn("partition", lit(null).cast(written.schema("partition").dataType))
        val restoredPartition = AMTPartitionValues.fromContentStats(
          withoutTuple, metadata.partitionSchema, protocol, nullForNonDataRows = true)
          .select(col("partition").getField("p")).head().get(0)
        assert(samePartitionValue(5, restoredPartition),
          s"p expected partition value 5, read ${partitionValueString(restoredPartition)}")
        val statsJson = written.select(
          AMTContentStats.addFileStatsJson(spark, metadata, protocol)).as[String].head()
        assert(JsonUtils.mapper.readTree(statsJson) ==
          JsonUtils.mapper.readTree("""{"numRecords":7,"tightBounds":true}"""), statsJson)
        written
      } else {
        assert(!persistedFields.contains("content_stats"),
          "a table with no per-column statistics omits content_stats from the persisted schema")
        val written =
          writeStats("""{"numRecords":7,"tightBounds":true}""", metadata, protocol)
        assert(persistedTightStats(written).contains(false),
          "tight_stats is set even when content_stats is dropped")
        written
      }
      // record_count and tight_stats alone reconstruct the stats. tightBounds must be spelled out
      // here too: an absent one would read as tight.
      Seq(Some(true) -> true, Some(false) -> false, None -> false).foreach {
        case (tightStats, expected) =>
          val flag = tightStats.map(lit).getOrElse(lit(null).cast(BooleanType))
          val restoredJson =
            readStats(persisted.withColumn("tight_stats", flag), metadata, protocol)
          assert(JsonUtils.mapper.readTree(restoredJson) ==
            JsonUtils.mapper.readTree(s"""{"numRecords":7,"tightBounds":$expected}"""),
            s"partitioned=$partitioned: tight_stats=$tightStats must reconstruct " +
              s"tightBounds=$expected")
      }
    }
  }

  test("content stats cover only the indexed columns, not every column") {
    // Delta collects stats only for the first `dataSkippingNumIndexedCols` columns, so
    // `statCollectionPhysicalSchema` -- and therefore `content_stats` -- covers only that prefix.
    // Three columns with a limit of 2: only `a` and `b` get a sub-struct; `c` is left out.
    val metadata = metadataWithColumnIds(
      schema = new StructType().add("a", LongType).add("b", LongType).add("c", LongType),
      configuration = Map(DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.key -> "2"))
    val protocol = amtProtocol
    val persisted =
      writeStats(getSampleStatsJson(metadata, tightBounds = true), metadata, protocol)

    assert(contentStatsLogicalNames(persisted) == Seq("a", "b"),
      s"only the first 2 indexed columns get content_stats; got " +
        s"${contentStatsLogicalNames(persisted)}")
    assertStatFields(persisted, "a", Map(
      "lower_bound" -> (LongType, "1"),
      "upper_bound" -> (LongType, "9"),
      "null_value_count" -> (LongType, "0")))
  }

  test("reading back with fewer indexed columns than were written keeps only the read subset") {
    // Written with 3 indexed columns, then read back after the stats-columns config was lowered to
    // 2 (same table, physical names/ids unchanged). `forRead` derives its stats columns from the
    // read metadata, so it projects only a and b; c's typed sub-struct is still on disk but drops
    // out of the reconstructed Delta stats. A superset of persisted stats is never an error, just
    // unused.
    val schema = new StructType().add("a", LongType).add("b", LongType).add("c", LongType)
    val writeMetadata = metadataWithColumnIds(
      schema, configuration = Map(DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.key -> "3"))
    val readMetadata = writeMetadata.copy(
      configuration = writeMetadata.configuration +
        (DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.key -> "2"))
    val protocol = amtProtocol

    val persisted =
      writeStats(getSampleStatsJson(writeMetadata, tightBounds = true), writeMetadata, protocol)
    assert(contentStatsLogicalNames(persisted) == Seq("a", "b", "c"),
      s"written with 3 indexed columns, content_stats should carry a, b, c; got " +
        s"${contentStatsLogicalNames(persisted)}")

    val physical = readMetadata.dataSchema
      .map(f => f.name -> DeltaColumnMapping.getPhysicalName(f)).toMap
    val minValues = JsonUtils.mapper.readTree(readStats(persisted, readMetadata, protocol))
      .get("minValues")
    assert(
      minValues.has(physical("a")) && minValues.has(physical("b")) && !minValues.has(physical("c")),
      s"reading back with 2 indexed columns keeps only a and b, dropping c; got $minValues")
  }

  test("the dataSkippingStatsColumns allowlist selects which columns get content_stats") {
    // The `delta.dataSkippingStatsColumns` table property is an explicit allowlist that overrides
    // the first-N-columns default (`dataSkippingNumIndexedCols`). Allowlisting `b,c` (skipping the
    // leading `a`) proves the selection follows the property, not a column prefix.
    val metadata = metadataWithColumnIds(
      schema = new StructType().add("a", LongType).add("b", LongType).add("c", LongType),
      configuration = Map(DeltaConfigs.DATA_SKIPPING_STATS_COLUMNS.key -> "b,c"))
    val protocol = amtProtocol
    val persisted =
      writeStats(getSampleStatsJson(metadata, tightBounds = true), metadata, protocol)

    assert(contentStatsLogicalNames(persisted) == Seq("b", "c"),
      s"only the allowlisted columns get content_stats; got " +
        s"${contentStatsLogicalNames(persisted)}")
    assertStatFields(persisted, "b", Map(
      "lower_bound" -> (LongType, "1"),
      "upper_bound" -> (LongType, "9"),
      "null_value_count" -> (LongType, "0")))
    assertStatFields(persisted, "c", Map(
      "lower_bound" -> (LongType, "1"),
      "upper_bound" -> (LongType, "9"),
      "null_value_count" -> (LongType, "0")))
  }

  test("content stats round-trip a schema whose flattened column names collide") {
    // A top-level column `a_b` and a nested column `a`.`b` both flatten to the logical name "a_b".
    // Naming each content_stats sub-struct by that flattened name makes the two collide: the
    // persisted struct gets two "a_b" fields and `forRead`'s by-name lookup is ambiguous. Keying
    // the sub-structs by the (unique) column id keeps them distinct. This asserts each column's
    // stats reconstruct into its own physical-name slot -- it fails while the sub-structs are named
    // by the flattened logical name and passes once they are keyed by column id.
    val schema = new StructType()
      .add("a_b", LongType)
      .add("a", new StructType().add("b", LongType))
    val metadata = metadataWithColumnIds(schema)
    val protocol = amtProtocol

    val physTop = DeltaColumnMapping.getPhysicalName(metadata.dataSchema("a_b"))
    val structA = metadata.dataSchema("a")
    val physA = DeltaColumnMapping.getPhysicalName(structA)
    val physB = DeltaColumnMapping.getPhysicalName(structA.dataType.asInstanceOf[StructType]("b"))

    // Distinct bounds per column so a mixed-up mapping is detectable: a_b -> [1,9], a.b -> [2,8].
    val statsJson =
      s"""{"numRecords":10,
         |"minValues":{"$physTop":1,"$physA":{"$physB":2}},
         |"maxValues":{"$physTop":9,"$physA":{"$physB":8}},
         |"nullCount":{"$physTop":0,"$physA":{"$physB":0}},
         |"tightBounds":true}""".stripMargin

    val persisted = writeStats(statsJson, metadata, protocol)
    val reconstructed = JsonUtils.mapper.readTree(readStats(persisted, metadata, protocol))
    val minValues = reconstructed.get("minValues")
    val maxValues = reconstructed.get("maxValues")

    assert(minValues.get(physTop).asLong == 1 && maxValues.get(physTop).asLong == 9,
      s"top-level a_b stats must reconstruct into its own slot; got $reconstructed")
    assert(minValues.get(physA).get(physB).asLong == 2 &&
      maxValues.get(physA).get(physB).asLong == 8,
      s"nested a.b stats must reconstruct into its own slot; got $reconstructed")
  }

  test("nested null counts: null parents are counted and required fields keep a zero count") {
    val tableName = "amt_content_stats_null_parent"
    withTable(tableName) {
      createAMTTable(
        tableName,
        checkpointInterval = Int.MaxValue,
        tableSchema = "s STRUCT<i: INT, f: FLOAT>, s2 STRUCT<i: INT, f: FLOAT>, " +
          "req STRUCT<i: INT NOT NULL, f: FLOAT NOT NULL> NOT NULL")
      // One file, three rows. In `s` the children are never independently null, so its count comes
      // only from the null parent in row 1. In `s2` the inner fields are null in row 0 and the
      // parent is null in row 1, so its count combines both. `req` is NOT NULL at the field and
      // across its whole ancestor chain, so it can never be null, yet still keeps a null count:
      //
      // | row | s               | s2                 | req             |
      // |-----|-----------------|--------------------|-----------------|
      // | 0   | {i: 0,  f: 0.0} | {i: null, f: null} | {i: 0,  f: 0.0} |
      // | 1   | null            | null               | {i: 10, f: 1.0} |
      // | 2   | {i: 20, f: 2.0} | {i: 20, f: 2.0}    | {i: 20, f: 2.0} |
      appendRowsAsSeparateFiles(
        tableName,
        numFiles = 1,
        rowsPerFile = 3,
        columnExprs = Seq(
          "IF(id = 1, NULL, named_struct('i', CAST(id * 10 AS INT), 'f', CAST(id AS FLOAT)))",
          "IF(id = 1, NULL, named_struct(" +
            "'i', IF(id = 0, NULL, CAST(id * 10 AS INT)), " +
            "'f', IF(id = 0, NULL, CAST(id AS FLOAT))))",
          "named_struct('i', CAST(id * 10 AS INT), 'f', CAST(id AS FLOAT))"))
      val deltaLog = deltaLogForName(tableName)
      val snapshot = deltaLog.update()
      val add = liveAddFiles(snapshot).head
      val entry = DataEntry.fromAddFile(
        add, AMTWriteHelper.addedTrackingForDataEntry(), deltaLog.dataPath)
      val input = Seq(entry.wrap).toDS().toDF()
      val persisted = AMTContentStats.forWrite(input, snapshot.metadata, snapshot.protocol)

      def nullCount(name: String): Long = {
        val sub = col("content_stats").getField(contentStatsField(persisted, name))
        persisted.select(sub.getField("null_value_count")).as[Long].head()
      }
      // `s`: only the null parent (row 1) is counted, int and float alike.
      assert(nullCount("s_i") == 1, "int child: the null parent row must be counted")
      assert(nullCount("s_f") == 1, "float child: the null parent row must be counted, same as int")
      // `s2`: null inner (row 0) plus null parent (row 1) both counted, int and float alike.
      assert(nullCount("s2_i") == 2, "int child: null inner and null parent are both counted")
      assert(nullCount("s2_f") == 2, "float child: null inner and null parent are both counted")
      // `req`: a required field (NOT NULL up the whole chain) still keeps null_value_count, as 0.
      assert(nullCount("req_i") == 0, "required int field: null_value_count is kept, as 0")
      assert(nullCount("req_f") == 0, "required float field: null_value_count is kept, as 0")
    }
  }

  /**
   * The sample stats of [[getSampleStatsJson]] with the given file-level tightness flags; a flag
   * that is None is absent.
   */
  private def sampleStatsWithFlags(
      metadata: Metadata,
      tightBounds: Option[Boolean],
      tightStats: Option[Boolean]): String = {
    val node = JsonUtils.mapper.readTree(getSampleStatsJson(metadata, tightBounds = true))
      .asInstanceOf[ObjectNode]
    node.remove(TIGHT_BOUNDS)
    tightBounds.foreach(flag => node.put(TIGHT_BOUNDS, flag))
    tightStats.foreach(flag => node.put(TIGHT_STATS, flag))
    JsonUtils.mapper.writeValueAsString(node)
  }

  /** The value of the flag `name` in a Delta stats JSON, or None if absent. */
  private def flagOf(statsJson: String, name: String): Option[Boolean] =
    Option(JsonUtils.mapper.readTree(statsJson).get(name)).map(_.asBoolean)

  /** The persisted Iceberg `tight_stats` of the single entry in `persisted`, or None if null. */
  private def persistedTightStats(persisted: DataFrame): Option[Boolean] =
    persisted.select(col("tight_stats")).as[Option[Boolean]].head()

  test("AMT keeps the tightStats of a file and drops its tightBounds") {
    // Strings are never tight, whatever the flags say, so a string column must not affect them.
    val metadata = metadataWithColumnIds(
      new StructType().add("id", LongType).add("name", StringType).add("ts", TimestampType))
    for {
      tightBounds <- Seq(None, Some(true), Some(false))
      tightStats <- Seq(None, Some(true), Some(false))
    } {
      val stats = sampleStatsWithFlags(metadata, tightBounds, tightStats)
      val persisted = writeStats(stats, metadata, amtProtocol)
      assert(persistedTightStats(persisted) == tightStats, stats)
      val restored = readStats(persisted, metadata, amtProtocol)
      assert(flagOf(restored, TIGHT_STATS) == tightStats, restored)
      // An absent `tightBounds` means tight, which a file without `tightStats` can't claim once
      // its `tightBounds` is dropped.
      val expectedTightBounds = if (tightStats.isEmpty) Some(false) else None
      assert(flagOf(restored, TIGHT_BOUNDS) == expectedTightBounds, restored)
    }
  }

  test("an entry with Iceberg's tight_stats set reads back with that tightStats") {
    // An Iceberg writer may set `tight_stats` on an entry whose stats AMT did not write.
    val metadata = metadataWithColumnIds(new StructType().add("id", LongType))
    val persisted = writeStats(
      sampleStatsWithFlags(metadata, tightBounds = Some(true), tightStats = None),
      metadata, amtProtocol)
    BOOLEAN_DOMAIN.foreach { tightStats =>
      val restored =
        readStats(persisted.withColumn("tight_stats", lit(tightStats)), metadata, amtProtocol)
      assert(flagOf(restored, TIGHT_BOUNDS).isEmpty, restored)
      assert(flagOf(restored, TIGHT_STATS).contains(tightStats), restored)
    }
  }

  private val rowsPerClusteredFile = 2

  /** Session confs that cap an INSERT at `rowsPerClusteredFile` rows per file. */
  private def clusteredFileConfs: Seq[(String, String)] = Seq(
    "spark.sql.files.maxRecordsPerFile" -> rowsPerClusteredFile.toString,
    DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "false")

  /** A checkpoint trigger that inserts `numFiles` files, one row per `range` id. */
  private def insertFilesTrigger(
      numFiles: Int, columnExprs: Seq[String]): Option[AMTCheckpointTrigger] =
    Some(table => Right(
      s"INSERT INTO $table SELECT ${columnExprs.mkString(", ")} " +
        s"FROM range(0, ${numFiles * rowsPerClusteredFile}, 1, 1)"))

  /**
   * The `content_stats` logical column names of each manifest (root and live leaves) of the
   * checkpoint that holds data entries.
   */
  private def contentStatsColumnsOnDisk(context: AMTCheckpointScenarioContext): Seq[Seq[String]] = {
    val root = context.checkpoint.contentRoot.getAbsolutePath(context.provider.tableRoot)
    val manifests = (root +: context.provider.liveLeafManifestAbsolutePaths).map(_.toString)
    manifests.flatMap { manifest =>
      withManifestDataEntries(Seq(manifest)) { entries =>
        if (entries.isEmpty) None else Some(contentStatsLogicalNames(entries))
      }
    }
  }

  /**
   * Asserts that, for every live file, the stats of `columns` rebuilt from the AMT match the stats
   * in the commit log. With `boundsSurvive = false`, the min/max must be absent after the
   * checkpoint and only the null count must match. Each column must have a logged min/max in at
   * least one file, so the bound comparison is not vacuous.
   */
  private def assertColumnStatsSurviveCheckpoint(
      context: AMTCheckpointScenarioContext,
      columns: Seq[String],
      boundsSurvive: Boolean): Unit = {
    val snapshot = context.postCheckpointSnapshot
    def statsByPath(files: Seq[AddFile]): Map[String, JsonNode] =
      files.map(add => add.path -> JsonUtils.mapper.readTree(add.stats)).toMap
    // The commit JSON is the oracle: the snapshot rebuilds its AddFiles from the AMT.
    val logged = statsByPath(liveAddFilesFromLog(snapshot.deltaLog))
    val reconstructed = statsByPath(liveAddFiles(snapshot))
    assert(reconstructed.keySet == logged.keySet,
      s"${context.scenario.name}: live file paths changed across the checkpoint")
    assert(logged.nonEmpty, s"${context.scenario.name}: expected live files")

    def stat(stats: JsonNode, statName: String, physicalName: String): Option[JsonNode] =
      Option(stats.get(statName)).flatMap(values => Option(values.get(physicalName)))
    for {
      column <- columns
      physicalName = DeltaColumnMapping.getPhysicalName(snapshot.metadata.dataSchema(column))
      statName <- Seq("minValues", "maxValues")
    } {
      val hasLoggedBound = logged.values.exists(stat(_, statName, physicalName).isDefined)
      assert(hasLoggedBound,
        s"${context.scenario.name}: no file in the log records $statName for $column")
    }
    for {
      column <- columns
      physicalName = DeltaColumnMapping.getPhysicalName(snapshot.metadata.dataSchema(column))
      (path, loggedStats) <- logged
    } {
      val reconstructedStats = reconstructed(path)
      // Build the clue outside `assert`: on Scala 2.12 the macro fails to expand when its message
      // interpolates JsonNode values.
      val clue = s"${context.scenario.name}: column $column of $path\n" +
        s"  logged=$loggedStats\n  reconstructed=$reconstructedStats"
      val nullCountMatches = stat(reconstructedStats, "nullCount", physicalName) ==
        stat(loggedStats, "nullCount", physicalName)
      assert(nullCountMatches, clue)
      Seq("minValues", "maxValues").foreach { statName =>
        val loggedBound = stat(loggedStats, statName, physicalName)
        val boundMatches =
          stat(reconstructedStats, statName, physicalName) == loggedBound.filter(_ => boundsSurvive)
        assert(boundMatches, clue)
      }
    }
  }
  testAcrossAMTCheckpointScenarios(
      "partition stats survive inline and leaf checkpoint writes",
      "amt_content_stats_partition",
      sqlConfs = leafPackingConfs ++ clusteredFileConfs ++ Seq(
        DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true"),
      tableSchema = "id INT, p STRING",
      partitionColumns = Seq("p"),
      amtFeature = AdaptiveMetadataTableFeature)(
      inlineCheckpointTriggerActionsOrSQL = insertFilesTrigger(
        numFiles = leafPackedFiles,
        columnExprs = Seq("CAST(id AS INT)",
          "IF(id = 0, NULL, CONCAT('partition-', CAST(id AS STRING)))"))) { context =>
    val root = context.checkpoint.contentRoot.getAbsolutePath(context.provider.tableRoot)
    val manifests = (root +: context.provider.liveLeafManifestAbsolutePaths).map(_.toString)
    val field = context.postCheckpointSnapshot.metadata.schema("p")
    val statsName = s"p_${DeltaColumnMapping.getColumnId(field)}"
    val rows = manifests.flatMap { path =>
      withManifestDataEntries(Seq(path)) { entries =>
        entries.selectExpr("partition.p", "record_count",
          s"content_stats.$statsName.lower_bound", s"content_stats.$statsName.upper_bound",
          s"content_stats.$statsName.null_value_count").collect().toSeq
      }
    }
    assert(rows.nonEmpty)
    assert(rows.exists(_.isNullAt(0)), s"no row has a null partition value: $rows")
    assert(rows.exists(!_.isNullAt(0)), s"no row has a non-null partition value: $rows")
    rows.foreach { row =>
      assertPartitionBounds("p", row.get(0), row.get(2), row.get(3))
      assertPartitionNullCount("p", row.get(0), row.getLong(4), row.getLong(1))
    }
    if (context.scenario != AMTCheckpointScenario.InlineIncremental) {
      assert(context.provider.liveLeafManifestAbsolutePaths.nonEmpty)
    }
    // Guards Delta's writer, not AMTContentStats: add.stats come from Delta's stats schema.
    val physicalName = DeltaColumnMapping.getPhysicalName(field)
    liveAddFiles(context.postCheckpointSnapshot).foreach { add =>
      val json = JsonUtils.mapper.readTree(add.stats)
      Seq("minValues", "maxValues", "nullCount").foreach { stat =>
        assert(!json.has(stat) || !json.get(stat).has(physicalName),
          s"${add.path} add.stats.$stat has partition column $physicalName: ${add.stats}")
      }
    }
  }

  /**
   * The partition columns of the equivalence test below, as (name, SQL type, value for row `id`):
   * every partitionable type, with edge values (NaN, -0.0, the decimal precisions) of some.
   */
  private val equivalencePartitionColumns: Seq[(String, String, String)] = Seq(
    ("p_bool", "BOOLEAN", "CAST(id % 2 AS BOOLEAN)"),
    ("p_byte", "TINYINT", "CAST(id AS TINYINT)"),
    ("p_short", "SMALLINT", "CAST(id AS SMALLINT)"),
    ("p_int", "INT", "CAST(id AS INT)"),
    ("p_long", "BIGINT", "CAST(id AS BIGINT)"),
    ("p_float", "FLOAT", "CAST(id AS FLOAT)"),
    ("p_float_nan", "FLOAT", "CAST('NaN' AS FLOAT)"),
    ("p_float_negative_zero", "FLOAT", "CAST('-0.0' AS FLOAT)"),
    ("p_double", "DOUBLE", "CAST(id AS DOUBLE)"),
    ("p_double_nan", "DOUBLE", "CAST('NaN' AS DOUBLE)"),
    ("p_double_negative_zero", "DOUBLE", "CAST('-0.0' AS DOUBLE)"),
    ("p_decimal_9_2", "DECIMAL(9, 2)", "CAST('9999999.99' AS DECIMAL(9, 2))"),
    ("p_decimal_12_3", "DECIMAL(12, 3)", "CAST('999999999.999' AS DECIMAL(12, 3))"),
    ("p_decimal_38_10", "DECIMAL(38, 10)",
      "CAST('9999999999999999999999999999.9999999999' AS DECIMAL(38, 10))"),
    ("p_string", "STRING", "CONCAT('row-', CAST(id AS STRING))"),
    ("p_char", "CHAR(5)", "'xy'"),
    ("p_varchar", "VARCHAR(10)", "'xy'"),
    ("p_binary", "BINARY", "CAST(CONCAT('binary-', CAST(id AS STRING)) AS BINARY)"),
    ("p_date", "DATE", "DATE '2026-07-25' + CAST(id AS INT)"),
    ("p_ts", "TIMESTAMP",
      "TIMESTAMP '2026-07-25 01:02:03.123456' + MAKE_INTERVAL(0, 0, 0, CAST(id AS INT))"),
    ("p_ntz", "TIMESTAMP_NTZ",
      "CAST(TIMESTAMP_NTZ '2026-07-25 01:02:03.123456' + " +
        "MAKE_INTERVAL(0, 0, 0, CAST(id AS INT)) AS TIMESTAMP_NTZ)"))

  testAcrossAMTCheckpointScenarios(
      "content_stats-derived partition values match persisted tuples for every type",
      "amt_content_stats_partition_equivalence",
      sqlConfs = leafPackingConfs ++ Seq(
        DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true"),
      tableSchema = ("id INT" +: equivalencePartitionColumns.map { case (name, sqlType, _) =>
        s"$name $sqlType"
      }).mkString(", "),
      partitionColumns = equivalencePartitionColumns.map(_._1),
      amtFeature = AdaptiveMetadataTableFeature)(
      inlineCheckpointTriggerActionsOrSQL = insertFilesTrigger(
        numFiles = leafPackedFiles,
        columnExprs = "CAST(id AS INT)" +: equivalencePartitionColumns.map(_._3))) { context =>
    val snapshot = context.postCheckpointSnapshot
    val partitionSchema = snapshot.metadata.partitionSchema
    val manifestPaths =
      context.checkpoint.contentRoot.getAbsolutePath(context.provider.tableRoot).toString +:
        context.provider.liveLeafManifestAbsolutePaths.map(_.toString)
    withManifestDataEntries(manifestPaths) { entries =>
      // Without the persisted tuple, so a per-type fallback to it cannot pass.
      val derived = AMTPartitionValues.fromContentStats(
        entries.withColumn("partition", lit(null).cast(entries.schema("partition").dataType)),
        partitionSchema,
        snapshot.protocol)
      val storedByLocation = entries.select("location", "partition").collect()
        .map(row => row.getString(0) -> row.get(1).asInstanceOf[Row]).toMap
      val derivedByLocation = derived.select("location", "partition").collect()
        .map(row => row.getString(0) -> row.get(1).asInstanceOf[Row]).toMap
      assert(storedByLocation.keySet == derivedByLocation.keySet)
      partitionSchema.fields.zipWithIndex.foreach { case (field, index) =>
        val derivedType = derived.schema("partition").dataType.asInstanceOf[StructType](field.name)
          .dataType
        assert(derivedType == field.dataType,
          s"${context.scenario.name}: ${field.name} changed type to $derivedType")
        storedByLocation.foreach { case (location, stored) =>
          val expected = stored.get(index)
          val actual = derivedByLocation(location).get(index)
          assert(Objects.deepEquals(expected, actual),
            s"${context.scenario.name}: ${field.name} at $location expected $expected, got $actual")
        }
      }
    }
  }

  testAcrossAMTCheckpointScenarios(
      "liquid clustering columns keep their stats across an AMT checkpoint",
      "amt_content_stats_liquid",
      sqlConfs = leafPackingConfs ++ clusteredFileConfs,
      tableSchema = "id INT, c_long LONG, c_str STRING, c_date DATE, value STRING")(
      setup = table => sql(s"ALTER TABLE $table CLUSTER BY (c_long, c_str, c_date)"),
      inlineCheckpointTriggerActionsOrSQL = insertFilesTrigger(
        numFiles = leafPackedFiles,
        columnExprs = Seq(
          "CAST(id AS INT)",
          "CAST(id AS LONG)",
          // Every other file holds only NULLs, so it has a null count and no bounds. The files
          // between them hold no NULLs.
          "IF(id % 4 < 2, NULL, CONCAT('row', LPAD(CAST(id AS STRING), 3, '0')))",
          "DATE '2026-07-25' + CAST(id AS INT)",
          "CAST(id AS STRING)"))) { context =>
    if (context.scenario == AMTCheckpointScenario.DeferredFull) {
      assert(context.provider.liveLeafManifestAbsolutePaths.nonEmpty,
        "the full rewrite must put entries in leaves, so the leaf read path is covered")
    }
    val columnsOnDisk = contentStatsColumnsOnDisk(context)
    assert(columnsOnDisk.nonEmpty, "expected a manifest with data entries")
    columnsOnDisk.foreach { names =>
      assert(names == Seq("id", "c_long", "c_str", "c_date", "value"),
        s"${context.scenario.name}: unexpected content_stats columns $names")
    }
    assertColumnStatsSurviveCheckpoint(
      context, Seq("c_long", "c_str", "c_date"), boundsSurvive = true)
  }

  testAcrossAMTCheckpointScenarios(
      "a TIMESTAMP clustering column keeps only its null count across an AMT checkpoint",
      "amt_content_stats_liquid_ts",
      sqlConfs = clusteredFileConfs,
      tableSchema = "id INT, c_ts TIMESTAMP")(
      setup = table => sql(s"ALTER TABLE $table CLUSTER BY (c_ts)"),
      inlineCheckpointTriggerActionsOrSQL = insertFilesTrigger(
        numFiles = 3,
        columnExprs = Seq(
          "CAST(id AS INT)",
          // Some files hold one NULL, so the null count is not always 0.
          "IF(id % 4 = 0, NULL, " +
            "TIMESTAMP '2026-07-25 01:02:03.456' + MAKE_INTERVAL(0, 0, 0, CAST(id AS INT)))"))) {
      context =>
    val columnsOnDisk = contentStatsColumnsOnDisk(context)
    assert(columnsOnDisk.nonEmpty, "expected a manifest with data entries")
    columnsOnDisk.foreach { names =>
      assert(names == Seq("id", "c_ts"),
        s"${context.scenario.name}: unexpected content_stats columns $names")
    }
    // AMT stores no timestamp bounds (see `isSupportedBoundType`), so the clustering column loses
    // its min/max on read.
    assertColumnStatsSurviveCheckpoint(context, Seq("c_ts"), boundsSurvive = false)
  }

  testAcrossAMTCheckpointScenarios(
      "content_stats follows a dataSkippingStatsColumns allowlist that names the clustering column",
      "amt_content_stats_liquid_allowlist",
      sqlConfs = clusteredFileConfs,
      tableSchema = "id INT, c_a LONG, c_b LONG")(
      setup = table => {
        sql(s"ALTER TABLE $table SET TBLPROPERTIES " +
          s"('${DeltaConfigs.DATA_SKIPPING_STATS_COLUMNS.key}' = 'c_b')")
        sql(s"ALTER TABLE $table CLUSTER BY (c_b)")
      },
      inlineCheckpointTriggerActionsOrSQL = insertFilesTrigger(
        numFiles = 3,
        columnExprs = Seq("CAST(id AS INT)", "CAST(id AS LONG)", "CAST(-id AS LONG)"))) {
      context =>
    val columnsOnDisk = contentStatsColumnsOnDisk(context)
    assert(columnsOnDisk.nonEmpty, "expected a manifest with data entries")
    columnsOnDisk.foreach { names =>
      assert(names == Seq("c_b"),
        s"${context.scenario.name}: only the allowlisted clustering column gets content_stats; " +
          s"got $names")
    }
    assertColumnStatsSurviveCheckpoint(context, Seq("c_b"), boundsSurvive = true)
  }

  test("an entry of a preview AMT table reads back with its tight_stats as tightBounds") {
    // Preview tables keep `tightBounds`, and their manifests hold `tight_stats = false`.
    val metadata = metadataWithColumnIds(new StructType().add("id", LongType))
    val persisted = writeStats(
      sampleStatsWithFlags(metadata, tightBounds = Some(false), tightStats = None),
      metadata, previewAMTProtocol)
    Seq(Some(true) -> true, Some(false) -> false, None -> false).foreach {
      case (tightStats, expected) =>
        val flag = tightStats.map(lit).getOrElse(lit(null).cast(BooleanType))
        val restored = readStats(
          persisted.withColumn("tight_stats", flag), metadata, previewAMTProtocol)
        assert(flagOf(restored, TIGHT_BOUNDS).contains(expected), restored)
        assert(flagOf(restored, TIGHT_STATS).isEmpty, restored)
    }
  }

  // Session confs that make the DECIMAL trigger INSERT write one single-row file per row.
  private val oneRowPerFileConfs: Seq[(String, String)] = Seq(
    "spark.sql.files.maxRecordsPerFile" -> "1",
    DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "false")

  /** The files of the DECIMAL(38,18) tests: one leaf-packed file per value. */
  private val decimalFileCount: Int = leafPackedFiles

  /**
   * The digits every DECIMAL(38,18) value of these tests shares: 20 integer digits, the decimal
   * point and the first 16 fraction digits. The last two fraction digits hold a row's id, so the
   * values differ from each other by 1e-18. A double's ulp at this magnitude is 2048, so the
   * values are indistinguishable as doubles: a bound that goes through a double loses exactly the
   * distinctions the test below asserts on.
   */
  private val decimalDigits: String = "12345678901234567890.1234567890123456"

  private def decimalValue(id: Int): java.math.BigDecimal =
    new java.math.BigDecimal(decimalDigits + "%02d".format(id))

  /** Parses JSON floats as BigDecimal, so stats bounds compare at their exact value. */
  private val exactStatsJson: ObjectMapper = {
    val mapper = new ObjectMapper()
    mapper.configure(DeserializationFeature.USE_BIG_DECIMAL_FOR_FLOATS, true)
    mapper
  }

  /** The `statName` bound of `physicalName` in a Delta stats JSON, at its exact value. */
  private def decimalBound(
      stats: String,
      statName: String,
      physicalName: String): Option[java.math.BigDecimal] =
    Option(exactStatsJson.readTree(stats).get(statName))
      .flatMap(values => Option(values.get(physicalName)))
      .map(_.decimalValue())

  testAcrossAMTCheckpointScenarios(
      "data skipping and MIN and MAX serve the exact bounds of a " +
        "DECIMAL(38,18) column",
      "amt_v2_decimal_bounds",
      sqlConfs = leafPackingConfs ++ oneRowPerFileConfs ++ Seq(
        DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false",
        DeltaSQLConf.DELTA_STATS_SKIPPING.key -> "true",
        DeltaSQLConf.TIGHT_BOUND_COLUMN_ON_FILE_INIT_DISABLED.key -> "false"),
      tableSchema = "id INT, d DECIMAL(38,18)",
      amtFeature = AdaptiveMetadataTableFeature)(
      inlineCheckpointTriggerActionsOrSQL = Some(table => Right(
        s"INSERT INTO $table SELECT CAST(id AS INT), " +
          s"CAST(CONCAT('$decimalDigits', LPAD(CAST(id AS STRING), 2, '0')) AS DECIMAL(38,18)) " +
          s"FROM range(0, $decimalFileCount, 1, 1)"))) { context =>
    if (context.scenario == AMTCheckpointScenario.DeferredFull) {
      assert(context.provider.liveLeafManifestAbsolutePaths.nonEmpty,
        "the full rewrite must put entries in leaves, so the leaf read path is covered")
    }

    val values = (0 until decimalFileCount).map(decimalValue)
    assert(values.map(_.toPlainString).distinct.size == decimalFileCount)
    assert(values.map(_.doubleValue).distinct.size == 1)

    // The commit JSON is the oracle: Delta wrote each file's exact value into its stats.
    val deltaLog = context.postCheckpointSnapshot.deltaLog
    val physicalD = DeltaColumnMapping.getPhysicalName(
      context.postCheckpointSnapshot.metadata.dataSchema("d"))
    val logged = liveAddFilesFromLog(deltaLog)
    assert(logged.size == decimalFileCount)
    logged.foreach { add =>
      val min = decimalBound(add.stats, "minValues", physicalD)
      val max = decimalBound(add.stats, "maxValues", physicalD)
      val singleValue = min.zip(max).exists { case (lo, hi) => lo.compareTo(hi) == 0 }
      val clue = s"each file holds one row, so its min and max are one value: ${add.stats}"
      assert(singleValue, clue)
    }
    values.foreach { value =>
      val loggedExactly = logged.exists { add =>
        decimalBound(add.stats, "minValues", physicalD).exists(_.compareTo(value) == 0)
      }
      assert(loggedExactly, s"the commit JSON must carry $value exactly")
    }

    // A cold-loaded snapshot rebuilds its AddFiles from the tree; the decimal bounds it serves
    // must be the commit JSON's exact values.
    DeltaLog.clearCache()
    val snapshot = deltaLogForName(context.tableName).update()
    assert(amtProvider(snapshot).isDefined)
    val treeStatsByPath = liveAddFiles(snapshot).map(add => add.path -> add.stats).toMap
    assert(treeStatsByPath.keySet == logged.map(_.path).toSet)
    logged.foreach { add =>
      Seq("minValues", "maxValues").foreach { statName =>
        val loggedBound = decimalBound(add.stats, statName, physicalD)
        val treeBound = decimalBound(treeStatsByPath(add.path), statName, physicalD)
        val matches =
          loggedBound.zip(treeBound).exists { case (loggedValue, treeValue) =>
            loggedValue.compareTo(treeValue) == 0
          }
        val clue = s"${context.scenario.name}: $statName of ${add.path}\n" +
          s"  logged=$loggedBound\n  tree=$treeBound"
        assert(matches, clue)
      }
    }

    // An equality predicate on a value that lies in exactly one file: every other file's exact
    // bounds exclude it, but as doubles all files' bounds are one value.
    val lookupId = decimalFileCount / 2
    val predicate = "d = " + decimalValue(lookupId).toPlainString
    val matchingPath = logged
      .find(add => decimalBound(add.stats, "minValues", physicalD)
        .exists(_.compareTo(decimalValue(lookupId)) == 0))
      .map(_.path)
      .getOrElse(fail(s"no file carries the value of id $lookupId"))


    DeltaLog.clearCache()
    assert(getFilesRead(spark, deltaLogForName(context.tableName), predicate,
      checkEmptyUnusedFilters = false).map(_.path).toSet == Set(matchingPath))

    // A scan with skipping returns the row a scan with skipping disabled returns.
    checkAnswer(
      sql(s"SELECT id FROM ${context.tableName} WHERE $predicate"), Row(lookupId))
    withConf(DeltaSQLConf.DELTA_STATS_SKIPPING.key -> "false") {
      checkAnswer(
        sql(s"SELECT id FROM ${context.tableName} WHERE $predicate"), Row(lookupId))
    }

    val minMax = "SELECT MIN(d), MAX(d) FROM " + context.tableName
    val expectedMinMax = Row(decimalValue(0), decimalValue(decimalFileCount - 1))
    withConf(DeltaSQLConf.DELTA_OPTIMIZE_METADATA_QUERY_ENABLED.key -> "false") {
      checkAnswer(sql(minMax), expectedMinMax)
    }
  }

}
