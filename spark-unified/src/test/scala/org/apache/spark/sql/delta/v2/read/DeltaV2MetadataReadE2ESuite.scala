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

package org.apache.spark.sql.delta.v2.read

import java.net.URI
import java.sql.Timestamp

import org.apache.spark.sql.delta.DeltaLog

import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.execution.QueryExecution
import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType

private[read] trait DeltaV2MetadataReadE2ETests {
  self: DeltaV2ScanE2ETestUtils =>

  private val baseMetadataFieldNames =
    FileFormat.BASE_METADATA_FIELDS.map(_.name)

  private def withMetadataTable(
      table: String,
      rowTrackingEnabled: Boolean)(body: String => Unit): Unit = {
    withTable(table) {
      withV1Mode {
        sql(
          s"CREATE TABLE $table (id LONG, name STRING) USING $tableProvider " +
            s"TBLPROPERTIES ('delta.enableRowTracking' = '$rowTrackingEnabled')")
        withSQLConf("spark.sql.leafNodeDefaultParallelism" -> "1") {
          sql(s"INSERT INTO $table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
        }
      }
      val tableLocation = withV1Mode {
        sql(s"DESCRIBE DETAIL $table").select("location").head().getString(0)
      }
      body(tableLocation)
    }
  }

  private def assertFileBelongsToTable(filePath: String, tableLocation: String): Unit = {
    val normalizedFileUri = new URI(filePath).normalize()
    val normalizedTableUri = new URI(tableLocation).normalize()
    assert(
      Option(normalizedFileUri.getScheme) == Option(normalizedTableUri.getScheme),
      s"expected file URI scheme to match table location $tableLocation, got $filePath")
    assert(
      Option(normalizedFileUri.getAuthority) == Option(normalizedTableUri.getAuthority),
      s"expected file URI authority to match table location $tableLocation, got $filePath")
    val normalizedTablePath = normalizedTableUri.getPath.stripSuffix("/")
    assert(
      normalizedFileUri.getPath.startsWith(s"$normalizedTablePath/"),
      s"expected file path under table location $tableLocation, got $filePath")
  }

  private def assertMetadataValueShape(
      fieldName: String,
      value: Any,
      tableLocation: String): Unit = {
    assert(value != null, s"expected _metadata.$fieldName to be populated")
    fieldName match {
      case "file_path" =>
        val filePath = value.asInstanceOf[String]
        assert(filePath.startsWith("file:"), s"expected file URI, got $filePath")
        assert(filePath.endsWith(".parquet"), s"expected Parquet path, got $filePath")
        assertFileBelongsToTable(filePath, tableLocation)
      case "file_name" =>
        val fileName = value.asInstanceOf[String]
        assert(fileName.endsWith(".parquet"), s"expected Parquet file name, got $fileName")
        assert(!fileName.contains("/"), s"expected a leaf file name, got $fileName")
      case "file_size" =>
        assert(value.asInstanceOf[Long] > 0L, s"expected positive file size, got $value")
      case "file_block_start" =>
        assert(value.asInstanceOf[Long] >= 0L, s"expected non-negative block start, got $value")
      case "file_block_length" =>
        assert(value.asInstanceOf[Long] > 0L, s"expected positive block length, got $value")
      case "file_modification_time" =>
        val modificationTime = value.asInstanceOf[Timestamp]
        assert(
          modificationTime.getTime > 0L,
          s"expected positive file modification epoch, got $modificationTime")
    }
  }

  private def assertSingleFileMetadataRows(
      df: DataFrame,
      valueOrdinal: Int,
      fieldName: String,
      tableLocation: String): Unit = {
    val rows = df.collect().toSeq
    assert(rows.length == 3, s"expected three rows, got ${rows.length}")
    rows.foreach { row =>
      assertMetadataValueShape(fieldName, row.get(valueOrdinal), tableLocation)
    }
    val values = rows.map(_.get(valueOrdinal))
    assert(
      values.distinct.size == 1,
      s"expected one source file for _metadata.$fieldName, got ${values.distinct}")
  }

  private def assertMetadataStruct(metadata: Row, tableLocation: String): Unit = {
    assert(metadata != null, "expected _metadata to be populated")
    baseMetadataFieldNames.zipWithIndex.foreach { case (fieldName, ordinal) =>
      assertMetadataValueShape(fieldName, metadata.get(ordinal), tableLocation)
    }
  }

  Seq(true, false).foreach { rowTrackingEnabled =>
    test(s"file_path is available when row tracking is $rowTrackingEnabled") {
      val table = s"v2_scan_e2e_metadata_path_$rowTrackingEnabled"
      withMetadataTable(table, rowTrackingEnabled) { tableLocation =>
        val df =
          sql(s"SELECT id, _metadata.file_path FROM $table ORDER BY id")
        assert(df.schema.fieldNames.toSeq == Seq("id", "file_path"))
        assert(df.collect().map(_.getLong(0)).toSeq == Seq(1L, 2L, 3L))
        assertSingleFileMetadataRows(
          df,
          valueOrdinal = 1,
          fieldName = "file_path",
          tableLocation = tableLocation)
        assertExpectedScan(df, s"file_path read with row tracking $rowTrackingEnabled")
      }
    }
  }

  baseMetadataFieldNames.foreach { fieldName =>
    test(s"base metadata field $fieldName has the expected shape") {
      val table = s"v2_scan_e2e_metadata_${fieldName}_field"
      withMetadataTable(table, rowTrackingEnabled = false) { tableLocation =>
        val query =
          s"SELECT id, _metadata.$fieldName AS metadata_value FROM $table ORDER BY id"
        val df = sql(query)
        assert(df.schema.fieldNames.toSeq == Seq("id", "metadata_value"))
        assertSingleFileMetadataRows(
          df,
          valueOrdinal = 1,
          fieldName = fieldName,
          tableLocation = tableLocation)
        if (fieldName == "file_modification_time") {
          val v1Rows = withV1Mode {
            sql(query).collect().toSeq
          }
          checkAnswer(df, v1Rows)
        }
        assertExpectedScan(df, s"$fieldName metadata read")
      }
    }
  }

  test("the whole metadata struct contains every base field") {
    val table = "v2_scan_e2e_metadata_whole"
    withMetadataTable(table, rowTrackingEnabled = false) { tableLocation =>
      val df = sql(s"SELECT _metadata FROM $table")
      assert(df.schema.fieldNames.toSeq == Seq("_metadata"))
      val metadataType = df.schema("_metadata").dataType.asInstanceOf[StructType]
      assert(metadataType.fieldNames.toSeq == baseMetadataFieldNames)
      val rows = df.collect().toSeq
      assert(rows.length == 3, s"expected three rows, got ${rows.length}")
      rows.foreach(row => assertMetadataStruct(row.getStruct(0), tableLocation))
      assertExpectedScan(df, "whole metadata struct read")
    }
  }

  test("metadata alongside star preserves metadata and data columns") {
    val table = "v2_scan_e2e_metadata_star"
    withMetadataTable(table, rowTrackingEnabled = false) { tableLocation =>
      val df = sql(s"SELECT _metadata, * FROM $table ORDER BY id")
      assert(df.schema.fieldNames.toSeq == Seq("_metadata", "id", "name"))
      val rows = df.collect().toSeq
      assert(rows.map(_.getLong(1)) == Seq(1L, 2L, 3L))
      assert(rows.map(_.getString(2)) == Seq("Alice", "Bob", "Charlie"))
      rows.foreach(row => assertMetadataStruct(row.getStruct(0), tableLocation))
      assertExpectedScan(df, "metadata alongside star read")
    }
  }

  Seq(
    ("string", "STRING", "'%s'", 1, "none"),
    ("struct", "STRUCT<file_path: STRING>", "named_struct('file_path', '%s')", 1, "none"),
    ("multiple", "STRING", "'%s'", 2, "none"),
    ("name-mapped", "STRING", "'%s'", 1, "name"),
    ("id-mapped", "STRING", "'%s'", 1, "id")
  ).foreach { case (label, dataType, userValueTemplate, collisionCount, columnMappingMode) =>
    test(s"renamed metadata preserves user columns on a $label name collision") {
      val table = s"v2_scan_e2e_metadata_collision_${label.replace('-', '_')}"
      val userColumns = Seq("_metadata", "__metadata").take(collisionCount)
      val definitions = userColumns.map(name => s"$name $dataType").mkString(", ")
      val values = userColumns.map(name => userValueTemplate.format(s"user-$name")).mkString(", ")
      val metadataName = "_" * collisionCount + "_metadata"
      val rowTrackingEnabled = true
      val metadataProjection = Seq("file_path", "row_id", "row_commit_version")
        .map(field => s"$metadataName.$field")
        .mkString(", ")
      withTable(table) {
        withV1Mode {
          sql(s"CREATE TABLE $table (id LONG, $definitions) USING $tableProvider " +
            s"TBLPROPERTIES ('delta.enableRowTracking' = '$rowTrackingEnabled', " +
            s"'delta.columnMapping.mode' = '$columnMappingMode')")
          sql(s"INSERT INTO $table VALUES (1, $values), (2, $values)")
        }
        val metadataQuery = s"SELECT id, $metadataProjection FROM $table"
        val query = s"SELECT id, ${userColumns.mkString(", ")}, $metadataProjection FROM $table"
        val (expected, expectedMetadata, expectedData) = withV1Mode {
          (sql(query).collect().toSeq,
            sql(metadataQuery).collect().toSeq,
            sql(s"SELECT * FROM $table").collect().toSeq)
        }
        DeltaLog.clearCache()
        Seq(true, false).foreach { nestedPruning =>
          withConf(SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> nestedPruning.toString) {
            val metadataOnly = sql(metadataQuery)
            checkAnswer(metadataOnly, expectedMetadata)
            assertExpectedScan(metadataOnly, s"$label renamed metadata read")
            val df = sql(query)
            checkAnswer(df, expected)
            assertExpectedScan(df, s"$label user and generated metadata read")
            val dataOnly = sql(s"SELECT * FROM $table")
            assert(dataOnly.schema.fieldNames.toSeq == Seq("id") ++ userColumns)
            checkAnswer(dataOnly, expectedData)
            assertExpectedScan(dataOnly, s"$label user metadata columns")
          }
        }
      }
    }
  }

  /**
   * Creates a row-tracking table with column mapping, inserts three rows into a single file and
   * then updates one of them. Deletion vectors are disabled so the UPDATE rewrites the file and
   * physically materializes the row id and row commit version columns for every surviving row.
   * The body gets the row ids by `id` captured before the UPDATE and the commit version of the
   * UPDATE.
   */
  private def withUpdatedRowTrackingTable(
      table: String,
      columnMappingMode: String)(body: (Map[Long, Long], Long) => Unit): Unit = {
    withTable(table) {
      withV1Mode {
        sql(s"CREATE TABLE $table (id LONG, name STRING) USING $tableProvider " +
          s"TBLPROPERTIES ('delta.enableRowTracking' = 'true', " +
          s"'delta.enableDeletionVectors' = 'false', " +
          s"'delta.columnMapping.mode' = '$columnMappingMode')")
        withSQLConf("spark.sql.leafNodeDefaultParallelism" -> "1") {
          sql(s"INSERT INTO $table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')")
        }
      }
      val rowIdsBeforeUpdate = withV1Mode {
        sql(s"SELECT id, _metadata.row_id FROM $table").collect()
          .map(row => row.getLong(0) -> row.getLong(1)).toMap
      }
      val updateVersion = withV1Mode {
        sql(s"UPDATE $table SET name = 'Updated' WHERE id = 1")
        sql(s"DESCRIBE HISTORY $table LIMIT 1").select("version").head().getLong(0)
      }
      DeltaLog.clearCache()
      body(rowIdsBeforeUpdate, updateVersion)
    }
  }

  // After an UPDATE the row id and row commit version are stored in the Parquet files instead of
  // being derived from baseRowId / the default commit version. That exercises the materialized
  // helper columns, which column mapping has to read by their physical names.
  Seq("name", "id").foreach { columnMappingMode =>
    test(s"row tracking fields after UPDATE match V1 with column mapping mode $columnMappingMode") {
      val table = s"v2_scan_e2e_metadata_update_$columnMappingMode"
      withUpdatedRowTrackingTable(table, columnMappingMode) { (rowIdsBeforeUpdate, updateVersion) =>
        val query =
          s"SELECT id, name, _metadata.row_id, _metadata.row_commit_version FROM $table"
        val expected = withV1Mode(sql(query).collect().toSeq)
        DeltaLog.clearCache()

        val df = sql(query)
        checkAnswer(df, expected)
        assertExpectedScan(df, s"row tracking after UPDATE with $columnMappingMode mapping")

        // The values must also be right, not just equal to V1: row ids survive the UPDATE, only
        // the updated row gets the new commit version and the others keep the old one.
        val rows = df.collect().map(row => row.getLong(0) -> row).toMap
        assert(rows.keySet == Set(1L, 2L, 3L))
        rows.foreach { case (id, row) =>
          assert(row.getLong(2) == rowIdsBeforeUpdate(id), s"row_id changed for id $id: $row")
          val expectedVersion = if (id == 1L) updateVersion else updateVersion - 1
          assert(row.getLong(3) == expectedVersion, s"unexpected row_commit_version: $row")
        }
        assert(rows(1L).getString(1) == "Updated")
      }
    }

    // V1 streaming does not expose `_metadata.row_id` (see DeltaV2SourceRowTrackingSuite), so there
    // is nothing to compare against. The expected values are spelled out instead.
    test(s"streaming row tracking fields after UPDATE with column mapping mode " +
        s"$columnMappingMode") {
      val table = s"v2_scan_e2e_metadata_stream_$columnMappingMode"
      withUpdatedRowTrackingTable(table, columnMappingMode) { (rowIdsBeforeUpdate, updateVersion) =>
        // Start at the UPDATE commit so the stream reads the rewritten file, whose row tracking
        // columns are materialized. ignoreChanges lets a stream consume a commit with removes.
        val queryName = s"v2_scan_e2e_metadata_stream_${columnMappingMode}_sink"
        var result: (Seq[Row], QueryExecution) = null
        withTempView(queryName) {
          val stream = spark.readStream
            .option("startingVersion", updateVersion.toString)
            .option("ignoreChanges", "true")
            .table(table)
            .selectExpr("id", "name", "_metadata.row_id", "_metadata.row_commit_version")
          result = runStreamToCompletion(stream, queryName)
        }
        val (rows, execution) = result

        // Row ids survive the UPDATE; only the updated row gets the new commit version.
        val expected = Seq(
          Row(1L, "Updated", rowIdsBeforeUpdate(1L), updateVersion),
          Row(2L, "Bob", rowIdsBeforeUpdate(2L), updateVersion - 1),
          Row(3L, "Charlie", rowIdsBeforeUpdate(3L), updateVersion - 1))
        assert(
          rows.sortBy(_.getLong(0)) == expected,
          s"unexpected streaming rows: $rows, expected $expected")
        assertExpectedStreamingScan(
          execution,
          s"streaming row tracking after UPDATE with $columnMappingMode mapping")
      }
    }
  }
}

/** Covers file metadata and metadata-column name collisions across Delta V2 scan paths.
 */
class DeltaV2MetadataReadE2ESuite
  extends DeltaV2ScanE2ETestUtils
  with DeltaV2MetadataReadE2ETests
{
}
