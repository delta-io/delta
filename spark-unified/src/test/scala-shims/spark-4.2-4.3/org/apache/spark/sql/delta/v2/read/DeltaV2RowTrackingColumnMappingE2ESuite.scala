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

package org.apache.spark.sql.delta.v2.read

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.sources.DeltaSQLConf

import org.apache.spark.sql.Row
import org.apache.spark.sql.execution.QueryExecution

/**
 * Covers the streaming and `CHANGES` (read-time CDF) read paths on column-mapped, row-tracked
 * tables. Both read `_metadata.row_id` / `_metadata.row_commit_version` through the V2 scan.
 *
 * These tests live in the Spark 4.2+ shim directory on purpose:
 *  - `CHANGES` only exists from Spark 4.2.
 *  - Before Spark 4.2 a micro-batch scan is built with `newScanBuilder(options).build()` and is
 *    never given the required schema, so a connector-defined `_metadata` column cannot be
 *    projected in a streaming read.
 */
class DeltaV2RowTrackingColumnMappingE2ESuite extends DeltaV2ScanE2ETestUtils {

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
          sql(s"INSERT INTO $table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')") // v1
        }
      }
      val rowIdsBeforeUpdate = withV1Mode {
        sql(s"SELECT id, _metadata.row_id FROM $table").collect()
          .map(row => row.getLong(0) -> row.getLong(1)).toMap
      }
      val updateVersion = withV1Mode {
        sql(s"UPDATE $table SET name = 'Updated' WHERE id = 1") // v2 rewrites the whole file
        sql(s"DESCRIBE HISTORY $table LIMIT 1").select("version").head().getLong(0)
      }
      DeltaLog.clearCache()
      body(rowIdsBeforeUpdate, updateVersion)
    }
  }

  Seq("name", "id").foreach { columnMappingMode =>
    test(s"CHANGES after UPDATE reads row tracking fields with column mapping mode " +
        s"$columnMappingMode") {
      val table = s"v2_scan_e2e_changes_row_tracking_$columnMappingMode"
      withUpdatedRowTrackingTable(table, columnMappingMode) { (_, _) =>
        withSQLConf(DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED.key -> "true") {
          // The UPDATE rewrote all three rows, but only id = 1 changed. Spark drops the carry-over
          // rows (ids 2 and 3) because their materialized row_commit_version is unchanged, which
          // leaves the delete and insert of id = 1. Updates are not computed by default.
          val df = sql(
            s"SELECT id, name, _change_type, _commit_version " +
              s"FROM $table CHANGES FROM VERSION 2 TO VERSION 2")
          checkAnswer(
            df,
            Seq(
              Row(1L, "Alice", "delete", 2L),
              Row(1L, "Updated", "insert", 2L)))
        }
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
