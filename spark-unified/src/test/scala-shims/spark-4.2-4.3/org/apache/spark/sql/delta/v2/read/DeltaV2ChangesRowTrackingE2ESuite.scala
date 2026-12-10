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

/**
 * Covers the `CHANGES` (read-time CDF) read path on column-mapped, row-tracked tables.
 *
 * Spark's batch changelog post-processing reads `_metadata.row_id` and
 * `_metadata.row_commit_version` from the V2 scan to remove carry-over rows and to detect updates,
 * so those helper columns must be readable when column mapping is enabled.
 */
class DeltaV2ChangesRowTrackingE2ESuite extends DeltaV2ScanE2ETestUtils {

  Seq("name", "id").foreach { columnMappingMode =>
    test(s"CHANGES after UPDATE reads row tracking fields with column mapping mode " +
        s"$columnMappingMode") {
      val table = s"v2_scan_e2e_changes_row_tracking_$columnMappingMode"
      withTable(table) {
        withV1Mode {
          sql(s"CREATE TABLE $table (id LONG, name STRING) USING $tableProvider " +
            s"TBLPROPERTIES ('delta.enableRowTracking' = 'true', " +
            s"'delta.enableDeletionVectors' = 'false', " +
            s"'delta.columnMapping.mode' = '$columnMappingMode')")
          withSQLConf("spark.sql.leafNodeDefaultParallelism" -> "1") {
            sql(s"INSERT INTO $table VALUES (1, 'Alice'), (2, 'Bob'), (3, 'Charlie')") // v1
          }
          sql(s"UPDATE $table SET name = 'Updated' WHERE id = 1") // v2 rewrites the whole file
        }
        DeltaLog.clearCache()

        withSQLConf(DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED.key -> "true") {
          // The UPDATE rewrote all three rows, but only id = 1 changed. Spark drops the carry-over
          // rows (ids 2 and 3) because their materialized row_commit_version is unchanged, and
          // pairs the delete and insert of id = 1 into an update through the shared row_id.
          val df = sql(
            s"SELECT id, name, _change_type, _commit_version " +
              s"FROM $table CHANGES FROM VERSION 2 TO VERSION 2")
          checkAnswer(
            df,
            Seq(
              Row(1L, "Alice", "update_preimage", 2L),
              Row(1L, "Updated", "update_postimage", 2L)))
        }
      }
    }
  }
}
