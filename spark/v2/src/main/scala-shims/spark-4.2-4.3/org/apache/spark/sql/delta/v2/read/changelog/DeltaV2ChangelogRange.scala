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

package org.apache.spark.sql.delta.v2.read.changelog

import org.apache.spark.sql.delta.DeltaErrors
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table

import org.apache.spark.sql.connector.catalog.ChangelogRange
import org.apache.spark.sql.connector.catalog.ChangelogRange.{TimestampRange, UnboundedRange, VersionRange}

/**
 * Resolves the [[ChangelogRange]] of a changelog read to inclusive commit versions.
 *
 * <p>Versions and timestamps are resolved through the table's table manager with the table's own
 * query context, so catalog integration does not reach the table manager itself. The plain
 * context is current for the read: a changelog read is a one-shot batch read of a table that
 * `TableCatalog.loadChangelog` has just loaded.
 */
private[delta] object DeltaV2ChangelogRange {

  /**
   * Resolves `range` against the commit history of `table`.
   *
   * <p>Returned bounds have inclusivity already applied (exclusive start adds 1, exclusive end
   * subtracts 1) and are validated. `UnboundedRange` is rejected on batch reads.
   *
   * @return the inclusive `(startVersion, endVersion)` of the read
   */
  def resolve(table: DeltaV2Table, range: ChangelogRange): (Long, Long) = {
    val tableManager = table.getTableManager
    val queryContext = table.getQueryContext
    val latestVersion = tableManager.loadLatestSnapshot(queryContext).version
    range match {
      case vr: VersionRange =>
        val rawStart = vr.startingVersion().toLong
        val rawEnd: Long =
          if (vr.endingVersion().isPresent) vr.endingVersion().get.toLong else latestVersion
        adjustBounds(
          rawStart,
          rawEnd,
          vr.startingBoundInclusive(),
          vr.endingBoundInclusive(),
          latestVersion)
      case tr: TimestampRange =>
        // TimestampRange carries Catalyst micros. The kernel API takes millis.
        val rawStart = tableManager
          .getActiveCommitAtTime(
            tr.startingTimestamp / 1000,
            /* canReturnLastCommit */ false,
            /* mustBeRecreatable */ true,
            /* canReturnEarliestCommit */ false,
            queryContext)
          .getVersion
        val rawEnd: Long = if (tr.endingTimestamp.isPresent) {
          tableManager
            .getActiveCommitAtTime(
              tr.endingTimestamp.get / 1000,
              /* canReturnLastCommit */ true,
              /* mustBeRecreatable */ true,
              /* canReturnEarliestCommit */ false,
              queryContext)
            .getVersion
        } else {
          latestVersion
        }
        adjustBounds(
          rawStart,
          rawEnd,
          tr.startingBoundInclusive(),
          tr.endingBoundInclusive(),
          latestVersion)
      case _: UnboundedRange =>
        DeltaErrors.throwChangelogUnboundedRange()
    }
  }

  /**
   * Apply per-bound inclusivity (`+1` / `-1`) and verify the resulting range is non-empty and
   * within the table's commit history.
   */
  private def adjustBounds(
      start: Long,
      end: Long,
      startInclusive: Boolean,
      endInclusive: Boolean,
      latest: Long): (Long, Long) = {
    val adjustedStart = if (startInclusive) start else start + 1
    val adjustedEnd = if (endInclusive) end else end - 1
    if (adjustedStart > adjustedEnd) {
      throw DeltaErrors.endBeforeStartVersionInCDC(adjustedStart, adjustedEnd)
    }
    if (adjustedStart > latest) {
      throw DeltaErrors.startVersionAfterLatestVersion(adjustedStart, latest)
    }
    (adjustedStart, adjustedEnd)
  }
}
