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

package org.apache.spark.sql.delta.catalog

import org.apache.spark.sql.delta.{DeltaErrors, DeltaV2Mode}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table
import org.apache.spark.sql.delta.v2.read.changelog.DeltaV2Changelog

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.catalog.{Changelog, ChangelogContext, Identifier, TableCatalog}
import org.apache.spark.sql.connector.catalog.ChangelogRange.{TimestampRange, UnboundedRange, VersionRange}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Mixed into a [[TableCatalog]] implementation to add read-time CDF support. Provides the
 * catalog-driven `TableCatalog.loadChangelog` entrypoint introduced by SPARK-56685.
 *
 * <p>This trait extends [[TableCatalog]] as a dependency marker: every concrete catalog that
 * mixes this trait in must already be a `TableCatalog`. The trait itself does not provide a
 * `TableCatalog` implementation.
 *
 * <p>The trait is intentionally thin. `loadChangelog` resolves the table via the catalog's own
 * `loadTable`. Read-time CDF only flows through the V2 connector, so in `AUTO`/`STRICT` mode (see
 * [[DeltaV2Mode.shouldRouteChangelogToV2]]) the table is re-resolved to a [[DeltaV2Table]] for the
 * CHANGES read; in `NONE` mode it is rejected. It then resolves the requested [[ChangelogRange]]
 * against the table's snapshot manager, and wraps everything into a [[DeltaV2Changelog]].
 * All connector-level work (loading snapshots, validating row tracking, inspecting metadata
 * actions) is deferred to the read path inside [[DeltaV2Changelog]].
 *
 * <p>The whole entry point is gated by [[DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED]] (default
 * `false`). When the flag is off the trait follows the parent `loadChangelog` contract and throws
 * `UnsupportedOperationException`, which the Spark analyzer surfaces as
 * `UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE`.
 */
trait ChangelogSupport extends TableCatalog {

  override def loadChangelog(
      ident: Identifier,
      context: ChangelogContext,
      options: CaseInsensitiveStringMap): Changelog = {
    val spark = SparkSession.active
    if (!spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED)) {
      // Calling the Java interface default through a Scala trait-super bridge produces an
      // AbstractMethodError. Throw the same exception as TableCatalog's default implementation;
      // Spark's analyzer translates it to UNSUPPORTED_FEATURE.CHANGE_DATA_CAPTURE.
      throw new UnsupportedOperationException(
        s"${name()} does not support Change Data Capture (CDC)")
    }
    val routeChangelogToV2 = DeltaV2Mode(spark).shouldRouteChangelogToV2()
    val deltaV2Table = loadTable(ident) match {
      case st: DeltaV2Table => st
      // Read-time CDF is V2-only. Re-resolve to V2.
      case v1: DeltaTableV2 if routeChangelogToV2 =>
        asV2ChangelogTable(ident, v1)
      case other =>
        DeltaErrors.throwChangelogRequiresV2Table(ident.toString, other.getClass.getName)
    }
    val (startVersion, endVersion) = resolveRange(deltaV2Table, context.range())
    new DeltaV2Changelog(ident.name(), deltaV2Table, startVersion, endVersion)
  }

  /**
   * Re-resolves an already-loaded V1 [[DeltaTableV2]] to the sparkV2 [[DeltaV2Table]].
   *
   * @param ident the table identifier
   * @param table the V1 connector table previously resolved by [[loadTable]]
   * @return the same table resolved through the sparkV2 connector
   */
  private def asV2ChangelogTable(ident: Identifier, table: DeltaTableV2): DeltaV2Table = {
    if (table.catalogTable.isDefined) {
      new DeltaV2Table(ident, table.catalogTable.get, new java.util.HashMap[String, String]())
    } else {
      new DeltaV2Table(ident, table.path.toString)
    }
  }

  /**
   * Resolves a [[ChangelogRange]] against the snapshot manager owned by the resolved table.
   *
   * <p>Returned bounds are inclusive commit versions after resolving timestamps and applying the
   * requested inclusivity. Empty timestamp windows use `start = end + 1`, with an existing
   * end version supplying the schema. `UnboundedRange` is rejected on batch reads.
   */
  private def resolveRange(
      deltaV2Table: DeltaV2Table,
      range: org.apache.spark.sql.connector.catalog.ChangelogRange): (Long, Long) = {
    val snapshotManager = deltaV2Table.getSnapshotManager
    val latestVersion = snapshotManager.loadLatestSnapshot().version
    range match {
      case vr: VersionRange =>
        val rawStart = vr.startingVersion().toLong
        val rawEnd: Long =
          if (vr.endingVersion().isPresent) vr.endingVersion().get.toLong else latestVersion
        adjustBounds(
          rawStart, rawEnd, vr.startingBoundInclusive(), vr.endingBoundInclusive(), latestVersion)
      case tr: TimestampRange =>
        // TimestampRange carries Catalyst micros. The kernel API takes millis.
        val startCommit = snapshotManager
          .getActiveCommitAtTime(
            tr.startingTimestamp / 1000,
            /* canReturnLastCommit */ false,
            /* mustBeRecreatable */ true,
            /* canReturnEarliestCommit */ false)
        val rawStart = if (tr.startingBoundInclusive() &&
            startCommit.getTimestamp < tr.startingTimestamp / 1000) {
          startCommit.getVersion + 1
        } else {
          startCommit.getVersion
        }
        val (rawEnd, includeEndVersion) = if (tr.endingTimestamp.isPresent) {
          val endTimestamp = tr.endingTimestamp.get / 1000
          val endCommit = snapshotManager.getActiveCommitAtTime(
            endTimestamp,
            /* canReturnLastCommit */ true,
            /* mustBeRecreatable */ true,
            /* canReturnEarliestCommit */ false)
          (endCommit.getVersion,
            tr.endingBoundInclusive() || endCommit.getTimestamp < endTimestamp)
        } else {
          (latestVersion, tr.endingBoundInclusive())
        }
        if (tr.endingTimestamp.isPresent && tr.startingTimestamp > tr.endingTimestamp.get) {
          throw DeltaErrors.endBeforeStartVersionInCDC(rawStart, rawEnd)
        }
        // An open-ended read ends at the captured snapshot. A fresher history lookup must
        // preserve the range error when the requested start is after that snapshot.
        val allowEmpty = tr.endingTimestamp.isPresent ||
          startCommit.getVersion < latestVersion ||
          (startCommit.getVersion == latestVersion &&
            tr.startingTimestamp / 1000 <= startCommit.getTimestamp)
        adjustBounds(
          rawStart, rawEnd, tr.startingBoundInclusive(), includeEndVersion, latestVersion,
          allowEmpty = allowEmpty)
      case _: UnboundedRange =>
        DeltaErrors.throwChangelogUnboundedRange()
    }
  }

  /**
   * Apply per-bound inclusivity (`+1` / `-1`) and validate the resulting commit range.
   * Empty timestamp windows retain the unadjusted end version for schema resolution.
   */
  private def adjustBounds(
      start: Long,
      end: Long,
      startInclusive: Boolean,
      endInclusive: Boolean,
      latest: Long,
      allowEmpty: Boolean = false): (Long, Long) = {
    val adjustedStart = if (startInclusive) start else start + 1
    val adjustedEnd = if (endInclusive) end else end - 1
    if (adjustedStart > adjustedEnd) {
      if (allowEmpty) return (end + 1, end)
      throw DeltaErrors.endBeforeStartVersionInCDC(adjustedStart, adjustedEnd)
    }
    if (adjustedStart > latest) {
      throw DeltaErrors.startVersionAfterLatestVersion(adjustedStart, latest)
    }
    (adjustedStart, adjustedEnd)
  }
}
