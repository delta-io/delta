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

package org.apache.spark.sql.delta.stats

import scala.util.matching.Regex

import org.apache.spark.sql.delta.{AdaptiveMetadataTableFeature, DeltaColumnMapping}
import org.apache.spark.sql.delta.actions.{AddFile, Protocol}
import org.apache.spark.sql.delta.amt.AMTUtils
import org.apache.spark.sql.delta.stats.DeltaStatistics.{MAX, MIN, TIGHT_BOUNDS, TIGHT_STATS}
import org.apache.spark.sql.delta.util.JsonUtils
import com.fasterxml.jackson.core.JsonProcessingException
import com.fasterxml.jackson.databind.JsonNode

import org.apache.spark.SparkException
import org.apache.spark.sql.Column
import org.apache.spark.sql.functions.coalesce
import org.apache.spark.sql.types.{DataType, StructType, TimestampNTZType, TimestampType}

/**
 * Helpers for the two file-level tightness flags of Delta file statistics.
 *
 *  - [[TIGHT_BOUNDS]] (legacy): whether the stats are tight or wide.
 *  - [[TIGHT_STATS]]: the same, for the stats of tables with
 *    [[AdaptiveMetadataTableFeature]] (`adaptiveMetadata`), whose writers emit it instead
 *    of `tightBounds`. Tables with the preview AMT feature keep `tightBounds`. Its presence also
 *    means that the stats keep timestamp min/max at microsecond precision, where legacy stats
 *    truncate them to milliseconds.
 *
 * Older files keep `tightBounds`. A `true` flag means the stats are tight and a `false` flag that
 * they may be wide. A file's effective `tightBounds` is `coalesce(tightBounds, tightStats)`.
 *
 * Stats collected from scratch, by a writer or by a stats recomputation such as ANALYZE (from the
 * rows or from the Parquet footers), get the flag of the table: `tightStats` where the table's
 * stats schema has it, and `tightBounds` otherwise. A rewrite that only changes the tightness of
 * a file's existing stats (such as deletion-vector widening) changes the flags those stats already
 * have instead, and widening sets all of them to false, so a `true` flag is never stale. Existing
 * stats without `tightStats` must not gain it, since their timestamps are truncated.
 *
 * Invariant: on a table whose stats schema has `tightStats`, stats JSON keeps timestamps at
 * microsecond precision. Code that writes such stats JSON must use the `to_json_for_delta_stats`
 * of `DeltaStatsJsonUtils`.
 */
object StatsTightness {

  /** The two tightness flags, in the order writers put them in the stats JSON. */
  val TIGHTNESS_FLAGS: Seq[String] = Seq(TIGHT_BOUNDS, TIGHT_STATS)

  /** Whether the stats schema of a table with `protocol` has a [[TIGHT_STATS]] field. */
  def tightStatsSupported(protocol: Protocol): Boolean =
    AMTUtils.amtSupported(protocol, isPreviewCompatible = false)

  /** Whether the stats schema `statsSchema` has a [[TIGHT_STATS]] field. */
  def schemaHasTightStats(statsSchema: DataType): Boolean = statsSchema match {
    case struct: StructType => struct.fieldNames.contains(TIGHT_STATS)
    case _ => false
  }

  /** A file's effective tight-bounds flag; see the object comment. */
  def effectiveTightBounds(tightBounds: Column, tightStats: Column): Column =
    coalesce(tightBounds, tightStats)

  /**
   * A file's effective tight-bounds flag from the flags its stats schema has, or None if it has
   * neither.
   */
  def effectiveTightBoundsOpt(
      tightBoundsOpt: Option[Column],
      tightStatsOpt: Option[Column]): Option[Column] =
    (tightBoundsOpt, tightStatsOpt) match {
      case (Some(tightBounds), Some(tightStats)) =>
        Some(effectiveTightBounds(tightBounds, tightStats))
      case _ => tightBoundsOpt.orElse(tightStatsOpt)
    }

  /** Throws an internal error if `pathToColumn` is set: `tightBounds` is a file-level stat. */
  def checkFileLevel(pathToColumn: Seq[String]): Unit =
    if (pathToColumn.nonEmpty) {
      throw SparkException.internalError(
        s"$TIGHT_BOUNDS is a file-level stat, but got column path $pathToColumn")
    }

  /**
   * Whether the parsed stats JSON `node` is tight: its effective tight-bounds flag (see the object
   * comment), or true if it has neither flag, since an absent `tightBounds` means tight.
   */
  def isTight(node: JsonNode): Boolean =
    flag(node, TIGHT_BOUNDS).orElse(flag(node, TIGHT_STATS)).forall(_.asBoolean(true))

  /**
   * Throws if the stats of `add`, committed to a table with `protocol`, break a rule of the object
   * comment: only tables whose stats schema has `tightStats` may have files with it, widening
   * sets every flag to false, so the writers here never leave `tightStats = true` next to
   * `tightBounds = false`, and the TIMESTAMP and TIMESTAMP_NTZ min/max of a file with `tightStats`
   * have microsecond precision. `schema` is the table's schema. Commits run this check in tests.
   * Stats that aren't valid JSON are left to the checks that read them.
   */
  def checkTightnessFlags(add: AddFile, protocol: Protocol, schema: StructType): Unit = {
    // Stats without a `tightStats` key can't break any of these rules, so skip parsing them.
    if (add.stats == null || !add.stats.contains(TIGHT_STATS)) return
    val node = try JsonUtils.mapper.readTree(add.stats) catch {
      case _: JsonProcessingException => return
    }
    if (node == null || !node.isObject || flag(node, TIGHT_STATS).isEmpty) return
    // Readers of other tables ignore `tightStats`, so a file with only that flag would read as
    // tight there.
    if (!tightStatsSupported(protocol)) {
      throw SparkException.internalError(
        s"AddFile '${add.path}' has $TIGHT_STATS, but its table doesn't support " +
          s"${AdaptiveMetadataTableFeature.name}: ${add.stats}")
    }
    val tightStats = flag(node, TIGHT_STATS).exists(_.asBoolean(false))
    val wideBounds = flag(node, TIGHT_BOUNDS).exists(!_.asBoolean(true))
    if (tightStats && wideBounds) {
      throw SparkException.internalError(
        s"AddFile '${add.path}' has $TIGHT_STATS = true but $TIGHT_BOUNDS = false: a rewrite " +
          s"that widened its stats must set $TIGHT_STATS to false too: ${add.stats}")
    }
    Seq(MIN, MAX).foreach(statType =>
      flag(node, statType).foreach(checkMicrosTimestamps(add, _, schema)))
  }

  /**
   * The stats JSON of a TIMESTAMP and of a TIMESTAMP_NTZ with microsecond precision; see
   * `DeltaStatsJsonUtils`. A TIMESTAMP has a zone offset and a TIMESTAMP_NTZ has none.
   */
  private val MICROS_TIMESTAMP_JSON = """[^.]*\.\d{6}(Z|[+-]\d{2}:\d{2})""".r
  private val MICROS_TIMESTAMP_NTZ_JSON = """[^.]*\.\d{6}""".r

  /**
   * Throws if a TIMESTAMP or TIMESTAMP_NTZ value of the min or max stats `stats` of `add`, whose
   * columns are those of `schema`, lacks microsecond precision, or has a zone offset that its type
   * doesn't.
   */
  private def checkMicrosTimestamps(add: AddFile, stats: JsonNode, schema: StructType): Unit =
    schema.fields.foreach { field =>
      flag(stats, DeltaColumnMapping.getPhysicalName(field)).foreach { value =>
        field.dataType match {
          case struct: StructType => checkMicrosTimestamps(add, value, struct)
          case TimestampType | TimestampNTZType
              if !microsTimestampJson(field.dataType).pattern.matcher(value.asText()).matches() =>
            throw SparkException.internalError(
              s"AddFile '${add.path}' has $TIGHT_STATS, but the stats of its column " +
                s"'${field.name}' keep a timestamp at less than microsecond precision or with " +
                s"the wrong zone: ${value.asText()}. Write the stats JSON with " +
                s"DeltaStatsJsonUtils.to_json_for_delta_stats: ${add.stats}")
          case _ =>
        }
      }
    }

  private def microsTimestampJson(dataType: DataType): Regex =
    if (dataType == TimestampType) MICROS_TIMESTAMP_JSON else MICROS_TIMESTAMP_NTZ_JSON

  /** Whether the parsed stats JSON `node` has `tightStats`. */
  private[stats] def hasTightStats(node: JsonNode): Boolean = flag(node, TIGHT_STATS).isDefined

  private def flag(node: JsonNode, name: String): Option[JsonNode] =
    Option(node.get(name)).filterNot(_.isNull)
}
