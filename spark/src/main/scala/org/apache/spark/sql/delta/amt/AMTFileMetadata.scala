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

package org.apache.spark.sql.delta.amt

import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaConfigs}
import org.apache.spark.sql.delta.actions.{DomainMetadata, Metadata}
import org.apache.spark.sql.delta.amt.AMTContentStats.{STATS_ID_END_EXCLUSIVE, STATS_ID_START, STATS_IDS_PER_FIELD}
import org.apache.spark.sql.delta.schema.SchemaMergingUtils
import org.apache.spark.sql.delta.util.JsonUtils

import org.apache.spark.SparkException

private[delta] object AMTFileMetadata {
  val domainName: String = "delta.adaptiveMetadata"

  private val MAX_FIELD_ID =
    (STATS_ID_END_EXCLUSIVE - 1L - STATS_ID_START) / STATS_IDS_PER_FIELD

  def fileMetadataFieldIds(domains: Seq[DomainMetadata]): Option[Map[String, Long]] =
    domains.find(_.domain == domainName).filterNot(_.removed).map { domainMetadata =>
      val configuration = JsonUtils.mapper.readTree(domainMetadata.configuration)
      val fieldIds = configuration.path("fileMetadataFieldIds")
      if (!fieldIds.isObject) {
        throw SparkException.internalError(
          "AMT adaptive metadata requires a fileMetadataFieldIds object")
      }
      val mappings = JsonUtils.fromJson[Map[String, Long]](fieldIds.toString)
      mappings.values.foreach { fieldId =>
        val _ = validateAndGetStatsBaseId(fieldId)
      }
      if (mappings.values.toSet.size != mappings.size) {
        throw SparkException.internalError("AMT hidden field IDs must be distinct")
      }
      mappings
    }

  /** Checks the logical field ID and returns its base Parquet ID in content_stats. */
  def validateAndGetStatsBaseId(id: Long): Long = {
    if (id <= 0 || id > MAX_FIELD_ID) {
      throw SparkException.internalError(
        "AMT file metadata field ID is outside the content-stats ID space")
    }
    STATS_ID_START + STATS_IDS_PER_FIELD * id
  }

  /**
   * Validates all content-stats mappings and rejects collisions with schema column IDs.
   * Returns metadata whose column-ID maximum reserves every mapped ID across schema replacement.
   */
  def verifyAndUpdateMetadata(
      domains: Seq[DomainMetadata],
      metadata: Metadata): Metadata = {
    val reservedFieldIds = fileMetadataFieldIds(domains).getOrElse(Map.empty).values.toSet
    if (reservedFieldIds.isEmpty) return metadata
    SchemaMergingUtils.transformColumns(metadata.schema) { (_, field, _) =>
      // Array elements and map keys/values have no StructField.
      // Column mapping stores their IDs in the parent field's metadata.
      val nestedIds = if (DeltaColumnMapping.hasNestedColumnIds(field)) {
        DeltaColumnMapping.getNestedColumnIdsAsLong(field)
      } else Seq.empty
      if (reservedFieldIds.contains(DeltaColumnMapping.getColumnId(field).toLong) ||
          nestedIds.exists(reservedFieldIds.contains)) {
        throw SparkException.internalError(
          "AMT file metadata field ID collides with a table column")
      }
      field
    }
    // Hidden fields have no schema columns. Keep their IDs reserved across schema replacement.
    val highWaterMark =
      DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(metadata) max reservedFieldIds.max
    metadata.copy(configuration = metadata.configuration +
      (DeltaConfigs.COLUMN_MAPPING_MAX_ID.key -> highWaterMark.toString))
  }
}
