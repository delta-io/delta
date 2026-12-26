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
import com.fasterxml.jackson.databind.JsonNode
import com.fasterxml.jackson.databind.node.ObjectNode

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

  /**
   * Allocates IDs for new fields above the column-ID maximum.
   * The caller must reserve existing bindings in Metadata before allocation.
   * Commit both returned actions together, and use the returned Metadata for later allocations.
   */
  def allocateFieldIds(
      fieldNames: Set[String],
      domains: Seq[DomainMetadata],
      metadata: Metadata): (DomainMetadata, Metadata) = {
    val fieldIds = fileMetadataFieldIds(domains).getOrElse(Map.empty)
    val maxFieldId = DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(metadata)
    val allocatedIds = fieldNames.toSeq.sorted.zipWithIndex.map { case (name, index) =>
      val fieldId = maxFieldId + index + 1L
      // Only range validation is needed before emitting the mapping; discard the Parquet ID.
      val _ = validateAndGetStatsBaseId(fieldId)
      name -> fieldId
    }
    val configuration = domains.find(_.domain == domainName).filterNot(_.removed)
      .map(domain => JsonUtils.mapper.readTree(domain.configuration).asInstanceOf[ObjectNode])
      .getOrElse(JsonUtils.mapper.createObjectNode())
    configuration.set[JsonNode]("fileMetadataFieldIds",
      JsonUtils.mapper.valueToTree[JsonNode](fieldIds ++ allocatedIds))
    val domain = DomainMetadata(domainName, JsonUtils.toJson(configuration), removed = false)
    val updatedMetadata = metadata.copy(configuration = metadata.configuration +
      (DeltaConfigs.COLUMN_MAPPING_MAX_ID.key -> (maxFieldId + allocatedIds.size).toString))
    (domain, updatedMetadata)
  }

  /** Checks the logical field ID and returns its base Parquet ID in content_stats. */
  def validateAndGetStatsBaseId(id: Long): Long = {
    if (id <= 0 || id > MAX_FIELD_ID) {
      throw SparkException.internalError(
        s"AMT file metadata field ID $id is outside the content-stats ID space " +
          s"(supported range: 1 to $MAX_FIELD_ID)")
    }
    STATS_ID_START + STATS_IDS_PER_FIELD * id
  }

  /** Checks existing AMT field IDs for collisions after schema column IDs are assigned. */
  def verifyFieldIds(
      domains: Seq[DomainMetadata],
      metadata: Metadata): Unit = {
    val reservedFieldIds = fileMetadataFieldIds(domains).getOrElse(Map.empty).values.toSet
    if (reservedFieldIds.isEmpty) return
    SchemaMergingUtils.transformColumns(metadata.schema) { (_, field, _) =>
      // REPLACE can propose an unmapped schema before commit-time AMT property checks.
      val columnIds = if (DeltaColumnMapping.hasColumnId(field)) {
        Seq(DeltaColumnMapping.getColumnId(field).toLong)
      } else Seq.empty

      // Array elements and map keys/values have no StructField.
      // Column mapping stores their IDs in the parent field's metadata.
      val nestedIds = if (DeltaColumnMapping.hasNestedColumnIds(field)) {
        DeltaColumnMapping.getNestedColumnIdsAsLong(field)
      } else Seq.empty

      if ((columnIds ++ nestedIds).exists(reservedFieldIds.contains)) {
        throw SparkException.internalError(
          "AMT file metadata field ID collides with a table column")
      }
      field
    }
  }
}
