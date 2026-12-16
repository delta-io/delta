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

import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaConfigs, DeltaOperations}
import org.apache.spark.sql.delta.actions.{DomainMetadata, Metadata}

import org.apache.spark.SparkException
import org.apache.spark.sql.types.{ArrayType, LongType, MetadataBuilder, StructField, StructType}

class AMTFileMetadataSuite extends AMTCheckpointTestBase {
  private def domains(json: String): Seq[DomainMetadata] =
    Seq(DomainMetadata(AMTFileMetadata.domainName,
      s"""{"fileMetadataFieldIds":$json}""", removed = false))

  test("system domain binds file metadata within the content-stats ID range") {
    assert(AMTFileMetadata.domainName == "delta.adaptiveMetadata")
    val mappings = AMTFileMetadata.fileMetadataFieldIds(
      domains("""{"tags":42,"clusteringProvider":43}""")).get
    assert(mappings("tags") == 42L)
    assert(mappings("clusteringProvider") == 43L)
    assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(
      AMTFileMetadata.verifyAndUpdateMetadata(
        domains("""{"tags":42,"clusteringProvider":43}"""), Metadata())) == 43L)
    assert(AMTFileMetadata.fileMetadataFieldIds(domains("""{"other":43}"""))
      .contains(Map("other" -> 43L)))
    assert(AMTFileMetadata.fileMetadataFieldIds(Seq.empty).isEmpty)
    assert(AMTFileMetadata.validateAndGetStatsBaseId(1L) == 10200L)
    // The upper-bound ID is base + 2; 200000000 is the exclusive content-stats ID limit.
    assert(AMTFileMetadata.validateAndGetStatsBaseId(999949L) + 2L < 200000000L)
    Seq(0L, -1L, 999950L, Long.MaxValue).foreach { invalid =>
      val error = intercept[SparkException] {
        AMTFileMetadata.fileMetadataFieldIds(domains(s"""{"tags":$invalid}"""))
      }
      assert(error.getCondition == "INTERNAL_ERROR")
      assert(error.getMessage.contains("outside the content-stats ID space"))
    }
    // Different content-stats fields must reserve distinct IDs, including fields other than tags.
    intercept[SparkException] {
      AMTFileMetadata.fileMetadataFieldIds(domains("""{"tags":42,"clusteringProvider":42}"""))
    }
  }

  test("adaptive metadata requires a fileMetadataFieldIds object") {
    Seq("{}", """{"tags":42}""", """{"fileMetadataFieldIds":null}""",
      """{"fileMetadataFieldIds":42}""", """{"fileMetadataFieldIds":[]}""").foreach { json =>
      val error = intercept[SparkException] {
        AMTFileMetadata.fileMetadataFieldIds(
          Seq(DomainMetadata(AMTFileMetadata.domainName, json, removed = false)))
      }
      assert(error.getCondition == "INTERNAL_ERROR")
      assert(error.getMessage.contains("requires a fileMetadataFieldIds object"))
    }
    assert(AMTFileMetadata.fileMetadataFieldIds(domains("{}")).contains(Map.empty[String, Long]))
    val withOtherConfiguration = DomainMetadata(AMTFileMetadata.domainName,
      """{"fileMetadataFieldIds":{"tags":42},"otherConfiguration":{"enabled":true}}""",
      removed = false)
    assert(AMTFileMetadata.fileMetadataFieldIds(Seq(withOtherConfiguration))
      .contains(Map("tags" -> 42L)))
  }

  test("all hidden IDs stay reserved through schema replacement and later allocation") {
    val table = "amt_reserved_ids"
    withTable(table) {
      createAMTTable(table, checkpointInterval = Int.MaxValue)
      val log = deltaLogForName(table)
      val retainedDomains = domains("""{"tags":45}""")
      log.startTransaction().commit(retainedDomains, DeltaOperations.ManualUpdate)

      sql(s"REPLACE TABLE $table (replacement BIGINT) USING DELTA")
      val replacement = log.update()
      assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(replacement.metadata) == 45L)
      assert(AMTFileMetadata.fileMetadataFieldIds(replacement.domainMetadata)
        .contains(Map("tags" -> 45L)))

      sql(s"ALTER TABLE $table ADD COLUMNS (next BIGINT)")
      val added = log.update().metadata
      assert(DeltaColumnMapping.getColumnId(added.schema("next")) > 45L)
      sql(s"ALTER TABLE $table DROP COLUMN next")
      val retained = log.update()
      assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(retained.metadata) ==
        DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(added))
      assert(AMTFileMetadata.fileMetadataFieldIds(retained.domainMetadata)
        .contains(Map("tags" -> 45L)))
    }
  }

  test("hidden IDs cannot collide with schema columns") {
    val table = "amt_colliding_id"
    withTable(table) {
      createAMTTable(table, checkpointInterval = Int.MaxValue)
      val log = deltaLogForName(table)
      val columnId = DeltaColumnMapping.getColumnId(log.update().metadata.schema("id"))
      log.startTransaction().commit(domains(s"""{"tags":$columnId}"""),
        DeltaOperations.ManualUpdate)
      val version = log.update().version
      val txn = log.startTransaction()
      val error = intercept[SparkException] {
        txn.updateMetadata(txn.metadata.copy(description = "collision"))
        txn.commit(Seq.empty, DeltaOperations.ManualUpdate)
      }
      assert(error.getCondition == "INTERNAL_ERROR")
      assert(error.getMessage.contains("collides with a table column"))
      assert(log.update().version == version)
    }
  }

  test("hidden IDs cannot collide with synthetic collection IDs") {
    val collection: StructField =
      StructField("values", ArrayType(LongType), metadata = new MetadataBuilder()
        .putLong(DeltaColumnMapping.COLUMN_MAPPING_METADATA_ID_KEY, 1L)
        .putMetadata(DeltaColumnMapping.COLUMN_MAPPING_METADATA_NESTED_IDS_KEY,
          new MetadataBuilder().putLong("values.element", 43L).build()).build())
    val metadata = Metadata(schemaString = StructType(Seq(collection)).json)
    // The collision uses `other` = 43; all content-stats fields share the column-ID space.
    val error = intercept[SparkException] {
      AMTFileMetadata.verifyAndUpdateMetadata(domains("""{"tags":42,"other":43}"""), metadata)
    }
    assert(error.getCondition == "INTERNAL_ERROR")
    assert(error.getMessage.contains("collides with a table column"))
  }
}
