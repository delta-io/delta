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

import org.apache.spark.sql.delta.{AdaptiveMetadataPreviewTableFeature, AdaptiveMetadataTableFeature, DeltaColumnMapping, DeltaConfigs, DeltaOperations, DeltaTableProvider}
import org.apache.spark.sql.delta.actions.{DomainMetadata, Metadata}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.JsonUtils

import org.apache.spark.SparkException
import org.apache.spark.sql.types.{ArrayType, LongType, MetadataBuilder, StructField, StructType}

class AMTFileMetadataSuite extends AMTCheckpointTestBase with DeltaTableProvider {
  import testImplicits._

  private def domains(json: String): Seq[DomainMetadata] =
    Seq(DomainMetadata(AMTFileMetadata.domainName,
      s"""{"fileMetadataFieldIds":$json}""", removed = false))

  test("system domain binds file metadata within the content-stats ID range") {
    assert(AMTFileMetadata.domainName == "delta.adaptiveMetadata")
    val mappings = AMTFileMetadata.fileMetadataFieldIds(
      domains("""{"tags":42,"clusteringProvider":43}""")).get
    assert(mappings("tags") == 42L)
    assert(mappings("clusteringProvider") == 43L)
    assert(AMTFileMetadata.fileMetadataFieldIds(domains("""{"other":43}"""))
      .contains(Map("other" -> 43L)))
    assert(AMTFileMetadata.fileMetadataFieldIds(Seq.empty).isEmpty)
    val maxFieldId = 999949L
    assert(AMTFileMetadata.validateAndGetStatsBaseId(1L) == 10200L)
    // The upper-bound ID is base + 2; 200000000 is the exclusive content-stats ID limit.
    assert(AMTFileMetadata.validateAndGetStatsBaseId(maxFieldId) + 2L < 200000000L)
    Seq(0L, -1L, maxFieldId + 1L, Long.MaxValue).foreach { invalid =>
      val error = intercept[SparkException] {
        AMTFileMetadata.fileMetadataFieldIds(domains(s"""{"tags":$invalid}"""))
      }
      assert(error.getCondition == "INTERNAL_ERROR")
      assert(error.getMessage.contains("outside the content-stats ID space"))
      assert(error.getMessage.contains(invalid.toString))
      assert(error.getMessage.contains(s"1 to $maxFieldId"))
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

  test("allocation preserves existing bindings and reserves new fields together") {
    val ordinary = DeltaColumnMapping.assignColumnIdAndPhysicalName(
      newMetadata = Metadata(
        id = "amt-content-stats-test",
        schemaString = new StructType().add("id", LongType).json,
        configuration = Map(DeltaConfigs.COLUMN_MAPPING_MODE.key -> "id")),
      oldMetadata = Metadata(),
      isChangingModeOnExistingTable = false,
      isOverwritingSchema = false)
    val domains = Seq(DomainMetadata(AMTFileMetadata.domainName,
      """{"fileMetadataFieldIds":{"other":100},"otherConfiguration":{"enabled":true}}""",
      removed = false))
    val reservedMetadata = ordinary.copy(configuration = ordinary.configuration +
      (DeltaConfigs.COLUMN_MAPPING_MAX_ID.key -> "100"))
    val (allocated, updated) = AMTFileMetadata.allocateFieldIds(
      Set("tags", "clusteringProvider"), domains, reservedMetadata)
    val expected =
      """{"fileMetadataFieldIds":{"other":100,"clusteringProvider":101,"tags":102},
        |"otherConfiguration":{"enabled":true}}""".stripMargin
    assert(JsonUtils.mapper.readTree(allocated.configuration) ==
      JsonUtils.mapper.readTree(expected))
    assert(updated.schema == ordinary.schema)
    assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(updated) == 102L)
    assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(reservedMetadata) == 100L)
  }

  test("all hidden IDs stay reserved through schema replacement and later allocation") {
    val table = "amt_reserved_ids"
    withTable(table) {
      createAMTTable(table, checkpointInterval = Int.MaxValue)
      val log = deltaLogForName(table)
      val retainedDomains = domains("""{"tags":45}""")
      val txn = log.startTransaction()
      // The fixture must reserve the supplied binding in the same commit.
      txn.updateMetadata(txn.metadata.copy(configuration = txn.metadata.configuration +
        (DeltaConfigs.COLUMN_MAPPING_MAX_ID.key -> "45")))
      txn.commit(retainedDomains, DeltaOperations.ManualUpdate)

      sql(s"REPLACE TABLE $table (replacement BIGINT) USING DELTA")
      val replacement = log.update()
      assert(DeltaColumnMapping.getColumnId(replacement.metadata.schema("replacement")) == 46)
      assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(replacement.metadata) == 46L)
      assert(AMTFileMetadata.fileMetadataFieldIds(replacement.domainMetadata)
        .contains(Map("tags" -> 45L)))

      sql(s"ALTER TABLE $table ADD COLUMNS (next BIGINT)")
      val added = log.update().metadata
      assert(DeltaColumnMapping.getColumnId(added.schema("next")) > 46L)
      sql(s"ALTER TABLE $table DROP COLUMN next")
      val retained = log.update()
      assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(retained.metadata) ==
        DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(added))
      assert(AMTFileMetadata.fileMetadataFieldIds(retained.domainMetadata)
        .contains(Map("tags" -> 45L)))
    }
  }

  testAcrossAMTCheckpointScenarios(
    "transactions retain the tags binding through ALTER, REPLACE and overwriteSchema",
    "amt_tags_binding",
    sqlConfs = Seq(DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true"),
    amtFeature = AdaptiveMetadataTableFeature)(
    setup = table => {
      val deltaLog = deltaLogForName(table)
      val created = deltaLog.update()
      val tagsId = AMTFileMetadata.fileMetadataFieldIds(created.domainMetadata)
        .flatMap(_.get("tags"))
      assert(tagsId.isDefined, "New dev AMT tables must reserve the tags field")
      val id = tagsId.get
      assert(id == DeltaColumnMapping.findMaxColumnId(created.metadata.schema) + 1L)
      assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(created.metadata) == id)
      sql(s"REPLACE TABLE $table (replacement LONG) USING $tableProvider")
      val replaced = deltaLog.update().metadata
      assert(AMTFileMetadata.fileMetadataFieldIds(deltaLog.update().domainMetadata)
        .flatMap(_.get("tags")).contains(id))
      assert(DeltaColumnMapping.getColumnId(replaced.schema("replacement")) > id)
      sql(s"ALTER TABLE $table ADD COLUMNS (next LONG)")
      assert(DeltaColumnMapping.getColumnId(deltaLog.update().metadata.schema("next")) > id)
      sql(s"ALTER TABLE $table DROP COLUMN next")
      assert(AMTFileMetadata.fileMetadataFieldIds(deltaLog.update().domainMetadata)
        .flatMap(_.get("tags")).contains(id))
      val beforeOverwrite = deltaLog.update().metadata
      Seq(1L).toDF("overwritten").write.format(tableProvider)
        .mode("overwrite").option("overwriteSchema", "true")
        .saveAsTable(table)
      val overwritten = deltaLog.update().metadata
      assert(AMTFileMetadata.fileMetadataFieldIds(deltaLog.update().domainMetadata)
        .flatMap(_.get("tags")).contains(id))
      assert(DeltaColumnMapping.getColumnId(overwritten.schema("overwritten")) > id)
      assert(DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(overwritten) >=
        DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(beforeOverwrite))
    },
    inlineCheckpointTriggerActionsOrSQL = Some(table => Right(
      s"INSERT INTO $table VALUES (2)"))) { context =>
    val expected = AMTFileMetadata.fileMetadataFieldIds(context.postSetupSnapshot.domainMetadata)
    assert(AMTFileMetadata.fileMetadataFieldIds(context.checkpoint.domainMetadata) == expected)
  }

  test("preview creation keeps top-level tags without a hidden binding") {
    val table = "amt_tags_binding_preview"
    withTable(table) {
      createAMTTable(table, amtFeature = AdaptiveMetadataPreviewTableFeature)
      val snapshot = deltaLogForName(table).update()
      assert(AMTFileMetadata.fileMetadataFieldIds(snapshot.domainMetadata)
        .flatMap(_.get("tags")).isEmpty)
      assert(AMTSingleAction.persistedSchema(snapshot.metadata, snapshot.protocol)
        .fieldNames.contains("tags"))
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
      AMTFileMetadata.verifyFieldIds(domains("""{"tags":42,"other":43}"""), metadata)
    }
    assert(error.getCondition == "INTERNAL_ERROR")
    assert(error.getMessage.contains("collides with a table column"))
  }
}
