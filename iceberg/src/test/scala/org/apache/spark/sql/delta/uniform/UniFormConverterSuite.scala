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

package org.apache.spark.sql.delta.uniform

import java.util.UUID

import com.databricks.spark.util.Log4jUsageLogger
import shadedForDelta.org.apache.iceberg.BaseTable
import shadedForDelta.org.apache.iceberg.hadoop.HadoopTables

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.Row
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.delta.{CurrentTransactionInfo, DeletionVectorsTestUtils, DeltaConfigs, DeltaLog, DeltaOperations, DeltaTableReadPredicate, IcebergConstants, Snapshot}
import org.apache.spark.sql.delta.DeltaTestUtils.filterUsageRecords
import org.apache.spark.sql.delta.NonSparkReadIceberg
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, DeletionVectorDescriptor, DomainMetadata, Metadata}
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArray
import org.apache.spark.sql.delta.icebergShaded.{IcebergConverter, UNIFORM_CC_MODE, UNIFORM_POST_COMMIT_MODE}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.JsonUtils
import org.apache.spark.sql.test.SharedSparkSession

class IcebergConverterForTest extends IcebergConverter {
  /**
   * Disable catalogTable refresh for this test as this test is not using
   * UC so UniForm metadata won't be stored in catalogTable. This test
   * needs to manually inject UniForm metadata into catalogTable
   */
  override protected def refreshCatalogTableIfNeeded(
      txnInfo: CurrentTransactionInfo,
      deltaAttemptVersion: Long,
      catalogTable: CatalogTable): CatalogTable = catalogTable

  def convertSnapshotAndReturnMetadataPath(
      snapshotToConvert: Snapshot,
      catalogTable: CatalogTable): String = {
    val icebergTxn = convertSnapshotInternal(
      snapshotToConvert,
      readSnapshotOpt = None,
      lastConvertedInfo = LastConvertedIcebergInfo(
        icebergTable = None,
        icebergSnapshotId = None,
        deltaVersionConverted = None,
        baseMetadataLocationOpt = None
      ),
      conversionContext = new ConversionContext(
        conversionMode = UNIFORM_POST_COMMIT_MODE,
        additionalDeltaActionsToCommit = None,
        opType = "delta.iceberg.conversion.convertSnapshot"
      ),
      catalogTable
    )
    icebergTxn.getConvertedIcebergMetadata._1
  }
}

class UniFormConverterSuite extends
  QueryTest
  with SharedSparkSession
  with DeltaSQLCommandTest
  with NonSparkReadIceberg
  with DeletionVectorsTestUtils {
  def constructDummyAddFile(
      path: String = "s3://path1/1.parquet",
      dataChange: Boolean = true): AddFile = {
    AddFile(
      path = path,
      dataChange = dataChange,
      partitionValues = Map.empty[String, String],
      size = 100,
      modificationTime = System.currentTimeMillis(),
      stats = """{"numRecords":10}"""
    )
  }

  def constructDummyTxnInfo(
      version: Long,
      readSnapshot: Snapshot,
      newActions: Seq[Action],
      catalogTable: CatalogTable,
      newMetadata: Metadata,
      operation: String = "WRITE"): CurrentTransactionInfo = {
    new CurrentTransactionInfo(
      txnId = s"test-txn-001",
      readPredicates = Vector.empty,
      readFiles = Set.empty,
      readWholeTable = false,
      readAppIds = Set.empty,
      metadata = newMetadata,
      protocol = readSnapshot.protocol,
      actions = newActions,
      readSnapshot = readSnapshot,
      commitInfo = Some(CommitInfo.empty(Some(version)).copy(operation = operation)),
      readRowIdHighWatermark = 0L,
      catalogTable = Some(catalogTable),
      domainMetadata = Seq.empty,
      op = DeltaOperations.Write(mode = org.apache.spark.sql.SaveMode.Append)
    )
  }

  /** Simulates the UC REST catalog path: Iceberg props in storage.properties. */
  def catalogTableWithDeltaUniformIceberg(
      catalogTable: CatalogTable,
      metadataPath: String,
      convertedDeltaVersion: Long): CatalogTable =
    catalogTable.copy(
      storage = catalogTable.storage.copy(
        properties = catalogTable.storage.properties +
          (IcebergConstants.CATALOG_TABLE_ICEBERG_METADATA_LOCATION_PROP -> metadataPath) +
          (IcebergConstants.CATALOG_TABLE_ICEBERG_CONVERTED_DELTA_VERSION_PROP ->
            convertedDeltaVersion.toString)
      )
    )

  def assertDeltaCommitRangeEvent(
      events: Seq[com.databricks.spark.util.UsageRecord],
      expectedFromVersion: Long,
      expectedToVersion: Long): Unit = {
    val rangeEvents = filterUsageRecords(events, "delta.iceberg.conversion.deltaCommitRange")
    assert(rangeEvents.nonEmpty, "Expected deltaCommitRange event for incremental conversion")
    val eventData = JsonUtils.fromJson[Map[String, Any]](rangeEvents.head.blob)
    assert(eventData("fromVersion") === expectedFromVersion)
    assert(eventData("toVersion") === expectedToVersion)
  }

  /**
   * Converts an OPTIMIZE-shaped commit that replaces every file of the table's current snapshot
   * with a single compacted file carrying `addedDeletionVector`, and returns the operation of the
   * resulting Iceberg snapshot ("replace" for RewriteFiles, "overwrite" for RowDelta).
   */
  private def convertRebasedOptimize(
      tableName: String,
      addedDeletionVector: DeletionVectorDescriptor): String = {
    val tableId = TableIdentifier(tableName)
    val deltaLog = DeltaLog.forTable(spark, tableId)
    val snapshot = deltaLog.update()
    val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
    val converter = new IcebergConverterForTest()
    val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)

    val compactedFiles = snapshot.allFiles.collect()
    val compactedAdd = compactedFiles.head.copy(
      path = s"compacted-${UUID.randomUUID()}.parquet",
      dataChange = false,
      deletionVector = addedDeletionVector,
      modificationTime = System.currentTimeMillis())
    val actions =
      compactedFiles.map(_.removeWithTimestamp(dataChange = false)).toSeq :+ compactedAdd

    val catalogTableWithIcebergInfo =
      catalogTableWithDeltaUniformIceberg(catalogTable, metadataPath, snapshot.version)
    val attemptDeltaVersion = snapshot.version + 1
    val txnInfo = constructDummyTxnInfo(
      version = attemptDeltaVersion,
      readSnapshot = snapshot,
      newActions = actions,
      catalogTable = catalogTableWithIcebergInfo,
      newMetadata = snapshot.metadata)
    val (newMetadataPath, _) = converter.convertUncommitedTxn(
      txnInfo, attemptDeltaVersion, deltaLog, catalogTableWithIcebergInfo)
    new HadoopTables(deltaLog.newDeltaHadoopConf()).load(newMetadataPath)
      .currentSnapshot().operation()
  }

  test("Verify convertSnapshot writes Iceberg metadata") {
    val tableName = "test_iceberg_converter"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT, name STRING) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      // Do write
      spark.sql(s"INSERT INTO $tableName VALUES (1, 'alice'), (2, 'bob'), (3, 'carol')")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
      // Trigger conversion
      val converter = new IcebergConverterForTest()
      val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)
      // Check match
      val icebergTable =
        new HadoopTables(deltaLog.newDeltaHadoopConf()).load(metadataPath)
      val numFilesInIceberg =
        icebergTable.currentSnapshot().summary().get("total-data-files").toInt
      assert(
        numFilesInIceberg == snapshot.numOfFiles,
        s"Iceberg total-data-files ($numFilesInIceberg) must equal " +
          s"Delta numOfFiles (${snapshot.numOfFiles})")
      verifyReadByPath(metadataPath,
        snapshot.schema, fields = "id", orderBy = "id", Seq(Row(1), Row(2), Row(3))
      )
    }
  }

  test("Verify convertSnapshot after multiple inserts") {
    val tableName = "test_iceberg_converter_multi"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      // Do some writes
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      spark.sql(s"INSERT INTO $tableName VALUES (3)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
      assert(snapshot.numOfFiles == 3)
      // Trigger conversion
      val converter = new IcebergConverterForTest()
      val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)
      // Check match
      val icebergTable = new HadoopTables(deltaLog.newDeltaHadoopConf()).load(metadataPath)
      val numFilesInIceberg =
        icebergTable.currentSnapshot().summary().get("total-data-files").toInt
      assert(
        numFilesInIceberg == snapshot.numOfFiles,
        s"Iceberg total-data-files ($numFilesInIceberg) must equal " +
          s"Delta numOfFiles (${snapshot.numOfFiles})")
      verifyReadByPath(metadataPath,
        snapshot.schema, fields = "id", orderBy = "id", Seq(Row(1), Row(2), Row(3))
      )
    }
  }

  test("Field ID consistency for CREATE_TABLE with nested schema and partition") {
    val tableName = "test_field_id_nested_v2"
    withTable(tableName) {
      // Iceberg CREATE_TABLE reassigns the field id in schema, which
      // is not consistent with Delta in edge cases (For nested schemas)
      // This test checks that UniForm conversion handles this case well so that
      // converted Iceberg is utilizing the Delta assigned field for schema
      spark.sql(
        s"""CREATE TABLE $tableName
           |(col1 INT,
           | col2 STRUCT<f1: STRUCT<f2: INT, f3: STRUCT<f4: INT, f5: INT>, f6: INT>, f7: INT>,
           | col3 INT)
           |USING DELTA
           |PARTITIONED BY (col3)
           |TBLPROPERTIES ('delta.columnMapping.mode' = 'name')
           |""".stripMargin)

      import org.apache.spark.sql.types._
      val schema = StructType(Seq(
        StructField("col1", IntegerType),
        StructField("col2", StructType(Seq(
          StructField("f1", StructType(Seq(
            StructField("f2", IntegerType),
            StructField("f3", StructType(Seq(
              StructField("f4", IntegerType),
              StructField("f5", IntegerType)))),
            StructField("f6", IntegerType)))),
          StructField("f7", IntegerType)))),
        StructField("col3", IntegerType)))

      val data = Seq(Row(1, Row(Row(2, Row(3, 4), 5), 6), 7))
      spark.createDataFrame(spark.sparkContext.parallelize(data), schema)
        .write.format("delta").mode("append").saveAsTable(tableName)
      spark.sql(
        s"""ALTER TABLE $tableName SET TBLPROPERTIES (
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)

      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
      // Trigger an Iceberg full conversion
      val converter = new IcebergConverterForTest()
      val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)

      // Without the special fix, Iceberg reassigns field IDs during CREATE_TABLE
      // so the read would fail
      verifyReadByPath(metadataPath, schema, fields = "col1, col2, col3", orderBy = "col1", data)
    }
  }


  test("IcebergConverter convertUncommitedTxn - initial conversion") {
    val tableName = "test_table_1"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      // Do some writes
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      spark.sql(s"INSERT INTO $tableName VALUES (3)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
      assert(snapshot.numOfFiles == 3)

      // Pretend to do an un-commited Txn
      val currSnapshot = deltaLog.update()
      val attemptDeltaVersion = currSnapshot.version + 1
      val txnInfo = constructDummyTxnInfo(
        version = attemptDeltaVersion,
        readSnapshot = currSnapshot,
        newActions = Seq(constructDummyAddFile()),
        catalogTable = catalogTable,
        newMetadata = currSnapshot.metadata
      )
      // Validate on Iceberg conversion
      val converter = new IcebergConverter()
      val (metadataPath, lastConvertedVersion) =
        converter.convertUncommitedTxn(txnInfo, attemptDeltaVersion, deltaLog, catalogTable)
      val icebergTable = new HadoopTables(deltaLog.newDeltaHadoopConf()).load(metadataPath)
      val numFilesInIceberg = icebergTable.currentSnapshot().summary().get("total-data-files").toInt
      assert(numFilesInIceberg === currSnapshot.numOfFiles + 1)
      assert(lastConvertedVersion.isEmpty)
    }
  }

  test("IcebergConverter convertUncommitedTxn - initial conversion with conflict resolution") {
    val tableName = "test_table_2"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      // Do some writes
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      spark.sql(s"INSERT INTO $tableName VALUES (3)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
      assert(snapshot.numOfFiles == 3)

      // Pretend to do an un-commited Txn with conflict resolution so readSnapshot is stale
      val currSnapshot = deltaLog.update()
      val staleSnapshot = deltaLog.getSnapshotAt(1)
      val attemptDeltaVersion = currSnapshot.version + 1
      val txnInfo = constructDummyTxnInfo(
        version = attemptDeltaVersion,
        readSnapshot = staleSnapshot,
        newActions = Seq(
          constructDummyAddFile(path = "s3://path1/1.parquet"),
          constructDummyAddFile(path = "s3://path1/2.parquet")
        ),
        catalogTable = catalogTable,
        newMetadata = currSnapshot.metadata
      )
      // Validate on Iceberg conversion
      val converter = new IcebergConverter()
      val (metadataPath, lastConvertedVersion) =
        converter.convertUncommitedTxn(txnInfo, attemptDeltaVersion, deltaLog, catalogTable)
      val icebergTable = new HadoopTables(deltaLog.newDeltaHadoopConf()).load(metadataPath)
      val numFilesInIceberg = icebergTable.currentSnapshot().summary().get("total-data-files").toInt
      assert(numFilesInIceberg === currSnapshot.numOfFiles + 2)
      assert(lastConvertedVersion.isEmpty)
    }
  }

  private def latestIcebergTable(tableName: String): shadedForDelta.org.apache.iceberg.Table = {
    val tableId = TableIdentifier(tableName)
    val deltaLog = DeltaLog.forTable(spark, tableId)
    val snapshot = deltaLog.update()
    val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
    val metadataPath = new IcebergConverterForTest()
      .convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)
    new HadoopTables(deltaLog.newDeltaHadoopConf()).load(metadataPath)
  }

  test("overwriteSchema=true with DataFrame should preserve nested field IDs " +
      "and not bump Iceberg metadata") {
    val tableName = "test_overwrite_nested_ids"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT, tags MAP<STRING, STRING>, vals ARRAY<INT>)
           |USING DELTA TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      spark.sql(s"INSERT INTO $tableName VALUES (1, map('k', 'v'), array(10))")

      val tableId = TableIdentifier(tableName)
      val deltaLogBefore = DeltaLog.forTable(spark, tableId).update()
      val maxIdBefore = DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(deltaLogBefore.metadata)
      val metaBefore = latestIcebergTable(tableName).asInstanceOf[BaseTable].operations().current()
      val schemaIdBefore = metaBefore.currentSchemaId()
      val lastColIdBefore = metaBefore.lastColumnId()

      spark.table(tableName)
        .write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .saveAsTable(tableName)

      val deltaLogAfter = DeltaLog.forTable(spark, tableId).update()
      val maxIdAfter = DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(deltaLogAfter.metadata)
      assert(maxIdAfter === maxIdBefore,
        s"Delta columnMappingMaxId should not change (before=$maxIdBefore, after=$maxIdAfter)")

      val metaAfter = latestIcebergTable(tableName).asInstanceOf[BaseTable].operations().current()
      assert(metaAfter.currentSchemaId() === schemaIdBefore,
        "Iceberg current-schema-id should not change on overwrite with same schema")
      assert(metaAfter.lastColumnId() === lastColIdBefore,
        "Iceberg last-column-id should not change on overwrite with same schema")
    }
  }

  test("overwriteSchema=false (default) with DataFrame should preserve nested field IDs " +
      "and not bump Iceberg metadata") {
    val tableName = "test_overwrite_default_nested_ids"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT, tags MAP<STRING, STRING>, vals ARRAY<INT>)
           |USING DELTA TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      spark.sql(s"INSERT INTO $tableName VALUES (1, map('k', 'v'), array(10))")

      val tableId = TableIdentifier(tableName)
      val deltaLogBefore = DeltaLog.forTable(spark, tableId).update()
      val maxIdBefore = DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(deltaLogBefore.metadata)
      val metaBefore = latestIcebergTable(tableName).asInstanceOf[BaseTable].operations().current()
      val schemaIdBefore = metaBefore.currentSchemaId()
      val lastColIdBefore = metaBefore.lastColumnId()

      spark.table(tableName)
        .write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(tableName)

      val deltaLogAfter = DeltaLog.forTable(spark, tableId).update()
      val maxIdAfter = DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(deltaLogAfter.metadata)
      assert(maxIdAfter === maxIdBefore,
        s"Delta columnMappingMaxId should not change (before=$maxIdBefore, after=$maxIdAfter)")

      val metaAfter = latestIcebergTable(tableName).asInstanceOf[BaseTable].operations().current()
      assert(metaAfter.currentSchemaId() === schemaIdBefore,
        "Iceberg current-schema-id should not change on overwrite with same schema")
      assert(metaAfter.lastColumnId() === lastColIdBefore,
        "Iceberg last-column-id should not change on overwrite with same schema")
    }
  }

  test("IcebergConverter convertUncommitedTxn - incremental conversion") {
    val tableName = "test_incremental_conversion"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      spark.sql(s"INSERT INTO $tableName VALUES (3)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)
      assert(snapshot.numOfFiles == 3)

      // Do a full conversion to get the initial Iceberg metadata
      val converter = new IcebergConverterForTest()
      val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)

      // Do incremental conversion
      // Simulate the catalogTable having the deltaUniformIceberg properties set
      val catalogTableWithIcebergInfo =
        catalogTableWithDeltaUniformIceberg(catalogTable, metadataPath, snapshot.version)
      val attemptDeltaVersion = snapshot.version + 1
      val txnInfo = constructDummyTxnInfo(
        version = attemptDeltaVersion,
        readSnapshot = snapshot,
        newActions = Seq(constructDummyAddFile()),
        catalogTable = catalogTableWithIcebergInfo,
        newMetadata = snapshot.metadata
      )

      var newMetadataPath: String = null
      var lastConvertedVersion: Option[Long] = None
      val events = Log4jUsageLogger.track {
        val (path, version) =
          converter.convertUncommitedTxn(
            txnInfo, attemptDeltaVersion, deltaLog, catalogTableWithIcebergInfo)
        newMetadataPath = path
        lastConvertedVersion = version
      }

      // Verify incremental conversion
      assert(lastConvertedVersion === Some(snapshot.version))
      val icebergTable = new HadoopTables(deltaLog.newDeltaHadoopConf()).load(newMetadataPath)
      val numFilesInIceberg =
        icebergTable.currentSnapshot().summary().get("total-data-files").toInt
      assert(numFilesInIceberg === snapshot.numOfFiles + 1)
      assertDeltaCommitRangeEvent(events, snapshot.version + 1, attemptDeltaVersion)
    }
  }

  test("IcebergConverter convertUncommitedTxn - incremental conversion with conflict resolution") {
    val tableName = "test_incremental_conflict"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      spark.sql(s"INSERT INTO $tableName VALUES (3)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)

      // Do Iceberg conversion for stale Snapshot
      val staleSnapshot = deltaLog.getSnapshotAt(1)
      val converter = new IcebergConverterForTest()
      val staleMetadataPath =
        converter.convertSnapshotAndReturnMetadataPath(staleSnapshot, catalogTable)
      val staleIcebergTable =
        new HadoopTables(deltaLog.newDeltaHadoopConf()).load(staleMetadataPath)
      assert(
        staleIcebergTable.currentSnapshot().summary().get("total-data-files").toInt === 1)

      // Do incremental conversion
      // Simulate the catalogTable having the deltaUniformIceberg properties set
      val catalogTableWithIcebergInfo = catalogTableWithDeltaUniformIceberg(
        catalogTable, staleMetadataPath, staleSnapshot.version)
      val currSnapshot = deltaLog.update()
      val attemptDeltaVersion = currSnapshot.version + 1
      val txnInfo = constructDummyTxnInfo(
        version = attemptDeltaVersion,
        readSnapshot = staleSnapshot,
        newActions = Seq(constructDummyAddFile()),
        catalogTable = catalogTableWithIcebergInfo,
        newMetadata = staleSnapshot.metadata
      )
      var newMetadataPath: String = null
      var lastConvertedVersion: Option[Long] = None
      val events = Log4jUsageLogger.track {
        val (path, version) =
          converter.convertUncommitedTxn(
            txnInfo, attemptDeltaVersion, deltaLog, catalogTableWithIcebergInfo)
        newMetadataPath = path
        lastConvertedVersion = version
      }

      // Verify incremental conversion
      assert(lastConvertedVersion === Some(staleSnapshot.version))
      val icebergTable = new HadoopTables(deltaLog.newDeltaHadoopConf()).load(newMetadataPath)
      val numFilesInIceberg =
        icebergTable.currentSnapshot().summary().get("total-data-files").toInt
      assert(numFilesInIceberg === currSnapshot.numOfFiles + 1)
      assertDeltaCommitRangeEvent(events, staleSnapshot.version + 1, attemptDeltaVersion)
    }
  }

  test("rebased OPTIMIZE that adds the table's first DV is an Iceberg overwrite") {
    // Rebased OPTIMIZE where the concurrent DELETE dropped a whole input file, so the table holds
    // no DV at all when OPTIMIZE adds one to its compacted output.
    val tableName = "test_optimize_first_dv"
    withTable(tableName) {
      withSQLConf(
          DeltaSQLConf.DELTA_UNIFORM_ICEBERG_TABLE_V3_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "true") {
        spark.sql(
          s"""CREATE TABLE $tableName (id BIGINT, data STRING) USING DELTA
             |TBLPROPERTIES (
             |  'delta.columnMapping.mode' = 'name',
             |  'delta.enableIcebergCompatV3' = 'true',
             |  'delta.universalFormat.enabledFormats' = 'iceberg',
             |  'delta.enableDeletionVectors' = 'true'
             |)""".stripMargin)
        // The first file holds only the row the DELETE removes, so the DELETE drops the entire
        // file rather than writing a DV for it.
        spark.sql(s"INSERT INTO $tableName VALUES (1, 'a')")
        spark.sql(s"INSERT INTO $tableName VALUES (2, 'b'), (3, 'c')")
        spark.sql(s"INSERT INTO $tableName VALUES (4, 'd'), (5, 'e')")
        spark.sql(s"INSERT INTO $tableName VALUES (6, 'f'), (7, 'g')")
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))
        assert(deltaLog.update().numOfFiles === 4)

        spark.sql(s"DELETE FROM $tableName WHERE id = 1")
        checkAnswer(
          spark.table(tableName),
          Seq(Row(2L, "b"), Row(3L, "c"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f"), Row(7L, "g")))
        val files = deltaLog.update().allFiles.collect()
        assert(files.length === 3, "Expected DELETE to drop one of the four files")
        assert(files.forall(_.deletionVector == null), "Expected DELETE to write no DV")

        // The compacted output still physically holds the deleted row, masked by a new DV, while
        // none of the removed files carries one.
        val operation = convertRebasedOptimize(
          tableName, addedDeletionVector = writeDV(deltaLog, RoaringBitmapArray(0L)))
        assert(operation === "overwrite")
      }
    }
  }

  test("rebased OPTIMIZE that masks more rows than it removes is an Iceberg overwrite") {
    // Rebased OPTIMIZE where the concurrent DELETE dropped one input file and put a DV on another,
    // so the compacted output masks two rows while the commit only removes a one-row DV.
    val tableName = "test_optimize_greater_added_dv_cardinality"
    withTable(tableName) {
      withSQLConf(
          DeltaSQLConf.DELTA_UNIFORM_ICEBERG_TABLE_V3_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "true") {
        spark.sql(
          s"""CREATE TABLE $tableName (id BIGINT, data STRING) USING DELTA
             |TBLPROPERTIES (
             |  'delta.columnMapping.mode' = 'name',
             |  'delta.enableIcebergCompatV3' = 'true',
             |  'delta.universalFormat.enabledFormats' = 'iceberg',
             |  'delta.enableDeletionVectors' = 'true'
             |)""".stripMargin)
        spark.sql(s"INSERT INTO $tableName VALUES (1, 'a')")
        spark.sql(s"INSERT INTO $tableName VALUES (2, 'b'), (3, 'c')")
        spark.sql(s"INSERT INTO $tableName VALUES (4, 'd'), (5, 'e')")
        spark.sql(s"INSERT INTO $tableName VALUES (6, 'f'), (7, 'g')")
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))
        assert(deltaLog.update().numOfFiles === 4)

        spark.sql(s"DELETE FROM $tableName WHERE id IN (1, 2)")
        checkAnswer(
          spark.table(tableName),
          Seq(Row(3L, "c"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f"), Row(7L, "g")))
        val dvCardinalities = deltaLog.update().allFiles.collect()
          .filter(_.deletionVector != null).map(_.deletionVector.cardinality)
        assert(dvCardinalities === Array(1L), "Expected the DELETE to leave a single one-row DV")

        val operation = convertRebasedOptimize(
          tableName, addedDeletionVector = writeDV(deltaLog, RoaringBitmapArray(0L, 1L)))
        assert(operation === "overwrite")
      }
    }
  }

  test("OPTIMIZE that materializes a removed DV stays an Iceberg replace") {
    val tableName = "test_optimize_removed_dv_only"
    withTable(tableName) {
      withSQLConf(
          DeltaSQLConf.DELTA_UNIFORM_ICEBERG_TABLE_V3_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "true") {
        spark.sql(
          s"""CREATE TABLE $tableName (id BIGINT, data STRING) USING DELTA
             |TBLPROPERTIES (
             |  'delta.columnMapping.mode' = 'name',
             |  'delta.enableIcebergCompatV3' = 'true',
             |  'delta.universalFormat.enabledFormats' = 'iceberg',
             |  'delta.enableDeletionVectors' = 'true'
             |)""".stripMargin)
        spark.sql(s"INSERT INTO $tableName VALUES (1, 'a'), (2, 'b')")
        spark.sql(s"INSERT INTO $tableName VALUES (3, 'c'), (4, 'd')")
        spark.sql(s"INSERT INTO $tableName VALUES (5, 'e'), (6, 'f')")
        assert(DeltaLog.forTable(spark, TableIdentifier(tableName)).update().numOfFiles === 3)

        spark.sql(s"DELETE FROM $tableName WHERE id = 1")
        checkAnswer(
          spark.table(tableName),
          Seq(Row(2L, "b"), Row(3L, "c"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f")))
        val files = DeltaLog.forTable(spark, TableIdentifier(tableName)).update()
          .allFiles.collect()
        assert(files.count(_.deletionVector != null) === 1)

        // Compacting the DV-bearing file drops the masked row from the output, so the commit
        // removes a DV without adding one.
        val operation = convertRebasedOptimize(tableName, addedDeletionVector = null)
        assert(operation === "replace")
      }
    }
  }

  test("OPTIMIZE that carries over an unchanged DV stays an Iceberg replace") {
    // Boundary case of the DV-cardinality comparison: a clustering OPTIMIZE rebased on a partial
    // DELETE re-masks exactly the rows the removed DV masked.
    val tableName = "test_optimize_equal_dv_cardinality"
    withTable(tableName) {
      withSQLConf(
          DeltaSQLConf.DELTA_UNIFORM_ICEBERG_TABLE_V3_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "true") {
        spark.sql(
          s"""CREATE TABLE $tableName (id BIGINT, data STRING) USING DELTA
             |TBLPROPERTIES (
             |  'delta.columnMapping.mode' = 'name',
             |  'delta.enableIcebergCompatV3' = 'true',
             |  'delta.universalFormat.enabledFormats' = 'iceberg',
             |  'delta.enableDeletionVectors' = 'true'
             |)""".stripMargin)
        spark.sql(s"INSERT INTO $tableName VALUES (1, 'a'), (2, 'b')")
        spark.sql(s"INSERT INTO $tableName VALUES (3, 'c'), (4, 'd')")
        spark.sql(s"INSERT INTO $tableName VALUES (5, 'e'), (6, 'f')")
        spark.sql(s"INSERT INTO $tableName VALUES (7, 'g'), (8, 'h')")
        assert(DeltaLog.forTable(spark, TableIdentifier(tableName)).update().numOfFiles === 4)

        spark.sql(s"DELETE FROM $tableName WHERE id = 1")
        checkAnswer(
          spark.table(tableName),
          Seq(Row(2L, "b"), Row(3L, "c"), Row(4L, "d"), Row(5L, "e"), Row(6L, "f"), Row(7L, "g"),
            Row(8L, "h")))
        val files = DeltaLog.forTable(spark, TableIdentifier(tableName)).update()
          .allFiles.collect()
        val dvFile = files.find(_.deletionVector != null).getOrElse {
          fail("Expected a DV-bearing input file")
        }

        val operation =
          convertRebasedOptimize(tableName, addedDeletionVector = dvFile.deletionVector)
        assert(operation === "replace")
      }
    }
  }

  /** Reads the data map from the first usage record matching the given opType. */
  private def firstEventData(
      events: Seq[com.databricks.spark.util.UsageRecord],
      opType: String): Map[String, Any] = {
    val matched = filterUsageRecords(events, opType)
    assert(matched.nonEmpty, s"Expected at least one $opType event")
    JsonUtils.fromJson[Map[String, Any]](matched.head.blob)
  }

  test("convertActions success event reports latestVersion and per-commit version separately") {
    val tableName = "test_convert_actions_event"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)

      // Full conversion first to seed the Iceberg metadata.
      val converter = new IcebergConverterForTest()
      val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)

      // Incremental conversion of a single new AddFile (append-only -> success).
      val catalogTableWithIcebergInfo =
        catalogTableWithDeltaUniformIceberg(catalogTable, metadataPath, snapshot.version)
      val attemptDeltaVersion = snapshot.version + 1
      val txnInfo = constructDummyTxnInfo(
        version = attemptDeltaVersion,
        readSnapshot = snapshot,
        newActions = Seq(constructDummyAddFile()),
        catalogTable = catalogTableWithIcebergInfo,
        newMetadata = snapshot.metadata
      )

      val events = Log4jUsageLogger.track {
        converter.convertUncommitedTxn(
          txnInfo, attemptDeltaVersion, deltaLog, catalogTableWithIcebergInfo)
      }

      val data = firstEventData(events, "delta.iceberg.conversion.convertActions")
      // New key: the latest snapshot being targeted.
      assert(data.contains("latestVersion"),
        "convertActions event should contain latestVersion")
      assert(data("latestVersion").toString === attemptDeltaVersion.toString)
      // Existing key now carries the per-commit version that was converted, not the head.
      assert(data("version").toString === attemptDeltaVersion.toString)
      // Renamed from commitInfo -> operation.
      assert(data("operation").toString === "WRITE",
        "convertActions event should contain operation (renamed from commitInfo)")
      assert(!data.contains("commitInfo"),
        "convertActions event should no longer contain the old commitInfo key")
      assert(data.contains("txnHelper"))
    }
  }

  test("unsupportedActions failure event reports offendingVersion and renamed keys") {
    val tableName = "test_unsupported_actions_event"
    withTable(tableName) {
      spark.sql(
        s"""CREATE TABLE $tableName (id INT) USING DELTA
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.enableIcebergCompatV2' = 'true',
           |  'delta.universalFormat.enabledFormats' = 'iceberg'
           |)""".stripMargin)
      spark.sql(s"INSERT INTO $tableName VALUES (1)")
      spark.sql(s"INSERT INTO $tableName VALUES (2)")
      val tableId = TableIdentifier(tableName)
      val deltaLog = DeltaLog.forTable(spark, tableId)
      val snapshot = deltaLog.update()
      val catalogTable = spark.sessionState.catalog.getTableMetadata(tableId)

      // Full conversion first to seed the Iceberg metadata.
      val converter = new IcebergConverterForTest()
      val metadataPath = converter.convertSnapshotAndReturnMetadataPath(snapshot, catalogTable)

      // Incremental conversion of an add-only commit with a *mix* of dataChange values
      // (one true, one false) -> dataChange=Some -> unsupported combination of actions.
      val catalogTableWithIcebergInfo =
        catalogTableWithDeltaUniformIceberg(catalogTable, metadataPath, snapshot.version)
      val attemptDeltaVersion = snapshot.version + 1
      val txnInfo = constructDummyTxnInfo(
        version = attemptDeltaVersion,
        readSnapshot = snapshot,
        newActions = Seq(
          constructDummyAddFile(path = "s3://path1/dc-true.parquet", dataChange = true),
          constructDummyAddFile(path = "s3://path1/dc-false.parquet", dataChange = false)
        ),
        catalogTable = catalogTableWithIcebergInfo,
        newMetadata = snapshot.metadata
      )

      val events = Log4jUsageLogger.track {
        val ex = intercept[UnsupportedOperationException] {
          converter.convertUncommitedTxn(
            txnInfo, attemptDeltaVersion, deltaLog, catalogTableWithIcebergInfo)
        }
        assert(ex.getMessage.contains(
          "Unsupported combination of actions for incremental conversion"))
      }

      val data = firstEventData(events, "delta.iceberg.conversion.unsupportedActions")
      // New key: the actual failing commit version (was not reported before this change).
      assert(data.contains("offendingVersion"),
        "unsupportedActions event should contain offendingVersion")
      assert(data("offendingVersion").toString === attemptDeltaVersion.toString)
      // Renamed from version -> latestVersion.
      assert(data.contains("latestVersion"),
        "unsupportedActions event should contain latestVersion (renamed from version)")
      assert(!data.contains("version"),
        "unsupportedActions event should no longer contain the old version key")
      // Renamed from commitInfo -> operation.
      assert(data("operation").toString === "WRITE",
        "unsupportedActions event should contain operation (renamed from commitInfo)")
      assert(!data.contains("commitInfo"),
        "unsupportedActions event should no longer contain the old commitInfo key")
      // The classification that triggered the failure.
      assert(data("hasAdd").toString === "true")
      assert(data("hasRemove").toString === "false")
      assert(data("dataChange").toString === "Some")
    }
  }
}
