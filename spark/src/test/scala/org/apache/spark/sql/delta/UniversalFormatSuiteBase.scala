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

package org.apache.spark.sql.delta

import org.apache.spark.sql.delta.skipping.clustering.ClusteringColumnInfo
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.Utils.try_element_at
import org.apache.hadoop.fs.Path
import org.apache.parquet.hadoop.ParquetFileReader

import org.apache.spark.sql.{DataFrameWriter, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.test.SQLTestUtils

trait UniversalFormatTestHelper {
  val allCompatObjects: Seq[IcebergCompatBase] =
    Seq(
      IcebergCompatV1,
      IcebergCompatV2
    )
  def compatObjectFromVersion(version: Int): IcebergCompatBase =
    allCompatObjects(version - 1)

  def getCompatVersionOtherThan(version: Int): Int = {
    val targetVersion = getCompatVersionsOtherThan(version).head
    assert(targetVersion != version)
    targetVersion
  }

  def getCompatVersionsOtherThan(version: Int): Seq[Int] = {
    allCompatObjects
      .filter(_.version != version)
      .map(_.version.toInt)
  }
}

trait UniversalFormatSuiteBase extends IcebergCompatUtilsBase
  with UniversalFormatTestHelper {

  protected def assertUniFormIcebergProtocolAndProperties(
      tableId: String, compatVersion: Int = compatVersion): Unit = {
    assertIcebergCompatProtocolAndProperties(tableId, compatObjectFromVersion(compatVersion))

    val snapshot = DeltaLog.forTable(spark, TableIdentifier(tableId)).update()
    assert(UniversalFormat.icebergEnabled(snapshot.metadata))
  }

  protected def getDfWriter(
      colName: String,
      mode: String,
      enableUniform: Boolean = true): DataFrameWriter[Row] = {
    var df = spark.range(10)
      .toDF(colName)
      .write
      .mode(mode)
      .format("delta")
    df = if (mode == "overwrite") df.option("overwriteSchema", "true") else df
    if (enableUniform) {
      df.option(s"delta.enableIcebergCompatV$compatVersion", "true")
      df.option("delta.universalFormat.enabledFormats", "iceberg")
    } else {
      df
    }
  }

  protected def assertAddFileIcebergCompatVersion(
      snapshot: Snapshot,
      icebergCompatVersion: Int,
      count: Int): Unit = {
    val addFilesWithTagCount = snapshot.allFiles
      .select("tags")
      .where(try_element_at(col("tags"), AddFile.Tags.ICEBERG_COMPAT_VERSION.name)
        === s"$icebergCompatVersion")
      .count()
    assert(addFilesWithTagCount == count)
  }

  protected def runReorgTableForUpgradeUniform(
      tableId: String,
      icebergCompatVersion: Int = compatVersion): Unit = {
    executeSql(s"""
           | REORG TABLE $tableId APPLY
           | (UPGRADE UNIFORM (ICEBERG_COMPAT_VERSION = $icebergCompatVersion))
           |""".stripMargin)
  }

  protected def checkFileNotRewritten(
      prevSnapshot: Snapshot,
      currSnapshot: Snapshot): Unit = {
    val prevFiles = prevSnapshot.allFiles.collect().map(f => (f.path, f.modificationTime))
    val currFiles = currSnapshot.allFiles.collect().map(f => (f.path, f.modificationTime))

    val unchangedFiles = currFiles.filter { case (path, time) =>
      prevFiles.find(_._1 == path).exists(_._2 == time)
    }
    assert(unchangedFiles.length == currFiles.length)
  }

  test("create new UniForm table while manually enabling IcebergCompat") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
               |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
               |  'delta.universalFormat.enabledFormats' = 'iceberg',
               |  'delta.enableIcebergCompatV$compatVersion' = 'true',
               |  'delta.minReaderVersion' = $r,
               |  'delta.minWriterVersion' = $w
               |)""".stripMargin)

        assertUniFormIcebergProtocolAndProperties(id)
      }
    }
  }

  test("create new UniForm table while manually enabling IcebergCompat with no rw version") {
    withTempTableAndDir { case (id, _) =>
      executeSql(s"""
             |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
             |  'delta.universalFormat.enabledFormats' = 'iceberg',
             |  'delta.enableIcebergCompatV$compatVersion' = 'true'
             |)""".stripMargin)
      assertUniFormIcebergProtocolAndProperties(id)
    }
  }

  test("create new UniForm table via clone") {
    withTempTableAndDir { case (id, loc) =>
      executeSql(s"""
              |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
              | 'delta.columnMapping.mode' = 'name')
              | """.stripMargin)
      executeSql(s"""
              |INSERT INTO $id values (1) """.stripMargin)
      withTempTableAndDir { case (cloneId, _) =>
        executeSql(s"""
              |CREATE TABLE $cloneId SHALLOW CLONE $id TBLPROPERTIES (
              |  'delta.universalFormat.enabledFormats' = 'iceberg',
              |  'delta.enableIcebergCompatV$compatVersion' = 'true',
              |  'delta.columnMapping.mode' = 'name'
              |) """.stripMargin)
        assertUniFormIcebergProtocolAndProperties(cloneId)
      }
    }
  }

  test("enable UniForm on existing table with IcebergCompat enabled") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
               |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
               |  'delta.minReaderVersion' = $r,
               |  'delta.minWriterVersion' = $w,
               |  'delta.enableIcebergCompatV$compatVersion' = true
               |)""".stripMargin)

        executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
          s"('delta.universalFormat.enabledFormats' = 'iceberg')")

        assertUniFormIcebergProtocolAndProperties(id)
      }
    }
  }

  test("enable UniForm on existing table without IcebergCompat") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
          |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
          |  'delta.minReaderVersion' = $r,
          |  'delta.minWriterVersion' = $w
          |)""".stripMargin)

        executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
          s"('delta.universalFormat.enabledFormats' = 'iceberg'," +
          s" 'delta.columnMapping.mode' = 'name', " +
          s" 'delta.enableIcebergCompatV$compatVersion' = true) ")

        assertUniFormIcebergProtocolAndProperties(id)
      }
    }
  }

  test("enable UniForm on existing table with ColumnMapping") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
          |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
          |  'delta.minReaderVersion' = $r,
          |  'delta.minWriterVersion' = $w,
          |  'delta.columnMapping.mode' = 'name'
          |)""".stripMargin)

        executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
          s"('delta.universalFormat.enabledFormats' = 'iceberg'," +
          s" 'delta.enableIcebergCompatV$compatVersion' = true) ")
        assertUniFormIcebergProtocolAndProperties(id)
      }
    }
  }

  test("enable UniForm on existing table but IcebergCompat isn't enabled - fail") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
               |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
               |  'delta.minReaderVersion' = $r,
               |  'delta.minWriterVersion' = $w,
               |  'delta.enableIcebergCompatV$compatVersion' = false,
               |  'delta.feature.icebergCompatV$compatVersion' = 'supported'
               |)""".stripMargin)

        val e = intercept[DeltaUnsupportedOperationException] {
          executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
            s"('delta.universalFormat.enabledFormats' = 'iceberg')")
        }
        assert(e.getErrorClass === "DELTA_UNIVERSAL_FORMAT_VIOLATION.ICEBERG_COMPAT_REQUIRED")
      }
    }
  }

  test("disabling UniForm will not disable IcebergCompat") {
    withTempTableAndDir { case (id, _) =>
      executeSql(
        s"""
           |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
           |  'delta.universalFormat.enabledFormats' = 'iceberg',
           |  'delta.enableIcebergCompatV$compatVersion' = 'true'
           |)""".stripMargin)

      assertUniFormIcebergProtocolAndProperties(id)

      executeSql(s"ALTER TABLE $id UNSET TBLPROPERTIES ('delta.universalFormat.enabledFormats')")

      assert(getProperties(id)(s"delta.enableIcebergCompatV$compatVersion").toBoolean)
    }
  }

  test("disabling IcebergCompat will disable UniForm if enabled") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
               |CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
               |  'delta.minReaderVersion' = $r,
               |  'delta.minWriterVersion' = $w,
               |  'delta.universalFormat.enabledFormats' = 'iceberg',
               |  'delta.enableIcebergCompatV$compatVersion' = true
               |)""".stripMargin)
        var tableprops = getProperties(id)
        assert(tableprops("delta.universalFormat.enabledFormats") === "iceberg")
        assert(tableprops(s"delta.enableIcebergCompatV$compatVersion").toBoolean)

        executeSql(s"""
               |ALTER TABLE $id SET TBLPROPERTIES (
               |'delta.enableIcebergCompatV$compatVersion' = false)
               |""".stripMargin)

        tableprops = getProperties(id)
        assert(!tableprops.contains("delta.universalFormat.enabledFormats"))
        assert(!tableprops(s"delta.enableIcebergCompatV$compatVersion").toBoolean)
      }
    }
  }

  test("V1 saveAsTable overwrite preserves Delta-log-only IcebergCompat property") {
    withTempTableAndDir { case (id, _) =>
      executeSql(s"""CREATE TABLE $id (id INT, name STRING) USING DELTA TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name')""")
      executeSql(s"INSERT INTO $id VALUES (1, 'a')")
      executeSql(
        s"ALTER TABLE $id SET TBLPROPERTIES ('delta.enableIcebergCompatV$compatVersion' = 'true')")

      // The overwrite does not re-pass enableIcebergCompatV$compatVersion, so it lives only in the
      // Delta log. The write should still succeed and preserve it.
      spark.sql("SELECT 2 AS id, 'b' AS name").write
        .format("delta").mode("overwrite").saveAsTable(id)

      assert(getProperties(id).get(s"delta.enableIcebergCompatV$compatVersion") === Some("true"))
    }
  }
}

trait UniFormWithIcebergCompatV1SuiteBase extends UniversalFormatSuiteBase {
  protected override val compatObject: IcebergCompatBase = IcebergCompatV1

  test("enable UniForm and V1 on existing table") {
    withTempTableAndDir { case (id, loc) =>
      executeSql(s"CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc")

      executeSql(s"""
             |ALTER TABLE $id SET TBLPROPERTIES (
             |  'delta.minReaderVersion' = 2,
             |  'delta.minWriterVersion' = 5,
             |  'delta.universalFormat.enabledFormats' = 'iceberg',
             |  'delta.enableIcebergCompatV1' = true,
             |  'delta.columnMapping.mode' = 'name'
             |)""".stripMargin)

      assertUniFormIcebergProtocolAndProperties(id)
    }
  }

  test("REORG TABLE for table from icebergCompatVx to icebergCompatV1, should skip rewrite") {
    getCompatVersionsOtherThan(1).foreach(originalVersion => {
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""
               | CREATE TABLE $id (ID INT) USING DELTA TBLPROPERTIES (
               |  'delta.universalFormat.enabledFormats' = 'iceberg',
               |  'delta.enableIcebergCompatV$originalVersion' = 'true'
               |)
               | """.stripMargin)
        executeSql(s"""
               | INSERT INTO TABLE $id (ID)
               | VALUES (1),(2),(3),(4),(5),(6),(7)""".stripMargin)
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
        val snapshot = deltaLog.update()
        assertAddFileIcebergCompatVersion(
          snapshot, icebergCompatVersion = originalVersion, count = 1)

        runReorgTableForUpgradeUniform(id, icebergCompatVersion = 1)
        val updatedSnapshot = deltaLog.update()
        assert(updatedSnapshot.getProperties("delta.enableIcebergCompatV1") === "true")
        assertAddFileIcebergCompatVersion(
          deltaLog.update(), icebergCompatVersion = originalVersion, count = 1)
        checkFileNotRewritten(snapshot, updatedSnapshot)
      }
    })
  }
}

trait UniFormWithIcebergCompatV2SuiteBase extends UniversalFormatSuiteBase {
  override val compatObject: IcebergCompatBase = IcebergCompatV2

  test("can downgrade from V2 to V1 with ALTER with UniForm enabled") {
    withTempTableAndDir {
      case (id, loc) =>
        executeSql(s"""
               |CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc TBLPROPERTIES (
               |  'delta.enableIcebergCompatV2' = 'true',
               |  'delta.universalFormat.enabledFormats' = 'iceberg'
               |)""".stripMargin)
        executeSql(s"""
               |ALTER TABLE $id SET TBLPROPERTIES (
               |  'delta.enableIcebergCompatV1' = true,
               |  'delta.enableIcebergCompatV2' = false
               |)""".stripMargin)
        assertUniFormIcebergProtocolAndProperties(id, 1)
    }
  }

  test("REORG TABLE for table from icebergCompatVx to icebergCompatV2") {
    val originalVersion = 1
    withTempTableAndDir { case (id, loc) =>
      executeSql(s"""
           | CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc TBLPROPERTIES (
           |  'delta.universalFormat.enabledFormats' = 'iceberg',
           |  'delta.enableIcebergCompatV$originalVersion' = 'true'
           |)""".stripMargin)
      executeSql(s"""
           | INSERT INTO TABLE $id (ID)
           | VALUES (1),(2),(3),(4),(5),(6),(7)""".stripMargin)
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
      val snapshot1 = deltaLog.update()
      assert(snapshot1.allFiles.collect().nonEmpty)
      assertAddFileIcebergCompatVersion(snapshot1, icebergCompatVersion = 2, count = 0)

      runReorgTableForUpgradeUniform(id, icebergCompatVersion = 2)
      val snapshot2 = deltaLog.update()
      assert(snapshot2.getProperties("delta.enableIcebergCompatV2") === "true")
      assert(snapshot2.getProperties("delta.enableDeletionVectors") === "false")
      assertAddFileIcebergCompatVersion(snapshot2, icebergCompatVersion = 2, count = 1)
    }
  }

  test(
    "REORG TABLE: new files would have ICEBERG_COMPAT_VERSION tag if enableIcebergCompat is on") {
    withTempTableAndDir { case (id, loc) =>
      executeSql(
        s"""
           | CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc TBLPROPERTIES (
           | 'delta.columnMapping.mode' = 'name'
           |)
           | """.stripMargin)
      executeSql(
        s"""
           | INSERT INTO TABLE $id (ID)
           | VALUES (1),(2),(3),(4),(5),(6),(7)""".stripMargin)
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
      val txn = deltaLog.startTransaction()
      val metadata = txn.metadata
      val enableIcebergCompatConf = Map(
        DeltaConfigs.ICEBERG_COMPAT_V1_ENABLED.key -> "false",
        DeltaConfigs.ICEBERG_COMPAT_V2_ENABLED.key -> "true")
      val newMetadata = metadata.copy(
        configuration = metadata.configuration ++ enableIcebergCompatConf)
      txn.updateMetadata(newMetadata)
      txn.commit(
        Nil,
        DeltaOperations.UpgradeUniformProperties(enableIcebergCompatConf)
      )
      assertAddFileIcebergCompatVersion(
        deltaLog.update(), icebergCompatVersion = 2, count = 0)

      // The new file would have the ICEBERG_COMPAT_VERSION tag while the exist files would not
      executeSql(s"""
             | INSERT INTO TABLE $id (ID)
             | VALUES (8),(9),(10)""".stripMargin)
      assertAddFileIcebergCompatVersion(
        deltaLog.update(), icebergCompatVersion = 2, count = 1)

      // After REORG TABLE command, all the exist files would have ICEBERG_COMPAT_VERSION tag
      runReorgTableForUpgradeUniform(id, 2)
      val finalSnapshot = deltaLog.update()
      assert(finalSnapshot.getProperties("delta.enableIcebergCompatV2") === "true")
      assertAddFileIcebergCompatVersion(finalSnapshot, icebergCompatVersion = 2, count = 2)
    }
  }
}

trait UniversalFormatMiscSuiteBase extends IcebergCompatUtilsBase with UniversalFormatTestHelper {
  test("enforceInvariantsAndDependenciesForCTAS") {
    withTempTableAndDir { case (id, _) =>
      executeSql(s"CREATE TABLE $id (id INT) USING DELTA")
      val (_, snapshot) = DeltaLog.forTableWithSnapshot(spark, TableIdentifier(id))
      val catalogTable = spark.sessionState.catalog.getTableMetadata(TableIdentifier(id))
      var configurationUnderTest = Map("dummykey1" -> "dummyval1", "dummykey2" -> "dummyval2")
      // The enforce is not lossy. It will do nothing if there is no Universal related key.

      def getUpdatedConfiguration(conf: Map[String, String]): Map[String, String] =
        UniversalFormat.enforceDependenciesInConfiguration(spark,
            catalogTable = catalogTable, conf, snapshot)

      var updatedConfiguration = getUpdatedConfiguration(configurationUnderTest)
      assert(configurationUnderTest == configurationUnderTest)

      configurationUnderTest = Map(
        "delta.universalFormat.enabledFormats" -> "iceberg",
        "dummykey" -> "dummyvalue"
      )
      val e = intercept[DeltaUnsupportedOperationException] {
        updatedConfiguration = getUpdatedConfiguration(configurationUnderTest)
      }
      assert(e.getErrorClass == "DELTA_UNIVERSAL_FORMAT_VIOLATION.ICEBERG_COMPAT_REQUIRED")

      for (icv <- allCompatObjects.map(_.version)) {
        configurationUnderTest = Map(
          s"delta.enableIcebergCompatV$icv" -> "true",
          "delta.universalFormat.enabledFormats" -> "iceberg",
          "dummykey" -> "dummyvalue"
        )
        updatedConfiguration = getUpdatedConfiguration(configurationUnderTest)

        assert(updatedConfiguration.size == 6)
        assert(updatedConfiguration("dummykey") == "dummyvalue")
        assert(updatedConfiguration("delta.universalFormat.enabledFormats") == "iceberg")
        assert(updatedConfiguration("delta.columnMapping.mode") == "name")
        assert(updatedConfiguration(s"delta.enableIcebergCompatV$icv") == "true")
        assert(updatedConfiguration("delta.columnMapping.maxColumnId") == "1")
        assert(updatedConfiguration(
          DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key) == "true")

        configurationUnderTest = Map(
          s"delta.enableIcebergCompatV$icv" -> "true",
          "delta.universalFormat.enabledFormats" -> "iceberg",
          "dummykey" -> "dummyvalue",
          "delta.columnMapping.mode" -> "id"
        )
        updatedConfiguration = getUpdatedConfiguration(configurationUnderTest)
          assert(updatedConfiguration.size == 6)
          assert(updatedConfiguration("delta.columnMapping.maxColumnId") == "1")
        assert(updatedConfiguration(
          DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key) == "true")
        assert(updatedConfiguration("dummykey") == "dummyvalue")
        assert(updatedConfiguration("delta.columnMapping.mode") == "id")
        assert(updatedConfiguration("delta.universalFormat.enabledFormats") == "iceberg")
        assert(updatedConfiguration(s"delta.enableIcebergCompatV$icv") == "true")
      }
    }
  }

  test("enforceDependenciesInConfiguration preserves existing atomic guard property") {
    withTempTableAndDir { case (id, _) =>
      executeSql(s"CREATE TABLE $id (id INT) USING DELTA")
      val catalogTable = spark.sessionState.catalog.getTableMetadata(TableIdentifier(id))

      def getConfig: Map[String, String] = {
        val (_, snapshot) = DeltaLog.forTableWithSnapshot(spark, TableIdentifier(id))
        UniversalFormat.enforceDependenciesInConfiguration(
          spark, catalogTable,
          Map(DeltaConfigs.ICEBERG_COMPAT_V2_ENABLED.key -> "true"),
          snapshot
        )
      }

      // Case 1: snapshot has no guard -> auto-set to "true"
      assert(getConfig.get(
        DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key).contains("true"))

      // Case 2: snapshot has guard = false -> preserve false
      executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
        s"('${DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key}' = 'false')")
      assert(getConfig.get(
        DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key).contains("false"))

      // Case 3: snapshot has guard = true -> preserve true
      executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
        s"('${DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key}' = 'true')")
      assert(getConfig.get(
        DeltaConfigs.ICEBERG_ATOMIC_CONVERSION_SUPPORTED.key).contains("true"))
    }
  }

  test("V1 saveAsTable overwrite preserves Delta-log-only IcebergCompatV3 property") {
    withSQLConf(DeltaSQLConf.DELTA_UNIFORM_ICEBERG_TABLE_V3_ENABLED.key -> "true") {
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""CREATE TABLE $id (id INT, name STRING) USING DELTA TBLPROPERTIES (
          'delta.columnMapping.mode' = 'name')""")
        executeSql(s"INSERT INTO $id VALUES (1, 'a')")
        executeSql(s"ALTER TABLE $id SET TBLPROPERTIES ('delta.enableIcebergCompatV3' = 'true')")
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
        val before = deltaLog.update()

        // The overwrite does not re-pass enableIcebergCompatV3, so it lives only in the Delta log.
        // The write should still succeed and preserve it.
        spark.sql("SELECT 2 AS id, 'b' AS name").write
          .format("delta").mode("overwrite").saveAsTable(id)

        assert(getProperties(id).get("delta.enableIcebergCompatV3") === Some("true"))
        assert(deltaLog.update().protocol === before.protocol)
        checkAnswer(spark.table(id), Seq(Row(2, "b")))
      }
    }
  }

  /**
   * Creates a clustered UniForm table with rows (1, a) and (2, old) whose protocol supports
   * deletion vectors while their writes are disabled, and returns its snapshot.
   */
  private def createUniFormTableWithDeletionVectorsDisabled(id: String): Snapshot = {
    executeSql(s"""CREATE TABLE $id (id INT, name STRING) USING DELTA CLUSTER BY (id)
      TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name', 'delta.enableDeletionVectors' = 'true')""")
    executeSql(s"INSERT INTO $id VALUES (1, 'a'), (2, 'old')")
    executeSql(s"ALTER TABLE $id SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'false')")
    // Initialize the atomic conversion guard before comparing properties across overwrite.
    executeSql(s"""ALTER TABLE $id SET TBLPROPERTIES (
      'delta.enableIcebergCompatV2' = 'true',
      'delta.universalFormat.enabledFormats' = 'iceberg',
      'delta.universalFormat.iceberg.atomicConversion.supported' = 'true')""")
    DeltaLog.forTable(spark, TableIdentifier(id)).update()
  }

  /** Asserts that an overwrite kept the table definition of `before` and left `expected`. */
  private def assertOverwriteKeptTable(id: String, before: Snapshot, expected: Seq[Row]): Unit = {
    val after = DeltaLog.forTable(spark, TableIdentifier(id)).update()
    assert(after.metadata.configuration === before.metadata.configuration)
    assert(after.protocol === before.protocol)
    assert(ClusteringColumnInfo.extractLogicalNames(after) === Seq("id"))
    checkAnswer(spark.table(id), expected)
  }

  Seq(false, true).foreach { replaceWhere =>
    test("V1 saveAsTable overwrite keeps deletion vectors disabled on a UniForm table: " +
        s"replaceWhere=$replaceWhere") {
      withTempTableAndDir { case (id, _) =>
        val before = createUniFormTableWithDeletionVectorsDisabled(id)

        // This writer property is not persisted by an overwrite of an existing table.
        val writer = spark.sql("SELECT 2 AS id, 'b' AS name").write
          .format("delta").mode("overwrite")
          .option("delta.enableDeletionVectors", "true")
        if (replaceWhere) {
          writer.option("replaceWhere", "id = 2").clusterBy("id")
        }
        writer.saveAsTable(id)

        val expected = if (replaceWhere) Seq(Row(1, "a"), Row(2, "b")) else Seq(Row(2, "b"))
        assertOverwriteKeptTable(id, before, expected)
      }
    }
  }

  Seq(true, false).foreach { skipCheck =>
    test("V1 saveAsTable overwrite of an existing table checks the writer's properties before " +
        s"the write only with the skip conf off: skipWriterConfigCheck=$skipCheck") {
      withTempTableAndDir { case (id, _) =>
        val before = createUniFormTableWithDeletionVectorsDisabled(id)
        val skipConf =
          DeltaSQLConf.DELTA_UNIFORM_V1_SAVE_AS_TABLE_OVERWRITE_SKIP_WRITER_CONFIG_CHECK_ENABLED
        withSQLConf(skipConf.key -> skipCheck.toString) {
          def overwrite(): Unit = spark.sql("SELECT 2 AS id, 'b' AS name").write
            .format("delta").mode("overwrite")
            .option("delta.enableDeletionVectors", "true")
            .saveAsTable(id)
          if (skipCheck) {
            overwrite()
            assertOverwriteKeptTable(id, before, Seq(Row(2, "b")))
          } else {
            // The check runs on the snapshot's properties merged with the writer's, and rejects
            // the writer option before any file is written.
            val error = intercept[DeltaUnsupportedOperationException] { overwrite() }
            checkError(
              exception = error,
              condition = "DELTA_ICEBERG_COMPAT_VIOLATION.DELETION_VECTORS_SHOULD_BE_DISABLED",
              parameters = Map("version" -> "2"))
            val after = DeltaLog.forTable(spark, TableIdentifier(id)).update()
            assert(after.version === before.version)
            assertOverwriteKeptTable(id, before, Seq(Row(1, "a"), Row(2, "old")))
          }
        }
      }
    }
  }


  test("V1 saveAsTable overwrite still fails at commit when mergeSchema adds a type that " +
      "IcebergCompatV2 rejects") {
    withTempTableAndDir { case (id, _) =>
      executeSql(s"""CREATE TABLE $id (id INT) USING DELTA TBLPROPERTIES (
        'delta.columnMapping.mode' = 'name',
        'delta.enableDeletionVectors' = 'false',
        'delta.enableIcebergCompatV2' = 'true',
        'delta.universalFormat.enabledFormats' = 'iceberg')""")
      executeSql(s"INSERT INTO $id VALUES (1)")
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
      val before = deltaLog.update()

      // The schema change is committed, so the commit validates it and rejects the write.
      val error = intercept[DeltaUnsupportedOperationException] {
        spark.sql("SELECT 2 AS id, parse_json('1') AS v").write
          .format("delta").mode("overwrite")
          .option("mergeSchema", "true")
          .saveAsTable(id)
      }
      checkError(
        exception = error,
        condition = "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_DATA_TYPE",
        parameters = Map("version" -> "2", "dataType" -> "variant", "schema" -> "(?s).+"),
        matchPVals = true)
      val after = deltaLog.update()
      assert(after.version === before.version)
      assert(after.metadata === before.metadata)
      checkAnswer(spark.table(id), Seq(Row(1)))
    }
  }

  Seq("V1 saveAsTable overwrite", "SQL CTAS").foreach { command =>
    test(s"$command initializes column mapping before writing a new clustered UniForm table") {
      withTempTableAndDir { case (id, _) =>
        // Omit column mapping so that UniForm must initialize it before clustering metadata
        // and data files use the physical column names.
        if (command == "SQL CTAS") {
          executeSql(s"""CREATE TABLE $id USING DELTA CLUSTER BY (id) TBLPROPERTIES (
            'delta.enableIcebergCompatV2' = 'true',
            'delta.universalFormat.enabledFormats' = 'iceberg',
            'delta.enableDeletionVectors' = 'false')
            AS SELECT 1 AS id, 'a' AS name""")
        } else {
          spark.sql("SELECT 1 AS id, 'a' AS name").write
            .format("delta").mode("overwrite").clusterBy("id")
            .option("delta.enableIcebergCompatV2", "true")
            .option("delta.universalFormat.enabledFormats", "iceberg")
            .option("delta.enableDeletionVectors", "false")
            .saveAsTable(id)
        }

        val snapshot = DeltaLog.forTable(spark, TableIdentifier(id)).update()
        assertIcebergCompatProtocolAndProperties(id, IcebergCompatV2)
        assert(UniversalFormat.icebergEnabled(snapshot.metadata))
        assert(snapshot.metadata.configuration.get("delta.enableDeletionVectors") === Some("false"))
        assert(ClusteringColumnInfo.extractLogicalNames(snapshot) === Seq("id"))
        checkAnswer(spark.table(id), Seq(Row(1, "a")))
      }
    }
  }

  Seq(false, true).foreach { writerEnablesUniForm =>
    test("V1 saveAsTable overwrite of a new table applies a default IcebergCompatV2 before the " +
        s"write: writerEnablesUniForm=$writerEnablesUniForm") {
      withTempTableAndDir { case (id, _) =>
        // IcebergCompatV2 comes only from the session default, so the pre-write check must see
        // it to set column mapping before the data files are written.
        withSQLConf(
            DeltaConfigs.ICEBERG_COMPAT_V2_ENABLED.defaultTablePropertyKey -> "true",
            DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "false") {
          val writer = spark.sql("SELECT 1 AS id, 'a' AS name").write
            .format("delta").mode("overwrite")
          if (writerEnablesUniForm) {
            writer.option("delta.universalFormat.enabledFormats", "iceberg")
          }
          writer.saveAsTable(id)
        }

        checkAnswer(spark.table(id), Seq(Row(1, "a")))
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
        val snapshot = deltaLog.update()
        assert(snapshot.metadata.columnMappingMode === NameMapping)
        // The commit sets column mapping either way. The data files use the physical names
        // only if column mapping was set before the write.
        val physicalNames = snapshot.metadata.schema.fields.map(DeltaColumnMapping.getPhysicalName)
        spark.table(id).inputFiles.foreach { file =>
          val fileSchema = ParquetFileReader.readFooter(
            deltaLog.newDeltaHadoopConf(), new Path(file)).getFileMetaData.getSchema
          val fileColumns = (0 until fileSchema.getFieldCount).map(fileSchema.getFieldName)
          assert(physicalNames.toSet.subsetOf(fileColumns.toSet), s"$file has $fileColumns")
        }
        assertIcebergCompatProtocolAndProperties(id, IcebergCompatV2)
        assert(UniversalFormat.icebergEnabled(snapshot.metadata) === writerEnablesUniForm)
      }
    }
  }

  Seq("V2 replace", "V2 createOrReplace", "SQL REPLACE").foreach { command =>
    test(s"$command validates the replacement UniForm properties") {
      withTempTableAndDir { case (id, _) =>
        executeSql(s"""CREATE TABLE $id (id INT, name STRING) USING DELTA TBLPROPERTIES (
          'delta.enableIcebergCompatV2' = 'true',
          'delta.universalFormat.enabledFormats' = 'iceberg',
          'delta.feature.deletionVectors' = 'supported',
          'delta.enableDeletionVectors' = 'false')""")
        executeSql(s"INSERT INTO $id VALUES (1, 'a')")
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(id))
        val before = deltaLog.update()

        val error = intercept[DeltaUnsupportedOperationException] {
          if (command == "SQL REPLACE") {
            executeSql(s"""REPLACE TABLE $id USING DELTA TBLPROPERTIES (
              'delta.enableIcebergCompatV2' = 'true',
              'delta.universalFormat.enabledFormats' = 'iceberg',
              'delta.enableDeletionVectors' = 'true')
              AS SELECT 2 AS id, 'b' AS name""")
          } else {
            val writer = spark.sql("SELECT 2 AS id, 'b' AS name").writeTo(id).using("delta")
              .tableProperty("delta.enableIcebergCompatV2", "true")
              .tableProperty("delta.universalFormat.enabledFormats", "iceberg")
              .tableProperty("delta.enableDeletionVectors", "true")
            if (command == "V2 replace") writer.replace() else writer.createOrReplace()
          }
        }
        checkError(
          exception = error,
          condition = "DELTA_ICEBERG_COMPAT_VIOLATION.DELETION_VECTORS_SHOULD_BE_DISABLED",
          parameters = Map("version" -> "2"))
        val after = deltaLog.update()
        assert(after.version === before.version)
        assert(after.metadata.configuration === before.metadata.configuration)
        checkAnswer(spark.table(id), Seq(Row(1, "a")))
      }
    }
  }

  test("UniForm config validation") {
    Seq("ICEBERG", "iceberg,iceberg", "iceber", "paimon").foreach { invalidConf =>
      withTempTableAndDir { case (id, loc) =>
        val errMsg = intercept[IllegalArgumentException] {
          executeSql(s"""
                 |CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc TBLPROPERTIES (
                 |  'delta.universalFormat.enabledFormats' = '$invalidConf',
                 |  'delta.enableIcebergCompatV1' = 'true',
                 |  'delta.columnMapping.mode' = 'name'
                 |)""".stripMargin)
        }.getMessage
        assert(
          errMsg.contains("Must be a comma-separated list of formats from the list"),
          errMsg
        )
      }
    }
  }

  test("create new UniForm table without manually enabling IcebergCompat - fail") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, loc) =>
        val e = intercept[DeltaUnsupportedOperationException] {
          executeSql(s"""
                 |CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc TBLPROPERTIES (
                 |  'delta.universalFormat.enabledFormats' = 'iceberg',
                 |  'delta.minReaderVersion' = $r,
                 |  'delta.minWriterVersion' = $w
                 |)""".stripMargin)
        }
        assert(e.getErrorClass == "DELTA_UNIVERSAL_FORMAT_VIOLATION.ICEBERG_COMPAT_REQUIRED")

        val e1 = intercept[DeltaUnsupportedOperationException] {
          executeSql(s"""
                 |CREATE TABLE $id USING DELTA LOCATION $loc TBLPROPERTIES (
                 |  'delta.universalFormat.enabledFormats' = 'iceberg',
                 |  'delta.minReaderVersion' = $r,
                 |  'delta.minWriterVersion' = $w
                 |) AS SELECT 1""".stripMargin)
        }
        assert(e1.getErrorClass == "DELTA_UNIVERSAL_FORMAT_VIOLATION.ICEBERG_COMPAT_REQUIRED")
      }
    }
  }

  test("enable UniForm on existing table but IcebergCompat isn't enabled - fail") {
    allReaderWriterVersions.foreach { case (r, w) =>
      withTempTableAndDir { case (id, loc) =>
        executeSql(s"""
               |CREATE TABLE $id (ID INT) USING DELTA LOCATION $loc TBLPROPERTIES (
               |  'delta.minReaderVersion' = $r,
               |  'delta.minWriterVersion' = $w
               |)""".stripMargin)

        val e = intercept[DeltaUnsupportedOperationException] {
          executeSql(s"ALTER TABLE $id SET TBLPROPERTIES " +
            s"('delta.universalFormat.enabledFormats' = 'iceberg')")
        }
        assert(e.getErrorClass === "DELTA_UNIVERSAL_FORMAT_VIOLATION.ICEBERG_COMPAT_REQUIRED")
      }
    }
  }
}
