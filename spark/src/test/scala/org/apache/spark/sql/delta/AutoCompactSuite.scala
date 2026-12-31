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

import java.io.File


// scalastyle:off import.ordering.noEmptyLine
import com.databricks.spark.util.{Log4jUsageLogger, UsageRecord}
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.commands.optimize._
import org.apache.spark.sql.delta.hooks.{AutoCompact, AutoCompactType}
import org.apache.spark.sql.delta.optimize.CompactionTestHelperForAutoCompaction
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.AutoCompactPartitionStats
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.JsonUtils
import org.apache.hadoop.fs.Path

import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.functions.lit
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StringType
import org.apache.spark.unsafe.types.UTF8String

trait AutoCompactTestUtils {
  def captureOptimizeLogs(metrics: String)(f: => Unit): Seq[UsageRecord] = {
    val usageLogs = Log4jUsageLogger.track(f)
    usageLogs.filter { usageLog =>
      usageLog.tags.get("opType") == Some(metrics)
    }
  }

}


/**
 * This class extends the [[CompactionSuiteBase]] and runs all the [[CompactionSuiteBase]] tests
 * with AutoCompaction.
 *
 * It also tests AutoCompaction specific behavior around configuration settings.
 */
class AutoCompactConfigurationSuite extends
    CompactionTestHelperForAutoCompaction
  with DeltaSQLCommandTest
  with SharedSparkSession
  with AutoCompactTestUtils {

  private def setTableProperty(log: DeltaLog, key: String, value: String): Unit = {
    spark.sql(s"ALTER TABLE delta.`${log.dataPath}` SET TBLPROPERTIES " +
      s"($key = $value)")
  }

  test("auto-compact-type: test table properties") {
    withTempDir { tempDir =>
      val dir = tempDir.getCanonicalPath
      spark.range(0, 1).write.format("delta").mode("append").save(dir)
      val deltaLog = DeltaLog.forTable(spark, dir)
      val defaultAutoCompactType = AutoCompact.getAutoCompactType(conf, deltaLog.snapshot.metadata)
      Map(
        "true" -> Some(AutoCompactType.Enabled),
        "tRue" -> Some(AutoCompactType.Enabled),
        "'true'" -> Some(AutoCompactType.Enabled),
        "false" -> None,
        "fALse" -> None,
        "'false'" -> None
      ).foreach { case (propertyValue, expectedAutoCompactType) =>
        setTableProperty(deltaLog, "delta.autoOptimize.autoCompact", propertyValue)
        assert(AutoCompact.getAutoCompactType(conf, deltaLog.snapshot.metadata) ==
          expectedAutoCompactType)
      }
    }
  }

  test("auto-compact-type: test confs") {
    withTempDir { tempDir =>
      val dir = tempDir.getCanonicalPath
      spark.range(0, 1).write.format("delta").mode("append").save(dir)
      val deltaLog = DeltaLog.forTable(spark, dir)
      val defaultAutoCompactType = AutoCompact.getAutoCompactType(conf, deltaLog.snapshot.metadata)

      Map(
        "true" -> Some(AutoCompactType.Enabled),
        "TrUE" -> Some(AutoCompactType.Enabled),
        "false" -> None,
        "FalsE" -> None
      ).foreach { case (confValue, expectedAutoCompactType) =>
        withSQLConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> confValue) {
          assert(AutoCompact.getAutoCompactType(conf, deltaLog.snapshot.metadata) ==
            expectedAutoCompactType)
        }
      }
    }
  }

}

/**
 * This class extends the [[CompactionSuiteBase]] and runs all the [[CompactionSuiteBase]] tests
 * with AutoCompaction.
 *
 * It also tests AutoCompaction specific behavior around compaction execution.
 */
class AutoCompactExecutionSuite extends
    CompactionTestHelperForAutoCompaction
  with DeltaSQLCommandTest
  with SharedSparkSession
  with AutoCompactTestUtils {
  private def testBothModesViaProperty(testName: String)(f: String => Unit): Unit = {
    def runTest(autoCompactConfValue: String): Unit = {
      withTempDir { dir =>
        withSQLConf(
            "spark.databricks.delta.properties.defaults.autoOptimize.autoCompact" ->
              s"$autoCompactConfValue",
            DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0",
            DeltaSQLConf.DELTA_AUTO_COMPACT_MODIFIED_PARTITIONS_ONLY_ENABLED.key -> "false") {
          f(dir.getCanonicalPath)
        }
      }
    }

    test(s"auto-compact-enabled-property: $testName") { runTest(autoCompactConfValue = "true") }
  }

  private def testBothModesViaConf(testName: String)(f: String => Unit): Unit = {
    def runTest(autoCompactConfValue: String): Unit = {
      withTempDir { dir =>
        withSQLConf(
          DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> s"$autoCompactConfValue",
          DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0") {
          f(dir.getCanonicalPath)
        }
      }
    }

    test(s"auto-compact-enabled-conf: $testName") { runTest(autoCompactConfValue = "true") }
  }

  private def checkAutoOptimizeLogging(f: => Unit): Boolean = {
    val logs = Log4jUsageLogger.track {
      f
    }
    logs.exists(_.opType.map(_.typeName) === Some("delta.commit.hooks.autoOptimize"))
  }

  import deltaImplicits._

  test("auto compact is skipped for a catalog-managed table") {
    withCatalogManagedTable() { tableName =>
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))
      val versionBefore = deltaLog.update().version

      val usageLogs = withSQLConf(
          DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0") {
        captureOptimizeLogs(AutoCompact.OP_TYPE) {
          spark.range(10)
            .selectExpr("CAST(id AS INT) AS id")
            .write
            .mode("append")
            .insertInto(tableName)
        }
      }

      assert(usageLogs.isEmpty)
      assert(deltaLog.update().version === versionBefore + 1)
      assert(spark.table(tableName).count() === 10)
    }
  }

  test("auto compact event log: inline AC") {
    withTempDir { dir =>
      withSQLConf(
          DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> s"true",
          DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "30") {
        val path = dir.getCanonicalPath
        // Append 1 file to each partition: record runOnModifiedPartitions event, as is first write
        var usageLogs = captureOptimizeLogs(AutoCompact.OP_TYPE) {
          createFilesToPartitions(numFilePartitions = 3, numFilesPerPartition = 1, path)
        }
        var log = JsonUtils.mapper.readValue[Map[String, String]](usageLogs.head.blob)
        assert(log("status") == "runOnModifiedPartitions" && log("partitions") == "3")
        // Append 10 more file to each partition: record skipInsufficientFilesInModifiedPartitions
        // event.
        usageLogs = captureOptimizeLogs(AutoCompact.OP_TYPE) {
          createFilesToPartitions(numFilePartitions = 3, numFilesPerPartition = 10, path)
        }
        log = JsonUtils.mapper.readValue[Map[String, String]](usageLogs.head.blob)
        assert(log("status") == "skipInsufficientFilesInModifiedPartitions")
        // Append 20 more files to each partition: record runOnModifiedPartitions on all 3
        // partitions.
        usageLogs = captureOptimizeLogs(AutoCompact.OP_TYPE) {
          createFilesToPartitions(numFilePartitions = 3, numFilesPerPartition = 20, path)
        }
        log = JsonUtils.mapper.readValue[Map[String, String]](usageLogs.head.blob)
        assert(log("status") == "runOnModifiedPartitions" && log("partitions") == "3")
        // Append 30 more file to each partition and check OptimizeMetrics.
        usageLogs = captureOptimizeLogs(metrics = s"${AutoCompact.OP_TYPE}.execute.metrics") {
          createFilesToPartitions(numFilePartitions = 3, numFilesPerPartition = 30, path)
        }
        val metricsLog = JsonUtils.mapper.readValue[OptimizeMetrics](usageLogs.head.blob)
        assert(metricsLog.numBytesSkippedToReduceWriteAmplification === 0)
        assert(metricsLog.numFilesSkippedToReduceWriteAmplification === 0)
        assert(metricsLog.totalConsideredFiles === 93)
        assert(metricsLog.numFilesAdded == 3)
        assert(metricsLog.numFilesRemoved == 93)
        assert(metricsLog.numBins === 3)
      }
    }
  }

  /**
   * Writes `df` twice to the same location and checks that
   *   1. There is only one resultant file.
   *   2. The result is equal to `df` unioned with itself.
   */
  private def checkAutoCompactionWorks(dir: String, df: DataFrame): Unit = {
    df.write.format("delta").mode("append").save(dir)
    val deltaLog = DeltaLog.forTable(spark, dir)
    val newSnapshot = deltaLog.update()
    assert(newSnapshot.version === 1) // 0 is the first commit, 1 is optimize
    assert(deltaLog.update().numOfFiles === 1)

    val isLogged = checkAutoOptimizeLogging {
      df.write.format("delta").mode("append").save(dir)
    }

    assert(isLogged)
    val lastEvent = deltaLog.history.getHistory(Some(1)).head
    assert(lastEvent.operation === "OPTIMIZE")
    assert(lastEvent.operationParameters("auto") === "true")

    assert(deltaLog.update().numOfFiles === 1, "Files should be optimized into a single one")
    checkAnswer(
      df.union(df).toDF(),
      spark.read.format("delta").load(dir)
    )
  }

  testBothModesViaProperty("auto compact should kick in when enabled - table config") { dir =>
    checkAutoCompactionWorks(dir, spark.range(10).toDF("id"))
  }

  testBothModesViaConf("auto compact should kick in when enabled - session config") { dir =>
    checkAutoCompactionWorks(dir, spark.range(10).toDF("id"))
  }

  test("variant auto compact kicks in when enabled - table config") {
    withTempDir { dir =>
      withSQLConf(
          "spark.databricks.delta.properties.defaults.autoOptimize.autoCompact" -> "true",
          DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0",
          DeltaSQLConf.DELTA_AUTO_COMPACT_MODIFIED_PARTITIONS_ONLY_ENABLED.key -> "false") {
        checkAutoCompactionWorks(
          dir.getCanonicalPath, spark.range(10).selectExpr("parse_json(cast(id as string)) as v"))
      }
    }
  }

  test("variant auto compact kicks in when enabled - session config") {
    withTempDir { dir =>
      withSQLConf(
          DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0") {
        checkAutoCompactionWorks(
          dir.getCanonicalPath, spark.range(10).selectExpr("parse_json(cast(id as string)) as v"))
      }
    }
  }

  testBothModesViaProperty("auto compact should not kick in when session config is off") { dir =>
    withSQLConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false") {
      val isLogged = checkAutoOptimizeLogging {
        spark.range(10).write.format("delta").mode("append").save(dir)
      }

      val deltaLog = DeltaLog.forTable(spark, dir)
      val newSnapshot = deltaLog.update()
      assert(newSnapshot.version === 0) // 0 is the first commit
      assert(deltaLog.update().numOfFiles > 1)
      assert(!isLogged)
    }
  }

  test("auto compact should not kick in after optimize") {
    withTempDir { tempDir =>
        val dir = tempDir.getCanonicalPath
        spark.range(0, 12, 1, 4).write.format("delta").mode("append").save(dir)
        val deltaLog = DeltaLog.forTable(spark, dir)
        val newSnapshot = deltaLog.update()
        assert(newSnapshot.version === 0)
        assert(deltaLog.update().numOfFiles === 4)
        spark.sql(s"ALTER TABLE delta.`${tempDir.getCanonicalPath}` SET TBLPROPERTIES " +
          "(delta.autoOptimize.autoCompact = true)")

        val isLogged = checkAutoOptimizeLogging {
          sql(s"optimize delta.`$dir`")
        }

        assert(!isLogged)
        val lastEvent = deltaLog.history.getHistory(Some(1)).head
        assert(lastEvent.operation === "OPTIMIZE")
        assert(lastEvent.operationParameters("auto") === "false")
    }
  }

  testBothModesViaProperty("auto compact should not kick in when there aren't " +
    "enough files") { dir =>
    withSQLConf(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "5") {
      AutoCompactPartitionStats.instance(spark).resetTestOnly()
      spark.range(10).repartition(4).write.format("delta").mode("append").save(dir)

      val deltaLog = DeltaLog.forTable(spark, dir)
      val newSnapshot = deltaLog.update()
      assert(newSnapshot.version === 0)
      assert(deltaLog.update().numOfFiles === 4)

      val isLogged2 = checkAutoOptimizeLogging {
        spark.range(10).repartition(4).write.format("delta").mode("append").save(dir)
      }

      assert(isLogged2)
      val lastEvent = deltaLog.history.getHistory(Some(1)).head
      assert(lastEvent.operation === "OPTIMIZE")
      assert(lastEvent.operationParameters("auto") === "true")

      assert(deltaLog.update().numOfFiles === 1, "Files should be optimized into a single one")

      checkAnswer(
        spark.read.format("delta").load(dir),
        spark.range(10).union(spark.range(10)).toDF()
      )
    }
  }

  testBothModesViaProperty("ensure no NPE in auto compact UDF with null " +
    "partition values") { dir =>
      Seq(null, "", " ").zipWithIndex.foreach { case (partValue, i) =>
        val path = new File(dir, i.toString).getCanonicalPath
        val df1 = spark.range(5).withColumn("part", lit(partValue))
        val df2 = spark.range(5, 10).withColumn("part", lit("1"))
        val isLogged = checkAutoOptimizeLogging {
          // repartition to increase number of files written
          df1.union(df2).repartition(4)
            .write.format("delta").partitionBy("part").mode("append").save(path)
        }
        val deltaLog = DeltaLog.forTable(spark, path)
        val newSnapshot = deltaLog.update()
        assert(newSnapshot.version === 1) // 0 is the first commit, 1 and 2 are optimizes
        assert(newSnapshot.numOfFiles === 2)

        assert(isLogged)
        val lastEvent = deltaLog.history.getHistory(Some(1)).head
        assert(lastEvent.operation === "OPTIMIZE")
        assert(lastEvent.operationParameters("auto") === "true")
      }
  }

  testBothModesViaProperty("check auto compact recorded metrics") { dir =>
    val logs = Log4jUsageLogger.track {
      spark.range(30).repartition(3).write.format("delta").save(dir)
    }
    val metrics = JsonUtils.mapper.readValue[OptimizeMetrics](logs.filter(
      _.tags.get("opType") == Some(s"${AutoCompact.OP_TYPE}.execute.metrics")).head.blob)

    assert(metrics.numFilesRemoved == 3)
    assert(metrics.numFilesAdded == 1)
  }

  test("auto compact on liquid-clustered table compacts only unclustered small files") {
    withTempDir { tempDir =>
      val dir = tempDir.getCanonicalPath
      val table = s"delta.`$dir`"
      withSQLConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false") {
        sql(s"CREATE TABLE $table (id BIGINT, payload STRING) USING DELTA CLUSTER BY (id)")
        spark.range(1000)
          .selectExpr("id", "sha2(cast(id as string), 256) AS payload")
          .write.format("delta").mode("append").save(dir)
        sql(s"OPTIMIZE $table").collect()
      }

      val deltaLog = DeltaLog.forTable(spark, dir)
      val clusteredFiles = deltaLog.update().allFiles.collect()
      assert(clusteredFiles.nonEmpty)
      assert(clusteredFiles.forall(_.clusteringProvider.contains("liquid")))
      val originalClusteredPaths = clusteredFiles.map(_.path).toSet
      val threshold = clusteredFiles.map(_.size).min / 2

      // Append 2 small unclustered files with auto-compaction enabled.
      withSQLConf(
        DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0",
        DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_FILE_SIZE.key -> threshold.toString,
        DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE.key -> (threshold * 2).toString,
        DeltaSQLConf.DELTA_AUTO_COMPACT_MODIFIED_PARTITIONS_ONLY_ENABLED.key -> "false"
      ) {
        spark.range(1000, 1002, 1, 2)
          .selectExpr("id", "cast(id as string) AS payload")
          .write.format("delta").mode("append").save(dir)
      }

      val afterACFiles = deltaLog.update().allFiles.collect()
      val afterACPaths = afterACFiles.map(_.path).toSet
      // Previously clustered files above minFileSize must NOT be rewritten.
      assert(originalClusteredPaths.subsetOf(afterACPaths),
        "Auto compaction must not rewrite already-clustered files")
      // Only the 2 small appended files should have been compacted into 1 unclustered file.
      val newUnclusteredFiles = afterACFiles.filterNot(f => originalClusteredPaths.contains(f.path))
      assert(newUnclusteredFiles.length === 1)
      assert(newUnclusteredFiles.head.clusteringProvider.isEmpty)

      val lastEvent = deltaLog.history.getHistory(Some(1)).head
      assert(lastEvent.operation === "OPTIMIZE")
      assert(lastEvent.operationParameters("auto") === "true")
      assert(lastEvent.operationParameters("clusterBy") === "[]")
      assert(lastEvent.operationMetrics.get("numRemovedFiles") === "2")
      assert(lastEvent.operationMetrics.get("numAddedFiles") === "1")
      assert(spark.read.format("delta").load(dir).count() === 1002)

      // Subsequent explicit OPTIMIZE should still cluster the compacted unclustered file.
      withSQLConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false") {
        sql(s"OPTIMIZE $table").collect()
      }
      val afterOptimizeFiles = deltaLog.update().allFiles.collect()
      assert(afterOptimizeFiles.forall(_.clusteringProvider.contains("liquid")))
      val optimizeEvent = deltaLog.history.getHistory(Some(1)).head
      assert(optimizeEvent.operation === "OPTIMIZE")
      assert(optimizeEvent.operationParameters("auto") === "false")
      assert(optimizeEvent.operationParameters("clusterBy") === """["id"]""")
      assert(spark.read.format("delta").load(dir).count() === 1002)
    }
  }

  test("auto compact on liquid-clustered table preserves small already-clustered files") {
    withTempDir { tempDir =>
      val dir = tempDir.getCanonicalPath
      val table = s"delta.`$dir`"
      withSQLConf(DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false") {
        sql(s"CREATE TABLE $table (id BIGINT, payload STRING) USING DELTA CLUSTER BY (id)")
        spark.range(100)
          .selectExpr("id", "cast(id as string) AS payload")
          .write.format("delta").mode("append").save(dir)
        sql(s"OPTIMIZE $table").collect()
      }

      val deltaLog = DeltaLog.forTable(spark, dir)
      val clusteredFiles = deltaLog.update().allFiles.collect()
      assert(clusteredFiles.nonEmpty)
      assert(clusteredFiles.forall(_.clusteringProvider.contains("liquid")))
      val originalClusteredPaths = clusteredFiles.map(_.path).toSet
      // Set minFileSize larger than the existing clustered files so we verify that
      // already-clustered files are preserved even when smaller than minFileSize.
      val largeThreshold = clusteredFiles.map(_.size).max * 10

      withSQLConf(
        DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_NUM_FILES.key -> "0",
        DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_FILE_SIZE.key -> largeThreshold.toString,
        DeltaSQLConf.DELTA_AUTO_COMPACT_MAX_FILE_SIZE.key -> (largeThreshold * 2).toString,
        DeltaSQLConf.DELTA_AUTO_COMPACT_MODIFIED_PARTITIONS_ONLY_ENABLED.key -> "false"
      ) {
        spark.range(100, 102, 1, 2)
          .selectExpr("id", "cast(id as string) AS payload")
          .write.format("delta").mode("append").save(dir)
      }

      val afterACFiles = deltaLog.update().allFiles.collect()
      assert(originalClusteredPaths.subsetOf(afterACFiles.map(_.path).toSet),
        "Auto compaction must preserve small already-clustered files")
      val lastEvent = deltaLog.history.getHistory(Some(1)).head
      assert(lastEvent.operation === "OPTIMIZE")
      assert(lastEvent.operationParameters("auto") === "true")
      assert(lastEvent.operationMetrics.get("numRemovedFiles") === "2")
      assert(lastEvent.operationMetrics.get("numAddedFiles") === "1")
      assert(spark.read.format("delta").load(dir).count() === 102)
    }
  }

  private def setTableProperty(log: DeltaLog, key: String, value: String): Unit = {
    spark.sql(s"ALTER TABLE delta.`${log.dataPath}` SET TBLPROPERTIES " +
      s"($key = $value)")
  }
}

class AutoCompactConfigurationIdColumnMappingSuite extends AutoCompactConfigurationSuite
  with DeltaColumnMappingEnableIdMode {
  override def runAllTests: Boolean = true
}

class AutoCompactExecutionIdColumnMappingSuite extends AutoCompactExecutionSuite
  with DeltaColumnMappingEnableIdMode {
  override def runAllTests: Boolean = true
}

class AutoCompactConfigurationNameColumnMappingSuite extends AutoCompactConfigurationSuite
  with DeltaColumnMappingEnableNameMode {
  override def runAllTests: Boolean = true
}

class AutoCompactExecutionNameColumnMappingSuite extends AutoCompactExecutionSuite
  with DeltaColumnMappingEnableNameMode {
  override def runAllTests: Boolean = true
}

