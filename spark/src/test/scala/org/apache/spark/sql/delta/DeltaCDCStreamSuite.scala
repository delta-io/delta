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

import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.{Date, Locale}
import java.util.concurrent.ConcurrentLinkedQueue

import scala.collection.mutable
import scala.jdk.CollectionConverters._
import scala.language.implicitConversions

import org.apache.spark.sql.delta.DeltaTestUtils.modifyCommitTimestamp
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, RemoveFile}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.sources.{DeltaSourceOffset, DeltaSQLConf}
import org.apache.spark.sql.delta.test.{DeltaColumnMappingSelectedTestMixin, DeltaSQLCommandTest}
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.test.shims.StreamingTestShims.StreamingQueryWrapper
import org.apache.spark.sql.delta.util.JsonUtils
import io.delta.tables._
import org.apache.hadoop.fs.Path

import org.apache.spark.SparkConf
import org.apache.spark.sql.{DataFrame, Row}
import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming.{StreamingQuery, StreamingQueryException, StreamTest, Trigger}
import org.apache.spark.sql.types.StructType

trait DeltaCDCStreamSuiteBase
  extends QueryTest
  with DeltaSQLCommandTest
  with DeltaColumnMappingTestUtils
  with DeltaSourceSuiteBase
  with StreamTest {

  import deltaImplicits._
  import io.delta.implicits._

  /**
   * Returns the appropriate DeltaConfig
   */
  protected def cdcConfig: DeltaConfig[Boolean] = DeltaConfigs.CHANGE_DATA_FEED

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(cdcConfig.defaultTablePropertyKey, "true")

  /**
   * Enable CDF on a table at the given path. Override in V2 subclasses where
   * `ALTER TABLE delta.\`...\`` doesn't work under STRICT V2 mode.
   */
  protected def enableCDF(path: String): Unit = {
    sql(s"ALTER TABLE delta.`$path` SET TBLPROPERTIES " +
      s"(${cdcConfig.key}=true)")
  }

  protected def executeDeleteSql(sqlText: String): Unit = spark.sql(sqlText)

  /** Load a CDC streaming DataFrame, with the CDC read option pre-set. */
  protected def loadCDCStream(
      path: String,
      additionalOptions: Map[String, String] = Map.empty): DataFrame = {
    loadStreamWithOptions(
      path,
      Map(DeltaOptions.CDC_READ_OPTION -> "true") ++ additionalOptions)
  }

  /**
   * Create two tests for maxFilesPerTrigger and maxBytesPerTrigger
   */
  protected def testRateLimit(
      name: String,
      maxFilesPerTrigger: String,
      maxBytesPerTrigger: String)(f: (String, String) => Unit): Unit = {
    Seq(("maxFilesPerTrigger", maxFilesPerTrigger), ("maxBytesPerTrigger", maxBytesPerTrigger))
      .foreach { case (key: String, value: String) =>
        test(s"rateLimit - $key - $name") {
          f(key, value)
        }
      }
  }

  testQuietly("no startingVersion should result fetch the entire snapshot") {
    withTempDir { inputDir =>
      withSQLConf(cdcConfig.defaultTablePropertyKey -> "false") {
        // version 0
        Seq(1, 9).toDF("value").write.format("delta").save(inputDir.getAbsolutePath)

        val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
        // version 1
        deltaTable.delete("value = 9")

        // version 2
        Seq(2).toDF("value").write.format("delta")
          .mode("append")
          .save(inputDir.getAbsolutePath)
      }
      // enable cdc - version 3
      enableCDF(inputDir.getAbsolutePath)

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      val version = 3
      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer((1, "insert", version), (2, "insert", version)),
        Execute { _ =>
          deltaTable.delete("value = 1") // version 4
        },
        ProcessAllAvailable(),
        CheckAnswer((1, "insert", version), (2, "insert", version), (1, "delete", version + 1))
      )
    }
  }

  testQuietly("CDC initial snapshot should end at base index of next version") {
    withTempDir { inputDir =>
      withSQLConf(cdcConfig.defaultTablePropertyKey -> "true") {
        // version 0
        Seq(5, 6).toDF("value").write.format("delta").save(inputDir.getAbsolutePath)

        val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)

        val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
          DeltaOptions.CDC_READ_OPTION -> "true"
        )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

        testStream(df)(
          ProcessAllAvailable(),
          CheckAnswer((5, "insert", 0), (6, "insert", 0)),
          AssertOnQuery { q =>
            val offset = q.committedOffsets.iterator.next()._2.asInstanceOf[DeltaSourceOffset]
            // The initial snapshot (version 0) was completely processed, so we should now be at
            // the start of version 1.
            assert(offset.reservoirVersion === 1)
            assert(offset.index === DeltaSourceOffset.BASE_INDEX)
            true
          },
          StopStream
        )
      }
    }
  }

  test("restart replays the uncommitted first CDF batch after an append with a lower file limit") {
    withTempDirs { (inputDir, checkpointDir, _) =>
      val path = inputDir.getCanonicalPath
      def append(id: Long): Unit =
        spark.range(id, id + 1, 1, 1).write.format("delta").mode("append").save(path)

      append(0)
      append(1)
      val log = DeltaLog.forTable(spark, path)
      val snapshotVersion = log.update().version
      val batches = new ConcurrentLinkedQueue[(Long, List[Row])]()
      val failure = new IllegalStateException("stop before committing CDF batch 0")
      def startQuery(maxFiles: Int, failBeforeCommit: Boolean): StreamingQuery = {
        loadCDCStream(path, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> maxFiles.toString))
          .select("id", CDCReader.CDC_TYPE_COLUMN_NAME, CDCReader.CDC_COMMIT_VERSION)
          .writeStream
          .trigger(Trigger.AvailableNow())
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .foreachBatch { (batch: DataFrame, batchId: Long) =>
            val rows = batch.collect().sortBy(_.getLong(0)).toList
            if (rows.nonEmpty) batches.add(batchId -> rows)
            if (failBeforeCommit) throw failure
          }
          .start()
      }

      val first = startQuery(maxFiles = 2, failBeforeCommit = true)
      try {
        val error = intercept[StreamingQueryException] {
          first.awaitTermination(streamingTimeout.toMillis)
        }
        assert(error.getCause eq failure)
      } finally {
        first.stop()
      }
      val initialRows = List(Row(0L, "insert", snapshotVersion), Row(1L, "insert", snapshotVersion))
      val batchZero = 0L -> initialRows
      assert(batches.asScala.toList === List(batchZero))
      batches.clear()

      // The saved end still covers both files. Only the new commit belongs in the next batch.
      append(2)
      val appendVersion = log.update().version
      val restarted = startQuery(maxFiles = 1, failBeforeCommit = false)
      try {
        assert(restarted.awaitTermination(streamingTimeout.toMillis))
        val execution = restarted.asInstanceOf[StreamingQueryWrapper].streamingQuery
        val sources = execution.committedOffsets.keysIterator.map(_.getClass.getSimpleName).toList
        assert(sources === List(if (useDsv2) "DeltaV2MicroBatchStream" else "DeltaSource"))
      } finally {
        restarted.stop()
      }
      val batchOne = 1L -> List(Row(2L, "insert", appendVersion))
      assert(batches.asScala.toList.sortBy(_._1) === List(batchZero, batchOne))
    }
  }

  test("startingVersion = latest") {
    withTempDir { inputDir =>
      Seq(1, 2).toDF("value").write.format("delta").save(inputDir.getAbsolutePath)

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "latest"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer(),
        AddToReservoir(inputDir, Seq(3).toDF("value")),
        ProcessAllAvailable(),
        CheckAnswer((3, "insert", 1))
      )
    }
  }

  test("user provided startingVersion") {
    withTempDir { inputDir =>
      // version 0
      Seq(1, 2, 3).toDF("id").write.delta(inputDir.toString)

      // version 1
      Seq(4, 5).toDF("id").write.mode("append").delta(inputDir.toString)

      // version 2
      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer((4, "insert", 1), (5, "insert", 1)),
        Execute { _ =>
          deltaTable.delete("id = 3") // version 2
        },
        ProcessAllAvailable(),
        CheckAnswer((4, "insert", 1), (5, "insert", 1), (3, "delete", 2))
      )
    }
  }

  // CDF check must use the metadata at the start version, not at source-init time.
  testQuietly("startingVersion before CDF was enabled rejects with change-data-not-recorded") {
    withTempDir { inputDir =>
      withSQLConf(cdcConfig.defaultTablePropertyKey -> "false") {
        // v0: CDF=false at create. v1: append (no metadata action, CDF still false).
        Seq(1, 2).toDF("id").write.format("delta").save(inputDir.getAbsolutePath)
        Seq(3, 4).toDF("id").write.format("delta").mode("append").save(inputDir.getAbsolutePath)
      }
      // v2: enable CDF. v3: append.
      enableCDF(inputDir.getAbsolutePath)
      Seq(5, 6).toDF("id").write.format("delta").mode("append").save(inputDir.getAbsolutePath)

      val df = loadCDCStream(inputDir.toString, Map("startingVersion" -> "1"))
        .drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ExpectFailure[org.apache.spark.sql.delta.DeltaAnalysisException] { t =>
          assert(t.getMessage.contains("DELTA_MISSING_CHANGE_DATA") ||
            t.getMessage.toLowerCase(Locale.ROOT).contains("change data was not"),
            s"Expected change-data-not-recorded error, got: ${t.getMessage}")
        }
      )
    }
  }

  test("user provided startingTimestamp") {
    withTempDir { inputDir =>
      // version 0
      Seq(1, 2, 3).toDF("id").write.delta(inputDir.toString)
      val deltaLog = DeltaLog.forTable(spark, inputDir.getAbsolutePath)
      modifyCommitTimestamp(deltaLog, 0, 1000)

      // version 1
      Seq(-1).toDF("id").write.mode("append").delta(inputDir.toString)
      modifyCommitTimestamp(deltaLog, 1, 2000)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      val startTs = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        .format(new Date(2000))
      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingTimestamp" -> startTs
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer((-1, "insert", 1)),
        Execute { _ =>
          deltaTable.update(expr("id == -1"), Map("id" -> lit("4")))
        },
        ProcessAllAvailable(),
        CheckAnswer((-1, "insert", 1), (-1, "update_preimage", 2), (4, "update_postimage", 2))
      )
    }
  }

  testQuietly("starting[Version/Timestamp] > latest version") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // version 0
      Seq(1, 2, 3, 4, 5, 6).toDF("id").write.delta(inputDir.toString)
      val deltaLog = DeltaLog.forTable(spark, inputDir.getAbsolutePath)
      modifyCommitTimestamp(deltaLog, 0, 1000)

      val df1 = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      val startTs = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
        .format(new Date(3000))
      val commitTs = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
      .format(new Date(1000))
      val df2 = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingTimestamp" -> startTs
      ))

      val e1 = VersionNotFoundException(1, 0, 0).getMessage
      val e2 = DeltaErrors.timestampGreaterThanLatestCommit(
        new Timestamp(3000), new Timestamp(1000), commitTs).getMessage

      Seq((df1, e1), (df2, e2)).foreach { pair =>
        val df = pair._1
        val stream = df.select("id").writeStream
          .option("checkpointLocation", checkpointDir.toString)
          .outputMode("append")
          .format("delta")
          .start(outputDir.getAbsolutePath)
        val e = intercept[StreamingQueryException] {
          stream.processAllAvailable()
        }
        stream.stop()
        assert(e.cause.getMessage === pair._2)
      }
    }
  }

  test("check starting[Version/Timestamp] > latest version without error") {
    Seq("version", "timestamp").foreach { target =>
      withTempDir { inputDir =>
        withSQLConf(DeltaSQLConf.DELTA_CDF_ALLOW_OUT_OF_RANGE_TIMESTAMP.key -> "true") {
          // version 0
          Seq(1, 2, 3).toDF("id").write.delta(inputDir.toString)
          val inputPath = inputDir.getAbsolutePath
          val deltaLog = DeltaLog.forTable(spark, inputPath)
          modifyCommitTimestamp(deltaLog, 0, 1000)

          val deltaTable = io.delta.tables.DeltaTable.forPath(inputPath)

          // Pick both the timestamp and version beyond latest commmit's version.
          val df = if (target == "timestamp") {
            // build dataframe with starting timestamp option.
            val startTs = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
              .format(new Date(2000))
            loadStreamWithOptions(inputDir.toString, Map(
              DeltaOptions.CDC_READ_OPTION -> "true",
              "startingTimestamp" -> startTs
            )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)
          } else {
            assert(target == "version")
            // build dataframe with starting version option.
            loadStreamWithOptions(inputDir.toString, Map(
              DeltaOptions.CDC_READ_OPTION -> "true",
              "startingVersion" -> "1"
            )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)
          }

          testStream(df)(
            ProcessAllAvailable(),
            // Expect empty update from the read stream.
            CheckAnswer(),
            // Verify new updates after the start timestamp/version can be read.
            Execute { _ =>
              deltaTable.update(expr("id == 1"), Map("id" -> lit("4")))
            },
            ProcessAllAvailable(),
            CheckAnswer((1, "update_preimage", 1), (4, "update_postimage", 1))
          )
        }
      }
    }
  }

  testQuietly("startingVersion and startingTimestamp are both set") {
    withTempDir { tableDir =>
      val tablePath = tableDir.getCanonicalPath
      spark.range(10).write.format("delta").save(tableDir.getAbsolutePath)
      val q = loadStreamWithOptions(tablePath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0",
        "startingTimestamp" -> "2020-07-15"
      )).writeStream
        .format("console")
        .start()
      assert(intercept[StreamingQueryException] {
        q.processAllAvailable()
      }.getMessage.contains("Please either provide 'startingVersion' or 'startingTimestamp'"))
      q.stop()
    }
  }

  test("cdc streams should respect checkpoint") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // write 3 versions
      Seq(1, 2, 3).toDF("id").write.format("delta").save(inputDir.getAbsolutePath)
      Seq(4, 5, 6).toDF("id").write.format("delta")
        .mode("append")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      deltaTable.delete("id = 5")

      val checkpointDir1 = new Path(checkpointDir.getAbsolutePath, "ck1")
      val checkpointDir2 = new Path(checkpointDir.getAbsolutePath, "ck2")

      def streamChanges(
          startingVersion: Long,
          checkpointLocation: String): Unit = {
        val q = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
          DeltaOptions.CDC_READ_OPTION -> "true",
          "startingVersion" -> startingVersion.toString
        )).select("id")
          .writeStream
          .format("delta")
          .option("checkpointLocation", checkpointLocation)
          .start(outputDir.getCanonicalPath)
        try {
          q.processAllAvailable()
        } finally {
          q.stop()
        }
      }

      streamChanges(1, checkpointDir1.toString)
      checkAnswer(
        spark.read.format("delta").load(outputDir.getCanonicalPath),
        Seq(4, 5, 5, 6).map(_.toLong).toDF("id"))

      // Second time streaming should not write the rows again
      streamChanges(1, checkpointDir1.toString)
      checkAnswer(
        spark.read.format("delta").load(outputDir.getCanonicalPath),
        Seq(4, 5, 5, 6).map(_.toLong).toDF("id"))

      // new checkpoint location
      streamChanges(1, checkpointDir2.toString)
      checkAnswer(
        spark.read.format("delta").load(outputDir.getCanonicalPath),
        Seq(4, 4, 5, 5, 5, 5, 6, 6).map(_.toLong).toDF("id"))
    }
  }

  test("cdc streams with noop merge") {
    withSQLConf(
      // When DeletionVectors are enabled (e.g., via CatalogManaged QoL features), a truly no-op
      // merge (all WHEN conditions false) produces empty actions (no FileActions) because
      // writeUnmodifiedRows=false in the DV path. The default table isolation level (Serializable)
      // allows canDowngradeToSnapshotIsolation to succeed (noDataChanged=true is sufficient), so
      // the transaction runs at SnapshotIsolation and skipRecordingEmptyCommitAllowed returns
      // true, causing commitIfNeeded to skip the commit entirely. This test requires version 1
      // to exist for streaming, so we force the classic copy-on-write merge path.
      DeltaSQLConf.MERGE_USE_PERSISTENT_DELETION_VECTORS.key -> "false",
      cdcConfig.defaultTablePropertyKey -> "true"
    ) {
      withTempDirs { (srcDir, targetDir, checkpointDir) =>
        // write source table
        Seq((1, "a"), (2, "b"))
          .toDF("key1", "val1")
          .write
          .format("delta")
          .save(srcDir.getCanonicalPath)

        // write target table
        Seq((1, "t"), (2, "u"))
          .toDF("key2", "val2")
          .write
          .format("delta")
          .save(targetDir.getCanonicalPath)

        val srcDF = spark.read.format("delta").load(srcDir.getCanonicalPath)
        val tgtTable = io.delta.tables.DeltaTable.forPath(targetDir.getCanonicalPath)

        // Perform the merge where all matching and non-matching conditions fail for
        // target rows.
        tgtTable
          .merge(srcDF,
            "key1 = key2")
          .whenMatched("key1 = 10")
          .updateExpr(Map("key2" -> "key1", "val2" -> "val1"))
          .whenNotMatched("key1 = 11")
          .insertExpr(Map("key2" -> "key1", "val2" -> "val1"))
          .execute()

        // Read the target dir with cdc read option and ensure that
        // data frame is empty.
        val q = loadStreamWithOptions(targetDir.getCanonicalPath, Map(
          DeltaOptions.CDC_READ_OPTION -> "true",
          "startingVersion" -> "1"
        )).writeStream
          .format("memory")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .queryName("testQuery")
          .start()
        try {
          q.processAllAvailable()
        } finally {
          q.stop()
        }

        assert(spark.table("testQuery").isEmpty)
      }
    }
  }

  Seq(true, false).foreach { readChangeFeed =>
    test(s"streams updating latest offset with readChangeFeed=$readChangeFeed") {
      withTempDirs { (inputDir, checkpointDir, outputDir) =>
        withSQLConf(cdcConfig.defaultTablePropertyKey -> "true") {

          sql(s"CREATE TABLE delta.`$inputDir` (id BIGINT, value STRING) USING DELTA")
          // save some rows to input table.
          spark.range(10).withColumn("value", lit("a"))
            .write.format("delta").mode("overwrite")
            .option("enableChangeDataFeed", "true").save(inputDir.getAbsolutePath)

          def runStreamingQuery(): StreamingQuery = {
            // process the input table in a CDC manner
            val df = loadStreamWithOptions(inputDir.getAbsolutePath, Map(
              DeltaOptions.CDC_READ_OPTION -> readChangeFeed.toString
            ))
            val query = df
              .select("id")
              .writeStream
              .format("delta")
              .outputMode("append")
              .option("checkpointLocation", checkpointDir.toString)
              .start(outputDir.getAbsolutePath)

            query.processAllAvailable()
            query.stop()
            query.awaitTermination()
            query
          }

          var query = runStreamingQuery()

          val deltaLog = DeltaLog.forTable(spark, inputDir.toString)
          // Do three no-op updates to the table. These are tricky because the commits have no
          // changes, but the stream should still pick up the new versions and progress past them.
          for (i <- 0 to 2) {
            deltaLog.startTransaction().commit(Seq(), DeltaOperations.ManualUpdate)
          }

          // Read again from input table and no new data should be generated
          query = runStreamingQuery()

          // check that the last batch was committed and that the
          // reservoirVersion for the table was updated to latest
          // in both cdf and non-cdf cases.
          assert(query.lastProgress.batchId === 1)
          val endOffset =
            JsonUtils.fromJson[DeltaSourceOffset](query.lastProgress.sources.head.endOffset)
          assert(endOffset.reservoirVersion === 5,
            s"endOffset = $endOffset")
          assert(endOffset.index === DeltaSourceOffset.BASE_INDEX, s"endOffset = $endOffset")
        }
      }
    }
  }

  test("cdc streams should be able to get offset when there only RemoveFiles") {
    withTempDir { inputDir =>
      // version 0
      spark.range(2).withColumn("part", 'id % 2)
          .write
          .format("delta")
          .partitionBy("part")
          .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer((0, 0, "insert", 0), (1, 1, "insert", 0)),
        Execute { _ =>
          deltaTable.delete("part = 0") // version 2
        },
        ProcessAllAvailable(),
        CheckAnswer((0, 0, "insert", 0), (1, 1, "insert", 0), (0, 0, "delete", 1))
      )
    }
  }

  test("cdc streams should work starting from RemoveFile") {
    withTempDir { inputDir =>
      // version 0
      spark.range(2).withColumn("part", 'id % 2)
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)

      deltaTable.delete("part = 0")

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer((0, 0, "delete", 1))
      )
    }
  }

  test("cdc streams should work starting from AddCDCFile") {
    withTempDir { inputDir =>
      // version 0
      spark.range(2).withColumn("col2", 'id % 2)
        .repartition(1)
        .write
        .format("delta")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)

      deltaTable.delete("col2 = 0")

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df) (
        ProcessAllAvailable(),
        CheckAnswer((0, 0, "delete", 1)),
        AddToReservoir(inputDir, spark.range(2, 3).withColumn("col2", 'id % 2)),
        ProcessAllAvailable(),
        CheckAnswer((0, 0, "delete", 1), (2, 0, "insert", 2))
      )
    }
  }

  testRateLimit(s"overall", "1", "1b") { (key, value) =>
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))

      // write - version 0 - 2 AddFiles - Adds 4 rows
      spark.range(0, 4, 1, 1).toDF("id")
        .withColumn("part", col("id") % 2) // 2 partitions
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      assert(deltaLog.snapshot.version == 0)
      assert(deltaLog.snapshot.numOfFiles == 2)

      // write - version 1 - 1 AddFile - Adds 1 row
      Seq(4L).toDF("id").withColumn("part", lit(-1L))
        .write
        .format("delta")
        .mode("append")
        .partitionBy("part")
        .save(deltaLog.dataPath.toString)
      assert(deltaLog.snapshot.version == 1)
      assert(deltaLog.snapshot.numOfFiles == 3)

      // delete - version 2 - 1 RemoveFile - Removes 1 row
      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      deltaTable.delete("part = -1")
      assert(deltaLog.snapshot.version == 2)
      assert(deltaLog.snapshot.numOfFiles == 2)

      // update the table - version 3 - 2 cdc files - Updates 2 rows
      deltaTable.update(expr("id < 2"), Map("id" -> lit(0L)))

      // update the table - version 4 - 2 cdc files - Updates 2 rows
      deltaTable.update(expr("id > 1"), Map("id" -> lit(0L)))

      val rowsPerBatch = Seq(
        2, // 2 rows from 1 AddFile
        2, // 2 rows from the 2nd AddFile
        1, // 1 row from the 3rd AddFile
        1, // 1 row from the RemoveFile
        4, // 4 rows(pre_image and post_image) from the 2 AddCDCFile
        4 // 4 rows(pre_image and post_image) from the 2 AddCDCFile
      )
      val q = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        key -> value,
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(q) (
        ProcessAllAvailable(),
        CheckProgress(rowsPerBatch),
        CheckAnswer(
          (0, 0, "insert", 0),
          (1, 1, "insert", 0),
          (2, 0, "insert", 0),
          (3, 1, "insert", 0),
          (4, -1, "insert", 1),
          (4, -1, "delete", 2),
          (0, 0, "update_preimage", 3),
          (0, 0, "update_postimage", 3),
          (1, 1, "update_preimage", 3),
          (0, 1, "update_postimage", 3),
          (2, 0, "update_preimage", 4),
          (0, 0, "update_postimage", 4),
          (3, 1, "update_preimage", 4),
          (0, 1, "update_postimage", 4)
        )
      )
    }
  }

  testRateLimit(s"starting from initial snapshot", "1", "1b") { (key, value) =>
    withTempDir { inputDir =>
      // 3 commits - 3 AddFiles each
      (0 until 3).foreach { i =>
        spark.range(i, i + 1, 1, 1)
          .write
          .mode("append")
          .format("delta")
          .save(inputDir.getAbsolutePath)
      }
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      assert(deltaLog.snapshot.numOfFiles === 3)

      // 1 commit - 2 AddFiles
      spark.range(3, 5, 1, 2)
        .write
        .mode("append")
        .format("delta")
        .save(inputDir.getAbsolutePath)

      assert(deltaLog.snapshot.numOfFiles === 5)

      val q = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        key -> value,
        DeltaOptions.CDC_READ_OPTION -> "true"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      // 5 batches for the 5 commits split across commits and index number.
      val rowsPerBatch = Seq(1, 1, 1, 1, 1)

      testStream(q)(
        ProcessAllAvailable(),
        CheckProgress(rowsPerBatch),
        CheckAnswer(
          (0, "insert", 3),
          (1, "insert", 3),
          (2, "insert", 3),
          (3, "insert", 3),
          (4, "insert", 3)
        )
      )
    }
  }

  testRateLimit(s"should not deadlock", "1", "1b") { (key, value) =>
    withTempDir { inputDir =>
      // version 0 - 2 AddFiles
      spark.range(2)
        .withColumn("part", 'id % 2)
        .withColumn("col3", lit(0))
        .repartition(1)
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      // version 1 - 2 AddCDCFiles
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("0")))

      // version 2 - 2 AddCDCFiles
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("1")))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        key -> value,
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckProgress(Seq(4, 4)),// 4 rows(2 pre- and 2 post-images) for each version
        CheckAnswer(
          (0, 0, 0, "update_preimage", 1),
          (0, 0, 0, "update_postimage", 1),
          (0, 0, 0, "update_preimage", 2),
          (0, 0, 1, "update_postimage", 2),
          (1, 1, 0, "update_preimage", 1),
          (1, 1, 0, "update_postimage", 1),
          (1, 1, 0, "update_preimage", 2),
          (1, 1, 1, "update_postimage", 2)
        )
      )
    }
  }

  test("maxFilesPerTrigger - 2 successive AddCDCFile commits") {
    withTempDir { inputDir =>
      // version 0 - 2 AddFiles
      spark.range(2)
        .withColumn("part", 'id % 2)
        .withColumn("col3", lit(0))
        .repartition(1)
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      // version 1 - 2 AddCDCFiles
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("0")))

      // version 2 - 2 AddCDCFiles
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("1")))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "3",
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      // test whether the AddCDCFile commits do not get split up.
      val rowsPerBatch = Seq(
        2, // 2 rows from the 2 AddFile
        4, // 4 rows(pre and post image) from the 2 AddCDCFiles
        4 // 4 rows(pre and post image) from 2 AddCDCFiles
      )

      testStream(df)(
        ProcessAllAvailable(),
        CheckProgress(rowsPerBatch),
        CheckAnswer(
          (0, 0, 0, "insert", 0),
          (1, 1, 0, "insert", 0),
          (0, 0, 0, "update_preimage", 1),
          (0, 0, 0, "update_postimage", 1),
          (1, 1, 0, "update_preimage", 1),
          (1, 1, 0, "update_postimage", 1),
          (0, 0, 0, "update_preimage", 2),
          (0, 0, 1, "update_postimage", 2),
          (1, 1, 0, "update_preimage", 2),
          (1, 1, 1, "update_postimage", 2)
        )
      )
    }
  }

  test("CDF stream rolls the offset past a change-data commit (keeps END marker)") {
    // Regression guard: a processed change-data (AddCDCFile) commit must roll the
    // offset to (version + 1, BASE_INDEX), not park on its last real index. Plain (non-shared)
    // Delta on purpose: the sharing mock can't reproduce it (offset comes from latestOffset).
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        withTempDir { outputDir =>
          // v0: two AddFiles (one per partition).
          spark.range(2)
            .withColumn("part", 'id % 2)
            .withColumn("col3", lit(0))
            .repartition(1)
            .write
            .format("delta")
            .partitionBy("part")
            .option("enableChangeDataFeed", "true")
            .save(inputDir.getAbsolutePath)
          val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
          // v1, v2: UPDATEs -> AddCDCFile commits; the last version processed is change data.
          deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("1")))
          deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("2")))

          val query = loadStreamWithOptions(inputDir.getAbsolutePath, Map(
              DeltaOptions.CDC_READ_OPTION -> "true",
              "startingVersion" -> "0"))
            .select("id")
            .writeStream
            .format("delta")
            .outputMode("append")
            .option("checkpointLocation", checkpointDir.toString)
            .start(outputDir.getAbsolutePath)
          try {
            query.processAllAvailable()
          } finally {
            query.stop()
            query.awaitTermination()
          }

          val endOffset =
            JsonUtils.fromJson[DeltaSourceOffset](query.lastProgress.sources.head.endOffset)
          assert(endOffset.index === DeltaSourceOffset.BASE_INDEX,
            s"CDF offset parked on a real index instead of rolling past the change-data " +
            s"commit: $endOffset")
          assert(endOffset.reservoirVersion === 3L, s"endOffset = $endOffset")
        }
      }
    }
  }

  test("maxFilesPerTrigger - batch reject stops iteration to prevent data loss") {
    withTempDir { inputDir =>
      // v0: 2 AddFiles (one per partition)
      spark.range(2)
        .withColumn("part", 'id % 2)
        .withColumn("col3", lit(0))
        .repartition(1)
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      // v1: UPDATE -> 2 AddCDCFiles (explicit CDC, batch-admitted)
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("1")))

      // v2: INSERT -> 1 AddFile
      spark.range(10, 11)
        .withColumn("part", lit(0L))
        .withColumn("col3", lit(2))
        .write.format("delta").mode("append")
        .save(inputDir.getAbsolutePath)

      // maxFilesPerTrigger=3, startingVersion=0:
      // Trigger 1: v0 initial snapshot (2 files, budget=1 left).
      //            v1 explicit CDC batch (2 files, 2 > 1 -> rejected, budget goes negative).
      //            v2 must NOT be admitted -- rejected batch stops iteration.
      // Trigger 2: v1 batch admitted (fresh budget, deadlock protection). v2 (1 file) admitted.
      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "3",
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckProgress(Seq(2, 5)),
        CheckAnswer(
          (0, 0, 0, "insert", 0),
          (1, 1, 0, "insert", 0),
          (0, 0, 0, "update_preimage", 1),
          (0, 0, 1, "update_postimage", 1),
          (1, 1, 0, "update_preimage", 1),
          (1, 1, 1, "update_postimage", 1),
          (10, 0, 2, "insert", 2)
        )
      )
    }
  }

  test("maxFilesPerTrigger with Trigger.AvailableNow respects read limits") {
    withTempDir { inputDir =>
      // version 0 - 2 AddFiles
      spark.range(2)
        .withColumn("part", 'id % 2)
        .withColumn("col3", lit(0))
        .repartition(1)
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      // version 1 - 2 AddCDCFiles
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("0")))

      // version 2 - 2 AddCDCFiles
      deltaTable.update(expr("col3 < 2"), Map("col3" -> lit("1")))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "3",
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      // test whether the AddCDCFile commits do not get split up.
      val rowsPerBatch = Seq(
        2, // 2 rows from the 2 AddFile
        4, // 4 rows(pre and post image) from the 2 AddCDCFiles
        4 // 4 rows(pre and post image) from 2 AddCDCFiles
      )

      testStream(df)(
        StartStream(Trigger.AvailableNow),
        Execute { query =>
          assert(query.awaitTermination(streamingTimeout.toMillis))
        },
        CheckProgress(rowsPerBatch),
        CheckAnswer(
          (0, 0, 0, "insert", 0),
          (1, 1, 0, "insert", 0),
          (0, 0, 0, "update_preimage", 1),
          (0, 0, 0, "update_postimage", 1),
          (1, 1, 0, "update_preimage", 1),
          (1, 1, 0, "update_postimage", 1),
          (0, 0, 0, "update_preimage", 2),
          (0, 0, 1, "update_postimage", 2),
          (1, 1, 0, "update_preimage", 2),
          (1, 1, 1, "update_postimage", 2)
        )
      )
    }
  }

  /**
   * Writes 8 rows in 2 files at version 0. Then overwrites them at version 1 with 8 rows that have
   * a new value, in 2 new files. Version 1 has 2 AddFiles, 2 RemoveFiles, and no AddCDCFiles.
   */
  private def writeTableWithOverwriteCommit(path: String): Unit = {
    spark.range(8).withColumn("value", lit(0L)).repartition(2)
      .write.format("delta").save(path)
    spark.range(8).withColumn("value", lit(1L)).repartition(2)
      .write.format("delta").mode("overwrite").save(path)
    val overwriteActions = DeltaLog.forTable(spark, path).getChanges(1).next()._2
    assert(overwriteActions.count(_.isInstanceOf[AddFile]) === 2)
    assert(overwriteActions.count(_.isInstanceOf[RemoveFile]) === 2)
    assert(!overwriteActions.exists(_.isInstanceOf[AddCDCFile]))
  }

  /**
   * Streams the CDF of the table at `path` from version 0 into a sink that applies each batch to
   * an in-memory table keyed by `id`, as a MERGE-based sink does: first the deletes of the batch,
   * then the inserts. Returns the final sink table (id -> value) and, for each non-empty batch,
   * the number of change rows per commit version.
   *
   * @param checkpointPath the checkpoint to use; a new temporary one when empty.
   * @param failOnVersion when set, the sink throws on the first batch with a change row of this
   *                      commit version, before it applies the batch.
   */
  private def runCDFStreamIntoKeyedSink(
      path: String,
      options: Map[String, String],
      checkpointPath: Option[String] = None,
      failOnVersion: Option[Long] = None): (Map[Long, Long], Seq[Map[Long, Int]]) = {
    val sinkTable = mutable.Map.empty[Long, Long]
    val rowsPerVersionInBatches = mutable.ArrayBuffer.empty[Map[Long, Int]]
    def commitVersion(row: Row): Long = row.getAs[Long](CDCReader.CDC_COMMIT_VERSION)
    def applyBatch(batch: DataFrame, batchId: Long): Unit = {
      val rows = batch.collect()
      if (failOnVersion.exists(version => rows.exists(commitVersion(_) == version))) {
        throw new IllegalStateException(s"Injected failure in batch $batchId")
      }
      if (rows.nonEmpty) {
        def changeType(row: Row): String = row.getAs[String](CDCReader.CDC_TYPE_COLUMN_NAME)
        rows.filter(changeType(_) == CDCReader.CDC_TYPE_DELETE)
          .foreach(row => sinkTable.remove(row.getAs[Long]("id")))
        rows.filter(changeType(_) == CDCReader.CDC_TYPE_INSERT)
          .foreach(row => sinkTable(row.getAs[Long]("id")) = row.getAs[Long]("value"))
        rowsPerVersionInBatches += rows
          .groupBy(commitVersion)
          .map { case (version, versionRows) => version -> versionRows.length }
      }
    }
    def run(checkpoint: String): Unit = {
      val query = loadCDCStream(path, options + (DeltaOptions.STARTING_VERSION_OPTION -> "0"))
        .writeStream
        .option("checkpointLocation", checkpoint)
        .foreachBatch(applyBatch _)
        .start()
      try {
        query.processAllAvailable()
        // The stream must run on the connector under test, not fall back to the other one.
        val expectedSource = if (useDsv2) "DeltaV2MicroBatchStream" else "DeltaSource"
        val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
        val sources = execution.committedOffsets.keysIterator.map(_.getClass.getSimpleName).toList
        assert(sources == Seq(expectedSource))
      } finally {
        query.stop()
      }
    }
    checkpointPath match {
      case Some(checkpoint) => run(checkpoint)
      case None => withTempDir(checkpointDir => run(checkpointDir.getCanonicalPath))
    }
    (sinkTable.toMap, rowsPerVersionInBatches.toSeq)
  }

  testRateLimit("commit with both adds and removes is admitted atomically", "2", "1b") {
    (key, value) =>
      withConf(DeltaSQLConf.STREAMING_CDF_ADMIT_MIXED_COMMITS_ATOMICALLY.key -> "true") {
        withTempDir { inputDir =>
          val path = inputDir.getCanonicalPath
          writeTableWithOverwriteCommit(path)
          val (sinkTable, rowsPerVersionInBatches) =
            runCDFStreamIntoKeyedSink(path, Map(key -> value))
          // All 16 change rows of version 1 (8 deletes and 8 inserts) are in one batch.
          assert(rowsPerVersionInBatches.filter(_.contains(1L)) === Seq(Map(1L -> 16)))
          assert(sinkTable === (0L until 8L).map(_ -> 1L).toMap)
        }
      }
  }

  testRateLimit("append-only commit is split across batches", "1", "1b") { (key, value) =>
    withTempDir { inputDir =>
      val path = inputDir.getCanonicalPath
      spark.range(8).withColumn("value", lit(0L)).repartition(4)
        .write.format("delta").save(path)
      assert(DeltaLog.forTable(spark, path).update().allFiles.count() === 4)
      val (sinkTable, rowsPerVersionInBatches) =
        runCDFStreamIntoKeyedSink(path, Map(key -> value))
      // Each of the 4 files of version 0 is in its own batch.
      assert(rowsPerVersionInBatches === Seq.fill(4)(Map(0L -> 2)))
      assert(sinkTable === (0L until 8L).map(_ -> 0L).toMap)
    }
  }

  test("commit with both adds and removes is split when atomic admission is disabled") {
    withConf(DeltaSQLConf.STREAMING_CDF_ADMIT_MIXED_COMMITS_ATOMICALLY.key -> "false") {
      withTempDir { inputDir =>
        val path = inputDir.getCanonicalPath
        writeTableWithOverwriteCommit(path)
        val (_, rowsPerVersionInBatches) = runCDFStreamIntoKeyedSink(
          path, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2"))
        // The 4 files of version 1 are split into 2 batches of 2 files (8 rows) each.
        assert(rowsPerVersionInBatches.filter(_.contains(1L)) ===
          Seq(Map(1L -> 8), Map(1L -> 8)))
      }
    }
  }

  test("commit with both adds and removes is deferred to the next batch when it does not fit") {
    withConf(DeltaSQLConf.STREAMING_CDF_ADMIT_MIXED_COMMITS_ATOMICALLY.key -> "true") {
      withTempDir { inputDir =>
        val path = inputDir.getCanonicalPath
        writeTableWithOverwriteCommit(path)
        // Batch 1 admits the 2 files of version 0, so 1 file of capacity is left. The 4 files of
        // version 1 do not fit, so none of them go into batch 1 and all of them go into batch 2.
        val (sinkTable, rowsPerVersionInBatches) = runCDFStreamIntoKeyedSink(
          path, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "3"))
        assert(rowsPerVersionInBatches === Seq(Map(0L -> 8), Map(1L -> 16)))
        assert(sinkTable === (0L until 8L).map(_ -> 1L).toMap)
      }
    }
  }

  test("rest of a commit with both adds and removes is admitted atomically after a restart") {
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        val path = inputDir.getCanonicalPath
        writeTableWithOverwriteCommit(path)
        val options = Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1")
        // With atomic admission off, the stream splits version 1 file by file. The sink fails in
        // the first batch of version 1, so the checkpoint ends after 1 of its 4 files.
        withConf(DeltaSQLConf.STREAMING_CDF_ADMIT_MIXED_COMMITS_ATOMICALLY.key -> "false") {
          intercept[StreamingQueryException] {
            runCDFStreamIntoKeyedSink(
              path, options, Some(checkpointDir.getCanonicalPath), failOnVersion = Some(1L))
          }
        }
        // After the restart, the planned batch runs again with its 1 file (4 rows). The other 3
        // files (12 rows) still have both adds and removes, so they go into one batch.
        withConf(DeltaSQLConf.STREAMING_CDF_ADMIT_MIXED_COMMITS_ATOMICALLY.key -> "true") {
          val (_, rowsPerVersionInBatches) =
            runCDFStreamIntoKeyedSink(path, options, Some(checkpointDir.getCanonicalPath))
          assert(rowsPerVersionInBatches === Seq(Map(1L -> 4), Map(1L -> 12)))
        }
      }
    }
  }

  test("excludeRegex works with cdc") {
    withTempDir { inputDir =>
      spark.range(2)
        .withColumn("part", 'id % 2)
        .repartition(1)
        .write
        .format("delta")
        .partitionBy("part")
        .save(inputDir.getAbsolutePath)

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0",
        DeltaOptions.EXCLUDE_REGEX_OPTION -> "part=0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((1, 1, "insert", 0)) // first file should get excluded
      )
    }
  }

  test("excludeRegex on cdcPath should not return Add/RemoveFiles") {
    withTempDir { inputDir =>
      // version 0 - 1 AddFile
      Seq(0).toDF("id")
        .withColumn("col2", lit("0"))
        .repartition(1)
        .write
        .format("delta")
        .save(inputDir.getAbsolutePath)

      val deltaTable = io.delta.tables.DeltaTable.forPath(inputDir.getAbsolutePath)
      // version 1 - 1 ChangeFile
      deltaTable.update(expr("col2 < 2"), Map("col2" -> lit("1")))

      val deltaLog = DeltaLog.forTable(spark, inputDir.getAbsolutePath)
      val excludePath = deltaLog.getChanges(1).next()._2
        .filter(_.isInstanceOf[AddCDCFile])
        .head
        .asInstanceOf[AddCDCFile]
        .path

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0",
        DeltaOptions.EXCLUDE_REGEX_OPTION -> excludePath
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((0, "0", "insert", 0)) // first file should get excluded
      )
    }
  }

  test("schema check for cdc stream") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        Seq(i).toDF.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        "startingVersion" -> "0"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer(
          (0, "insert", 0),
          (1, "insert", 1),
          (2, "insert", 2),
          (3, "insert", 3),
          (4, "insert", 4)
        ),
        // no schema changed exception should be thrown.
        AssertOnQuery { _ =>
          withMetadata(deltaLog, StructType.fromDDL("value int"))
          true
        },
        // Force processing of stream to prevent race condition between DeltaSource.getBatch and
        // DeltaSource.checkReadIncompatibleSchemaChanges
        ProcessAllAvailable(),
        AssertOnQuery { _ =>
          withMetadata(deltaLog, StructType.fromDDL("id int, value string"))
          true
        },
        ExpectFailure[DeltaIllegalStateException](t =>
          assert(t.getMessage.contains("Detected schema change")))
      )
    }
  }

  test("should not attempt to read a non exist version") {
    withTempDirs { (inputDir1, inputDir2, checkpointDir) =>
      spark.range(1, 2).write.format("delta").save(inputDir1.getCanonicalPath)
      spark.range(1, 2).write.format("delta").save(inputDir2.getCanonicalPath)

      def startQuery(): StreamingQuery = {
        val df1 = loadStreamWithOptions(inputDir1.getCanonicalPath, Map(
          "readChangeFeed" -> "true"
        ))
        val df2 = loadStreamWithOptions(inputDir2.getCanonicalPath, Map(
          "readChangeFeed" -> "true"
        ))
        df1.union(df2).writeStream
          .format("noop")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .start()
      }

      var q = startQuery()
      try {
        q.processAllAvailable()
        // current offsets:
        // source1: DeltaSourceOffset(reservoirVersion=1,index=0,isInitialSnapshot=true)
        // source2: DeltaSourceOffset(reservoirVersion=1,index=0,isInitialSnapshot=true)

        spark.range(1, 2).write.format("delta").mode("append").save(inputDir1.getCanonicalPath)
        spark.range(1, 2).write.format("delta").mode("append").save(inputDir2.getCanonicalPath)
        q.processAllAvailable()
        // current offsets:
        // source1: DeltaSourceOffset(reservoirVersion=2,index=-1,isInitialSnapshot=false)
        // source2: DeltaSourceOffset(reservoirVersion=2,index=-1,isInitialSnapshot=false)
        // Note: version 2 doesn't exist in source1

        spark.range(1, 2).write.format("delta").mode("append").save(inputDir2.getCanonicalPath)
        q.processAllAvailable()
        // current offsets:
        // source1: DeltaSourceOffset(reservoirVersion=2,index=-1,isInitialSnapshot=false)
        // source2: DeltaSourceOffset(reservoirVersion=3,index=-1,isInitialSnapshot=false)
        // Note: version 2 doesn't exist in source1

        q.stop()
        // Restart the query. It will call `getBatch` on the previous two offsets of `source1` which
        // are both DeltaSourceOffset(reservoirVersion=2,index=-1,isInitialSnapshot=false)
        // As version 2 doesn't exist, we should not try to load version 2 in this case.
        q = startQuery()
        q.processAllAvailable()
      } finally {
        q.stop()
      }
    }
  }

  // LC-1281: Ensure that when we would split batches into one file at a time, we still produce
  // correct CDF even in cases where the CDF may need to compare multiple file actions from the
  // same commit to be correct, such as with persistent deletion vectors.
  test("double delete-only on the same file") {
    withTempDir { tableDir =>
      val tablePath = tableDir.toString
      spark.range(start = 0L, end = 10L, step = 1L, numPartitions = 1).toDF("id")
        .write.format("delta").save(tablePath)

      executeDeleteSql(s"DELETE FROM delta.`$tablePath` WHERE id IN (1, 3, 6)")
      executeDeleteSql(s"DELETE FROM delta.`$tablePath` WHERE id IN (2, 4, 7)")

      val stream = loadStreamWithOptions(tablePath, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1",
        DeltaOptions.STARTING_VERSION_OPTION -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(stream)(
        ProcessAllAvailable(),
        CheckAnswer(
          (1L, "delete", 1L),
          (3L, "delete", 1L),
          (6L, "delete", 1L),
          (2L, "delete", 2L),
          (4L, "delete", 2L),
          (7L, "delete", 2L)
        )
      )
    }
  }

  test("CDC stream supports column pruning of data columns") {
    withTempDir { inputDir =>
      val path = inputDir.getCanonicalPath
      // version 0: three data columns. CDF is on by default via cdcConfig.defaultTablePropertyKey.
      Seq((1, "a", 100), (2, "b", 200)).toDF("id", "name", "value")
        .write.format("delta").save(path)
      // version 1: append more data so we get multiple commits worth of CDF events.
      Seq((3, "c", 300)).toDF("id", "name", "value")
        .write.format("delta").mode("append").save(path)

      // Project only id + _change_type, dropping the other two data columns. The Option B
      // refactor of CDCSchemaContext is what makes the pruned readDataSchema flow cleanly to
      // the reader; before it, this would have thrown IllegalStateException.
      val df = loadCDCStream(path, Map(DeltaOptions.STARTING_VERSION_OPTION -> "0"))
        .select("id", "_change_type")

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((1, "insert"), (2, "insert"), (3, "insert"))
      )
    }
  }

  test("CDC stream rejects reading row tracking metadata fields") {
    // Per Delta protocol ("Reader Requirements for Row Tracking"), readers cannot expose row
    // IDs or row commit versions while reading change data files from `cdc` actions. v1
    // enforces this by stripping row tracking fields from `_metadata.metadataSchemaFields`
    // when isCDCRead=true, so the analyzer can't resolve `_metadata.row_id`.
    withTempDir { inputDir =>
      val path = inputDir.getCanonicalPath
      // Enable both CDF and Row Tracking via writer options (works under STRICT V2 mode where
      // ALTER TABLE may be unavailable).
      Seq((1L, "Alice"), (2L, "Bob")).toDF("id", "name")
        .write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .option("delta.enableRowTracking", "true")
        .save(path)
      Seq((3L, "Charlie")).toDF("id", "name")
        .write.format("delta").mode("append").save(path)

      // v1 rejects at analysis time (selectExpr); v2 may surface the error later (during stream
      // execution). Wrap both in the intercept so we catch wherever it fires.
      val ex = intercept[Exception] {
        val df = loadCDCStream(path, Map(DeltaOptions.STARTING_VERSION_OPTION -> "0"))
          .selectExpr("id", "_metadata.row_id", "_change_type")
        testStream(df)(ProcessAllAvailable())
      }
      assert(
        ex.getMessage.toLowerCase(Locale.ROOT).contains("row_id"),
        s"Expected error mentioning row_id under CDC, got: ${ex.getMessage}"
      )
    }
  }

  test("CDC stream on partitioned table strips partition and CDC columns correctly") {
    // pruneColumns in CDC mode must strip both CDC tail columns (injected by CDCReadFunction)
    // and the partition column (not in data files) while keeping data columns intact.
    withTempDir { inputDir =>
      val path = inputDir.getCanonicalPath
      // DDL order: id, part (partition), name. Part sits in the middle.
      Seq((1L, "a", "Alice"), (2L, "b", "Bob")).toDF("id", "part", "name")
        .write.format("delta")
        .option("delta.enableChangeDataFeed", "true")
        .partitionBy("part")
        .save(path)

      val df = loadCDCStream(path, Map(DeltaOptions.STARTING_VERSION_OPTION -> "0"))
        .select("id", "part", "name")

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((1L, "a", "Alice"), (2L, "b", "Bob"))
      )
    }
  }

  test("CDC stream on column-mapped table passes through correctly") {
    // pruneColumns in CDC mode must handle column-mapped fields (logical->physical name
    // translation) while stripping CDC tail columns.
    withTempDir { inputDir =>
      val path = inputDir.getCanonicalPath
      // Enabling CM via df.write triggers DELTA_BLOCK_COLUMN_MAPPING_AND_CDC_OPERATION when
      // CDC is also set (CM setup is treated as a rename). Use DDL + INSERT instead.
      // Use the suite's CM mode so id-mode and name-mode subclasses each test their own mode.
      val cmMode = if (columnMappingMode == "none") "name" else columnMappingMode
      sql(s"CREATE TABLE delta.`$path` (id LONG, user_name STRING) USING delta " +
        s"TBLPROPERTIES ('delta.columnMapping.mode' = '$cmMode', " +
        "'delta.enableChangeDataFeed' = 'true')")
      // Use format("delta") (V1 write path) so Parquet files are written with physical column
      // names. sql("INSERT INTO") under V2ForceTest STRICT mode uses the V2 kernel writer which
      // omits the logical->physical name translation, causing CDC reads to return null values.
      Seq((1L, "Alice"), (2L, "Bob")).toDF("id", "user_name")
        .write.format("delta").mode("append").save(path)

      val df = loadCDCStream(path, Map(DeltaOptions.STARTING_VERSION_OPTION -> "0"))
        .select("id", "user_name")

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((1L, "Alice"), (2L, "Bob"))
      )
    }
  }
}

/**
 * Mixin that enables DVs for all operations and adds DV-specific CDC tests.
 * Mixed into both [[DeltaCDCStreamDeletionVectorSuite]] (V1) and the V2 equivalent.
 */
trait DeltaCDCStreamDeletionVectorMixin extends DeletionVectorsTestUtils {
  self: DeltaCDCStreamSuiteBase =>

  import deltaImplicits._

  override def beforeAll(): Unit = {
    super.beforeAll()
    enableDeletionVectorsForAllSupportedOperations(spark)
  }

  test("CDC DV-diff: only deleted rows appear, not surviving rows") {
    // Explicitly guards against wrong DV filter polarity (IF_CONTAINED vs IF_NOT_CONTAINED):
    // a wrong direction emits the 4 surviving rows instead of the 1 deleted row.
    withTempDir { inputDir =>
      spark.range(1, 6).toDF("id")
        .repartition(1)
        .write.format("delta").save(inputDir.getAbsolutePath)

      executeDeleteSql(s"DELETE FROM delta.`${inputDir.getAbsolutePath}` WHERE id = 3")

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.STARTING_VERSION_OPTION -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((3, "delete", 1))
      )
    }
  }

  test("CDC DV-diff: second delete emits only newly deleted rows, not prior deletions") {
    withTempDir { inputDir =>
      spark.range(1, 11).toDF("id")
        .repartition(1)
        .write.format("delta").save(inputDir.getAbsolutePath)

      val tablePath = inputDir.getAbsolutePath
      executeDeleteSql(s"DELETE FROM delta.`$tablePath` WHERE id = 3") // v1: Add(DV={3})+Remove
      executeDeleteSql(s"DELETE FROM delta.`$tablePath` WHERE id = 7") // v2: diff = {7} only

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.STARTING_VERSION_OPTION -> "2"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((7, "delete", 2))
      )
    }
  }

  test("CDC DV-diff: partitioned table includes correct partition values") {
    withTempDir { inputDir =>
      // id=1,2 in part=a; id=3,4 in part=b. Deleting id=2 leaves id=1 in part=a,
      // so Delta uses a DV (not a partition-prune remove). Partition value must flow through.
      Seq((1, "a"), (2, "a"), (3, "b"), (4, "b")).toDF("id", "part")
        .write.format("delta").partitionBy("part").save(inputDir.getAbsolutePath)

      executeDeleteSql(s"DELETE FROM delta.`${inputDir.getAbsolutePath}` WHERE id = 2")

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.STARTING_VERSION_OPTION -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((2, "a", "delete", 1))
      )
    }
  }

  test("CDC DV-diff: delete spanning multiple files produces one DV pair per file") {
    withTempDir { inputDir =>
      // Two separate appends produce two distinct parquet files.
      spark.range(1, 6).toDF("id").repartition(1)
        .write.format("delta").save(inputDir.getAbsolutePath)
      spark.range(6, 11).toDF("id").repartition(1)
        .write.format("delta").mode("append").save(inputDir.getAbsolutePath)

      // Delete one row from each file -> two same-path DV pairs in a single commit.
      executeDeleteSql(
        s"DELETE FROM delta.`${inputDir.getAbsolutePath}` WHERE id = 3 OR id = 8")

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.STARTING_VERSION_OPTION -> "2"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((3L, "delete", 2L), (8L, "delete", 2L))
      )
    }
  }

  test("CDC DV-diff: multi-file commit admitted all-or-nothing under maxFilesPerTrigger") {
    withTempDir { inputDir =>
      spark.range(1, 6).toDF("id").repartition(1)
        .write.format("delta").save(inputDir.getAbsolutePath)
      spark.range(6, 11).toDF("id").repartition(1)
        .write.format("delta").mode("append").save(inputDir.getAbsolutePath)

      executeDeleteSql(
        s"DELETE FROM delta.`${inputDir.getAbsolutePath}` WHERE id = 3 OR id = 8")

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.STARTING_VERSION_OPTION -> "2",
        DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((3L, "delete", 2L), (8L, "delete", 2L))
      )
    }
  }

  test("CDC DV-diff: maxBytesPerTrigger rate limits across DV-diff commits") {
    withTempDir { inputDir =>
      spark.range(1, 6).toDF("id").repartition(1)
        .write.format("delta").save(inputDir.getAbsolutePath)

      val tablePath = inputDir.getAbsolutePath
      executeDeleteSql(s"DELETE FROM delta.`$tablePath` WHERE id = 2") // v1
      executeDeleteSql(s"DELETE FROM delta.`$tablePath` WHERE id = 4") // v2

      val df = loadStreamWithOptions(inputDir.toString, Map(
        DeltaOptions.CDC_READ_OPTION -> "true",
        DeltaOptions.STARTING_VERSION_OPTION -> "1",
        "maxBytesPerTrigger" -> "1b"
      )).drop(CDCReader.CDC_COMMIT_TIMESTAMP)

      testStream(df)(
        ProcessAllAvailable(),
        CheckAnswer((2, "delete", 1), (4, "delete", 2))
      )
    }
  }
}

class DeltaCDCStreamDeletionVectorSuite extends DeltaCDCStreamSuite
  with DeltaCDCStreamDeletionVectorMixin

class DeltaCDCStreamSuite extends DeltaCDCStreamSuiteBase
// Batch sizes 1, 2, and 100 exercise different backfill behaviors in the commit coordinator.
// Batch size 1 triggers a backfill on every commit (commitVersion % 1 == 0), testing the most
// granular backfill path. Batch size 2 triggers backfill every other commit, testing the boundary
// between backfilled and unbackfilled commits. Batch size 100 leaves most commits unbackfilled,
// testing the production-like path where streaming must read from both the commit coordinator
// and the filesystem. This follows the same pattern as other CatalogManaged (CCv2) test suites
// (DeltaLogSuite, DeltaSourceSuite, etc.).

class DeltaCDCStreamWithCatalogManagedBatch1Suite
  extends DeltaCDCStreamSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class DeltaCDCStreamWithCatalogManagedBatch2Suite
  extends DeltaCDCStreamSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class DeltaCDCStreamWithCatalogManagedBatch100Suite
    extends DeltaCDCStreamSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}

abstract class DeltaCDCStreamColumnMappingSuiteBase extends DeltaCDCStreamSuite
  with ColumnMappingStreamingBlockedWorkflowSuiteBase with DeltaColumnMappingSelectedTestMixin {

  override protected def isCdcTest: Boolean = true


  override def runOnlyTests: Seq[String] = Seq(
    "no startingVersion should result fetch the entire snapshot",
    "user provided startingVersion",
    "maxFilesPerTrigger - 2 successive AddCDCFile commits",

    // streaming blocking semantics test
    "deltaLog snapshot should not be updated outside of the stream",
    "column mapping + streaming - allowed workflows - column addition",
    "column mapping + streaming - allowed workflows - upgrade to name mode",
    "column mapping + streaming: blocking workflow - drop column",
    "column mapping + streaming: blocking workflow - rename column",
    "CDC stream on column-mapped table passes through correctly"
  )

}

class DeltaCDCStreamIdColumnMappingSuite extends DeltaCDCStreamColumnMappingSuiteBase
  with DeltaColumnMappingEnableIdMode {
}

class DeltaCDCStreamNameColumnMappingSuite extends DeltaCDCStreamColumnMappingSuiteBase
  with DeltaColumnMappingEnableNameMode {
}
