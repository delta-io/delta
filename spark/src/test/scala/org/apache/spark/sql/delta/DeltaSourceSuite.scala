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

import java.io.{File, FileInputStream, FileNotFoundException, OutputStream, PrintWriter, StringWriter}
import java.net.URI
import java.nio.file.Files
import java.sql.Timestamp
import java.util.UUID
import java.util.concurrent.{ConcurrentLinkedQueue, TimeoutException}

import scala.concurrent.duration._
import scala.jdk.CollectionConverters._
import scala.language.implicitConversions

import org.apache.spark.sql.delta.DataFrameUtils
import org.apache.spark.sql.delta.DeltaTestUtils.{collectUsageLogs, modifyCommitTimestamp, modifyCommitTimestamps}
import org.apache.spark.sql.delta.Relocated
import org.apache.spark.sql.delta.actions.{AddFile, Protocol}
import org.apache.spark.sql.delta.coordinatedcommits.CatalogManagedMaintenanceIncompatible
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSQLConf, DeltaSource, DeltaSourceOffset}
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.test.shims.StreamingTestShims.{MemoryStream, OffsetSeqLog}
import org.apache.spark.sql.delta.test.shims.StreamingTestShims.{StreamingExecutionRelation, StreamingQueryWrapper}
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}
import org.apache.commons.io.FileUtils
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.hadoop.fs.{FileStatus, Path, RawLocalFileSystem}
import org.scalatest.time.{Seconds, Span}

import org.apache.spark.{SparkConf, SparkException, SparkThrowable}
import org.apache.spark.sql.{AnalysisException, DataFrame, Dataset, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.util.IntervalUtils
import org.apache.spark.sql.execution.datasources.v2.StreamingDataSourceV2ScanRelation
import org.apache.spark.sql.execution.streaming._
import org.apache.spark.sql.functions.when
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.{OutputMode, StreamingQuery, StreamingQueryException, Trigger}
import org.apache.spark.sql.streaming.util.StreamManualClock
import org.apache.spark.sql.types.{IntegerType, LongType, NullType, StringType, StructField, StructType}
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.{ManualClock, Utils}

class DeltaSourceSuite extends DeltaSourceSuiteBase
  with DeltaTableProvider
  with DeltaColumnMappingTestUtils
  with DeltaSQLCommandTest {

  // Many tests in this suite deliberately delete commit JSON files to exercise streaming's own
  // missing-commit-file / failOnDataLoss handling. The DeltaLog.getChangeLogFiles version-gap
  // validator (which throws in tests by default) would pre-empt that streaming-layer check
  // with a different error class, so disable the test-only throw suite-wide.
  override protected def sparkConf: SparkConf = super.sparkConf
    .set(DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key, "false")

  import deltaImplicits._

  def testNullTypeColumn(shouldDropNullTypeColumns: Boolean): Unit = {
    withTempPaths(3) { case Seq(sourcePath, sinkPath, checkpointPath) =>
      withSQLConf(
        DeltaSQLConf.DELTA_STREAMING_CREATE_DATAFRAME_DROP_NULL_COLUMNS.key ->
          shouldDropNullTypeColumns.toString) {

        spark.sql("select CAST(null as VOID) as nullTypeCol, id from range(10)")
          .write
          .format("delta")
          .mode("append")
          .save(sourcePath.getCanonicalPath)

        def runStream() = {
          loadStreamWithOptions(sourcePath.getCanonicalPath, Map.empty)
            // Need to drop null type columns because it's not supported by the writer.
            .drop("nullTypeCol")
            .writeStream
            .option("checkpointLocation", checkpointPath.getCanonicalPath)
            .format("delta")
            .start(sinkPath.getCanonicalPath)
            .processAllAvailable()
        }
        if (shouldDropNullTypeColumns) {
          val e = intercept[StreamingQueryException] {
            runStream()
          }
          assert(e.getErrorClass == "STREAM_FAILED")
          // This assertion checks the schema of the source did not change while processing a batch.
          assert(e.getMessage.contains("assertion failed: Invalid batch: nullTypeCol"))
        } else {
          runStream()
        }
      }
    }
  }

  test("streaming delta source should not drop null columns") {
    testNullTypeColumn(shouldDropNullTypeColumns = false)
  }

  test("streaming delta source should drop null columns without feature flag") {
    testNullTypeColumn(shouldDropNullTypeColumns = true)
  }

  test("no schema should throw an exception") {
    withTempDir { inputDir =>
      new File(inputDir, "_delta_log").mkdir()
      val e = intercept[AnalysisException] {
        loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
      }
      for (msg <- Seq("Table schema is not set", "CREATE TABLE")) {
        assert(e.getMessage.contains(msg))
      }
    }
  }

  test("disallow user specified schema") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      val e = intercept[AnalysisException] {
        spark.readStream
          .schema(StructType.fromDDL("a INT, b STRING"))
          .format("delta")
          .load(inputDir.getCanonicalPath)
      }
      for (
        msg <- Seq(
          "The schema provided for the source read doesn't match the schema of the Delta table")
      ) {
        assert(e.getMessage.contains(msg))
      }

      val e2 = intercept[Exception] {
        spark.readStream
          .schema(StructType.fromDDL("value STRING"))
          .format("delta")
          .load(inputDir.getCanonicalPath)
      }
      assert(e2.getMessage.contains("does not support user-specified schema"))
    }
  }

  test("allow user specified schema if consistent: v1 source") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      import org.apache.spark.sql.execution.datasources.DataSource
      // User-specified schema is allowed if it's consistent with the actual Delta table schema.
      // Here we use Spark internal APIs to trigger v1 source code path. That being said, we
      // are not fixing end-user behavior, but advanced Spark plugins.
      val v1DataSource = DataSource(
        spark,
        userSpecifiedSchema = Some(StructType.fromDDL("value STRING")),
        className = "delta",
        options = Map("path" -> inputDir.getCanonicalPath))
      DataFrameUtils.ofRows(spark, Relocated.StreamingRelation(v1DataSource))
    }
  }

  test("createSource should create source with empty or matching table schema provided") {
    withTempDir { tempDir =>
      val path = tempDir.getCanonicalPath

      sql(s"CREATE TABLE delta.`$path` (id INT NOT NULL, name STRING) USING delta")

      val deltaSource = new DeltaDataSource()
      val parameters = Map("path" -> path)
      val metadataPath = tempDir.getCanonicalPath + "/_metadata"

      val tableSchema = StructType(Seq(
        StructField("id", IntegerType, false),
        StructField("name", StringType, true)
      ))
      val emptySchema = new StructType()
      val allowedCreationSchemas = Seq(emptySchema, tableSchema)
      for (schema <- allowedCreationSchemas) {
        val source = deltaSource.createSource(
          sqlContext,
          metadataPath = metadataPath,
          schema = Some(schema),
          providerName = "delta",
          parameters = parameters
        )

        val actualSchema = source.asInstanceOf[DeltaSource].schema
        assert(actualSchema.fields.map(_.name).toSet == Set("id", "name"))
      }

      val conflictingSchemas = Seq(
        StructType(Seq(
          StructField("id", IntegerType, true)
          // missing field "name"
        )),
        StructType(Seq(
          StructField("id", IntegerType, false),
          StructField("name", StringType, true),
          StructField("age", IntegerType, true) // extra field
        ))
      )

      for (schema <- conflictingSchemas) {
        val e = intercept[Exception] {
          deltaSource.createSource(
            sqlContext,
            metadataPath = metadataPath,
            schema = Some(schema),
            providerName = "delta",
            parameters = parameters
          )
        }
        assert(e.getMessage.contains(
          "[DELTA_READ_SOURCE_SCHEMA_CONFLICT] " +
            "The schema provided for the source read doesn't match the schema of the Delta table"))
      }
    }
  }

  test("basic") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
        .filter($"value" contains "keep")

      testStream(df)(
        AddToReservoir(inputDir, Seq("keep1", "keep2", "drop3").toDF),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer("keep1", "keep2"),
        StopStream,
        AddToReservoir(inputDir, Seq("drop4", "keep5", "keep6").toDF),
        StartStream(),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer("keep1", "keep2", "keep5", "keep6"),
        AddToReservoir(inputDir, Seq("keep7", "drop8", "keep9").toDF),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer("keep1", "keep2", "keep5", "keep6", "keep7", "keep9")
      )
    }
  }

  test("session time zone reads timestamp partitions") {
    for (utcTimestampPartitionValues <- Seq(true, false)) {
      withTempDir { dir =>
        val sourcePath = new File(dir, "source").getCanonicalPath
        withSQLConf(
            DeltaSQLConf.UTC_TIMESTAMP_PARTITION_VALUES.key ->
              utcTimestampPartitionValues.toString) {
          withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
            sql("SELECT id, timestamp_micros(id * 1000000) AS part FROM range(1, 3)")
              .write.format("delta").partitionBy("part").save(sourcePath)
          }
          for ((timeZone, shiftSeconds) <- Seq(
              "PST" -> 28800L, "+8:00" -> -28800L, "-08:3" -> 28980L, "UTC" -> 0L)) {
            val expectedShiftSeconds = if (utcTimestampPartitionValues) 0L else shiftSeconds
            val expectedRows = Seq(1L, 2L).map { id =>
              Row(id, new Timestamp((id + expectedShiftSeconds) * 1000L))
            }
            withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> timeZone) {
              withClue(s"UTC timestamp partitions=$utcTimestampPartitionValues, " +
                  s"timeZone=$timeZone: ") {
                val stream = loadStreamWithOptions(sourcePath, Map.empty)
                testStream(stream)(
                  ProcessAllAvailable(),
                  CheckAnswer(expectedRows: _*))
              }
            }
          }
        }
      }
    }
  }

  test("malformed partition values in commits read as null") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      Seq((1, 1, 1.toByte, true), (2, 2, 2.toByte, false))
        .toDF("id", "p_int", "p_byte", "p_bool")
        .write.format("delta").partitionBy("p_int", "p_byte", "p_bool").save(path)
      // Re-add one file with partition values that do not parse as the column types, as a log
      // written by another writer may contain.
      val deltaLog = DeltaLog.forTable(spark, path)
      val file = deltaLog.update().allFiles.collect().find(_.partitionValues("p_int") == "1").get
      deltaLog.startTransaction().commit(
        Seq(file.copy(
          partitionValues = Map("p_int" -> "abc", "p_byte" -> "300", "p_bool" -> "yes"),
          dataChange = true)),
        DeltaOperations.ManualUpdate)

      for (ansiEnabled <- Seq("true", "false")) {
        withSQLConf(SQLConf.ANSI_ENABLED.key -> ansiEnabled) {
          withClue(s"ansi=$ansiEnabled: ") {
            // Starting at version 0 reads every file from the commits instead of a snapshot.
            val stream = loadStreamWithOptions(path, Map("startingVersion" -> "0"))
            testStream(stream)(
              ProcessAllAvailable(),
              CheckAnswer(
                Row(1, 1, 1.toByte, true),
                Row(2, 2, 2.toByte, false),
                Row(1, null, null, true)))
          }
        }
      }
    }
  }

  test("initial snapshot ends at base index of next version") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))
      // Add data before creating the stream, so that it becomes part of the initial snapshot.
      Seq("keep1", "keep2", "drop3").toDF.write
        .format("delta").mode("append").save(inputDir.getAbsolutePath)

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
        .filter($"value" contains "keep")

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        AssertOnQuery { q =>
          val offset = q.committedOffsets.iterator.next()._2.asInstanceOf[DeltaSourceOffset]
          assert(offset.reservoirVersion === 2)
          assert(offset.index === DeltaSourceOffset.BASE_INDEX)
          true
        },
        CheckAnswer("keep1", "keep2"),
        StopStream
      )
    }
  }

  test("allow to change schema before starting a streaming query") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF("id")
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      withMetadata(deltaLog, StructType.fromDDL("id STRING, value STRING"))

      (5 until 10).foreach { i =>
        val v = Seq(i.toString -> i.toString).toDF("id", "value")
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      val expected = (
          (0 until 5).map(_.toString -> null) ++ (5 until 10).map(_.toString).map(x => x -> x)
        ).toDF("id", "value").collect()
      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer(expected: _*)
      )
    }
  }

  testQuietly("disallow to change schema after starting a streaming query") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer((0 until 5).map(_.toString): _*),
        AssertOnQuery { _ =>
          withMetadata(deltaLog, StructType.fromDDL("id int, value int"))
          true
        },
        ExpectFailure[DeltaIllegalStateException](t =>
          assert(t.getMessage.contains("Detected schema change")))
      )
    }
  }

  test("maxFilesPerTrigger") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
        .writeStream
        .format("memory")
        .queryName("maxFilesPerTriggerTest")
        .start()
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 5)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(sql("SELECT * from maxFilesPerTriggerTest"), (0 until 5).map(_.toString).toDF)
      } finally {
        q.stop()
      }
    }
  }

  test("maxFilesPerTrigger: metadata checkpoint") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 20).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
        .writeStream
        .format("memory")
        .queryName("maxFilesPerTriggerTest")
        .start()
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 20)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(sql("SELECT * from maxFilesPerTriggerTest"), (0 until 20).map(_.toString).toDF)
      } finally {
        q.stop()
      }
    }
  }

  test("maxFilesPerTrigger: change and restart") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 10).foreach { i =>
        val v = Seq(i.toString).toDF()
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start(outputDir.getCanonicalPath)
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 10)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(
          spark.read.format("delta").load(outputDir.getAbsolutePath),
          (0 until 10).map(_.toString).toDF())
      } finally {
        q.stop()
      }

      (10 until 20).foreach { i =>
        val v = Seq(i.toString).toDF()
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q2 = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start(outputDir.getCanonicalPath)
      try {
        q2.processAllAvailable()
        val progress = q2.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 5)
        progress.foreach { p =>
          assert(p.numInputRows === 2)
        }

        checkAnswer(
          spark.read.format("delta").load(outputDir.getAbsolutePath),
          (0 until 20).map(_.toString).toDF())
      } finally {
        q2.stop()
      }
    }
  }

  test("restart reruns a planned but uncommitted first batch, then reads the rest") {
    Seq(false, true).foreach { availableNow =>
      withTempDirs { (inputDir, _, checkpointDir) =>
        val inputPath = inputDir.getCanonicalPath
        (0 until 3).foreach { i =>
          Seq(i.toString).toDF().write.mode("append").format("delta").save(inputPath)
        }
        val rows = new ConcurrentLinkedQueue[String]()
        val firstBatch0 = new ConcurrentLinkedQueue[String]()
        val replayBatch0 = new ConcurrentLinkedQueue[String]()
        def collectRows(batch0Sink: ConcurrentLinkedQueue[String]): (DataFrame, Long) => Unit =
          (batch, batchId) => {
            val values = batch.collect().map(_.getString(0))
            values.foreach(rows.add)
            if (batchId == 0) values.foreach(batch0Sink.add)
          }
        def startQuery(
            trigger: Trigger,
            maxFiles: String,
            batch0Sink: ConcurrentLinkedQueue[String]): StreamingQuery =
          loadStreamWithOptions(
            inputPath, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> maxFiles))
            .writeStream
            .trigger(trigger)
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch(collectRows(batch0Sink))
            .start()
        def seqOf(q: ConcurrentLinkedQueue[String]): Seq[String] =
          q.toArray(new Array[String](0)).toSeq
        def collectedRows(): Seq[String] = rows.toArray(new Array[String](0)).toSeq.sorted

        // The initial snapshot has three files and maxFilesPerTrigger=1, so the first run plans
        // three batches of one file each. Capture the one row that batch 0 reads.
        val q = startQuery(Trigger.ProcessingTime(0), maxFiles = "1", batch0Sink = firstBatch0)
        try q.processAllAvailable() finally q.stop()
        assert(collectedRows() === Seq("0", "1", "2"))
        assert(seqOf(firstBatch0).size === 1, "the first run's batch 0 should read one file")

        // Keep only the offsets of batch 0 and drop every commit: batch 0 is planned but not
        // committed. On restart, the source must rerun batch 0 and then read rows 1 and 2.
        def deleteBatch(dir: String, batchId: Int): Unit = {
          assert(new File(checkpointDir, s"$dir/$batchId").delete())
          new File(checkpointDir, s"$dir/.$batchId.crc").delete()
        }
        (0 until 3).foreach(deleteBatch("commits", _))
        (1 until 3).foreach(deleteBatch("offsets", _))
        rows.clear()

        // Restart with a higher limit. Batch 0 must replay its saved offset range (one file), not
        // re-plan from the initial offset; a re-plan would let the higher limit pull all three
        // files into batch 0.
          val q2 = startQuery(
            if (availableNow) Trigger.AvailableNow() else Trigger.ProcessingTime(0),
            maxFiles = "10",
            batch0Sink = replayBatch0)
          try {
            if (availableNow) {
              assert(q2.awaitTermination(streamingTimeout.toMillis))
            } else {
              q2.processAllAvailable()
            }
          } finally {
            q2.stop()
          }
        assert(collectedRows() === Seq("0", "1", "2"), s"availableNow=$availableNow")
        assert(
          seqOf(replayBatch0) === seqOf(firstBatch0),
          s"availableNow=$availableNow: replayed batch 0 must read the same row as the first run")
      }
    }
  }

  test("restart reruns a planned but uncommitted first batch after new commits") {
    Seq(None, Some("1")).foreach { maxFilesPerTrigger =>
      withTempDirs { (inputDir, _, checkpointDir) =>
        val inputPath = inputDir.getCanonicalPath
        val clue = s"maxFilesPerTrigger=$maxFilesPerTrigger"
        val options = maxFilesPerTrigger.map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> _).toMap
        def append(value: Int): Unit =
          Seq(value.toString).toDF().write.mode("append").format("delta").save(inputPath)
        def startQuery(sink: (DataFrame, Long) => Unit): StreamingQuery =
          loadStreamWithOptions(inputPath, options).writeStream
            .trigger(Trigger.AvailableNow())
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch(sink)
            .start()

        (0 until 3).foreach(append)
        // Fail in the sink so Spark saves the end offset but not the commit for batch 0.
        val plannedRows = new ConcurrentLinkedQueue[String]()
        val failure = new IllegalStateException("stop before committing batch 0")
        val first = startQuery { (batch, batchId) =>
          assert(batchId === 0L)
          batch.collect().foreach(row => plannedRows.add(row.getString(0)))
          throw failure
        }
        try {
          val error = intercept[StreamingQueryException] {
            first.awaitTermination(streamingTimeout.toMillis)
          }
          assert(error.getCause eq failure, clue)
        } finally {
          first.stop()
        }
        assert(plannedRows.size() === maxFilesPerTrigger.map(_.toInt).getOrElse(3), clue)

        append(3)
        val rows = new ConcurrentLinkedQueue[String]()
        val replayedRows = new ConcurrentLinkedQueue[String]()
        val restarted = startQuery { (batch, batchId) =>
          val values = batch.collect().map(_.getString(0))
          values.foreach(rows.add)
          if (batchId == 0) values.foreach(replayedRows.add)
        }
        try assert(restarted.awaitTermination(streamingTimeout.toMillis)) finally restarted.stop()
        assertReadsWithExpectedSource(restarted, clue)
        def sorted(q: ConcurrentLinkedQueue[String]): Seq[String] =
          q.toArray(new Array[String](0)).toSeq.sorted
        assert(sorted(rows) === Seq("0", "1", "2", "3"), clue)
        assert(sorted(replayedRows) === sorted(plannedRows), clue)
      }
    }
  }

  /** Fails unless `q` read its one source with the connector that this suite runs. */
  private def assertReadsWithExpectedSource(q: StreamingQuery, clue: String): Unit = {
    val expected = if (useDsv2) "DeltaV2MicroBatchStream" else "DeltaSource"
    val sources = q.asInstanceOf[StreamingQueryWrapper].streamingQuery.logicalPlan.collect {
      case relation: StreamingExecutionRelation => relation.source.getClass.getSimpleName
      case relation: StreamingDataSourceV2ScanRelation => relation.stream.getClass.getSimpleName
    }
    assert(sources == Seq(expected), s"expected one $expected, got $sources; $clue")
  }

  test("restart reruns an uncommitted first batch with startingVersion, then reads the rest") {
    // restartMaxFiles=10: the rerun keeps the planned range of batch 0. restartMaxFiles=1: the
    // batch after the rerun gets the end of batch 0 as its start, which is not a first batch.
    // A source that took it for one would plan batch 0 again and read nothing after it.
    for (availableNow <- Seq(false, true); restartMaxFiles <- Seq("1", "10")) {
      val clue = s"availableNow=$availableNow, restartMaxFiles=$restartMaxFiles"
      withTempDirs { (inputDir, _, checkpointDir) =>
        val inputPath = inputDir.getCanonicalPath
        // Version 0 is before startingVersion, so its row must never be read.
        (0 until 4).foreach { i =>
          Seq(i.toString).toDF().write.mode("append").format("delta").save(inputPath)
        }
        val rows = new ConcurrentLinkedQueue[String]()
        val firstBatch0 = new ConcurrentLinkedQueue[String]()
        val replayBatch0 = new ConcurrentLinkedQueue[String]()
        def collectRows(batch0Sink: ConcurrentLinkedQueue[String]): (DataFrame, Long) => Unit =
          (batch, batchId) => {
            val values = batch.collect().map(_.getString(0))
            values.foreach(rows.add)
            if (batchId == 0) values.foreach(batch0Sink.add)
          }
        def startQuery(
            trigger: Trigger,
            maxFiles: String,
            batch0Sink: ConcurrentLinkedQueue[String]): StreamingQuery =
          loadStreamWithOptions(
            inputPath,
            Map("startingVersion" -> "1", DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> maxFiles))
            .writeStream
            .trigger(trigger)
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .foreachBatch(collectRows(batch0Sink))
            .start()
        def seqOf(q: ConcurrentLinkedQueue[String]): Seq[String] =
          q.toArray(new Array[String](0)).toSeq

        // maxFilesPerTrigger=1 plans one batch for each of versions 1, 2 and 3.
        val q = startQuery(Trigger.ProcessingTime(0), maxFiles = "1", batch0Sink = firstBatch0)
        try q.processAllAvailable() finally q.stop()
        assertReadsWithExpectedSource(q, clue)
        assert(seqOf(rows).sorted === Seq("1", "2", "3"), clue)
        assert(seqOf(firstBatch0) === Seq("1"), clue)

        // Keep only the offsets of batch 0, so batch 0 is planned but not committed. On restart,
        // the source reruns batch 0, and the next batch must start after it.
        def deleteBatch(dir: String, batchId: Int): Unit = {
          assert(new File(checkpointDir, s"$dir/$batchId").delete())
          new File(checkpointDir, s"$dir/.$batchId.crc").delete()
        }
        (0 until 3).foreach(deleteBatch("commits", _))
        (1 until 3).foreach(deleteBatch("offsets", _))
        rows.clear()

        val q2 = startQuery(
          if (availableNow) Trigger.AvailableNow() else Trigger.ProcessingTime(0),
          maxFiles = restartMaxFiles,
          batch0Sink = replayBatch0)
        try {
          if (availableNow) {
            assert(q2.awaitTermination(streamingTimeout.toMillis))
          } else {
            q2.processAllAvailable()
          }
        } finally {
          q2.stop()
        }
        assertReadsWithExpectedSource(q2, clue)
        assert(seqOf(rows).sorted === Seq("1", "2", "3"), clue)
        assert(seqOf(replayBatch0) === Seq("1"), clue)
      }
    }
  }

  test("Trigger.AvailableNow with startingVersion, then a restart reads only the new version") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val inputPath = inputDir.getCanonicalPath
      (0 until 3).foreach { i =>
        Seq(i.toString).toDF().write.mode("append").format("delta").save(inputPath)
      }
      val rows = new ConcurrentLinkedQueue[String]()
      val collectRows: (DataFrame, Long) => Unit =
        (batch, _) => batch.collect().foreach(r => rows.add(r.getString(0)))
      def runAvailableNow(clue: String): Unit = {
        val q = loadStreamWithOptions(
            inputPath,
            Map("startingVersion" -> "1", DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
          .writeStream
          .trigger(Trigger.AvailableNow())
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .foreachBatch(collectRows)
          .start()
        try assert(q.awaitTermination(streamingTimeout.toMillis)) finally q.stop()
        assertReadsWithExpectedSource(q, clue)
      }
      def readRows(): Seq[String] = rows.toArray(new Array[String](0)).toSeq.sorted

      // The first run starts at version 1 and stops at the latest version, 2.
      runAvailableNow("first run")
      assert(readRows() === Seq("1", "2"))

      // The restart starts from the checkpoint: it ignores startingVersion and reads version 3.
      Seq("3").toDF().write.mode("append").format("delta").save(inputPath)
      rows.clear()
      runAvailableNow("restart")
      assert(readRows() === Seq("3"))
    }
  }

  testQuietly("maxFilesPerTrigger: invalid parameter") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      Seq(0, -1, "string").foreach { invalidMaxFilesPerTrigger =>
        val e = intercept[StreamingQueryException] {
          loadStreamWithOptions(
            inputDir.getCanonicalPath,
            Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> invalidMaxFilesPerTrigger.toString))
            .writeStream
            .format("console")
            .start()
            .processAllAvailable()
        }
        val cause = e.getCause.asInstanceOf[DeltaIllegalArgumentException]
        val condition = invalidMaxFilesPerTrigger match {
          case _: Int => "DELTA_ILLEGAL_OPTION.MUST_BE_POSITIVE_NUMBER"
          case _ => "DELTA_ILLEGAL_OPTION.MUST_BE_INTEGER"
        }
        checkError(
          cause,
          condition,
          parameters = Map(
            "input" -> invalidMaxFilesPerTrigger.toString,
            "name" -> DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION))
      }
    }
  }

  test("maxFilesPerTrigger: ignored when using Trigger.Once") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      def runTriggerOnceAndVerifyResult(expected: Seq[Int]): Unit = {
        val q = loadStreamWithOptions(
          inputDir.getCanonicalPath,
          Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
          .writeStream
          .format("memory")
          .trigger(Trigger.Once)
          .queryName("triggerOnceTest")
          .start()
        try {
          assert(q.awaitTermination(streamingTimeout.toMillis))
          assert(q.recentProgress.count(_.numInputRows != 0) == 1) // only one trigger was run
          checkAnswer(sql("SELECT * from triggerOnceTest"), expected.map(_.toString).toDF)
        } finally {
          q.stop()
        }
      }

      runTriggerOnceAndVerifyResult(0 until 5)

      // Write more data and start a second batch.
      (5 until 10).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }
      // Verify we can see all of latest data.
      runTriggerOnceAndVerifyResult(0 until 10)
    }
  }

  test("maxFilesPerTrigger: Trigger.AvailableNow respects read limits") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, inputDir)
      // Write versions 0, 1, 2, 3, 4.
      (0 to 4).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val stream = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .trigger(Trigger.AvailableNow)
        .queryName("maxFilesPerTriggerTest")

      var q = stream.start(outputDir.getCanonicalPath)
      try {
        assert(q.awaitTermination(streamingTimeout.toMillis))
        assert(q.recentProgress.length === 5)
        // The first 5 versions each contain one file. They are processed as part of the initial
        // snapshot (reservoir version 4) with one index per file.
        (0 to 3).foreach { i =>
          val p = q.recentProgress(i)
          assert(p.numInputRows === 1)
          val endOffset = JsonUtils.fromJson[DeltaSourceOffset](p.sources.head.endOffset)
          assert(endOffset == DeltaSourceOffset(
            endOffset.reservoirId, reservoirVersion = 4, index = i, isInitialSnapshot = true))
        }
        // The last batch ends at the base index of the next reservoir version (5).
        val p4 = q.recentProgress(4)
        assert(p4.numInputRows === 1)
        val endOffset = JsonUtils.fromJson[DeltaSourceOffset](p4.sources.head.endOffset)
        assert(endOffset == DeltaSourceOffset(
          endOffset.reservoirId,
          reservoirVersion = 5,
          index = DeltaSourceOffset.BASE_INDEX,
          isInitialSnapshot = false))

        checkAnswer(
          sql(s"SELECT * from delta.`${outputDir.getCanonicalPath}`"),
          (0 to 4).map(_.toString).toDF)

        // Restarting the stream should immediately terminate with no progress because no more data
        q = stream.start(outputDir.getCanonicalPath)
        assert(q.awaitTermination(streamingTimeout.toMillis))
        // The streaming engine always reports one batch, even if it's empty.
        assert(q.recentProgress.length === 1)
        assert(q.recentProgress(0).sources.head.startOffset ==
          q.recentProgress(0).sources.head.endOffset)

        // Write versions 5, 6, 7.
        (5 to 7).foreach { i =>
          val v = Seq(i.toString).toDF
          v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }

        q = stream.start(outputDir.getCanonicalPath)
        assert(q.awaitTermination(streamingTimeout.toMillis))
        // These versions are processed one by one outside the initial snapshot.
        assert(q.recentProgress.length === 3)

        (5 to 7).foreach { i =>
          val p = q.recentProgress(i - 5)
          assert(p.numInputRows === 1)
          val endOffset = JsonUtils.fromJson[DeltaSourceOffset](p.sources.head.endOffset)
          assert(endOffset == DeltaSourceOffset(
            endOffset.reservoirId,
            reservoirVersion = i + 1,
            index = DeltaSourceOffset.BASE_INDEX,
            isInitialSnapshot = false))
        }

        // Restarting the stream should immediately terminate with no progress because no more data
        q = stream.start(outputDir.getCanonicalPath)
        assert(q.awaitTermination(streamingTimeout.toMillis))
        assert(q.recentProgress.length === 1)
        assert(q.recentProgress(0).sources.head.startOffset ==
          q.recentProgress(0).sources.head.endOffset)
      } finally {
        q.stop()
      }
    }
  }

  test("Trigger.AvailableNow with an empty table") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (value STRING) USING delta")

      val stream = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"))
        .writeStream
        .format("memory")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .trigger(Trigger.AvailableNow)
        .queryName("emptyTableTriggerAvailableNow")

      var q = stream.start()
      try {
        assert(q.awaitTermination(10000))
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 0)
      } finally {
        q.stop()
      }
    }
  }

  test("maxBytesPerTrigger: process at least one file") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "1b"))
        .writeStream
        .format("memory")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .queryName("maxBytesPerTriggerTest")
        .start()
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 5)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(sql("SELECT * from maxBytesPerTriggerTest"), (0 until 5).map(_.toString).toDF)
      } finally {
        q.stop()
      }
    }
  }

  test("maxBytesPerTrigger: metadata checkpoint") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 20).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "1b"))
        .writeStream
        .format("memory")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .queryName("maxBytesPerTriggerTest")
        .start()
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 20)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(sql("SELECT * from maxBytesPerTriggerTest"), (0 until 20).map(_.toString).toDF)
      } finally {
        q.stop()
      }
    }
  }

  test("maxBytesPerTrigger: change and restart") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 10).foreach { i =>
        val v = Seq(i.toString).toDF()
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "1b"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start(outputDir.getCanonicalPath)
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 10)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(
          spark.read.format("delta").load(outputDir.getAbsolutePath),
          (0 until 10).map(_.toString).toDF())
      } finally {
        q.stop()
      }

      (10 until 20).foreach { i =>
        val v = Seq(i.toString).toDF()
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val q2 = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "100g"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start(outputDir.getCanonicalPath)
      try {
        q2.processAllAvailable()
        val progress = q2.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 1)
        progress.foreach { p =>
          assert(p.numInputRows === 10)
        }

        checkAnswer(
          spark.read.format("delta").load(outputDir.getAbsolutePath),
          (0 until 20).map(_.toString).toDF())
      } finally {
        q2.stop()
      }
    }
  }

  testQuietly("maxBytesPerTrigger: invalid parameter") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      Seq(0, -1, "string").foreach { invalidMaxBytesPerTrigger =>
        val e = intercept[StreamingQueryException] {
          loadStreamWithOptions(
            inputDir.getCanonicalPath,
            Map(DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> invalidMaxBytesPerTrigger.toString))
            .writeStream
            .format("console")
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .start()
            .processAllAvailable()
        }
        assert(e.getCause.isInstanceOf[IllegalArgumentException])
        for (msg <- Seq("Invalid", DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION, "size")) {
          assert(e.getCause.getMessage.contains(msg))
        }
      }
    }
  }

  test("maxBytesPerTrigger: Trigger.AvailableNow respects read limits") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, inputDir)
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      val stream = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "1b"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .trigger(Trigger.AvailableNow)
        .queryName("maxBytesPerTriggerTest")

      var q = stream.start(outputDir.getCanonicalPath)
      try {
        assert(q.awaitTermination(streamingTimeout.toMillis))
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 5)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(
          sql(s"SELECT * from delta.`${outputDir.getCanonicalPath}`"),
          (0 until 5).map(_.toString).toDF)

        // Restarting the stream should immediately terminate with no progress because no more data
        q = stream.start(outputDir.getCanonicalPath)
        assert(q.awaitTermination(streamingTimeout.toMillis))
        assert(q.recentProgress.length === 1)
        assert(q.recentProgress(0).sources.head.startOffset ==
          q.recentProgress(0).sources.head.endOffset)
      } finally {
        q.stop()
      }
    }
  }

  test("maxBytesPerTrigger: max bytes and max files together") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 5).foreach { i =>
        val v = Seq(i.toString).toDF
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      // should process a file at a time due to MAX_FILES_PER_TRIGGER_OPTION
      val q = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(
          DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1",
          DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "100gb"))
        .writeStream
        .format("memory")
        .queryName("maxBytesPerTriggerTest")
        .start()
      try {
        q.processAllAvailable()
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 5)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(sql("SELECT * from maxBytesPerTriggerTest"), (0 until 5).map(_.toString).toDF)
      } finally {
        q.stop()
      }

      val q2 = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(
          DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2",
          DeltaOptions.MAX_BYTES_PER_TRIGGER_OPTION -> "1b"))
        .writeStream
        .format("memory")
        .queryName("maxBytesPerTriggerTest")
        .start()
      try {
        q2.processAllAvailable()
        val progress = q2.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === 5)
        progress.foreach { p =>
          assert(p.numInputRows === 1)
        }
        checkAnswer(sql("SELECT * from maxBytesPerTriggerTest"), (0 until 5).map(_.toString).toDF)
      } finally {
        q2.stop()
      }
    }
  }

  // DeltaSourceOffset unit tests have been moved to DeltaSourceOffsetSuite.

  testQuietly("streaming query should fail when table is deleted and recreated with new id") {
    withTempDir { inputDir =>
      val tablePath = new Path(inputDir.toURI)
      val deltaLog = DeltaLog.forTable(spark, tablePath)
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
        .filter($"value" contains "keep")

      testStream(df)(
        AddToReservoir(inputDir, Seq("keep1", "keep2", "drop3").toDF),
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer("keep1", "keep2"),
        StopStream,
        AssertOnQuery { _ =>
          Utils.deleteRecursively(inputDir)
          // This test deletes and recreates a table at the same path. The InMemoryCommitCoordinator
          // keys on logPath, so stale coordinator state from the old table must be cleared before
          // the new table is created. In production, UC handles table lifecycle management, so
          // explicit coordinator cleanup is not needed.
          if (catalogOwnedDefaultCreationEnabledInTests) {
            deleteCatalogManagedTableFromCommitCoordinator(tablePath)
          }
          val deltaLog = DeltaLog.forTable(spark, tablePath)
          // All Delta tables in tests use the same tableId by default. Here we pass a new tableId
          // to simulate a new table creation in production
          withMetadata(deltaLog, StructType.fromDDL("value STRING"), tableId = Some("tableId-1234"))
          true
        },
        StartStream(),
        ExpectFailure[DeltaIllegalStateException] { e =>
          for (msg <- Seq("delete", "checkpoint", "restart")) {
            assert(e.getMessage.contains(msg))
          }
        }
      )
    }
  }

  test("excludeRegex works and doesn't mess up offsets across restarts - parquet version") {
    withTempDir { inputDir =>
      val chk = new File(inputDir, "_checkpoint").toString

      def excludeReTest(s: Option[String], expected: String*): Unit = {
        val options = s.map(regex =>
          Map(DeltaOptions.EXCLUDE_REGEX_OPTION -> regex)).getOrElse(Map.empty)
        val df = loadStreamWithOptions(inputDir.getCanonicalPath, options).groupBy('value).count
        testStream(df, OutputMode.Complete())(
          StartStream(checkpointLocation = chk),
          AssertOnQuery { sq => sq.processAllAvailable(); true },
          CheckLastBatch(expected.map((_, 1)): _*),
          StopStream
        )
      }

      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))

      def writeFile(name: String, content: String): AddFile = {
        FileUtils.write(new File(inputDir, name), content)
        // CatalogManaged (CCv2) tables auto-enable row tracking, which requires numRecords in
        // AddFile stats to assign base row IDs. Without numRecords, the commit fails with
        // DELTA_ROW_ID_ASSIGNMENT_WITHOUT_STATS.
        AddFile(name, Map.empty, content.length, System.currentTimeMillis(), dataChange = true,
          stats = s"""{"numRecords": 1}""")
      }

      def commitFiles(files: AddFile*): Unit = {
        deltaLog.startTransaction().commit(files, DeltaOperations.ManualUpdate)
      }

      Seq("abc", "def").toDF().write.format("delta").save(inputDir.getAbsolutePath)
      commitFiles(
        writeFile("batch1-ignore-file1", "ghi"),
        writeFile("batch1-ignore-file2", "jkl")
      )
      excludeReTest(Some("ignore"), "abc", "def")
    }
  }

  testQuietly("excludeRegex throws good error on bad regex pattern") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      val e = intercept[StreamingQueryException] {
        loadStreamWithOptions(
          inputDir.getCanonicalPath,
          Map(DeltaOptions.EXCLUDE_REGEX_OPTION -> "[abc"))
          .writeStream
          .format("console")
          .start()
          .awaitTermination()
      }.cause
      assert(e.isInstanceOf[IllegalArgumentException])
      assert(e.getMessage.contains(DeltaOptions.EXCLUDE_REGEX_OPTION))
    }
  }

  test("a fast writer should not starve a Delta source") {
    val deltaPath = Utils.createTempDir().getCanonicalPath
    val checkpointPath = Utils.createTempDir().getCanonicalPath
    val writer = spark.readStream
      .format("rate")
      .load()
      .writeStream
      .format("delta")
      .option("checkpointLocation", checkpointPath)
      .start(deltaPath)
    try {
      eventually(timeout(streamingTimeout)) {
        assert(spark.read.format("delta").load(deltaPath).count() > 0)
      }
      val testTableName = "delta_source_test"
      withTable(testTableName) {
        val reader = loadStreamWithOptions(deltaPath, Map.empty)
          .writeStream
          .format("memory")
          .queryName(testTableName)
          .start()
        try {
          eventually(timeout(streamingTimeout)) {
            assert(spark.table(testTableName).count() > 0)
          }
        } finally {
          reader.stop()
        }
      }
    } finally {
      writer.stop()
    }
  }

  test("start from corrupt checkpoint") {
    withTempDir { inputDir =>
      val path = inputDir.getAbsolutePath
      for (i <- 1 to 5) {
        Seq(i).toDF("id").write.mode("append").format("delta").save(path)
      }
      val deltaLog = DeltaLog.forTable(spark, path)
      deltaLog.checkpoint()
      Seq(6).toDF("id").write.mode("append").format("delta").save(path)
      val checkpoints = new File(deltaLog.logPath.toUri).listFiles()
        .filter(f => FileNames.isCheckpointFile(new Path(f.getAbsolutePath)))
      checkpoints.last.delete()

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer(1, 2, 3, 4, 5, 6),
        StopStream
      )
    }
  }

  test("can consume new data without update") {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      // clear the cache so that the writer creates its own DeltaLog instead of reusing the reader's
      DeltaLog.clearCache()
      (0 until 3).foreach { i =>
        Seq(i.toString).toDF("value")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      // check that reader consumed new data without updating its DeltaLog
      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer("0", "1", "2")
      )
      assert(deltaLog.snapshot.version == 0)

      (3 until 5).foreach { i =>
        Seq(i.toString).toDF("value")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      // check that reader consumed new data without update despite checkpoint
      val writersLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      writersLog.checkpoint()
      testStream(df)(
        AssertOnQuery { q => q.processAllAvailable(); true },
        CheckAnswer("0", "1", "2", "3", "4")
      )
      assert(deltaLog.snapshot.version == 0)
    }
  }

  test("startingVersion specific version: new commits arrive after stream initialization") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // Add version 0 and version 1
      Seq(1, 2, 3).toDF("value").write.format("delta").save(inputDir.getCanonicalPath)
      Seq(4, 5, 6).toDF("value").write
        .format("delta").mode("append").save(inputDir.getCanonicalPath)

      // Start streaming from version 1
      val df = loadStreamWithOptions(
        inputDir.getCanonicalPath,
        Map(
          "startingVersion" -> "1",
          DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "1"
        )
      )

      val q = df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start(outputDir.getCanonicalPath)

      try {
        // Process version 1 only
        q.processAllAvailable()
        checkAnswer(
          spark.read.format("delta").load(outputDir.getCanonicalPath),
          Seq(4, 5, 6).toDF("value"))

        // Add version 2 and version 3 (after snapshotAtSourceInit was captured)
        Seq(7, 8, 9).toDF("value").write
          .format("delta").mode("append").save(inputDir.getCanonicalPath)
        Seq(10, 11, 12).toDF("value").write
          .format("delta").mode("append").save(inputDir.getCanonicalPath)

        q.processAllAvailable()
        checkAnswer(
          spark.read.format("delta").load(outputDir.getCanonicalPath),
          (4 to 12).toDF("value"))
      } finally {
        q.stop()
      }
    }
  }

  test(
      "can delete old files of a snapshot without update",
    CatalogManagedMaintenanceIncompatible
  ) {
    withTempDir { inputDir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      withMetadata(deltaLog, StructType.fromDDL("value STRING"))

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      // clear the cache so that the writer creates its own DeltaLog instead of reusing the reader's
      DeltaLog.clearCache()
      val clock = new ManualClock(System.currentTimeMillis())
      val writersLog = DeltaLog.forTable(spark, new Path(inputDir.toURI), clock)
      (0 until 3).foreach { i =>
        Seq(i.toString).toDF("value")
          .write.mode("append").format("delta").save(inputDir.getCanonicalPath)
      }

      // Create a checkpoint so that logs before checkpoint can be expired and deleted
      writersLog.checkpoint()
      // This isn't stable, but it shouldn't change during the test.
      val tahoeId = deltaLog.unsafeVolatileTableId

      testStream(df)(
        StartStream(Trigger.ProcessingTime("10 seconds"), new StreamManualClock),
        AdvanceManualClock(10 * 1000L),
        CheckLastBatch("0", "1", "2"),
        Assert {
          val defaultLogRetentionMillis = DeltaConfigs.getMilliSeconds(
            IntervalUtils.safeStringToInterval(
              UTF8String.fromString(DeltaConfigs.LOG_RETENTION.defaultValue)))
          clock.advance(defaultLogRetentionMillis + 100000000L)

          // Delete all logs before checkpoint
          writersLog.cleanUpExpiredLogs(writersLog.snapshot)

          // Check that the first few log files have been deleted
          val logPath = new File(inputDir, "_delta_log")
          val logVersions = logPath.listFiles().map(_.getName)
              .filter(_.endsWith(".json"))
              .map(_.stripSuffix(".json").toInt)

          !logVersions.contains(0) && !logVersions.contains(1)
        },
        Assert {
          (3 until 5).foreach { i =>
            Seq(i.toString).toDF("value")
              .write.mode("append").format("delta").save(inputDir.getCanonicalPath)
          }
          true
        },
        // can process new data without update, despite that previous log files have been deleted
        AdvanceManualClock(10 * 1000L),
        AdvanceManualClock(10 * 1000L),
        CheckNewAnswer("3", "4")
      )
      assert(deltaLog.snapshot.version == 0)
    }
  }

  test("Delta sources don't write offsets with null json") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      Seq(1, 2, 3).toDF("x").write.format("delta").save(inputDir.toString)

      val df = loadStreamWithOptions(inputDir.toString, Map.empty)
      val stream = df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .start(outputDir.toString)
      stream.processAllAvailable()
      val offsetFile = checkpointDir.toString + "/offsets/0"

      // Make sure JsonUtils doesn't serialize it as null
      val deltaSourceOffsetLine =
        scala.io.Source.fromFile(offsetFile).getLines.toSeq.last
      val deltaSourceOffset = JsonUtils.fromJson[DeltaSourceOffset](deltaSourceOffsetLine)
      assert(deltaSourceOffset.json != null, "Delta sources shouldn't write null json field")

      // Make sure OffsetSeqLog won't choke on the offset we wrote
      withTempDir { logPath =>
        new OffsetSeqLog(spark, logPath.toString) {
          val offsetSeq = this.deserialize(new FileInputStream(offsetFile))
          val out = new OutputStream() { override def write(b: Int): Unit = { } }
          this.serialize(offsetSeq, out)
        }
      }

      stream.stop()
    }
  }

  test("Delta source advances with non-data inserts and generates empty dataframe for " +
    "non-data operations") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // Version 0
      Seq(1L, 2L, 3L).toDF("x").write.format("delta").save(inputDir.toString)

      val df = loadStreamWithOptions(inputDir.toString, Map.empty)

      val stream = df
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .foreachBatch(
          (outputDf: DataFrame, bid: Long) => {
              // Apart from first batch, rest of batches work with non-data operations
              // for which we expect an empty dataframe to be generated.
              if (bid > 0) {
                assert(outputDf.isEmpty)
              }
              outputDf
                .write
                .format("delta")
                .mode("append")
                .save(outputDir.toString)
            }
        )
        .start()

      val deltaLog = DeltaLog.forTable(spark, inputDir.toString)
      def expectLatestOffset(offset: DeltaSourceOffset) {
          val lastOffset = DeltaSourceOffset(
            deltaLog.unsafeVolatileTableId,
            SerializedOffset(stream.lastProgress.sources.head.endOffset)
          )

          assert(lastOffset == offset)
      }

      try {
        stream.processAllAvailable()
        expectLatestOffset(DeltaSourceOffset(
          deltaLog.unsafeVolatileTableId,
          reservoirVersion = 1,
          DeltaSourceOffset.BASE_INDEX,
          isInitialSnapshot = false))

        deltaLog.startTransaction().commit(Seq(), DeltaOperations.ManualUpdate)
        stream.processAllAvailable()
        expectLatestOffset(DeltaSourceOffset(
          deltaLog.unsafeVolatileTableId,
          reservoirVersion = 2,
          DeltaSourceOffset.BASE_INDEX,
          isInitialSnapshot = false))

        deltaLog.startTransaction().commit(Seq(), DeltaOperations.ManualUpdate)
        stream.processAllAvailable()
        expectLatestOffset(DeltaSourceOffset(
          deltaLog.unsafeVolatileTableId,
          reservoirVersion = 3,
          DeltaSourceOffset.BASE_INDEX,
          isInitialSnapshot = false))
      } finally {
        stream.stop()
      }
    }
  }

  test("Rate limited Delta source advances with non-data inserts") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // Version 0
      Seq(1L, 2L, 3L).toDF("x").write.format("delta").save(inputDir.toString)

      val df = loadStreamWithOptions(inputDir.toString, Map.empty)
      val stream = df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .option("maxFilesPerTrigger", 2)
        .start(outputDir.toString)

      try {
        val deltaLog = DeltaLog.forTable(spark, inputDir.toString)
        def waitForOffset(offset: DeltaSourceOffset) {
          eventually(timeout(streamingTimeout)) {
            val lastOffset = DeltaSourceOffset(
              deltaLog.unsafeVolatileTableId,
              SerializedOffset(stream.lastProgress.sources.head.endOffset)
            )

            assert(lastOffset == offset)
          }
        }

        // Process the initial snapshot (version 0) and end up at the start of version 1 which
        // does not exist yet.
        stream.processAllAvailable()
        waitForOffset(DeltaSourceOffset(
          deltaLog.unsafeVolatileTableId, 1, DeltaSourceOffset.BASE_INDEX, false))

        // Add Versions 1, 2, 3, and 4
        for(i <- 1 to 4) {
          deltaLog.startTransaction().commit(Seq(), DeltaOperations.ManualUpdate)
        }

        // The manual commits don't have any files in them, but they do have indexes: BASE_INDEX
        // and END_INDEX. Neither of those indexes are counted for rate limiting. We end up at
        // v4[END_INDEX] which is then rounded up to v5[BASE_INDEX] even though v5 does not exist
        // yet.
        stream.processAllAvailable()
        waitForOffset(
          DeltaSourceOffset(deltaLog.unsafeVolatileTableId, 5, DeltaSourceOffset.BASE_INDEX, false))

        // Add Version 5
        deltaLog.startTransaction().commit(Seq(), DeltaOperations.ManualUpdate)

        // The stream progresses to v5[END_INDEX] which is rounded up to v6[BASE_INDEX]. (In prior
        // versions of the code we did not have END_INDEX. In that case the stream would not have
        // moved forward from v5, because there were no indexes after v5[BASE_INDEX].
        stream.processAllAvailable()
        waitForOffset(
          DeltaSourceOffset(deltaLog.unsafeVolatileTableId, 6, DeltaSourceOffset.BASE_INDEX, false))
      } finally {
        stream.stop()
      }
    }
  }

  /** A protocol action, as JSON, whose reader version the source must reject. */
  protected def unsupportedReaderProtocolJson: String =
    Protocol(minReaderVersion = Int.MaxValue).json

  testQuietly("Delta sources should verify the protocol reader version") {
    withTempDir { tempDir =>
      spark.range(0).write.format("delta").save(tempDir.getCanonicalPath)

      val df = loadStreamWithOptions(tempDir.getCanonicalPath, Map.empty)
      val stream = df.writeStream
        .format("console")
        .start()
      try {
        stream.processAllAvailable()

        val deltaLog = DeltaLog.forTable(spark, tempDir)
        deltaLog.store.write(
          FileNames.unsafeDeltaFile(deltaLog.logPath, deltaLog.snapshot.version + 1),
          // Write a reader version that the source does not support, to fail the streaming query
          Iterator(unsupportedReaderProtocolJson),
          overwrite = false,
          deltaLog.newDeltaHadoopConf())

        // The streaming query should fail because its version is too old
        val e = intercept[StreamingQueryException] {
          stream.processAllAvailable()
        }
        val cause = e.getCause
        val sw = new StringWriter()
        cause.printStackTrace(new PrintWriter(sw))
        assert(cause.isInstanceOf[InvalidProtocolVersionException],
          s"Caused by: ${sw.toString}")
      } finally {
        stream.stop()
      }
    }
  }

  /**
   * Writes a raw JSON commit at `version`. Delta Spark's writer rejects the table-feature mismatch
   * these tests need.
   */
  private def writeRawCommit(tablePath: String, version: Long, actions: Seq[String]): Unit = {
    val deltaLog = DeltaLog.forTable(spark, tablePath)
    deltaLog.store.write(
      FileNames.unsafeDeltaFile(deltaLog.logPath, version),
      actions.iterator,
      overwrite = false,
      deltaLog.newDeltaHadoopConf())
  }

  /**
   * The metadata and protocol actions of a commit that the table-feature check rejects. The
   * metadata sets delta.appendOnly, and the protocol (3,7) does not enable the appendOnly feature.
   */
  private def appendOnlyMismatchActions(tablePath: String): Seq[String] = {
    val metadata = DeltaLog.forTable(spark, tablePath).update().metadata
    Seq(
      metadata.copy(configuration = Map("delta.appendOnly" -> "true")).json,
      """{"protocol":{"minReaderVersion":3,"minWriterVersion":7,"readerFeatures":[],""" +
        """"writerFeatures":[]}}""")
  }

  private def commitAppendOnlyMismatch(tablePath: String): Unit = {
    val version = DeltaLog.forTable(spark, tablePath).update().version
    writeRawCommit(tablePath, version + 1, appendOnlyMismatchActions(tablePath))
  }

  private def commitAppendOnlyMismatchWithData(tablePath: String): Unit = {
    val version = DeltaLog.forTable(spark, tablePath).update().version
    val scratch = Utils.createTempDir()
    spark.range(3, 6).coalesce(1).write.mode("overwrite").parquet(scratch.getCanonicalPath)
    val dataFile = scratch.listFiles().filter(_.getName.endsWith(".parquet")).head
    java.nio.file.Files.copy(dataFile.toPath, new File(tablePath, dataFile.getName).toPath)
    val add = s"""{"add":{"path":"${dataFile.getName}","partitionValues":{},""" +
      s""""size":${dataFile.length()},"modificationTime":${System.currentTimeMillis()},""" +
      s""""dataChange":true}}"""
    writeRawCommit(tablePath, version + 1, appendOnlyMismatchActions(tablePath) :+ add)
  }

  private def committedBatches(checkpointPath: String): Set[String] = {
    Option(new File(checkpointPath, "commits").list()).map(_.toSet).getOrElse(Set.empty)
  }

  private def assertProtocolMetadataMismatch(e: Throwable): Unit = {
    val mismatch = ExceptionUtils.getThrowableList(e).toArray.collectFirst {
      case d: DeltaTableFeatureException => d
    }
    assert(mismatch.isDefined, e)
    checkError(
      mismatch.get,
      "DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH",
      parameters = Map("features" -> "appendOnly"))
  }

  test("protocol-metadata mismatch fails a stream that starts on the table") {
    assume(!catalogOwnedDefaultCreationEnabledInTests,
      "Raw commit files bypass the catalog-owned commit coordinator")
    withTempDir { dir =>
      withTempDir { ckpt =>
        val tablePath = dir.getCanonicalPath
        spark.range(0, 3).write.format("delta").save(tablePath)
        // Load the stream before the mismatch commit, so the error comes from starting it.
        val df = loadStreamWithOptions(tablePath, Map.empty)
        commitAppendOnlyMismatch(tablePath)
        val e = intercept[Throwable] {
          val query = df
            .writeStream
            .option("checkpointLocation", ckpt.getCanonicalPath)
            .format("noop")
            .start()
          try {
            query.awaitTermination(60000L)
          } finally {
            query.stop()
          }
        }
        assertProtocolMetadataMismatch(e)
      }
    }
  }

  test("protocol-metadata mismatch committed after a batch fails the running stream") {
    assume(!catalogOwnedDefaultCreationEnabledInTests,
      "Raw commit files bypass the catalog-owned commit coordinator")
    withTempDir { dir =>
      withTempDir { ckpt =>
        val tablePath = dir.getCanonicalPath
        val checkpointPath = ckpt.getCanonicalPath
        spark.range(0, 3).write.format("delta").save(tablePath)
        val df = loadStreamWithOptions(tablePath, Map.empty)
        var committedBeforeMismatch = Set.empty[String]
        testStream(df)(
          StartStream(checkpointLocation = checkpointPath),
          ProcessAllAvailable(),
          CheckAnswer(0L, 1L, 2L),
          Execute { _ => committedBeforeMismatch = committedBatches(checkpointPath) },
          Execute { _ => commitAppendOnlyMismatchWithData(tablePath) },
          ExpectFailure[DeltaTableFeatureException](e =>
            checkError(
              e.asInstanceOf[SparkThrowable],
              "DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH",
              parameters = Map("features" -> "appendOnly"))),
          Execute { q =>
            assert(!q.isActive)
            assert(committedBatches(checkpointPath) == committedBeforeMismatch)
          }
        )
      }
    }
  }

  /** Generate commits with the given timestamp in millis. */
  private def generateCommits(location: String, commits: Long*): Unit = {
    val deltaLog = DeltaLog.forTable(spark, location)
    var startVersion = deltaLog.snapshot.version + 1
    commits.foreach { ts =>
      val rangeStart = startVersion * 10
      val rangeEnd = rangeStart + 10
      spark.range(rangeStart, rangeEnd).write.format("delta").mode("append").save(location)
      modifyCommitTimestamp(deltaLog, startVersion, ts)
      startVersion += 1
    }
  }

  private implicit def durationToLong(duration: FiniteDuration): Long = {
    duration.toMillis
  }

  private def sparkTimestampString(timestamp: Long): String = {
    Seq(new Timestamp(timestamp)).toDF("ts")
      .select($"ts".cast("string")).as[String].head()
  }

  /** Disable log cleanup to avoid deleting logs we are testing. */
  protected def disableLogCleanup(tablePath: String): Unit = {
    executeDml(s"alter table delta.`$tablePath` " +
      s"set tblproperties (${DeltaConfigs.ENABLE_EXPIRED_LOG_CLEANUP.key} = false)")
  }

  testQuietly("startingVersion") {
    withTempDir { tableDir =>
      val tablePath = tableDir.getCanonicalPath
      val start = 1594795800000L
      generateCommits(tablePath, start, start + 20.minutes)

      def testStartingVersion(startingVersion: Long): Unit = {
        val df = loadStreamWithOptions(
          tablePath, Map("startingVersion" -> startingVersion.toString))
        val q = df.writeStream
          .format("memory")
          .queryName("startingVersion_test")
          .start()
        try {
          q.processAllAvailable()
        } finally {
          q.stop()
        }
      }

      for ((startingVersion, expected) <- Seq(
        0 -> (0 until 20),
        1 -> (10 until 20))
      ) {
        withTempView("startingVersion_test") {
          testStartingVersion(startingVersion)
          checkAnswer(
            spark.table("startingVersion_test"),
            expected.map(_.toLong).toDF())
        }
      }

      assert(intercept[StreamingQueryException] {
        testStartingVersion(-1)
      }.getMessage.contains("Invalid value '-1' for option 'startingVersion'"))
      assert(intercept[StreamingQueryException] {
        testStartingVersion(2)
      }.getMessage.contains("Cannot time travel Delta table to version 2"))

      // Create a checkpoint at version 2 and delete version 0
      disableLogCleanup(tablePath)
      val deltaLog = DeltaLog.forTable(spark, tablePath)
      assert(deltaLog.update().version == 2)
      deltaLog.checkpoint()
      new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 0).toUri).delete()

      // Cannot start from version 0
      assert(intercept[StreamingQueryException] {
        testStartingVersion(0)
      }.getMessage.contains("Cannot time travel Delta table to version 0"))

      // Can start from version 1 even if it's not recreatable
      // TODO: currently we would error out if we couldn't construct the snapshot to check column
      //  mapping enable tables. Unblock this once we roll out the proper semantics.
      withStreamingReadOnColumnMappingTableEnabled {
        withTempView("startingVersion_test") {
          testStartingVersion(1L)
          checkAnswer(
            spark.table("startingVersion_test"),
            (10 until 20).map(_.toLong).toDF())
        }
      }
    }
  }

  // Row tracking forces actions to appear after AddFiles within commits. This will verify that
  // we correctly skip processed commits, even when an AddFile is not the last action within a
  // commit.
  Seq(true, false).foreach { withRowTracking =>
    testQuietly(s"startingVersion should be ignored when restarting from a checkpoint, " +
      s"withRowTracking = $withRowTracking") {
      withTempDirs { (inputDir, outputDir, checkpointDir) =>
        val start = 1594795800000L
        withSQLConf(
          DeltaConfigs.ROW_TRACKING_ENABLED.defaultTablePropertyKey -> withRowTracking.toString) {
          generateCommits(inputDir.getCanonicalPath, start, start + 20.minutes)
        }

        def testStartingVersion(
            startingVersion: Long,
            checkpointLocation: String = checkpointDir.getCanonicalPath): Unit = {
          val q = loadStreamWithOptions(
            inputDir.getCanonicalPath,
            Map("startingVersion" -> startingVersion.toString))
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

        testStartingVersion(1L)
        checkAnswer(
          spark.read.format("delta").load(outputDir.getCanonicalPath),
          (10 until 20).map(_.toLong).toDF())

        // Add two new commits
        generateCommits(inputDir.getCanonicalPath, start + 40.minutes)
        disableLogCleanup(inputDir.getCanonicalPath)
        val deltaLog = DeltaLog.forTable(spark, inputDir.getCanonicalPath)
        assert(deltaLog.update().version == 3)
        deltaLog.checkpoint()

        // Make the streaming query move forward. When we restart here, we still need to touch
        // `DeltaSource.getStartingVersion` because the engine will call `getBatch`
        // that was committed (start is None) during the restart.
        testStartingVersion(1L)
        checkAnswer(
          spark.read.format("delta").load(outputDir.getCanonicalPath),
          (10 until 30).map(_.toLong).toDF())

        // Add one commit and delete version 0 and version 1
        generateCommits(inputDir.getCanonicalPath, start + 60.minutes)
        (0 to 1).foreach { v =>
          new File(FileNames.unsafeDeltaFile(deltaLog.logPath, v).toUri).delete()
        }

        // Although version 1 has been deleted, restarting the query should still work as we have
        // processed files in version 1.
        // In other words, query restart should ignore "startingVersion"
        // TODO: currently we would error out if we couldn't construct the snapshot to check column
        //  mapping enable tables. Unblock this once we roll out the proper semantics.
        withStreamingReadOnColumnMappingTableEnabled {
          testStartingVersion(1L)
          checkAnswer(
            spark.read.format("delta").load(outputDir.getCanonicalPath),
            // the gap caused by "alter table"
            ((10 until 30) ++ (40 until 50)).map(_.toLong).toDF())

          // But if we start a new query, it should fail.
          val newCheckpointDir = Utils.createTempDir()
          try {
            assert(intercept[StreamingQueryException] {
              testStartingVersion(1L, newCheckpointDir.getCanonicalPath)
            }.getMessage.contains("[2, 4]"))
          } finally {
            Utils.deleteRecursively(newCheckpointDir)
          }
        }
      }
    }
  }

  testQuietly("startingTimestamp") {
    withTempDir { tableDir =>
      val tablePath = tableDir.getCanonicalPath
      val start = 1594795800000L // 2020-07-14 23:50:00 PDT
      generateCommits(tablePath, start, start + 20.minutes)

      def testStartingTimestamp(startingTimestamp: String): Unit = {
        val q = loadStreamWithOptions(
          tablePath,
          Map("startingTimestamp" -> startingTimestamp))
          .writeStream
          .format("memory")
          .queryName("startingTimestamp_test")
          .start()
        try {
          q.processAllAvailable()
        } finally {
          q.stop()
        }
      }

      for ((startingTimestamp, expected) <- Seq(
        "2020-07-14" -> (0 until 20),
        "2020-07-14 23:40:00" -> (0 until 20),
        "2020-07-14 23:50:00" -> (0 until 20), // the timestamp of version 0
        "2020-07-14 23:50:01" -> (10 until 20),
        "2020-07-15" -> (10 until 20),
        "2020-07-15 00:00:00" -> (10 until 20),
        "2020-07-15 00:10:00" -> (10 until 20)) // the timestamp of version 1
      ) {
        withTempView("startingTimestamp_test") {
          testStartingTimestamp(startingTimestamp)
          checkAnswer(
            spark.table("startingTimestamp_test"),
            expected.map(_.toLong).toDF())
        }
      }
      checkError(
        intercept[StreamingQueryException] {
          testStartingTimestamp("2020-07-15 00:10:01")
        }.getCause.asInstanceOf[SparkThrowable],
        "DELTA_TIMESTAMP_GREATER_THAN_COMMIT",
        Some("42816"),
        parameters = Map(
          "providedTimestamp" -> "2020-07-15 00:10:01\\.0",
          "lastCommitTimestamp" -> ".*",
          "maximumTimestamp" -> ".*"),
        matchPVals = true)
      checkError(
        intercept[StreamingQueryException] {
          testStartingTimestamp("2020-07-16")
        }.getCause.asInstanceOf[SparkThrowable],
        "DELTA_TIMESTAMP_GREATER_THAN_COMMIT",
        Some("42816"),
        parameters = Map(
          "providedTimestamp" -> "2020-07-16 00:00:00\\.0",
          "lastCommitTimestamp" -> ".*",
          "maximumTimestamp" -> ".*"),
        matchPVals = true)
      checkError(
        intercept[StreamingQueryException] {
          testStartingTimestamp("i am not a timestamp")
        }.getCause.asInstanceOf[SparkThrowable],
        "DELTA_TIMESTAMP_INVALID",
        "42816",
        parameters = Map("expr" -> "'i am not a timestamp'"))

      // With non-strict parsing this produces null when casted to a timestamp and then parses
      // to 1970-01-01 (unix time 0).
      withSQLConf(DeltaSQLConf.DELTA_TIME_TRAVEL_STRICT_TIMESTAMP_PARSING.key -> "false") {
        withTempView("startingTimestamp_test") {
          testStartingTimestamp("i am not a timestamp")
          checkAnswer(
            spark.table("startingTimestamp_test"),
            (0L until 20L).toDF())
        }
      }

      // Create a checkpoint at version 2 and delete version 0
      disableLogCleanup(tablePath)
      val deltaLog = DeltaLog.forTable(spark, tablePath)
      assert(deltaLog.update().version == 2)
      deltaLog.checkpoint()
      new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 0).toUri).delete()

      // Can start from version 1 even if it's not recreatable
      // TODO: currently we would error out if we couldn't construct the snapshot to check column
      //  mapping enable tables. Unblock this once we roll out the proper semantics.
      withStreamingReadOnColumnMappingTableEnabled {
        withTempView("startingTimestamp_test") {
          testStartingTimestamp("2020-07-14")
          checkAnswer(
            spark.table("startingTimestamp_test"),
            (10 until 20).map(_.toLong).toDF())
        }
      }
    }
  }

  testWithDefaultCommitCoordinatorUnset("startingTimestamp with mid-history ICT") {
    withSQLConf(DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.defaultTablePropertyKey -> "false") {
      withTempDir { tableDir =>
        withTempView("startingTimestamp_test") {
          val tablePath = tableDir.getCanonicalPath
          val baseTimestamp = 1594795800000L // 2020-07-14 23:50:00 PDT
          val preIctCommit0Mtime = baseTimestamp
          val preIctCommit1Mtime = baseTimestamp + 20.minutes
          val preIctCommit2Mtime = baseTimestamp + 40.minutes
          generateCommits(
            tablePath,
            preIctCommit0Mtime,
            preIctCommit1Mtime,
            preIctCommit2Mtime)

          val deltaLog = DeltaLog.forTable(spark, tablePath)
          executeDml(s"ALTER TABLE delta.`$tablePath` " +
            s"SET TBLPROPERTIES ('${DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key}' = 'true')")

          val ictEnablementVersion = 3L
          val ictEnablementMtime = baseTimestamp + 60.minutes
          val ictEnablementTimestamp = baseTimestamp + 2.hours
          modifyCommitTimestamps(
            deltaLog,
            ictEnablementVersion,
            ictEnablementMtime,
            ictEnablementTimestamp)

          val firstPostIctVersion = 4L
          val firstPostIctRows = 40L until 50L
          val firstPostIctMtime = baseTimestamp + 80.minutes
          val firstPostIctTimestamp = baseTimestamp + 3.hours
          spark.range(firstPostIctRows.start, firstPostIctRows.end)
            .write.format("delta").mode("append").save(tablePath)
          modifyCommitTimestamps(
            deltaLog,
            firstPostIctVersion,
            firstPostIctMtime,
            firstPostIctTimestamp)

          val secondPostIctVersion = 5L
          val secondPostIctRows = 50L until 60L
          val secondPostIctMtime = baseTimestamp + 100.minutes
          val secondPostIctTimestamp = baseTimestamp + 4.hours
          spark.range(secondPostIctRows.start, secondPostIctRows.end)
            .write.format("delta").mode("append").save(tablePath)
          modifyCommitTimestamps(
            deltaLog,
            secondPostIctVersion,
            secondPostIctMtime,
            secondPostIctTimestamp)

          // Trap zone: after the first post-ICT file mtime, but before ICT enablement's ICT.
          val startingTimestamp = sparkTimestampString(baseTimestamp + 81.minutes)
          val q = loadStreamWithOptions(
            tablePath,
            Map("startingTimestamp" -> startingTimestamp))
            .writeStream
            .format("memory")
            .queryName("startingTimestamp_test")
            .start()
          try {
            q.processAllAvailable()
            // The timestamp resolves to v2; v3 only enables ICT, so rows start at v4.
            val expectedRows = (firstPostIctRows ++ secondPostIctRows).map(Row(_))
            checkAnswer(spark.table("startingTimestamp_test"), expectedRows)
          } finally {
            q.stop()
          }
        }
      }
    }
  }

  testQuietly("startingVersion and startingTimestamp are both set") {
    withTempDir { tableDir =>
      val tablePath = tableDir.getCanonicalPath
      generateCommits(tablePath, 0)
      val q = loadStreamWithOptions(
        tablePath,
        Map("startingVersion" -> "0", "startingTimestamp" -> "2020-07-15"))
        .writeStream
        .format("console")
        .start()
      try {
        assert(intercept[StreamingQueryException] {
          q.processAllAvailable()
        }.getMessage.contains("Please either provide 'startingVersion' or 'startingTimestamp'"))
      } finally {
        q.stop()
      }
    }
  }

  test("batch-only options are ignored in streaming") {
    // endingVersion and endingTimestamp are batch CDC options that DeltaSource does not enforce.
    // Each is accepted without error and the stream continues past the specified bound.
    // Note: versionAsOf and timestampAsOf are NOT passthrough - they throw
    // DELTA_UNSUPPORTED_TIME_TRAVEL_VIEWS at analysis time and are intentionally excluded here.
    val fmt = new java.text.SimpleDateFormat("yyyy-MM-dd HH:mm:ss")
    val ts2000 = fmt.format(new java.util.Date(2000))

    val passthroughOptions = Seq(
      "endingVersion" -> "1",
      "endingTimestamp" -> ts2000
    )

    passthroughOptions.foreach { case (optKey, optVal) =>
      withTempDir { inputDir =>
        val deltaLog = DeltaLog.forTable(spark, inputDir.getAbsolutePath)
        // version 0
        Seq(1, 2, 3).toDF("id").write.format("delta").save(inputDir.toString)
        modifyCommitTimestamp(deltaLog, 0, 1000)
        // version 1
        Seq(4, 5).toDF("id").write.mode("append").format("delta").save(inputDir.toString)
        modifyCommitTimestamp(deltaLog, 1, 2000)

        val df = loadStreamWithOptions(inputDir.toString, Map(
          "startingVersion" -> "0",
          optKey -> optVal
        ))

        testStream(df)(
          ProcessAllAvailable(),
          CheckAnswer(1, 2, 3, 4, 5),
          AddToReservoir(inputDir, Seq(6).toDF("id")), // version 2 - past any ending bound
          ProcessAllAvailable(),
          CheckAnswer(1, 2, 3, 4, 5, 6)
        )
      }
    }
  }

  test("startingVersion: user defined start works with mergeSchema") {
    withTempDir { inputDir =>
      withTempView("startingVersionTest") {
        spark.range(10)
          .write
          .format("delta")
          .mode("append")
          .save(inputDir.getCanonicalPath)

        // Change schema at version 1
        spark.range(10, 20)
          .withColumn("id2", 'id)
          .write
          .option("mergeSchema", "true")
          .format("delta")
          .mode("append")
          .save(inputDir.getCanonicalPath)

        // Change schema at version 2
        spark.range(20, 30)
          .withColumn("id2", 'id)
          .withColumn("id3", 'id)
          .write
          .option("mergeSchema", "true")
          .format("delta")
          .mode("append")
          .save(inputDir.getCanonicalPath)

        // check answer from version 1
        val q = loadStreamWithOptions(
          inputDir.getCanonicalPath,
          Map("startingVersion" -> "1")
        ).writeStream
          .format("memory")
          .queryName("startingVersionTest")
          .start()
        try {
          q.processAllAvailable()
          checkAnswer(
            sql("select * from startingVersionTest"),
            ((10 until 20).map(x => (x.toLong, x.toLong, "null")) ++
              (20 until 30).map(x => (x.toLong, x.toLong, x.toString)))
              .toDF("id", "id2", "id3")
              .selectExpr(
                "id",
                "id2",
                "CASE WHEN id3 = 'null' THEN NULL ELSE cast(id3 as long) END as id3")
          )
        } finally {
          q.stop()
        }
      }
    }
  }

  test("startingVersion latest") {
    withTempDir { dir =>
      withTempView("startingVersionTest") {
        val path = dir.getAbsolutePath
        spark.range(0, 10).write.format("delta").save(path)
        val q = loadStreamWithOptions(path, Map("startingVersion" -> "latest"))
          .writeStream
          .format("memory")
          .queryName("startingVersionLatest")
          .start()
        try {
          // Starting from latest shouldn't include any data at first, even the most recent version.
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), Seq.empty)

          // After we add some batches the stream should continue as normal.
          spark.range(10, 15).write.format("delta").mode("append").save(path)
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), (10 until 15).map(Row(_)))
          spark.range(15, 20).write.format("delta").mode("append").save(path)
          spark.range(20, 25).write.format("delta").mode("append").save(path)
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), (10 until 25).map(Row(_)))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("startingVersion latest defined before started") {
    withTempDir { dir =>
      withTempView("startingVersionTest") {
        val path = dir.getAbsolutePath
        spark.range(0, 10).write.format("delta").save(path)
        // Define the stream, but don't start it, before a second write. The startingVersion
        // latest should be resolved when the query *starts*, so there'll be no data even though
        // some was added after the stream was defined.
        val streamDef = loadStreamWithOptions(path, Map("startingVersion" -> "latest"))
          .writeStream
          .format("memory")
          .queryName("startingVersionLatest")
        spark.range(10, 20).write.format("delta").mode("append").save(path)
        val q = streamDef.start()

        try {
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), Seq.empty)
          spark.range(20, 25).write.format("delta").mode("append").save(path)
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), (20 until 25).map(Row(_)))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("startingVersion latest works on defined but empty table") {
    withTempDir { dir =>
      withTempView("startingVersionTest") {
        val path = dir.getAbsolutePath
        spark.range(0).write.format("delta").save(path)
        val streamDef = loadStreamWithOptions(path, Map("startingVersion" -> "latest"))
          .writeStream
          .format("memory")
          .queryName("startingVersionLatest")
        val q = streamDef.start()

        try {
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), Seq.empty)
          spark.range(0, 5).write.format("delta").mode("append").save(path)
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), (0 until 5).map(Row(_)))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("startingVersion latest calls update when starting") {
    withTempDir { dir =>
      withTempView("startingVersionTest") {
        val path = dir.getAbsolutePath
        spark.range(0).write.format("delta").save(path)

        val streamDef = loadStreamWithOptions(
          path,
          Map("startingVersion" -> "latest")
        ).writeStream
          .format("memory")
          .queryName("startingVersionLatest")
        val log = DeltaLog.forTable(spark, path)
        val originalSnapshot = log.snapshot
        val timestamp = System.currentTimeMillis()

        // We write out some new data, and then do a dirty reflection hack to produce an un-updated
        // Delta log. The stream should still update when started and not produce any data.
        spark.range(10).write.format("delta").mode("append").save(path)
        // The field is actually declared in the SnapshotManagement trait, but because traits don't
        // exist in the JVM DeltaLog is where it ends up in reflection.
        val snapshotField = classOf[DeltaLog].getDeclaredField("currentSnapshot")
        snapshotField.setAccessible(true)
        snapshotField.set(log, CapturedSnapshot(originalSnapshot, timestamp))

        val q = streamDef.start()

        try {
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionLatest"), Seq.empty)
        } finally {
          q.stop()
        }
      }
    }
  }

  test("startingVersion should work with rate time") {
    withTempDir { dir =>
      withTempView("startingVersionWithRateLimit") {
        val path = dir.getAbsolutePath
        // Create version 0 and version 1 and each version has two files
        spark.range(0, 5).repartition(2).write.mode("append").format("delta").save(path)
        spark.range(5, 10).repartition(2).write.mode("append").format("delta").save(path)

        val q = loadStreamWithOptions(
          path,
          Map(
            "startingVersion" -> "1",
            "maxFilesPerTrigger" -> "1"
          )
        ).writeStream
          .format("memory")
          .queryName("startingVersionWithRateLimit")
          .start()
        try {
          q.processAllAvailable()
          checkAnswer(sql("select * from startingVersionWithRateLimit"), (5 until 10).map(Row(_)))
          val id = DeltaLog.forTable(spark, path).snapshot.metadata.id
          val endOffsets = q.recentProgress
            .map(_.sources(0).endOffset)
            .map(offsetJson => DeltaSourceOffset(
              id,
              SerializedOffset(offsetJson)
            ))
          assert(endOffsets.toList ==
            DeltaSourceOffset(id, 1, 0, isInitialSnapshot = false)
              // When we reach the end of version 1, we will jump to version 2 with index -1
              :: DeltaSourceOffset(id, 2, DeltaSourceOffset.BASE_INDEX, isInitialSnapshot = false)
              :: Nil)
        } finally {
          q.stop()
        }
      }
    }
  }

  testQuietly("deltaSourceIgnoreChangesError contains changeInfo, version, tablePath") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      Seq(1, 2, 3).toDF("x").write.format("delta").save(inputDir.toString)
      val df = loadStreamWithOptions(inputDir.toString, Map.empty)
      df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .start(outputDir.toString)
        .processAllAvailable()

      // Overwrite values, causing AddFile & RemoveFile actions to be triggered
      Seq(1, 2, 3).toDF("x")
        .write
        .mode("overwrite")
        .format("delta")
        .save(inputDir.toString)

      val e = intercept[StreamingQueryException] {
        val q = df.writeStream
          .format("delta")
          .option("checkpointLocation", checkpointDir.toString)
          // DeltaOptions.IGNORE_CHANGES_OPTION is false by default
          .start(outputDir.toString)

        try {
          q.processAllAvailable()
        } finally {
          q.stop()
        }
      }

      assert(e.getCause.isInstanceOf[UnsupportedOperationException])
      assert(e.getCause.getMessage.contains(
        "This is currently not supported. If this is going to happen regularly and you are okay" +
          " to skip changes, set the option 'skipChangeCommits' to 'true'."
      ))
      assert(e.getCause.getMessage.contains("for example"))
      assert(e.getCause.getMessage.contains("version"))
      assert(e.getCause.getMessage.matches(s".*$inputDir.*"))
    }
  }

  testQuietly("deltaSourceIgnoreDeleteError contains removeFile, version, tablePath") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      Seq(1, 2, 3).toDF("x").write.format("delta").save(inputDir.toString)
      val df = loadStreamWithOptions(inputDir.toString, Map.empty)
      df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .start(outputDir.toString)
        .processAllAvailable()

      // Delete the table, causing only RemoveFile (not AddFile) actions to be triggered
      io.delta.tables.DeltaTable.forPath(spark, inputDir.getAbsolutePath).delete()

      val e = intercept[StreamingQueryException] {
        val q = df.writeStream
          .format("delta")
          .option("checkpointLocation", checkpointDir.toString)
          // DeltaOptions.IGNORE_DELETES_OPTION is false by default
          .start(outputDir.toString)

        try {
          q.processAllAvailable()
        } finally {
          q.stop()
        }
      }

      assert(e.getCause.isInstanceOf[UnsupportedOperationException])
      assert(e.getCause.getMessage.contains(
        "This is currently not supported. If you'd like to ignore deletes, set the option " +
          "'ignoreDeletes' to 'true'."))
      assert(e.getCause.getMessage.contains("for example"))
      assert(e.getCause.getMessage.contains("version"))
      assert(e.getCause.getMessage.matches(s".*$inputDir.*"))
    }
  }

  // ---------- Read-option interaction tests ----------
  //
  // The four read options (ignoreDeletes, ignoreChanges, skipChangeCommits,
  // ignoreFileDeletion) control two independent dimensions:
  //
  //   Error suppression - governed by shouldAllowChanges and shouldAllowDeletes,
  //     which are simple OR-chains over the options.
  //   Data skipping - only skipChangeCommits causes commits with data-changing
  //     RemoveFiles to be entirely skipped (no AddFiles emitted).
  //
  // Each test below runs a canonical scenario through testReadOptionHandling in
  // three phases, verifying intermediate results after each phase.

  /**
   * Runs a canonical phased scenario with a single long-lived query to verify
   * how Delta source handles delete-only and change commits under the given
   * read options.
   *
   * Phase 1 - v0: Write [1, 2, 3] (always succeeds, verifies [1, 2, 3])
   * Phase 2 - v1: Delete all rows (delete-only commit)
   *           v2: Append [4, 5]
   * Phase 3 - v3: Overwrite with [6, 7, 8] (change commit: AddFile + RemoveFile)
   *           v4: Append [9, 10]
   *
   * All option combinations tested here tolerate the delete-only commit, so the
   * query stays alive through phases 1 and 2. Phase 3 either succeeds or fails
   * depending on whether the options allow change commits.
   *
   * @param options                    Delta read options to set on the stream
   * @param expectedAfterDeleteAppend  expected output rows after phase 2
   * @param expectedAfterOverwriteAppend Right(rows) to assert output after phase 3,
   *                                     or Left(substring) to assert an
   *                                     [[UnsupportedOperationException]]
   */
  private def testReadOptionHandling(
      options: Map[String, String],
      expectedAfterDeleteAppend: Seq[Int],
      expectedAfterOverwriteAppend: Either[String, Seq[Int]]): Unit = {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      Seq(1, 2, 3).toDF("x").write.format("delta").save(inputDir.toString)
      val df = loadStreamWithOptions(inputDir.toString, options)

      val q = df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .start(outputDir.toString)
      try {
        // Phase 1: process initial data (v0)
        q.processAllAvailable()
        checkAnswer(
          spark.read.format("delta").load(outputDir.toString),
          Seq(1, 2, 3).map(Row(_)))

        // Phase 2: delete-only commit (v1) + append (v2)
        io.delta.tables.DeltaTable.forPath(spark, inputDir.getAbsolutePath).delete()
        Seq(4, 5).toDF("x").write.format("delta").mode("append").save(inputDir.toString)
        q.processAllAvailable()
        checkAnswer(
          spark.read.format("delta").load(outputDir.toString),
          expectedAfterDeleteAppend.map(Row(_)))

        // Phase 3: overwrite / change commit (v3) + append (v4)
        Seq(6, 7, 8).toDF("x")
          .write.mode("overwrite").format("delta").save(inputDir.toString)
        Seq(9, 10).toDF("x")
          .write.format("delta").mode("append").save(inputDir.toString)

        expectedAfterOverwriteAppend match {
          case Left(errorSubstring) =>
            val e = intercept[StreamingQueryException] {
              q.processAllAvailable()
            }
            assert(e.getCause.isInstanceOf[UnsupportedOperationException])
            assert(e.getCause.getMessage.contains(errorSubstring))

          case Right(expectedData) =>
            q.processAllAvailable()
            checkAnswer(
              spark.read.format("delta").load(outputDir.toString),
              expectedData.map(Row(_)))
        }
      } finally {
        q.stop()
      }
    }
  }

  // --- Single-option tests ---

  testQuietly("read options [ignoreDeletes]: ignores delete, rejects change") {
    testReadOptionHandling(
      options = Map(DeltaOptions.IGNORE_DELETES_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Left("skipChangeCommits"))
  }

  test("read options [skipChangeCommits]: ignores delete, skips change") {
    testReadOptionHandling(
      options = Map(DeltaOptions.SKIP_CHANGE_COMMITS_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 9, 10)))
  }

  test("read options [ignoreChanges]: ignores delete, includes change AddFiles") {
    testReadOptionHandling(
      options = Map(DeltaOptions.IGNORE_CHANGES_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)))
  }

  test("read options [ignoreFileDeletion] (deprecated): equivalent to ignoreChanges") {
    testReadOptionHandling(
      options = Map(DeltaOptions.IGNORE_FILE_DELETION_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)))
  }

  test("read options [ignoreFileDeletion] (deprecated): records its deprecation event") {
    def deprecationEventCount(options: Map[String, String]): Int =
      collectUsageLogs("delta.deprecation.ignoreFileDeletion") {
        withTempDir { dir =>
          val path = dir.getCanonicalPath
          Seq(1).toDF("value").write.format(writeFormat).save(path)
          val query = loadStreamWithOptions(path, options).writeStream.format("noop").start()
          try {
            query.processAllAvailable()
            assertReadsWithExpectedSource(query, s"options=$options")
          } finally {
            query.stop()
          }
        }
      }.size
    assert(deprecationEventCount(Map(DeltaOptions.IGNORE_FILE_DELETION_OPTION -> "true")) === 1)
    assert(deprecationEventCount(Map.empty) === 0)
  }

  // --- Combination tests ---

  test("read options [ignoreDeletes, ignoreChanges]: equivalent to ignoreChanges") {
    testReadOptionHandling(
      options = Map(
        DeltaOptions.IGNORE_DELETES_OPTION -> "true",
        DeltaOptions.IGNORE_CHANGES_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 6, 7, 8, 9, 10)))
  }

  test("read options [ignoreChanges, skipChangeCommits]: equivalent to skipChangeCommits") {
    testReadOptionHandling(
      options = Map(
        DeltaOptions.IGNORE_CHANGES_OPTION -> "true",
        DeltaOptions.SKIP_CHANGE_COMMITS_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 9, 10)))
  }

  test("read options [ignoreDeletes, skipChangeCommits]: equivalent to skipChangeCommits") {
    testReadOptionHandling(
      options = Map(
        DeltaOptions.IGNORE_DELETES_OPTION -> "true",
        DeltaOptions.SKIP_CHANGE_COMMITS_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 9, 10)))
  }

  test("read options [ignoreDeletes, ignoreChanges, skipChangeCommits]: " +
      "equivalent to skipChangeCommits") {
    testReadOptionHandling(
      options = Map(
        DeltaOptions.IGNORE_DELETES_OPTION -> "true",
        DeltaOptions.IGNORE_CHANGES_OPTION -> "true",
        DeltaOptions.SKIP_CHANGE_COMMITS_OPTION -> "true"),
      expectedAfterDeleteAppend = Seq(1, 2, 3, 4, 5),
      expectedAfterOverwriteAppend = Right(Seq(1, 2, 3, 4, 5, 9, 10)))
  }

  for {
    readChangeFeed <- Seq(true, false)
    midVersionEndOffset <- Seq(true, false)
  } {
    test("fail on missing trailing commit - trailing commit disappears between latestOffset" +
        s" and getBatch readChangeFeed=$readChangeFeed" +
        s" midVersionEndOffset=$midVersionEndOffset") {
      withTempDir { srcData =>
        withSQLConf(
          DeltaConfigs.CHANGE_DATA_FEED.defaultTablePropertyKey -> readChangeFeed.toString) {
          // Version 0: exactly 1 file
          spark.range(10).coalesce(1).write.format("delta").mode("append")
            .save(srcData.getCanonicalPath)
          // Version 1: exactly 1 file
          spark.range(10, 20).coalesce(1).write.format("delta").mode("append")
            .save(srcData.getCanonicalPath)
          // Version 2: exactly 3 files so rate limiting can produce a mid-version offset
          spark.range(20, 30).repartition(3).write.format("delta").mode("append")
            .save(srcData.getCanonicalPath)

          val srcLog = DeltaLog.forTable(spark, srcData)
          srcLog.update()

          // Construct a DeltaSource manually so we can call latestOffset and getBatch separately.
          // When midVersionEndOffset=true, we use maxFilesPerTrigger to force latestOffset to
          // stop mid-version, producing a non-BASE_INDEX offset where reservoirVersion is
          // the actual version. When false, all versions are consumed and the offset is bumped
          // to (version+1, BASE_INDEX).
          val optionsMap = {
            var m = Map("startingVersion" -> "0")
            if (readChangeFeed) m += (DeltaOptions.CDC_READ_OPTION -> "true")
            if (midVersionEndOffset) m += ("maxFilesPerTrigger" -> "3")
            m
          }
          val source = DeltaSource(
            spark,
            srcLog,
            catalogTableOpt = None,
            new DeltaOptions(optionsMap, spark.sessionState.conf),
            srcLog.update(),
            metadataPath = "")

          val latestOfs = source.latestOffset(null, source.getDefaultReadLimit)
          assert(latestOfs != null)
          val endOffset = DeltaSourceOffset(srcLog.unsafeVolatileTableId, latestOfs)

          if (midVersionEndOffset) {
            // maxFilesPerTrigger=3 admits version 0 (1 file) + version 1 (1 file) +
            // version 2's first file (1 file) = 3 files, stopping mid-version 2.
            assert(endOffset.reservoirVersion == 2,
              s"Expected version 2 but got ${endOffset.reservoirVersion}")
            assert(endOffset.index == 0)
          } else {
            // All versions consumed; offset is bumped to (version=3, BASE_INDEX).
            assert(endOffset.reservoirVersion == 3)
            assert(endOffset.index == DeltaSourceOffset.BASE_INDEX)
          }

          // Delete version 2's commit file to simulate it disappearing after latestOffset.
          srcLog.checkpoint()
          val commitFile = new File(FileNames.unsafeDeltaFile(srcLog.logPath, 2).toUri)
          assert(commitFile.exists(), s"Commit file should exist: $commitFile")
          assert(commitFile.delete(), s"Failed to delete commit file: $commitFile")

          if (catalogOwnedDefaultCreationEnabledInTests) {
            // With coordinated commits, manually deleting the commit file creates an
            // inconsistency between the filesystem and the commit coordinator's state.
            // SnapshotManagement detects this gap before the streaming layer's trailing
            // commit check can fire, throwing an IllegalStateException.
            val e = intercept[IllegalStateException] {
              source.getBatch(startOffsetOption = None, endOffset)
            }
            assert(e.getMessage.contains(
              "unexpectedly still requires additional file-system listing"))
          } else {
            // With the parallel CommitInfo read, getBatch's `update()` call eagerly reads the last
            // commit's file during snapshot construction to source the AMT manifest reference.
            // Because v2's commit file was deleted, that read fails as a SparkException wrapping a
            // FileNotFoundException before the streaming's DELTA_STREAMING_TRAILING_COMMIT_MISSING
            // check fires.
            val e = intercept[SparkException] {
              source.getBatch(startOffsetOption = None, endOffset)
            }
            assert(
              Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null)
                .exists(_.isInstanceOf[FileNotFoundException]),
              s"expected a FileNotFoundException in the cause chain, got: $e")
          }
        }
      }
    }
  }

  for {
    readChangeFeed <- Seq(true, false)
  } {
    test("fail on missing trailing commit - empty batch from startIndex >= endIndex is not a" +
        s" false positive readChangeFeed=$readChangeFeed") {
      withSQLConf(
          DeltaSQLConf.STREAMING_TRAILING_COMMIT_VALIDATION.key -> "true",
          DeltaConfigs.CHANGE_DATA_FEED.defaultTablePropertyKey -> readChangeFeed.toString) {
        withTempDir { srcData =>
          spark.range(10).coalesce(1).write.format("delta").mode("append")
            .save(srcData.getCanonicalPath)
          spark.range(10, 20).coalesce(1).write.format("delta").mode("append")
            .save(srcData.getCanonicalPath)
          // Version 2: three files so multiple in-version indices exist.
          spark.range(20, 30).repartition(3).write.format("delta").mode("append")
            .save(srcData.getCanonicalPath)

          val srcLog = DeltaLog.forTable(spark, srcData)
          srcLog.update()

          val optionsMap = {
            var m = Map("startingVersion" -> "0")
            if (readChangeFeed) m += (DeltaOptions.CDC_READ_OPTION -> "true")
            m
          }
          val source = DeltaSource(
            spark,
            srcLog,
            catalogTableOpt = None,
            new DeltaOptions(optionsMap, spark.sessionState.conf),
            srcLog.update(),
            metadataPath = "")

          val reservoirId = srcLog.unsafeVolatileTableId
          // isInitialSnapshot=true keeps endOffset unequal to each start offset, so getBatch's
          // start == end early return is skipped and the check actually runs.
          val endOffset = DeltaSourceOffset(
            reservoirId, reservoirVersion = 2, index = 1, isInitialSnapshot = true)

          // getBatch runs the check eagerly, so returning instead of throwing is the assertion.

          // startIndex == endIndex: pins the comparison as `<`, not `<=`.
          val equalStart = DeltaSourceOffset(
            reservoirId, reservoirVersion = 2, index = 1, isInitialSnapshot = false)
          source.getBatch(Some(equalStart), endOffset)

          // startIndex > endIndex.
          val greaterStart = DeltaSourceOffset(
            reservoirId, reservoirVersion = 2, index = 2, isInitialSnapshot = false)
          source.getBatch(Some(greaterStart), endOffset)
        }
      }
    }
  }

  // After the files are restored, the stream retries uncommitted rows and continues from the
  // last committed offset.
  for {
    failOnDataLoss <- Seq(true, false)
    retryBatch <- Seq(false, true)
    // Filesystem tables without column mapping. Each pair gives the outcome for failOnDataLoss
    // true / false. A single outcome applies to both settings.
    (missingVersions, laterCommitExists) <- Seq(
      // Missing, commit 4       New batch                 Retry with saved end in version 3
      Seq(1) -> true,         // gap error / skip gap     gap error / skip gap
      Seq(2) -> true,         // gap error / skip gap     gap error / skip gap
      Seq(3) -> true,         // gap error / skip gap     gap error / trailing-commit error
      Seq(3) -> false,        // read versions 1 and 2    trailing-commit error
      Seq(1, 2, 3) -> true,   // gap error / skip gap     gap error / trailing-commit error
      Seq(1, 2, 3) -> false)  // stay idle                trailing-commit error
  } {
    val missing = missingVersions.mkString("[", ", ", "]")
    val later = if (laterCommitExists) "commit 4 exists" else "no later commit"
    val batch = if (retryBatch) "retry uncommitted batch" else "plan new batch"
    val name = s"failOnDataLoss=$failOnDataLoss: $batch, missing commits=$missing, $later"
    test(name) {
      withSQLConf(DeltaSQLConf.STREAMING_TRAILING_COMMIT_VALIDATION.key -> "true") {
        withTempDirs { (sourceDir, savedFiles, checkpointDir) =>
          def append(ids: Long*): Unit = {
            // One file per ID, so a three-file trigger ends inside the last commit.
            ids.toDF("id").selectExpr("id", "id AS part").write.format(writeFormat)
              .partitionBy("part").mode("append").save(sourceDir.getCanonicalPath)
          }
          append(0)
          val options = Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "3") ++
            (if (failOnDataLoss) None else Some(DeltaOptions.FAIL_ON_DATA_LOSS_OPTION -> "false"))
          val source = loadStreamWithOptions(sourceDir.getCanonicalPath, options).select("id")

          def run(trigger: Trigger, failBeforeCommit: Boolean = false): Seq[Long] = {
            val rows = new ConcurrentLinkedQueue[Long]()
            val sinkFailure = "stop before committing the planned batch"
            val query = source.writeStream.trigger(trigger)
              .option("checkpointLocation", checkpointDir.getCanonicalPath)
              .foreachBatch { (batch: DataFrame, _: Long) =>
                batch.collect().foreach(row => rows.add(row.getLong(0)))
                if (failBeforeCommit) throw new IllegalStateException(sinkFailure)
              }.start()
            try {
              if (failBeforeCommit) {
                val error = intercept[StreamingQueryException] {
                  query.awaitTermination(streamingTimeout.toMillis)
                }
                assert(Utils.getRootCause(error).getMessage == sinkFailure)
              } else {
                assert(query.awaitTermination(streamingTimeout.toMillis))
                assertReadsWithExpectedSource(query, name)
              }
              rows.iterator().asScala.toVector.sorted
            } finally {
              query.stop()
            }
          }

          assert(run(Trigger.Once()) == Seq(0))
          append(10)
          append(20)
          append(30, 31)
          val unread = Seq(10L, 20L, 30L, 31L) ++ (if (laterCommitExists) Seq(40L) else Nil)
          val visibleRows = unread.filterNot(id => missingVersions.contains((id / 10).toInt))
          val batchRows = if (retryBatch) {
            // Spark saves the end offset inside version 3 before the sink fails.
            val rows = run(Trigger.AvailableNow(), failBeforeCommit = true)
            assert(rows == Seq(10, 20, 30) || rows == Seq(10, 20, 31))
            rows
          } else if (laterCommitExists) {
            unread
          } else {
            // The new batch can advance only through the surviving prefix.
            visibleRows
          }
          assert(new File(checkpointDir, "offsets/1").exists() == retryBatch)
          val batchCommitFile = new File(checkpointDir, "commits/1")
          assert(!batchCommitFile.exists())

          val log = DeltaLog.forTable(spark, sourceDir)
          if (laterCommitExists) append(40)
          val snapshot = log.update()
          // A checkpoint at the successor keeps the latest snapshot readable across the gap.
          // Without a successor, backfill so removing the tail leaves only the surviving prefix.
          if (laterCommitExists) {
            log.checkpoint(snapshot)
          } else {
            snapshot.ensureCommitFilesBackfilled(None)
          }
          val removed = missingVersions.flatMap { version =>
            val json = new File(FileNames.unsafeDeltaFile(log.logPath, version).toUri)
            // Keep a truncated table's latest checksum at or below its surviving head.
            val crc = new File(FileNames.checksumFile(log.logPath, version).toUri)
            if (crc.exists()) Seq(json, crc) else Seq(json)
          }
          removed.foreach { file =>
            Files.move(file.toPath, new File(savedFiles, file.getName).toPath)
          }

          // Column mapping needs the pending batch's start snapshot to validate its schema.
          val missingColumnMappingSnapshot = retryBatch && missingVersions.contains(1) &&
            snapshot.metadata.columnMappingMode != NoMapping
          val catalogGap = snapshot.isCatalogManaged && !laterCommitExists
          val missingSavedEnd = retryBatch && missingVersions.contains(3)
          val strictVersionGap = failOnDataLoss && laterCommitExists
          val shouldFail =
            missingColumnMappingSnapshot || catalogGap || missingSavedEnd || strictVersionGap
          if (shouldFail) {
            val error = try {
              val rows = run(Trigger.Once())
              fail(s"Expected the read to fail, got $rows of $batchRows, " +
                s"checkpoint committed=${batchCommitFile.exists()}")
            } catch {
              case e: StreamingQueryException => e
            }
            val cause = error.getCause
            if (missingColumnMappingSnapshot) {
              checkError(cause.asInstanceOf[DeltaAnalysisException],
                "DELTA_STREAMING_CHECK_COLUMN_MAPPING_NO_SNAPSHOT", "KD002",
                Map("config" -> DeltaSQLConf
                  .DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES.key))
            } else if (catalogGap) {
              // With no later commit, CCv2 reaches this guard unless column mapping already
              // failed to load the pending batch's start snapshot.
              // The catalog still reports version 3. SnapshotManagement throws only in test mode,
              // before the source checks for data loss. Production logs the gap and continues.
              assert(cause.getClass == classOf[IllegalStateException], cause.toString)
              assert(cause.getMessage.contains(
                "unexpectedly still requires additional file-system listing"))
              assert(cause.getMessage.contains("latestCommitVersion -> 3"))
              assert(cause.getMessage.contains(
                s"maxDeltaVersionSeen -> ${missingVersions.head - 1}"))
            } else {
              val (condition, parameters) = if (strictVersionGap) {
                ("DELTA_MISSING_FILES_UNEXPECTED_VERSION", Map(
                  "startVersion" -> missingVersions.head.toString,
                  "earliestVersion" -> (missingVersions.last + 1).toString,
                  "option" -> "failOnDataLoss"))
              } else {
                ("DELTA_STREAMING_TRAILING_COMMIT_MISSING", Map(
                  "expectedVersion" -> "3", "seenVersion" -> (missingVersions.head - 1).toString))
              }
              assert(cause.isInstanceOf[SparkThrowable], s"Expected $condition, got $cause")
              checkError(cause.asInstanceOf[SparkThrowable], condition, "42K03", parameters)
            }
            assert(!batchCommitFile.exists())
          } else {
            assert(run(Trigger.Once()) == batchRows.intersect(visibleRows))
            assert(batchCommitFile.exists() == batchRows.nonEmpty)
          }

          removed.foreach { file =>
            Files.move(new File(savedFiles, file.getName).toPath, file.toPath)
          }
          val next = if (laterCommitExists) 50L else 40L
          append(next)
          val remaining = if (shouldFail) unread else unread.diff(batchRows)
          assert(run(Trigger.AvailableNow()) == (remaining :+ next).sorted)
        }
      }
    }
  }

  test("initial snapshot: commit file missing but checkpoint intact, succeeds") {
    withTempDirs { (srcData, targetData, chkLocation) =>
      def addData(): Unit = {
        spark.range(10).write.format("delta").mode("append").save(srcData.getCanonicalPath)
      }

      addData()
      addData()
      addData()
      addData()

      val srcLog = DeltaLog.forTable(spark, srcData)
      srcLog.checkpoint()
      assert(new File(FileNames.unsafeDeltaFile(srcLog.logPath, 1).toUri).delete())

      DeltaLog.clearCache()

      val df = loadStreamWithOptions(srcData.getCanonicalPath, Map.empty)

      val q = df.writeStream.format("delta")
        .option("checkpointLocation", chkLocation.getCanonicalPath)
        .start(targetData.getCanonicalPath)
      q.processAllAvailable()
      q.stop()

      assert(spark.read.format("delta").load(targetData.getCanonicalPath).count() === 40)
    }
  }

  test("initial snapshot: both checkpoint and commit file missing, fails") {
    withTempDir { srcData =>
      def addData(): Unit = {
        spark.range(10).write.format("delta").mode("append").save(srcData.getCanonicalPath)
      }

      addData()
      addData()
      addData()
      addData()

      val srcLog = DeltaLog.forTable(spark, srcData)
      srcLog.checkpoint()

      val checkpoints = new File(srcLog.logPath.toUri).listFiles()
        .filter(f => FileNames.isCheckpointFile(new Path(f.getAbsolutePath)))
      assert(checkpoints.nonEmpty)
      checkpoints.foreach(_.delete())
      assert(new File(FileNames.unsafeDeltaFile(srcLog.logPath, 1).toUri).delete())

      DeltaLog.clearCache()

      if (useDsv2) {
        val e = intercept[Exception] {
          loadStreamWithOptions(srcData.getCanonicalPath, Map.empty)
        }
        assert(e.getMessage.contains("Missing checkpoint"))
      } else {
        val e = intercept[DeltaIllegalStateException] {
          loadStreamWithOptions(srcData.getCanonicalPath, Map.empty)
        }
        assert(e.getErrorClass == "DELTA_MISSING_PART_FILES")
      }
    }
  }

  test("initial snapshot: checkpoint missing but all commit files intact, succeeds") {
    withTempDirs { (srcData, targetData, chkLocation) =>
      def addData(): Unit = {
        spark.range(10).write.format("delta").mode("append").save(srcData.getCanonicalPath)
      }

      addData()
      addData()
      addData()
      addData()

      val srcLog = DeltaLog.forTable(spark, srcData)
      srcLog.checkpoint()

      val checkpoints = new File(srcLog.logPath.toUri).listFiles()
        .filter(f => FileNames.isCheckpointFile(new Path(f.getAbsolutePath)))
      assert(checkpoints.nonEmpty)
      checkpoints.foreach(_.delete())

      DeltaLog.clearCache()

      val df = loadStreamWithOptions(srcData.getCanonicalPath, Map.empty)

      val q = df.writeStream.format("delta")
        .option("checkpointLocation", chkLocation.getCanonicalPath)
        .start(targetData.getCanonicalPath)
      q.processAllAvailable()
      q.stop()

      assert(spark.read.format("delta").load(targetData.getCanonicalPath).count() === 40)
    }
  }

  test("initial snapshot: log retention deletes old checkpoint and commit files mid-stream," +
      " restart fails") {
    assume(!catalogOwnedDefaultCreationEnabledInTests,
      "Log retention simulation via filesystem deletion is incompatible with " +
        "catalog-owned commit coordinators")
    withTempDir { srcData =>
      withTempDir { chkLocation =>
        (0 until 4).foreach { _ =>
          spark.range(10).repartition(2).write
            .format("delta").mode("append").save(srcData.getCanonicalPath)
        }

        val srcLog = DeltaLog.forTable(spark, srcData)
        val snapshotVersion = srcLog.snapshot.version

        val df = loadStreamWithOptions(
          srcData.getCanonicalPath,
          Map("maxFilesPerTrigger" -> "1"))
        val clock = new StreamManualClock(System.currentTimeMillis())

        testStream(df)(
          StartStream(
            trigger = Trigger.ProcessingTime("10 seconds"),
            triggerClock = clock,
            checkpointLocation = chkLocation.getCanonicalPath),
          AdvanceManualClock(10 * 1000L),
          AssertOnQuery { q =>
            val offset = DeltaSourceOffset(
              srcLog.tableId,
              q.lastProgress.sources(0).endOffset)
            assert(offset.isInitialSnapshot,
              s"Expected isInitialSnapshot=true but got offset: $offset")
            true
          },
          StopStream
        )

        (0 until 10).foreach { _ =>
          spark.range(10).write
            .format("delta").mode("append").save(srcData.getCanonicalPath)
        }
        val updatedLog = DeltaLog.forTable(spark, srcData)
        updatedLog.checkpoint()

        val logDir = new File(srcLog.logPath.toUri)
        logDir.listFiles()
          .filter(f => FileNames.isCheckpointFile(new Path(f.getAbsolutePath)))
          .filter { f =>
            FileNames.getFileVersion(new Path(f.getAbsolutePath)) <= snapshotVersion
          }
          .foreach(_.delete())
        (0L to snapshotVersion).foreach { v =>
          new File(FileNames.unsafeDeltaFile(srcLog.logPath, v).toUri).delete()
        }

        DeltaLog.clearCache()

        val df2 = loadStreamWithOptions(
          srcData.getCanonicalPath,
          Map("maxFilesPerTrigger" -> "1"))

        if (useDsv2) {
          val q2 = df2.writeStream.format("delta")
            .option("checkpointLocation", chkLocation.getCanonicalPath)
            .start(srcData.getCanonicalPath)
          val e = intercept[StreamingQueryException] {
            q2.processAllAvailable()
          }
          assert(e.getCause.getMessage.contains("transaction log has been truncated"))
        } else {
          testStream(df2)(
            StartStream(checkpointLocation = chkLocation.getCanonicalPath),
            ExpectFailure[DeltaFileNotFoundException] { e =>
              assert(e.getMessage.contains("DELTA_LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE"))
            }
          )
        }
      }
    }
  }

  test("make sure that the delta sources works fine") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>

      import io.delta.implicits._

      Seq(1, 2, 3).toDF().write.delta(inputDir.toString)

      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      val stream = df.writeStream
        .option("checkpointLocation", checkpointDir.toString)
        .delta(outputDir.toString)

      stream.processAllAvailable()
      stream.stop()

      val writtenStreamDf = spark.read.delta(outputDir.toString)
      val expectedRows = Seq(Row(1), Row(2), Row(3))

      checkAnswer(writtenStreamDf, expectedRows)
    }
  }


  test("should not attempt to read a non exist version") {
    withTempDirs { (inputDir1, inputDir2, checkpointDir) =>
      spark.range(1, 2).write.format("delta").save(inputDir1.getCanonicalPath)
      spark.range(1, 2).write.format("delta").save(inputDir2.getCanonicalPath)

      def startQuery(): StreamingQuery = {
        val df1 = loadStreamWithOptions(inputDir1.getCanonicalPath, Map.empty)
        val df2 = loadStreamWithOptions(inputDir2.getCanonicalPath, Map.empty)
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

  test("self union a Delta table should pass the catalog table assert") {
    withTable("self_union_delta") {
      spark.range(10).write.format("delta").saveAsTable("self_union_delta")
      val df = spark.readStream.format("delta").table("self_union_delta")
      testStream(df.union(df))(
        StartStream(),
        ProcessAllAvailable(),
        AssertOnQuery { q =>
          val sources = q.logicalPlan.collect {
            case relation: StreamingExecutionRelation => relation.source
            case relation: StreamingDataSourceV2ScanRelation => relation.stream
          }
          assert(sources.size == 2, s"expected two Delta source references, got ${sources.size}")
          val expectedSourceName = if (useDsv2) "DeltaV2MicroBatchStream" else "DeltaSource"
          assert(
            sources.forall(_.getClass.getSimpleName == expectedSourceName),
            s"expected $expectedSourceName sources, got ${sources.map(_.getClass.getName)}")
          true
        },
        CheckAnswer((0L until 10L).flatMap(id => Seq(id, id)): _*)
      )
    }
  }

  test("delta source should not hang or reprocess data when using AvailableNow") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      def runQuery(): Unit = {
        val q = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
          // Require a partition filter. The max index of files matching the partition filter must
          // be less than the number of files in the second commit.
          .where("part = 0")
          .writeStream
          .format("delta")
          .trigger(Trigger.AvailableNow)
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .start(outputDir.getCanonicalPath)
        try {
          if (!q.awaitTermination(60000)) {
            throw new TimeoutException("the query didn't stop in 60 seconds")
          }
        } finally {
          q.stop()
        }
      }

      spark.range(0, 1)
        .selectExpr("id", "id as part")
        .repartition(10)
        .write
        .partitionBy("part")
        .format("delta")
        .mode("append")
        .save(inputDir.getCanonicalPath)
      runQuery()

      spark.range(1, 10)
        .selectExpr("id", "id as part")
        .repartition(9)
        .write
        .partitionBy("part")
        .format("delta")
        .mode("append")
        .save(inputDir.getCanonicalPath)
      runQuery()

      checkAnswer(
        spark.read.format("delta").load(outputDir.getCanonicalPath),
        Row(0, 0) :: Nil)
    }
  }

  test("add column: restarting with new DataFrame should recover") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 10).foreach { i =>
        val v = Seq(i.toString).toDF("id")
        v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      def startQuery(): StreamingQuery = {
        loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .option("mergeSchema", "true")
          // use delta sink because we need to check the result
          .format("delta")
          .start(outputDir.getCanonicalPath)
      }

      var q = startQuery()
      try {
        q.processAllAvailable()
        checkAnswer(
          spark.read.format("delta").load(outputDir.getCanonicalPath),
          (0 until 10).map(i => Row(i.toString)))

        // Clear delta log cache
        DeltaLog.clearCache()
        // Change the table schema using the non-cached `DeltaLog` to mimic the case that the
        // table schema change happens on a different cluster
        withMetadata(deltaLog, StructType.fromDDL("id STRING, newcol STRING"))
        Seq(("10", "a")).toDF("id", "newcol")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)

        // The streaming query should fail when detecting a schema change
        val e = intercept[StreamingQueryException] {
          q.processAllAvailable()
        }
        assert(e.getMessage.contains("Detected schema change"))

        // Restarting the query with a new DataFrame should recover from the schema change
        q = startQuery()
        q.processAllAvailable()
        // Verify the output schema includes the new column
        val outputDf = spark.read.format("delta").load(outputDir.getCanonicalPath)
        assert(outputDf.schema.fieldNames.toSet == Set("id", "newcol"),
          s"Expected schema with {id, newcol} but got ${outputDf.schema.fieldNames.mkString(", ")}")
        checkAnswer(outputDf,
          (0 until 10).map(i => Row(i.toString, null)) :+ Row("10", "a"))
      } finally {
        q.stop()
      }
    }
  }

  test("add column: restarting with stale DataFrame should fail") {
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
        (0 until 2).foreach { i =>
          val v = Seq(i.toString).toDF("id")
          v.write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }
        val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

        // First run: stream detects schema change and fails
        testStream(df)(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          ProcessAllAvailable(),
          CheckAnswer("0", "1"),
          Execute { _ =>
            withMetadata(deltaLog, StructType.fromDDL("id STRING, newcol STRING"))
            Seq(("2", "a")).toDF("id", "newcol")
              .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
          },
          ExpectFailure[DeltaIllegalStateException](t =>
            assert(t.getMessage.contains("Detected schema change"))),
          Execute { q =>
            assert(!q.isActive)
          }
        )

        // Restarting with the same DataFrame cannot recover from column addition because the
        // plan's read schema is fixed at analysis time. User must create a new DataFrame.
        val e = intercept[StreamingQueryException] {
          val q = df.writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("noop")
            .start()
          try q.processAllAvailable() finally q.stop()
        }
        if (useDsv2) {
          checkError(
            e.getCause.asInstanceOf[DeltaIllegalStateException],
            "DELTA_STREAMING_RESTART_REQUIRED_WITH_NEW_DATAFRAME.SCHEMA_CHANGED",
            "KD007",
            Map(
              "querySchema" -> DeltaErrors.formatSchema(df.schema),
              "tableSchema" -> DeltaErrors.formatSchema(deltaLog.update().metadata.schema)))
        } else {
          assert(e.getMessage.contains("Invalid batch"))
        }
      }
    }
  }

  test("relax nullability: restarting with new DataFrame should recover") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` " +
        "(id STRING NOT NULL) USING DELTA")
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 2).foreach { i =>
        Seq(i.toString).toDF("id")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }

      def startQuery(): StreamingQuery = {
        loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .option("mergeSchema", "true")
          // use delta sink because we need to check the result
          .format("delta")
          .start(outputDir.getCanonicalPath)
      }

      var q = startQuery()
      try {
        q.processAllAvailable()

        // Clear delta log cache
        DeltaLog.clearCache()
        // Relax nullability from "id STRING NOT NULL" to "id STRING" using the non-cached
        // `DeltaLog` to mimic the case that the schema change happens on a different cluster
        withMetadata(deltaLog, StructType.fromDDL("id STRING"))
        // Insert a null row
        Seq(Option.empty[String]).toDF("id")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)

        // The streaming query should fail when detecting a schema change
        val e = intercept[StreamingQueryException] {
          q.processAllAvailable()
        }
        assert(e.getMessage.contains("Detected schema change"))

        // Restarting the query with a new DataFrame should recover from the schema change
        q = startQuery()
        q.processAllAvailable()
        val outputDf = spark.read.format("delta").load(outputDir.getCanonicalPath)
        assert(outputDf.schema("id").nullable,
          "Expected 'id' column to be nullable after relaxing nullability")
        checkAnswer(outputDf.orderBy("id"),
          Seq(Row(null), Row("0"), Row("1")))
      } finally {
        q.stop()
      }
    }
  }

  test("relax nullability: restarting with stale DataFrame should recover") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` " +
        "(id STRING NOT NULL) USING DELTA")
      val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
      (0 until 2).foreach { i =>
        Seq(i.toString).toDF("id")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
      }
      val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

      var q = df.writeStream
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .option("mergeSchema", "true")
        // use delta sink because we need to check the result
        .format("delta")
        .start(outputDir.getCanonicalPath)
      try {
        q.processAllAvailable()

        // Clear delta log cache
        DeltaLog.clearCache()
        // Relax nullability from "id STRING NOT NULL" to "id STRING" using the non-cached
        // `DeltaLog` to mimic the case that the schema change happens on a different cluster
        withMetadata(deltaLog, StructType.fromDDL("id STRING"))
        // Insert a null row
        Seq(Option.empty[String]).toDF("id")
          .write.mode("append").format("delta").save(deltaLog.dataPath.toString)

        // The streaming query should fail when detecting a schema change
        val e = intercept[StreamingQueryException] {
          q.processAllAvailable()
        }
        assert(e.getMessage.contains("Detected schema change"))

        // Restarting the query with the stale DataFrame should still recover
        q = df.writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .option("mergeSchema", "true")
          .format("delta")
          .start(outputDir.getCanonicalPath)
        q.processAllAvailable()
        val outputDf = spark.read.format("delta").load(outputDir.getCanonicalPath)
        assert(outputDf.schema("id").nullable,
          "Expected 'id' column to be nullable after relaxing nullability")
        checkAnswer(outputDf.orderBy("id"),
          Seq(Row(null), Row("0"), Row("1")))
      } finally {
        q.stop()
      }
    }
  }

  test("type widening: restarting with new DataFrame should recover") {
    withSQLConf(
      DeltaSQLConf.DELTA_TYPE_WIDENING_ENABLE_STREAMING_SCHEMA_TRACKING.key -> "false",
      DeltaConfigs.ENABLE_TYPE_WIDENING.defaultTablePropertyKey -> "true") {
      withTempDirs { (inputDir, outputDir, checkpointDir) =>
        sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id INT) " +
          "USING DELTA TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
        val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
        (0 until 2).foreach { i =>
          Seq(i).toDF("id")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }

        def startQuery(): StreamingQuery = {
          loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .option("mergeSchema", "true")
            // use delta sink because we need to check the result
            .format("delta")
            .start(outputDir.getCanonicalPath)
        }

        var q = startQuery()
        try {
          q.processAllAvailable()

          // Clear delta log cache
          DeltaLog.clearCache()
          // Widen the column type from INT to BIGINT using the non-cached `DeltaLog` to mimic
          // the case that the schema change happens on a different cluster
          withMetadata(deltaLog, StructType.fromDDL("id BIGINT"))
          // 2^31 cannot be represented as an int, so it will be inserted as a bigint
          Seq(2147483648L).toDF("id")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)

          // The streaming query should fail when detecting a schema change
          val e = intercept[StreamingQueryException] {
            q.processAllAvailable()
          }
          assert(e.getMessage.contains("Detected schema change"))

          // Restarting the query with a new DataFrame should recover from the schema change
          q = startQuery()
          q.processAllAvailable()
          val outputDf = spark.read.format("delta").load(outputDir.getCanonicalPath)
          assert(outputDf.schema("id").dataType === LongType,
            s"Expected 'id' column to be LongType after type widening but got " +
              s"${outputDf.schema("id").dataType}")
          checkAnswer(outputDf.orderBy("id"),
            Seq(Row(0L), Row(1L), Row(2147483648L)))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("type widening: restarting with stale DataFrame should recover") {
    withSQLConf(
      DeltaSQLConf.DELTA_TYPE_WIDENING_ENABLE_STREAMING_SCHEMA_TRACKING.key -> "false",
      DeltaConfigs.ENABLE_TYPE_WIDENING.defaultTablePropertyKey -> "true") {
      withTempDirs { (inputDir, outputDir, checkpointDir) =>
        sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id INT) " +
          "USING DELTA TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
        val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
        (0 until 2).foreach { i =>
          Seq(i).toDF("id")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }
        val df = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)

        var q = df.writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .option("mergeSchema", "true")
          // use delta sink because we need to check the result
          .format("delta")
          .start(outputDir.getCanonicalPath)
        try {
          q.processAllAvailable()

          // Clear delta log cache
          DeltaLog.clearCache()
          // Widen the column type from INT to BIGINT using the non-cached `DeltaLog` to mimic
          // the case that the schema change happens on a different cluster
          withMetadata(deltaLog, StructType.fromDDL("id BIGINT"))
          // 2^31 cannot be represented as an int, so it will be inserted as a bigint
          Seq(2147483648L).toDF("id")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)

          // The streaming query should fail when detecting a schema change
          val e = intercept[StreamingQueryException] {
            q.processAllAvailable()
          }
          assert(e.getMessage.contains("Detected schema change"))

          // Restarting the query with the stale DataFrame should still recover
          q = df.writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .option("mergeSchema", "true")
            .format("delta")
            .start(outputDir.getCanonicalPath)
          q.processAllAvailable()
          val outputDf = spark.read.format("delta").load(outputDir.getCanonicalPath)
          assert(outputDf.schema("id").dataType === LongType,
            s"Expected 'id' column to be LongType after type widening but got " +
              s"${outputDf.schema("id").dataType}")
          checkAnswer(outputDf.orderBy("id"),
            Seq(Row(0L), Row(1L), Row(2147483648L)))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("drop column: should fail with non-additive schema change error") {
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        // Create a table with column mapping enabled (required for drop/rename column)
        sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id STRING, value STRING) " +
          "USING DELTA " +
          "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
        val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
        (0 until 5).foreach { i =>
          Seq((i.toString, s"val$i")).toDF("id", "value")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }

        def startQuery(): StreamingQuery = {
          loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("noop")
            .start()
        }

        val q = startQuery()
        try {
          q.processAllAvailable()

          DeltaLog.clearCache()
          // Simulate dropping "value" column by committing new metadata with only "id".
          // This is a non-additive schema change (column removal).
          withMetadata(deltaLog, StructType.fromDDL("id STRING"))

          val e = intercept[StreamingQueryException] {
            q.processAllAvailable()
          }
          assert(e.getMessage.contains(
            "Streaming read is not supported on tables with read-incompatible schema changes"))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("drop column: should succeed with unsafe column mapping schema change flag enabled") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // Enable the unsafe flag that allows streaming to continue past column mapping
      // schema changes (drop/rename) instead of failing.
      withSQLConf(
        DeltaSQLConf
          .DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES
          .key -> "true"
      ) {
        sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id STRING, value STRING) " +
          "USING DELTA " +
          "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
        val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
        (0 until 5).foreach { i =>
          Seq((i.toString, s"val$i")).toDF("id", "value")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }

        val q = loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta")
          .start(outputDir.getCanonicalPath)
        try {
          q.processAllAvailable()

          DeltaLog.clearCache()
          // Simulate dropping "value" column by committing new metadata with only "id".
          withMetadata(deltaLog, StructType.fromDDL("id STRING"))

          // Write more data after the drop column schema change
          (5 until 10).foreach { i =>
            Seq(i.toString).toDF("id")
              .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
          }

          // With the unsafe flag, the stream should process all data without failing.
          // Post-drop rows have null for the removed "value" column.
          q.processAllAvailable()

          checkAnswer(
            spark.read.format("delta").load(outputDir.getAbsolutePath),
            (0 until 5).map(i => (i.toString, s"val$i")).toDF("id", "value") union
              (5 until 10).map(i => (i.toString, null: String)).toDF("id", "value"))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("rename column: should fail with non-additive schema change error") {
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id STRING, value STRING) " +
          "USING DELTA " +
          "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
        val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
        (0 until 5).foreach { i =>
          Seq((i.toString, s"val$i")).toDF("id", "value")
            .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
        }

        def startQuery(): StreamingQuery = {
          loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("noop")
            .start()
        }

        var q = startQuery()
        try {
          q.processAllAvailable()

          DeltaLog.clearCache()
          // Simulate renaming "value" -> "renamed_value" by committing new metadata.
          // Column rename is a non-additive schema change under column mapping.
          withMetadata(deltaLog, StructType.fromDDL("id STRING, renamed_value STRING"))

          val e = intercept[StreamingQueryException] {
            q.processAllAvailable()
          }
          assert(e.getMessage.contains(
            "Streaming read is not supported on tables with read-incompatible schema changes"))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("rename column: should throw schema change error with unsafe flag enabled") {
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        // The unsafe flag only helps with drop-column; rename is still blocked because
        // it changes logical column identity, which can silently corrupt data.
        withSQLConf(
          DeltaSQLConf
            .DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES
            .key -> "true"
        ) {
          sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id STRING, value STRING) " +
            "USING DELTA " +
            "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
          val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
          (0 until 5).foreach { i =>
            Seq((i.toString, s"val$i")).toDF("id", "value")
              .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
          }

          def startQuery(): StreamingQuery = {
            loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
              .writeStream
              .option("checkpointLocation", checkpointDir.getCanonicalPath)
              .format("noop")
              .start()
          }

          var q = startQuery()
          try {
            q.processAllAvailable()

            DeltaLog.clearCache()
            // Simulate renaming "value" -> "renamed_value" by committing new metadata.
            withMetadata(deltaLog, StructType.fromDDL("id STRING, renamed_value STRING"))

            // Even with the unsafe flag, rename still fails - but with a different error
            // ("Detected schema change") rather than the non-additive schema change error.
            val e = intercept[StreamingQueryException] {
              q.processAllAvailable()
            }
            assert(e.getMessage.contains("Detected schema change in version 6"))
          } finally {
            q.stop()
          }
        }
      }
    }
  }

  test("type widening: should fail with non-additive schema change error "
    + "when enable schema tracking") {
    withTempDir { inputDir =>
      withTempDir { checkpointDir =>
        withSQLConf(
          DeltaSQLConf.DELTA_TYPE_WIDENING_ENABLE_STREAMING_SCHEMA_TRACKING.key -> "true"
        ) {
          // Table with type widening enabled so that type changes are allowed but tracked.
          sql(s"CREATE TABLE delta.`${inputDir.getCanonicalPath}` (id INT, value STRING) " +
            "USING DELTA " +
            "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
          val deltaLog = DeltaLog.forTable(spark, new Path(inputDir.toURI))
          (0 until 5).foreach { i =>
            Seq((i, s"val$i")).toDF("id", "value")
              .write.mode("append").format("delta").save(deltaLog.dataPath.toString)
          }

          def startQuery(): StreamingQuery = {
            loadStreamWithOptions(inputDir.getCanonicalPath, Map.empty)
              .writeStream
              .option("checkpointLocation", checkpointDir.getCanonicalPath)
              .format("noop")
              .start()
          }

          var q = startQuery()
          try {
            q.processAllAvailable()

            DeltaLog.clearCache()
            // Simulate widening "id" from INT -> BIGINT by committing new metadata.
            // Type widening is a non-additive schema change for streaming reads.
            withMetadata(deltaLog, StructType.fromDDL("id BIGINT, value STRING"))

            val e = intercept[StreamingQueryException] {
              q.processAllAvailable()
            }
            assert(e.getMessage.contains(
              "Streaming read is not supported on tables with read-incompatible schema changes"))
          } finally {
            q.stop()
          }
        }
      }
    }
  }

  test("handling nullability schema changes") {
    withTable("srcTable") {
      withTempDirs { (srcTblDir, checkpointDir, checkpointDir2) =>
        def readStream(startingVersion: Option[Long] = None): DataFrame = {
          val options = startingVersion
            .map(version => Map("startingVersion" -> version.toString))
            .getOrElse(Map.empty)
          loadStreamWithOptions(srcTblDir.getCanonicalPath, options)
        }

        executeDml(s"""
             |CREATE TABLE srcTable (
             |  a STRING NOT NULL,
             |  b STRING NOT NULL
             |) USING DELTA LOCATION '${srcTblDir.getCanonicalPath}'
             |""".stripMargin)
        executeDml("""
            |INSERT INTO srcTable
            | VALUES ("a", "b")
            |""".stripMargin)

        // Initialize the stream to pass the initial snapshot
        testStream(readStream())(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          ProcessAllAvailable(),
          CheckAnswer(("a", "b"))
        )

        // It is ok to relax nullability during streaming post analysis, and restart would fix it.
        var v1 = 0L
        val clock = new StreamManualClock(System.currentTimeMillis())
        testStream(readStream())(
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath,
            trigger = ProcessingTimeTrigger(1000), triggerClock = clock),
          awaitStreamParkedOnManualClock(),
          // Write more data and drop NOT NULL constraint
          Execute { _ =>
            // A batch of Delta actions
            executeDml("""
              |INSERT INTO srcTable
              |VALUES ("c", "d")
              |""".stripMargin)
            executeDml("ALTER TABLE srcTable ALTER COLUMN a DROP NOT NULL")
            executeDml("""
              |INSERT INTO srcTable
              |VALUES ("e", "f")
              |""".stripMargin)
            v1 = DeltaLog.forTable(spark, TableIdentifier("srcTable")).update().version
          },
          // Process next trigger
          AdvanceManualClock(1 * 1000L),
          // The query would fail because the read schema has nullable=false but the schema change
          // tries to relax it, we cannot automatically move ahead with it.
          ExpectFailure[DeltaIllegalStateException](t =>
            assert(t.getMessage.contains("Detected schema change"))),
          Execute { q =>
            assert(!q.isActive)
          },
          // Upon restart, the backfill can work with relaxed nullability read schema
          StartStream(checkpointLocation = checkpointDir.getCanonicalPath),
          ProcessAllAvailable(),
          // See how it loads data from across the nullability change without a problem
          CheckAnswer(("c", "d"), ("e", "f"))
        )

        // However, it is NOT ok to read data with relaxed nullability during backfill, and restart
        // would NOT fix it.
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier("srcTable"))
        deltaLog.withNewTransaction { txn =>
          val schema = txn.snapshot.metadata.schema
          val newSchema = StructType(schema("a").copy(nullable = false) :: schema("b") :: Nil)
          txn.commit(txn.metadata.copy(schemaString = newSchema.json) :: Nil,
            DeltaOperations.ManualUpdate)
        }
        executeDml("""
            |INSERT INTO srcTable
            |VALUES ("g", "h")
            |""".stripMargin)
        // Backfill from the ADD file action prior to the nullable=false, the latest schema has
        // nullable = false, but the ADD file has nullable = true, which is not allowed as we don't
        // want to show any nulls.
        // It queries [INSERT (e, f), nullable=false schema change, INSERT (g, h)]
        testStream(readStream(startingVersion = Some(v1)))(
          StartStream(checkpointLocation = checkpointDir2.getCanonicalPath),
          // See how it is:
          // 1. a non-retryable exception as it is a backfill.
          // 2. it comes from the new stream start check we added, before this, verifyStreamHygiene
          //    could not detect because the most recent schema change looks exactly like the latest
          //    schema.
          ExpectFailure[DeltaIllegalStateException](t =>
            assert(t.getMessage.contains("Detected schema change") &&
              t.getStackTrace.exists(
                _.toString.contains("checkReadIncompatibleSchemaChangeOnStreamStartOnce"))))
        )
      }
    }
  }

  test("streaming processes 100 sequential single-value commits and contains all values 0 to 99") {
    withTempDirs { (inputDir, outputDir, checkpointDir) =>
      // Write the first value to initialize the Delta table
      Seq(0).toDF("x").write.format("delta").save(inputDir.toString)

      val df = loadStreamWithOptions(inputDir.toString, Map.empty[String, String])

      val q = df.writeStream
        .format("delta")
        .option("checkpointLocation", checkpointDir.toString)
        .start(outputDir.toString)

      try {
        // Process the initial commit (value 0)
        q.processAllAvailable()

        // Append values 1 through 99, one commit each
        (1 until 100).foreach { i =>
          Seq(i).toDF("x")
            .write
            .format("delta")
            .mode("append")
            .save(inputDir.toString)
        }

        q.processAllAvailable()

        // Verify the output contains exactly all values from 0 to 99
        checkAnswer(
          spark.read.format("delta").load(outputDir.toString),
          (0 until 100).map(Row(_))
        )
      } finally {
        q.stop()
      }
    }
  }

  test("reading from partitioned table succeeds during restart") {
    // Regression: partition column `part` is in the MIDDLE of DDL on purpose. Moving it to the
    // tail would silently bypass the V2 reorder path this test guards.
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$tablePath` (id LONG, part LONG, col3 INT) " +
        "USING delta PARTITIONED BY (part)")

      Seq((1L, 10L, 100), (2L, 20L, 200), (3L, 30L, 300))
        .toDF("id", "part", "col3")
        .write.format("delta").mode("append").save(tablePath)

      def startStream(): StreamingQuery = loadStreamWithOptions(tablePath, Map.empty)
        .writeStream
        .format("noop")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()

      val q = startStream()
      try { q.processAllAvailable() } finally { q.stop() }

      Seq((4L, 40L, 400), (5L, 50L, 500))
        .toDF("id", "part", "col3")
        .write.format("delta").mode("append").save(tablePath)

      val q2 = startStream()
      try { q2.processAllAvailable() } finally { q2.stop() }
    }
  }

  test("reading from table with multiple partition columns succeeds during restart") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      Seq((1L, "x", 10, "y", 1.5), (2L, "x", 20, "z", 2.5), (3L, "w", 30, "y", 3.5))
        .toDF("a", "p1", "b", "p2", "c")
        .write.format("delta").partitionBy("p2", "p1").save(tablePath)

      def startStream(): StreamingQuery = loadStreamWithOptions(tablePath, Map.empty)
        .writeStream
        .format("noop")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()

      val q = startStream()
      try { q.processAllAvailable() } finally { q.stop() }

      Seq((4L, "w", 40, "z", 4.5))
        .toDF("a", "p1", "b", "p2", "c")
        .write.format("delta").mode("append").save(tablePath)

      val q2 = startStream()
      try { q2.processAllAvailable() } finally { q2.stop() }
    }
  }

  test("streaming read returns correct data from table with partition column in middle") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$tablePath` (id LONG, part LONG, col3 INT) " +
        "USING delta PARTITIONED BY (part)")

      Seq((1L, 10L, 100), (2L, 20L, 200), (3L, 30L, 300))
        .toDF("id", "part", "col3")
        .write
        .format("delta")
        .mode("append")
        .save(tablePath)

      val streamingDF = loadStreamWithOptions(tablePath, Map.empty)
      // User-facing schema must remain in DDL order (matches V1 streaming behavior).
      assert(streamingDF.schema.fieldNames.toSeq === Seq("id", "part", "col3"))

      val q = streamingDF
        .writeStream
        .format("memory")
        .queryName("midPartitionStreamTest")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()
      try {
        q.processAllAvailable()
        checkAnswer(
          sql("SELECT * FROM midPartitionStreamTest ORDER BY id"),
          Row(1L, 10L, 100) :: Row(2L, 20L, 200) :: Row(3L, 30L, 300) :: Nil)
      } finally {
        q.stop()
      }
    }
  }

  test("streaming read with column pruning and partition column in middle") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$tablePath` (id LONG, part LONG, col3 INT) " +
        "USING delta PARTITIONED BY (part)")
      Seq((1L, 10L, 100), (2L, 20L, 200), (3L, 30L, 300))
        .toDF("id", "part", "col3")
        .write.format("delta").mode("append").save(tablePath)

      val streamingDF = loadStreamWithOptions(tablePath, Map.empty).select("part", "id")
      val q = streamingDF
        .writeStream
        .format("memory")
        .queryName("midPartitionPruneStreamTest")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()
      try {
        q.processAllAvailable()
        checkAnswer(
          sql("SELECT * FROM midPartitionPruneStreamTest ORDER BY id"),
          Row(10L, 1L) :: Row(20L, 2L) :: Row(30L, 3L) :: Nil)
      } finally {
        q.stop()
      }
    }
  }

  test("streaming read with column mapping id and partition column in middle") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$tablePath` (id LONG, part LONG, col3 INT) " +
        "USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'id')")
      Seq((1L, 10L, 100), (2L, 20L, 200), (3L, 30L, 300))
        .toDF("id", "part", "col3")
        .write.format("delta").mode("append").save(tablePath)

      val streamingDF = loadStreamWithOptions(tablePath, Map.empty)
      assert(streamingDF.schema.fieldNames.toSeq === Seq("id", "part", "col3"))
      val q = streamingDF
        .writeStream
        .format("memory")
        .queryName("midPartitionCmIdStreamTest")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()
      try {
        q.processAllAvailable()
        checkAnswer(
          sql("SELECT * FROM midPartitionCmIdStreamTest ORDER BY id"),
          Row(1L, 10L, 100) :: Row(2L, 20L, 200) :: Row(3L, 30L, 300) :: Nil)
      } finally {
        q.stop()
      }
    }
  }

  test("streaming read after column rename with partition column in middle") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$tablePath` (id LONG, part LONG, original_col INT) " +
        "USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      Seq((1L, 10L, 100)).toDF("id", "part", "original_col")
        .write.format("delta").mode("append").save(tablePath)
      executeDml(s"ALTER TABLE delta.`$tablePath` RENAME COLUMN original_col TO renamed_col")
      Seq((2L, 20L, 200)).toDF("id", "part", "renamed_col")
        .write.format("delta").mode("append").save(tablePath)
      executeDml(s"ALTER TABLE delta.`$tablePath` RENAME COLUMN part TO renamed_part")
      Seq((3L, 30L, 300)).toDF("id", "renamed_part", "renamed_col")
        .write.format("delta").mode("append").save(tablePath)

      val streamingDF = loadStreamWithOptions(tablePath, Map.empty)
      assert(streamingDF.schema.fieldNames.toSeq === Seq("id", "renamed_part", "renamed_col"))
      val q = streamingDF
        .writeStream
        .format("memory")
        .queryName("midPartitionRenameStreamTest")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()
      try {
        q.processAllAvailable()
        checkAnswer(
          sql("SELECT * FROM midPartitionRenameStreamTest ORDER BY id"),
          Row(1L, 10L, 100) :: Row(2L, 20L, 200) :: Row(3L, 30L, 300) :: Nil)
      } finally {
        q.stop()
      }
    }
  }

  test("streaming read preserves percent-literal string partition value") {
    withTempDirs { (inputDir, _, checkpointDir) =>
      val tablePath = inputDir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$tablePath` (id LONG, p STRING) " +
        "USING delta PARTITIONED BY (p)")
      // Each value is chosen so that an erroneous second unescape would produce a result
      // pairwise distinct from the input and from the other cases' bug results:
      //   "%20"   -> bug result " "   (canonical space-collapse)
      //   "%25"   -> bug result "%"   (self-encoding of `%`)
      //   "a%2Fb" -> bug result "a/b" (embedded percent escape mid-string)
      Seq((1L, "%20"), (2L, "%25"), (3L, "a%2Fb")).toDF("id", "p")
        .write.format("delta").mode("append").save(tablePath)

      val streamingDF = loadStreamWithOptions(tablePath, Map.empty)
      val q = streamingDF
        .writeStream
        .format("memory")
        .queryName("percentLiteralPartStreamTest")
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .start()
      try {
        q.processAllAvailable()
        checkAnswer(
          sql("SELECT * FROM percentLiteralPartStreamTest ORDER BY id"),
          Row(1L, "%20") :: Row(2L, "%25") :: Row(3L, "a%2Fb") :: Nil)
      } finally {
        q.stop()
      }
    }
  }

  test("initial snapshot: checkpoint resume produces all rows without duplicates") {
    withTempDirs { (sourceDir, sinkDir, checkpointDir) =>
      val sourcePath = sourceDir.getCanonicalPath
      val sinkPath = sinkDir.getCanonicalPath
      val checkpointPath = checkpointDir.getCanonicalPath

      (0 until 10).foreach { i =>
        Seq(i).toDF("value")
          .write.mode("append").format("delta").save(sourcePath)
      }

      val q1 = loadStreamWithOptions(
        sourcePath, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .start(sinkPath)
      try {
        q1.processAllAvailable()
      } finally {
        q1.stop()
      }

      val firstRunCount = spark.read.format("delta").load(sinkPath).count()
      assert(firstRunCount > 0, "First run should produce at least some rows")

      val q2 = loadStreamWithOptions(
        sourcePath, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .start(sinkPath)
      try {
        q2.processAllAvailable()
      } finally {
        q2.stop()
      }

      checkAnswer(
        spark.read.format("delta").load(sinkPath),
        (0 until 10).map(i => Row(i)))
    }
  }

  test("initial snapshot: Trigger.AvailableNow processes all data and terminates") {
    withTempDirs { (sourceDir, sinkDir, checkpointDir) =>
      val sourcePath = sourceDir.getCanonicalPath
      val sinkPath = sinkDir.getCanonicalPath
      val checkpointPath = checkpointDir.getCanonicalPath

      (0 until 10).foreach { i =>
        Seq(i).toDF("value")
          .write.mode("append").format("delta").save(sourcePath)
      }

      val q = loadStreamWithOptions(sourcePath, Map.empty)
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .trigger(Trigger.AvailableNow())
        .start(sinkPath)
      try {
        assert(q.awaitTermination(60000),
          "Trigger.AvailableNow query should terminate within 60 seconds")
      } finally {
        q.stop()
      }

      checkAnswer(
        spark.read.format("delta").load(sinkPath),
        (0 until 10).map(i => Row(i)))
    }
  }

  test("initial snapshot: checkpoint resume after new commits produces all rows") {
    withTempDirs { (sourceDir, sinkDir, checkpointDir) =>
      val sourcePath = sourceDir.getCanonicalPath
      val sinkPath = sinkDir.getCanonicalPath
      val checkpointPath = checkpointDir.getCanonicalPath

      // Create a 10-version table (1 row each).
      (0 until 10).foreach { i =>
        Seq(i).toDF("value")
          .write.mode("append").format("delta").save(sourcePath)
      }

      // First run: rate-limit to 2 files per trigger, process some data, then stop.
      val q1 = loadStreamWithOptions(
        sourcePath, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .start(sinkPath)
      try {
        q1.processAllAvailable()
      } finally {
        q1.stop()
      }

      val firstRunCount = spark.read.format("delta").load(sinkPath).count()
      assert(firstRunCount > 0, "First run should produce at least some rows")

      // Append 3 separate commits while the query is down.
      (10 until 19).grouped(3).foreach { batch =>
        batch.toDF("value")
          .write.mode("append").format("delta").save(sourcePath)
      }

      // Second run: restart from checkpoint, process all remaining data.
      val q2 = loadStreamWithOptions(
        sourcePath, Map(DeltaOptions.MAX_FILES_PER_TRIGGER_OPTION -> "2"))
        .writeStream
        .format("delta")
        .option("checkpointLocation", checkpointPath)
        .start(sinkPath)
      try {
        q2.processAllAvailable()
      } finally {
        q2.stop()
      }

      // All 19 rows (10 initial + 9 appended) must be present with no duplicates.
      checkAnswer(
        spark.read.format("delta").load(sinkPath),
        (0 until 19).map(i => Row(i)))
    }
  }

}

/**
 * A FileSystem implementation that returns monotonically increasing timestamps for file creation.
 * Note that we may return a different timestamp for the same file. This is okay for the tests
 * where we use this though.
 */
class MonotonicallyIncreasingTimestampFS extends RawLocalFileSystem {
  private var time: Long = System.currentTimeMillis()

  override def getScheme: String = MonotonicallyIncreasingTimestampFS.scheme

  override def getUri: URI = {
    URI.create(s"$getScheme:///")
  }

  override def getFileStatus(f: Path): FileStatus = {
    val original = super.getFileStatus(f)
    time += 1000L
    new FileStatus(original.getLen, original.isDirectory, 0, 0, time, f)
  }
}

object MonotonicallyIncreasingTimestampFS {
  val scheme = s"MonotonicallyIncreasingTimestampFS"
}

// Batch sizes 1, 2, and 100 exercise different backfill behaviors in the commit coordinator.
// Batch size 1 triggers a backfill on every commit (commitVersion % 1 == 0), testing the most
// granular backfill path. Batch size 2 triggers backfill every other commit, testing the boundary
// between backfilled and unbackfilled commits. Batch size 100 leaves most commits unbackfilled,
// testing the production-like path where streaming must read from both the commit coordinator
// and the filesystem. This follows the same pattern as other CatalogManaged (CCv2) test suites
// (DeltaLogSuite, DeltaCDCStreamSuite, etc.).

class DeltaSourceWithCatalogManagedBatch1Suite extends DeltaSourceSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class DeltaSourceWithCatalogManagedBatch2Suite extends DeltaSourceSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class DeltaSourceWithCatalogManagedBatch100Suite extends DeltaSourceSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}
