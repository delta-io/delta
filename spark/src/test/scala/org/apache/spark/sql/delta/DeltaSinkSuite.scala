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
import java.util.Locale

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.sql.delta.actions.CommitInfo
import org.apache.spark.sql.delta.coordinatedcommits.CatalogOwnedTestBaseSuite
import org.apache.spark.sql.delta.sources.{DeltaSink, DeltaSQLConf}
import org.apache.spark.sql.delta.test.{DeltaColumnMappingSelectedTestMixin, DeltaSQLCommandTest}
import org.apache.spark.sql.delta.test.DeltaSQLTestUtils
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.test.shims.StreamingTestShims.{MemoryStream, MicroBatchExecution, StreamingQueryWrapper}
import io.delta.tables.{DeltaTable => IODeltaTable}
import org.apache.commons.io.FileUtils
import org.apache.parquet.hadoop.ParquetFileReader
import org.scalatest.time.SpanSugar._

import org.apache.spark.SparkConf
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.connector.expressions.IdentityTransform
import org.apache.spark.sql.execution.DataSourceScanExec
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.execution.datasources.v2.{BatchScanExec, DataSourceV2Relation}
import org.apache.spark.sql.execution.streaming.sources.WriteToMicroBatchDataSourceV1
import org.apache.spark.sql.functions._
import org.apache.spark.sql.streaming._
import org.apache.spark.sql.types._
import org.apache.spark.util.Utils

abstract class DeltaSinkTest
  extends QueryTest
  with DeltaSQLCommandTest
  with StreamTest {

  override val streamingTimeout = 60.seconds
  import deltaImplicits._

  // Before we start running the tests in this suite, we should let Spark perform all necessary set
  // up that needs to be done for streaming. Without this, the first test in the suite may be flaky
  // as its running time can exceed the timeout for the test due to Spark setup. See: ES-235735
  override def beforeAll(): Unit = {
    super.beforeAll()
    withTempDirs { (outputDir, checkpointDir) =>
      val inputData = MemoryStream[Int].toDF()
      val query = inputData.writeStream
        .option("checkpointLocation", checkpointDir.getCanonicalPath)
        .format("delta")
        .start(outputDir.getCanonicalPath)

      query.stop()
    }
  }

  protected def withTempDirs(f: (File, File) => Unit): Unit = {
    withTempDir { file1 =>
      withTempDir { file2 =>
        f(file1, file2)
      }
    }
  }
}

class DeltaSinkSuite
  extends DeltaSinkTest
  with DeltaColumnMappingTestUtils
  with CatalogOwnedTestBaseSuite
  with DeltaSQLTestUtils {

  import deltaImplicits._

  /**
   * When true, reads and writes route through the V2 Kernel connector (DeltaV2Table) instead of V1
   * (under V2_ENABLE_MODE=STRICT). Implies [[useNameBasedAccess]] -- the V2 connector has no
   * path-based seam -- hence it is the default for that flag.
   */
  protected def useDsv2: Boolean = false

  /**
   * When false, sink tests address the target by filesystem path (the original DSv1 access path).
   * When true, they address it by catalog name via `toTable` (required to exercise the DSv2 sink,
   * which has no path-based seam). Defaults to [[useDsv2]] since V2-connector access is inherently
   * name-based, but can be set independently to run name-based access on the V1 connector.
   */
  protected def useNameBasedAccess: Boolean = useDsv2

  /**
   * Run a sink test against a target table, providing the `target` identifier in the form the
   * current mode expects: a catalog name when [[useNameBasedAccess]] is true, otherwise a
   * filesystem path.
   * The companion helpers ([[startStream]], [[readTarget]], [[deltaLogForTarget]],
   * [[deltaTableForTarget]]) interpret `target` accordingly, so a single test body covers both
   * modes.
   */
  protected def withSinkTarget(f: (String, File) => Unit): Unit = {
    withTempDir { checkpointDir =>
      if (useNameBasedAccess) {
        // Unique table name per invocation: the target is a managed table at a deterministic
        // warehouse path, so a fixed name leaks state across tests (stale data / DeltaLog cache).
        val table = "test_delta_sink_" + checkpointDir.getName.replaceAll("[^A-Za-z0-9]", "")
        withTable(table) {
          f(table, checkpointDir)
        }
      } else {
        withTempDir { outputDir =>
          f(outputDir.getCanonicalPath, checkpointDir)
        }
      }
    }
  }

  /** Start the stream against `target`, routing to `toTable` (DSv2) or `start` (path-based). */
  protected def startStream(writer: DataStreamWriter[_], target: String): StreamingQuery =
    if (useNameBasedAccess) writer.toTable(target) else writer.start(target)

  /** Batch-read `target`, by catalog name (DSv2) or by path (path-based). */
  protected def readTarget(target: String): DataFrame =
    if (useNameBasedAccess) spark.read.table(target) else spark.read.format("delta").load(target)

  /** Resolve the [[DeltaLog]] for `target`, by catalog name (DSv2) or by path (path-based). */
  protected def deltaLogForTarget(target: String): DeltaLog =
    if (useNameBasedAccess) DeltaLog.forTable(spark, TableIdentifier(target))
    else DeltaLog.forTable(spark, target)

  /** Resolve the [[DeltaTable]] for `target`, by name (DSv2) or path. */
  protected def deltaTableForTarget(target: String): IODeltaTable =
    if (useNameBasedAccess) IODeltaTable.forName(spark, target)
    else IODeltaTable.forPath(spark, target)

  /** Runs `body`, which starts a stream, with the sink that this suite tests. */
  protected def withSinkWrites[T](body: => T): T = {
    body
  }

  /**
   * Runs the read checks `f` with each read connector that this suite covers. `f` gets whether
   * the V2 connector reads.
   */
  protected def foreachTargetReadConnector(f: Boolean => Unit): Unit = {
    f(useDsv2)
  }

  test("append mode") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val inputData = MemoryStream[Int]
        val df = inputData.toDF()
        def startAppendQuery(): StreamingQuery = startStream(
          df.writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("delta"),
          target)
        // `var` so the restart phase below can swap in a fresh query on the same checkpoint while
        // the `finally` still stops whichever query is currently running.
        var query = startAppendQuery()
        val log = deltaLogForTarget(target)
        try {
          inputData.addData(1)
          query.processAllAvailable()

          def outputDf: DataFrame = readTarget(target)
          checkDatasetUnorderly(outputDf.as[Int], 1)
          assert(log.update().transactions.head == (query.id.toString -> 0L))

          inputData.addData(2)
          query.processAllAvailable()

          checkDatasetUnorderly(outputDf.as[Int], 1, 2)
          assert(log.update().transactions.head == (query.id.toString -> 1L))

          inputData.addData(3)
          query.processAllAvailable()

          checkDatasetUnorderly(outputDf.as[Int], 1, 2, 3)
          assert(log.update().transactions.head == (query.id.toString -> 2L))

          // Restart the query from the same checkpoint. This exercises the sink's exactly-once
          // recovery: the restarted query resumes from the checkpoint's committed offset, so the
          // already-committed batches (1, 2, 3) must NOT be re-appended, and the streaming
          // transaction id (appId = query.id) is preserved across the restart.
          val queryId = query.id
          query.stop()
          query = startAppendQuery()
          query.processAllAvailable()

          // No data was reprocessed: the target still holds exactly the pre-restart rows, the
          // stable query id is retained, and the last committed batch id is unchanged.
          checkDatasetUnorderly(outputDf.as[Int], 1, 2, 3)
          assert(query.id == queryId)
          assert(log.update().transactions.head == (queryId.toString -> 2L))

          // New data after the restart continues with the next batch id and appends correctly.
          inputData.addData(4)
          query.processAllAvailable()

          checkDatasetUnorderly(outputDf.as[Int], 1, 2, 3, 4)
          assert(log.update().transactions.head == (queryId.toString -> 3L))
        } finally {
          query.stop()
        }
      }
    }
  }

  test("complete mode") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val inputData = MemoryStream[Int]
        val df = inputData.toDF()
        val query =
          startStream(
            df.groupBy().count()
              .writeStream
              .outputMode("complete")
              .option("checkpointLocation", checkpointDir.getCanonicalPath)
              .format("delta"),
            target)
        val log = deltaLogForTarget(target)
        try {
          inputData.addData(1)
          query.processAllAvailable()

          val outputDf = readTarget(target)
          checkDatasetUnorderly(outputDf.as[Long], 1L)
          assert(log.update().transactions.head == (query.id.toString -> 0L))

          inputData.addData(2)
          query.processAllAvailable()

          checkDatasetUnorderly(outputDf.as[Long], 2L)
          assert(log.update().transactions.head == (query.id.toString -> 1L))

          inputData.addData(3)
          query.processAllAvailable()

          checkDatasetUnorderly(outputDf.as[Long], 3L)
          assert(log.update().transactions.head == (query.id.toString -> 2L))
        } finally {
          query.stop()
        }
      }
    }
  }

  test("update mode: not supported") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val inputData = MemoryStream[Int]
        val df = inputData.toDF()
        val e = intercept[AnalysisException] {
          startStream(
            df.writeStream
              .option("checkpointLocation", checkpointDir.getCanonicalPath)
              .outputMode("update")
              .format("delta"),
            target)
        }
        Seq("update", "not support").foreach { msg =>
          assert(e.getMessage.toLowerCase(Locale.ROOT).contains(msg))
        }
      }
    }
  }

  test("path not specified") {
    failAfter(streamingTimeout) {
      withTempDir { checkpointDir =>
        val inputData = MemoryStream[Int]
        val df = inputData.toDF()
        val e = intercept[IllegalArgumentException] {
          df.writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("delta")
            .start()
        }
        Seq("path", " not specified").foreach { msg =>
          assert(e.getMessage.toLowerCase(Locale.ROOT).contains(msg))
        }
      }
    }
  }

  test("SPARK-21167: encode and decode path correctly") {
    withSinkTarget { (target, checkpointDir) =>
      val inputData = MemoryStream[String]
      val query = startStream(
        inputData.toDS()
          .map(s => (s, s.length))
          .toDF("value", "len")
          .writeStream
          .partitionBy("value")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta"),
        target)

      try {
        // The output is partitioned by "value", so the value will appear in the file path.
        // This is to test if we handle spaces in the path correctly.
        inputData.addData("hello world")
        failAfter(streamingTimeout) {
          query.processAllAvailable()
        }
        val outputDf = readTarget(target)
        checkDatasetUnorderly(outputDf.as[(String, Int)], ("hello world", "hello world".length))
      } finally {
        query.stop()
      }
    }
  }

  test("partitioned writing and batch reading") {
    withSinkTarget { (target, checkpointDir) =>
      val inputData = MemoryStream[Int]
      val ds = inputData.toDS()
      def startPartitionedQuery(): StreamingQuery = withSinkWrites(startStream(
        ds.map(i => (i, i * 1000))
          .toDF("id", "value")
          .writeStream
          .partitionBy("id")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta"),
        target))
      // `var` so the restart phase below can swap in a fresh query on the same checkpoint while
      // the `finally` still stops whichever query is currently running.
      var query = startPartitionedQuery()
      try {

        inputData.addData(1, 2, 3)
        failAfter(streamingTimeout) {
          query.processAllAvailable()
        }

        def outputDf: DataFrame = readTarget(target)
        val expectedSchema = new StructType()
          .add(StructField("id", IntegerType))
          .add(StructField("value", IntegerType))
        foreachTargetReadConnector { readsWithV2 =>
          // One read for the schema, connector and row checks below.
          val output = outputDf.as[(Int, Int)]
          assert(output.toDF().schema === expectedSchema)

          // Verify the correct partitioning schema has been inferred. The V1 and V2 connectors
          // expose it through different plan nodes, so branch on the read connector.
          if (readsWithV2) {
            // V2: the analyzed plan holds a DataSourceV2Relation whose table advertises the
            // partition columns as identity transforms; data columns are the rest of the schema.
            val v2Relations = output.queryExecution.analyzed.collect {
              case r: DataSourceV2Relation => r
            }
            assert(v2Relations.size === 1)
            val table = v2Relations.head.table
            val partitionCols = table.partitioning().collect {
              case it: IdentityTransform => it.reference.fieldNames.mkString(".")
            }.toSet
            val dataCols = table.columns().map(_.name).toSet -- partitionCols
            assert(partitionCols.contains("id"))
            assert(dataCols.contains("value"))
          } else {
            val hadoopFsRelations = output.queryExecution.analyzed.collect {
              case LogicalRelationWithTable(baseRelation, _) if
                  baseRelation.isInstanceOf[HadoopFsRelation] =>
                baseRelation.asInstanceOf[HadoopFsRelation]
            }
            assert(hadoopFsRelations.size === 1)
            assert(hadoopFsRelations.head.partitionSchema.exists(_.name == "id"))
            assert(hadoopFsRelations.head.dataSchema.exists(_.name == "value"))
          }

          // Verify the data is correctly read
          checkDatasetUnorderly(
            output,
            (1, 1000), (2, 2000), (3, 3000))

          /** Check some condition on the partitions of the FileScanRDD generated by a DF */
          def checkFileScanPartitions(df: DataFrame)(func: Seq[FilePartition] => Unit): Unit = {
            val filePartitions = df.queryExecution.executedPlan.collect {
              case scan: DataSourceScanExec if scan.inputRDDs().head.isInstanceOf[FileScanRDD] =>
                scan.inputRDDs().head.asInstanceOf[FileScanRDD].filePartitions
              case scan: BatchScanExec =>
                // V2 (Kernel): DeltaV2Batch plans FilePartitions carrying the same per-file
                // partitionValues as V1, so the assertions below are connector-agnostic.
                scan.batch.planInputPartitions().collect { case fp: FilePartition => fp }.toSeq
            }.flatMap(identity)
            if (filePartitions.isEmpty) {
              fail(s"No FileScan in query\n${df.queryExecution}")
            }
            func(filePartitions)
          }

          // Read without pruning
          checkFileScanPartitions(outputDf) { partitions =>
            // There should be as many distinct partition values as there are distinct ids
            assert(partitions.flatMap(_.files.map(_.partitionValues)).distinct.size === 3)
          }

          // Read with pruning, should read only files in partition dir id=1
          checkFileScanPartitions(outputDf.filter("id = 1")) { partitions =>
            // use physical name
            val filesToBeRead = partitions.flatMap(_.files)
            assert(filesToBeRead.forall(_.partitionValues.getInt(0) == 1))
            assert(filesToBeRead.map(_.partitionValues).distinct.size === 1)
          }

          // Read with pruning, should read only files in partition dir id=1 and id=2
          checkFileScanPartitions(outputDf.filter("id in (1,2)")) { partitions =>
            val filesToBeRead = partitions.flatMap(_.files)
            assert(filesToBeRead.forall(_.partitionValues.getInt(0) != 3))
            assert(filesToBeRead.map(_.partitionValues).distinct.size === 2)
          }
        }

        // Restart from the same checkpoint: the partitioned sink must recover exactly-once. The
        // already-committed batch is not reprocessed (no duplicate rows / partition files), and new
        // data after the restart appends into the correct partition directories.
        query.stop()
        query = startPartitionedQuery()
        query.processAllAvailable()
        foreachTargetReadConnector { readsWithV2 =>
          val output = outputDf.as[(Int, Int)]
          checkDatasetUnorderly(output, (1, 1000), (2, 2000), (3, 3000))
        }

        inputData.addData(4)
        failAfter(streamingTimeout) {
          query.processAllAvailable()
        }
        foreachTargetReadConnector { readsWithV2 =>
          val output = outputDf.as[(Int, Int)]
          checkDatasetUnorderly(output, (1, 1000), (2, 2000), (3, 3000), (4, 4000))
        }
      } finally {
        if (query != null) {
          query.stop()
        }
      }
    }
  }

  /** Asserts each of `partitionValues` is a physical `col-<uuid>=<value>` dir, not logical. */
  private def assertPhysicalColumnMappedPartitionDirs(
      tableRoot: File, partitionValues: Seq[String]): Unit = {
    val dirNames = Option(tableRoot.listFiles()).getOrElse(Array.empty[File])
      .filter(_.isDirectory).map(_.getName)
    partitionValues.foreach { value =>
      assert(
        dirNames.count(n => n.startsWith("col-") && n.endsWith("=" + value)) == 1,
        s"expected one physical partition dir col-*=$value under $tableRoot, " +
          s"got: ${dirNames.mkString(", ")}")
      assert(
        !dirNames.exists(n => !n.startsWith("col-") && n.endsWith("=" + value)),
        s"did not expect a logical partition dir ending in '=$value' under $tableRoot")
    }
  }

  test("partitioned writing into a column-mapped table") {
    // Runs on V1 here and, via DeltaV2SinkSuite's classification, on the V2 Kernel sink.
    Seq("name", "id").foreach { mode =>
      withClue(s"columnMappingMode=$mode") {
        withColumnMappingConf(mode) {
          withSinkTarget { (target, checkpointDir) =>
            val inputData = MemoryStream[Int]
            val ds = inputData.toDS()
            val query = startStream(
              ds.map(i => (i, i * 1000))
                .toDF("id", "value")
                .writeStream
                .partitionBy("id")
                .option("checkpointLocation", checkpointDir.getCanonicalPath)
                .format("delta"),
              target)
            try {
              inputData.addData(1, 2, 3)
              failAfter(streamingTimeout) {
                query.processAllAvailable()
              }

              // Data round-trips through a batch read.
              checkDatasetUnorderly(
                readTarget(target).as[(Int, Int)],
                (1, 1000), (2, 2000), (3, 3000))

              // Guard that the auto-created table is actually column-mapped.
              assert(deltaLogForTarget(target).update().metadata.columnMappingMode.name == mode)

              // Partition pruning returns the right rows.
              checkDatasetUnorderly(
                readTarget(target).filter("id = 1").as[(Int, Int)], (1, 1000))
              checkDatasetUnorderly(
                readTarget(target).filter("id in (1, 2)").as[(Int, Int)], (1, 1000), (2, 2000))

              val tableRoot = new File(deltaLogForTarget(target).dataPath.toUri)
              // TODO(#7140): Implement randomized file prefixes in the V2 sink and remove
              // this V1/V2 physical-layout distinction.
              if (useDsv2) {
                assertPhysicalColumnMappedPartitionDirs(tableRoot, Seq("1", "2", "3"))
              } else {
                val dataDirs = Option(tableRoot.listFiles()).getOrElse(Array.empty[File])
                  .filter(_.isDirectory).map(_.getName).filterNot(_ == "_delta_log")
                assert(
                  dataDirs.nonEmpty && !dataDirs.exists(_.contains("=")),
                  s"expected V1's random-prefix layout (data dirs, none of the form col=value), " +
                    s"got: ${dataDirs.mkString(", ")}")
              }
            } finally {
              query.stop()
            }
          }
        }
      }
    }
  }

  test("streaming write shreds variant columns only when the table enables it") {
    // Runs on V1 here and, via DeltaV2SinkSuite's classification, on the V2 Kernel sink.
    withSQLConf("spark.sql.variant.writeShredding.enabled" -> "true") {
      Seq(true, false).foreach { shreddingEnabled =>
        withClue(s"${DeltaConfigs.ENABLE_VARIANT_SHREDDING.key}=$shreddingEnabled") {
          withSinkTarget { (target, checkpointDir) =>
            createPreexistingTableAtSinkTarget(
              target,
              Seq(
                IODeltaTable.columnBuilder(spark, "id").dataType("int").build(),
                IODeltaTable.columnBuilder(spark, "v").dataType("variant").build()),
              Map(DeltaConfigs.ENABLE_VARIANT_SHREDDING.key -> shreddingEnabled.toString))
            val inputData = MemoryStream[(Int, String)]
            val query = startStream(
              inputData.toDF()
                .toDF("id", "json")
                .selectExpr("id", "parse_json(json) AS v")
                .writeStream
                .option("checkpointLocation", checkpointDir.getCanonicalPath)
                .format("delta"),
              target)
            try {
              inputData.addData((1, """{"a":1,"b":"xy"}"""))
              failAfter(streamingTimeout) {
                query.processAllAvailable()
              }
            } finally {
              query.stop()
            }

            assert(
              targetHasShreddedVariant(target) == shreddingEnabled,
              "the shredded layout must follow the table property")
            checkAnswer(
              readTarget(target).selectExpr(
                "id", "variant_get(v, '$.a', 'int')", "variant_get(v, '$.b', 'string')"),
              Row(1, 1, "xy"))
          }
        }
      }
    }
  }

  /** Whether any data file in `target`'s current snapshot stores variant column `v` shredded. */
  private def targetHasShreddedVariant(target: String): Boolean = {
    val deltaLog = deltaLogForTarget(target)
    val snapshot = deltaLog.update()
    // Parquet footers carry physical column names, which differ from `v` under column mapping.
    val physicalName = DeltaColumnMapping.getPhysicalName(snapshot.schema("v"))
    val files = snapshot.allFiles.collect().map(_.absolutePath(deltaLog).toString)
    assert(files.nonEmpty, s"expected at least one data file in $target")
    files.exists { file =>
      val reader =
        ParquetFileReader.open(deltaLog.newDeltaHadoopConf(), new org.apache.hadoop.fs.Path(file))
      try {
        val schema = reader.getFooter.getFileMetaData.getSchema
        schema.getType(schema.getFieldIndex(physicalName)).asGroupType()
          .containsField("typed_value")
      } finally {
        reader.close()
      }
    }
  }

  test("work with aggregation + watermark") {
    withSinkTarget { (target, checkpointDir) =>
      val inputData = MemoryStream[Long]
      val inputDF = inputData.toDF.toDF("time")
      val outputDf = inputDF
        .selectExpr("CAST(time AS timestamp) AS timestamp")
        .withWatermark("timestamp", "10 seconds")
        .groupBy(window($"timestamp", "5 seconds"))
        .count()
        .select("window.start", "window.end", "count")

      val query =
        startStream(
          outputDf.writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("delta"),
          target)
      try {
        def addTimestamp(timestampInSecs: Int*): Unit = {
          inputData.addData(timestampInSecs.map(_ * 1L): _*)
          failAfter(streamingTimeout) {
            query.processAllAvailable()
          }
        }

        def check(expectedResult: ((Long, Long), Long)*): Unit = {
          val outputDf = readTarget(target)
            .selectExpr(
              "CAST(start as BIGINT) AS start",
              "CAST(end as BIGINT) AS end",
              "count")
          checkDatasetUnorderly(
            outputDf.as[(Long, Long, Long)],
            expectedResult.map(x => (x._1._1, x._1._2, x._2)): _*)
        }

        addTimestamp(100) // watermark = None before this, watermark = 100 - 10 = 90 after this
        addTimestamp(104, 123) // watermark = 90 before this, watermark = 123 - 10 = 113 after this

        addTimestamp(140) // wm = 113 before this, emit results on 100-105, wm = 130 after this
        check((100L, 105L) -> 2L, (120L, 125L) -> 1L) // no-data-batch emits results on 120-125

      } finally {
        if (query != null) {
          query.stop()
        }
      }
    }
  }

  test("throw exception when users are trying to write in batch with different partitioning") {
    withSinkTarget { (target, checkpointDir) =>
      val inputData = MemoryStream[Int]
      val ds = inputData.toDS()
      val query =
        startStream(
          ds.map(i => (i, i * 1000))
            .toDF("id", "value")
            .writeStream
            .partitionBy("id")
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("delta"),
          target)
      try {

        inputData.addData(1, 2, 3)
        failAfter(streamingTimeout) {
          query.processAllAvailable()
        }

        val batchWrite = spark.range(100)
          .select('id.cast("integer"), 'id % 4 as "by4", 'id.cast("integer") * 1000 as "value")
          .write
          .format("delta")
          .partitionBy("id", "by4")
          .mode("append")
        if (useNameBasedAccess) {
          // Name-based: the partition-column mismatch surfaces from the catalog as an
          // IllegalArgumentException with a different message than the path-based DataSource.
          val e = intercept[IllegalArgumentException] {
            batchWrite.saveAsTable(target)
          }
          assert(
            e.getMessage.contains(
              "The provided partitioning or clustering columns do not match the existing table's"))
        } else {
          val e = intercept[AnalysisException] {
            batchWrite.save(target)
          }
          assert(e.getMessage.contains("Partition columns do not match"))
        }

      } finally {
        query.stop()
      }
    }
  }

  testQuietly("incompatible schema merging throws errors - first streaming then batch") {
    withTempDirs { (outputDir, checkpointDir) =>
      val inputData = MemoryStream[Int]
      val ds = inputData.toDS()
      val query =
        ds.map(i => (i, i * 1000))
          .toDF("id", "value")
          .writeStream
          .partitionBy("id")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta")
          .start(outputDir.getCanonicalPath)
      try {

        inputData.addData(1, 2, 3)
        failAfter(streamingTimeout) {
          query.processAllAvailable()
        }

        val e = intercept[AnalysisException] {
          spark.range(100).select('id, ('id * 3).cast("string") as "value")
            .write
            .partitionBy("id")
            .format("delta")
            .mode("append")
            .save(outputDir.getCanonicalPath)
        }
        checkError(
          e,
          "DELTA_FAILED_TO_MERGE_FIELDS",
          parameters = Map("currentField" -> "id", "updateField" -> "id"))
      } finally {
        query.stop()
      }
    }
  }

  private def verifyDeltaSinkCatalog(f: DataStreamWriter[_] => StreamingQuery): Unit = {
    // Create a Delta sink whose target table is defined by our caller.
    val input = MemoryStream[Int]
    val streamWriter = input.toDF
      .writeStream
      .format("delta")
      .option(
        "checkpointLocation",
        Utils.createTempDir(namePrefix = "tahoe-test").getCanonicalPath)
    val q = f(streamWriter).asInstanceOf[StreamingQueryWrapper]

    // WARNING: Only the query execution thread is allowed to initialize the logical plan (enforced
    // by an assertion in MicroBatchExecution.scala). To avoid flaky failures, run the stream to
    // completion, to guarantee the query execution thread ran before we try to access the plan.
    try {
      input.addData(1, 2, 3)
      q.processAllAvailable()
    } finally {
      q.stop()
    }

    val plan = q.streamingQuery.logicalPlan
    val WriteToMicroBatchDataSourceV1(catalogTable, sink: DeltaSink, _, _, _, _, _) = plan
    assert(catalogTable === sink.catalogTable)
  }

  test("DeltaSink.catalogTable is correctly populated - catalog-based table") {
    withTable("tab") {
      verifyDeltaSinkCatalog(_.toTable("tab"))
    }
  }

  test("DeltaSink.catalogTable is correctly populated - path-based table") {
    withTempDir { tempDir =>
      if (tempDir.exists()) {
        assert(tempDir.delete())
      }
      verifyDeltaSinkCatalog(_.start(tempDir.getCanonicalPath))
    }
  }

  test("can't write out with all columns being partition columns") {
    withSinkTarget { (target, checkpointDir) =>
      val inputData = MemoryStream[Int]
      val ds = inputData.toDS()
      val writer =
        ds.map(i => (i, i * 1000))
          .toDF("id", "value")
          .writeStream
          .partitionBy("id", "value")
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta")
      if (useNameBasedAccess) {
        // Name-based: creating a table partitioned by all of its columns is rejected up front (at
        // table creation), rather than surfacing as a StreamingQueryException once the stream runs.
        val e = intercept[AnalysisException] {
          writer.toTable(target)
        }
        assert(e.getMessage.contains("Cannot use all columns for partition columns"))
      } else {
        val query = writer.start(target)
        val e = intercept[StreamingQueryException] {
          inputData.addData(1)
          query.awaitTermination(30000)
        }
        assert(e.cause.isInstanceOf[AnalysisException])
      }
    }
  }

  test("streaming write correctly sets isBlindAppend in CommitInfo") {
    withSinkTarget { (target, checkpointDir) =>

      val input = MemoryStream[Int]
      val inputDataStream = input.toDF().toDF("value")

      def tableData: DataFrame = readTarget(target)

      def appendToTable(df: DataFrame): Unit = failAfter(streamingTimeout) {
        var q: StreamingQuery = null
        try {
          input.addData(0)
          q = startStream(
            df.writeStream
              .format("delta")
              .option("checkpointLocation", checkpointDir.toString),
            target)
          q.processAllAvailable()
        } finally {
          if (q != null) q.stop()
        }
      }

      var lastCheckedVersion = -1L
      def isLastCommitBlindAppend: Boolean = {
        val log = deltaLogForTarget(target)
        val lastVersion = log.update().version
        assert(lastVersion > lastCheckedVersion, "no new commit was made")
        lastCheckedVersion = lastVersion
        val lastCommitChanges = log.getChanges(lastVersion).toSeq.head._2
        lastCommitChanges.collectFirst { case c: CommitInfo => c }.flatMap(_.isBlindAppend).get
      }

      // Simple streaming write should have isBlindAppend = true
      appendToTable(inputDataStream)
      assert(
        isLastCommitBlindAppend,
        "simple write to target table should have isBlindAppend = true")

      // Join with the table should have isBlindAppend = false
      appendToTable(inputDataStream.join(tableData, "value"))
      assert(
        !isLastCommitBlindAppend,
        "joining with target table in the query should have isBlindAppend = false")
    }
  }

  test("do not trust user nullability, so that parquet files aren't corrupted") {
    val jsonRec = """{"s": "ss", "b": {"s": "ss"}}"""
    val schema = new StructType()
      .add("s", StringType)
      .add("b", new StructType()
        .add("s", StringType)
        .add("i", IntegerType, nullable = false))
      .add("c", IntegerType, nullable = false)

    withSinkTarget { (target, checkpointDir) =>
      withTempDir { sourceDir =>
        FileUtils.write(new File(sourceDir, "a.json"), jsonRec)

        val q = startStream(
          spark.readStream
            .format("json")
            .schema(schema)
            .load(sourceDir.getCanonicalPath)
            .withColumn("file", input_file_name()) // Not sure why needs this to reproduce
            .writeStream
            .format("delta")
            .trigger(org.apache.spark.sql.streaming.Trigger.Once)
            .option("checkpointLocation", checkpointDir.getCanonicalPath),
          target)

        q.awaitTermination()

        checkAnswer(
          readTarget(target).drop("file"),
          Seq(Row("ss", Row("ss", null), null)))
      }
    }
  }

  test("history includes user-defined metadata for DataFrame.writeStream API") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val inputData = MemoryStream[Int]
        val df = inputData.toDF()
        val query = startStream(
          df.writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .option("userMetadata", "testMeta!")
            .format("delta"),
          target)
        val log = deltaLogForTarget(target)

        inputData.addData(1)
        query.processAllAvailable()

        val lastCommitInfo = deltaTableForTarget(target)
            .history(1).as[DeltaHistory].head

        assert(lastCommitInfo.userMetadata === Some("testMeta!"))
        query.stop()
      }
    }
  }

  test(
    "DeltaSink.deltaLog is not initialized in DeltaSink constructor"
  ) {
    withTempTable(createTable = true) { tableName =>
      val outputDir = DeltaLog.forTable(spark, TableIdentifier(tableName)).dataPath

      // Create a DeltaSink instance directly
      val deltaSink = new DeltaSink(
        spark.sqlContext,
        outputDir,
        partitionColumns = Seq.empty[String],
        outputMode = OutputMode.Append,
        options = new DeltaOptions(Map(
          "checkpointlocation" -> outputDir.toString,
          "path" -> outputDir.toString
        ), spark.sessionState.conf)
      )

      // Helper function to check if deltaLog is initialized using reflection
      def isDeltaLogInitialized(sink: DeltaSink): Boolean = {
        val fieldOpt = classOf[DeltaSink].getDeclaredFields.find(
          f => f.getName.contains("deltaLog") && f.getType == classOf[DeltaLog])
        assert(fieldOpt.isDefined, "deltaLog field not found")
        fieldOpt.exists { field =>
          field.setAccessible(true)
          field.get(sink) != null
        }
      }

      // Test that deltaLog is NOT initialized after constructor
      assert(!isDeltaLogInitialized(deltaSink),
        "deltaLog should not be initialized after constructor")
    }
  }

  /**
   * Create a Delta table with the given `columns` at the sink `target`, so a
   * test can stream into a preexisting table. `target` is a table name when
   * [[useDsv2]] is set and a filesystem path otherwise, matching how
   * [[withSinkTarget]] hands it out.
   */
  private def createPreexistingTableAtSinkTarget(
      target: String,
      columns: Seq[StructField],
      properties: Map[String, String] = Map.empty
  ): Unit = {
    val builder = IODeltaTable.create(spark)
    if (useNameBasedAccess) builder.tableName(target) else builder.location(target)
    columns.foreach(builder.addColumn)
    properties.foreach { case (key, value) => builder.property(key, value) }
    builder.execute()
  }

  test("DeltaSink rejects streaming write to table with generated void column") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val columns = Seq(
          IODeltaTable.columnBuilder(spark, "id").dataType("int").build(),
          IODeltaTable.columnBuilder(spark, "v")
            .dataType("void")
            .nullable(true)
            .generatedAlwaysAs("null")
            .build()
        )
        createPreexistingTableAtSinkTarget(target, columns)

        val inputData = MemoryStream[Int]
        val dsWriter = inputData
          .toDF()
          .toDF("id")
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta")

        val wrapperException = intercept[StreamingQueryException] {
          val q = startStream(dsWriter, target)
          inputData.addData(1)
          q.processAllAvailable()
        }
        assert(wrapperException.cause.isInstanceOf[AnalysisException])
        checkError(
          wrapperException.cause.asInstanceOf[AnalysisException],
          "DELTA_NULL_SCHEMA_IN_STREAMING_WRITE"
        )
      }
    }
  }

  test("DeltaSink allows streaming write to table with non-generated void column") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val columns = Seq(
          IODeltaTable.columnBuilder(spark, "id").dataType("int").build(),
          IODeltaTable.columnBuilder(spark, "v")
            .dataType("void")
            .nullable(true)
            .build()
        )
        createPreexistingTableAtSinkTarget(target, columns)

        val inputData = MemoryStream[Int]
        val dsWriter = inputData
          .toDF()
          .toDF("id")
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta")

        val q = startStream(dsWriter, target)
        try {
          inputData.addData(1)
          q.processAllAvailable()
          checkAnswer(readTarget(target), Row(1, null))
        } finally {
          q.stop()
        }
      }
    }
  }

  test("DeltaSink rejects streaming write with NullType column in batch schema") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val columns = Seq(
          IODeltaTable.columnBuilder(spark, "id").dataType("int").build(),
          IODeltaTable.columnBuilder(spark, "value")
            .dataType("int")
            .nullable(true)
            .build()
        )
        createPreexistingTableAtSinkTarget(target, columns)

        val inputData = MemoryStream[Int]
        val dsWriter = inputData
          .toDF()
          .toDF("id")
          .withColumn("value", lit(null).cast(NullType))
          .writeStream
          .option("checkpointLocation", checkpointDir.getCanonicalPath)
          .format("delta")

        val wrapperException = intercept[StreamingQueryException] {
          val q = startStream(dsWriter, target)
          inputData.addData(1)
          q.processAllAvailable()
        }
        assert(wrapperException.cause.isInstanceOf[AnalysisException])
        checkError(
          wrapperException.cause.asInstanceOf[AnalysisException],
          "DELTA_NULL_SCHEMA_IN_STREAMING_WRITE"
        )
      }
    }
  }

  test("DeltaSink rejects DataFrame with UDT containing NullType") {
    failAfter(streamingTimeout) {
      withSinkTarget { (target, checkpointDir) =>
        val inputData = MemoryStream[Int]
        val ds = inputData.toDS()
        val dsWriter =
          ds.map(i => (i, new NullData()))
            .toDF("id", "value")
            .writeStream
            .option("checkpointLocation", checkpointDir.getCanonicalPath)
            .format("delta")

        val wrapperException = intercept[StreamingQueryException] {
          val q = startStream(dsWriter, target)
          inputData.addData(42)
          q.processAllAvailable()
        }
        assert(wrapperException.cause.isInstanceOf[AnalysisException])
        checkError(
          wrapperException.cause.asInstanceOf[AnalysisException],
          "DELTA_NULL_SCHEMA_IN_STREAMING_WRITE")
      }
    }
  }
}

// Batch sizes 1, 2, and 100 exercise different backfill behaviors in the commit coordinator.
// Batch size 1 triggers a backfill on every commit (commitVersion % 1 == 0), testing the most
// granular backfill path. Batch size 2 triggers backfill every other commit, testing the boundary
// between backfilled and unbackfilled commits. Batch size 100 leaves most commits unbackfilled,
// testing the production-like path where streaming must read from both the commit coordinator
// and the filesystem. This follows the same pattern as other CatalogManaged (CCv2) test suites
// (DeltaLogSuite, DeltaSourceSuite, etc.).

// Re-runs the DeltaSinkSuite tests addressing the target by catalog name (`toTable`) rather than
// by path, exercising the same behaviors through the name-based write seam required by the DSv2
// sink.
class DeltaSinkNameBasedSuite extends DeltaSinkSuite {
  override protected def useNameBasedAccess: Boolean = true
}

class DeltaSinkWithCatalogManagedBatch1Suite extends DeltaSinkSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class DeltaSinkWithCatalogManagedBatch2Suite extends DeltaSinkSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class DeltaSinkWithCatalogManagedBatch100Suite extends DeltaSinkSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}

abstract class DeltaSinkColumnMappingSuiteBase extends DeltaSinkSuite
  with DeltaColumnMappingSelectedTestMixin {
  import deltaImplicits._

  override protected def runOnlyTests = Seq(
    "append mode",
    "complete mode",
    "partitioned writing and batch reading",
    "work with aggregation + watermark"
  )


  test("allow schema evolution after renaming column") {
    Seq(true, false).foreach { schemaMergeEnabled =>
      withClue(s"Schema merge enabled: $schemaMergeEnabled") {
        withSQLConf(DeltaSQLConf.DELTA_SCHEMA_AUTO_MIGRATE.key -> schemaMergeEnabled.toString) {
          failAfter(streamingTimeout) {
            withTempDirs { (outputDir, checkpointDir) =>
              val sourceDir = Utils.createTempDir()
              def addData(df: DataFrame): Unit =
                df.coalesce(1).write.mode("append").save(sourceDir.getCanonicalPath)

              // save data to target dir
              Seq(100).toDF("value").write.format("delta").save(outputDir.getCanonicalPath)
              // use parquet stream as MemoryStream doesn't support recovering failed batches
              val df = spark.readStream
                .schema(new StructType().add("value", IntegerType, true))
                .parquet(sourceDir.getCanonicalPath)
              // start writing into Delta sink
              def queryGen(df: DataFrame): StreamingQuery = df.writeStream
                .option("checkpointLocation", checkpointDir.getCanonicalPath)
                .format("delta")
                .start(outputDir.getCanonicalPath)

              val query = queryGen(df)
              val log = DeltaLog.forTable(spark, outputDir.getCanonicalPath)

              // delta sink contains [100, 1]
              addData(Seq(1).toDF("value"))
              query.processAllAvailable()

              def outputDf: DataFrame =
                spark.read.format("delta").load(outputDir.getCanonicalPath)
              checkDatasetUnorderly(outputDf.as[Int], 100, 1)
              require(log.update().transactions.head == (query.id.toString -> 0L))

              sql(s"ALTER TABLE delta.`${outputDir.getAbsolutePath}` " +
                s"RENAME COLUMN value TO new_value")

              if (!schemaMergeEnabled) {
                // schema has changed, we can't automatically migrate the schema
                val e = intercept[StreamingQueryException] {
                  addData(Seq(2).toDF("value"))
                  query.processAllAvailable()
                }
                assert(e.cause.isInstanceOf[AnalysisException])
                assert(e.cause.getMessage.contains("A schema mismatch detected when writing"))

                // restart using the same query would still fail
                val query2 = queryGen(df)
                val e2 = intercept[StreamingQueryException] {
                  addData(Seq(2).toDF("value"))
                  query2.processAllAvailable()
                }
                assert(e2.cause.isInstanceOf[AnalysisException])
                assert(e2.cause.getMessage.contains("A schema mismatch detected when writing"))

                // but reingest using new schema should work
                val df2 = spark.readStream
                  .schema(new StructType().add("value", IntegerType, true))
                  .parquet(sourceDir.getCanonicalPath)
                  .withColumnRenamed("value", "new_value")
                val query3 = queryGen(df2)
                // delta sink contains [100, 1, 2] + [2, 2] due to recovering the failed batched
                addData(Seq(2).toDF("value"))
                query3.processAllAvailable()
                checkAnswer(outputDf,
                  Row(100) :: Row(1) :: Row(2) :: Row(2) :: Row(2) :: Nil)
                assert(outputDf.schema == new StructType().add("new_value", IntegerType, true))
                query3.stop()
              } else {
                // we allow auto schema migration, delta sink contains [100, 1, 2]
                addData(Seq(2).toDF("value"))
                query.processAllAvailable()
                // Since the incoming `value` column is now merged as a new column (even though it
                // has the same value as the original name) in which only the 3rd record has data.
                checkAnswer(outputDf, Row(100, null) :: Row(1, null) :: Row(null, 2) :: Nil)
                assert(outputDf.schema ==
                  new StructType().add("new_value", IntegerType, true)
                    .add("value", IntegerType, true))
                query.stop()
              }
            }
          }
        }
      }
    }
  }

  test("allow schema evolution after dropping column") {
    Seq(true, false).foreach { schemaMergeEnabled =>
      withClue(s"Schema merge enabled: $schemaMergeEnabled") {
        withSQLConf(DeltaSQLConf.DELTA_SCHEMA_AUTO_MIGRATE.key -> schemaMergeEnabled.toString) {
          failAfter(streamingTimeout) {
            withTempDirs { (outputDir, checkpointDir) =>
              val sourceDir = Utils.createTempDir()
              def addData(df: DataFrame): Unit =
                df.coalesce(1).write.mode("append").save(sourceDir.getCanonicalPath)

              // save data to target dir
              Seq((1, 100)).toDF("id", "value").write.format("delta")
                .save(outputDir.getCanonicalPath)

              // use parquet stream as MemoryStream doesn't support recovering failed batches
              val df = spark.readStream
                .schema(new StructType().add("id", IntegerType, true)
                  .add("value", IntegerType, true))
                .parquet(sourceDir.getCanonicalPath)

              // start writing into Delta sink
              def queryGen(df: DataFrame): StreamingQuery = df.writeStream
                .option("checkpointLocation", checkpointDir.getCanonicalPath)
                .format("delta")
                .start(outputDir.getCanonicalPath)

              val query = queryGen(df)
              val log = DeltaLog.forTable(spark, outputDir.getCanonicalPath)
              // delta sink contains [(1, 100), (2, 200)]
              addData(Seq((2, 200)).toDF("id", "value"))
              query.processAllAvailable()

              def outputDf: DataFrame =
                spark.read.format("delta").load(outputDir.getCanonicalPath)

              checkDatasetUnorderly(outputDf.as[(Int, Int)], (1, 100), (2, 200))
              assert(log.update().transactions.head == (query.id.toString -> 0L))

              withSQLConf(DeltaSQLConf.DELTA_ALTER_TABLE_DROP_COLUMN_ENABLED.key -> "true") {
                sql(s"ALTER TABLE delta.`${outputDir.getAbsolutePath}` DROP COLUMN value")
              }

              if (!schemaMergeEnabled) {
                // schema changed, we can't automatically migrate the schema
                val e = intercept[StreamingQueryException] {
                  addData(Seq((3, 300)).toDF("id", "value"))
                  query.processAllAvailable()
                }
                assert(e.cause.isInstanceOf[AnalysisException])
                assert(e.cause.getMessage.contains("A schema mismatch detected when writing"))

                // restart using the same query would still fail
                val query2 = queryGen(df)
                val e2 = intercept[StreamingQueryException] {
                  addData(Seq((3, 300)).toDF("id", "value"))
                  query2.processAllAvailable()
                }
                assert(e2.cause.isInstanceOf[AnalysisException])
                assert(e2.cause.getMessage.contains("A schema mismatch detected when writing"))

                // but reingest using new schema should work
                val df2 = spark.readStream
                  .schema(new StructType().add("id", IntegerType, true))
                  .parquet(sourceDir.getCanonicalPath)
                val query3 = queryGen(df2)
                // delta sink contains [1, 2, 3] + [3, 3] due to
                // recovering failed batches
                addData(Seq((3, 300)).toDF("id", "value"))
                query3.processAllAvailable()
                checkAnswer(outputDf,
                  Row(1) :: Row(2) :: Row(3) :: Row(3) :: Row(3) :: Nil)
                assert(outputDf.schema == new StructType().add("id", IntegerType, true))
                query3.stop()
              } else {
                addData(Seq((3, 300)).toDF("id", "value"))
                query.processAllAvailable()
                // None/null value appears because even though the added column has the same
                // logical name (`value`) as the dropped column, the physical name has been
                // changed so the old data could not be loaded.
                checkAnswer(outputDf, Row(1, null) :: Row(2, null) :: Row(3, 300) :: Nil)
                assert(outputDf.schema ==
                  new StructType().add("id", IntegerType, true).add("value", IntegerType, true))
                query.stop()
              }
            }
          }
        }
      }
    }
  }

}

class DeltaSinkIdColumnMappingSuite extends DeltaSinkColumnMappingSuiteBase
  with DeltaColumnMappingEnableIdMode
  with DeltaColumnMappingTestUtils

class DeltaSinkNameColumnMappingSuite extends DeltaSinkColumnMappingSuiteBase
  with DeltaColumnMappingEnableNameMode
