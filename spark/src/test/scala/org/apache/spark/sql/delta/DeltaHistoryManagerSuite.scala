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

import java.io.{File, FileNotFoundException}
import java.net.URI
import java.nio.charset.StandardCharsets.UTF_8
import java.sql.Timestamp
import java.text.SimpleDateFormat
import java.util.{Date, Locale}

import scala.concurrent.duration._
import scala.language.implicitConversions

import com.databricks.spark.util.Log4jUsageLogger
import org.apache.spark.sql.delta.DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED
import org.apache.spark.sql.delta.DeltaTestUtils.{createTestAddFile, modifyCommitTimestamp}
import org.apache.spark.sql.delta.actions.{RemoveFile, SingleAction}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.coordinatedcommits.CatalogManagedTestBaseSuite
import org.apache.spark.sql.delta.implicits.{removeFileEncoder, singleActionEncoder}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.StatsUtils
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.FileNames
import org.scalatest.GivenWhenThen

import org.apache.spark.{SparkConf, SparkException}
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.parser.ParseException
import org.apache.spark.sql.catalyst.util.quietly
import org.apache.spark.sql.connector.catalog.CatalogManager
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.util.Utils

/** Helper methods for Delta time travel tests, without test registrations. */
trait DeltaTimeTravelTestHelpers extends QueryTest
    with SharedSparkSession
    with GivenWhenThen
    with DeltaSQLCommandTest
    with StatsUtils
    with CatalogManagedTestBaseSuite {
  protected implicit def durationToLong(duration: FiniteDuration): Long = {
    duration.toMillis
  }

  protected implicit def longToTimestamp(ts: Long): Timestamp = new Timestamp(ts)

  protected val timeFormatter = new SimpleDateFormat("yyyyMMddHHmmssSSS")

  protected def versionAsOf(table: String, version: Long): String = {
    s"$table version as of $version"
  }

  protected def timestampAsOf(table: String, expr: String): String = {
    s"$table timestamp as of $expr"
  }

  protected def verifyLogging(
      tableVersion: Long,
      queriedVersion: Long,
      accessType: String,
      apiUsed: String)(f: => Unit): Unit = {
    // TODO: would be great to verify our logging metrics
  }

  protected def identifierWithTimestamp(identifier: String, ts: Long): String = {
    s"$identifier@${timeFormatter.format(new Date(ts))}"
  }
  protected def identifierWithVersion(identifier: String, v: Long): String = {
    s"$identifier@v$v"
  }
  protected def getTableLocation(table: String): String = {
    spark.sessionState.catalog.getTableMetadata(TableIdentifier(table)).location.toString
  }

  /** Generate commits with the given timestamp in millis. */
  protected def generateCommitsCheap(
      deltaLog: DeltaLog, commits: Long*): Unit = {
    var startVersion = deltaLog.snapshot.version + 1
    commits.foreach { ts =>
      val action =
        createTestAddFile(encodedPath = startVersion.toString, modificationTime = startVersion)
      deltaLog.startTransaction().commitManually(action)
      modifyCommitTimestamp(deltaLog, startVersion, ts)
      startVersion += 1
    }
  }

  protected def generateCommitsAtPath(table: String, path: String, commits: Long*): Unit = {
    generateCommitsBase(table, Some(path), commits: _*)
  }

  /** Generate commits with the given timestamp in millis. */
  protected def generateCommits(table: String, commits: Long*): Unit = {
    generateCommitsBase(table, None, commits: _*)
  }

  private def generateCommitsBase(table: String, path: Option[String], commits: Long*): Unit = {
    var commitList = commits.toSeq
    if (commitList.isEmpty) return
    if (!spark.sessionState.catalog.tableExists(TableIdentifier(table))) {
      if (path.isDefined) {
        spark.range(0, 10).write.format("delta")
          .mode("append")
          .option("path", path.get)
          .saveAsTable(table)
      } else {
        spark.range(0, 10).write.format("delta")
          .mode("append")
          .saveAsTable(table)
      }
      val deltaLog = DeltaLog.forTable(spark, new TableIdentifier(table))
      modifyCommitTimestamp(deltaLog, 0, commitList.head)
      commitList = commits.slice(1, commits.length) // we already wrote the first commit here
      var startVersion = deltaLog.snapshot.version + 1
      commitList.foreach { ts =>
        val rangeStart = startVersion * 10
        val rangeEnd = rangeStart + 10
        spark.range(rangeStart, rangeEnd).write.format("delta").mode("append").saveAsTable(table)
        modifyCommitTimestamp(deltaLog, startVersion, ts)
        startVersion += 1
      }
    }
  }

  /** Alternate for `withTables` as we leave some tables in an unusable state for clean up */
  protected def withTable(tableName: String, dir: String)(f: => Unit): Unit = {
    try f finally {
      try {
        Utils.deleteRecursively(new File(dir.toString))
      } catch {
        case _: Throwable =>
          Nil // do nothing, this can fail if the table was deleted by the test.
      } finally {
        try {
          sql(s"DROP TABLE IF EXISTS $tableName")
        } catch {
          case _: Throwable =>
            // There is one test that fails the drop table as well
            // we ignore this exception as that test uses a path based location.
            Nil
        }
      }
    }
  }

  protected implicit def longToTimestampExpr(value: Long): String = {
    s"cast($value / 1000 as timestamp)"
  }
}

/** Delta time travel tests, built on the shared [[DeltaTimeTravelTestHelpers]]. */
trait DeltaTimeTravelTests extends DeltaTimeTravelTestHelpers {

  import deltaImplicits._

  test("time travel with partition changes and data skipping - should instantiate old schema") {
    withTempDir { dir =>
      val tblLoc = dir.getCanonicalPath
      val v0 = spark.range(10).withColumn("part5", 'id % 5)

      v0.write.format("delta").partitionBy("part5").mode("append").save(tblLoc)
      val deltaLog = DeltaLog.forTable(spark, tblLoc)

      val schemaString = spark.range(10, 20).withColumn("part2", 'id % 2).schema.json
        deltaLog.startTransaction().commit(
          Seq(deltaLog.snapshot.metadata.copy(
            schemaString = schemaString,
            partitionColumns = Seq("part2"))),
          DeltaOperations.ManualUpdate
        )
      checkAnswer(
        spark.read.option("versionAsOf", 0).format("delta").load(tblLoc).where("part5 = 1"),
        v0.where("part5 = 1"))
    }
  }

  test("can't provide both version and timestamp in DataFrameReader") {
    val e = intercept[IllegalArgumentException] {
      spark.read.option("versionaSof", 1)
          .option("timestampAsOF", "fake").format("delta").load("/some/fake")
    }
    assert(e.getMessage.contains("either provide 'timestampAsOf' or 'versionAsOf'"))
  }


  test("don't time travel a valid non-delta path with @ syntax") {
    val format = "json"
    withTempDir { dir =>
      val path = new File(dir, "base@v0").getCanonicalPath
      spark.range(10).write.format(format).mode("append").save(path)
      spark.range(10).write.format(format).mode("append").save(path)

      checkAnswer(
        spark.read.format(format).load(path),
        spark.range(10).union(spark.range(10)).toDF()
      )

      checkAnswer(
        spark.table(s"$format.`$path`"),
        spark.range(10).union(spark.range(10)).toDF()
      )

      intercept[AnalysisException] {
        spark.read.format(format).load(path + "@v0").count()
      }

      intercept[AnalysisException] {
        spark.table(s"$format.`$path@v0`").count()
      }
    }
  }

  ///////////////////////////
  // Time Travel SQL Tests //
  ///////////////////////////

  test("AS OF support does not impact non-delta tables") {
    withTable("t1") {
      spark.range(10).write.format("parquet").mode("append").saveAsTable("t1")
      spark.range(10, 20).write.format("parquet").mode("append").saveAsTable("t1")

      // We should still use the default, non-delta code paths for a non-delta table.
      // For parquet, that means to fail with QueryCompilationErrors::tableNotSupportTimeTravelError
      val e = intercept[Exception] {
        spark.sql("SELECT * FROM t1 VERSION AS OF 0")
      }.getMessage
      assert(e.contains("does not support time travel") ||
        e.contains("The feature is not supported: Time travel on the relation"))
    }
  }

  // scalastyle:off line.size.limit
  test("as of timestamp in between commits should use commit before timestamp") {
    // scalastyle:off line.size.limit
    val tblName = "delta_table"
    withTable(tblName) {
      val start = System.currentTimeMillis() - 5.days.toMillis
      generateCommits(tblName, start, start + 20.minutes, start + 40.minutes)

      verifyLogging(2L, 0L, "timestamp", "sql") {
        checkAnswer(
          sql(s"select count(*) from ${timestampAsOf(tblName, start + 10.minutes)}"),
          Row(10L)
        )
      }


      verifyLogging(2L, 0L, "timestamp", "sql") {
        checkAnswer(
          sql("select count(*) from " +
            s"${timestampAsOf(s"delta.`${getTableLocation(tblName)}`", start + 10.minutes)}"),
          Row(10L)
        )
      }


      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, start + 30.minutes)}"),
        Row(20L)
      )
    }
  }

  test("as of timestamp on exact timestamp") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = System.currentTimeMillis() - 5.days.toMillis
      generateCommits(tblName, start, start + 20.minutes)

      // Simulate getting the timestamp directly from Spark SQL
      val ts = Seq(new Timestamp(start), new Timestamp(start + 20.minutes)).toDF("ts")
        .select($"ts".cast("string")).as[String].collect()
        .map(i => s"'$i'")

      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, ts(0))}"),
        Row(10L)
      )
      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, start)}"),
        Row(10L)
      )


      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, start + 20.minutes)}"),
        Row(20L)
      )

      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, ts(1))}"),
        Row(20L)
      )
    }
  }

  test("as of with versions") {
    val tblName = s"delta_table"
    withTempDir { dir =>
      withTable(tblName, dir.toString) {
        val start = System.currentTimeMillis() - 5.days.toMillis
        generateCommitsAtPath(tblName, dir.toString, start, start + 20.minutes, start + 40.minutes)
        verifyLogging(2L, 0L, "version", "sql") {
          checkAnswer(
            sql(s"select count(*) from ${versionAsOf(tblName, 0)}"),
            Row(10L)
          )
        }

        verifyLogging(2L, 0L, "version", "dfReader") {
          checkAnswer(
            spark.read.format("delta").option("versionAsOf", "0")
              .load(getTableLocation(tblName)).groupBy().count(),
            Row(10)
          )
        }
        checkAnswer(
          sql(s"select count(*) from ${versionAsOf(tblName, 1)}"),
          Row(20L)
        )
        checkAnswer(
          spark.read.format("delta").option("versionAsOf", 1)
            .load(getTableLocation(tblName)).groupBy().count(),
          Row(20)
        )
        checkAnswer(
          sql(s"select count(*) from ${versionAsOf(tblName, 2)}"),
          Row(30L)
        )
        val e1 = intercept[AnalysisException] {
          sql(s"select count(*) from ${versionAsOf(tblName, 3)}").collect()
        }
        assert(e1.getMessage.contains("[0, 2]"))

        val deltaLog = DeltaLog.forTable(spark, getTableLocation(tblName))
        new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 0).toUri).delete()
        // Delta Lake will create a DeltaTableV2 explicitly with time travel options in the catalog.
        // These options will be verified by DeltaHistoryManager, which will throw an
        // AnalysisException.
        val e2 = intercept[AnalysisException] {
          sql(s"select count(*) from ${versionAsOf(tblName, 0)}").collect()
        }
        if (catalogManagedCoordinatorBackfillBatchSize.exists(_ > 2)) {
          assert(e2.getMessage.contains("No commits found at"))
        } else {
          assert(e2.getMessage.contains("No recreatable commits found at"))
        }
      }
    }
  }

  test("as of exact timestamp after last commit should fail") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = 1540415658000L
      generateCommits(tblName, start)

      // Simulate getting the timestamp directly from Spark SQL
      val ts = Seq(new Timestamp(start + 10.minutes)).toDF("ts")
        .select($"ts".cast("string")).as[String].collect()
        .map(i => s"'$i'")

      val e1 = intercept[DeltaErrors.TemporallyUnstableInputException] {
        sql(s"select count(*) from ${timestampAsOf(tblName, ts(0))}").collect()
      }
      checkError(
        e1,
        "DELTA_TIMESTAMP_GREATER_THAN_COMMIT",
        sqlState = "42816",
        parameters = Map(
          "providedTimestamp" -> "2018-10-24 14:24:18.0",
          "lastCommitTimestamp" -> "2018-10-24 14:14:18.0",
          "maximumTimestamp" -> "2018-10-24 14:14:18")
      )

      val e2 = intercept[DeltaErrors.TemporallyUnstableInputException] {
        sql(s"select count(*) from ${timestampAsOf(tblName, start + 10.minutes)}").collect()
      }
      checkError(
        e2,
        "DELTA_TIMESTAMP_GREATER_THAN_COMMIT",
        sqlState = "42816",
        parameters = Map(
          "providedTimestamp" -> "2018-10-24 14:24:18.0",
          "lastCommitTimestamp" -> "2018-10-24 14:14:18.0",
          "maximumTimestamp" -> "2018-10-24 14:14:18")
      )

      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, "'2018-10-24 14:14:18'")}"),
        Row(10)
      )

      verifyLogging(0L, 0L, "timestamp", "dfReader") {
        checkAnswer(
          spark.read.format("delta").option("timestampAsOf", "2018-10-24 14:14:18")
            .load(getTableLocation(tblName)).groupBy().count(),
          Row(10)
        )
      }
    }
  }

  test("time travelling with adjusted timestamps") {
    if (isICTEnabledForNewTablesCatalogManaged) {
      // ICT Timestamps are always monotonically increasing. Therefore,
      // this test is not needed when ICT is enabled.
      cancel("This test is not compatible with InCommitTimestamps.")
    }
    val tblName = "delta_table"
    withTable(tblName) {
      val start = System.currentTimeMillis() - 5.days.toMillis
      generateCommits(tblName, start, start - 5.seconds, start + 3.minutes)

      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, start)}"),
        Row(10L)
      )

      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, start + 1.milli)}"),
        Row(20L)
      )

      checkAnswer(
        sql(s"select count(*) from ${timestampAsOf(tblName, start + 119.seconds)}"),
        Row(20L)
      )

      val e = intercept[AnalysisException] {
        sql(s"select count(*) from ${timestampAsOf(tblName, start - 3.seconds)}").collect()
      }
      assert(e.getMessage.contains("before the earliest version"))
    }
  }

  test("Time travel with schema changes") {
    val tblName = "delta_table"
    withTable(tblName) {
      spark.range(10).write.format("delta").mode("append").saveAsTable(tblName)
      sql(s"ALTER TABLE $tblName ADD COLUMNS (part bigint)")
      spark.range(10, 20).withColumn("part", 'id)
        .write.format("delta").mode("append").saveAsTable(tblName)

      val tableLoc = getTableLocation(tblName)
      checkAnswer(
        sql(s"select * from ${versionAsOf(tblName, 0)}"),
        spark.range(10).toDF())

      checkAnswer(
        sql(s"select * from ${versionAsOf(s"delta.`$tableLoc`", 0)}"),
        spark.range(10).toDF())

      checkAnswer(
        spark.read.option("versionAsOf", 0).format("delta").load(tableLoc),
        spark.range(10).toDF())

    }
  }

  test("data skipping still works with time travel") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = System.currentTimeMillis() - 5.days.toMillis
      generateCommits(tblName, start, start + 20.minutes)

      def testScan(df: DataFrame): Unit = {
        val scan = getStats(df)
        assert(scan.scanned.bytesCompressed.get < scan.total.bytesCompressed.get)
      }

      testScan(sql(s"select * from ${versionAsOf(tblName, 0)} where id = 2"))

      testScan(spark.read.format("delta").option("versionAsOf", 0).load(getTableLocation(tblName))
        .where("id = 2"))

    }
  }

  test("fail to time travel a different relation than Delta") {
    withTempDir { output =>
      val dir = output.getCanonicalPath
      spark.range(10).write.mode("append").parquet(dir)
      spark.range(10).write.mode("append").parquet(dir)
      def assertFormatFailure(f: => Unit): Unit = {
        val e = intercept[AnalysisException] {
          f
        }
        assert(
          e.getMessage.contains("path-based tables") ||
            e.message.contains("[UNSUPPORTED_FEATURE.TIME_TRAVEL] The feature is not supported"),
          s"Returned instead:\n$e")
      }

      assertFormatFailure {
        sql(s"select * from ${versionAsOf(s"parquet.`$dir`", 0)}").collect()
      }

      assertFormatFailure {
        sql(s"select * from ${versionAsOf(s"parquet.`$dir`", 0)}").collect()
      }


      checkAnswer(
        spark.read.option("versionAsOf", 0).parquet(dir), // do not time travel other relations
        spark.range(10).union(spark.range(10)).toDF()
      )

      checkAnswer(
        // do not time travel other relations
        spark.read.option("timestampAsOf", "2018-10-12 01:01:01").parquet(dir),
        spark.range(10).union(spark.range(10)).toDF()
      )

      val tblName = "parq_table"
      withTable(tblName) {
        sql(s"create table $tblName using parquet as select * from parquet.`$dir`")
        val e = intercept[Exception] {
          sql(s"select * from ${versionAsOf(tblName, 0)}").collect()
        }
        val catalogName = CatalogManager.SESSION_CATALOG_NAME
        val catalogPrefix = catalogName + "."
        assert(e.getMessage.contains(
          s"Table ${catalogPrefix}default.parq_table does not support time travel") ||
          e.getMessage.contains(s"Time travel on the relation: `$catalogName`.`default`.`parq_table`"))
      }

      val viewName = "parq_view"
      assertFormatFailure {
        sql(s"create temp view $viewName as select * from ${versionAsOf(s"parquet.`$dir`", 0)}")
      }
    }
  }
}

abstract class DeltaHistoryManagerBase extends DeltaTimeTravelTests {
  test("cannot time travel target tables of insert/delete/update/merge") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = 1540415658000L
      generateCommits(tblName, start, start + 20.minutes)

      // These all actually fail parsing
      intercept[ParseException] {
        sql(s"insert into ${versionAsOf(tblName, 0)} values (11, 12, 13)")
      }

      intercept[ParseException] {
        sql(s"update ${versionAsOf(tblName, 0)} set id = id - 1 where id < 10")
      }

      intercept[ParseException] {
        sql(s"delete from ${versionAsOf(tblName, 0)} id < 10")
      }

      intercept[ParseException] {
        sql(s"""merge into ${versionAsOf(tblName, 0)} old
               |using $tblName new
               |on old.id = new.id
               |when not matched then insert *
           """.stripMargin)
      }
    }
  }

  test("vacuumed version") {
    assume(!catalogManagedDefaultCreationEnabledInTests,
      "VACUUM is blocked on catalog-managed tables")

    quietly {
      val tblName = "delta_table"
      withTable(tblName) {
        val start = System.currentTimeMillis() - 5.days.toMillis
        generateCommits(tblName, start, start + 20.minutes)
        sql(s"optimize $tblName")

        withSQLConf(
          // Disable query rewrite or else the parquet files are not scanned.
          DeltaSQLConf.DELTA_OPTIMIZE_METADATA_QUERY_ENABLED.key -> "false",
          DeltaSQLConf.DELTA_VACUUM_RETENTION_CHECK_ENABLED.key -> "false") {
          sql(s"vacuum $tblName retain 0 hours")
          intercept[SparkException] {
            sql(s"select * from ${versionAsOf(tblName, 0)}").collect()
          }
          intercept[SparkException] {
            sql(s"select count(*) from ${versionAsOf(tblName, 1)}").collect()
          }
        }
      }
    }
  }


  test("as of with table API") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = System.currentTimeMillis() - 5.days.toMillis
      generateCommits(tblName, start, start + 20.minutes, start + 40.minutes)

      assert(spark.read.format("delta").option("versionAsOf", "0").table(tblName).count() == 10)
      assert(spark.read.format("delta").option("versionAsOf", 1).table(tblName).count() == 20)
      assert(spark.read.format("delta").option("versionAsOf", 2).table(tblName).count() == 30)
      val e1 = intercept[AnalysisException] {
        spark.read.format("delta").option("versionAsOf", 3).table(tblName).collect()
      }
      assert(e1.getMessage.contains("[0, 2]"))

      val e2 = intercept[org.apache.spark.sql.AnalysisException] {
        spark.read.format("delta")
          .option("versionAsOf", 3)
          .option("timestampAsOf", "2020-10-22 23:20:11")
          .table(tblName).collect()
      }

      assert(e2.getMessage.contains("Cannot specify both version and timestamp"))

    }
  }

  test("getHistory returns the correct set of commits") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = 1540415658000L
      generateCommits(tblName, start, start + 20.minutes, start + 40.minutes, start + 60.minutes)
      val table = DeltaTableV2(spark, TableIdentifier(tblName))

      def testGetHistory(
          start: Long,
          endOpt: Option[Long],
          versions: Seq[Long],
          expectedLogUpdates: Int): Unit = {
        val usageRecords = Log4jUsageLogger.track {
          val history = table.deltaLog.history.getHistory(start, endOpt, table.catalogTable)
          assert(history.map(_.getVersion) == versions)
        }
        assert(filterUsageRecords(usageRecords, "deltaLog.update").size === expectedLogUpdates)
      }

      testGetHistory(start = 0, endOpt = Some(2), versions = Seq(2, 1, 0), expectedLogUpdates = 0)
      testGetHistory(start = 1, endOpt = Some(1), versions = Seq(1), expectedLogUpdates = 0)
      testGetHistory(start = 2, endOpt = None, versions = Seq(3, 2), expectedLogUpdates = 1)
      testGetHistory(start = 1, endOpt = Some(5), versions = Seq(3, 2, 1), expectedLogUpdates = 1)
      testGetHistory(start = 4, endOpt = None, versions = Seq.empty, expectedLogUpdates = 1)
      testGetHistory(start = 2, endOpt = Some(1), versions = Seq.empty, expectedLogUpdates = 0)
    }
  }

  test("loadChangesDf returns add and remove actions across the commit range") {
    val tblName = "delta_get_all_file_actions"
    withTable(tblName) {
      sql(s"CREATE TABLE $tblName (id INT) USING delta")
      sql(s"INSERT INTO $tblName VALUES (1), (2), (3)")   // adds
      sql(s"INSERT INTO $tblName VALUES (4), (5)")        // adds
      sql(s"INSERT OVERWRITE $tblName VALUES (6)")        // removes the earlier files, adds new
      val table = DeltaTableV2(spark, TableIdentifier(tblName))
      val deltaLog = table.deltaLog
      val snapshot = deltaLog.update()
      val latest = snapshot.version

      {
        val allActions = deltaLog.loadChangesDf(
          0, latest, snapshot, failOnDataLoss = false,
          skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
          .as[SingleAction].collect()
        assert(allActions.exists(_.add != null), "expected AddFile actions in the range")
        assert(allActions.exists(_.remove != null), "expected RemoveFile actions in the range")

        // Before the overwrite, the adds must equal that version's snapshot files.
        val beforeOverwriteVersion = latest - 1
        val beforeOverwrite = deltaLog.loadChangesDf(
          0, beforeOverwriteVersion, snapshot, failOnDataLoss = false,
          skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
          .as[SingleAction].collect()
        assert(!beforeOverwrite.exists(_.remove != null),
          "no file was removed before the overwrite commit")
        val addPathsBeforeOverwrite = beforeOverwrite.filter(_.add != null).map(_.add.path).toSet
        val snapshotPaths =
          deltaLog.getSnapshotAt(beforeOverwriteVersion).allFiles.collect().map(_.path).toSet
        assert(addPathsBeforeOverwrite === snapshotPaths,
          "adds up to the pre-overwrite version should equal that snapshot's files")

        // An inverted range (startVersion > endVersion) is rejected.
        intercept[IllegalArgumentException] {
          deltaLog.loadChangesDf(
            latest + 1, latest, snapshot, failOnDataLoss = false,
            skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None).collect()
        }
        // The snapshot bounds the commit range.
        intercept[IllegalArgumentException] {
          deltaLog.loadChangesDf(
            0, latest + 1, snapshot, failOnDataLoss = false,
            skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None).collect()
        }
      }
    }
  }

  test("loadChangesDf ignores staged commit files the catalog did not accept") {
    val tblName = "delta_get_file_actions_rejected_staged_commit"
    withTable(tblName) {
      sql(s"CREATE TABLE $tblName (id INT) USING delta")
      sql(s"INSERT INTO $tblName VALUES (1), (2), (3)")
      sql(s"INSERT INTO $tblName VALUES (4), (5)")
      val table = DeltaTableV2(spark, TableIdentifier(tblName))
      val deltaLog = table.deltaLog
      val snapshot = deltaLog.update()
      val latest = snapshot.version
      val hadoopConf = deltaLog.newDeltaHadoopConf()

      // A writer staged this file for the latest version and lost that version to the INSERT
      // above: on a catalog-managed table the catalog rejected the attempt. The file stays in
      // `_staged_commits/` although it never became a commit, so its actions must not be returned.
      val rejectedRemove =
        createTestAddFile(encodedPath = "rejected-attempt.parquet").removeWithTimestamp(1L)
      val stagedCommitDir = FileNames.commitDirPath(deltaLog.logPath)
      stagedCommitDir.getFileSystem(hadoopConf).mkdirs(stagedCommitDir)
      deltaLog.store.write(
        FileNames.unbackfilledDeltaFile(deltaLog.logPath, latest),
        Iterator(rejectedRemove.json),
        overwrite = false,
        hadoopConf)

      {
        val actionsDf = deltaLog.loadChangesDf(
          0, latest, snapshot, failOnDataLoss = false,
          skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
        val actions = actionsDf.as[SingleAction].collect()
        assert(actions.exists(_.add != null), "expected the adds of the accepted commits")
        assert(!actions.exists(a => a.remove != null && a.remove.path == rejectedRemove.path),
          "the remove of the rejected staged commit attempt must not be returned")
        assert(actionsDf.where("remove IS NOT NULL").count() === 0)
      }
    }
  }

  test("loadChangesDf reads a commit once when it is backfilled after the snapshot was loaded") {
    val tblName = "delta_get_file_actions_backfilled_after_snapshot"
    withTable(tblName) {
      sql(s"CREATE TABLE $tblName (id INT) USING delta")
      sql(s"INSERT INTO $tblName VALUES (1), (2), (3)")
      sql(s"INSERT INTO $tblName VALUES (4), (5)")
      sql(s"INSERT OVERWRITE $tblName VALUES (6)")
      val table = DeltaTableV2(spark, TableIdentifier(tblName))
      val deltaLog = table.deltaLog
      val snapshot = deltaLog.update()
      val latest = snapshot.version
      // On a catalog-managed table the commits are still unbackfilled staged files at this point.
      // Backfill them: they are now both in `_delta_log/` and in the snapshot's log segment.
      snapshot.ensureCommitFilesBackfilled(table.catalogTable)

      Seq("false", "true").foreach { singleCommitRead =>
        withSQLConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> singleCommitRead) {
          {
            val actions = deltaLog.loadChangesDf(
              0, latest, snapshot, failOnDataLoss = false,
              skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
              .as[SingleAction].collect()
            val addPaths = actions.filter(_.add != null).map(_.add.path)
            val removePaths = actions.filter(_.remove != null).map(_.remove.path)
            assert(addPaths.nonEmpty && removePaths.nonEmpty)
            assert(addPaths.distinct.size === addPaths.size, s"adds were read twice: $addPaths")
            assert(removePaths.distinct.size === removePaths.size,
              s"removes were read twice: $removePaths")
            // Every file the overwrite removed was added once by an earlier commit.
            assert(removePaths.toSet.subsetOf(addPaths.toSet))
          }
        }
      }
    }
  }

  test("loadChangesDf reads removes within the commit range") {
    val tblName = "delta_get_remove_file_actions"
    withTable(tblName) {
      sql(s"CREATE TABLE $tblName (id INT) USING delta")
      sql(s"INSERT INTO $tblName VALUES (1), (2), (3)")   // adds only
      sql(s"INSERT OVERWRITE $tblName VALUES (4)")        // removes the earlier files
      val table = DeltaTableV2(spark, TableIdentifier(tblName))
      val deltaLog = table.deltaLog
      val snapshot = deltaLog.update()
      val latest = snapshot.version

      {
        val removes = deltaLog.loadChangesDf(
          0, latest, snapshot, failOnDataLoss = false,
          skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
          .where("remove IS NOT NULL").select(col("remove").as[RemoveFile]).collect()
        assert(removes.nonEmpty, "expected removed files in the range")
        assert(removes.forall(_.path != null))

        // A range that excludes the overwrite commit has no removes.
        assert(deltaLog.loadChangesDf(
          0, latest - 1, snapshot, failOnDataLoss = false,
          skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
          .where("remove IS NOT NULL").count() === 0)

        // An inverted range (startVersion > endVersion) is rejected.
        intercept[IllegalArgumentException] {
          deltaLog.loadChangesDf(
            latest + 1, latest, snapshot, failOnDataLoss = false,
            skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
            .where("remove IS NOT NULL").count()
        }
      }
    }
  }

  test("loadChangesDf with a snapshot honors failOnDataLoss for a missing commit") {
    withTempDir { dir =>
      val tablePath = dir.getCanonicalPath
      spark.range(1).write.format("delta").save(tablePath)
      spark.range(1).write.format("delta").mode("append").save(tablePath)
      val deltaLog = DeltaLog.forTable(spark, tablePath)
      val snapshot = deltaLog.update()
      assert(snapshot.version === 1)
      assert(new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 0).toUri).delete())

      Seq("false", "true").foreach { singleCommitRead =>
        withSQLConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> singleCommitRead) {
          {
            val e = intercept[DeltaIllegalStateException] {
              deltaLog.loadChangesDf(
                0, 1, snapshot, failOnDataLoss = true,
                skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None).collect()
            }
            checkError(e, "DELTA_MISSING_FILES_UNEXPECTED_VERSION", "42K03",
              Map("startVersion" -> "0", "earliestVersion" -> "1", "option" -> "failOnDataLoss"))
            val actions = deltaLog.loadChangesDf(
              0, 1, snapshot, failOnDataLoss = false,
              skipNoDataChangeFileActions = false, manifestCommitVersionsHintOpt = None)
              .as[SingleAction].collect()
            assert(actions.exists(_.add != null))
          }
        }
      }
    }
  }

  test("getCommitFromNonICTRange should handle empty history by throwing proper error") {
    val tblName = "delta_table"
    withTable(tblName) {
      val start = 1540415658000L
      generateCommits(tblName, start)
      val deltaLog = DeltaLog.forTable(spark, getTableLocation(tblName))

      val deltaFile = new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 0).toUri)
      assert(deltaFile.delete(), "Failed to delete delta log file")

      val e = intercept[DeltaAnalysisException] {
        deltaLog.history.getCommitFromNonICTRange(0, 1, start)
      }

      checkError(
        e,
        "DELTA_NO_COMMITS_FOUND",
        parameters = Map("logPath" -> deltaLog.logPath.toString))
    }
  }

  test("parallel search handles empty commits in a partition correctly") {
    if (catalogManagedDefaultCreationEnabledInTests) {
      cancel("This test is not compatible with coordinated commits backfill timestamps.")
    }
    val tblName = "delta_table"
    withTable(tblName) {
      // Small threshold to trigger parallel search
      withSQLConf(
          DeltaSQLConf.DELTA_HISTORY_PAR_SEARCH_THRESHOLD.key -> "3",
          IN_COMMIT_TIMESTAMPS_ENABLED.key -> "false") {
        val start = 1540415658000L
        // Generate 10 commits which will be processed in parallel due to threshold=3
        val timestamps = (0 to 9).map(i => start + (i * 20).minutes)
        generateCommits(tblName, timestamps: _*)
        val table = DeltaTableV2(spark, TableIdentifier(tblName))
        val deltaLog = table.deltaLog

        // Delete all files in first partition to simulate concurrent metadata cleanup
        val deltaFiles = (0 to 4).map { version =>
          new File(FileNames.unsafeDeltaFile(deltaLog.logPath, version).toUri)
        }
        deltaFiles.foreach(f =>
          assert(f.delete(), s"Failed to delete delta log file ${f.getPath}"))
        assert(
          deltaLog.history.getCommitFromNonICTRange(0, 9, start + (7 * 20).minutes).version == 7)
      }
    }
  }
}

/** Uses V2 resolution code paths */
class DeltaHistoryManagerSuite extends DeltaHistoryManagerBase {
  override protected def sparkConf: SparkConf = {
    super.sparkConf.set(SQLConf.USE_V1_SOURCE_LIST.key, "parquet,json")
  }
}

class DeltaHistoryManagerWithCatalogOwnedBatch1Suite extends DeltaHistoryManagerSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class DeltaHistoryManagerWithCatalogOwnedBatch2Suite extends DeltaHistoryManagerSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class DeltaHistoryManagerWithCatalogOwnedBatch100Suite extends DeltaHistoryManagerSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}
