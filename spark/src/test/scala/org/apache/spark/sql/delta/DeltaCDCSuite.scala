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
import java.text.SimpleDateFormat
import java.util.Date

import scala.collection.JavaConverters._
import scala.concurrent.duration._

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.sql.delta.DeltaTestUtils.{modifyCommitTimestamp, BOOLEAN_DOMAIN}
import org.apache.spark.sql.delta.cdc.CDCEnabled
import org.apache.spark.sql.delta.commands.cdc.CDCReader._
import org.apache.spark.sql.delta.coordinatedcommits.CatalogManagedTestBaseSuite
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.{DeltaSQLCommandTest, DeltaSQLTestUtils}
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.test.shims.ChangelogSyntaxSupportedShim
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, FileNames}
import org.apache.hadoop.fs.Path

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.{col, current_timestamp, floor, lit, rand, udf, unix_timestamp}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.StreamingQueryException
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{LongType, StringType, StructType}

abstract class DeltaCDCSuiteBase
  extends QueryTest
  with CDCEnabled
  with SharedSparkSession
  with CheckCDCAnswer
  with DeltaSQLCommandTest
  with CatalogManagedTestBaseSuite
  with DeltaSQLTestUtils
  with CDFNondeterministicFilterTests {

  import deltaImplicits._

  /** Represents path or metastore table name */
  abstract case class TblId(id: String)
  class TablePath(path: String) extends TblId(path)
  class TableName(name: String) extends TblId(name)

  /** Indicates either the starting or ending version/timestamp */
  trait Boundary
  case class StartingVersion(value: String) extends Boundary
  case class StartingTimestamp(value: String) extends Boundary
  case class EndingVersion(value: String) extends Boundary
  case class EndingTimestamp(value: String) extends Boundary
  case object Unbounded extends Boundary // used to model situation when a boundary isn't provided
  val dateFormat = new SimpleDateFormat("yyyy-MM-dd HH:mm:ss Z")

  def createTblWithThreeVersions(
      tblName: Option[String] = None,
      path: Option[String] = None): Unit = {
    // version 0
    if (tblName.isDefined && path.isDefined) {
      spark.range(10).write.format("delta")
        .option("path", path.get)
        .saveAsTable(tblName.get)
    } else if (tblName.isDefined) {
      spark.range(10).write.format("delta")
        .saveAsTable(tblName.get)
    } else if (path.isDefined) {
      spark.range(10).write.format("delta")
        .save(path.get)
    }

    if (tblName.isDefined) {
      // version 1
      spark.range(10, 20).write.format("delta").mode("append").saveAsTable(tblName.get)

      // version 2
      spark.range(20, 30).write.format("delta").mode("append").saveAsTable(tblName.get)
    } else if (path.isDefined) {
      // version 1
      spark.range(10, 20).write.format("delta").mode("append").save(path.get)

      // version 2
      spark.range(20, 30).write.format("delta").mode("append").save(path.get)
    }
  }

  /** Single method to do all kinds of CDC reads */
  // By default, we use the `legacy` batch CDF schema mode, in which either latest schema is used
  // or the time-travelled schema is used.
  def cdcRead(
      tblId: TblId,
      start: Boundary,
      end: Boundary,
      schemaMode: Option[DeltaBatchCDFSchemaMode] = Some(BatchCDFSchemaLegacy),
      readerOptions: Map[String, String] = Map.empty): DataFrame

  override def readCDF(
      spark: SparkSession,
      tableName: String,
      startVersion: Long,
      endVersion: Long): DataFrame = {
    cdcRead(new TableName(tableName),
      StartingVersion(startVersion.toString), EndingVersion(endVersion.toString))
  }

  /** Create table utility method */
  def ctas(srcTbl: String, dstTbl: String, disableCDC: Boolean = false): Unit = {
    val readDf = cdcRead(new TableName(srcTbl), StartingVersion("0"), EndingVersion("1"))
    if (disableCDC) {
      withSQLConf(DeltaConfigs.CHANGE_DATA_FEED.defaultTablePropertyKey -> "false") {
        readDf.write.format("delta")
          .saveAsTable(dstTbl)
      }
    } else {
      readDf.write.format("delta")
        .saveAsTable(dstTbl)
    }
  }

  private val validTimestampFormats =
    Seq("yyyy-MM-dd HH:mm:ss", "yyyy-MM-dd HH:mm:ss.SSS", "yyyy-MM-dd")
  private val invalidTimestampFormats =
    Seq("yyyyMMddHHmmssSSS")

  (validTimestampFormats ++ invalidTimestampFormats).foreach { formatStr =>
    val isValid = validTimestampFormats.contains(formatStr)
    val isValidStr = if (isValid) "valid" else "invalid"

    test(s"CDF timestamp format - $formatStr is $isValidStr") {
      withTable("src") {
        createTblWithThreeVersions(tblName = Some("src"))

        val timestamp = new SimpleDateFormat(formatStr).format(new Date(1))

        def doRead(): Unit = {
          cdcRead(new TableName("src"), StartingTimestamp(timestamp), EndingVersion("1"))
        }

        if (isValid) {
          doRead()
        } else {
          val e = intercept[AnalysisException] {
            doRead()
          }.getMessage()
          assert(e.contains("The provided timestamp"))
          assert(e.contains("cannot be converted to a valid timestamp"))
        }
      }
    }
  }

  testQuietly("writes with metadata columns") {
    withTable("src", "dst") {

      // populate src table with CDC data
      createTblWithThreeVersions(tblName = Some("src"))

      // writing cdc data to a new table with cdc enabled should fail. the source table has columns
      // that are reserved for CDC only, and shouldn't be allowed into the target table.
      val e = intercept[IllegalStateException] {
        ctas("src", "dst")
      }
      val writeContainsCDCColumnsError = DeltaErrors.cdcColumnsInData(
        cdcReadSchema(new StructType()).fieldNames).getMessage
      val enablingCDCOnTableWithCDCColumns = DeltaErrors.tableAlreadyContainsCDCColumns(
        cdcReadSchema(new StructType()).fieldNames).getMessage

      assert(e.getMessage.contains(writeContainsCDCColumnsError))

      // when cdc is disabled writes should work
      ctas("src", "dst", disableCDC = true)

      // write some more data
      withTable("more_data") {
        spark.range(20, 30)
          .withColumn(CDC_TYPE_COLUMN_NAME, lit("insert"))
          .withColumn("_commit_version", lit(2L))
          .withColumn("_commit_timestamp", current_timestamp)
          .write.saveAsTable("more_data")

        spark.table("more_data").write.format("delta")
          .mode("append")
          .saveAsTable("dst")

        checkAnswer(
          spark.read.format("delta").table("dst"),
          cdcRead(new TableName("src"), StartingVersion("0"), EndingVersion("1"))
            .union(spark.table("more_data"))
        )
      }

      // re-enabling cdc should be disallowed, since the dst table already contains column that are
      // reserved for CDC only.
      val e2 = intercept[IllegalStateException] {
        sql(s"ALTER TABLE dst SET TBLPROPERTIES " +
          s"(${DeltaConfigs.CHANGE_DATA_FEED.key}=true)")
      }
      assert(e2.getMessage.contains(enablingCDCOnTableWithCDCColumns))
    }
  }

  // Test that schema evolution on a table with CDC enabled cannot add reserved columns.
  for (operation <- Seq("merge", "write")) {
    test(s"schema evolution with CDC reserved column names - op = $operation") {
      withTable("src", "dst") {
        // Create target table with CDC enabled.
        createTblWithThreeVersions(tblName = Some("dst"))
        // Create the source table containing the CDC of the destination table.
        ctas(srcTbl = "dst", dstTbl = "src", disableCDC = true)

        // Write the source back to the target table.
        val e = intercept[DeltaIllegalStateException] {
          withSQLConf(DeltaSQLConf.DELTA_SCHEMA_AUTO_MIGRATE.key -> "true") {
            operation match {
              case "merge" =>
                spark.sql(
                  """
                    |MERGE INTO dst USING src
                    |ON dst.id = src.id
                    |WHEN MATCHED THEN UPDATE SET *
                    |WHEN NOT MATCHED THEN INSERT *
                    |""".stripMargin)
              case "write" =>
                spark.table("src").write.format("delta")
                  .option("mergeSchema", "true").mode("append").saveAsTable("dst")
            }
          }
        }
        assert(e.getErrorClass === "RESERVED_CDC_COLUMNS_ON_WRITE")
      }
    }
  }

  test("changes from table by name") {
    withTable("tbl") {
      createTblWithThreeVersions(tblName = Some("tbl"))

      val readDf = cdcRead(new TableName("tbl"), StartingVersion("0"), EndingVersion("1"))
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier("tbl")),
        readDf,
        spark.range(20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType))
      )
    }
  }

  test("changes from table by path") {
    withTempDir { dir =>
      createTblWithThreeVersions(path = Some(dir.getAbsolutePath))

      val readDf = cdcRead(
        new TablePath(dir.getAbsolutePath), StartingVersion("0"), EndingVersion("1"))
      checkCDCAnswer(
        DeltaLog.forTable(spark, dir.getAbsolutePath),
        readDf,
        spark.range(20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType))
      )
    }
  }

  test("changes - start and end are timestamps") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      // modify timestamps
      // version 0
      val currentTime = System.currentTimeMillis() - 5.days.toMillis
      modifyCommitTimestamp(deltaLog, 0, currentTime + 0)
      val tsV0 = dateFormat.format(new Date(currentTime))

      // version 1
      modifyCommitTimestamp(deltaLog, 1, currentTime + 1000)
      val tsAfterV1 = dateFormat.format(new Date(currentTime + 2000))

      modifyCommitTimestamp(deltaLog, 2, currentTime + 3000)

      val readDf = cdcRead(
        new TableName(tableName), StartingTimestamp(tsV0), EndingTimestamp(tsAfterV1))
      // Answer should include version 0 and version 1, but not version 2.
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier(tableName)),
        readDf,
        spark.range(20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("changes - only start is a timestamp") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      val currentTime = System.currentTimeMillis() - 5.days.toMillis
      modifyCommitTimestamp(deltaLog, 0, currentTime + 0)
      modifyCommitTimestamp(deltaLog, 1, currentTime + 10000)
      modifyCommitTimestamp(deltaLog, 2, currentTime + 20000)

      val ts0 = dateFormat.format(new Date(currentTime + 2000))
      val readDf = cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingVersion("1"))
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier(tableName)),
        readDf,
        spark.range(10, 20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("changes - only start is a timestamp - inclusive behavior") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      val currentTime = System.currentTimeMillis() - 5.days.toMillis
      modifyCommitTimestamp(deltaLog, 0, currentTime + 0)
      modifyCommitTimestamp(deltaLog, 1, currentTime + 1000)
      modifyCommitTimestamp(deltaLog, 2, currentTime + 2000)

      val ts0 = dateFormat.format(new Date(currentTime + 0))
      val readDf = cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingVersion("1"))
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier(tableName)),
        readDf,
        spark.range(20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("version from timestamp - before the first version") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      modifyCommitTimestamp(deltaLog, 0, 4000)
      modifyCommitTimestamp(deltaLog, 1, 8000)
      modifyCommitTimestamp(deltaLog, 2, 12000)

      val ts0 = dateFormat.format(new Date(1000))
      val ts1 = dateFormat.format(new Date(3000))
      val error = intercept[AnalysisException] {
        cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingTimestamp(ts1)).collect()
      }
      assert(error.getMessage.contains("before the earliest version"))
    }
  }

  test("version from timestamp - between two valid versions") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      modifyCommitTimestamp(deltaLog, 0, 0)
      modifyCommitTimestamp(deltaLog, 1, 4000)
      modifyCommitTimestamp(deltaLog, 2, 8000)

      val ts0 = dateFormat.format(new Date(1000))
      val ts1 = dateFormat.format(new Date(3000))
      val readDf = cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingTimestamp(ts1))
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier(tableName)),
        readDf,
        spark.range(0)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("version from timestamp - one version in between") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      val currentTime = System.currentTimeMillis() - 5.days.toMillis
      modifyCommitTimestamp(deltaLog, 0, currentTime + 0)
      modifyCommitTimestamp(deltaLog, 1, currentTime + 4000)
      modifyCommitTimestamp(deltaLog, 2, currentTime + 8000)

      val ts0 = dateFormat.format(new Date(currentTime + 3000))
      val ts1 = dateFormat.format(new Date(currentTime + 5000))
      val readDf = cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingTimestamp(ts1))
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier(tableName)),
        readDf,
        spark.range(10, 20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("version from timestamp - end before start") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      modifyCommitTimestamp(deltaLog, 0, 0)
      modifyCommitTimestamp(deltaLog, 1, 4000)
      modifyCommitTimestamp(deltaLog, 2, 8000)

      val ts0 = dateFormat.format(new Date(3000))
      val ts1 = dateFormat.format(new Date(1000))
      val error = intercept[DeltaIllegalArgumentException] {
        cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingTimestamp(ts1))
          .collect()
      }
      checkError(
        exception = error,
        condition = "DELTA_INVALID_CDC_RANGE",
        parameters = Map("start" -> "1", "end" -> "0"))
    }
  }

  test("version from timestamp - end before start with one version in between") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      modifyCommitTimestamp(deltaLog, 0, 0)
      modifyCommitTimestamp(deltaLog, 1, 4000)
      modifyCommitTimestamp(deltaLog, 2, 8000)

      val ts0 = dateFormat.format(new Date(5000))
      val ts1 = dateFormat.format(new Date(3000))
      val error = intercept[DeltaIllegalArgumentException] {
        cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingTimestamp(ts1))
          .collect()
      }
      checkError(
        exception = error,
        condition = "DELTA_INVALID_CDC_RANGE",
        parameters = Map("start" -> "2", "end" -> "0"))
    }
  }

  test("start version and end version are the same") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))

      val readDf = cdcRead(
        new TableName(tblName), StartingVersion("0"), EndingVersion("0"))
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier("tbl")),
        readDf,
        spark.range(10)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  for (readWithVersionNumber <- BOOLEAN_DOMAIN)
  test(
    s"CDC read respects timezone and DST - readWithVersionNumber=$readWithVersionNumber") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))

      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tblName))
      val largeRetentionHours = 2 * System.currentTimeMillis().millis.toHours
      // Set the deletedFileRetentionDuration and logRetentionDuration to a large value so that
      // older versions can be accessed
      spark.sql(s"ALTER TABLE $tblName SET TBLPROPERTIES" +
        s" ('delta.deletedFileRetentionDuration' = 'interval $largeRetentionHours HOURS'," +
        s"'delta.logRetentionDuration' = 'interval $largeRetentionHours HOURS')")


      // Set commit time during Daylight savings time change.
      val restoreDate = "2022-11-06 01:42:44"
      val timestamp = dateFormat.parse(s"$restoreDate -0800").getTime
      modifyCommitTimestamp(deltaLog, 0, timestamp)

      // Verify DST is respected.
      val e = intercept[Exception] {
        cdcRead(new TableName(tblName),
          StartingTimestamp(s"$restoreDate -0700"),
          EndingTimestamp(s"$restoreDate -0700"))
      }
      assert(e.getMessage.contains("is before the earliest version available"))

      val readDf = if (readWithVersionNumber) {
        cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("0"))
      } else {
        cdcRead(
          new TableName(tblName),
          StartingTimestamp(s"$restoreDate -0800"),
          EndingTimestamp(s"$restoreDate -0800"))
      }

      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier(tblName)),
        readDf,
        spark.range(10)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("CDC read's commit timestamps are correct under different timezones") {
    val tblName = "tbl"
    withTable(tblName) {
      spark.sql(s"CREATE OR REPLACE TABLE $tblName(id INT, name STRING, age INT) " +
        s"USING DELTA TBLPROPERTIES (delta.enableChangeDataFeed = true)")
      spark.sql(s"INSERT INTO $tblName(id, name, age) VALUES (1,'abc',20)")
      spark.sql(s"INSERT INTO $tblName(id, name, age) VALUES (2,'def',21)")
      spark.sql(s"UPDATE $tblName SET age = 19 WHERE id = 1")
      spark.sql(s"INSERT INTO $tblName(id, name, age) VALUES (3,'ghi',15)")
      spark.sql(s"DELETE FROM $tblName WHERE id = 3")

      // unix_timestamp() on a Timestamp column returns the UNIX timestamp of the specified
      // time under the given SESSION_LOCAL_TIMEZONE, while collect() on a timestamp column
      // always returns the Timestamp in UTC.
      // By using unix_timestamp() on the commit timestamp column, we can accurately determine
      // whether or not the timestamp under different timezones represent the same point in time.
      val startingVersion = StartingVersion("0")
      val endingVersion = EndingVersion("10")
      spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "America/Chicago")
      val readDfChicago = cdcRead(new TableName(tblName), startingVersion, endingVersion)
        .orderBy(CDC_COMMIT_VERSION, CDC_TYPE_COLUMN_NAME)
        .select(col(CDC_COMMIT_VERSION), col(CDC_TYPE_COLUMN_NAME),
          unix_timestamp(col(CDC_COMMIT_TIMESTAMP)))
      val readDfChicagoRows = readDfChicago.collect()

      spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "Asia/Ho_Chi_Minh")
      val readDfHCM = cdcRead(new TableName(tblName), startingVersion, endingVersion)
        .orderBy(CDC_COMMIT_VERSION, CDC_TYPE_COLUMN_NAME)
        .select(col(CDC_COMMIT_VERSION), col(CDC_TYPE_COLUMN_NAME),
          unix_timestamp(col(CDC_COMMIT_TIMESTAMP)))
      val readDfHCMRows = readDfHCM.collect()

      spark.conf.set(SQLConf.SESSION_LOCAL_TIMEZONE.key, "UTC")
      val readDfUTC = cdcRead(new TableName(tblName), startingVersion, endingVersion)
        .orderBy(CDC_COMMIT_VERSION, CDC_TYPE_COLUMN_NAME)
        .select(col(CDC_COMMIT_VERSION), col(CDC_TYPE_COLUMN_NAME),
          unix_timestamp(col(CDC_COMMIT_TIMESTAMP)))
      val readDfUTCRows = readDfUTC.collect()

      def checkCDCTimestampEqual(firstRows: Array[Row], secondRows: Array[Row]): Boolean = {
        assert(firstRows.length === secondRows.length,
          "Number of rows from 2 DFs should be the same.")
        for ((firstRow, secondRow) <- firstRows.zip(secondRows)) {
          assert(firstRow.getLong(0) === secondRow.getLong(0),
            "Commit version should be the same for every rows.")
          assert(firstRow.getString(1) === secondRow.getString(1),
            "Change type should be the same for every rows.")
          if (firstRow.getLong(2) != secondRow.getLong(2)) {
            return false
          }
        }
        true
      }

      assert(checkCDCTimestampEqual(readDfChicagoRows, readDfHCMRows) === true)
      assert(checkCDCTimestampEqual(readDfChicagoRows, readDfUTCRows) === true)
      assert(checkCDCTimestampEqual(readDfHCMRows, readDfUTCRows) === true)
    }
  }

  test("start version is provided and no end version") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))

      val readDf = cdcRead(
        new TableName(tblName), StartingVersion("0"), Unbounded)
      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier("tbl")),
        readDf,
        spark.range(30)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
    }
  }

  test("end timestamp < start timestamp") {
    withTempTable(createTable = false) { tableName =>
      createTblWithThreeVersions(tblName = Some(tableName))
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

      modifyCommitTimestamp(deltaLog, 0, 0)
      modifyCommitTimestamp(deltaLog, 1, 1000)
      modifyCommitTimestamp(deltaLog, 2, 2000)

      val ts0 = dateFormat.format(new Date(2000))
      val ts1 = dateFormat.format(new Date(1))
      val e = intercept[IllegalArgumentException] {
        cdcRead(new TableName(tableName), StartingTimestamp(ts0), EndingTimestamp(ts1))
      }
      assert(e.getMessage.contains("End cannot be before start"))
    }
  }

  test("end version < start version") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))
      val e = intercept[IllegalArgumentException] {
        cdcRead(new TableName(tblName), StartingVersion("1"), EndingVersion("0"))
      }
      assert(e.getMessage.contains("End cannot be before start"))
    }
  }

  test("cdc result dataframe can be transformed further") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))

      val cdcResult = cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("1"))
      val transformedDf = cdcResult
        .drop(CDC_COMMIT_TIMESTAMP)
        .withColumn("col3", lit(0))
        .withColumn("still_there", col("_change_type"))

      checkAnswer(
        transformedDf,
        spark.range(20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType))
          .withColumn("col3", lit(0))
          .withColumn("still_there", col("_change_type"))
      )
    }
  }

  test("multiple references on same table") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))

      val cdcResult0_1 = cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("1"))
      val cdcResult0_2 = cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("2"))

      val diff = cdcResult0_2.except(cdcResult0_1)

      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier("tbl")),
        diff,
        spark.range(20, 30)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", (col("id") / 10).cast(LongType))
      )
    }
  }

  test("filtering cdc metadata columns") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))
      val deltaTable = io.delta.tables.DeltaTable.forName("tbl")
      deltaTable.delete("id > 20")

      val cdcResult = cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("3"))

      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier("tbl")),
        cdcResult.filter("_change_type != 'insert'"),
        spark.range(21, 30)
          .withColumn("_change_type", lit("delete"))
          .withColumn("_commit_version", lit(3))
      )

      checkCDCAnswer(
        DeltaLog.forTable(spark, TableIdentifier("tbl")),
        cdcResult.filter("_commit_version = 1"),
        spark.range(10, 20)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", lit(1))
      )
    }
  }

  test("aggregating non-numeric cdc data columns") {
    withTempTable(createTable = false) { tableName =>
      spark.range(10).selectExpr("id", "'text' as text")
          .write.format("delta").saveAsTable(tableName)
      val deltaTable = io.delta.tables.DeltaTable.forName(tableName)
      deltaTable.delete("id > 5")

      val cdcResult = cdcRead(new TableName(tableName), StartingVersion("0"), EndingVersion("3"))

      checkAnswer(
        cdcResult.selectExpr("count(distinct text)"),
        Row(1)
      )

      checkAnswer(
        cdcResult.selectExpr("first(text)"),
        Row("text")
      )
    }
  }

  test("ending version not specified resolves to latest at execution time") {
    withTempTable(createTable = false) { tableName =>
      spark.range(5).selectExpr("id", "'text' as text")
        .write.format("delta").saveAsTable(tableName)
      val cdcResult = cdcRead(new TableName(tableName), StartingVersion("0"), Unbounded)

      checkAnswer(
        cdcResult.selectExpr("id", "_change_type", "_commit_version"),
        Row(0, "insert", 0) :: Row(1, "insert", 0) :: Row(2, "insert", 0) ::
          Row(3, "insert", 0):: Row(4, "insert", 0) :: Nil
      )

      // The next scan of `cdcResult` should include this delete even though the DF was defined
      // before it.
      val deltaTable = io.delta.tables.DeltaTable.forName(tableName)
      deltaTable.delete("id > 2")

      checkAnswer(
        cdcResult.selectExpr("id", "_change_type", "_commit_version"),
        Row(0, "insert", 0) :: Row(1, "insert", 0) :: Row(2, "insert", 0) ::
          Row(3, "insert", 0):: Row(4, "insert", 0) ::
          Row(3, "delete", 1):: Row(4, "delete", 1) :: Nil
      )
    }
  }

  test("table schema changed after dataframe with ending specified") {
    withTempTable(createTable = false) { tableName =>
      spark.range(5).selectExpr("id", "'text' as text")
        .write.format("delta").saveAsTable(tableName)
      val cdcResult = cdcRead(new TableName(tableName), StartingVersion("0"), EndingVersion("1"))
      sql(s"ALTER TABLE $tableName ADD COLUMN (newCol INT)")

      checkAnswer(
        cdcResult.selectExpr("id", "_change_type", "_commit_version"),
        Row(0, "insert", 0) :: Row(1, "insert", 0) :: Row(2, "insert", 0) ::
          Row(3, "insert", 0) :: Row(4, "insert", 0) :: Nil
      )
    }
  }

  test("table schema changed after dataframe with ending not specified") {
    withTempTable(createTable = false) { tableName =>
      spark.range(5).selectExpr("id", "'text' as text")
        .write.format("delta").saveAsTable(tableName)
      val cdcResult = cdcRead(new TableName(tableName), StartingVersion("0"), Unbounded)
      sql(s"ALTER TABLE $tableName ADD COLUMN (newCol STRING)")
      sql(s"INSERT INTO $tableName VALUES (5, 'text', 'newColVal')")

      // Just ignoring the new column is pretty weird, but it's what we do for non-CDC dataframes,
      // so we preserve the behavior rather than adding a special case.
      checkAnswer(
        cdcResult.selectExpr("id", "_change_type", "_commit_version"),
        Row(0, "insert", 0) :: Row(1, "insert", 0) :: Row(2, "insert", 0) ::
          Row(3, "insert", 0) :: Row(4, "insert", 0) :: Row(5, "insert", 2) :: Nil
      )
    }
  }

  test("An error should be thrown when CDC is not enabled") {
    val tblName = "tbl"
    withTable(tblName) {
      withSQLConf(DeltaConfigs.CHANGE_DATA_FEED.defaultTablePropertyKey -> "false") {
        // create version with cdc disabled - v0
        spark.range(10).write.format("delta").saveAsTable(tblName)
      }
      val deltaTable = io.delta.tables.DeltaTable.forName(tblName)
      // v1
      deltaTable.delete("id > 8")

      // v2
      sql(s"ALTER TABLE ${tblName} SET TBLPROPERTIES " +
        s"(${DeltaConfigs.CHANGE_DATA_FEED.key}=true)")

      // v3
      spark.range(10, 20).write.format("delta").mode("append").saveAsTable(tblName)

      // v4
      deltaTable.delete("id > 18")

      // v5
      sql(s"ALTER TABLE ${tblName} SET TBLPROPERTIES " +
        s"(${DeltaConfigs.CHANGE_DATA_FEED.key}=false)")

      var e = intercept[AnalysisException] {
        cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("4")).collect()
      }
      assert(e.getMessage === DeltaErrors.changeDataNotRecordedException(0, 0, 4).getMessage)

      val cdcDf = cdcRead(new TableName(tblName), StartingVersion("2"), EndingVersion("4"))
      assert(cdcDf.count() == 11) // 10 rows inserted, 1 row deleted

      // Check that we correctly detect CDC is disabled and fail the query for multiple types of
      // ranges:
      //  * disabled at the end but not start - (2, 5)
      //  * disabled at the start but not end - (1, 4)
      //  * disabled at both start and end (even though enabled in the middle) - (1, 5)
      for ((start, end, firstDisabledVersion) <- Seq((2, 5, 5), (1, 4, 1), (1, 5, 1))) {
        e = intercept[AnalysisException] {
          cdcRead(
            new TableName(tblName),
            StartingVersion(start.toString), EndingVersion(end.toString)).collect()
        }
        assert(e.getMessage === DeltaErrors.changeDataNotRecordedException(
          firstDisabledVersion, start, end).getMessage)
      }
    }
  }

  test("changes - start timestamp exceeding latest commit timestamp") {
    withTempTable(createTable = false) { tableName =>
      withSQLConf(DeltaSQLConf.DELTA_CDF_ALLOW_OUT_OF_RANGE_TIMESTAMP.key -> "true") {
        createTblWithThreeVersions(tblName = Some(tableName))
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

        // modify timestamps
        // version 0
        modifyCommitTimestamp(deltaLog, 0, 0)

        // version 1
        modifyCommitTimestamp(deltaLog, 1, 1000)

        // version 2
        modifyCommitTimestamp(deltaLog, 2, 2000)
        val tsStart = dateFormat.format(new Date(3000))
        val tsEnd = dateFormat.format(new Date(4000))

        val readDf = cdcRead(
          new TableName(tableName), StartingTimestamp(tsStart), EndingTimestamp(tsEnd))
        checkCDCAnswer(
          DeltaLog.forTable(spark, TableIdentifier(tableName)),
          readDf,
          sqlContext.emptyDataFrame)
      }
    }
  }

  test("changes - end timestamp exceeding latest commit timestamp") {
    withTempTable(createTable = false) { tableName =>
      withSQLConf(DeltaSQLConf.DELTA_CDF_ALLOW_OUT_OF_RANGE_TIMESTAMP.key -> "true") {
        createTblWithThreeVersions(tblName = Some(tableName))
        val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))

        val currentTime = System.currentTimeMillis() - 5.days.toMillis
        // modify timestamps
        // version 0
        modifyCommitTimestamp(deltaLog, 0, currentTime + 0)

        // version 1
        modifyCommitTimestamp(deltaLog, 1, currentTime + 1000)

        // version 2
        modifyCommitTimestamp(deltaLog, 2, currentTime + 2000)

        val tsStart = dateFormat.format(new Date(currentTime + 0))
        val tsEnd = dateFormat.format(new Date(currentTime + 4000))

        val readDf = cdcRead(
          new TableName(tableName), StartingTimestamp(tsStart), EndingTimestamp(tsEnd))
        checkCDCAnswer(
          DeltaLog.forTable(spark, TableIdentifier(tableName)),
          readDf,
          spark.range(30)
            .withColumn("_change_type", lit("insert"))
            .withColumn("_commit_version", (col("id") / 10).cast(LongType)))
      }
    }
  }

  test("batch write: append, dynamic partition overwrite + CDF") {
    withSQLConf(
      DeltaConfigs.CHANGE_DATA_FEED.defaultTablePropertyKey -> "true",
      DeltaSQLConf.DYNAMIC_PARTITION_OVERWRITE_ENABLED.key -> "true") {
      withTempTable(createTable = false) { tableName =>
        def data: DataFrame = spark.read.format("delta").table(tableName)

        Seq(("a", "x"), ("b", "y"), ("c", "x")).toDF("value", "part")
          .write
          .format("delta")
          .partitionBy("part")
          .mode("append")
          .saveAsTable(tableName)
        checkAnswer(
          cdcRead(new TableName(tableName), StartingVersion("0"), EndingVersion("0"))
            .drop(CDC_COMMIT_TIMESTAMP),
          Row("a", "x", "insert", 0) :: Row("b", "y", "insert", 0) ::
            Row("c", "x", "insert", 0) :: Nil
        )

        // ovewrite nothing
        Seq(("d", "z")).toDF("value", "part")
          .write
          .format("delta")
          .partitionBy("part")
          .mode("overwrite")
          .option(DeltaOptions.PARTITION_OVERWRITE_MODE_OPTION, "dynamic")
          .saveAsTable(tableName)
        checkDatasetUnorderly(data.select("value", "part").as[(String, String)],
          ("a", "x"), ("b", "y"), ("c", "x"), ("d", "z"))
        checkAnswer(
          cdcRead(new TableName(tableName), StartingVersion("1"), EndingVersion("1"))
            .drop(CDC_COMMIT_TIMESTAMP),
          Row("d", "z", "insert", 1) :: Nil
        )

        // overwrite partition `part`="x"
        Seq(("a", "x"), ("e", "x")).toDF("value", "part")
          .write
          .format("delta")
          .partitionBy("part")
          .mode("overwrite")
          .option(DeltaOptions.PARTITION_OVERWRITE_MODE_OPTION, "dynamic")
          .saveAsTable(tableName)
        checkDatasetUnorderly(data.select("value", "part").as[(String, String)],
          ("a", "x"), ("b", "y"), ("d", "z"), ("e", "x"))
        checkAnswer(
          cdcRead(new TableName(tableName), StartingVersion("2"), EndingVersion("2"))
            .drop(CDC_COMMIT_TIMESTAMP),
          Row("a", "x", "delete", 2) :: Row("c", "x", "delete", 2) ::
            Row("a", "x", "insert", 2) :: Row("e", "x", "insert", 2) :: Nil
        )
      }
    }
  }

  for (java8ApiEnabled <- BOOLEAN_DOMAIN)
  test(s"CDF preserves proleptic Gregorian dates and historical timestamps " +
    s"(java8API = $java8ApiEnabled)") {
    DeltaTestUtils.withTimeZone("America/Los_Angeles") {
      withSQLConf(
        SQLConf.DATETIME_JAVA8API_ENABLED.key -> java8ApiEnabled.toString,
        SQLConf.SESSION_LOCAL_TIMEZONE.key -> "America/Los_Angeles") {
        val tblName = "cdf_date_ts_rebase"
        withTable(tblName) {
          spark.sql(
            s"""
               |CREATE TABLE $tblName (
               |  id INT,
               |  d DATE,
               |  ts TIMESTAMP,
               |  nested STRUCT<d: DATE, ts: TIMESTAMP>,
               |  part_d DATE
               |) USING DELTA
               |PARTITIONED BY (part_d)
               |TBLPROPERTIES (delta.enableChangeDataFeed = true)
               |""".stripMargin)

          // Version 0 has no data changes (exercises emptyCDFRelation).
          assert(
            cdcRead(new TableName(tblName), StartingVersion("0"), EndingVersion("0")).count() ===
              0L)

          // Version 1 (AddFile insert): 1582-10-10 is in the Oct 5-14 Julian cutover gap, and
          // 1883-11-18 12:00:00-07:52:58 is at the America/Los_Angeles LMT -> PST boundary.
          spark.sql(
            s"""
               |INSERT INTO $tblName VALUES (
               |  1,
               |  DATE'1582-10-10',
               |  TIMESTAMP'1883-11-18 12:00:00-07:52:58',
               |  named_struct(
               |    'd', DATE'1582-10-10',
               |    'ts', TIMESTAMP'1883-11-18 12:00:00-07:52:58'),
               |  DATE'1582-10-10'
               |)
               |""".stripMargin)
          val tableRow = spark.sql(
            s"SELECT CAST(d AS STRING), unix_micros(ts), CAST(part_d AS STRING) FROM $tblName"
          ).head()
          assert(tableRow === Row("1582-10-10", -2717640422000000L, "1582-10-10"))

          // Version 2 (update preimage/postimage) and version 3 (delete).
          spark.sql(s"UPDATE $tblName SET id = 2 WHERE id = 1")
          spark.sql(s"DELETE FROM $tblName WHERE id = 2")

          val (preimageType, postimageType) =
            if (this.isInstanceOf[ChangelogV2CdcReadMixin]) ("delete", "insert")
            else ("update_preimage", "update_postimage")
          val expected = Seq(
            Row(1, "insert", 1L, tableRow.getString(0), tableRow.getLong(1),
              tableRow.getString(0), tableRow.getLong(1), tableRow.getString(2)),
            Row(1, preimageType, 2L, tableRow.getString(0), tableRow.getLong(1),
              tableRow.getString(0), tableRow.getLong(1), tableRow.getString(2)),
            Row(2, postimageType, 2L, tableRow.getString(0), tableRow.getLong(1),
              tableRow.getString(0), tableRow.getLong(1), tableRow.getString(2)),
            Row(2, "delete", 3L, tableRow.getString(0), tableRow.getLong(1),
              tableRow.getString(0), tableRow.getLong(1), tableRow.getString(2)))

          val tablePath = DeltaLog.forTable(spark, TableIdentifier(tblName)).dataPath.toString
          Seq(new TableName(tblName), new TablePath(tablePath)).foreach { tblId =>
            val cdfDf = cdcRead(tblId, StartingVersion("0"), EndingVersion("3"))
            checkAnswer(
              cdfDf.selectExpr(
                "id",
                CDC_TYPE_COLUMN_NAME,
                CDC_COMMIT_VERSION,
                "CAST(d AS STRING)",
                "unix_micros(ts)",
                "CAST(nested.d AS STRING)",
                "unix_micros(nested.ts)",
                "CAST(part_d AS STRING)"),
              expected)

            assert(cdfDf.count() === 4L)
            // Disable Spark Parquet V1 filter pushdown (which converts filter literals via
            // CatalystTypeConverters) so this verifies CatalystScan filter pushdown.
            withSQLConf(SQLConf.PARQUET_FILTER_PUSHDOWN_ENABLED.key -> "false") {
              val filteredCdf = cdfDf.filter(
                "d = DATE'1582-10-10' AND part_d = DATE'1582-10-10' AND " +
                  "ts = TIMESTAMP'1883-11-18 12:00:00-07:52:58'")
              assert(filteredCdf.count() === 4L)
            }
          }
        }
      }
    }
  }
}

trait CDFNondeterministicFilterTests extends QueryTest with DeltaSQLTestUtils with CDCTestMixin {

  private val cdfFilterTestNumRows: Int = 1000

  private def withCDFForFilterTest(f: DataFrame => Unit): Unit = {
    val tableName = "cdf_filter_test"
    withTable(tableName) {
      spark.range(cdfFilterTestNumRows / 2).coalesce(1)
        .write.format("delta").saveAsTable(tableName)
      spark.range(cdfFilterTestNumRows / 2, cdfFilterTestNumRows).coalesce(1)
        .write.format("delta").mode("append").saveAsTable(tableName)
      f(readCDF(spark, tableName, startVersion = 0L, endVersion = 1L))
    }
  }

  for ((caseName, keepRow, expectedRowCount) <- Seq[(String, Long => Boolean, Int)](
      ("all rows", _ => true, cdfFilterTestNumRows),
      ("no rows", _ => false, 0),
      ("even ids", id => id % 2 == 0, cdfFilterTestNumRows / 2))) {
    test(s"CDF evaluates a nondeterministic predicate once - $caseName") {
      withCDFForFilterTest { cdf =>
        val calls = spark.sparkContext.longAccumulator("cdfPredicateCalls")
        val predicate =
          udf((id: Long) => {
            calls.add(1L)
            keepRow(id)
          }).asNondeterministic()

        // checkAnswer executes additional actions, so collect once before checking the calls.
        // Leave id out of the output to check it is retained for the residual predicate.
        val rows = cdf.filter(predicate(col("id"))).select("_change_type").collect().toSeq
        assert(rows === Seq.fill(expectedRowCount)(Row("insert")))
        assert(calls.value === cdfFilterTestNumRows.toLong)
      }
    }
  }

  test("CDF preserves legacy predicate evaluation when the fix is disabled") {
    withSQLConf(
      DeltaSQLConf.DELTA_CDF_SKIP_NONDETERMINISTIC_FILTER_PUSHDOWN.key -> "false",
      DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED.key -> "true") {
      withCDFForFilterTest { cdf =>
        val calls = spark.sparkContext.longAccumulator("cdfPredicateCalls")
        val predicate =
          udf((_: Long) => {
            calls.add(1L)
            true
          }).asNondeterministic()
        val rows = cdf.filter(predicate(col("id"))).select("id").collect().toSeq

        assert(rows.sortBy(_.getLong(0)) ===
          (0L until cdfFilterTestNumRows.toLong).map(id => Row(id)))
        assert(calls.value === cdfFilterTestNumRows.toLong * 2)
      }
    }
  }

  test("CDF combines deterministic filters with a nondeterministic predicate") {
    withCDFForFilterTest { cdf =>
      val calls = spark.sparkContext.longAccumulator("cdfPredicateCalls")
      val predicate =
        udf((_: Long) => {
          calls.add(1L)
          true
        }).asNondeterministic()
      val rows = cdf.filter(
        col("id") < lit(250L) && col("_commit_version") === lit(0L) && predicate(col("id")))
        .select("id", "_change_type", "_commit_version").collect().toSeq

      assert(rows.sortBy(_.getLong(0)) === (0L until 250L).map(id => Row(id, "insert", 0L)))
      assert(calls.value === 250L)
    }
  }

  for (useDisjunction <- Seq(false, true)) {
    test(s"CDF applies a random filter once - disjunction=$useDisjunction") {
      withCDFForFilterTest { cdf =>
        val sample = rand(42L) < lit(0.5)
        val predicate = if (useDisjunction) col("id") < lit(0L) || sample else sample
        val rows = cdf.filter(predicate).select("id").collect().toSeq
        assert(rows.size > 400 && rows.size < 600,
          s"Expected a 50% sample of $cdfFilterTestNumRows rows, got ${rows.size}")
      }
    }
  }
}

class DeltaCDCScalaSuite extends DeltaCDCSuiteBase {

  /** Single method to do all kinds of CDC reads */
  def cdcRead(
      tblId: TblId,
      start: Boundary,
      end: Boundary,
      schemaMode: Option[DeltaBatchCDFSchemaMode] = Some(BatchCDFSchemaLegacy),
      readerOptions: Map[String, String] = Map.empty): DataFrame = {

    // Set the batch CDF schema mode using SQL conf if we specified it
    if (schemaMode.isDefined) {
      var result: DataFrame = null
      withSQLConf(DeltaSQLConf.DELTA_CDF_DEFAULT_SCHEMA_MODE_FOR_COLUMN_MAPPING_TABLE.key ->
        schemaMode.get.name) {
        result = cdcRead(tblId, start, end, None, readerOptions)
      }
      return result
    }

    val startPrefix: (String, String) = start match {
      case startingVersion: StartingVersion =>
        ("startingVersion", startingVersion.value)

      case startingTimestamp: StartingTimestamp =>
        ("startingTimestamp", startingTimestamp.value)

      case Unbounded =>
        ("", "")
    }
    val endPrefix: (String, String) = end match {
      case endingVersion: EndingVersion =>
        ("endingVersion", endingVersion.value)

      case endingTimestamp: EndingTimestamp =>
        ("endingTimestamp", endingTimestamp.value)

      case Unbounded =>
        ("", "")
    }

    var dfr = spark.read.format("delta")
      .option(DeltaOptions.CDC_READ_OPTION, "true")
      .option(startPrefix._1, startPrefix._2)
      .option(endPrefix._1, endPrefix._2)

    readerOptions.foreach { case (k, v) =>
      dfr = dfr.option(k, v)
    }

    tblId match {
      case path: TablePath =>
        dfr.load(path.id)

      case tblName: TableName =>
        dfr.table(tblName.id)

      case _ =>
        throw new IllegalArgumentException("No table name or path provided")
    }
  }

  private def testNullRangeBoundary(start: Boundary, end: Boundary): Unit = {
    test(s"range boundary cannot be null - start=$start end=$end") {
      val tblName = "tbl"
      withTable(tblName) {
        createTblWithThreeVersions(tblName = Some(tblName))

        val expectedError = (start, end) match {
          case (StartingVersion(null), _) => "DELTA_VERSION_INVALID"
          case (StartingTimestamp(null), _) => "DELTA_TIMESTAMP_INVALID"
          case (_, EndingVersion(null)) => "DELTA_VERSION_INVALID"
          case (_, EndingTimestamp(null)) => "DELTA_TIMESTAMP_INVALID"
        }
        val expectedErrorParameters = expectedError match {
          case "DELTA_VERSION_INVALID" => Map("version" -> "null")
          case "DELTA_TIMESTAMP_INVALID" => Map("expr" -> "NULL")
        }

        checkError(
          intercept[DeltaAnalysisException] {
            cdcRead(new TableName(tblName), start, end)
          },
          expectedError,
          parameters = expectedErrorParameters)
      }
    }
  }

  for {
    start <- Seq(StartingVersion("0"), StartingTimestamp(dateFormat.format(new Date(1))))
    end <- Seq(EndingVersion(null), EndingTimestamp(null))
  } {
    testNullRangeBoundary(start, end)
  }

  for {
    start <- Seq(StartingVersion(null), StartingTimestamp(null))
    end <- Seq(
      Unbounded,
      EndingVersion(null),
      EndingTimestamp(null),
      EndingVersion("0"),
      EndingTimestamp(dateFormat.format(new Date(1))))
  } {
    testNullRangeBoundary(start, end)
  }

  test("filters should be pushed down") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))
      val plans = DeltaTestUtils.withAllPlansCaptured(spark) {
        val res = spark.read.format("delta")
          .option(DeltaOptions.CDC_READ_OPTION, "true")
          .option("startingVersion", 0)
          .option("endingVersion", 1)
          .table(tblName)
          .select("id", "_change_type")
          .where(col("id") < lit(5))
        assert(res.columns === Seq("id", "_change_type"))
        checkAnswer(
          res,
          spark.range(5)
            .withColumn("_change_type", lit("insert")))
      }
      assert(plans.map(_.executedPlan).toString
        .contains("PushedFilters: [*IsNotNull(id), *LessThan(id,5)]"))
    }
  }

  test("start version or timestamp is not provided") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))

      val e = intercept[AnalysisException] {
        spark.read.format("delta")
          .option(DeltaOptions.CDC_READ_OPTION, "true")
          .option("endingVersion", 1)
          .table(tblName)
          .show()
      }
      assert(e.getMessage.contains(DeltaErrors.noStartVersionForCDC().getMessage))
    }
  }

  test("Not having readChangeFeed will not output cdc columns") {
    val tblName = "tbl2"
    withTable(tblName) {
      spark.range(0, 10).write.format("delta").saveAsTable(tblName)
      checkAnswer(spark.read.format("delta").table(tblName), spark.range(0, 10).toDF("id"))

      checkAnswer(
        spark.read.format("delta")
          .option("startingVersion", "0")
          .option("endingVersion", "0")
          .table(tblName),
        spark.range(0, 10).toDF("id"))
    }
  }

  test("non-monotonic timestamps") {
    withTempTable(createTable = false) { tableName =>
      var deltaLog: DeltaLog = null
      val currentTime = System.currentTimeMillis() - 5.days.toMillis
      (0 to 3).foreach { i =>
        spark.range(i * 10, (i + 1) * 10).write.format("delta").mode("append")
          .saveAsTable(tableName)
        if (i == 0) {
          deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))
        }
        val file = new File(FileNames.unsafeDeltaFile(deltaLog.logPath, i).toUri)
        file.setLastModified(currentTime + 300 - i)
      }

      checkCDCAnswer(
        deltaLog,
        cdcRead(new TableName(tableName), StartingVersion("0"), EndingVersion("3")),
        spark.range(0, 40)
          .withColumn("_change_type", lit("insert"))
          .withColumn("_commit_version", floor(col("id") / 10)))
    }
  }

  test("Repeated delete") {
    withTempTable(createTable = false) { tableName =>
      spark.range(0, 5, 1, numPartitions = 1).write.format("delta").saveAsTable(tableName)
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier(tableName))
      sql(s"DELETE FROM $tableName WHERE id = 3") // Version 1
      sql(s"DELETE FROM $tableName WHERE id = 4") // Version 2
      sql(s"DELETE FROM $tableName WHERE id IN (0, 1, 2)") // Version 3, remove the whole file

      val allChanges: Map[Int, Seq[Row]] = Map(
        1 -> (Row(3, "delete", 1) :: Nil),
        2 -> (Row(4, "delete", 2) :: Nil),
        3 -> (Row(0, "delete", 3) :: Row(1, "delete", 3) :: Row(2, "delete", 3) :: Nil)
      )

      for(start <- 1 to 3; end <- start to 3) {
        checkCDCAnswer(
          deltaLog,
          cdcRead(
            new TableName(tableName), StartingVersion(start.toString), EndingVersion(end.toString)),
         (start to end).flatMap(v => allChanges(v)))
      }
    }
  }

  test("reader should accept case insensitive option") {
    val tblName = "tbl"
    withTable(tblName) {
      createTblWithThreeVersions(tblName = Some(tblName))
      val res = spark.read.format("delta")
        .option("ReadChangeFEED", "tRuE")
        .option("STARTINGVERSION", 0)
        .option("endingVersion", 1)
        .table(tblName)
        .select("id", "_change_type")
      assert(res.columns === Seq("id", "_change_type"))
      checkAnswer(
        res,
        spark.range(20).withColumn("_change_type", lit("insert")))

      val resLegacy = spark.read.format("delta")
        .option("READCHANGEDATA", "TruE")
        .option("startingversion", 0)
        .option("ENDINGVERSION", 1)
        .table(tblName)
        .select("id", "_change_type")
      assert(resLegacy.columns === Seq("id", "_change_type"))
      checkAnswer(
        resLegacy,
        spark.range(20).withColumn("_change_type", lit("insert")))
    }
  }

}

class DeltaCDCScalaWithDeletionVectorsSuite extends DeltaCDCScalaSuite
  with DeletionVectorsTestUtils {
  override def beforeAll(): Unit = {
    super.beforeAll()
    enableDeletionVectorsForAllSupportedOperations(spark)
  }
}

class DeltaCDCScalaWithCatalogOwnedBatch1Suite extends DeltaCDCScalaSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class DeltaCDCScalaWithCatalogOwnedBatch2Suite extends DeltaCDCScalaSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class DeltaCDCScalaWithCatalogOwnedBatch100Suite extends DeltaCDCScalaSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}

/**
 * Routes [[DeltaCDCSuiteBase.cdcRead]] through the V2 changelog SQL surface
 * (`<table> CHANGES FROM ...` -> TableCatalog.loadChangelog -> DeltaV2ChangelogScan /
 * DeltaV2ChangelogBatch), so the existing DeltaCDCScalaSuite / DeltaCDCSQLSuite test bodies
 * validate the V2 changelog read path. Sister of [[ChangelogV2CDCUtilMixin]], which does the same
 * for the computeCDC() entry point used by the generated Merge/Delete/Update CDC suites.
 *
 * STRICT mode is scoped to the read only. Path-based reads register the path as a named
 * (unmanaged) table so resolution goes through the configured V2 spark_catalog (returns a
 * DeltaV2Table); a bare `delta.`path`` would resolve to a V1 DeltaTableV2 and be rejected by
 * ChangelogSupport.
 */
trait ChangelogV2CdcReadMixin extends DeltaCDCSuiteBase with ChangelogSyntaxSupportedShim {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
    .set(DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED.key, "true")
    // The V2 changelog read path requires row tracking (DELTA_CHANGELOG_REQUIRES_ROW_TRACKING).
    .set(DeltaConfigs.ROW_TRACKING_ENABLED.defaultTablePropertyKey, "true")

  // Tests that do not apply to the V2 changelog read path:
  //  - V1-specific error semantics (they intercept V1 error codes that the V2 path does not raise)
  //  - rollback flag evaluation counts, which apply only to V1 CDF scans
  //  - mixed timestamp/version boundaries (the V2 CHANGES grammar only allows VERSION..VERSION or
  //    TIMESTAMP..TIMESTAMP)
  //  - timestamp -> version resolution, unsupported on the JVM kernel backend today:
  //    getActiveCommitAtTimestamp requires a JvmSnapshot and the drop-in SnapshotImpl is not
  //    unwrapped. TODO: re-enable the timestamp families once the kernel history SPI supports
  //    the drop-in snapshot.
  //  - open-ended reads: V1 resolves the missing end bound lazily at execution time, the V2 path
  //    resolves it eagerly at analysis time, so versions written after the DataFrame is built are
  //    not observed.
  //  - protocol assertions: the V2 path requires row tracking (see sparkConf above), which adds the
  //    rowTracking and domainMetadata table features the V1 test does not expect.
  protected def excludedV2Exact: Set[String] = Set(
    "An error should be thrown when CDC is not enabled",
    "CDF preserves legacy predicate evaluation when the fix is disabled",
    "aggregating non-numeric cdc data columns",
    "changes - end timestamp exceeding latest commit timestamp",
    "changes - only start is a timestamp",
    "changes - only start is a timestamp - inclusive behavior",
    "changes - start and end are timestamps",
    "changes - start timestamp exceeding latest commit timestamp",
    "end timestamp < start timestamp",
    "ending version not specified resolves to latest at execution time",
    "non-monotonic timestamps",
    "protocol version",
    "resolve expression for timestamp function",
    "table schema changed after dataframe with ending not specified",
    "table schema changed after dataframe with ending specified"
  )

  // Whole test families excluded by name prefix (every member is V1-specific or timestamp-based).
  protected def excludedV2Prefixes: Seq[String] = Seq(
    "range boundary cannot be null",
    "CDF timestamp format",
    "version from timestamp",
    "CDC read respects timezone and DST",
    "CDC read's commit timestamps are correct"
  )

  // Filter by name in a test() override and ignore() the matches; everything else runs. The V2
  // changelog read path uses the `SELECT ... CHANGES` clause, which only the Spark 4.2 parser
  // supports; supportsChangelogSyntax is a compile-time shim (true on spark-4.2+, false on
  // spark-4.1) so tests cancel on older versions.
  override protected def test(testName: String, testTags: org.scalatest.Tag*)(testFun: => Any)(
      implicit pos: org.scalactic.source.Position): Unit = {
    if (excludedV2Exact.contains(testName) || excludedV2Prefixes.exists(testName.startsWith)) {
      ignore(testName + " (excluded on the V2 changelog read path)", testTags: _*)(testFun)
    } else {
      super.test(testName, testTags: _*) {
        assume(supportsChangelogSyntax, "The SELECT ... CHANGES clause requires Spark 4.2 or newer")
        testFun
      }
    }
  }

  override def cdcRead(
      tblId: TblId,
      start: Boundary,
      end: Boundary,
      schemaMode: Option[DeltaBatchCDFSchemaMode] = Some(BatchCDFSchemaLegacy),
      readerOptions: Map[String, String] = Map.empty): DataFrame = {

    // Set the batch CDF schema mode using SQL conf if we specified it, mirroring the V1 overrides.
    if (schemaMode.isDefined) {
      var result: DataFrame = null
      withSQLConf(DeltaSQLConf.DELTA_CDF_DEFAULT_SCHEMA_MODE_FOR_COLUMN_MAPPING_TABLE.key ->
        schemaMode.get.name) {
        result = cdcRead(tblId, start, end, None, readerOptions)
      }
      return result
    }

    val startClause: String = start match {
      case sv: StartingVersion => s"FROM VERSION ${sv.value}"
      case st: StartingTimestamp => s"FROM TIMESTAMP '${st.value}'"
      case Unbounded =>
        // changesClause requires a starting boundary; unbounded start is streaming-only.
        throw new UnsupportedOperationException(
          "V2 changelog batch read requires a starting boundary")
    }
    val endClause: String = end match {
      case ev: EndingVersion => s"TO VERSION ${ev.value}"
      case et: EndingTimestamp => s"TO TIMESTAMP '${et.value}'"
      case Unbounded => ""
    }

    withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
      tblId match {
        case _: TableName =>
          spark.sql(s"SELECT * FROM ${tblId.id} CHANGES $startClause $endClause")
            .drop("_metadata")
        case _: TablePath =>
          val tempName = s"v2cdc_temp_${System.nanoTime()}"
          spark.sql(s"CREATE TABLE $tempName USING delta LOCATION '${tblId.id}'")
          try {
            spark.sql(s"SELECT * FROM $tempName CHANGES $startClause $endClause")
              .drop("_metadata")
          } finally {
            spark.sql(s"DROP TABLE IF EXISTS $tempName")
          }
        case _ =>
          throw new IllegalArgumentException("No table name or path provided")
      }
    }
  }
}

class DeltaCDCScalaChangelogV2Suite extends DeltaCDCScalaSuite with ChangelogV2CdcReadMixin
