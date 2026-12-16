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
package io.delta.kernel.defaults

import java.io.File
import java.math.BigDecimal
import java.sql.Date
import java.time.Instant

import scala.jdk.CollectionConverters._

import io.delta.golden.GoldenTableUtils.goldenTablePath
import io.delta.kernel.Table
import io.delta.kernel.defaults.utils.{AbstractTestUtils, TestRow, TestUtils, TestUtilsWithLegacyKernelAPIs, TestUtilsWithTableManagerAPIs}
import io.delta.kernel.exceptions.{InvalidTableException, KernelException, TableNotFoundException, UnsupportedProtocolVersionException}
import io.delta.kernel.expressions.{Column, Literal, Predicate}
import io.delta.kernel.internal.TableImpl
import io.delta.kernel.internal.fs.Path
import io.delta.kernel.internal.util.{DateTimeConstants, FileNames}
import io.delta.kernel.internal.util.InternalUtils.daysSinceEpoch
import io.delta.kernel.types.{IntegerType, LongType, StructType, VoidType}

import org.apache.spark.sql.delta.{DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.actions.AddFile

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.shaded.org.apache.commons.io.FileUtils
import org.apache.spark.sql.functions.col
import org.scalatest.funsuite.AnyFunSuite

class LegacyDeltaTableReadsSuite
    extends AbstractDeltaTableReadsSuite
    with TestUtilsWithLegacyKernelAPIs {

  // Loading a `Table` at a path and then loading a `Snapshot` is only applicable to the Legacy API.
  test("table deleted after the `Table` creation") {
    withTempDir { temp =>
      val source = new File(goldenTablePath("data-reader-primitives"))
      val target = new File(temp.getCanonicalPath)
      FileUtils.copyDirectory(source, target)

      val table = Table.forPath(defaultEngine, target.getCanonicalPath)
      // delete the table and try to get the snapshot. Expect a failure.
      FileUtils.deleteDirectory(target)
      val ex = intercept[TableNotFoundException] {
        table.getLatestSnapshot(defaultEngine)
      }
      assert(ex.getMessage.contains(
        s"Delta table at path `file:${target.getCanonicalPath}` is not found"))
    }
  }
}

class DeltaTableReadsSuite
    extends AbstractDeltaTableReadsSuite
    with TestUtilsWithTableManagerAPIs

trait AbstractDeltaTableReadsSuite extends AnyFunSuite { self: AbstractTestUtils =>

  //////////////////////////////////////////////////////////////////////////////////
  // Timestamp type tests
  //////////////////////////////////////////////////////////////////////////////////

  // Below table is written in either UTC or PDT for the golden tables
  // Kernel always interprets partition timestamp columns in UTC
  /*
  id: int  | Part (TZ agnostic): timestamp     | time : timestamp
  ------------------------------------------------------------------------
  0        | 2020-01-01 08:09:10.001           | 2020-02-01 08:09:10
  1        | 2021-10-01 08:09:20               | 1999-01-01 09:00:00
  2        | 2021-10-01 08:09:20               | 2000-01-01 09:00:00
  3        | 1969-01-01 00:00:00               | 1969-01-01 00:00:00
  4        | null                              | null
   */

  def row0: TestRow = TestRow(
    0,
    1577866150001000L, // 2020-01-01 08:09:10.001 UTC to micros since the epoch
    1580544550000000L // 2020-02-01 08:09:10 UTC to micros since the epoch
  )

  def row1: TestRow = TestRow(
    1,
    1633075760000000L, // 2021-10-01 08:09:20 UTC to micros since the epoch
    915181200000000L // 1999-01-01 09:00:00 UTC to micros since the epoch
  )

  def row2: TestRow = TestRow(
    2,
    1633075760000000L, // 2021-10-01 08:09:20 UTC to micros since the epoch
    946717200000000L // 2000-01-01 09:00:00 UTC to micros since the epoch
  )

  def row3: TestRow = TestRow(
    3,
    -31536000000000L, // 1969-01-01 00:00:00  UTC to micros since the epoch
    -31536000000000L // 1969-01-01 00:00:00 UTC to micros since the epoch
  )

  def row4: TestRow = TestRow(
    4,
    null,
    null)

  def utcTableExpectedResult: Seq[TestRow] = Seq(row0, row1, row2, row3, row4)

  def testTimestampTable(
      goldenTableName: String,
      timeZone: String,
      expectedResult: Seq[TestRow]): Unit = {
    withTimeZone(timeZone) {
      checkTable(
        path = goldenTablePath(goldenTableName),
        expectedAnswer = expectedResult)
    }
  }

  for (timestampType <- Seq("INT96", "TIMESTAMP_MICROS", "TIMESTAMP_MILLIS")) {
    for (timeZone <- Seq("UTC", "Iceland", "PST", "America/Los_Angeles")) {
      test(
        s"end-to-end usage: timestamp table parquet timestamp format $timestampType tz $timeZone") {
        testTimestampTable("kernel-timestamp-" + timestampType, timeZone, utcTableExpectedResult)
      }
    }
  }

  // PST table - all the "time" col timestamps are + 8 hours
  def pstTableExpectedResult: Seq[TestRow] = utcTableExpectedResult.map { testRow =>
    val values = testRow.toSeq
    TestRow(
      values(0),
      // Partition columns are written as the local date time without timezone information and then
      // interpreted by Kernel in UTC --> so the written partition value (& the read value) is the
      // same as the UTC table
      values(1),
      if (values(2) == null) {
        null
      } else {
        values(2).asInstanceOf[Long] + DateTimeConstants.MICROS_PER_HOUR * 8
      })
  }

  for (timeZone <- Seq("UTC", "Iceland", "PST", "America/Los_Angeles")) {
    test(s"end-to-end usage: timestamp in written in PST read in $timeZone") {
      testTimestampTable("kernel-timestamp-PST", timeZone, pstTableExpectedResult)
    }
  }

  test(s"end-to-end usage: table with partition column in ISO8601 timestamp format") {
    /*
    str: string         | ts: timestamp (partition col)
    ------------------------------------------------------------------------
    2024-01-01 10:00:00 | 2024-01-01T10:00:00.000000Z
    2024-01-02 12:30:00 | 2024-01-02T12:30:00.000000Z
     */
    def row00: TestRow = TestRow(
      "2024-01-01 10:00:00",
      1704103200000000L // 2024-01-01 10:00:00 UTC to micros since the epoch
    )

    def row11: TestRow = TestRow(
      "2024-01-02 12:30:00",
      1704198600000000L // 2024-01-02 12:30:00 UTC to micros since the epoch
    )
    def ISO8601PartitionColTableExpectedResult: Seq[TestRow] =
      Seq(row00, row11)
    checkTable(
      goldenTablePath("kernel-timestamp-partition-col-ISO8601"),
      ISO8601PartitionColTableExpectedResult)
  }

  test(s"end-to-end usage: table with partition column in ISO8601 timestamp format with " +
    s"partition pruning") {
    /*
    str: string         | ts: timestamp (partition col)
    ------------------------------------------------------------------------
    2024-01-01 10:00:00 | 2024-01-01T10:00:00.000000Z
    2024-01-02 12:30:00 | 2024-01-02T12:30:00.000000Z
     */
    def row00: TestRow = TestRow(
      "2024-01-01 10:00:00",
      1704103200000000L // 2024-01-01 10:00:00 UTC to micros since the epoch
    )
    val filter = new Predicate("=", new Column("ts"), Literal.ofTimestamp(1704103200000000L))
    def ISO8601PartitionColTableExpectedResult: Seq[TestRow] =
      Seq(row00)
    checkTable(
      goldenTablePath("kernel-timestamp-partition-col-ISO8601"),
      ISO8601PartitionColTableExpectedResult,
      filter = filter)
  }

  test(s"end-to-end usage: spark-created table with partition column in ISO8601 timestamp " +
    s"format with microsecond precision and partition pruning") {
    // Set timezone to UTC so timestamps are interpreted consistently
    withTimeZone("UTC") {
      withTempDir { tempDir =>
        val tablePath = tempDir.getCanonicalPath

        // Create table with Spark - timestamp partition with microsecond precision
        // Using spark.databricks.delta.write.utcTimestampPartitionValues=true
        /*
        str: string         | ts: timestamp (partition col)
        ------------------------------------------------------------------------
        2024-01-01 10:00:00.123456 | 2024-01-01T10:00:00.123456Z
        2024-01-02 12:30:00.654321 | 2024-01-02T12:30:00.654321Z
         */
        withSQLConf("spark.databricks.delta.write.utcTimestampPartitionValues" -> "true") {
          spark.sql(s"""CREATE TABLE delta.`$tablePath` (
              str string,
              ts timestamp
            ) USING delta PARTITIONED BY (ts)""")

          // Insert data with microsecond precision
          spark.sql(s"""INSERT INTO delta.`$tablePath` VALUES
              ('2024-01-01 10:00:00.123456', TIMESTAMP '2024-01-01 10:00:00.123456'),
              ('2024-01-02 12:30:00.654321', TIMESTAMP '2024-01-02 12:30:00.654321')""")
        }

        // Verify partition format is ISO8601 by checking the Delta log's partitionValues
        // (not the physical directory names, which may use a different format)
        val deltaLog = DeltaLog.forTable(spark, tablePath)
        val snapshot = deltaLog.update()
        val addFiles = snapshot.allFiles.collect()

        assert(addFiles.length == 2, s"Expected 2 AddFile entries, but found ${addFiles.length}")

        // Check that partitionValues in the Delta log use ISO8601 format
        val partitionValues = addFiles.map(_.partitionValues("ts")).toSeq
        assert(
          partitionValues.forall(_.contains("T")),
          s"Expected ISO8601 format with 'T' separator in partitionValues, but found: " +
            s"${partitionValues.mkString(", ")}")

        // Now verify reading with Kernel
        def row00: TestRow = TestRow(
          "2024-01-01 10:00:00.123456",
          1704103200123456L // 2024-01-01 10:00:00.123456 UTC to micros since the epoch
        )

        def row11: TestRow = TestRow(
          "2024-01-02 12:30:00.654321",
          1704198600654321L // 2024-01-02 12:30:00.654321 UTC to micros since the epoch
        )

        // Test reading all data
        checkTable(tablePath, Seq(row00, row11))

        // Test partition pruning
        val filter = new Predicate(
          "=",
          new Column("ts"),
          Literal.ofTimestamp(1704103200123456L)
        ) // Only read row00
        checkTable(
          tablePath,
          Seq(row00),
          filter = filter)
      }
    }
  }

  test("read table with far-future timestamp in stats") {
    withTempDir { tempDir =>
      val path = tempDir.getCanonicalPath
      spark.sql(s"CREATE TABLE delta.`$path` (ts TIMESTAMP) USING DELTA")
      spark.sql(s"INSERT INTO delta.`$path` VALUES (TIMESTAMP'2020-01-01 00:00:00')")
      spark.sql(s"INSERT INTO delta.`$path` VALUES (TIMESTAMP'9999-12-31 23:59:59')")
      val filter = new Predicate("<", new Column("ts"), Literal.ofTimestamp(253402300799000000L))
      checkTable(
        path,
        Seq(TestRow(1577836800000000L)),
        filter = filter,
        expectedRemainingFilter = filter)
    }
  }

  //////////////////////////////////////////////////////////////////////////////////
  // Timestamp_NTZ tests
  //////////////////////////////////////////////////////////////////////////////////

  // Below is the golden table used in test
  // (INTEGER id, TIMESTAMP_NTZ tsNtz, TIMESTAMP_NTZ tsNtzPartition)
  // (0, '2021-11-18 02:30:00.123456','2021-11-18 02:30:00.123456'),
  // (1, '2013-07-05 17:01:00.123456','2021-11-18 02:30:00.123456'),
  // (2, NULL,                         '2021-11-18 02:30:00.123456'),
  // (3, '2021-11-18 02:30:00.123456','2013-07-05 17:01:00.123456'),
  // (4, '2013-07-05 17:01:00.123456','2013-07-05 17:01:00.123456'),
  // (5, NULL,                        '2013-07-05 17:01:00.123456'),
  // (6, '2021-11-18 02:30:00.123456', NULL),
  // (7, '2013-07-05 17:01:00.123456', NULL),
  // (8, NULL,                         NULL)
  val expectedTimestampNtzTestRows = Seq(
    TestRow(0, 1637202600123456L, 1637202600123456L),
    TestRow(1, 1373043660123456L, 1637202600123456L),
    TestRow(2, null, 1637202600123456L),
    TestRow(3, 1637202600123456L, 1373043660123456L),
    TestRow(4, 1373043660123456L, 1373043660123456L),
    TestRow(5, null, 1373043660123456L),
    TestRow(6, 1637202600123456L, null),
    TestRow(7, 1373043660123456L, null),
    TestRow(8, null, null))

  Seq("", "-name-mode", "-id-mode").foreach { cmMode =>
    test(s"end-to-end: read table with timestamp_ntz columns (including partition): $cmMode") {
      checkTable(
        path = goldenTablePath(s"data-reader-timestamp_ntz$cmMode"),
        expectedAnswer = expectedTimestampNtzTestRows)
    }
  }

  //////////////////////////////////////////////////////////////////////////////////
  // Decimal type tests
  //////////////////////////////////////////////////////////////////////////////////

  for (tablePath <- Seq("basic-decimal-table", "basic-decimal-table-legacy")) {
    test(s"end to end: reading $tablePath") {
      val expectedResult = Seq(
        ("234.00000", "1.00", "2.00000", "3.0000000000"),
        ("2342222.23454", "111.11", "22222.22222", "3333333333.3333333333"),
        ("0.00004", "0.00", "0.00000", "0E-10"),
        ("-2342342.23423", "-999.99", "-99999.99999", "-9999999999.9999999999")).map { tup =>
        (
          new BigDecimal(tup._1),
          new BigDecimal(tup._2),
          new BigDecimal(tup._3),
          new BigDecimal(tup._4))
      }

      checkTable(
        path = goldenTablePath(tablePath),
        expectedAnswer = expectedResult.map(TestRow.fromTuple(_)))
    }
  }

  test(s"end to end: reading decimal-various-scale-precision") {
    val tablePath = goldenTablePath("decimal-various-scale-precision")
    val expResults = spark.sql(s"SELECT * FROM delta.`$tablePath`")
      .collect()
      .map(TestRow(_))

    checkTable(
      path = goldenTablePath("decimal-various-scale-precision"),
      expectedAnswer = expResults)
  }

  //////////////////////////////////////////////////////////////////////////////////
  // Table/Snapshot tests
  //////////////////////////////////////////////////////////////////////////////////

  test("invalid path") {
    val invalidPath = "/path/to/non-existent-directory"
    val tableManager = getTableManagerAdapter

    def expectTableNotFoundException(fn: () => Unit): Unit = {
      val ex = intercept[TableNotFoundException] {
        fn()
      }
      assert(ex.getMessage().contains(s"Delta table at path `file:$invalidPath` is not found"))
    }

    expectTableNotFoundException { () =>
      tableManager.getSnapshotAtLatest(defaultEngine, invalidPath)
    }
    expectTableNotFoundException { () =>
      tableManager.getSnapshotAtVersion(defaultEngine, invalidPath, 1)
    }
    expectTableNotFoundException { () =>
      tableManager.getSnapshotAtTimestamp(defaultEngine, invalidPath, 1)
    }
  }

  // TODO for the below, when should we throw an exception? #2253
  //   - on Table creation?
  //   - on Snapshot creation?

  test("empty _delta_log folder") {
    withTempDir { dir =>
      new File(dir, "_delta_log").mkdirs()
      intercept[TableNotFoundException] {
        latestSnapshot(dir.getAbsolutePath)
      }
    }
  }

  test("empty folder with no _delta_log dir") {
    withTempDir { dir =>
      intercept[TableNotFoundException] {
        latestSnapshot(dir.getAbsolutePath)
      }
    }
  }

  test("non-empty folder not a delta table") {
    intercept[TableNotFoundException] {
      latestSnapshot(goldenTablePath("no-delta-log-folder"))
    }
  }

  //////////////////////////////////////////////////////////////////////////////////
  // Misc tests
  //////////////////////////////////////////////////////////////////////////////////

  test("end to end: multi-part checkpoint") {
    checkTable(
      path = goldenTablePath("multi-part-checkpoint"),
      expectedAnswer = (Seq(0L) ++ (0L until 30L)).map(TestRow(_)))
  }

  test("read partitioned table") {
    val path = "file:" + goldenTablePath("data-reader-partition-values")

    // for now we don't support timestamp type partition columns so remove from read columns
    val readCols = getTableManagerAdapter.getSnapshotAtLatest(defaultEngine, path)
      .getSchema()
      .withoutField("as_timestamp")
      .fields()
      .asScala
      .map(_.getName)
      .toSeq

    val expectedAnswer = Seq(0, 1).map { i =>
      TestRow(
        i,
        i.toLong,
        i.toByte,
        i.toShort,
        i % 2 == 0,
        i.toFloat,
        i.toDouble,
        i.toString,
        "null",
        daysSinceEpoch(Date.valueOf("2021-09-08")),
        new BigDecimal(i),
        Seq(TestRow(i), TestRow(i), TestRow(i)),
        TestRow(i.toString, i.toString, TestRow(i, i.toLong)),
        i.toString)
    } ++ (TestRow(
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      null,
      Seq(TestRow(2), TestRow(2), TestRow(2)),
      TestRow("2", "2", TestRow(2, 2L)),
      "2") :: Nil)

    checkTable(
      path = path,
      expectedAnswer = expectedAnswer,
      readCols = readCols)
  }

  test("table with complex array types") {
    val path = "file:" + goldenTablePath("data-reader-array-complex-objects")

    val expectedAnswer = (0 until 10).map { i =>
      TestRow(
        i,
        Seq(Seq(Seq(i, i, i), Seq(i, i, i)), Seq(Seq(i, i, i), Seq(i, i, i))),
        Seq(
          Seq(Seq(Seq(i, i, i), Seq(i, i, i)), Seq(Seq(i, i, i), Seq(i, i, i))),
          Seq(Seq(Seq(i, i, i), Seq(i, i, i)), Seq(Seq(i, i, i), Seq(i, i, i)))),
        Seq(
          Map[String, Long](i.toString -> i.toLong),
          Map[String, Long](i.toString -> i.toLong)),
        Seq(TestRow(i), TestRow(i), TestRow(i)))
    }

    checkTable(
      path = path,
      expectedAnswer = expectedAnswer)
  }

  Seq("name", "id").foreach { columnMappingMode =>
    test(s"table with `$columnMappingMode` column mapping mode") {
      val path = goldenTablePath(s"table-with-columnmapping-mode-$columnMappingMode")

      val expectedAnswer = (0 until 5).map { i =>
        TestRow(
          i.byteValue(),
          i.shortValue(),
          i,
          i.longValue(),
          i.floatValue(),
          i.doubleValue(),
          new java.math.BigDecimal(i),
          i % 2 == 0,
          i.toString,
          i.toString.getBytes,
          daysSinceEpoch(Date.valueOf("2021-11-18")), // date in days
          (i * 1000).longValue(), // timestamp in micros
          TestRow(i.toString, TestRow(i)), // nested_struct
          Seq(i, i + 1), // array_of_prims
          Seq(Seq(i, i + 1), Seq(i + 2, i + 3)), // array_of_arrays
          Seq(Map(i -> Seq(2, 3), i + 1 -> Seq(4, 5))), // array_of_map_of_arrays
          Seq(TestRow(i), TestRow(i)), // array_of_structs
          TestRow( // struct_of_arrays_maps_of_structs
            Seq(i, i + 1),
            Map(Seq(i, i + 1) -> TestRow(i + 2))),
          Map(
            i -> (i + 1).longValue(),
            (i + 2) -> (i + 3).longValue()
          ), // map_of_prims
          Map(i + 1 -> TestRow((i * 20).longValue())), // map_of_rows
          {
            val val1 = Seq(i, null, i + 1)
            val val2 = Seq[Integer]()
            Map(
              i.longValue() -> val1,
              (i + 1).longValue() -> val2
            ) // map_of_arrays
          },
          Map( // map_of_maps
            i.toLong -> Map(i -> i),
            (i + 1).toLong -> Map(i + 2 -> i)))
      } ++ Seq(TestRow(Seq.fill(22)(null): _*)) // all nulls row, 22 columns

      checkTable(
        path = path,
        expectedAnswer = expectedAnswer)
    }
  }

  Seq("name", "id").foreach { columnMappingMode =>
    test(s"table with `$columnMappingMode` column mapping mode - read subset of columns") {
      val path = goldenTablePath(s"table-with-columnmapping-mode-$columnMappingMode")

      val expectedAnswer = (0 until 5).map { i =>
        TestRow(
          i.byteValue(),
          new java.math.BigDecimal(i),
          TestRow(i.toString, TestRow(i)), // nested_struct
          Seq(i, i + 1), // array_of_prims
          Map(
            i -> (i + 1).longValue(),
            (i + 2) -> (i + 3).longValue()
          ) // map_of_prims
        )
      } ++ (TestRow(
        null,
        null,
        null,
        null,
        null
      ) :: Nil)

      checkTable(
        path = path,
        expectedAnswer = expectedAnswer,
        readCols = Seq("ByteType", "decimal", "nested_struct", "array_of_prims", "map_of_prims"))
    }
  }

  test("read subfield of array of struct") {
    withTempDir { path =>
      withTempTable { tbl =>
        spark.sql(s"""CREATE TABLE $tbl (
          id int,
          array_of_struct array<struct<x: int, y: int>>
        ) USING delta LOCATION '$path' """)
        spark.sql(s"""INSERT INTO $tbl VALUES
        (1, array(struct(2 as x, 3 as y))),
        (6, array(struct(7 as x, 8 as y))),
        (11, array(struct(null as x, 8 as y))),
        (12, array()),
        (13, null)""")

        // Test reading with pruned schema - only x field from struct
        val prunedSchema = new io.delta.kernel.types.StructType()
          .add(
            "array_of_struct",
            new io.delta.kernel.types.ArrayType(
              new io.delta.kernel.types.StructType()
                .add("x", io.delta.kernel.types.IntegerType.INTEGER),
              true))

        val result = readSnapshot(
          latestSnapshot(path.toString),
          readSchema = prunedSchema)

        val expectedAnswer = Seq(
          TestRow(Seq(TestRow(2))),
          TestRow(Seq(TestRow(7))),
          TestRow(Seq(TestRow(null: Any))),
          TestRow(Seq()),
          TestRow(null: Any))
        checkAnswer(result, expectedAnswer)
      }
    }
  }

  test("read subfield of array of array of struct") {
    withTempDir { path =>
      withTempTable { tbl =>
        spark.sql(s"""CREATE TABLE $tbl (
          id int,
          array_of_array_of_struct array<array<struct<x: int, y: int>>>
        ) USING delta LOCATION '$path' """)
        spark.sql(s"""INSERT INTO $tbl VALUES
        (1, array(array(struct(4 as x, 5 as y)))),
        (6, array(array(struct(9 as x, 10 as y)))),
        (11, array(array(struct(null as x, 10 as y)))),
        (12, array(array())),
        (13, array(null))""")

        val prunedSchema = new io.delta.kernel.types.StructType()
          .add(
            "array_of_array_of_struct",
            new io.delta.kernel.types.ArrayType(
              new io.delta.kernel.types.ArrayType(
                new io.delta.kernel.types.StructType()
                  .add("x", io.delta.kernel.types.IntegerType.INTEGER),
                true),
              true))

        val result = readSnapshot(
          latestSnapshot(path.toString),
          readSchema = prunedSchema)

        val expectedAnswer = Seq(
          TestRow(Seq(Seq(TestRow(4)))),
          TestRow(Seq(Seq(TestRow(9)))),
          TestRow(Seq(Seq(TestRow(null: Any)))),
          TestRow(Seq(Seq())),
          TestRow(Seq(null)))
        checkAnswer(result, expectedAnswer)
      }
    }
  }

  test("read array of array of int") {
    withTempDir { path =>
      withTempTable { tbl =>
        spark.sql(s"""CREATE TABLE $tbl (
          id int,
          array_of_array_of_int array<array<int>>
        ) USING delta LOCATION '$path' """)
        spark.sql(s"""INSERT INTO $tbl VALUES
        (1, array(array(100, 101))),
        (6, array(array(102, 103))),
        (11, array(array(null, 104))),
        (12, array(array())),
        (13, array(null))""")

        checkTable(
          path = path.toString,
          expectedAnswer = Seq(
            TestRow(Seq(Seq(100, 101))),
            TestRow(Seq(Seq(102, 103))),
            TestRow(Seq(Seq(null, 104))),
            TestRow(Seq(Seq())),
            TestRow(Seq(null))),
          readCols = Seq("array_of_array_of_int"))
      }
    }
  }

  test("read array of int") {
    withTempDir { path =>
      withTempTable { tbl =>
        spark.sql(s"""CREATE TABLE $tbl (
          id int,
          array_of_int array<int>
        ) USING delta LOCATION '$path' """)
        spark.sql(s"""INSERT INTO $tbl VALUES
        (1, array(200, 201)),
        (6, array(202, 203)),
        (11, array(null, 204)),
        (12, array()),
        (13, null)""")

        checkTable(
          path = path.toString,
          expectedAnswer = Seq(
            TestRow(Seq(200, 201)),
            TestRow(Seq(202, 203)),
            TestRow(Seq(null, 204)),
            TestRow(Seq()),
            TestRow(null: Any)),
          readCols = Seq("array_of_int"))
      }
    }
  }

  test("table with type widening on basic types") {
    val path = goldenTablePath("type-widening")

    def timestampToMicros(timestamp: String): Long = {
      val instant = Instant.parse(timestamp)
      instant.getEpochSecond() * DateTimeConstants.MICROS_PER_SECOND + instant.getNano() / 1000
    }

    val expectedAnswer = Seq(
      TestRow(
        1L,
        2L,
        3.4.toFloat.toDouble,
        5.0,
        6.0,
        7.0,
        timestampToMicros("2024-09-09T00:00:00Z")),
      TestRow(
        Long.MaxValue,
        Long.MaxValue,
        1.234567890123,
        1.234567890123,
        1.234567890123,
        1.234567890123,
        timestampToMicros("2024-09-09T12:34:56.123456Z")))
    checkTable(
      path = path,
      expectedAnswer = expectedAnswer,
      readCols = Seq(
        "byte_long",
        "int_long",
        "float_double",
        "byte_double",
        "short_double",
        "int_double",
        "date_timestamp_ntz"))
  }

  test("table with type widening to decimal types") {
    val path = goldenTablePath("type-widening")
    val expectedAnswer = Seq(
      TestRow(
        BigDecimal.valueOf(12345L, 2),
        BigDecimal.valueOf(6789000L, 5),
        BigDecimal.valueOf(10L, 1),
        BigDecimal.valueOf(20L, 1),
        BigDecimal.valueOf(30L, 1),
        BigDecimal.valueOf(40L, 1)),
      TestRow(
        BigDecimal.valueOf(1234567890123456L, 2),
        BigDecimal.valueOf(1234567890123456L, 5),
        BigDecimal.valueOf(1234L, 1),
        BigDecimal.valueOf(123456L, 1),
        BigDecimal.valueOf(12345678901L, 1),
        BigDecimal.valueOf(1234567890123456789L, 1)))
    checkTable(
      path = path,
      expectedAnswer = expectedAnswer,
      readCols = Seq(
        "decimal_decimal_same_scale",
        "decimal_decimal_greater_scale",
        "byte_decimal",
        "short_decimal",
        "int_decimal",
        "long_decimal"))
  }

  test("table with type widening to nested types") {
    val path = goldenTablePath("type-widening-nested")
    val expectedAnswer = Seq(
      TestRow(TestRow(1L), Map(2L -> 3L), Seq(4L, 5L)),
      TestRow(
        TestRow(Long.MaxValue),
        Map(Long.MaxValue -> Long.MaxValue),
        Seq(Long.MaxValue, Long.MinValue)))
    checkTable(
      path = path,
      expectedAnswer = expectedAnswer,
      readCols = Seq("struct", "map", "array"))
  }

  test("table with complex map types") {
    val path = "file:" + goldenTablePath("data-reader-map")

    val expectedAnswer = (0 until 10).map { i =>
      TestRow(
        i,
        Map(i -> i),
        Map(i.toLong -> i.toByte),
        Map(i.toShort -> (i % 2 == 0)),
        Map(i.toFloat -> i.toDouble),
        Map(i.toString -> new BigDecimal(i)),
        Map(i -> Seq(TestRow(i), TestRow(i), TestRow(i))))
    }

    checkTable(
      path = path,
      expectedAnswer = expectedAnswer)
  }

  test("table with array of primitives") {
    val expectedAnswer = (0 until 10).map { i =>
      TestRow(
        Seq(i),
        Seq(i.toLong),
        Seq(i.toByte),
        Seq(i.toShort),
        Seq(i % 2 == 0),
        Seq(i.toFloat),
        Seq(i.toDouble),
        Seq(i.toString),
        Seq(Array(i.toByte, i.toByte)),
        Seq(new BigDecimal(i)))
    }
    checkTable(
      path = goldenTablePath("data-reader-array-primitives"),
      expectedAnswer = expectedAnswer)
  }

  test("table primitives") {
    val expectedAnswer = (0 to 10).map {
      case 10 => TestRow(null, null, null, null, null, null, null, null, null, null)
      case i => TestRow(
          i,
          i.toLong,
          i.toByte,
          i.toShort,
          i % 2 == 0,
          i.toFloat,
          i.toDouble,
          i.toString,
          Array[Byte](i.toByte, i.toByte),
          new BigDecimal(i))
    }

    checkTable(
      path = goldenTablePath("data-reader-primitives"),
      expectedAnswer = expectedAnswer)
  }

  test("table with checkpoint") {
    checkTable(
      path = getTestResourceFilePath("basic-with-checkpoint"),
      expectedAnswer = (0 until 150).map(i => TestRow(i.toLong)))
  }

  test(s"table with spaces in the table path") {
    withTempDir { tempDir =>
      val target = tempDir.getCanonicalPath + s"/table- -path"
      spark.sql(s"CREATE TABLE delta.`$target` USING DELTA " +
        s"SELECT * FROM delta.`${getTestResourceFilePath("basic-with-checkpoint")}`")
      checkTable(
        path = target,
        expectedAnswer = (0 until 150).map(i => TestRow(i.toLong)))
    }
  }

  test("table with name column mapping mode") {
    val expectedAnswer = (0 to 10).map {
      case 10 => TestRow(null, null, null, null, null, null, null, null, null, null)
      case i => TestRow(
          i,
          i.toLong,
          i.toByte,
          i.toShort,
          i % 2 == 0,
          i.toFloat,
          i.toDouble,
          i.toString,
          Array[Byte](i.toByte, i.toByte),
          new BigDecimal(i))
    }

    checkTable(
      path = getTestResourceFilePath("data-reader-primitives-column-mapping-name"),
      expectedAnswer = expectedAnswer)
  }

  test("partitioned table with column mapping") {
    val expectedAnswer = (0 to 2).map {
      case 2 => TestRow(null, null, "2")
      case i => TestRow(i, i.toDouble, i.toString)
    }
    val readCols = Seq(
      // partition fields
      "as_int",
      "as_double",
      // data fields
      "value")

    checkTable(
      path = getTestResourceFilePath("data-reader-partition-values-column-mapping-name"),
      readCols = readCols,
      expectedAnswer = expectedAnswer)
  }

  test("simple end to end with vacuum protocol check feature") {
    val expectedValues = (0 until 100).map(x => (x, s"val=$x"))
    checkTable(
      path = goldenTablePath("basic-with-vacuum-protocol-check-feature"),
      expectedAnswer = expectedValues.map(TestRow.fromTuple))
  }

  test("table with nested struct") {
    val expectedAnswer = (0 until 10).map { i =>
      TestRow(TestRow(i.toString, i.toString, TestRow(i, i.toLong)), i)
    }
    checkTable(
      path = goldenTablePath("data-reader-nested-struct"),
      expectedAnswer = expectedAnswer)
  }

  test("table with empty parquet files") {
    checkTable(
      path = goldenTablePath("125-iterator-bug"),
      expectedAnswer = (1 to 5).map(TestRow(_)))
  }

  test("handle corrupted '_last_checkpoint' file") {
    checkTable(
      path = goldenTablePath("corrupted-last-checkpoint-kernel"),
      expectedAnswer = (0L until 100L).map(TestRow(_)))
  }

  test("read table with stale _last_checkpoint after checkpoint cleanup") {
    withTempDir { tempDir =>
      val path = tempDir.getCanonicalPath
      // Write 15 versions (v0 through v14), each appending 10 rows.
      // With the default checkpoint interval of 10, a checkpoint is created at v10.
      (0 to 14).foreach { i =>
        spark.range(i * 10, i * 10 + 10).write
          .format("delta")
          .mode("append")
          .save(path)
      }

      val checkpointFile = new File(
        f"$path/_delta_log/00000000000000000010.checkpoint.parquet")
      assert(checkpointFile.exists(), "Expected checkpoint at version 10")

      val lastCheckpointFile = new File(path + "/_delta_log/_last_checkpoint")
      assert(lastCheckpointFile.exists(), "Expected _last_checkpoint file to exist")

      // Delete the checkpoint file, simulating cleanup by vacuum or log retention.
      // _last_checkpoint still references v10, making it stale.
      assert(checkpointFile.delete(), "Failed to delete checkpoint file")

      // Kernel should detect the stale _last_checkpoint, fall back to searching for an
      // earlier valid checkpoint, find none, and reconstruct from delta files at version 0.
      checkTable(
        path = path,
        expectedAnswer = (0L until 150L).map(TestRow(_)),
        expectedVersion = Some(14))
    }
  }

  test("error - version not contiguous") {
    val e = intercept[InvalidTableException] {
      latestSnapshot(goldenTablePath("versions-not-contiguous"))
    }
    // Accept both old and new error message formats for non-contiguous versions
    assert(
      e.getMessage.contains("versions are not contiguous") &&
        e.getMessage.contains("[0, 2]"))
  }

  test("table protocol version greater than reader protocol version") {
    val e = intercept[UnsupportedProtocolVersionException] {
      latestSnapshot(goldenTablePath("deltalog-invalid-protocol-version"))
        .getScanBuilder()
        .build()
    }
    assert(e.getMessage.contains("Unsupported Delta protocol reader version"))
  }

  test("schema parsing is lazy - an unknown type does not block snapshot loading") {
    withTempDir { tempDir =>
      val path = tempDir.getCanonicalPath
      val schemaString = """{"type":"struct","fields":[""" +
        """{"name":"x","type":"integer","nullable":true,"metadata":{}},""" +
        """{"name":"y","type":"future_test_type","nullable":true,"metadata":{}}]}"""
      val logDir = new File(tempDir, "_delta_log")
      logDir.mkdirs()
      val commit0 = Seq(
        """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""",
        s"""{"metaData":{"id":"test-id","format":{"provider":"parquet","options":{}},""" +
          s""""schemaString":${new ObjectMapper().writeValueAsString(schemaString)},""" +
          """"partitionColumns":[],"configuration":{},"createdTime":0}}""")
      FileUtils.writeStringToFile(
        new File(logDir, "00000000000000000000.json"),
        commit0.mkString("\n"),
        "UTF-8")

      // Snapshot loading succeeds since schema parsing is lazy
      val snapshot = latestSnapshot(path)
      assert(snapshot.getVersion === 0)
      // Accessing the schema fails because of the unknown type
      val e = intercept[IllegalArgumentException] {
        snapshot.getSchema
      }
      assert(e.getMessage.contains("future_test_type is not a supported delta data type"))
    }
  }

  test("table with void type - void columns are read as nulls") {
    withTempDir { tempDir =>
      val path = tempDir.getCanonicalPath
      spark.sql(s"CREATE TABLE delta.`${tempDir.getAbsolutePath}`" +
        "(x INTEGER, y VOID, s STRUCT<a: INT, v: VOID>) USING DELTA")
      val snapshot = latestSnapshot(path)
      assert(snapshot.getSchema ===
        new StructType()
          .add("x", IntegerType.INTEGER)
          .add("y", VoidType.VOID)
          .add("s", new StructType().add("a", IntegerType.INTEGER).add("v", VoidType.VOID)))
      checkTable(path, Seq.empty)

      spark.sql(s"INSERT INTO delta.`$path` SELECT 1, NULL, named_struct('a', 2, 'v', NULL)")
      checkTable(path, Seq(TestRow(1, null, TestRow(2, null))))
      checkTable(path, Seq(TestRow.fromSeq(Seq(null))), readCols = Seq("y"))
    }
  }

  test("read a shallow cloned table") {
    withTempDir { tempDir =>
      val target = tempDir.getCanonicalPath
      val source = goldenTablePath("data-reader-partition-values")
      spark.sql(s"CREATE TABLE delta.`$target` SHALLOW CLONE delta.`$source`")

      withSparkTimeZone("UTC") {
        val expAnswer = spark.read.format("delta").load(source).collect().map(TestRow(_)).toSeq
        assert(expAnswer.size == 3)
        checkTable(target, expAnswer)
      }
    }
  }

  //////////////////////////////////////////////////////////////////////////////////
  // getSnapshotAtVersion end-to-end tests (log segment tests in SnapshotManagerSuite)
  //////////////////////////////////////////////////////////////////////////////////

  test("getSnapshotAtVersion: basic end-to-end read") {
    withTempDir { tempDir =>
      val path = tempDir.getCanonicalPath
      (0 to 10).foreach { i =>
        spark.range(i * 10, i * 10 + 10).write
          .format("delta")
          .mode("append")
          .save(path)
      }
      // Read a checkpoint version
      checkTable(
        path = path,
        expectedAnswer = (0L to 99L).map(TestRow(_)),
        version = Some(9),
        expectedVersion = Some(9))
      // Read a JSON version
      checkTable(
        path = path,
        expectedAnswer = (0L to 89L).map(TestRow(_)),
        version = Some(8),
        expectedVersion = Some(8))
      // Read the current version
      checkTable(
        path = path,
        expectedAnswer = (0L to 109L).map(TestRow(_)),
        version = Some(10),
        expectedVersion = Some(10))
      // Cannot read a version that does not exist
      val e = intercept[RuntimeException] {
        getTableManagerAdapter.getSnapshotAtVersion(defaultEngine, path, 11)
      }
      assert(e.getMessage.contains(
        "Cannot load table version 11 as it does not exist. The latest available version is 10"))
    }
  }

  test("getSnapshotAtVersion: end-to-end test with truncated delta log") {
    withTempDir { tempDir =>
      val tablePath = tempDir.getCanonicalPath
      // Write versions [0, 10] (inclusive) including a checkpoint
      (0 to 10).foreach { i =>
        spark.range(i * 10, i * 10 + 10).write
          .format("delta")
          .mode("append")
          .save(tablePath)
      }
      val log = org.apache.spark.sql.delta.DeltaLog.forTable(
        spark,
        new org.apache.hadoop.fs.Path(tablePath))
      val deltaCommitFileProvider = org.apache.spark.sql.delta.util.DeltaCommitFileProvider(
        log.unsafeVolatileSnapshot)
      // Delete the log files for versions 0-9, truncating the table history to version 10
      (0 to 9).foreach { i =>
        val jsonFile = deltaCommitFileProvider.deltaFile(i)
        new File(new org.apache.hadoop.fs.Path(log.logPath, jsonFile).toUri).delete()
      }
      // Create version 11 that overwrites the whole table
      spark.range(50).write
        .format("delta")
        .mode("overwrite")
        .save(tablePath)

      // Cannot read a version that has been truncated
      val e = intercept[RuntimeException] {
        getTableManagerAdapter.getSnapshotAtVersion(defaultEngine, tablePath, 9)
      }
      assert(e.getMessage.contains("Cannot load table version 9"))
      // Can read version 10
      checkTable(
        path = tablePath,
        expectedAnswer = (0L to 109L).map(TestRow(_)),
        version = Some(10),
        expectedVersion = Some(10))
      // Can read version 11
      checkTable(
        path = tablePath,
        expectedAnswer = (0L until 50L).map(TestRow(_)),
        version = Some(11),
        expectedVersion = Some(11))
    }
  }

  test("time travel with schema change") {
    withTempDir { tempDir =>
      spark.range(10).write.format("delta").save(tempDir.getCanonicalPath)
      spark.range(10, 20).withColumn("part", col("id"))
        .write.format("delta").mode("append").option("mergeSchema", true)
        .save(tempDir.getCanonicalPath)
      checkTable(
        path = tempDir.getCanonicalPath,
        expectedAnswer = (0L until 10L).map(TestRow(_)),
        expectedSchema = new StructType().add("id", LongType.LONG),
        version = Some(0),
        expectedVersion = Some(0))
    }
  }

  test("time travel with partition change") {
    withTempDir { tempDir =>
      spark.range(10).withColumn("part5", col("id") % 5)
        .write.format("delta").partitionBy("part5").mode("append")
        .save(tempDir.getCanonicalPath)
      spark.range(10, 20).withColumn("part2", col("id") % 2)
        .write
        .format("delta")
        .partitionBy("part2")
        .mode("overwrite")
        .option("overwriteSchema", true)
        .save(tempDir.getCanonicalPath)
      checkTable(
        path = tempDir.getCanonicalPath,
        expectedAnswer = (0L until 10L).map(v => TestRow(v, v % 5)),
        expectedSchema = new StructType()
          .add("id", LongType.LONG)
          .add("part5", LongType.LONG),
        version = Some(0),
        expectedVersion = Some(0))
    }
  }

  //////////////////////////////////////////////////////////////////////////////////
  // getSnapshotAtTimestamp end-to-end tests (more tests in DeltaHistoryManagerSuite)
  //////////////////////////////////////////////////////////////////////////////////

  private def generateCommits(path: String, commits: Long*): Unit = {
    commits.zipWithIndex.foreach { case (ts, i) =>
      spark.range(i * 10, i * 10 + 10).write.format("delta").mode("append").save(path)
      val file = new File(FileNames.deltaFile(new Path(path, "_delta_log"), i))
      file.setLastModified(ts)
    }
  }

  test("getSnapshotAtTimestamp: basic end-to-end read") {
    withTempDir { tempDir =>
      val start = 1540415658000L
      val minuteInMilliseconds = 60000L
      generateCommits(
        tempDir.getCanonicalPath,
        start,
        start + 20 * minuteInMilliseconds,
        start + 40 * minuteInMilliseconds)
      // Exact timestamp for version 0
      checkTable(
        path = tempDir.getCanonicalPath,
        expectedAnswer = (0L until 10L).map(TestRow(_)),
        timestamp = Some(start),
        expectedVersion = Some(0))
      // Timestamp between version 0 and 1 should load version 0
      checkTable(
        path = tempDir.getCanonicalPath,
        expectedAnswer = (0L until 10L).map(TestRow(_)),
        timestamp = Some(start + 10 * minuteInMilliseconds),
        expectedVersion = Some(0))
      // Exact timestamp for version 1
      checkTable(
        path = tempDir.getCanonicalPath,
        expectedAnswer = (0L until 20L).map(TestRow(_)),
        timestamp = Some(start + 20 * minuteInMilliseconds),
        expectedVersion = Some(1))
      // Exact timestamp for the last version
      checkTable(
        path = tempDir.getCanonicalPath,
        expectedAnswer = (0L until 30L).map(TestRow(_)),
        timestamp = Some(start + 40 * minuteInMilliseconds),
        expectedVersion = Some(2))
      // Timestamp after last commit fails
      val e1 = intercept[RuntimeException] {
        checkTable(
          path = tempDir.getCanonicalPath,
          expectedAnswer = Seq(),
          timestamp = Some(start + 50 * minuteInMilliseconds))
      }
      assert(e1.getMessage.contains(
        s"The provided timestamp ${start + 50 * minuteInMilliseconds} ms " +
          s"(2018-10-24T22:04:18Z) is after the latest available version"))
      // Timestamp before the first commit fails
      val e2 = intercept[RuntimeException] {
        checkTable(
          path = tempDir.getCanonicalPath,
          expectedAnswer = Seq(),
          timestamp = Some(start - 1L))
      }
      assert(e2.getMessage.contains(
        s"The provided timestamp ${start - 1L} ms (2018-10-24T21:14:17.999Z) is before " +
          s"the earliest available version"))
    }
  }

  test("getSnapshotAtTimestamp: empty _delta_log folder") {
    withTempDir { dir =>
      new File(dir, "_delta_log").mkdirs()
      intercept[TableNotFoundException] {
        getTableManagerAdapter
          .getSnapshotAtTimestamp(defaultEngine, dir.getCanonicalPath, 0L)
      }
    }
  }

  test("getSnapshotAtTimestamp: empty folder no _delta_log dir") {
    withTempDir { dir =>
      intercept[TableNotFoundException] {
        getTableManagerAdapter
          .getSnapshotAtTimestamp(defaultEngine, dir.getCanonicalPath, 0L)
      }
    }
  }

  test("getSnapshotAtTimestamp: non-empty folder not a delta table") {
    withTempDir { dir =>
      spark.range(20).write.format("parquet").mode("overwrite").save(dir.getCanonicalPath)
      intercept[TableNotFoundException] {
        getTableManagerAdapter
          .getSnapshotAtTimestamp(defaultEngine, dir.getCanonicalPath, 0L)
      }
    }
  }

  ///////////////////////////////////////////////////////////////////////////////////////////////
  // getVersionBeforeOrAtTimestamp + getVersionAtOrAfterTimestamp tests
  // (more in TableImplSuite and DeltaHistoryManagerSuite)
  //////////////////////////////////////////////////////////////////////////////////////////////

  // Copied from Standalone DeltaLogSuite
  test("getVersionBeforeOrAtTimestamp and getVersionAtOrAfterTimestamp") {
    // TODO: [delta-io/delta#4770] Implement the `getVersionBeforeOrAtTimestamp` and
    //       `getVersionAtOrAfterTimestamp` APIs for CatalogManaged tables.
    assume(getTableManagerAdapter.supportsTimestampResolution, "Timestamp queries not supported")

    // Note:
    // - all Xa test cases will test getVersionBeforeOrAtTimestamp
    // - all Xb test cases will test getVersionAtOrAfterTimestamp
    withTempDir { dir =>
      val log = DeltaLog.forTable(spark, dir.getCanonicalPath)
      val tableImpl = Table.forPath(defaultEngine, dir.getCanonicalPath).asInstanceOf[TableImpl]

      // ========== case 0: delta table does not exist ==========
      intercept[TableNotFoundException] {
        tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, System.currentTimeMillis())
      }
      intercept[TableNotFoundException] {
        tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, System.currentTimeMillis())
      }

      // Setup part 1 of 2: create log files
      spark.range(10).write.format("delta").mode("overwrite").save(dir.getCanonicalPath)
      (1 to 2).foreach { i =>
        val files = AddFile(i.toString, Map.empty, 1, 1, true) :: Nil
        log.startTransaction().commit(files, DeltaOperations.ManualUpdate)
      }

      // Setup part 2 of 2: edit lastModified times
      val logPath = new Path(dir.getCanonicalPath, "_delta_log")

      val delta0 = new File(FileNames.deltaFile(logPath, 0))
      val delta1 = new File(FileNames.deltaFile(logPath, 1))
      val delta2 = new File(FileNames.deltaFile(logPath, 2))
      delta0.setLastModified(1000)
      delta1.setLastModified(2000)
      delta2.setLastModified(3000)

      // ========== case 1: before first commit ==========
      // case 1a
      val e1 = intercept[KernelException] {
        tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, 500)
      }.getMessage
      assert(e1.contains("is before the earliest available version 0"))
      // case 1b
      assert(tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, 500) == 0)

      // ========== case 2: at first commit ==========
      // case 2a
      assert(tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, 1000) == 0)
      // case 2b
      assert(tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, 1000) == 0)

      // ========== case 3: between two normal commits ==========
      // case 3a
      assert(tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, 1500) == 0) // round down to v0
      // case 3b
      assert(tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, 1500) == 1) // round up to v1

      // ========== case 4: at last commit ==========
      // case 4a
      assert(tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, 3000) == 2)
      // case 4b
      assert(tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, 3000) == 2)

      // ========== case 5: after last commit ==========
      // case 5a
      assert(tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, 4000) == 2)
      // case 5b
      val e2 = intercept[KernelException] {
        tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, 4000)
      }.getMessage
      assert(e2.contains("is after the latest available version 2"))
    }
  }

  // Copied from Standalone DeltaLogSuite
  test("getVersionBeforeOrAtTimestamp and getVersionAtOrAfterTimestamp - recoverability") {
    // TODO: [delta-io/delta#4770] Implement the `getVersionBeforeOrAtTimestamp` and
    //       `getVersionAtOrAfterTimestamp` APIs for CatalogManaged tables.
    assume(getTableManagerAdapter.supportsTimestampResolution, "Timestamp queries not supported")

    withTempDir { dir =>
      // local file system truncates to seconds
      val nowEpochMs = System.currentTimeMillis() / 1000 * 1000

      val logPath = new Path(dir.getCanonicalPath, "_delta_log")

      val log = DeltaLog.forTable(spark, dir.getCanonicalPath)
      val tableImpl = Table.forPath(defaultEngine, dir.getCanonicalPath).asInstanceOf[TableImpl]

      spark.range(10).write.format("delta").mode("overwrite").save(dir.getCanonicalPath)
      (1 to 35).foreach { i =>
        val files = AddFile(i.toString, Map.empty, 1, 1, true) :: Nil
        log.startTransaction().commit(files, DeltaOperations.ManualUpdate)
      }

      (0 to 35).foreach { i =>
        val delta = new File(FileNames.deltaFile(logPath, i))
        if (i >= 25) {
          delta.setLastModified(nowEpochMs + i * 1000)
        } else {
          assert(delta.delete())
        }
      }

      // A checkpoint exists at version 30, so all versions [30, 35] are recoverable.
      // Nonetheless, getVersionBeforeOrAtTimestamp and getVersionAtOrAfterTimestamp do not
      // require that the version is recoverable, so we should still be able to get back versions
      // [25-29]

      (25 to 34).foreach { i =>
        if (i == 25) {
          assertThrows[KernelException] {
            tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, nowEpochMs + i * 1000 - 1)
          }
        } else {
          assert(tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, nowEpochMs + i * 1000 - 1)
            == i - 1)
        }

        assert(
          tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, nowEpochMs + i * 1000 - 1) == i)

        assert(tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, nowEpochMs + i * 1000) == i)
        assert(tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, nowEpochMs + i * 1000) == i)

        assert(
          tableImpl.getVersionBeforeOrAtTimestamp(defaultEngine, nowEpochMs + i * 1000 + 1) == i)

        if (i == 35) {
          tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, nowEpochMs + i * 1000 + 1)
        } else {
          assert(tableImpl.getVersionAtOrAfterTimestamp(defaultEngine, nowEpochMs + i * 1000 + 1)
            == i + 1)
        }
      }
    }
  }
}
