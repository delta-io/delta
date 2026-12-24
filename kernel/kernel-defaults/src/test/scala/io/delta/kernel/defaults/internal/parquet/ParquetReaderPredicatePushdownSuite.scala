/*
 * Copyright (2023) The Delta Lake Project Authors.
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
package io.delta.kernel.defaults.internal.parquet

import java.nio.file.Files
import java.sql.Date
import java.util.Optional

import io.delta.golden.GoldenTableUtils.goldenTablePath
import io.delta.kernel.defaults.utils.{ExpressionTestUtils, TestRow}
import io.delta.kernel.expressions._
import io.delta.kernel.expressions.Literal.{ofBinary, ofBoolean, ofDate, ofDouble, ofFloat, ofInt, ofLong, ofNull, ofString}
import io.delta.kernel.internal.util.InternalUtils.daysSinceEpoch
import io.delta.kernel.test.VectorTestUtils
import io.delta.kernel.types.{CollationIdentifier, IntegerType, StructType}

import org.apache.parquet.filter2.predicate.{FilterApi, FilterPredicate}
import org.apache.spark.sql.{types => sparktypes, Row}
import org.scalatest.BeforeAndAfterAll
import org.scalatest.funsuite.AnyFunSuite

class ParquetReaderPredicatePushdownSuite extends AnyFunSuite
    with BeforeAndAfterAll with ParquetSuiteBase with VectorTestUtils with ExpressionTestUtils {

  //////////////////////////////////////////////////////////////////////////////////
  // Test data generation and helper methods
  //////////////////////////////////////////////////////////////////////////////////

  var testParquetTable: String = ""

  override def beforeAll(): Unit = {
    super.beforeAll()

    testParquetTable = Files.createTempDirectory("tempDir").toString

    // Generate a test Parquet file with 20 row groups. Each row group has 100 rows.
    // Parquet-mr checks whether the current row group has reached the limit or for every 100 rows.
    // We set the `parquet.block.size` to very low, so for every 100 rows, it will create a
    // new row group.
    val rows = Seq.range(0, 20).flatMap(i => generateRowsGroup(i))

    val df = spark.createDataFrame(spark.sparkContext.parallelize(rows), testTableSchema)
    withSQLConf("parquet.block.size" -> 1.toString) {
      df.repartition(1)
        .orderBy("rowId")
        .write
        .format("delta")
        .mode("append")
        .save(testParquetTable)
    }
  }

  // test table schema
  val testTableSchema: sparktypes.StructType = {
    // These are the only supported column types in Parquet filter push down
    def allTypesSchema(): Array[sparktypes.StructField] = {
      Seq(
        sparktypes.StructField("byteCol", sparktypes.ByteType),
        sparktypes.StructField("shortCol", sparktypes.ShortType),
        sparktypes.StructField("intCol", sparktypes.IntegerType),
        sparktypes.StructField("longCol", sparktypes.LongType),
        sparktypes.StructField("floatCol", sparktypes.FloatType),
        sparktypes.StructField("doubleCol", sparktypes.DoubleType),
        sparktypes.StructField("stringCol", sparktypes.StringType),
        // column with values that are truncated in stats
        sparktypes.StructField("truncatedStringCol", sparktypes.StringType),
        sparktypes.StructField("binaryCol", sparktypes.BinaryType),
        sparktypes.StructField("truncatedBinaryCol", sparktypes.BinaryType),
        sparktypes.StructField("booleanCol", sparktypes.BooleanType),
        sparktypes.StructField("dateCol", sparktypes.DateType)).toArray
    }

    // supported data type columns as top level columns
    new sparktypes.StructType(allTypesSchema())
      // supported data type columns as nested columns
      .add("nested", sparktypes.StructType(allTypesSchema()))
      // row id to help with the test results verification
      .add("rowId", sparktypes.IntegerType)
  }

  private def generateRowsGroup(rowGroupIdx: Int): Seq[Row] = {
    def values(rowId: Int): Seq[Any] = {
      // One of the columns in each row group is all nulls or all non-nulls depending on
      // the [[rowGroupIdx]]. This helps to verify the test results for `is null` and
      // `is not null` pushdown
      Seq(
        // byteCol
        if (rowGroupIdx == 0) null /* all nulls */
        else if (rowGroupIdx == 11) rowId.byteValue() /* all non-nulls */
        else (if (rowId % 72 != 0) rowId.byteValue() else null), /* mix of nulls and non-nulls */

        // shortCol
        if (rowGroupIdx == 1) null
        else if (rowGroupIdx == 10) rowId.shortValue()
        else (if (rowId % 56 != 0) rowId.shortValue() else null),

        // intCol
        if (rowGroupIdx == 2) null
        else if (rowGroupIdx == 9) rowId
        else (if (rowId % 23 != 0) rowId else null),

        // longCol
        if (rowGroupIdx == 3) null
        else if (rowGroupIdx == 8) (rowId + 1).longValue()
        else (if (rowId % 25 != 0) (rowId + 1).longValue() else null),

        // floatCol
        if (rowGroupIdx == 4) null
        else if (rowGroupIdx == 7) (rowId + 0.125).floatValue()
        else (if (rowId % 28 != 0) (rowId + 0.125).floatValue() else null),

        // doubleCol
        if (rowGroupIdx == 5) null
        else if (rowGroupIdx == 6) (rowId + 0.000001).doubleValue()
        else (if (rowId % 54 != 0) (rowId + 0.000001).doubleValue() else null),

        // stringCol
        if (rowGroupIdx == 6) null
        else if (rowGroupIdx == 5) "%05d".format(rowId)
        else (if (rowId % 57 != 0) "%05d".format(rowId) else null),

        // truncatedStringCol - stats will be truncated as the value is too long
        if (rowGroupIdx == 7) null
        else if (rowGroupIdx == 4) "%050d".format(rowId)
        else (if (rowId % 57 != 0) "%050d".format(rowId) else null),

        // binaryCol
        if (rowGroupIdx == 8) null
        else if (rowGroupIdx == 3) "%06d".format(rowId).getBytes
        else (if (rowId % 59 != 0) "%06d".format(rowId).getBytes else null),

        // truncatedBinaryCol - stats will be truncated as the value is too long
        if (rowGroupIdx == 9) null
        else if (rowGroupIdx == 2) "%060d".format(rowId).getBytes
        else (if (rowId % 59 != 0) "%060d".format(rowId).getBytes else null),

        // booleanCol
        if (rowGroupIdx == 10) null
        else if (rowGroupIdx == 1) rowId % 2 == 0
        // alternative between true and false for each row group
        else (if (rowId % 29 != 0) rowGroupIdx % 2 == 0 else null),

        // dateCol
        if (rowGroupIdx == 11) null
        else if (rowGroupIdx == 0) new Date(rowId * 86400000L)
        else (if (rowId % 61 != 0) new Date(rowId * 86400000L) else null))
    }

    Seq.range(rowGroupIdx * 100, (rowGroupIdx + 1) * 100).map { rowId =>
      Row.fromSeq(
        values(rowId) ++ // top-level column values
          Seq(
            Row.fromSeq(values(rowId)), // nested column values
            rowId // row id to help with the test results verification
          ))
    }
  }

  def generateExpData(rowGroupIndexes: Seq[Int]): Seq[TestRow] = {
    spark.createDataFrame(
      spark.sparkContext.parallelize(rowGroupIndexes.flatMap(i => generateRowsGroup(i))),
      testTableSchema)
      .collect
      .map(TestRow(_))
  }

  private def readUsingKernel(tablePath: String, predicate: Predicate): Seq[TestRow] = {
    val readSchema: StructType = tableSchema(tablePath)
    readParquetFilesUsingKernel(tablePath, readSchema, Optional.of(predicate))
  }

  private def assertConvertedFilterIsEmpty(predicate: Predicate, tablePath: String): Unit = {
    val parquetFileSchema =
      parquetFiles(tablePath).map(_.getPath).map(footer(_)).head.getFileMetaData.getSchema

    assert(
      !ParquetFilterUtils.toParquetFilter(
        parquetFileSchema,
        tableSchema(tablePath),
        predicate).isPresent,
      "Predicate should not be converted to Parquet filter")
  }

  //////////////////////////////////////////////////////////////////////////////////
  // End-2-end tests
  //////////////////////////////////////////////////////////////////////////////////

  Seq(
    // filter on int type column
    (
      eq(col("intCol"), ofInt(20)), // top-level column
      eq(col("nested", "intCol"), ofInt(20)), // nested column
      Seq(0) // expected row groups
    ),
    // filter on long type column
    (
      gt(col("longCol"), ofLong(1600)),
      gt(col("nested", "longCol"), ofLong(1600)),
      Seq(16, 17, 18, 19) // expected row groups
    ),
    // filter on float type column
    (
      lt(col("floatCol"), ofFloat(1000.0f)),
      lt(col("nested", "floatCol"), ofFloat(1000.0f)),
      Seq(0, 1, 2, 3, 5, 6, 7, 8, 9) // expected row groups - row group 4 has all nulls
    ),
    // filter on double type column
    (
      gt(col("doubleCol"), ofDouble(1000.0)),
      gt(col("nested", "doubleCol"), ofDouble(1000.0)),
      Seq(10, 11, 12, 13, 14, 15, 16, 17, 18, 19) // expected row groups
    ),
    // filter on boolean type column
    (
      eq(col("booleanCol"), ofBoolean(true)),
      eq(col("nested", "booleanCol"), ofBoolean(true)),
      // expected row groups
      // 1 has mix of true/false (included), 10 has all nulls (not included)
      Seq(0, 1, 2, 4, 6, 8, 12, 14, 16, 18)),
    // filter on date type column
    (
      lte(
        col("dateCol"),
        ofDate(
          daysSinceEpoch(new Date(500 * 86400000L /* millis in a day */ )))),
      lte(
        col("nested", "dateCol"),
        ofDate(
          daysSinceEpoch(new Date(500 * 86400000L /* millis in a day */ )))),
      Seq(0, 1, 2, 3, 4, 5) // expected row groups
    ),
    // filter on string type column
    (
      eq(col("stringCol"), ofString("%05d".format(300))),
      eq(col("nested", "stringCol"), ofString("%05d".format(300))),
      Seq(3) // expected row groups
    ),
    // filter on binary type column
    (
      gte(col("binaryCol"), ofBinary("%06d".format(1700).getBytes)),
      gte(col("nested", "binaryCol"), ofBinary("%06d".format(1700).getBytes)),
      Seq(17, 18, 19) // expected row groups
    ),
    // filter on truncated stats string type column
    (
      gte(col("truncatedStringCol"), ofString("%050d".format(300))),
      gte(col("nested", "truncatedStringCol"), ofString("%050d".format(300))),
      // expected row groups
      Seq(3, 4, 5, 6, 8, 9, 10, 11, 12, 13, 14, 15, 16, 17, 18, 19) // 7 has all nulls
    ),
    // filter on truncated stats binary type column
    (
      lte(col("truncatedBinaryCol"), ofBinary("%060d".format(600).getBytes)),
      lte(col("nested", "truncatedBinaryCol"), ofBinary("%060d".format(600).getBytes)),
      Seq(0, 1, 2, 3, 4, 5, 6) // expected row groups
    )).foreach {
    // boolean, int32, data, int64, float, double, binary, string
    // Test table has 20 row groups, each with 100 rows.
    case (predicateTopLevelCol, predicateNestedCol, expRowGroups) =>
      Seq(predicateTopLevelCol, predicateNestedCol).foreach { predicate =>
        test(s"filter pushdown: $predicate") {
          val actualData = readUsingKernel(testParquetTable, predicate)
          val expOutputRowCount = expRowGroups.length * 100 // 100 rows per row group
          assert(actualData.size === expOutputRowCount, s"predicate: $predicate")
          checkAnswer(actualData, generateExpData(expRowGroups))
        }
      }
  }

  // IS NULL and IS NOT NULL tests
  Seq(
    // (columnName, row groups with all nulls, row groups with all non-nulls)
    ("byteCol", Seq(0), Seq(11)), // int type column
    ("shortCol", Seq(1), Seq(10)), // short type column
    ("intCol", Seq(2), Seq(9)), // int type column
    ("longCol", Seq(3), Seq(8)), // long type column
    ("floatCol", Seq(4), Seq(7)), // float type column
    ("doubleCol", Seq(5), Seq(6)), // double type column
    ("stringCol", Seq(6), Seq(5)), // string type column
    ("truncatedStringCol", Seq(7), Seq(4)), // truncatedStringCol type column
    ("binaryCol", Seq(8), Seq(3)), // binary type column
    ("truncatedBinaryCol", Seq(9), Seq(2)), // truncatedBinaryCol type column
    ("booleanCol", Seq(10), Seq(1)), // boolean type column
    ("dateCol", Seq(11), Seq(0)) // date type column
  ).foreach {
    // Test table has 20 row groups, each with 100 rows.
    case (colName, allNullsRowGroups, allNonNullsRowGroups) =>
      // Test predicate on both top-level and nested columns
      Seq(col(colName), col("nested", colName)).foreach { column =>
        val isNullFilter = isNull(column)
        test(s"filter pushdown: $isNullFilter") {
          val actualData = readUsingKernel(testParquetTable, isNullFilter)
          val expOutputRowCount = 100 * (20 - 1) // 100 rows per row group

          // we get everything expect the rowgroup that has all non-nulls
          val expRowGroups = (0 until 20).filter(!allNonNullsRowGroups.contains(_))
          assert(actualData.size === expOutputRowCount, s"predicate: $isNullFilter")
          checkAnswer(actualData, generateExpData(expRowGroups))

          // not (col is null) should return all row groups exception the one with all nulls
          assertNot(isNullFilter, (0 until 20).filter(!allNullsRowGroups.contains(_)))
        }

        val isNotNullFilter = isNotNull(column)
        test(s"filter pushdown: $isNotNullFilter") {
          val actualData = readUsingKernel(testParquetTable, isNotNullFilter)
          val expOutputRowCount = 100 * (20 - 1) // 100 rows per row group

          // we get everything expect the rowgroup that has all nulls
          val expRowGroups = (0 until 20).filter(!allNullsRowGroups.contains(_))
          assert(actualData.size === expOutputRowCount, s"predicate: $isNotNullFilter")
          checkAnswer(actualData, generateExpData(expRowGroups))

          // not (col is not null) should return all row groups exception the one with all non-nulls
          assertNot(isNotNullFilter, (0 until 20).filter(!allNonNullsRowGroups.contains(_)))
        }
      }
  }

  test("for a column that doesn't exist in the table") {
    val testPredicate = predicate("=", col("nonExistentCol"), ofInt(20))
    assertConvertedFilterIsEmpty(testPredicate, testParquetTable)

    val actData = readUsingKernel(testParquetTable, testPredicate)
    // contains all the data in the table as the predicate is not pushed down
    checkAnswer(actData, generateExpData(Seq.range(0, 20)))
  }

  test("literal and column are swapped") {
    val testPredicate = predicate("=", ofInt(20), col("intCol"))
    val actData = readUsingKernel(testParquetTable, testPredicate)
    checkAnswer(actData, generateExpData(Seq(0)))
  }

  test("literal and column are swapped for inequality comparators") {
    // longCol is null in row group 3, and in row group k (k != 3) ranges over
    // [k * 100 + 1, k * 100 + 100], with some nulls.
    // `1600 > longCol` is `longCol < 1600`: row groups 0-15 except the all-null row group 3.
    checkAnswer(
      readUsingKernel(testParquetTable, predicate(">", ofLong(1600), col("longCol"))),
      generateExpData(Seq(0, 1, 2) ++ Seq.range(4, 16)))
    // `1600 < longCol` is `longCol > 1600`: row groups 16-19.
    checkAnswer(
      readUsingKernel(testParquetTable, predicate("<", ofLong(1600), col("longCol"))),
      generateExpData(Seq(16, 17, 18, 19)))

    // Each literal-left comparator prunes the same row groups as its column-left equivalent.
    Seq("<" -> ">", "<=" -> ">=", ">" -> "<", ">=" -> "<=").foreach {
      case (comparator, reversed) =>
        Seq(
          (ofInt(950), col("intCol")),
          (ofLong(1600), col("longCol")),
          (ofDouble(1000.0), col("doubleCol")),
          (ofInt(950), col("nested", "intCol"))).foreach {
          case (literal, column) =>
            checkAnswer(
              readUsingKernel(testParquetTable, predicate(comparator, literal, column)),
              readUsingKernel(testParquetTable, predicate(reversed, column, literal)))
        }
    }
  }

  test("comparator literal value is null") {
    val testPredicate = predicate("=", col("intCol"), ofNull(IntegerType.INTEGER))
    assertConvertedFilterIsEmpty(testPredicate, testParquetTable)

    val actData = readUsingKernel(testParquetTable, testPredicate)
    // contains all the data in the table as the predicate is not pushed down
    checkAnswer(actData, generateExpData(Seq.range(0, 20)))
  }

  test("comparator that compare column and column") {
    val testPredicate = predicate("=", col("intCol"), col("longCol"))
    assertConvertedFilterIsEmpty(testPredicate, testParquetTable)

    val actData = readUsingKernel(testParquetTable, testPredicate)
    // contains all the data in the table as the predicate is not pushed down
    checkAnswer(actData, generateExpData(Seq.range(0, 20)))
  }

  test("comparator that compare literal and literal") {
    val testPredicate = predicate("=", ofInt(20), ofInt(20))
    assertConvertedFilterIsEmpty(testPredicate, testParquetTable)

    val actData = readUsingKernel(testParquetTable, testPredicate)
    // contains all the data in the table as the predicate is not pushed down
    checkAnswer(actData, generateExpData(Seq.range(0, 20)))
  }

  test("OR support") {
    val predicate = or(
      eq(col("intCol"), ofInt(20)),
      eq(col("longCol"), ofLong(1600)))
    val actData = readUsingKernel(testParquetTable, predicate)
    checkAnswer(actData, generateExpData(Seq(0, 15)))
  }

  test("one end of the OR is not convertible") {
    val predicate = or(
      eq(col("intCol"), ofInt(1599)),
      eq(col("nonExistentCol"), ofInt(1600)))
    assertConvertedFilterIsEmpty(predicate, testParquetTable)

    val actData = readUsingKernel(testParquetTable, predicate)
    // contains all the data in the table as the predicate is not pushed down
    checkAnswer(actData, generateExpData(Seq.range(0, 20)))
  }

  test("AND support") {
    val predicate = and(
      eq(col("intCol"), ofInt(1599)),
      eq(col("longCol"), ofLong(1600)))
    val actData = readUsingKernel(testParquetTable, predicate)
    checkAnswer(actData, generateExpData(Seq(15)))
  }

  // A predicate the Parquet filter conversion doesn't support.
  private def unsupported(): Predicate =
    new Predicate("STARTS_WITH", col("stringCol"), ofString("0001"))

  private val intEq1599 = eq(col("intCol"), ofInt(1599)) // only in row group 15
  private val longEq1600 = eq(col("longCol"), ofLong(1600)) // only in row group 15
  private val intEq20 = eq(col("intCol"), ofInt(20)) // only in row group 0
  private val intEq1599Filter = FilterApi.eq(FilterApi.intColumn("intCol"), Int.box(1599))

  /** The Parquet filter that the predicate is converted to. Fails if it is not converted. */
  private def convertedFilter(predicate: Predicate): FilterPredicate = {
    val parquetFileSchema =
      parquetFiles(testParquetTable).map(_.getPath).map(footer(_)).head.getFileMetaData.getSchema
    val filter = ParquetFilterUtils.toParquetFilter(
      parquetFileSchema,
      tableSchema(testParquetTable),
      predicate)
    assert(filter.isPresent, s"Predicate should be converted to Parquet filter: $predicate")
    filter.get
  }

  test("one end of the AND is not convertible - the other end is pushed down") {
    // The unconvertible end is dropped: `intCol = 1599` alone still prunes the row groups, and
    // the caller applies the complete predicate on the rows that are read.
    val predicate = and(intEq1599, eq(col("intCol"), ofNull(IntegerType.INTEGER)))
    assert(convertedFilter(predicate) === intEq1599Filter)
    val actData = readUsingKernel(testParquetTable, predicate)
    checkAnswer(actData, generateExpData(Seq(15)))
  }

  test("one end of the AND is not a supported predicate - the other end is pushed down") {
    // Both operand orders, as the supported end can be on either side.
    Seq(and(intEq1599, unsupported()), and(unsupported(), intEq1599)).foreach { predicate =>
      assert(convertedFilter(predicate) === intEq1599Filter, s"predicate: $predicate")
      val actData = readUsingKernel(testParquetTable, predicate)
      // Only the 100 rows of row group 15 are read, instead of all 2000 rows.
      checkAnswer(actData, generateExpData(Seq(15)))
    }
  }

  test("one end of the AND has a literal of an incompatible type - the other end is pushed down") {
    val predicate = and(intEq1599, eq(col("intCol"), ofString("1")))
    assert(convertedFilter(predicate) === intEq1599Filter)
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq(15)))
  }

  test("both ends of the AND are not convertible") {
    val predicate = and(unsupported(), eq(col("intCol"), ofString("1")))
    assertConvertedFilterIsEmpty(predicate, testParquetTable)
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq.range(0, 20)))
  }

  test("nested ANDs with unconvertible ends keep every convertible end") {
    // (intCol = 1599 AND unsupported) AND (longCol = 1600 AND unsupported)
    val predicate = and(and(intEq1599, unsupported()), and(longEq1600, unsupported()))
    assert(convertedFilter(predicate) === FilterApi.and(
      intEq1599Filter,
      FilterApi.eq(FilterApi.longColumn("longCol"), Long.box(1600L))))
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq(15)))
  }

  test("AND with an unconvertible end under an OR - both ends of the OR must convert") {
    // The AND can be weakened as it is not negated. Each side of the OR then has a Parquet filter
    // and a row group is kept if it can contain a row for either side.
    val predicate = or(and(intEq20, unsupported()), and(unsupported(), intEq1599))
    assert(convertedFilter(predicate) ===
      FilterApi.or(FilterApi.eq(FilterApi.intColumn("intCol"), Int.box(20)), intEq1599Filter))
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq(0, 15)))
  }

  test("OR with an unconvertible end is not pushed down even if the other end is an AND") {
    // A row can satisfy the OR through the unsupported end, so nothing can be pushed down.
    val predicate = or(and(intEq1599, longEq1600), unsupported())
    assertConvertedFilterIsEmpty(predicate, testParquetTable)
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq.range(0, 20)))

    // Same when the OR is one end of an AND with a convertible end: only the latter is kept.
    val andPredicate = and(intEq1599, or(intEq20, unsupported()))
    assert(convertedFilter(andPredicate) === intEq1599Filter)
    checkAnswer(readUsingKernel(testParquetTable, andPredicate), generateExpData(Seq(15)))
  }

  test("NOT of an AND with an unconvertible end is not pushed down") {
    // `NOT (intCol = 1599 AND unsupported)` is satisfied by the rows of row group 15 that fail the
    // unsupported end. Pushing down `NOT (intCol = 1599)` would wrongly skip that row group.
    val predicate = not(and(intEq1599, unsupported()))
    assertConvertedFilterIsEmpty(predicate, testParquetTable)
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq.range(0, 20)))

    // Same for the AND nested deeper under the NOT.
    val nested = not(or(intEq20, and(intEq1599, unsupported())))
    assertConvertedFilterIsEmpty(nested, testParquetTable)
    checkAnswer(readUsingKernel(testParquetTable, nested), generateExpData(Seq.range(0, 20)))

    // And for a double negation, which is conservatively not weakened either.
    val doubleNot = not(not(and(intEq1599, unsupported())))
    assertConvertedFilterIsEmpty(doubleNot, testParquetTable)
  }

  test("AND with a NOT of an AND with an unconvertible end - only the other end is pushed down") {
    val predicate = and(intEq1599, not(and(longEq1600, unsupported())))
    assert(convertedFilter(predicate) === intEq1599Filter)
    checkAnswer(readUsingKernel(testParquetTable, predicate), generateExpData(Seq(15)))
  }

  test("NOT of an AND with both ends convertible is still pushed down") {
    val predicate = not(and(intEq1599, longEq1600))
    assert(convertedFilter(predicate) ===
      FilterApi.not(FilterApi.and(
        intEq1599Filter,
        FilterApi.eq(FilterApi.longColumn("longCol"), Long.box(1600L)))))
  }

  private val utf8Lcase = CollationIdentifier.fromString("SPARK.UTF8_LCASE")

  test("a comparison with a collation other than UTF8_BINARY is not pushed down") {
    // The row group statistics order strings by their bytes. Under UTF8_LCASE, `stringCol = 'A'`
    // is also true for 'a', which the binary statistics can exclude.
    val value = ofString("%05d".format(300))
    Seq("=", "<", "<=", ">", ">=").foreach { comparator =>
      val collated = new Predicate(comparator, col("stringCol"), value, utf8Lcase)
      assertConvertedFilterIsEmpty(collated, testParquetTable)
      // As one end of an AND, only the other end is pushed down.
      assert(convertedFilter(and(intEq1599, collated)) === intEq1599Filter, comparator)
      // Under OR or NOT it cannot be dropped, so nothing is pushed down.
      Seq(or(intEq1599, collated), not(collated), not(and(intEq1599, collated))).foreach {
        predicate => assertConvertedFilterIsEmpty(predicate, testParquetTable)
      }
    }
    checkAnswer(
      readUsingKernel(testParquetTable, new Predicate("=", col("stringCol"), value, utf8Lcase)),
      generateExpData(Seq.range(0, 20)))

    // UTF8_BINARY is the byte order: pushed down as without a collation.
    val binary =
      new Predicate("=", col("stringCol"), value, CollationIdentifier.SPARK_UTF8_BINARY)
    assert(convertedFilter(binary) === convertedFilter(eq(col("stringCol"), value)))
    checkAnswer(readUsingKernel(testParquetTable, binary), generateExpData(Seq(3)))

    // A parsed UTF8_BINARY is equal to the constant but is another object: compared by value.
    val parsedBinary = CollationIdentifier.fromString("SPARK.UTF8_BINARY")
    assert(!(parsedBinary eq CollationIdentifier.SPARK_UTF8_BINARY))
    val parsed = new Predicate("=", col("stringCol"), value, parsedBinary)
    assert(convertedFilter(parsed) === convertedFilter(eq(col("stringCol"), value)))
    checkAnswer(readUsingKernel(testParquetTable, parsed), generateExpData(Seq(3)))

    // A versioned UTF8_BINARY is another collation identifier, which the default expression
    // evaluator does not support either: not pushed down.
    val versioned = CollationIdentifier.fromString("SPARK.UTF8_BINARY.75.1")
    assertConvertedFilterIsEmpty(
      new Predicate("=", col("stringCol"), value, versioned),
      testParquetTable)
  }

  test("a UTF8_LCASE comparison does not skip the row group of a lowercase match") {
    // One row group per value. Under UTF8_LCASE, `s = 'S3'` is true for the 100 rows of 's3', but
    // no row group's binary statistics contain 'S3' ('S' = 0x53 sorts before 'a' = 0x61), so a
    // binary pushdown would skip every row group.
    withTempDir { dir =>
      val tablePath = dir.getCanonicalPath
      val values = Seq("a", "b", "s3", "z").flatMap(value => Seq.fill(100)(value))
      val df = spark.createDataFrame(
        spark.sparkContext.parallelize(values.map(Row(_))),
        new sparktypes.StructType().add("s", sparktypes.StringType))
      withSQLConf("parquet.block.size" -> 1.toString) {
        df.repartition(1).orderBy("s").write.format("delta").save(tablePath)
      }
      assert(footer(parquetFiles(tablePath).head.getPath).getBlocks.size === 4)

      val predicate = new Predicate("=", col("s"), ofString("S3"), utf8Lcase)
      val actData = readUsingKernel(tablePath, predicate)
      assert(actData.count(_.get(0) == "s3") === 100, s"rows of 's3' read for $predicate")
      checkAnswer(actData, values.map(TestRow(_)))
      assertConvertedFilterIsEmpty(predicate, tablePath)
    }
  }

  test("not support on gt") {
    val predicate = not(gt(col("intCol"), ofInt(950)))
    val actData = readUsingKernel(testParquetTable, predicate)

    // rowgroups until 9 could have values <= 950
    // rowgroup 2 has all nulls, so it won't be included in the result
    val expRowGroups = Seq(0, 1, 3, 4, 5, 6, 7, 8, 9)
    val expOutputRowCount = expRowGroups.length * 100 // 100 rows per row group
    assert(actData.size === expOutputRowCount, s"predicate: $predicate")

    checkAnswer(actData, generateExpData(expRowGroups))
  }

  test("not support on equality") {
    val predicate = not(eq(col("longCol"), ofLong(768)))
    val actData = readUsingKernel(testParquetTable, predicate)
    // rowgroup 3 has all nulls, so it will be included in the results as
    // Parquet equality filter is not null safe
    // every other group has value that is not 768
    checkAnswer(actData, generateExpData(Seq.range(0, 20)))
  }

  test("doesn't work on the repeated columns") {
    val testTable = goldenTablePath("parquet-all-types")
    val readSchema = tableSchema(testTable)

    val predicate = eq(col("array_of_prims"), ofInt(20))
    assertConvertedFilterIsEmpty(predicate, testTable)

    val actResult = readParquetFilesUsingKernel(testTable, readSchema, Optional.of(predicate))
    val expResult = readParquetFilesUsingSpark(testTable, readSchema)

    checkAnswer(actResult, expResult)
  }

  /** Test the `not(predicate)` returns expected rowgroups */
  private def assertNot(predicate: Predicate, expRowGroups: Seq[Int]): Unit = {
    val notPredicate = not(predicate)
    val actualData = readUsingKernel(testParquetTable, notPredicate)
    val expOutputRowCount = expRowGroups.length * 100 // 100 rows per row group
    assert(actualData.size === expOutputRowCount, s"predicate: $notPredicate")
    checkAnswer(actualData, generateExpData(expRowGroups))
  }
}
