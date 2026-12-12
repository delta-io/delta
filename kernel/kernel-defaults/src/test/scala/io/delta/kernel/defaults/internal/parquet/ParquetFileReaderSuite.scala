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
package io.delta.kernel.defaults.internal.parquet

import java.math.BigDecimal
import java.nio.file.{Files, Paths}
import java.util.{Optional, TimeZone}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.atomic.AtomicInteger

import io.delta.golden.GoldenTableUtils.{goldenTableFile, goldenTablePath}
import io.delta.kernel.defaults.engine.fileio.{FileIO, InputFile, OutputFile, SeekableInputStream}
import io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO
import io.delta.kernel.defaults.utils.{ExpressionTestUtils, TestRow}
import io.delta.kernel.expressions.Literal.ofLong
import io.delta.kernel.expressions.Predicate
import io.delta.kernel.test.VectorTestUtils
import io.delta.kernel.types._
import io.delta.kernel.utils.{CloseableIterator, MetadataColumnTestUtils}
import io.delta.kernel.utils.{FileStatus => KernelFileStatus}

import org.apache.hadoop.conf.Configuration
import org.apache.spark.sql.internal.SQLConf
import org.scalatest.funsuite.AnyFunSuite
import org.slf4j.LoggerFactory

class ParquetFileReaderSuite extends AnyFunSuite
    with ParquetSuiteBase with VectorTestUtils with ExpressionTestUtils
    with MetadataColumnTestUtils {
  private val logger = LoggerFactory.getLogger(classOf[ParquetFileReaderSuite])

  test("parquetConfiguration reuses the HadoopInputFile's configuration") {
    // Disable the FileSystem cache for this scheme so newInputFile initializes a fresh
    // FileSystem carrying this exact Configuration, rather than a cached one whose conf
    // (the cache keys on scheme+authority+UGI, not conf) would lack the sentinel key.
    val conf = new Configuration(false)
    conf.setBoolean("fs.file.impl.disable.cache", true)
    conf.set("my.sentinel.key", "sentinel-value")
    val input = new HadoopFileIO(conf).newInputFile("file:/tmp/does-not-need-to-exist", 0)
    val parquetConf = ParquetIOUtils.parquetConfiguration(input)
    assertResult("sentinel-value")(parquetConf.get("my.sentinel.key"))
  }

  test("decimals encoded using dictionary encoding ") {
    // Below golden tables contains three decimal columns
    // each stored in a different physical format: int32, int64 and fixed binary
    val decimalDictFileV1 = goldenTableFile("parquet-decimal-dictionaries-v1").getAbsolutePath
    val decimalDictFileV2 = goldenTableFile("parquet-decimal-dictionaries-v2").getAbsolutePath

    val expResult = (0 until 1000000).map { i =>
      TestRow(i, BigDecimal.valueOf(i % 5), BigDecimal.valueOf(i % 6), BigDecimal.valueOf(i % 2))
    }

    val readSchema = tableSchema(decimalDictFileV1)

    for (file <- Seq(decimalDictFileV1, decimalDictFileV2)) {
      val actResult = readParquetFilesUsingKernel(file, readSchema)

      checkAnswer(actResult, expResult)
    }
  }

  test("large scale decimal type file") {
    val largeScaleDecimalTypesFile = goldenTableFile("parquet-decimal-type").getAbsolutePath

    def expand(n: BigDecimal): BigDecimal = {
      n.scaleByPowerOfTen(5).add(n)
    }

    val expResult = (0 until 99998).map { i =>
      if (i % 85 == 0) {
        val n = BigDecimal.valueOf(i)
        TestRow(i, n.movePointLeft(1).setScale(1), n.setScale(5), n.setScale(5))
      } else {
        val negation = if (i % 33 == 0) -1 else 1
        val n = BigDecimal.valueOf(i * negation)
        TestRow(
          i,
          n.movePointLeft(1),
          expand(n).movePointLeft(5),
          expand(expand(expand(n))).movePointLeft(5))
      }
    }

    val readSchema = tableSchema(largeScaleDecimalTypesFile)

    val actResult = readParquetFilesUsingKernel(largeScaleDecimalTypesFile, readSchema)

    checkAnswer(actResult, expResult)
  }

  Seq(
    "parquet-all-types",
    "parquet-all-types-legacy-format").foreach { allTypesTableName =>
    test(s"read all types of data - $allTypesTableName") {
      val allTypesFile = goldenTableFile(allTypesTableName).getAbsolutePath
      val readSchema = tableSchema(allTypesFile)

      checkAnswer(
        readParquetFilesUsingKernel(allTypesFile, readSchema), /* actual */
        readParquetFilesUsingSpark(allTypesFile, readSchema) /* expected */ )
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Tests covering reading parquet values into a wider column type                              //
  /////////////////////////////////////////////////////////////////////////////////////////////////
  /**
   * Test case for reading a column using a given type.
   * @param columnName Column to read from the file
   * @param toType Read type to use. May be different from the actually Parquet type.
   * @param expectedExpr Expression returning the expected value for each row in the file.
   */
  case class TestCase(columnName: String, toType: DataType, expectedExpr: Int => Any)

  private val supportedConversions: Seq[TestCase] = Seq(
    // 'ByteType' column was generated with overflowing values, we need to call i.toByte to also
    // wrap around here and generate the correct expected values.
    TestCase("ByteType", ShortType.SHORT, i => if (i % 72 != 0) i.toByte.toShort else null),
    TestCase("ByteType", IntegerType.INTEGER, i => if (i % 72 != 0) i.toByte.toInt else null),
    TestCase("ByteType", LongType.LONG, i => if (i % 72 != 0) i.toByte.toLong else null),
    TestCase("ByteType", DoubleType.DOUBLE, i => if (i % 72 != 0) i.toByte.toDouble else null),
    TestCase("ShortType", IntegerType.INTEGER, i => if (i % 56 != 0) i else null),
    TestCase("ShortType", LongType.LONG, i => if (i % 56 != 0) i.toLong else null),
    TestCase("ShortType", DoubleType.DOUBLE, i => if (i % 56 != 0) i.toDouble else null),
    TestCase("IntegerType", LongType.LONG, i => if (i % 23 != 0) i.toLong else null),
    TestCase("IntegerType", DoubleType.DOUBLE, i => if (i % 23 != 0) i.toDouble else null),
    TestCase(
      "FloatType",
      DoubleType.DOUBLE,
      i => if (i % 28 != 0) (i * 0.234).toFloat.toDouble else null),
    TestCase(
      "decimal",
      new DecimalType(12, 2),
      i => if (i % 67 != 0) java.math.BigDecimal.valueOf(i * 12352, 2) else null),
    TestCase(
      "decimal",
      new DecimalType(12, 4),
      i => if (i % 67 != 0) java.math.BigDecimal.valueOf(i * 1235200, 4) else null),
    TestCase(
      "decimal",
      new DecimalType(26, 10),
      i =>
        if (i % 67 != 0) java.math.BigDecimal.valueOf(i * 12352, 2).setScale(10)
        else null),
    TestCase(
      "IntegerType",
      new DecimalType(10, 0),
      i => if (i % 23 != 0) new java.math.BigDecimal(i) else null),
    TestCase(
      "IntegerType",
      new DecimalType(16, 4),
      i => if (i % 23 != 0) new java.math.BigDecimal(i).setScale(4) else null),
    TestCase(
      "LongType",
      new DecimalType(20, 0),
      i => if (i % 25 != 0) new java.math.BigDecimal(i + 1) else null),
    TestCase(
      "LongType",
      new DecimalType(28, 6),
      i => if (i % 25 != 0) new java.math.BigDecimal(i + 1).setScale(6) else null),
    TestCase("BinaryType", StringType.STRING, i => if (i % 59 != 0) i.toString else null))

  // The following conversions are supported by Kernel but not by Spark with parquet-mr.
  // TODO: We should properly reject these conversions, a lot of them produce wrong results.
  // Collecting them here to document the current behavior.
  private val kernelOnlyConversions: Seq[TestCase] = Seq(
    // This conversions will silently overflow.
    TestCase("ShortType", ByteType.BYTE, i => if (i % 56 != 0) i.toByte else null),
    TestCase("IntegerType", ByteType.BYTE, i => if (i % 23 != 0) i.toByte else null),
    TestCase("IntegerType", ShortType.SHORT, i => if (i % 23 != 0) i.toShort else null),

    // This is reading the unscaled decimal value as long which is wrong.
    TestCase("decimal", LongType.LONG, i => if (i % 67 != 0) i.toLong * 12352 else null),

    // The following conversions seem legit, although Spark rejects them.
    TestCase("ByteType", DateType.DATE, i => if (i % 72 != 0) i.toByte.toInt else null),
    TestCase("ShortType", DateType.DATE, i => if (i % 56 != 0) i else null),
    TestCase("IntegerType", DateType.DATE, i => if (i % 23 != 0) i else null),
    TestCase("StringType", BinaryType.BINARY, i => if (i % 57 != 0) i.toString.getBytes else null))

  for (testCase <- supportedConversions ++ kernelOnlyConversions)
    test(s"parquet supported conversion - ${testCase.columnName} -> ${testCase.toType.toString}") {
      val inputLocation = goldenTablePath("parquet-all-types")
      val readSchema = new StructType().add(testCase.columnName, testCase.toType)
      val result = readParquetFilesUsingKernel(inputLocation, readSchema)
      val expected = (0 until 200)
        .map { i => TestRow(testCase.expectedExpr(i)) }
      checkAnswer(result, expected)

      if (!kernelOnlyConversions.contains(testCase)) {
        withSQLConf(SQLConf.PARQUET_VECTORIZED_READER_ENABLED.key -> "false") {
          val sparkResult = readParquetFilesUsingSpark(inputLocation, readSchema)
          checkAnswer(result, sparkResult)
        }
      }
    }

  test(s"parquet supported conversion - date -> timestamp_ntz") {
    val timezones =
      Seq("UTC", "Iceland", "PST", "America/Los_Angeles", "Etc/GMT+9", "Asia/Beirut", "JST")
    for (fromTimezone <- timezones; toTimezone <- timezones) {
      val inputLocation = goldenTablePath(s"data-reader-date-types-$fromTimezone")
      TimeZone.setDefault(TimeZone.getTimeZone(toTimezone))

      val readSchema = new StructType().add("date", TimestampNTZType.TIMESTAMP_NTZ)
      val result = readParquetFilesUsingKernel(inputLocation, readSchema)
      // 1577836800000000L -> 2020-01-01 00:00:00 UTC
      checkAnswer(result, Seq(TestRow(1577836800000000L)))
    }
  }

  def checkParquetReadError(inputLocation: String, readSchema: StructType): Unit = {
    val ex = intercept[Throwable] {
      readParquetFilesUsingKernel(inputLocation, readSchema)
    }

    // We don't properly reject conversions and the error we get vary a lot, this checks various
    // error message we may get as result.
    // TODO(delta-io/delta#4493): Uniformize rejecting unsupported conversions.
    assert(
      ex.getMessage.contains("Can not read value") ||
        ex.getMessage.contains("column with Parquet type") ||
        ex.getMessage.contains("Unable to create Parquet converter for") ||
        ex.getMessage.contains("Found Delta type Decimal") ||
        ex.getMessage.contains("cannot be cast to"))
  }

  for (
    column <- Seq(
      "BooleanType",
      "ByteType",
      "ShortType",
      "IntegerType",
      "LongType",
      "FloatType",
      "DoubleType",
      "StringType",
      "BinaryType")
  ) {
    test(s"parquet unsupported conversion from $column") {
      val inputLocation = goldenTablePath("parquet-all-types")
      val supportedTypes = (supportedConversions ++ kernelOnlyConversions)
        .filter(_.columnName == column)
        .map(_.toType)
      val unsupportedTypes = ALL_TYPES
        .filterNot(supportedTypes.contains)
        .filterNot(_.getClass.getSimpleName == column)

      for (toType <- unsupportedTypes) {
        val readSchema = new StructType().add(column, toType)
        withClue(s"Converting $column to $toType") {
          checkParquetReadError(inputLocation, readSchema)
        }
      }
    }
  }

  test(s"parquet unsupported conversion from decimal") {
    val inputLocation = goldenTablePath("parquet-all-types")
    // 'decimal' column is Decimal(10, 2) which fits into a long.
    for (toType <- ALL_TYPES.filterNot(_ == LongType.LONG)) {
      val readSchema = new StructType().add("decimal", toType)
      withClue(s"Converting decimal to $toType") {
        checkParquetReadError(inputLocation, readSchema)
      }
    }
  }

  test("read subset of columns") {
    val tablePath = goldenTableFile("parquet-all-types").getAbsolutePath
    val readSchema = new StructType()
      .add("byteType", ByteType.BYTE)
      .add("booleanType", BooleanType.BOOLEAN)
      .add("stringType", StringType.STRING)
      .add("dateType", DateType.DATE)
      .add(
        "nested_struct",
        new StructType()
          .add("aa", StringType.STRING)
          .add("ac", new StructType().add("aca", IntegerType.INTEGER)))
      .add("array_of_prims", new ArrayType(IntegerType.INTEGER, true))

    checkAnswer(
      readParquetFilesUsingKernel(tablePath, readSchema), /* actual */
      readParquetFilesUsingSpark(tablePath, readSchema) /* expected */ )
  }

  test("read subset of columns with missing columns in file") {
    val tablePath = goldenTableFile("parquet-all-types").getAbsolutePath
    val readSchema = new StructType()
      .add("booleanType", BooleanType.BOOLEAN)
      .add("integerType", IntegerType.INTEGER)
      .add("missing_column_struct", new StructType().add("ab", IntegerType.INTEGER))
      .add("longType", LongType.LONG)
      .add("missing_column_primitive", DateType.DATE)
      .add(
        "nested_struct",
        new StructType()
          .add("aa", StringType.STRING)
          .add("ac", new StructType().add("aca", IntegerType.INTEGER)))

    checkAnswer(
      readParquetFilesUsingKernel(tablePath, readSchema), /* actual */
      readParquetFilesUsingSpark(tablePath, readSchema) /* expected */ )
  }

  test("read columns with int96 timestamp_ntz") {
    // Spark doesn't support writing timestamp_NTZ as INT96 (although reads are)
    // So we're reusing a pre-written file directly.
    val filePath = getTestResourceFilePath("parquet/parquet-timestamp_ntz_int96.parquet")
    val readSchema = new StructType()
      .add("id", IntegerType.INTEGER)
      .add("time", TimestampNTZType.TIMESTAMP_NTZ)
    checkAnswer(
      readParquetFilesUsingKernel(filePath, readSchema), /* actual */
      Seq(TestRow(1, 915181200000000L) /* expected */ ))
  }

  test("request row indices") {
    val readSchema = new StructType()
      .add("id", LongType.LONG)
      .add(ROW_INDEX)

    val path = getTestResourceFilePath("parquet-basic-row-indexes")
    val actResult1 = readParquetFilesUsingKernel(path, readSchema)
    val expResult1 = (0L until 30L)
      .map(i => TestRow(i, if (i < 10) i else if (i < 20) i - 10L else i - 20L))

    checkAnswer(actResult1, expResult1)

    // File with multiple row-groups [0, 20000) where rowIndex = id
    val filePath = getTestResourceFilePath("parquet/row_index_multiple_row_groups.parquet")
    val actResult2 = readParquetFilesUsingKernel(filePath, readSchema)
    val expResult2 = (0L until 20000L).map(i => TestRow(i, i))

    checkAnswer(actResult2, expResult2)
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Tests for footer reuse: the footer read up-front to build the filter is reused by the reader //
  // instead of being read (and parsed) a second time.                                            //
  /////////////////////////////////////////////////////////////////////////////////////////////////

  test("footer is read only once when reading a Parquet file") {
    // Multiple row groups + a predicate that prunes some of them exercises the full record-read
    // loop (row-group iteration, stats filtering and row-index tracking) while still needing only
    // a single footer read.
    val filePath = getTestResourceFilePath("parquet/row_index_multiple_row_groups.parquet")
    val readSchema = new StructType()
      .add("id", LongType.LONG)
      .add(ROW_INDEX)
    val fileStatus = KernelFileStatus.of(
      filePath,
      Files.size(Paths.get(filePath)),
      /* modificationTime = */ 0L)

    // Read once with no predicate and once with a predicate that prunes row groups; the footer
    // should be read exactly once in both cases.
    Seq[Optional[Predicate]](
      Optional.empty(),
      Optional.of(gt(col("id"), ofLong(5000L)))).foreach { predicate =>
      val fileIO = new CountingFileIO(new HadoopFileIO(configuration))
      val reader = new ParquetFileReader(fileIO)
      // Drain the iterator (the implicit `forEach` closes it) so all row groups are read.
      reader.read(fileStatus, readSchema, predicate).forEach(_ => ())

      assert(
        fileIO.footerReadCount(filePath) === 1,
        s"Expected the footer to be read exactly once for predicate=$predicate, " +
          s"but it was read ${fileIO.footerReadCount(filePath)} times")
    }
  }

  test("streams are closed when converter construction fails after the file is opened") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql("SELECT map(1, 10, 2, 20) AS m").coalesce(1).write.parquet(path)
      val fileStatus = parquetFiles(path).head

      // The tracker counts streams on a successful read.
      val okFileIO = new CountingFileIO(new HadoopFileIO(configuration))
      new ParquetFileReader(okFileIO)
        .read(
          fileStatus,
          new StructType().add("m", new MapType(IntegerType.INTEGER, IntegerType.INTEGER, true)),
          Optional.empty())
        .forEach(_ => ())
      assert(okFileIO.openedStreamCount > 0)
      assert(okFileIO.closedStreamCount === okFileIO.openedStreamCount)

      // Reading the keys as VOID fails while building the converters, after the file is opened.
      val failingFileIO = new CountingFileIO(new HadoopFileIO(configuration))
      val iter = new ParquetFileReader(failingFileIO)
        .read(
          fileStatus,
          new StructType().add("m", new MapType(VoidType.VOID, IntegerType.INTEGER, true)),
          Optional.empty())
      try {
        val e = intercept[UnsupportedOperationException](iter.hasNext)
        assert(e.getMessage.contains("Reading a map with VOID keys is not supported"))
      } finally {
        iter.close()
      }
      assert(failingFileIO.openedStreamCount > 0)
      assert(failingFileIO.closedStreamCount === failingFileIO.openedStreamCount)
    }
  }

  /////////////////////////////////////////////////////////////////////////////////////////////////
  // Test compatibility with Parquet legacy format files                                         //
  /////////////////////////////////////////////////////////////////////////////////////////////////

  // Test and the test file are copied from Spark's `ParquetThriftCompatibilitySuite`
  test("read parquet file generated by parquet-thrift") {
    val parquetFilePath = getTestResourceFilePath("parquet/parquet-thrift-compat.snappy.parquet")

    val readSchema = new StructType()
      .add("boolColumn", BooleanType.BOOLEAN)
      .add("byteColumn", ByteType.BYTE)
      .add("shortColumn", ShortType.SHORT)
      .add("intColumn", IntegerType.INTEGER)
      .add("longColumn", LongType.LONG)
      .add("doubleColumn", DoubleType.DOUBLE)
      // Thrift `BINARY` values are actually unencoded `STRING` values, and thus are always
      // treated as `BINARY (UTF8)` in parquet-thrift, since parquet-thrift always assume
      // Thrift `STRING`s are encoded using UTF-8.
      .add("binaryColumn", StringType.STRING)
      .add("stringColumn", StringType.STRING)
      .add("enumColumn", StringType.STRING)
      // maybe indicates nullable columns, above ones are non-nullable
      .add("maybeBoolColumn", BooleanType.BOOLEAN)
      .add("maybeByteColumn", ByteType.BYTE)
      .add("maybeShortColumn", ShortType.SHORT)
      .add("maybeIntColumn", IntegerType.INTEGER)
      .add("maybeLongColumn", LongType.LONG)
      .add("maybeDoubleColumn", DoubleType.DOUBLE)
      // Thrift `BINARY` values are actually unencoded `STRING` values, and thus are always
      // treated as `BINARY (UTF8)` in parquet-thrift, since parquet-thrift always assume
      // Thrift `STRING`s are encoded using UTF-8.
      .add("maybeBinaryColumn", StringType.STRING)
      .add("maybeStringColumn", StringType.STRING)
      .add("maybeEnumColumn", StringType.STRING)
      // TODO: not working - separate PR to handle 2-level legacy lists
      // .add("stringsColumn", new ArrayType(StringType.STRING, true /* containsNull */))
      // .add("intSetColumn", new ArrayType(IntegerType.INTEGER, true /* containsNull */))
      .add(
        "intToStringColumn",
        new MapType(IntegerType.INTEGER, StringType.STRING, true /* valueContainsNull */ ))
    // TODO: not working - separate PR to handle 2-level legacy lists
    // .add("complexColumn", new MapType(
    //  IntegerType.INTEGER,
    //  new ArrayType(
    //    new StructType()
    //      .add("nestedIntsColumn", new ArrayType(IntegerType.INTEGER, true /* containsNull */))
    //      .add("nestedStringColumn", StringType.STRING)
    //      .add("stringColumn", StringType.STRING),
    //    true /* containsNull */),
    //  true /* valueContainsNull */))

    assert(parquetFileRowCount(parquetFilePath) === 10)
    checkAnswer(
      readParquetFilesUsingKernel(parquetFilePath, readSchema), /* actual */
      readParquetFilesUsingSpark(parquetFilePath, readSchema) /* expected */ )
  }
}

/**
 * A [[FileIO]] that delegates to an underlying [[FileIO]] but counts how many times the Parquet
 * footer is read for each file, and how many streams are opened and closed. A footer read is
 * detected by a seek to the footer-length index (`fileLength - 8`), which is where `parquet-mr`
 * starts reading the footer trailer.
 */
class CountingFileIO(delegate: FileIO) extends FileIO {
  private val footerReadCounts = new ConcurrentHashMap[String, AtomicInteger]()
  private val openedStreams = new AtomicInteger(0)
  private val closedStreams = new AtomicInteger(0)

  def openedStreamCount: Int = openedStreams.get()
  def closedStreamCount: Int = closedStreams.get()

  def footerReadCount(path: String): Int =
    Option(footerReadCounts.get(path)).map(_.get()).getOrElse(0)

  private def recordFooterRead(path: String): Unit = {
    footerReadCounts.putIfAbsent(path, new AtomicInteger(0))
    footerReadCounts.get(path).incrementAndGet()
  }

  override def newInputFile(path: String, fileSize: Long): InputFile = {
    val delegateInputFile = delegate.newInputFile(path, fileSize)
    new InputFile {
      override def length(): Long = delegateInputFile.length()

      override def path(): String = delegateInputFile.path()

      override def newStream(): SeekableInputStream = {
        val delegateStream = delegateInputFile.newStream()
        openedStreams.incrementAndGet()
        // `fileLength - 8` == fileLength - MAGIC(4) - FOOTER_LENGTH_SIZE(4), the position
        // parquet-mr seeks to when it reads the footer.
        val footerIndex = delegateInputFile.length() - 8
        new SeekableInputStream {
          private var isClosed = false

          override def getPos(): Long = delegateStream.getPos()

          override def seek(newPos: Long): Unit = {
            if (newPos == footerIndex) {
              recordFooterRead(path)
            }
            delegateStream.seek(newPos)
          }

          override def readFully(b: Array[Byte], off: Int, len: Int): Unit =
            delegateStream.readFully(b, off, len)

          override def read(): Int = delegateStream.read()

          override def read(b: Array[Byte], off: Int, len: Int): Int =
            delegateStream.read(b, off, len)

          override def close(): Unit = {
            if (!isClosed) {
              isClosed = true
              closedStreams.incrementAndGet()
            }
            delegateStream.close()
          }
        }
      }
    }
  }

  // All other operations simply delegate.
  override def listFrom(filePath: String): CloseableIterator[KernelFileStatus] =
    delegate.listFrom(filePath)
  override def getFileStatus(path: String): KernelFileStatus = delegate.getFileStatus(path)
  override def resolvePath(path: String): String = delegate.resolvePath(path)
  override def mkdirs(path: String): Boolean = delegate.mkdirs(path)
  override def newOutputFile(path: String): OutputFile = delegate.newOutputFile(path)
  override def delete(path: String): Boolean = delegate.delete(path)
  override def getConf(confKey: String): Optional[String] = delegate.getConf(confKey)
  override def copyFileAtomically(srcPath: String, destPath: String, overwrite: Boolean): Unit =
    delegate.copyFileAtomically(srcPath, destPath, overwrite)
}
