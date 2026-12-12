/*
 * Copyright (2026) The Delta Lake Project Authors.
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

import java.nio.charset.StandardCharsets
import java.nio.file.{Files, Paths}
import java.util.{Collections, Optional}

import scala.collection.JavaConverters._
import scala.collection.immutable.Seq

import io.delta.kernel.Transaction
import io.delta.kernel.data.FilteredColumnarBatch
import io.delta.kernel.defaults.internal.parquet.ParquetSuiteBase
import io.delta.kernel.defaults.utils.{AbstractWriteUtils, TestRow, WriteUtils, WriteUtilsWithV2Builders}
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.KernelException
import io.delta.kernel.expressions.{Column, Literal, Predicate}
import io.delta.kernel.internal.InternalScanFileUtils
import io.delta.kernel.internal.actions.{AddFile, SingleAction}
import io.delta.kernel.internal.data.TransactionStateRow
import io.delta.kernel.internal.fs.Path
import io.delta.kernel.internal.util.ColumnMapping
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.types._
import io.delta.kernel.utils.CloseableIterable.{emptyIterable, inMemoryIterable}

import com.fasterxml.jackson.databind.ObjectMapper
import org.scalatest.funsuite.AnyFunSuite

class DeltaTableVoidTypeSuite extends DeltaTableVoidTypeSuiteBase with WriteUtils
    with ParquetSuiteBase {

  private val nestedSchema = new StructType()
    .add("v1", VOID)
    .add("a", IntegerType.INTEGER)
    .add("s", new StructType().add("v2", VOID).add("b", LongType.LONG))
    .add("v3", VOID)
    .add("c", StringType.STRING)

  private val nestedSchemaRows = Seq(
    TestRow(null, 1, TestRow(null, 10L), null, "x"),
    TestRow(null, 2, TestRow(null, null), null, "y"),
    TestRow(null, null, TestRow(null, 30L), null, "z"))

  /** Creates a table with `nestedSchema` using Spark and inserts `nestedSchemaRows`. */
  private def createNestedSchemaTableWithSpark(tablePath: String): Unit = {
    spark.sql(
      s"CREATE TABLE delta.`$tablePath`(v1 VOID, a INT, s STRUCT<v2: VOID, b: BIGINT>, " +
        "v3 VOID, c STRING) USING DELTA")
    spark.sql(
      s"INSERT INTO delta.`$tablePath` VALUES " +
        "(NULL, 1, named_struct('v2', NULL, 'b', 10L), NULL, 'x'), " +
        "(NULL, 2, named_struct('v2', NULL, 'b', CAST(NULL AS BIGINT)), NULL, 'y'), " +
        "(NULL, NULL, named_struct('v2', NULL, 'b', 30L), NULL, 'z')")
  }

  test("read: VOID columns and nested VOID fields are read as nulls") {
    withTempDirAndEngine { (tablePath, engine) =>
      createNestedSchemaTableWithSpark(tablePath)
      assert(latestSnapshot(tablePath, engine).getSchema === nestedSchema)
      checkTable(tablePath, nestedSchemaRows)

      // Projections including and excluding VOID columns.
      checkTable(
        tablePath,
        Seq(TestRow(null, 1), TestRow(null, 2), TestRow(null, null)),
        readCols = Seq("v3", "a"))
      checkTable(
        tablePath,
        Seq(TestRow.fromSeq(Seq(null)), TestRow.fromSeq(Seq(null)), TestRow.fromSeq(Seq(null))),
        readCols = Seq("v1"))
      checkTable(tablePath, Seq(TestRow("x"), TestRow("y"), TestRow("z")), readCols = Seq("c"))
    }
  }

  test("read: struct null state is preserved when only VOID nested fields are projected") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql("SELECT 1 AS a, named_struct('k', 7) AS s " +
        "UNION ALL SELECT 2 AS a, CAST(NULL AS STRUCT<k: INT>) AS s")
        .coalesce(1).write.parquet(path)
      // The file stores s.k, which is not read; it is only used for the null state of s.
      val readSchema = new StructType()
        .add("a", IntegerType.INTEGER)
        .add("s", new StructType().add("v", VOID))
      checkAnswer(
        readParquetFilesUsingKernel(path, readSchema),
        Seq(TestRow(1, TestRow.fromSeq(Seq(null))), TestRow(2, null)))
    }
  }

  test("read: null states of nested structs are preserved when only a VOID field is projected") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql(
        """SELECT named_struct('B', named_struct('k', 7)) AS A
          |UNION ALL SELECT named_struct('B', CAST(NULL AS STRUCT<k: INT>))
          |UNION ALL SELECT CAST(NULL AS STRUCT<B: STRUCT<k: INT>>)""".stripMargin)
        .coalesce(1).write.parquet(path)

      def readSchema(bType: StructType): StructType =
        new StructType().add("A", new StructType().add("B", bType))
      checkAnswer(
        readParquetFilesUsingKernel(
          path,
          readSchema(new StructType().add("k", IntegerType.INTEGER).add("v", VOID))),
        Seq(
          TestRow(TestRow(TestRow(7, null))),
          TestRow(TestRow.fromSeq(Seq(null))),
          TestRow.fromSeq(Seq(null))))
      // Only A.B.v is read: A.B.k is kept from the file to read the null states of A and A.B.
      checkAnswer(
        readParquetFilesUsingKernel(path, readSchema(new StructType().add("v", VOID))),
        Seq(
          TestRow(TestRow(TestRow.fromSeq(Seq(null)))),
          TestRow(TestRow.fromSeq(Seq(null))),
          TestRow.fromSeq(Seq(null))))
    }
  }

  test("read: struct null state is preserved when none of its fields are stored in the file") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(
        s"CREATE TABLE delta.`$tablePath`(a INT, s STRUCT<k: INT>) USING DELTA " +
          "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      spark.sql(s"INSERT INTO delta.`$tablePath` VALUES (1, named_struct('k', 7)), " +
        "(2, CAST(NULL AS STRUCT<k: INT>))")
      // After these metadata-only changes, no field of s is stored in the data file.
      spark.sql(s"ALTER TABLE delta.`$tablePath` ADD COLUMNS (s.x INT)")
      spark.sql(s"ALTER TABLE delta.`$tablePath` DROP COLUMN s.k")

      checkTable(tablePath, Seq(TestRow(1, TestRow.fromSeq(Seq(null))), TestRow(2, null)))
    }
  }

  test("read: null states of arrays of structs are preserved when no read field is stored") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql(
        """SELECT 1 AS id, array(named_struct('k', 7), NULL) AS a
          |UNION ALL SELECT 2, CAST(NULL AS ARRAY<STRUCT<k: INT>>)
          |UNION ALL SELECT 3, CAST(array() AS ARRAY<STRUCT<k: INT>>)""".stripMargin)
        .coalesce(1).write.parquet(path)

      // Present element, null element, null array and empty array.
      Seq(
        (new StructType().add("v", VOID), TestRow.fromSeq(Seq(null))),
        (new StructType().add("v", VOID).add("added", IntegerType.INTEGER), TestRow(null, null)))
        .foreach { case (elementType, presentElement) =>
          val readSchema = new StructType()
            .add("id", IntegerType.INTEGER)
            .add("a", new ArrayType(elementType, true))
          checkAnswer(
            readParquetFilesUsingKernel(path, readSchema),
            Seq(
              TestRow(1, Seq(presentElement, null)),
              TestRow(2, null),
              TestRow(3, Seq.empty)))
        }
    }
  }

  test("read: VOID fields are read as nulls even if the file stores a same-named column") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql("SELECT 1 AS a, 5 AS v, named_struct('v', 6, 'k', 7) AS s")
        .coalesce(1).write.parquet(path)
      val readSchema = new StructType()
        .add("a", IntegerType.INTEGER)
        .add("v", VOID)
        .add("s", new StructType().add("v", VOID).add("k", IntegerType.INTEGER))
      checkAnswer(
        readParquetFilesUsingKernel(path, readSchema),
        Seq(TestRow(1, null, TestRow(null, 7))))
    }
  }

  test("read: IS_NULL on VOID fields returns every row even if the file stores values") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      // A non-compliant file that stores non-null values for v and s.v.
      spark.sql("SELECT id AS a, 5 AS v, named_struct('v', 6, 'k', 7) AS s FROM range(3)")
        .coalesce(1).write.parquet(path)

      // Control: read as INT, the stored values are non-null.
      val storedSchema = new StructType()
        .add("a", LongType.LONG)
        .add("v", IntegerType.INTEGER)
        .add("s", new StructType().add("v", IntegerType.INTEGER).add("k", IntegerType.INTEGER))
      checkAnswer(
        readParquetFilesUsingKernel(path, storedSchema),
        Seq(0L, 1L, 2L).map(a => TestRow(a, 5, TestRow(6, 7))))

      // Read as VOID, v and s.v are null in every row, so IS_NULL holds for all three rows.
      val voidSchema = new StructType()
        .add("a", LongType.LONG)
        .add("v", VOID)
        .add("s", new StructType().add("v", VOID).add("k", IntegerType.INTEGER))
      Seq(new Column("v"), new Column(Array("s", "v"))).foreach { column =>
        checkAnswer(
          readParquetFilesUsingKernel(
            path,
            voidSchema,
            Optional.of(new Predicate("IS_NULL", column))),
          Seq(0L, 1L, 2L).map(a => TestRow(a, null, TestRow(null, 7))))
      }
    }
  }

  test("read: filters on VOID columns do not skip files and are left to the engine") {
    withTempDirAndEngine { (tablePath, engine) =>
      createNestedSchemaTableWithSpark(tablePath)

      // Predicates on VOID columns never skip files that contain matching rows, and the whole
      // predicate is returned as the remaining filter. Predicates that match no rows are not
      // checked here: whether they skip files depends on the statistics of the writer.
      Seq(
        new Predicate("IS_NULL", new Column("v1")),
        new Predicate("IS_NULL", new Column(Array("s", "v2"))))
        .foreach { predicate =>
          checkTable(
            tablePath,
            nestedSchemaRows,
            filter = predicate,
            expectedRemainingFilter = predicate)
        }

      // Data skipping on non-VOID columns still works for tables with VOID columns.
      val noMatch = new Predicate("=", new Column("a"), Literal.ofInt(100))
      checkTable(tablePath, Seq.empty, filter = noMatch, expectedRemainingFilter = noMatch)
    }
  }

  /** Writes a non-compliant file that stores values for columns read as VOID in these tests. */
  private def writeFileWithStoredVoidValues(path: String): Unit = {
    spark.sql("SELECT id AS a, 5 AS v, named_struct('v', 6, 'k', 7) AS s FROM range(3)")
      .coalesce(1).write.parquet(path)
  }

  test("read: Parquet pushdown is disabled only for predicates on VOID columns") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      writeFileWithStoredVoidValues(path)
      def read(readSchema: StructType, predicate: Predicate): Seq[TestRow] =
        readParquetFilesUsingKernel(path, readSchema, Optional.of(predicate))
      val a = new Column("a")

      // Top-level and nested VOID fields. The stored values have no nulls, so pruning by them
      // would skip the only row group. Predicates on VOID columns are not pushed down, while
      // predicates on non-VOID columns still prune the row group.
      Seq(
        new StructType()
          .add("a", LongType.LONG)
          .add("v", VOID)
          .add("s", new StructType().add("k", IntegerType.INTEGER)),
        new StructType()
          .add("a", LongType.LONG)
          .add("s", new StructType().add("v", VOID).add("k", IntegerType.INTEGER))).foreach {
        readSchema =>
          val voidColumn =
            if (readSchema.indexOf("v") >= 0) new Column("v") else new Column(Array("s", "v"))
          Seq(
            new Predicate("IS_NULL", voidColumn),
            new Predicate(
              "NOT",
              new Predicate(
                "AND",
                new Predicate("IS_NOT_NULL", voidColumn),
                new Predicate(">=", a, Literal.ofLong(0L))))).foreach { predicate =>
            assert(read(readSchema, predicate).size === 3, s"$readSchema, $predicate")
          }
          Seq(
            new Predicate("=", a, Literal.ofLong(100L)),
            new Predicate("=", new Column(Array("s", "k")), Literal.ofInt(100))).foreach {
            predicate =>
              assert(read(readSchema, predicate).isEmpty, s"$readSchema, $predicate")
          }
      }

      // Without VOID in the read schema, the same file is still pruned by non-VOID predicates.
      val noVoid = new StructType()
        .add("a", LongType.LONG)
        .add("s", new StructType().add("k", IntegerType.INTEGER))
      checkAnswer(read(noVoid, new Predicate("=", a, Literal.ofLong(100L))), Seq.empty)
      checkAnswer(
        read(noVoid, new Predicate("=", new Column(Array("s", "k")), Literal.ofInt(100))),
        Seq.empty)
    }
  }

  test("read: Parquet pushdown is disabled for predicate columns that are not read") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      writeFileWithStoredVoidValues(path)
      // v and s.v are not read, so their table type, which can be VOID, is unknown.
      val readSchema = new StructType()
        .add("a", LongType.LONG)
        .add("s", new StructType().add("k", IntegerType.INTEGER))
      val allRows = Seq(0L, 1L, 2L).map(a => TestRow(a, TestRow.fromSeq(Seq(7))))
      Seq(new Column("v"), new Column(Array("s", "v"))).foreach { column =>
        Seq(
          new Predicate("IS_NULL", column),
          // a = 100 alone would prune the row group.
          new Predicate(
            "AND",
            new Predicate("IS_NULL", column),
            new Predicate("=", new Column("a"), Literal.ofLong(100L)))).foreach { predicate =>
          checkAnswer(
            readParquetFilesUsingKernel(path, readSchema, Optional.of(predicate)),
            allRows)
        }
      }
    }
  }

  test("read: column mapping id mode table with VOID columns") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(
        s"CREATE TABLE delta.`$tablePath`(a INT, y VOID, s STRUCT<k: INT, v: VOID>) " +
          "USING DELTA TBLPROPERTIES ('delta.columnMapping.mode' = 'id')")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL, named_struct('k', 7, 'v', NULL)")

      checkTable(tablePath, Seq(TestRow(1, null, TestRow(7, null))))
      checkTable(tablePath, Seq(TestRow(null, 1)), readCols = Seq("y", "a"))
    }
  }

  test("read: struct null state is preserved when the retained column is nested or a list/map") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      // The first stored field of s is a struct, of s2 a list and of s3 a map.
      spark.sql(
        """SELECT 1 AS id,
          |  named_struct('t', named_struct('x', 1, 'y', 2), 'k', 3) AS s,
          |  named_struct('l', array(1, 2), 'k', 3) AS s2,
          |  named_struct('m', map('x', 1), 'k', 3) AS s3
          |UNION ALL SELECT 2,
          |  CAST(NULL AS STRUCT<t: STRUCT<x: INT, y: INT>, k: INT>),
          |  CAST(NULL AS STRUCT<l: ARRAY<INT>, k: INT>),
          |  CAST(NULL AS STRUCT<m: MAP<STRING, INT>, k: INT>)""".stripMargin)
        .coalesce(1).write.parquet(path)
      // None of the requested fields of s, s2 and s3 are stored in the file.
      val readSchema = new StructType()
        .add("id", IntegerType.INTEGER)
        .add("s", new StructType().add("v", VOID).add("added", IntegerType.INTEGER))
        .add("s2", new StructType().add("added", IntegerType.INTEGER))
        .add("s3", new StructType().add("v", VOID))
      checkAnswer(
        readParquetFilesUsingKernel(path, readSchema),
        Seq(
          TestRow(1, TestRow(null, null), TestRow.fromSeq(Seq(null)), TestRow.fromSeq(Seq(null))),
          TestRow(2, null, null, null)))
    }
  }

  test("read: structs inside maps are read by field, with VOID fields as nulls") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql(
        """SELECT 1 AS id, map('a', named_struct('v', 6, 'k', 7)) AS m
          |UNION ALL SELECT 2, CAST(NULL AS MAP<STRING, STRUCT<v: INT, k: INT>>)
          |UNION ALL SELECT 3, map('b', CAST(NULL AS STRUCT<v: INT, k: INT>))""".stripMargin)
        .coalesce(1).write.parquet(path)

      def read(valueType: StructType): Seq[TestRow] = readParquetFilesUsingKernel(
        path,
        new StructType()
          .add("id", IntegerType.INTEGER)
          .add("m", new MapType(StringType.STRING, valueType, true)))
      def expected(presentValue: TestRow): Seq[TestRow] = Seq(
        TestRow(1, Map("a" -> presentValue)),
        TestRow(2, null),
        TestRow(3, Map("b" -> null)))

      // The stored field v is read as VOID.
      checkAnswer(
        read(new StructType().add("v", VOID).add("k", IntegerType.INTEGER)),
        expected(TestRow(null, 7)))
      // Read fields in another order than stored, a subset of them, and none of them.
      checkAnswer(
        read(new StructType().add("k", IntegerType.INTEGER).add("v", VOID)),
        expected(TestRow(7, null)))
      checkAnswer(
        read(new StructType().add("k", IntegerType.INTEGER)),
        expected(TestRow.fromSeq(Seq(7))))
      checkAnswer(
        read(new StructType().add("v", VOID).add("added", IntegerType.INTEGER)),
        expected(TestRow(null, null)))
    }
  }

  test("read: VOID array elements and map values are read as nulls") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      // A non-compliant file that stores values for array elements and map values read as VOID.
      spark.sql(
        """SELECT 1 AS id, array(1, NULL, 3) AS a, array(named_struct('x', 1), NULL) AS sa,
          |  map('x', 1, 'y', CAST(NULL AS INT)) AS m, named_struct('a', array(5)) AS s
          |UNION ALL SELECT 2, CAST(NULL AS ARRAY<INT>),
          |  CAST(NULL AS ARRAY<STRUCT<x: INT>>), CAST(NULL AS MAP<STRING, INT>),
          |  CAST(NULL AS STRUCT<a: ARRAY<INT>>)
          |UNION ALL SELECT 3, CAST(array() AS ARRAY<INT>),
          |  CAST(array() AS ARRAY<STRUCT<x: INT>>), CAST(map() AS MAP<STRING, INT>),
          |  named_struct('a', CAST(NULL AS ARRAY<INT>))""".stripMargin)
        .coalesce(1).write.parquet(path)
      val readSchema = new StructType()
        .add("id", IntegerType.INTEGER)
        .add("a", new ArrayType(VOID, true))
        .add("sa", new ArrayType(VOID, true))
        .add("m", new MapType(StringType.STRING, VOID, true))
        .add("s", new StructType().add("a", new ArrayType(VOID, true)))
      checkAnswer(
        readParquetFilesUsingKernel(path, readSchema),
        Seq(
          TestRow(
            1,
            Seq(null, null, null),
            Seq(null, null),
            Map("x" -> null, "y" -> null),
            TestRow(Seq(null))),
          TestRow(2, null, null, null, null),
          TestRow(3, Seq.empty, Seq.empty, Map.empty, TestRow.fromSeq(Seq(null)))))
    }
  }

  test("read: maps with VOID keys are not supported") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath + "/data"
      spark.sql("SELECT map(1, 10, 2, 20) AS m").coalesce(1).write.parquet(path)
      // Map keys cannot be null, so reading the keys as VOID would lose the stored entries.
      val e = intercept[Throwable] {
        readParquetFilesUsingKernel(
          path,
          new StructType().add("m", new MapType(VOID, IntegerType.INTEGER, true)))
      }
      val messages = Iterator.iterate(e)(_.getCause).takeWhile(_ != null).map(_.getMessage)
      assert(messages.exists(m =>
        m != null && m.contains("Reading a map with VOID keys is not supported")))
    }
  }

  test("write: data writes to an existing table with VOID columns are not supported") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(s"CREATE TABLE delta.`$tablePath`(a INT, v VOID) USING DELTA")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL")

      val txn = getUpdateTxn(engine, tablePath)
      val txnState = txn.getTransactionState(engine)
      val emptyData = toCloseableIterator(Seq.empty[FilteredColumnarBatch].iterator.asJava)
      Seq[() => Any](
        () => Transaction.transformLogicalData(engine, txnState, emptyData, Collections.emptyMap()),
        () => Transaction.getWriteContext(engine, txnState, Collections.emptyMap()),
        () => commitTransaction(txn, engine, addFileAction(engine, txn, tablePath))).foreach {
        op =>
          assert(intercept[KernelException](op()).getMessage.contains(
            "Writing data files to a table whose schema contains a VOID type is not supported"))
      }
      assert(latestSnapshot(tablePath, engine).getVersion === 1)
      checkTable(tablePath, Seq(TestRow(1, null)))
    }
  }

  Seq(
    "struct field" -> new StructType().add("v", VOID),
    "array element" -> new ArrayType(VOID, true),
    "map key" -> new MapType(VOID, IntegerType.INTEGER, true),
    "map value" -> new MapType(IntegerType.INTEGER, VOID, true)).foreach {
    case (location, nestedType) =>
      test(s"write: data writes are not supported with a VOID $location") {
        withTempDirAndEngine { (tablePath, engine) =>
          val schema = new StructType().add("a", IntegerType.INTEGER).add("x", nestedType)
          val logDir = Files.createDirectories(Paths.get(tablePath, "_delta_log"))
          val commit0 = Seq(
            """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""",
            """{"metaData":{"id":"test-id","format":{"provider":"parquet","options":{}},""" +
              s""""schemaString":${new ObjectMapper().writeValueAsString(schema.toJson)},""" +
              """"partitionColumns":[],"configuration":{},"createdTime":0}}""")
          Files.write(
            logDir.resolve("00000000000000000000.json"),
            commit0.mkString("\n").getBytes(StandardCharsets.UTF_8))
          assert(latestSnapshot(tablePath, engine).getSchema === schema)

          val txn = getUpdateTxn(engine, tablePath)
          val txnState = txn.getTransactionState(engine)
          val emptyData = toCloseableIterator(Seq.empty[FilteredColumnarBatch].iterator.asJava)
          Seq[() => Any](
            () =>
              Transaction.transformLogicalData(engine, txnState, emptyData, Collections.emptyMap()),
            () => Transaction.getWriteContext(engine, txnState, Collections.emptyMap()),
            () => commitTransaction(txn, engine, addFileAction(engine, txn, tablePath))).foreach {
            op =>
              assert(intercept[KernelException](op()).getMessage.contains(
                "Writing data files to a table whose schema contains a VOID type is not supported"))
          }
          assert(latestSnapshot(tablePath, engine).getVersion === 0)
        }
      }
  }

  test("commit: commits without data files are allowed for a table with VOID columns") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(s"CREATE TABLE delta.`$tablePath`(a INT, v VOID) USING DELTA")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL")

      // A commit without any action.
      commitTransaction(getUpdateTxn(engine, tablePath), engine, emptyIterable())
      assert(latestSnapshot(tablePath, engine).getVersion === 2)

      // A commit that only removes data files.
      val removeActions = latestSnapshot(tablePath, engine).getScanBuilder.build()
        .getScanFiles(engine).asScala.toList
        .flatMap(_.getRows.asScala.toList)
        .map { row =>
          val add = new AddFile(row.getStruct(InternalScanFileUtils.ADD_FILE_ORDINAL))
          SingleAction.createRemoveFileSingleAction(
            add.toRemoveFileRow(
              true, /* dataChange */
              Optional.of(System.currentTimeMillis())))
        }
      assert(removeActions.size === 1)
      commitTransaction(
        getUpdateTxn(engine, tablePath),
        engine,
        inMemoryIterable(toCloseableIterator(removeActions.iterator.asJava)))
      assert(latestSnapshot(tablePath, engine).getVersion === 3)
      checkTable(tablePath, Seq.empty)
    }
  }
}

/**
 * Public transaction builder tests for the commits allowed on tables with VOID columns, run with
 * the V1 and the V2 transaction builders.
 */
trait DeltaTableVoidTypeSuiteBase extends AnyFunSuite with AbstractWriteUtils {

  protected val VOID = VoidType.VOID

  protected def addFileAction(
      engine: Engine,
      txn: Transaction,
      tablePath: String,
      dataChange: Boolean = true) = {
    val txnState = txn.getTransactionState(engine)
    val addFile = AddFile.convertDataFileStatus(
      TransactionStateRow.getPhysicalSchema(txnState),
      new Path(tablePath).toUri,
      generateDataFileStatus(tablePath, "file1.parquet"),
      Collections.emptyMap[String, Literal](),
      dataChange,
      Collections.emptyMap[String, String](),
      Optional.empty(),
      Optional.empty(),
      Optional.empty())
    inMemoryIterable(toCloseableIterator(
      Seq(SingleAction.createAddFileSingleAction(addFile.toRow)).iterator.asJava))
  }

  test("metadata: replacing a table with a schema without VOID types can add data files") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(s"CREATE TABLE delta.`$tablePath`(a INT, v VOID) USING DELTA")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL")

      // The VOID column becomes INT: the replaced table has no VOID types.
      val newSchema = new StructType().add("a", IntegerType.INTEGER).add("v", IntegerType.INTEGER)
      val txn = getReplaceTxn(engine, tablePath, newSchema)
      commitTransaction(txn, engine, addFileAction(engine, txn, tablePath))

      val snapshot = latestSnapshot(tablePath, engine)
      assert(snapshot.getVersion === 2)
      assert(snapshot.getSchema === newSchema)
    }
  }

  test("metadata: property-only commits succeed; VOID schemas and AddFiles are rejected") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(s"CREATE TABLE delta.`$tablePath`(a INT, v VOID) USING DELTA " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL")
      val schema = latestSnapshot(tablePath, engine).getSchema

      // Property-only commit.
      commitTransaction(
        getUpdateTxn(engine, tablePath, tableProperties = Map("delta.appendOnly" -> "false")),
        engine,
        emptyIterable())
      assert(latestSnapshot(tablePath, engine).getVersion === 2)
      assert(latestSnapshot(tablePath, engine).getTableProperties.get("delta.appendOnly") ===
        "false")

      val unsupportedVoidSchema = "Kernel doesn't support writing data of type: void"
      def checkFails(expectedMessage: String)(op: => Any): Unit = {
        assert(intercept[KernelException](op).getMessage.contains(expectedMessage))
      }
      // Adding a column while keeping the VOID column.
      val columnB = FieldMetadata.builder()
        .putLong(ColumnMapping.COLUMN_MAPPING_ID_KEY, 3L)
        .putString(ColumnMapping.COLUMN_MAPPING_PHYSICAL_NAME_KEY, "col-b")
        .build()
      checkFails(unsupportedVoidSchema) {
        getUpdateTxn(engine, tablePath, schema = schema.add("b", IntegerType.INTEGER, columnB))
      }
      // Changing VOID to INT.
      val voidToInt = new StructType(schema.fields().asScala.map { field =>
        if (field.getName == "v") {
          new StructField("v", IntegerType.INTEGER, true, field.getMetadata)
        } else {
          field
        }
      }.asJava)
      checkFails("Cannot change the type of existing field v from void to integer") {
        getUpdateTxn(engine, tablePath, schema = voidToInt)
      }
      // Replacing the table with a schema containing VOID, and creating such a table.
      val voidSchema = new StructType().add("a", IntegerType.INTEGER).add("v", VOID)
      checkFails(unsupportedVoidSchema) {
        getReplaceTxn(
          engine,
          tablePath,
          voidSchema,
          tableProperties = Map("delta.columnMapping.mode" -> "name"))
      }
      checkFails(unsupportedVoidSchema) {
        getCreateTxn(engine, tablePath + "-new", voidSchema)
      }
      // Committing an AddFile with dataChange = false.
      val txn = getUpdateTxn(engine, tablePath)
      checkFails("Writing data files to a table whose schema contains a VOID type") {
        commitTransaction(
          txn,
          engine,
          addFileAction(engine, txn, tablePath, dataChange = false))
      }

      assert(latestSnapshot(tablePath, engine).getVersion === 2)
      checkTable(tablePath, Seq(TestRow(1, null)))
    }
  }

  test("metadata: a property-only commit enabling column mapping keeps the VOID columns") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(s"CREATE TABLE delta.`$tablePath`(a INT, v VOID) USING DELTA")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL")

      // The new metadata has a schema with VOID columns, but no schema is passed to the builder.
      commitTransaction(
        getUpdateTxn(
          engine,
          tablePath,
          tableProperties = Map("delta.columnMapping.mode" -> "name")),
        engine,
        emptyIterable())
      val snapshot = latestSnapshot(tablePath, engine)
      assert(snapshot.getVersion === 2)
      assert(snapshot.getMetadata.getConfiguration.get("delta.columnMapping.mode") === "name")
      assert(snapshot.getSchema.get("v").getDataType === VOID)
      checkTable(tablePath, Seq(TestRow(1, null)))
    }
  }

  test("metadata: dropping the VOID columns of a table lets the commit add data files") {
    withTempDirAndEngine { (tablePath, engine) =>
      spark.sql(s"CREATE TABLE delta.`$tablePath`(a INT, v VOID, b INT) USING DELTA " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      spark.sql(s"INSERT INTO delta.`$tablePath` SELECT 1, NULL, 2")
      val schema = latestSnapshot(tablePath, engine).getSchema
      val withoutVoid = new StructType(schema.fields().asScala.filter(_.getName != "v").asJava)

      val txn = getUpdateTxn(engine, tablePath, schema = withoutVoid)
      commitTransaction(txn, engine, addFileAction(engine, txn, tablePath))
      val snapshot = latestSnapshot(tablePath, engine)
      assert(snapshot.getVersion === 2)
      assert(snapshot.getSchema === withoutVoid)
    }
  }
}

class DeltaTableVoidTypeTransactionBuilderV2Suite extends DeltaTableVoidTypeSuiteBase
    with WriteUtilsWithV2Builders
