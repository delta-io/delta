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

import java.util.{Collections, Optional}

import scala.collection.JavaConverters._
import scala.collection.immutable.Seq

import io.delta.kernel.Transaction
import io.delta.kernel.data.FilteredColumnarBatch
import io.delta.kernel.defaults.internal.parquet.ParquetSuiteBase
import io.delta.kernel.defaults.utils.{TestRow, WriteUtils}
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.KernelException
import io.delta.kernel.expressions.{Column, Literal, Predicate}
import io.delta.kernel.internal.InternalScanFileUtils
import io.delta.kernel.internal.actions.{AddFile, SingleAction}
import io.delta.kernel.internal.data.TransactionStateRow
import io.delta.kernel.internal.fs.Path
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.types._
import io.delta.kernel.utils.CloseableIterable.{emptyIterable, inMemoryIterable}

import org.scalatest.funsuite.AnyFunSuite

class DeltaTableVoidTypeSuite extends AnyFunSuite with WriteUtils with ParquetSuiteBase {

  private val VOID = VoidType.VOID

  private def addFileAction(engine: Engine, txn: Transaction, tablePath: String) = {
    val txnState = txn.getTransactionState(engine)
    val addFile = AddFile.convertDataFileStatus(
      TransactionStateRow.getPhysicalSchema(txnState),
      new Path(tablePath).toUri,
      generateDataFileStatus(tablePath, "file1.parquet"),
      Collections.emptyMap[String, Literal](),
      true, /* dataChange */
      Collections.emptyMap[String, String](),
      Optional.empty(),
      Optional.empty(),
      Optional.empty())
    inMemoryIterable(toCloseableIterator(
      Seq(SingleAction.createAddFileSingleAction(addFile.toRow)).iterator.asJava))
  }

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
