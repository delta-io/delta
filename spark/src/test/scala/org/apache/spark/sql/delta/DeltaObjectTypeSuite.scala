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

import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.types._

/** OBJECT columns in Delta tables. */
class DeltaObjectTypeSuite extends DeltaSQLCommandTest {

  override protected def sparkConf: SparkConf =
    super.sparkConf.set("spark.sql.objectType.enabled", "true")

  private def types(table: String): Map[String, String] =
    sql(s"DESCRIBE TABLE $table").collect().map(r => r.getString(0) -> r.getString(1)).toMap

  private def schemaString(table: String): String = {
    val log = DeltaLog.forTable(spark, TableIdentifier(table))
    log.update().metadata.schemaString
  }

  private val simple = "object<a:int,b:string>"

  private def createSimple(t: String, props: String = ""): Unit = {
    sql(s"CREATE TABLE $t (id INT, o OBJECT<a INT, b STRING>) USING delta $props")
    sql(s"INSERT INTO $t VALUES (1, object('a', 1, 'b', 'x')), (2, object('a', 2, 'b', 'y'))")
  }

  private val simpleRows = Seq(Row(1, Row(1, "x")), Row(2, Row(2, "y")))

  test("create, insert, select") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, o OBJECT<a INT, B STRING, n OBJECT<x INT, y STRUCT<z: INT>>>, " +
        "l ARRAY<OBJECT<k INT>>, m MAP<STRING, OBJECT<v INT>>, s STRUCT<`p.q`: OBJECT<rs INT>>) " +
        "USING delta")
      sql("""INSERT INTO t VALUES
            |  (1, object('a', 1, 'B', 'b', 'n', object('x', 5, 'y', named_struct('z', 6))),
            |   array(object('k', 7), NULL), map('p', object('v', 8)),
            |   named_struct('p.q', object('rs', 9)))""".stripMargin)
      sql("INSERT INTO t (id) VALUES (2)")
      checkAnswer(sql("SELECT * FROM t"), Seq(
        Row(1, Row(1, "b", Row(5, Row(6))), Seq(Row(7), null), Map("p" -> Row(8)), Row(Row(9))),
        Row(2, null, null, null, null)))
      checkAnswer(
        sql("SELECT o.a, o.n.y.z, l[0].k, m['p'].v, s.`p.q`.rs FROM t WHERE o.n.x = 5"),
        Row(1, 6, 7, 8, 9))
      checkAnswer(sql("SELECT id FROM t WHERE l[0] = object('k', 7)"), Row(1))
      assert(types("t") - "" === Map(
        "id" -> "int",
        "o" -> "object<a:int,B:string,n:object<x:int,y:struct<z:int>>>",
        "l" -> "array<object<k:int>>",
        "m" -> "map<string,object<v:int>>",
        "s" -> "struct<p.q:object<rs:int>>"))
      assert(spark.table("t").schema.forall(_.metadata.json == "{}"))
    }
  }

  test("insert checks names") {
    withTable("t") {
      createSimple("t")
      checkAnswer(sql("SELECT * FROM t"), simpleRows)
      intercept[AnalysisException](sql("INSERT INTO t VALUES (3, object('c', 1, 'b', 'x'))"))
      intercept[AnalysisException](sql("INSERT INTO t VALUES (3, named_struct('b', 'x', 'a', 1))"))
      // The order of the attributes is part of the type; only an explicit cast changes it.
      intercept[AnalysisException] {
        sql("INSERT INTO t (o, id) VALUES (object('b', 'z', 'a', 3), 3)")
      }
      sql("INSERT INTO t VALUES (3, CAST(object('b', 'z', 'a', 3) AS OBJECT<a INT, b STRING>))")
      checkAnswer(sql("SELECT o.a, o.b FROM t WHERE id = 3"), Row(3, "z"))
    }
  }

  test("CTAS, RTAS") {
    withTable("t", "t2") {
      createSimple("t")
      sql("CREATE TABLE t2 USING delta AS SELECT id, o, array(o) AS l FROM t")
      assert(types("t2")("o") === simple)
      assert(types("t2")("l") === s"array<$simple>")
      sql("CREATE OR REPLACE TABLE t2 USING delta AS SELECT o FROM t")
      assert(types("t2")("o") === simple)
      checkAnswer(sql("SELECT o FROM t2"), simpleRows.map(r => Row(r.get(1))))
      sql("REPLACE TABLE t2 (o OBJECT<c INT>) USING delta")
      assert(types("t2")("o") === "object<c:int>")
    }
  }

  test("insert overwrite, replaceWhere, DataFrameWriterV2") {
    withTable("t") {
      createSimple("t")
      sql("INSERT OVERWRITE t SELECT id + 10, o FROM t")
      checkAnswer(sql("SELECT id, o.a FROM t"), Seq(Row(11, 1), Row(12, 2)))
      sql("INSERT INTO t REPLACE WHERE id = 11 SELECT 11, object('a', 5, 'b', 'w')")
      checkAnswer(sql("SELECT id, o.a FROM t"), Seq(Row(11, 5), Row(12, 2)))
      spark.table("t").writeTo("t").append()
      assert(spark.table("t").count() === 4)
      assert(types("t")("o") === simple)
    }
  }

  test("saveAsTable") {
    withTable("t", "t2") {
      createSimple("t")
      spark.table("t").write.format("delta").saveAsTable("t2")
      assert(types("t2")("o") === simple)
      spark.table("t").write.format("delta").mode("append").saveAsTable("t2")
      assert(types("t2")("o") === simple)
      spark.table("t").write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").saveAsTable("t2")
      assert(types("t2")("o") === simple)
      checkAnswer(spark.table("t2"), simpleRows)
    }
  }

  test("save to a path") {
    withTable("t") {
      createSimple("t")
      withTempDir { dir =>
        spark.table("t").write.format("delta").mode("overwrite").save(dir.getCanonicalPath)
        assert(spark.read.format("delta").load(dir.getCanonicalPath).schema("o").dataType
          .simpleString === simple)
      }
    }
  }

  test("load by path") {
    withTable("t") {
      createSimple("t")
      val path = DeltaLog.forTable(spark, TableIdentifier("t")).dataPath.toString
      checkAnswer(spark.read.format("delta").load(path), simpleRows)
      checkAnswer(sql(s"SELECT * FROM delta.`$path`"), simpleRows)
      assert(sql(s"SELECT * FROM delta.`$path`").schema("o").dataType.simpleString === simple)
      assert(spark.read.format("delta").load(path).schema("o").dataType.simpleString === simple)
    }
  }

  test("DELETE") {
    withTable("t") {
      createSimple("t")
      sql("DELETE FROM t WHERE o.a = 1")
      checkAnswer(sql("SELECT * FROM t"), simpleRows.tail)
      sql("DELETE FROM t WHERE o = object('a', 2, 'b', 'y')")
      assert(spark.table("t").count() === 0)
    }
  }

  test("DELETE with deletion vectors") {
    withTable("t") {
      createSimple("t", "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
      sql("DELETE FROM t WHERE o.a = 1")
      checkAnswer(sql("SELECT * FROM t"), simpleRows.tail)
    }
  }

  test("UPDATE of the column") {
    withTable("t") {
      createSimple("t")
      sql("UPDATE t SET o = object('a', 7, 'b', 'u') WHERE id = 1")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, Row(7, "u")), Row(2, Row(2, "y"))))
    }
  }

  test("UPDATE with wrong names fails") {
    withTable("t") {
      createSimple("t")
      intercept[AnalysisException](sql("UPDATE t SET o = object('c', 7, 'b', 'u') WHERE id = 1"))
      intercept[AnalysisException](sql("UPDATE t SET o = object('b', 'u', 'a', 7) WHERE id = 1"))
    }
  }

  test("UPDATE of an attribute") {
    withTable("t") {
      createSimple("t")
      sql("UPDATE t SET o.a = 7 WHERE o.b = 'x'")
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, Row(7, "x")), Row(2, Row(2, "y"))))
    }
  }

  test("MERGE") {
    withTable("t", "s") {
      createSimple("t")
      sql("CREATE TABLE s (id INT, o OBJECT<a INT, b STRING>) USING delta")
      sql("INSERT INTO s VALUES (2, object('a', 20, 'b', 'm')), (3, object('a', 30, 'b', 'n'))")
      sql("""MERGE INTO t USING s ON t.id = s.id
            |WHEN MATCHED THEN UPDATE SET o = s.o
            |WHEN NOT MATCHED THEN INSERT (id, o) VALUES (s.id, s.o)""".stripMargin)
      checkAnswer(sql("SELECT * FROM t"),
        Seq(Row(1, Row(1, "x")), Row(2, Row(20, "m")), Row(3, Row(30, "n"))))
      sql("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET * " +
        "WHEN NOT MATCHED THEN INSERT *")
      checkAnswer(sql("SELECT id, o.a FROM t"), Seq(Row(1, 1), Row(2, 20), Row(3, 30)))
    }
  }

  test("MERGE of an attribute") {
    withTable("t") {
      createSimple("t")
      sql("MERGE INTO t USING (SELECT object('a', 1, 'b', 'x') AS o) s ON t.o = s.o " +
        "WHEN MATCHED THEN UPDATE SET t.o.a = 21")
      checkAnswer(sql("SELECT id, o.a FROM t"), Seq(Row(1, 21), Row(2, 2)))
    }
  }

  test("MERGE with wrong names fails") {
    withTable("t", "s") {
      createSimple("t")
      sql("CREATE TABLE s (id INT, o OBJECT<a INT, c STRING>) USING delta")
      sql("INSERT INTO s VALUES (2, object('a', 20, 'c', 'm'))")
      intercept[AnalysisException] {
        sql("MERGE INTO t USING s ON t.id = s.id WHEN MATCHED THEN UPDATE SET o = s.o")
      }
    }
  }

  test("schema evolution: new column") {
    withTable("t") {
      createSimple("t")
      withSQLConf(DeltaSQLConf.DELTA_SCHEMA_AUTO_MIGRATE.key -> "true") {
        sql("SELECT 3 AS id, object('a', 3, 'b', 'z') AS o, object('n', 1) AS p")
          .write.format("delta").mode("append").saveAsTable("t")
      }
      assert(types("t")("o") === simple)
      assert(types("t")("p") === "object<n:int>")
      checkAnswer(sql("SELECT id, p.n FROM t"), Seq(Row(1, null), Row(2, null), Row(3, 1)))
      assert(!schemaString("t").contains("\"object\""), schemaString("t"))
    }
  }

  test("ALTER TABLE: comment, position, new INT column") {
    withTable("t") {
      createSimple("t")
      sql("ALTER TABLE t ALTER COLUMN o COMMENT 'c'")
      assert(types("t")("o") === simple)
      sql("ALTER TABLE t ALTER COLUMN o FIRST")
      assert(types("t")("o") === simple)
      sql("ALTER TABLE t ADD COLUMN p INT")
      assert(types("t")("o") === simple)
      sql("INSERT INTO t VALUES (object('a', 3, 'b', 'z'), 3, 5)")
      checkAnswer(sql("SELECT id, o.a, p FROM t"), Seq(Row(1, 1, null), Row(2, 2, null),
        Row(3, 3, 5)))
    }
  }

  test("ALTER TABLE: new OBJECT column") {
    withTable("t") {
      createSimple("t")
      sql("ALTER TABLE t ADD COLUMN p OBJECT<n INT>")
      assert(types("t")("p") === "object<n:int>")
      sql("ALTER TABLE t ADD COLUMNS (l ARRAY<OBJECT<k INT>> COMMENT 'c' FIRST, o.n OBJECT<x INT>)")
      checkStored(DeltaLog.forTable(spark, TableIdentifier("t")).dataPath.toString)
      assert(types("t")("l") === "array<object<k:int>>")
      assert(types("t")("o") === "object<a:int,b:string,n:object<x:int>>")
      sql("INSERT INTO t VALUES (array(object('k', 1)), 3, object('a', 3, 'b', 'z', 'n', " +
        "object('x', 9)), object('n', 7))")
      checkAnswer(sql("SELECT id, o.n.x, p.n, l[0].k FROM t"),
        Seq(Row(1, null, null, null), Row(2, null, null, null), Row(3, 9, 7, 1)))
    }
  }

  test("ALTER TABLE: other changes with an OBJECT") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, o OBJECT<a INT, b STRING>, s STRUCT<a: INT>) USING delta")
      sql("INSERT INTO t VALUES (1, object('a', 1, 'b', 'x'), named_struct('a', 1))")
      def check(): Unit = {
        checkStored(DeltaLog.forTable(spark, TableIdentifier("t")).dataPath.toString)
        assert(types("t").filter(_._1.length < 3).view.mapValues(identity).toMap.take(3) === Map(
          "id" -> "int", "o" -> simple, "s" -> "struct<a:int>"))
        checkAnswer(sql("SELECT id, o, s FROM t"), Row(1, Row(1, "x"), Row(1)))
      }
      Seq("ALTER COLUMN s TYPE OBJECT<a INT>", "ALTER COLUMN o TYPE STRUCT<a: INT, b: STRING>",
        "ALTER COLUMN o TYPE OBJECT<b STRING, a INT>",
        "REPLACE COLUMNS (id INT, o STRUCT<a: INT, b: STRING>, s STRUCT<a: INT>)",
        "REPLACE COLUMNS (id INT, o OBJECT<a INT, b STRING>, s OBJECT<a INT>)",
        "REPLACE COLUMNS (id INT, o OBJECT<b STRING, a INT>, s STRUCT<a: INT>)").foreach { c =>
        withClue(c)(intercept[AnalysisException](sql("ALTER TABLE t " + c)))
        check()
      }
      sql("ALTER TABLE t REPLACE COLUMNS (id INT COMMENT 'c', o OBJECT<a INT, b STRING>, " +
        "s STRUCT<a: INT>)")
      check()
    }
  }

  test("ALTER TABLE: attributes") {
    withTable("t") {
      createSimple("t")
      sql("ALTER TABLE t ADD COLUMN o.c INT")
      assert(types("t")("o") === "object<a:int,b:string,c:int>")
      checkAnswer(sql("SELECT id, o.c FROM t"), Seq(Row(1, null), Row(2, null)))
      sql("INSERT INTO t VALUES (3, object('a', 3, 'b', 'z', 'c', 4))")
      checkAnswer(sql("SELECT id, o.c FROM t"), Seq(Row(1, null), Row(2, null), Row(3, 4)))
      sql("ALTER TABLE t ALTER COLUMN o.c FIRST")
      assert(types("t")("o") === "object<c:int,a:int,b:string>")
      checkAnswer(sql("SELECT o.a, o.c FROM t WHERE id = 3"), Row(3, 4))
    }
  }

  Seq("name", "id").foreach { mode =>
    test(s"column mapping by $mode") {
      withTable("t") {
        createSimple("t", s"TBLPROPERTIES ('delta.columnMapping.mode' = '$mode')")
        checkAnswer(sql("SELECT o.a FROM t"), Seq(Row(1), Row(2)))
        checkAnswer(sql("SELECT * FROM t"), simpleRows)
      }
    }
  }

  test("column mapping by name, STRUCT") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, o STRUCT<a: INT, b: STRING>) USING delta " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      sql("INSERT INTO t VALUES (1, named_struct('a', 1, 'b', 'x'))")
      val path = DeltaLog.forTable(spark, TableIdentifier("t")).dataPath.toString
      checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x")))
      checkAnswer(sql(s"SELECT * FROM delta.`$path`"), Row(1, Row(1, "x")))
    }
  }

  test("column mapping: rename and drop attributes") {
    withTable("t") {
      createSimple("t", "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      sql("ALTER TABLE t RENAME COLUMN o TO q")
      assert(types("t")("q") === simple)
      sql("ALTER TABLE t RENAME COLUMN q.a TO z")
      assert(types("t")("q") === "object<z:int,b:string>")
      sql("ALTER TABLE t DROP COLUMN q.b")
      assert(types("t")("q") === "object<z:int>")
    }
  }

  test("history, time travel, RESTORE") {
    withTable("t") {
      createSimple("t")
      sql("DELETE FROM t")
      checkAnswer(sql("SELECT * FROM t VERSION AS OF 1"), simpleRows)
      sql("RESTORE TABLE t TO VERSION AS OF 1")
      checkAnswer(sql("SELECT * FROM t"), simpleRows)
      assert(types("t")("o") === simple)
    }
  }

  test("CLONE") {
    withTable("t", "t2") {
      createSimple("t")
      sql("CREATE TABLE t2 SHALLOW CLONE t")
      checkAnswer(sql("SELECT * FROM t2"), simpleRows)
      assert(types("t2")("o") === simple)
    }
  }

  test("change data feed") {
    withTable("t") {
      createSimple("t", "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      sql("UPDATE t SET o = object('a', 7, 'b', 'x') WHERE id = 1")
      val df = sql("SELECT id, o, _change_type FROM table_changes('t', 2)")
      assert(df.schema("o").dataType.simpleString === simple)
      checkAnswer(df, Seq(Row(1, Row(1, "x"), "update_preimage"),
        Row(1, Row(7, "x"), "update_postimage")))
    }
  }

  /** Makes the column `o` an OBJECT or a STRUCT by changing only the table schema. */
  private def changeMarker(table: String, toObject: Boolean): Unit = {
    val txn = DeltaLog.forTable(spark, TableIdentifier(table)).startTransaction()
    val schema = StructType(txn.metadata.schema.map { f =>
      val builder = new MetadataBuilder().withMetadata(f.metadata).remove("__OBJECTS")
      if (f.name == "o" && toObject) builder.putStringArray("__OBJECTS", Array(""))
      f.copy(metadata = builder.build())
    })
    txn.updateMetadata(txn.metadata.copy(schemaString = schema.json))
    txn.commit(Nil, DeltaOperations.ManualUpdate)
  }

  private def value(isObject: Boolean, a: Int, b: String): String =
    if (isObject) s"object('a', $a, 'b', '$b')" else s"named_struct('a', $a, 'b', '$b')"

  private def typeName(isObject: Boolean): String =
    if (isObject) simple else "struct<a:int,b:string>"

  private def createBeforeChange(toObject: Boolean): Unit = {
    sql(s"CREATE TABLE t (id INT, o ${typeName(!toObject).replace(":", " ")}) USING delta " +
      "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
    sql(s"INSERT INTO t VALUES (1, ${value(!toObject, 1, "x")})")
  }

  test("table feature") {
    withTable("t", "t2") {
      def supported(t: String): Boolean = DeltaLog.forTable(spark, TableIdentifier(t)).update()
        .protocol.writerFeatureNames.contains("objectType-dev")
      createSimple("t")
      assert(supported("t"))
      sql("CREATE TABLE t2 (id INT, s STRUCT<a INT>) USING delta")
      assert(!supported("t2"))
      sql("ALTER TABLE t2 ADD COLUMN l ARRAY<OBJECT<a INT>>")
      assert(supported("t2"))
      assert(DeltaLog.forTable(spark, TableIdentifier("t2")).update().protocol
        .readerFeatureNames.isEmpty)
    }
  }

  Seq(true, false).foreach { toObject =>
    val change = s"change to ${if (toObject) "OBJECT" else "STRUCT"}"

    test(s"change data feed across a $change") {
      withTable("t") {
        createBeforeChange(toObject)
        changeMarker("t", toObject)
        sql(s"INSERT INTO t VALUES (2, ${value(toObject, 2, "y")})")
        sql(s"UPDATE t SET o = ${value(toObject, 7, "z")} WHERE id = 1")
        // All rows have the current type, also those from before the change.
        val first = Row(1, Row(1, "x"), "insert")
        val rest = Seq(Row(2, Row(2, "y"), "insert"), Row(1, Row(1, "x"), "update_preimage"),
          Row(1, Row(7, "z"), "update_postimage"))
        Seq("1" -> (first +: rest), "1, 1" -> Seq(first), "2" -> rest).foreach {
          case (range, expected) =>
            val df = sql(s"SELECT id, o, _change_type FROM table_changes('t', $range)")
            assert(df.schema("o").dataType.simpleString === typeName(toObject), range)
            checkAnswer(df, expected)
        }
        // Time travel uses the schema of the version.
        val old = sql("SELECT * FROM t VERSION AS OF 1")
        assert(old.schema("o").dataType.simpleString === typeName(!toObject))
        checkAnswer(old, Row(1, Row(1, "x")))
      }
    }

    test(s"change data feed with a $change and data in the same commit") {
      withTable("t") {
        createBeforeChange(toObject)
        sql(s"SELECT 1 AS id, ${value(toObject, 1, "x")} AS o").write.format("delta")
          .mode("overwrite").option("overwriteSchema", "true").saveAsTable("t")
        val df = sql("SELECT id, o, _change_type FROM table_changes('t', 2)")
        assert(df.schema("o").dataType.simpleString === typeName(toObject))
        checkAnswer(df, Seq("delete", "insert").map(Row(1, Row(1, "x"), _)))
      }
    }

    Seq(true, false).foreach { cdf =>
      test(s"streaming across a $change, change data feed = $cdf") {
        withTable("t") {
          withTempDir { dir =>
            createBeforeChange(toObject)
            val seen = scala.collection.mutable.Buffer.empty[(String, Row)]
            def start(checkpoint: String): org.apache.spark.sql.streaming.StreamingQuery = {
              val addRows = (df: org.apache.spark.sql.DataFrame, _: Long) => {
                val dataType = df.schema("o").dataType.simpleString
                val rows = df.select("id", "o").collect()
                seen.synchronized(seen ++= rows.map(dataType -> _))
                ()
              }
              spark.readStream.option("readChangeFeed", cdf.toString)
                .option("startingVersion", "0").table("t")
                .writeStream.option("checkpointLocation", s"$dir/$checkpoint")
                .foreachBatch(addRows).start()
            }
            def take(): Seq[(String, Row)] = {
              val res = seen.toList
              seen.clear()
              res
            }
            val q = start("1")
            try {
              q.processAllAvailable()
              assert(take() === Seq(typeName(!toObject) -> Row(1, Row(1, "x"))))
              changeMarker("t", toObject)
              sql(s"INSERT INTO t VALUES (2, ${value(toObject, 2, "y")})")
              // The type of a running stream is fixed.
              val e = intercept[org.apache.spark.sql.streaming.StreamingQueryException](
                q.processAllAvailable())
              assert(e.getMessage.contains("DELTA_SCHEMA_CHANGED"), e.getMessage)
              assert(take().isEmpty)
            } finally q.stop()
            // It continues with the new type after a restart.
            val restarted = start("1")
            try restarted.processAllAvailable() finally restarted.stop()
            assert(take() === Seq(typeName(toObject) -> Row(2, Row(2, "y"))))
            // A new stream returns the rows from before the change with the new type.
            val fromStart = start("2")
            try fromStart.processAllAvailable() finally fromStart.stop()
            assert(take().sortBy(_._2.getInt(0)) === Seq(
              typeName(toObject) -> Row(1, Row(1, "x")), typeName(toObject) -> Row(2, Row(2, "y"))))
          }
        }
      }
    }
  }

  test("streaming read and write") {
    withTable("t", "t2") {
      createSimple("t")
      sql("CREATE TABLE t2 (id INT, o OBJECT<a INT, b STRING>) USING delta")
      withTempDir { dir =>
        val df = spark.readStream.table("t")
        val q = df.writeStream.format("delta").option("checkpointLocation", dir.getCanonicalPath)
          .toTable("t2")
        try q.processAllAvailable() finally q.stop()
        checkAnswer(sql("SELECT * FROM t2"), simpleRows)
        assert(types("t2")("o") === simple)
      }
    }
  }

  test("streaming source has the OBJECT type") {
    withTable("t") {
      createSimple("t")
      assert(spark.readStream.table("t").schema("o").dataType.simpleString === simple)
    }
  }

  private def withPath(f: String => Unit): Unit = withTempDir(d => f(d.getCanonicalPath + "/t"))

  private def checkStored(path: String): Unit = {
    val metadata = DeltaLog.forTable(spark, path).update().metadata
    assert(!metadata.schemaString.contains("\"object\""), metadata.schemaString)
    assert(metadata.schemaString.contains("__OBJECTS"), metadata.schemaString)
    assert(!metadata.schemaString.contains("\"__OBJECTS\":[]"), metadata.schemaString)
  }

  private def obj(select: String): org.apache.spark.sql.DataFrame = sql("SELECT " + select)

  test("path: append, wrong names, STRUCT, mergeSchema") {
    withPath { path =>
      obj("1 AS id, object('a', 1, 'b', 'x') AS o").write.format("delta").save(path)
      checkStored(path)
      def append(select: String, merge: Boolean = false): Unit = obj(select).write.format("delta")
        .mode("append").option("mergeSchema", merge.toString).save(path)
      append("2 AS id, object('a', 2, 'b', 'y') AS o")
      Seq(true, false).foreach { merge =>
        intercept[AnalysisException](append("3 AS id, object('b', 'y', 'a', 3) AS o", merge))
        intercept[AnalysisException](append("3 AS id, object('A', 3, 'b', 'y') AS o", merge))
        intercept[AnalysisException](append("3 AS id, object('a', 3) AS o", merge))
        intercept[AnalysisException](append("3 AS id, object('a', 3, 'b', '', 'c', 1) AS o", merge))
        intercept[AnalysisException](append("3 AS id, named_struct('a', 3, 'b', 'y') AS o", merge))
      }
      append("3 AS id, object('a', 3, 'b', 'z') AS o, array(object('k', 1)) AS l", merge = true)
      checkStored(path)
      val df = spark.read.format("delta").load(path)
      assert(df.schema("o").dataType.simpleString === simple)
      assert(df.schema("l").dataType.simpleString === "array<object<k:int>>")
      checkAnswer(df, Seq(Row(1, Row(1, "x"), null), Row(2, Row(2, "y"), null),
        Row(3, Row(3, "z"), Seq(Row(1)))))
      obj("object('z', 1) AS o").write.format("delta").mode("overwrite")
        .option("overwriteSchema", "true").save(path)
      checkStored(path)
      checkAnswer(spark.read.format("delta").load(path), Row(Row(1)))
    }
  }

  test("path: streaming to and from") {
    withPath { path =>
      withPath { target =>
        obj("1 AS id, object('a', 1, 'b', 'x') AS o").write.format("delta").save(path)
        def run(expr: String*): Unit = {
          val q = spark.readStream.format("delta").load(path).selectExpr(expr: _*)
            .writeStream.format("delta").option("mergeSchema", "true")
            .option("checkpointLocation", target + "-" + expr.length).start(target)
          try q.processAllAvailable() finally q.stop()
        }
        run("*")
        checkStored(target)
        run("id", "o", "array(o) AS l")
        checkStored(target)
        checkAnswer(spark.read.format("delta").load(target),
          Seq(Row(1, Row(1, "x"), null), Row(1, Row(1, "x"), Seq(Row(1, "x")))))
        intercept[Exception](run("id", "object('b', 'x', 'a', 1) AS o", "array(o) AS l", "1 AS z"))
        intercept[Exception](run("id", "named_struct('a', 1, 'b', 'x') AS o", "1 AS z", "2 AS y",
          "3 AS x"))
      }
    }
  }

  test("CHECK with an OBJECT value") {
    withTable("t") {
      createSimple("t")
      sql("ALTER TABLE t ADD CONSTRAINT k CHECK (o <> object('a', 0, 'b', 'x'))")
      sql("INSERT INTO t VALUES (3, object('a', 3, 'b', 'x'))")
      sql("UPDATE t SET o.a = 4 WHERE id = 3")
      Seq("INSERT INTO t VALUES (3, object('a', 0, 'b', 'x'))", "UPDATE t SET o.a = 0 WHERE id = 1")
        .foreach { s =>
          val e = intercept[Exception](sql(s))
          assert(e.getMessage.contains("DELTA_VIOLATE_CONSTRAINT"), e.getMessage)
        }
    }
  }

  test("VARCHAR and CHAR attributes") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, o OBJECT<v VARCHAR(2), c CHAR(3)>, " +
        "l ARRAY<OBJECT<v VARCHAR(2)>>) USING delta")
      sql("INSERT INTO t VALUES (1, object('v', 'ab', 'c', 'a'), array(object('v', 'x')))")
      checkAnswer(sql("SELECT * FROM t"), Row(1, Row("ab", "a  "), Seq(Row("x"))))
      Seq("INSERT INTO t VALUES (1, object('v', 'abc', 'c', 'a'), NULL)",
        "INSERT INTO t VALUES (1, NULL, array(object('v', 'abc')))",
        "UPDATE t SET o.v = 'abc'").foreach(s => withClue(s)(intercept[Exception](sql(s))))
      sql("UPDATE t SET o.c = 'b'")
      checkAnswer(sql("SELECT o FROM t"), Row(Row("ab", "b  ")))
    }
  }

  test("type widening of an attribute") {
    withTable("t") {
      createSimple("t", "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
      sql("ALTER TABLE t ALTER COLUMN o.a TYPE BIGINT")
      assert(types("t")("o") === "object<a:bigint,b:string>")
      sql("INSERT INTO t VALUES (3, object('a', 3000000000, 'b', 'z'))")
      checkAnswer(sql("SELECT o.a FROM t"), Seq(Row(1L), Row(2L), Row(3000000000L)))
      checkAnswer(sql("SELECT id FROM t WHERE o.a = 3000000000"), Row(3))
      // Only ALTER TABLE changes the type of an attribute.
      withTable("s") {
        createSimple("s", "TBLPROPERTIES ('delta.enableTypeWidening' = 'true')")
        intercept[AnalysisException](spark.table("t").write.format("delta").mode("append")
          .option("mergeSchema", "true").save(
            DeltaLog.forTable(spark, TableIdentifier("s")).dataPath.toString))
        assert(types("s")("o") === simple)
      }
    }
  }

  test("void attribute") {
    withPath { path =>
      obj("1 AS id, object('a', NULL, 'b', 1) AS o").write.format("delta").save(path)
      checkAnswer(spark.read.format("delta").load(path), Row(1, Row(null, 1)))
    }
  }

  test("generated column with an OBJECT value") {
    withTable("t") {
      sql("CREATE TABLE t (id INT, o OBJECT<a INT>, g OBJECT<a INT> GENERATED ALWAYS AS (o), " +
        "h BOOLEAN GENERATED ALWAYS AS (o = object('a', 1))) USING delta")
      sql("INSERT INTO t (id, o) VALUES (1, object('a', 1))")
      sql("UPDATE t SET o.a = 2")
      checkAnswer(sql("SELECT * FROM t"), Row(1, Row(2), Row(2), false))
    }
  }

  test("MERGE WITH SCHEMA EVOLUTION") {
    withTable("t", "s") {
      createSimple("t")
      sql("CREATE TABLE s USING delta AS SELECT 2 AS id, object('a', 20, 'b', 'n') AS o, " +
        "object('k', 1) AS p")
      sql("MERGE WITH SCHEMA EVOLUTION INTO t USING s ON t.id = s.id " +
        "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
      checkStored(DeltaLog.forTable(spark, TableIdentifier("t")).dataPath.toString)
      checkAnswer(sql("SELECT * FROM t"),
        Seq(Row(1, Row(1, "x"), null), Row(2, Row(20, "n"), Row(1))))
      sql("CREATE OR REPLACE TABLE s USING delta AS SELECT 2 AS id, " +
        "object('a', 21, 'b', 'n', 'c', 1) AS o, object('k', 1) AS p")
      intercept[AnalysisException](
        sql("MERGE WITH SCHEMA EVOLUTION INTO t USING s ON t.id = s.id " +
          "WHEN MATCHED THEN UPDATE SET *"))
      assert(types("t")("o") === simple)
    }
  }

  Seq("none", "name", "id").foreach { mode =>
    test(s"nested OBJECTs, column mapping $mode") {
      withTable("t") {
        sql("CREATE TABLE t (id INT, o OBJECT<a INT, s STRUCT<n: OBJECT<x INT>>>, " +
          "l ARRAY<OBJECT<k INT, m MAP<STRING, OBJECT<v INT>>>>) USING delta " +
          s"TBLPROPERTIES ('delta.columnMapping.mode' = '$mode', " +
          "'delta.enableChangeDataFeed' = 'true')")
        def value(i: Int): String = s"($i, object('a', $i, 's', named_struct('n', " +
          s"object('x', $i))), array(object('k', $i, 'm', map('p', object('v', $i)))))"
        def row(i: Int, x: Int): Row =
          Row(i, Row(i, Row(Row(x))), Seq(Row(i, Map("p" -> Row(i)))))
        sql(s"INSERT INTO t VALUES ${value(1)}")
        sql(s"INSERT INTO t VALUES ${value(2)}")
        checkAnswer(sql("SELECT * FROM t"), Seq(row(1, 1), row(2, 2)))
        checkAnswer(sql("SELECT id FROM t WHERE o.s.n.x = 2"), Row(2))
        checkAnswer(sql("SELECT l[0].m['p'].v FROM t WHERE o.a > 1"), Row(2))
        sql("UPDATE t SET o.s.n.x = 5 WHERE o.a = 1")
        checkAnswer(sql("SELECT * FROM t"), Seq(row(1, 5), row(2, 2)))
        checkAnswer(sql("SELECT id FROM t WHERE o.s.n.x = 5"), Row(1))
        sql(s"INSERT INTO t REPLACE WHERE id = 2 VALUES ${value(2)}")
        checkAnswer(sql("SELECT id, o.s.n.x, _change_type FROM table_changes('t', 3, 3)"),
          Seq(Row(1, 1, "update_preimage"), Row(1, 5, "update_postimage")))
        checkAnswer(sql("SELECT o.a, _change_type FROM table_changes('t', 4, 4)"),
          Seq(Row(2, "delete"), Row(2, "insert")))
        // Every file has statistics for the attributes.
        DeltaLog.forTable(spark, TableIdentifier("t")).update().allFiles.collect().foreach { f =>
          assert("\"minValues\":\\{\"[^\"]+\":[0-9]+,\"[^\"]+\":\\{".r.findFirstIn(f.stats)
            .isDefined, f.stats)
        }
      }
    }
  }

  Seq("OBJECT<a INT, b STRING>" -> "object",
    "STRUCT<a: INT, b: STRING>" -> "named_struct").foreach { case (tpe, f) =>
    test(s"DEFAULT, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o $tpe DEFAULT $f('a', 1, 'b', 'x')) USING delta " +
          "TBLPROPERTIES ('delta.feature.allowColumnDefaults' = 'supported')")
        sql("INSERT INTO t (id) VALUES (1)")
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x")))
      }
    }

    test(s"generated from a field, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o $tpe, g INT GENERATED ALWAYS AS (o.a)) USING delta")
        sql(s"INSERT INTO t (id, o) VALUES (1, $f('a', 1, 'b', 'x'))")
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x"), 1))
      }
    }

    test(s"CHECK, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o $tpe) USING delta")
        sql("ALTER TABLE t ADD CONSTRAINT k CHECK (o.a > 0)")
        sql(s"INSERT INTO t VALUES (1, $f('a', 1, 'b', 'x'))")
        intercept[Exception](sql(s"INSERT INTO t VALUES (1, $f('a', 0, 'b', 'x'))"))
        intercept[Exception](sql("UPDATE t SET o.a = 0"))
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x")))
      }
    }

    test(s"NOT NULL field, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o ${tpe.replace("INT", "INT NOT NULL")}) USING delta")
        sql(s"INSERT INTO t VALUES (1, $f('a', 1, 'b', 'x'))")
        val e = intercept[Exception](
          sql(s"INSERT INTO t VALUES (1, $f('a', CAST(NULL AS INT), 'b', 'x'))"))
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x")))
      }
    }

    test(s"new field with mergeSchema, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o $tpe) USING delta")
        def append(): Unit = sql(s"SELECT 3 AS id, $f('a', 3, 'b', 'z', 'c', 4) AS o")
          .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("t")
        if (f == "object") {
          // The attributes are part of the type, so an OBJECT does not get new ones.
          val e = intercept[AnalysisException](append())
          assert(types("t")("o") === simple)
        } else {
          append()
          checkAnswer(sql("SELECT o.c FROM t"), Row(4))
        }
      }
    }
  }

  test("OPTIMIZE, checkpoint, data skipping") {
    withTable("t") {
      createSimple("t")
      sql("INSERT INTO t VALUES (3, object('a', 3, 'b', 'z'))")
      sql("OPTIMIZE t")
      sql("OPTIMIZE t ZORDER BY (o.a)")
      DeltaLog.forTable(spark, TableIdentifier("t")).checkpoint()
      DeltaLog.clearCache()
      checkAnswer(sql("SELECT id FROM t WHERE o.a = 3"), Row(3))
      assert(types("t")("o") === simple)
    }
  }

  test("reading as a STRUCT with the feature disabled") {
    withTable("t") {
      createSimple("t")
      withSQLConf("spark.sql.objectType.enabled" -> "false") {
        checkAnswer(sql("SELECT * FROM t"), simpleRows)
        assert(types("t")("o") === simple)
      }
    }
  }
}
