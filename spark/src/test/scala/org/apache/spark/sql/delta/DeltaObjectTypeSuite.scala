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

/** OBJECT columns in Delta tables, without any support for the type in Delta. */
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
      logWarning("SCHEMA STRING " + schemaString("t"))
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
        val file = DeltaLog.forTable(spark, TableIdentifier("t")).update().allFiles.head()
        val path = DeltaLog.forTable(spark, TableIdentifier("t")).dataPath.toString
        logWarning("PARQUET " + spark.read.parquet(s"$path/${file.path}".replace("%25", "%")).schema.json)
        logWarning("SCHEMA STRING " + schemaString("t"))
        logWarning("RAW DATA " + spark.read.parquet(s"$path/${file.path}".replace("%25", "%"))
          .collect().mkString(","))
        logWarning("STATS " + file.stats)
        logWarning("BY PATH " + sql(s"SELECT * FROM delta.`$path`").collect().mkString(","))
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
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x")))
      }
    }

    test(s"NOT NULL field, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o ${tpe.replace("INT", "INT NOT NULL")}) USING delta")
        sql(s"INSERT INTO t VALUES (1, $f('a', 1, 'b', 'x'))")
        val e = intercept[Exception](
          sql(s"INSERT INTO t VALUES (1, $f('a', CAST(NULL AS INT), 'b', 'x'))"))
        logWarning("NOT NULL ERROR " + e.getMessage)
        checkAnswer(sql("SELECT * FROM t"), Row(1, Row(1, "x")))
      }
    }

    test(s"new field with mergeSchema, $f") {
      withTable("t") {
        sql(s"CREATE TABLE t (id INT, o $tpe) USING delta")
        sql(s"SELECT 3 AS id, $f('a', 3, 'b', 'z', 'c', 4) AS o")
          .write.format("delta").mode("append").option("mergeSchema", "true").saveAsTable("t")
        checkAnswer(sql("SELECT o.c FROM t"), Row(4))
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
