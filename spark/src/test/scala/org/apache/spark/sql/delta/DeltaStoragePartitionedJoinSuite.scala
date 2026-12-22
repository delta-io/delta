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

package org.apache.spark.sql.delta

import java.sql.Date
import java.util.Collections

import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.v2.{DeltaBatchScan, DeltaScanBuilder}

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.physical.RangePartitioning
import org.apache.spark.sql.connector.read.partitioning.UnknownPartitioning
import org.apache.spark.sql.execution.SparkPlan
import org.apache.spark.sql.execution.datasources.v2.BatchScanExec
import org.apache.spark.sql.execution.exchange.ShuffleExchangeExec
import org.apache.spark.sql.execution.joins.BroadcastHashJoinExec
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.EqualTo
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Test suite for Delta Lake Storage-Partitioned Join (SPJ).
 * Follows patterns from Apache Iceberg's `TestStoragePartitionedJoins`.
 */
class DeltaStoragePartitionedJoinSuite extends QueryTest
  with SharedSparkSession
  with DeltaSQLCommandTest {

  import testImplicits._

  private def withSPJConf[T](enabled: Boolean)(f: => T): T = {
    withSQLConf(
      SQLConf.V2_BUCKETING_ENABLED.key -> enabled.toString,
      SQLConf.V2_BUCKETING_PUSH_PART_VALUES_ENABLED.key -> "true",
      SQLConf.REQUIRE_ALL_CLUSTER_KEYS_FOR_CO_PARTITION.key -> "false",
      SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "-1",
      SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false",
      DeltaSQLConf.DELTA_STORAGE_PARTITIONED_JOIN_ENABLED.key -> enabled.toString
    )(f)
  }

  private def batchScans(plan: SparkPlan): Seq[BatchScanExec] =
    plan.collect { case b: BatchScanExec => b }

  /** Shuffles introduced for joins/aggregations, i.e. excluding range shuffles for ORDER BY. */
  private def joinShuffles(plan: SparkPlan): Seq[ShuffleExchangeExec] = plan.collect {
    case s: ShuffleExchangeExec if !s.outputPartitioning.isInstanceOf[RangePartitioning] => s
  }

  private def assertSPJPlan(query: DataFrame, expectSPJ: Boolean): Unit = {
    val executedPlan = query.queryExecution.executedPlan
    val shuffles = joinShuffles(executedPlan)
    if (expectSPJ) {
      val scans = batchScans(executedPlan)
      assert(scans.nonEmpty, "Expected BatchScanExec when SPJ is enabled")
      assert(scans.forall(_.scan.isInstanceOf[DeltaBatchScan]),
        "All scans should be DeltaBatchScan instances")
      assert(shuffles.isEmpty, s"Expected 0 join shuffle exchanges with SPJ, but found: $shuffles")
    } else {
      assert(shuffles.nonEmpty, "Expected join shuffle exchanges when SPJ is not applicable")
    }
  }

  test("Delta Storage-Partitioned Join eliminates shuffle exchange on single partition key") {
    withTable("t1", "t2") {
      val df1 = Seq((1, "a", "p1"), (2, "b", "p2"), (3, "c", "p3")).toDF("id", "val1", "part")
      val df2 = Seq((1, "x", "p1"), (2, "y", "p2"), (3, "z", "p3")).toDF("id", "val2", "part")

      df1.write.format("delta").partitionBy("part").saveAsTable("t1")
      df2.write.format("delta").partitionBy("part").saveAsTable("t2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t1.val1, t2.val2, t1.part FROM t1 JOIN t2 ON t1.part = t2.part")

        checkAnswer(
          query,
          Seq((1, "a", "x", "p1"), (2, "b", "y", "p2"), (3, "c", "z", "p3"))
            .toDF("id", "val1", "val2", "part")
        )
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("SPJ with multiple partition keys (composite partition)") {
    withTable("t_comp1", "t_comp2") {
      val df1 = Seq(
        (1, "p1", 2026, "v1"),
        (2, "p2", 2026, "v2"),
        (3, "p1", 2025, "v3")
      ).toDF("id", "dept", "yr", "val1")

      val df2 = Seq(
        (10, "p1", 2026, "x1"),
        (20, "p2", 2026, "x2"),
        (30, "p1", 2025, "x3")
      ).toDF("id", "dept", "yr", "val2")

      df1.write.format("delta").partitionBy("dept", "yr").saveAsTable("t_comp1")
      df2.write.format("delta").partitionBy("dept", "yr").saveAsTable("t_comp2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          """SELECT t1.id, t2.id, t1.dept, t1.yr
            |FROM t_comp1 t1 JOIN t_comp2 t2
            |ON t1.dept = t2.dept AND t1.yr = t2.yr
            |""".stripMargin)

        checkAnswer(
          query,
          Seq(
            (1, 10, "p1", 2026),
            (2, 20, "p2", 2026),
            (3, 30, "p1", 2025)
          ).toDF("id1", "id2", "dept", "yr")
        )
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("SPJ with mismatched/disjoint partition values (pushPartValues)") {
    withTable("t_sparse1", "t_sparse2") {
      // t_sparse1 has p1, p2
      val df1 = Seq((1, "p1"), (2, "p2")).toDF("id", "part")
      // t_sparse2 has p2, p3 (p1 missing on side 2, p3 missing on side 1)
      val df2 = Seq((2, "p2"), (3, "p3")).toDF("id", "part")

      df1.write.format("delta").partitionBy("part").saveAsTable("t_sparse1")
      df2.write.format("delta").partitionBy("part").saveAsTable("t_sparse2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_sparse1 t1 " +
            "INNER JOIN t_sparse2 t2 ON t1.part = t2.part")

        checkAnswer(query, Seq((2, 2, "p2")).toDF("id1", "id2", "part"))
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("SPJ with multiple files per partition") {
    withTable("t_multi1", "t_multi2") {
      // Append twice to create multiple files in each partition
      val dfA1 = Seq((1, "a", "p1"), (2, "b", "p2")).toDF("id", "val", "part")
      val dfA2 = Seq((3, "c", "p1"), (4, "d", "p2")).toDF("id", "val", "part")
      dfA1.write.format("delta").partitionBy("part").saveAsTable("t_multi1")
      dfA2.write.format("delta").mode("append").partitionBy("part").saveAsTable("t_multi1")

      val dfB1 = Seq((10, "x", "p1"), (20, "y", "p2")).toDF("id", "val", "part")
      val dfB2 = Seq((30, "z", "p1"), (40, "w", "p2")).toDF("id", "val", "part")
      dfB1.write.format("delta").partitionBy("part").saveAsTable("t_multi2")
      dfB2.write.format("delta").mode("append").partitionBy("part").saveAsTable("t_multi2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_multi1 t1 JOIN t_multi2 t2 ON t1.part = t2.part")

        val expected = Seq(
          (1, 10, "p1"), (1, 30, "p1"), (3, 10, "p1"), (3, 30, "p1"),
          (2, 20, "p2"), (2, 40, "p2"), (4, 20, "p2"), (4, 40, "p2")
        ).toDF("id1", "id2", "part")

        checkAnswer(query, expected)
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("SPJ with typed partition columns: Date and Integer") {
    withTable("t_date1", "t_date2") {
      val d1 = Date.valueOf("2026-01-01")
      val d2 = Date.valueOf("2026-06-01")

      val df1 = Seq((1, 100, d1), (2, 200, d2)).toDF("id", "category", "date_col")
      val df2 = Seq((10, 100, d1), (20, 200, d2)).toDF("other_id", "category", "date_col")

      df1.write.format("delta").partitionBy("date_col", "category").saveAsTable("t_date1")
      df2.write.format("delta").partitionBy("date_col", "category").saveAsTable("t_date2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          """SELECT t1.id, t2.other_id, t1.category, t1.date_col
            |FROM t_date1 t1 JOIN t_date2 t2
            |ON t1.date_col = t2.date_col AND t1.category = t2.category
            |""".stripMargin)

        checkAnswer(
          query,
          Seq((1, 10, 100, d1), (2, 20, 200, d2)).toDF("id", "other_id", "category", "date_col"))
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("SPJ with Timestamp partition column returns the same values as V1") {
    withTable("t_ts") {
      sql("CREATE TABLE t_ts (id INT, ts TIMESTAMP) USING delta PARTITIONED BY (ts)")
      sql("INSERT INTO t_ts VALUES (1, TIMESTAMP'2026-01-01 10:00:00'), " +
        "(2, TIMESTAMP'2026-06-01 23:59:59')")
      val expected = sql("SELECT * FROM t_ts").collect().toSeq

      withSPJConf(enabled = true) {
        val query = sql("SELECT * FROM t_ts")
        checkAnswer(query, expected)
        assert(batchScans(query.queryExecution.executedPlan).nonEmpty)
      }
    }
  }

  test("Partition values are read from the Delta log when not materialized in Parquet files") {
    withTable("t_nomat1", "t_nomat2") {
      Seq("t_nomat1", "t_nomat2").foreach { t =>
        sql(s"CREATE TABLE $t (part STRING, id INT, v STRING) USING delta PARTITIONED BY (part) " +
          "TBLPROPERTIES ('delta.writePartitionColumnsToParquet' = 'false')")
      }
      sql("INSERT INTO t_nomat1 VALUES ('a', 1, 'x'), ('b', 2, 'y')")
      sql("INSERT INTO t_nomat2 VALUES ('a', 10, 'p'), ('b', 20, 'q')")

      withSPJConf(enabled = true) {
        checkAnswer(sql("SELECT * FROM t_nomat1"), Seq(Row("a", 1, "x"), Row("b", 2, "y")))
        checkAnswer(sql("SELECT id, part FROM t_nomat1"), Seq(Row(1, "a"), Row(2, "b")))
        val query = sql(
          "SELECT t1.id, t2.id, t1.part FROM t_nomat1 t1 JOIN t_nomat2 t2 ON t1.part = t2.part")
        checkAnswer(query, Seq(Row(1, 10, "a"), Row(2, 20, "b")))
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("Partition column that is not the last column in the schema") {
    withTable("t_order") {
      sql("CREATE TABLE t_order (part STRING, id INT, v STRING) USING delta PARTITIONED BY (part)")
      sql("INSERT INTO t_order VALUES ('a', 1, 'x'), ('b', 2, 'y')")

      withSPJConf(enabled = true) {
        val query = sql("SELECT * FROM t_order")
        checkAnswer(query, Seq(Row("a", 1, "x"), Row("b", 2, "y")))
        assert(batchScans(query.queryExecution.executedPlan).nonEmpty)
        checkAnswer(sql("SELECT id, part FROM t_order"), Seq(Row(1, "a"), Row(2, "b")))
        checkAnswer(sql("SELECT v FROM t_order WHERE id = 2"), Seq(Row("y")))
        checkAnswer(sql("SELECT part FROM t_order"), Seq(Row("a"), Row("b")))
        checkAnswer(sql("SELECT count(*) FROM t_order"), Row(2L))
      }
    }
  }

  test("Time travel reads the requested version") {
    withTable("t_tt") {
      sql("CREATE TABLE t_tt (id INT, part STRING) USING delta PARTITIONED BY (part)")
      sql("INSERT INTO t_tt VALUES (1, 'a')")
      sql("INSERT INTO t_tt VALUES (2, 'b')")

      withSPJConf(enabled = true) {
        checkAnswer(sql("SELECT * FROM t_tt VERSION AS OF 1"), Seq(Row(1, "a")))
        checkAnswer(spark.read.option("versionAsOf", "1").table("t_tt"), Seq(Row(1, "a")))
        checkAnswer(sql("SELECT * FROM t_tt"), Seq(Row(1, "a"), Row(2, "b")))
      }
    }
  }

  test("DML on partitioned tables works with SPJ enabled") {
    withTable("t_dml", "t_src") {
      sql("CREATE TABLE t_dml (id INT, part STRING) USING delta PARTITIONED BY (part)")
      sql("CREATE TABLE t_src (id INT, part STRING) USING delta PARTITIONED BY (part)")
      sql("INSERT INTO t_dml VALUES (1, 'a'), (2, 'b')")
      sql("INSERT INTO t_src VALUES (2, 'b'), (3, 'c')")

      withSPJConf(enabled = true) {
        sql("UPDATE t_dml SET id = 10 WHERE part = 'a'")
        sql("DELETE FROM t_dml WHERE id = 2")
        sql("MERGE INTO t_dml t USING t_src s ON t.part = s.part " +
          "WHEN MATCHED THEN UPDATE SET * WHEN NOT MATCHED THEN INSERT *")
        sql("INSERT INTO t_dml SELECT * FROM t_src WHERE part = 'c'")
        checkAnswer(sql("SELECT * FROM t_dml"),
          Seq(Row(10, "a"), Row(2, "b"), Row(3, "c"), Row(3, "c")))
      }
    }
  }

  test("Incompatible partition columns fall back to shuffle") {
    withTable("t_incompat1", "t_incompat2") {
      val df1 = Seq((1, "p1", "other")).toDF("id", "part1", "part2")
      val df2 = Seq((1, "p1", "other")).toDF("id", "part1", "part2")

      // t_incompat1 partitioned by part1, t_incompat2 partitioned by part2
      df1.write.format("delta").partitionBy("part1").saveAsTable("t_incompat1")
      df2.write.format("delta").partitionBy("part2").saveAsTable("t_incompat2")

      withSPJConf(enabled = true) {
        // t2 is NOT partitioned by part1, so SPJ cannot eliminate shuffles
        val query = spark.sql(
          "SELECT t1.id, t2.id FROM t_incompat1 t1 JOIN t_incompat2 t2 ON t1.part1 = t2.part1")

        checkAnswer(query, Seq((1, 1)).toDF("id1", "id2"))
        assertSPJPlan(query, expectSPJ = false)
      }
    }
  }

  test("One side unpartitioned falls back to shuffle") {
    withTable("t_part", "t_unpart") {
      val df1 = Seq((1, "p1"), (2, "p2")).toDF("id", "part")
      val df2 = Seq((1, "p1"), (2, "p2")).toDF("id", "part")

      df1.write.format("delta").partitionBy("part").saveAsTable("t_part")
      df2.write.format("delta").saveAsTable("t_unpart") // unpartitioned

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id FROM t_part t1 JOIN t_unpart t2 ON t1.part = t2.part")

        checkAnswer(query, Seq((1, 1), (2, 2)).toDF("id1", "id2"))
        assertSPJPlan(query, expectSPJ = false)
      }
    }
  }

  test("Empty partitioned table in SPJ falls back to shuffle without error") {
    withTable("t_empty1", "t_empty2") {
      val df1 = Seq((1, "p1"), (2, "p2")).toDF("id", "part")
      df1.write.format("delta").partitionBy("part").saveAsTable("t_empty1")

      // Empty table with same partition schema
      spark.createDataFrame(sparkContext.emptyRDD[Row], df1.schema)
        .write.format("delta").partitionBy("part").saveAsTable("t_empty2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id FROM t_empty1 t1 JOIN t_empty2 t2 ON t1.part = t2.part")

        // Like Iceberg (testJoinsWithEmptyTable), empty tables cannot co-partition and safely
        // fall back to shuffle while producing correct empty results.
        assert(query.collect().isEmpty)
        assertSPJPlan(query, expectSPJ = false)
      }
    }
  }

  test("Fallback to V1 reader when SPJ is disabled") {
    withTable("t_v1") {
      val df = Seq((1, "p1"), (2, "p2")).toDF("id", "part")
      df.write.format("delta").partitionBy("part").saveAsTable("t_v1")

      withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_STORAGE_PARTITIONED_JOIN_ENABLED.key -> "false"
      ) {
        val query = spark.sql("SELECT * FROM t_v1")
        checkAnswer(query, Seq((1, "p1"), (2, "p2")).toDF("id", "part"))
        assert(batchScans(query.queryExecution.executedPlan).isEmpty,
          "Should not use BatchScanExec when SPJ is disabled")
      }
    }
  }

  test("Fallback to V1 reader when Spark V2 bucketing is disabled") {
    withTable("t_v1_bucketing") {
      val df = Seq((1, "p1"), (2, "p2")).toDF("id", "part")
      df.write.format("delta").partitionBy("part").saveAsTable("t_v1_bucketing")

      withSQLConf(
        SQLConf.V2_BUCKETING_ENABLED.key -> "false",
        DeltaSQLConf.DELTA_STORAGE_PARTITIONED_JOIN_ENABLED.key -> "true"
      ) {
        val query = spark.sql("SELECT * FROM t_v1_bucketing")
        checkAnswer(query, Seq((1, "p1"), (2, "p2")).toDF("id", "part"))
        assert(batchScans(query.queryExecution.executedPlan).isEmpty,
          "Should not use BatchScanExec when spark.sql.sources.v2.bucketing.enabled is false")
      }
    }
  }

  test("Small tables read through the V2 scan are still broadcast") {
    withTable("t_stats1", "t_stats2") {
      Seq((1, "a", "p1"), (2, "b", "p2")).toDF("id", "v1", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_stats1")
      Seq((1, "x", "p1"), (2, "y", "p2")).toDF("id", "v2", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_stats2")

      withSPJConf(enabled = true) {
        withSQLConf(SQLConf.AUTO_BROADCASTJOIN_THRESHOLD.key -> "10MB") {
          // Join on a non-partition column: SPJ doesn't apply, a broadcast join is expected.
          val query = spark.sql(
            "SELECT t1.id, t1.v1, t2.v2 FROM t_stats1 t1 JOIN t_stats2 t2 ON t1.id = t2.id")
          checkAnswer(query, Seq(Row(1, "a", "x"), Row(2, "b", "y")))
          val plan = query.queryExecution.executedPlan
          assert(batchScans(plan).size == 2, "Both sides should use the V2 scan")
          assert(plan.collect { case j: BroadcastHashJoinExec => j }.nonEmpty,
            s"Expected a broadcast join, got:\n$plan")
        }
      }
    }
  }

  test("V2 scan reports the size of the selected files") {
    withTable("t_stats") {
      Seq((1, "p1"), (2, "p1"), (3, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_stats")
      val snapshot = DeltaLog.forTable(spark, TableIdentifier("t_stats")).update()

      withSPJConf(enabled = true) {
        def scanSize(query: String): Long = {
          val scans = batchScans(spark.sql(query).queryExecution.executedPlan)
          assert(scans.size == 1)
          scans.head.scan.asInstanceOf[DeltaBatchScan].estimateStatistics().sizeInBytes()
            .getAsLong
        }

        assert(scanSize("SELECT * FROM t_stats") == snapshot.sizeInBytes)

        val p2Size = snapshot.allFiles.filter("partitionValues.part = 'p2'").collect()
          .map(_.size).sum
        assert(p2Size > 0 && p2Size < snapshot.sizeInBytes)
        assert(scanSize("SELECT * FROM t_stats WHERE part = 'p2'") == p2Size)
      }
    }
  }

  // E2E test scenarios modeled after Apache Iceberg:
  // (TestStoragePartitionedJoins & TestStoragePartitionedJoinsInRowLevelOperations)

  test("E2E SPJ: Three-way partitioned join without shuffle exchanges") {
    withTable("t_three1", "t_three2", "t_three3") {
      val d1 = Seq((1, "Alice", "hr"), (2, "Bob", "eng"), (3, "Carol", "sales"))
        .toDF("id", "name", "dept")
      val d2 = Seq((1, 1000, "hr"), (2, 2000, "eng"), (3, 3000, "sales"))
        .toDF("id", "salary", "dept")
      val d3 = Seq((1, "NYC", "hr"), (2, "SF", "eng"), (3, "CHI", "sales"))
        .toDF("id", "location", "dept")

      d1.write.format("delta").partitionBy("dept").saveAsTable("t_three1")
      d2.write.format("delta").partitionBy("dept").saveAsTable("t_three2")
      d3.write.format("delta").partitionBy("dept").saveAsTable("t_three3")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          """SELECT t1.name, t2.salary, t3.location, t1.dept
            |FROM t_three1 t1
            |JOIN t_three2 t2 ON t1.dept = t2.dept
            |JOIN t_three3 t3 ON t1.dept = t3.dept
            |""".stripMargin)

        checkAnswer(
          query,
          Seq(
            ("Alice", 1000, "NYC", "hr"),
            ("Bob", 2000, "SF", "eng"),
            ("Carol", 3000, "CHI", "sales")
          ).toDF("name", "salary", "location", "dept")
        )

        val executedPlan = query.queryExecution.executedPlan
        val scans = batchScans(executedPlan)
        assert(scans.size == 3, s"Expected 3 BatchScanExecs, got ${scans.size}")
        val shuffles = joinShuffles(executedPlan)
        assert(shuffles.isEmpty, s"Expected 0 join shuffles for 3-way SPJ, but found: $shuffles")
      }
    }
  }

  test("E2E SPJ: Aggregation with group by partition key avoids shuffle exchange") {
    withTable("t_agg") {
      val df = Seq(
        (1, 100, "hr"), (2, 200, "hr"), (3, 300, "hr"),
        (4, 400, "eng"), (5, 500, "eng"),
        (6, 600, "sales")
      ).toDF("id", "amount", "dept")

      df.write.format("delta").partitionBy("dept").saveAsTable("t_agg")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT dept, sum(amount) as total FROM t_agg GROUP BY dept")

        checkAnswer(
          query,
          Seq(("hr", 600L), ("eng", 900L), ("sales", 600L)).toDF("dept", "total")
        )

        val executedPlan = query.queryExecution.executedPlan
        assert(batchScans(executedPlan).nonEmpty, "Should use DeltaBatchScan")
        val shuffles = executedPlan.collect { case s: ShuffleExchangeExec => s }
        assert(shuffles.isEmpty,
          s"Expected 0 shuffle exchanges for partition-keyed aggregation, but found: $shuffles")
      }
    }
  }

  test("E2E SPJ: Subquery / Semi-Join on partition key avoids shuffle exchange") {
    withTable("t_main", "t_filter") {
      val dMain = Seq((1, "hr"), (2, "eng"), (3, "sales"), (4, "marketing")).toDF("id", "dept")
      val dFilter = Seq(("hr", "active"), ("eng", "active")).toDF("dept", "status")

      dMain.write.format("delta").partitionBy("dept").saveAsTable("t_main")
      dFilter.write.format("delta").partitionBy("dept").saveAsTable("t_filter")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          """SELECT id, dept FROM t_main
            |WHERE dept IN (SELECT dept FROM t_filter WHERE status = 'active')
            |""".stripMargin)

        checkAnswer(query, Seq((1, "hr"), (2, "eng")).toDF("id", "dept"))

        val executedPlan = query.queryExecution.executedPlan
        val scans = batchScans(executedPlan)
        assert(scans.size == 2, s"Expected 2 BatchScanExecs for semi-join, got ${scans.size}")
        val shuffles = joinShuffles(executedPlan)
        assert(shuffles.isEmpty,
          s"Expected 0 join shuffles for semi-join with SPJ, but found: $shuffles")
      }
    }
  }

  test("E2E SPJ: Left, Right, and Full Outer Joins without shuffle exchanges") {
    withTable("t_outer1", "t_outer2") {
      val df1 = Seq((1, "a", "p1"), (2, "b", "p2")).toDF("id", "val1", "part")
      val df2 = Seq((20, "y", "p2"), (30, "z", "p3")).toDF("id", "val2", "part")

      df1.write.format("delta").partitionBy("part").saveAsTable("t_outer1")
      df2.write.format("delta").partitionBy("part").saveAsTable("t_outer2")

      withSPJConf(enabled = true) {
        val leftQ = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_outer1 t1 " +
            "LEFT OUTER JOIN t_outer2 t2 ON t1.part = t2.part")
        checkAnswer(leftQ, Seq(Row(1, null, "p1"), Row(2, 20, "p2")))
        assertSPJPlan(leftQ, expectSPJ = true)

        val rightQ = spark.sql(
          "SELECT t1.id, t2.id, t2.part FROM t_outer1 t1 " +
            "RIGHT OUTER JOIN t_outer2 t2 ON t1.part = t2.part")
        checkAnswer(rightQ, Seq(Row(2, 20, "p2"), Row(null, 30, "p3")))
        assertSPJPlan(rightQ, expectSPJ = true)

        val fullQ = spark.sql(
          "SELECT t1.id, t2.id, COALESCE(t1.part, t2.part) FROM t_outer1 t1 " +
            "FULL OUTER JOIN t_outer2 t2 ON t1.part = t2.part")
        checkAnswer(fullQ, Seq(Row(1, null, "p1"), Row(2, 20, "p2"), Row(null, 30, "p3")))
        assertSPJPlan(fullQ, expectSPJ = true)
      }
    }
  }

  test("E2E SPJ: Join keys subset of partition keys (allowJoinKeysSubsetOfPartitionKeys)") {
    withTable("t_sub1", "t_sub2") {
      val df1 = Seq((1, "us", "ca"), (2, "us", "ny"), (3, "eu", "de"))
        .toDF("id", "region", "state")
      val df2 = Seq((10, "us", "tx"), (20, "eu", "fr")).toDF("id", "region", "state")

      df1.write.format("delta").partitionBy("region", "state").saveAsTable("t_sub1")
      df2.write.format("delta").partitionBy("region", "state").saveAsTable("t_sub2")

      withSPJConf(enabled = true) {
        withSQLConf(
          SQLConf.V2_BUCKETING_ALLOW_JOIN_KEYS_SUBSET_OF_PARTITION_KEYS.key -> "true"
        ) {
          // Join only on `region` (subset of `(region, state)`)
          val query = spark.sql(
            "SELECT t1.id, t2.id, t1.region FROM t_sub1 t1 JOIN t_sub2 t2 " +
              "ON t1.region = t2.region")
          checkAnswer(
            query,
            Seq((1, 10, "us"), (2, 10, "us"), (3, 20, "eu")).toDF("id1", "id2", "region")
          )
          assertSPJPlan(query, expectSPJ = true)
        }
      }
    }
  }

  test("SPJ with WHERE partition filter pushdown prunes non-matching partitions") {
    withTable("t_prune1", "t_prune2") {
      val df1 = Seq((1, "p1"), (2, "p2"), (3, "p3")).toDF("id", "part")
      val df2 = Seq((10, "p1"), (20, "p2"), (30, "p3")).toDF("id", "part")

      df1.write.format("delta").partitionBy("part").saveAsTable("t_prune1")
      df2.write.format("delta").partitionBy("part").saveAsTable("t_prune2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_prune1 t1 JOIN t_prune2 t2 " +
            "ON t1.part = t2.part WHERE t1.part = 'p2'")
        checkAnswer(query, Seq((2, 20, "p2")).toDF("id1", "id2", "part"))
        assertSPJPlan(query, expectSPJ = true)

        // Verify partition pruning reduced planned partitions to 1 on each side
        val scans = batchScans(query.queryExecution.executedPlan)
        assert(scans.forall(_.scan.asInstanceOf[DeltaBatchScan].planInputPartitions().length == 1),
          "Partition filter pushdown should prune scan to 1 partition")
      }
    }
  }

  test("Deletion Vector enabled table safely falls back to V1 and filters deleted rows") {
    withTable("t_dv1", "t_dv2") {
      sql("CREATE TABLE t_dv1 (id INT, part STRING) USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
      sql("CREATE TABLE t_dv2 (id INT, part STRING) USING delta PARTITIONED BY (part)")

      sql("INSERT INTO t_dv1 VALUES (1, 'p1'), (2, 'p1'), (3, 'p2')")
      sql("INSERT INTO t_dv2 VALUES (10, 'p1'), (30, 'p2')")
      // Delete one row from p1 to generate a Deletion Vector
      sql("DELETE FROM t_dv1 WHERE id = 2")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_dv1 t1 JOIN t_dv2 t2 ON t1.part = t2.part")
        // Verify deleted row id = 2 is NOT returned
        checkAnswer(query, Seq((1, 10, "p1"), (3, 30, "p2")).toDF("id1", "id2", "part"))
        // Only the DV-free table is read through the V2 scan
        assert(batchScans(query.queryExecution.executedPlan).size == 1)
      }
    }
  }

  test("Reads inside an active transaction use the transaction's snapshot") {
    withTable("t_txn") {
      sql("CREATE TABLE t_txn (id INT, part STRING) USING delta PARTITIONED BY (part)")
      sql("INSERT INTO t_txn VALUES (1, 'a')")
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier("t_txn"))
      val txn = deltaLog.startTransaction()
      // Committed after the transaction started: not visible to reads inside the transaction.
      sql("INSERT INTO t_txn VALUES (2, 'b')")

      withSPJConf(enabled = true) {
        OptimisticTransaction.withActive(txn) {
          val df = spark.table("t_txn")
          checkAnswer(df, Seq(Row(1, "a")))
          assert(batchScans(df.queryExecution.executedPlan).nonEmpty)
          // Time travel keeps the requested version.
          checkAnswer(spark.read.option("versionAsOf", "2").table("t_txn"),
            Seq(Row(1, "a"), Row(2, "b")))
        }
        checkAnswer(spark.table("t_txn"), Seq(Row(1, "a"), Row(2, "b")))
      }
    }
  }

  test("Reads inside an active transaction are tracked for conflict detection") {
    withTable("t_txn") {
      sql("CREATE TABLE t_txn (id INT, part STRING) USING delta PARTITIONED BY (part)")
      sql("INSERT INTO t_txn VALUES (1, 'a'), (2, 'b')")
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier("t_txn"))
      val txn = deltaLog.startTransaction()

      withSPJConf(enabled = true) {
        OptimisticTransaction.withActive(txn) {
          val df = spark.table("t_txn").where("part = 'a'")
          checkAnswer(df, Seq(Row(1, "a")))
          assert(batchScans(df.queryExecution.executedPlan).nonEmpty)
        }
      }
      // A concurrent commit removes the file that the transaction read.
      sql("DELETE FROM t_txn WHERE part = 'a'")
      val newFile = AddFile("new.parquet", Map("part" -> "b"), 1L, 1L, dataChange = true)
      intercept[ConcurrentDeleteReadException] {
        txn.commit(Seq(newFile), DeltaOperations.ManualUpdate)
      }
    }
  }

  test("Reads inside an active transaction fail if the schema changed since analysis") {
    withTable("t_txn") {
      sql("CREATE TABLE t_txn (id INT, part STRING) USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      sql("INSERT INTO t_txn VALUES (1, 'a')")
      val deltaLog = DeltaLog.forTable(spark, TableIdentifier("t_txn"))
      val txn = deltaLog.startTransaction()
      sql("ALTER TABLE t_txn RENAME COLUMN id TO id2")

      withSPJConf(enabled = true) {
        OptimisticTransaction.withActive(txn) {
          val e = intercept[DeltaAnalysisException] {
            spark.table("t_txn").collect()
          }
          assert(e.getCondition == "DELTA_SCHEMA_CHANGE_SINCE_ANALYSIS")
        }
      }
    }
  }

  test("SPJ with Delta Column Mapping (name mode)") {
    withTable("t_cm1", "t_cm2") {
      sql("CREATE TABLE t_cm1 (id INT, part STRING) USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")
      sql("CREATE TABLE t_cm2 (id INT, part STRING) USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.columnMapping.mode' = 'name')")

      sql("INSERT INTO t_cm1 VALUES (1, 'p1'), (2, 'p2')")
      sql("INSERT INTO t_cm2 VALUES (10, 'p1'), (20, 'p2')")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_cm1 t1 JOIN t_cm2 t2 ON t1.part = t2.part")
        checkAnswer(query, Seq((1, 10, "p1"), (2, 20, "p2")).toDF("id1", "id2", "part"))
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("SPJ with tables containing NULL partition values") {
    withTable("t_null1", "t_null2") {
      val df1 = Seq((1, Some("p1")), (2, None)).toDF("id", "part")
      val df2 = Seq((10, Some("p1")), (20, None)).toDF("id", "part")

      df1.write.format("delta").partitionBy("part").saveAsTable("t_null1")
      df2.write.format("delta").partitionBy("part").saveAsTable("t_null2")

      withSPJConf(enabled = true) {
        // Equality join on tables containing NULL partition values should still avoid shuffle
        val query = spark.sql(
          "SELECT t1.id, t2.id, t1.part FROM t_null1 t1 JOIN t_null2 t2 ON t1.part = t2.part")
        checkAnswer(query, Seq((1, 10, "p1")).toDF("id1", "id2", "part"))
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("V2 scan resolves pushed filter columns case-insensitively for file pruning") {
    withTable("t_case_filter") {
      Seq((1, "p1"), (2, "p2"), (3, "p3")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_case_filter")

      withSPJConf(enabled = true) {
        val deltaTable = DeltaTableV2(
          spark,
          DeltaLog.forTable(spark, TableIdentifier("t_case_filter")).dataPath)
        val builder = new DeltaScanBuilder(
          spark, deltaTable, deltaTable.schema(), CaseInsensitiveStringMap.empty())
        builder.pushFilters(Array(EqualTo("PART", "p1")))
        val scan = builder.build().asInstanceOf[DeltaBatchScan]
        assert(scan.planInputPartitions().length == 1)
      }
    }
  }

  test("DeltaBatchScan implements equals and hashCode") {
    withTable("t_eq1", "t_eq2") {
      Seq((1, "p1"), (2, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_eq1")
      Seq((1, "p1")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_eq2")

      withSPJConf(enabled = true) {
        val path1 = DeltaLog.forTable(spark, TableIdentifier("t_eq1")).dataPath
        val path2 = DeltaLog.forTable(spark, TableIdentifier("t_eq2")).dataPath
        val t1a = DeltaTableV2(spark, path1)
        val t1b = DeltaTableV2(spark, path1)
        val t2 = DeltaTableV2(spark, path2)

        def buildScan(
            table: DeltaTableV2,
            readCols: Seq[String] = Seq("id", "part"),
            filters: Array[org.apache.spark.sql.sources.Filter] = Array.empty,
            opts: CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty()): DeltaBatchScan = {
          val readSchema = org.apache.spark.sql.types.StructType(
            readCols.map(c => table.schema()(c)))
          new DeltaBatchScan(spark, table, table.schema(), readSchema, filters, opts)
        }

        val scanA = buildScan(t1a, filters = Array(EqualTo("part", "p1"), EqualTo("id", 1)))
        val scanB = buildScan(t1b, filters = Array(EqualTo("id", 1), EqualTo("part", "p1")))
        assert(scanA == scanB)
        assert(scanA.hashCode() == scanB.hashCode())

        // Different readSchema, pushedFilters, options, or table should not compare equal.
        assert(scanA != buildScan(t1a, readCols = Seq("id")))
        assert(scanA != buildScan(t1a, filters = Array(EqualTo("part", "p2"))))
        assert(scanA != buildScan(
          t1a,
          filters = Array(EqualTo("part", "p1"), EqualTo("id", 1)),
          opts = new CaseInsensitiveStringMap(Collections.singletonMap("k", "v"))))
        assert(scanA != buildScan(t2, filters = Array(EqualTo("part", "p1"), EqualTo("id", 1))))

        // Different snapshot version should not compare equal.
        sql("INSERT INTO t_eq1 VALUES (3, 'p3')")
        val t1New = DeltaTableV2(spark, path1)
        assert(scanA != buildScan(t1New, filters = Array(EqualTo("part", "p1"), EqualTo("id", 1))))

        // Different isSPJEligible should not compare equal.
        val scanSpjDisabled = withSPJConf(enabled = false) {
          buildScan(t1a, filters = Array(EqualTo("part", "p1"), EqualTo("id", 1)))
        }
        assert(scanA != scanSpjDisabled)

        // Different activeTxn should not compare equal.
        val txn = DeltaLog.forTable(spark, TableIdentifier("t_eq1")).startTransaction()
        val scanInTxn = OptimisticTransaction.withActive(txn) {
          buildScan(t1New, filters = Array(EqualTo("part", "p1"), EqualTo("id", 1)))
        }
        val scanOutsideTxn =
          buildScan(t1New, filters = Array(EqualTo("part", "p1"), EqualTo("id", 1)))
        assert(scanInTxn != scanOutsideTxn)
      }
    }
  }

  test("Change data feed reads fall back to V1 when SPJ is enabled") {
    withTable("t_cdf") {
      sql("CREATE TABLE t_cdf (id INT, part STRING) USING delta PARTITIONED BY (part) " +
        "TBLPROPERTIES ('delta.enableChangeDataFeed' = 'true')")
      sql("INSERT INTO t_cdf VALUES (1, 'p1'), (2, 'p2')")
      sql("DELETE FROM t_cdf WHERE id = 1")

      withSPJConf(enabled = true) {
        val cdf = spark.read.format("delta")
          .option("readChangeFeed", "true")
          .option("startingVersion", 0)
          .table("t_cdf")
        val batchScans = cdf.queryExecution.executedPlan.collect {
          case b: BatchScanExec if b.scan.isInstanceOf[DeltaBatchScan] => b
        }
        assert(batchScans.isEmpty, "CDC reads should fall back to V1")
        checkAnswer(
          cdf.select("id", "part", "_change_type"),
          Seq(Row(1, "p1", "insert"), Row(2, "p2", "insert"), Row(1, "p1", "delete")))
      }
    }
  }

  test("V2 scan supports data column filters and combined partition + data filters") {
    withTable("t_flt1", "t_flt2") {
      Seq((1, "p1"), (20, "p1"), (5, "p2"), (30, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_flt1")
      Seq((20, "p1"), (30, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_flt2")

      withSPJConf(enabled = true) {
        // Data-column-only filter
        checkAnswer(
          spark.sql("SELECT id, part FROM t_flt1 WHERE id > 10"),
          Seq(Row(20, "p1"), Row(30, "p2")))

        // Combined partition + data filter in an SPJ join
        val joined = spark.sql(
          """SELECT t1.id, t2.id, t1.part
            |FROM t_flt1 t1 JOIN t_flt2 t2 ON t1.part = t2.part
            |WHERE t1.part = 'p1' AND t1.id > 10""".stripMargin)
        checkAnswer(joined, Seq(Row(20, 20, "p1")))
        assertSPJPlan(joined, expectSPJ = true)
      }
    }
  }

  test("V2 scan without projected partition columns reports UnknownPartitioning") {
    withTable("t_noproj") {
      Seq((1, "p1"), (2, "p1"), (3, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_noproj")

      withSPJConf(enabled = true) {
        val sumDf = spark.sql("SELECT SUM(id) FROM t_noproj")
        checkAnswer(sumDf, Seq(Row(6)))
        val scans = sumDf.queryExecution.executedPlan.collect {
          case b: BatchScanExec if b.scan.isInstanceOf[DeltaBatchScan] =>
            b.scan.asInstanceOf[DeltaBatchScan]
        }
        assert(scans.size == 1)
        assert(scans.head.outputPartitioning().isInstanceOf[UnknownPartitioning])

        checkAnswer(spark.sql("SELECT COUNT(*) FROM t_noproj"), Seq(Row(3)))
      }
    }
  }

  test("V2 scan returns empty result when partition filter prunes all files") {
    withTable("t_pruned_empty") {
      Seq((1, "p1"), (2, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_pruned_empty")

      withSPJConf(enabled = true) {
        val df = spark.sql("SELECT id, part FROM t_pruned_empty WHERE part = 'nonexistent'")
        checkAnswer(df, Seq.empty)
        val scans = df.queryExecution.executedPlan.collect {
          case b: BatchScanExec if b.scan.isInstanceOf[DeltaBatchScan] =>
            b.scan.asInstanceOf[DeltaBatchScan]
        }
        assert(scans.size == 1)
        assert(scans.head.planInputPartitions().isEmpty)
      }
    }
  }

  test("SPJ with special characters in partition values and case-sensitive mode") {
    withTable("t_special1", "t_special2") {
      val values1 = Seq((1, "a b"), (2, "x=y"), (3, "100%20ok"))
      val values2 = Seq((10, "a b"), (20, "x=y"), (30, "100%20ok"))
      values1.toDF("id", "PartCol").write.format("delta").partitionBy("PartCol")
        .saveAsTable("t_special1")
      values2.toDF("id", "PartCol").write.format("delta").partitionBy("PartCol")
        .saveAsTable("t_special2")

      withSPJConf(enabled = true) {
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          val query = spark.sql(
            """SELECT t1.id, t2.id, t1.PartCol
              |FROM t_special1 t1 JOIN t_special2 t2 ON t1.PartCol = t2.PartCol""".stripMargin)
          checkAnswer(
            query,
            Seq(Row(1, 10, "a b"), Row(2, 20, "x=y"), Row(3, 30, "100%20ok")))
          assertSPJPlan(query, expectSPJ = true)
        }
      }
    }
  }

  test("DeltaBatchPartitionReader.get is idempotent") {
    withTable("t_idem") {
      Seq((1, "p1"), (2, "p1")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_idem")

      withSPJConf(enabled = true) {
        val deltaTable = DeltaTableV2(
          spark, DeltaLog.forTable(spark, TableIdentifier("t_idem")).dataPath)
        val scan = new DeltaScanBuilder(
          spark, deltaTable, deltaTable.schema(), CaseInsensitiveStringMap.empty())
          .build().asInstanceOf[DeltaBatchScan]
        val partitions = scan.planInputPartitions()
        assert(partitions.length == 1)
        val reader = scan.createReaderFactory().createReader(partitions.head)
        try {
          assert(reader.next())
          val firstCall = reader.get().copy()
          val secondCall = reader.get().copy()
          assert(firstCall == secondCall)
          assert(reader.next())
          val nextRow = reader.get().copy()
          assert(nextRow != firstCall)
          assert(!reader.next())
        } finally {
          reader.close()
        }
      }
    }
  }

  test("derived DataFrame from analyzed table sees commits made after analysis") {
    withTable("t_refresh") {
      Seq((1, "p1")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_refresh")

      withSPJConf(enabled = true) {
        val base = spark.table("t_refresh")
        checkAnswer(base.filter("id > 0"), Seq(Row(1, "p1")))

        Seq((2, "p2")).toDF("id", "part")
          .write.format("delta").mode("append").saveAsTable("t_refresh")
        checkAnswer(base.filter("id >= 0"), Seq(Row(1, "p1"), Row(2, "p2")))
      }
    }
  }

  test("SPJ scan populates input_file_name()") {
    withTable("t_input_file") {
      Seq((1, "p1"), (2, "p2")).toDF("id", "part")
        .write.format("delta").partitionBy("part").saveAsTable("t_input_file")

      withSPJConf(enabled = true) {
        val files = spark.sql("SELECT input_file_name() FROM t_input_file")
          .collect().map(_.getString(0))
        assert(files.length == 2)
        assert(files.forall(_.nonEmpty))
      }
    }
  }

  test("SPJ with dotted partition column name under column mapping") {
    withTable("t_dot1", "t_dot2") {
      spark.sql(
        """CREATE TABLE t_dot1 (id INT, `p.col` STRING)
          |USING delta
          |PARTITIONED BY (`p.col`)
          |TBLPROPERTIES ('delta.columnMapping.mode' = 'name')""".stripMargin)
      spark.sql("INSERT INTO t_dot1 VALUES (1, 'a'), (2, 'b')")
      spark.sql(
        """CREATE TABLE t_dot2 (id INT, `p.col` STRING)
          |USING delta
          |PARTITIONED BY (`p.col`)
          |TBLPROPERTIES ('delta.columnMapping.mode' = 'name')""".stripMargin)
      spark.sql("INSERT INTO t_dot2 VALUES (10, 'a'), (20, 'b')")

      withSPJConf(enabled = true) {
        val query = spark.sql(
          """SELECT t1.id, t2.id, t1.`p.col`
            |FROM t_dot1 t1 JOIN t_dot2 t2 ON t1.`p.col` = t2.`p.col`""".stripMargin)
        checkAnswer(query, Seq(Row(1, 10, "a"), Row(2, 20, "b")))
        assertSPJPlan(query, expectSPJ = true)
      }
    }
  }

  test("path-embedded partition filter falls back to V1 and filters rows") {
    withTempDir { dir =>
      Seq((1, "a"), (2, "b")).toDF("id", "part")
        .write.format("delta").partitionBy("part").save(dir.getAbsolutePath)

      withSPJConf(enabled = true) {
        val query = spark.sql(s"SELECT id, part FROM delta.`${dir.getAbsolutePath}/part=a`")
        checkAnswer(query, Seq(Row(1, "a")))
      }
    }
  }
}
