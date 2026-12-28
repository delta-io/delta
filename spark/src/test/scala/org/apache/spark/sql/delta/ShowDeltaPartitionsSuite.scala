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

import java.io.File
import java.math.{BigDecimal => JBigDecimal}
import java.sql.{Date, Timestamp}
import java.time.ZoneOffset
import java.time.format.DateTimeFormatter

import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.{DeltaSQLCommandTest, DummyCatalog, DummySessionCatalogInner, DummyV1TableCatalog}
import org.apache.commons.io.FileUtils
import org.apache.spark.sql.{QueryTest, Row}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Test suite for Delta's SHOW PARTITIONS support on Delta tables.
 *
 * This suite verifies that DeltaAnalysis rewrites SHOW PARTITIONS on Delta tables to
 * ShowDeltaPartitionsCommand, which returns typed partition values from Delta metadata.
 */
class ShowDeltaPartitionsSuite extends QueryTest with SharedSparkSession with DeltaSQLCommandTest {

  test("SHOW PARTITIONS on single partition column Delta table") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)

      // Insert data into multiple partitions
      sql("INSERT INTO delta_table VALUES (1, '2024-01-01', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, '2024-01-02', 200.0)")
      sql("INSERT INTO delta_table VALUES (3, '2024-01-03', 300.0)")

      // Show partitions
      val result = sql("SHOW PARTITIONS delta_table")

      checkAnswer(
        result,
        Seq(
          Row("2024-01-01"),
          Row("2024-01-02"),
          Row("2024-01-03")
        )
      )
    }
  }

  test("SHOW PARTITIONS on multi-partition column Delta table") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, year STRING, month STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (year, month)
        """.stripMargin)

      // Insert data into multiple partitions
      sql("INSERT INTO delta_table VALUES (1, '2024', '01', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, '2024', '02', 200.0)")
      sql("INSERT INTO delta_table VALUES (3, '2023', '12', 300.0)")

      // Show partitions
      val result = sql("SHOW PARTITIONS delta_table")

      checkAnswer(
        result,
        Seq(
          Row("2023", "12"),
          Row("2024", "01"),
          Row("2024", "02")
        )
      )
    }
  }

  test("SHOW PARTITIONS on non-partitioned Delta table should fail") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, value DOUBLE)
          |USING delta
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, 100.0)")
      sql("INSERT INTO delta_table VALUES (2, 200.0)")

      val e = intercept[DeltaAnalysisException] {
        sql("SHOW PARTITIONS delta_table")
      }
      checkError(
        e,
        "DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_TABLE",
        parameters = Map("tableName" -> "spark_catalog.default.delta_table"))
    }
  }

  test("SHOW PARTITIONS with partition spec on Delta table") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, year INT, month STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (year, month)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, 2024, '01', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, 2024, '02', 200.0)")
      sql("INSERT INTO delta_table VALUES (3, 2023, '12', 300.0)")

      checkAnswer(
        sql("SHOW PARTITIONS delta_table PARTITION (year = 2024)"),
        Seq(
          Row(2024, "01"),
          Row(2024, "02")
        )
      )

      checkAnswer(
        sql("SHOW PARTITIONS delta_table PARTITION (year = 2024, month = '02')"),
        Seq(Row(2024, "02"))
      )

      checkAnswer(
        sql("SHOW PARTITIONS delta_table PARTITION (year = 2025)"),
        Seq.empty
      )
    }
  }

  test("SHOW PARTITIONS with invalid partition column name in partition spec") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, year INT, month STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (year, month)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, 2024, '01', 100.0)")

      val e = intercept[DeltaAnalysisException] {
        sql("SHOW PARTITIONS delta_table PARTITION (day = 1)")
      }
      checkError(
        e,
        "DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN",
        parameters = Map("badCols" -> "[day]"))
    }
  }

  test("SHOW PARTITIONS deduplicates partitions written across multiple inserts") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, '2024-01-01', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, '2024-01-01', 200.0)")
      sql("INSERT INTO delta_table VALUES (3, '2024-01-02', 300.0)")

      checkAnswer(
        sql("SHOW PARTITIONS delta_table"),
        Seq(
          Row("2024-01-01"),
          Row("2024-01-02")
        )
      )
    }
  }

  test("SHOW PARTITIONS on path-based Delta table") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath

      sql(
        s"""
          |CREATE TABLE delta.`$path` (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)

      sql(s"INSERT INTO delta.`$path` VALUES (1, '2024-01-01', 100.0)")
      sql(s"INSERT INTO delta.`$path` VALUES (2, '2024-01-02', 200.0)")

      // Show partitions using path
      val result = sql(s"SHOW PARTITIONS delta.`$path`")

      checkAnswer(
        result,
        Seq(
          Row("2024-01-01"),
          Row("2024-01-02")
        )
      )
    }
  }

  test("SHOW PARTITIONS on column-mapping-enabled Delta table") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath

      sql(
        s"""
           |CREATE TABLE delta.`$path` (id INT, date STRING, value DOUBLE)
           |USING delta
           |PARTITIONED BY (date)
           |TBLPROPERTIES (
           |  'delta.columnMapping.mode' = 'name',
           |  'delta.minReaderVersion' = '2',
           |  'delta.minWriterVersion' = '5'
           |)
         """.stripMargin)

      sql(s"INSERT INTO delta.`$path` VALUES (1, '2024-01-01', 100.0)")
      sql(s"INSERT INTO delta.`$path` VALUES (2, '2024-01-02', 200.0)")

      checkAnswer(
        sql(s"SHOW PARTITIONS delta.`$path`"),
        Seq(
          Row("2024-01-01"),
          Row("2024-01-02")
        )
      )
    }
  }

  test("SHOW PARTITIONS with special characters in partition values") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, category STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (category)
        """.stripMargin)

      // Insert data with special characters
      sql("INSERT INTO delta_table VALUES (1, 'cat-1', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, 'cat_2', 200.0)")
      sql("INSERT INTO delta_table VALUES (3, 'cat.3', 300.0)")

      checkAnswer(
        sql("SHOW PARTITIONS delta_table"),
        Seq(
          Row("cat-1"),
          Row("cat.3"),
          Row("cat_2")
        )
      )
    }
  }

  test("SHOW PARTITIONS after DELETE operation") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, '2024-01-01', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, '2024-01-02', 200.0)")
      sql("INSERT INTO delta_table VALUES (3, '2024-01-03', 300.0)")

      // Delete all data from one partition
      sql("DELETE FROM delta_table WHERE date = '2024-01-02'")

      checkAnswer(
        sql("SHOW PARTITIONS delta_table"),
        Seq(
          Row("2024-01-01"),
          Row("2024-01-03")
        )
      )
    }
  }

  test("SHOW PARTITIONS with NULL partition values") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, category STRING, part INT, value DOUBLE)
          |USING delta
          |PARTITIONED BY (category, part)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, 'cat1', 1, 100.0)")
      sql("INSERT INTO delta_table VALUES (2, NULL, 2, 200.0)")
      sql("INSERT INTO delta_table VALUES (3, 'cat2', NULL, 300.0)")

      checkAnswer(
        sql("SHOW PARTITIONS delta_table"),
        Seq(
          Row("cat1", 1),
          Row("cat2", null),
          Row(null, 2)
        )
      )

      checkAnswer(
        sql("SHOW PARTITIONS delta_table PARTITION (category = 'cat1', part = 1)"),
        Seq(Row("cat1", 1))
      )

      checkAnswer(
        sql("SHOW PARTITIONS delta_table PARTITION (part = null)"),
        Seq(Row("cat2", null))
      )

      checkAnswer(
        sql("SHOW PARTITIONS delta_table PARTITION (category = null)"),
        Seq(Row(null, 2))
      )
    }
  }

  test("SHOW PARTITIONS preserves typed partition values for DATE, TIMESTAMP, and DECIMAL") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (
          |  id INT,
          |  part_date DATE,
          |  part_ts TIMESTAMP,
          |  part_decimal DECIMAL(10, 2),
          |  value DOUBLE)
          |USING delta
          |PARTITIONED BY (part_date, part_ts, part_decimal)
        """.stripMargin)

      sql(
        """
          |INSERT INTO delta_table VALUES
          |(1, DATE '2024-01-02', TIMESTAMP '2024-01-02 03:04:05', CAST(123.45 AS DECIMAL(10, 2)),
          | 100.0)
        """.stripMargin)

      val result = sql("SHOW PARTITIONS delta_table").collect()
      assert(result.length === 1)

      val row = result.head
      assert(row.get(0).isInstanceOf[Date], s"Expected DATE partition value, got ${row.get(0)}")
      assert(
        row.get(1).isInstanceOf[Timestamp],
        s"Expected TIMESTAMP partition value, got ${row.get(1)}")
      assert(
        row.get(2).isInstanceOf[JBigDecimal],
        s"Expected DECIMAL partition value, got ${row.get(2)}")

      assert(row === Row(
        Date.valueOf("2024-01-02"),
        Timestamp.valueOf("2024-01-02 03:04:05"),
        new JBigDecimal("123.45")))
    }
  }

  test("SHOW PARTITIONS on table with numeric partition columns") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, year INT, value DOUBLE)
          |USING delta
          |PARTITIONED BY (year)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, 10, 100.0)")
      sql("INSERT INTO delta_table VALUES (2, 2, 200.0)")
      sql("INSERT INTO delta_table VALUES (3, 20, 300.0)")

      checkAnswer(
        sql("SHOW PARTITIONS delta_table"),
        Seq(Row(2), Row(10), Row(20))
      )
    }
  }

  test("SHOW PARTITIONS on empty partitioned Delta table") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)

      // Don't insert any data

      // Show partitions on empty table
      val result = sql("SHOW PARTITIONS delta_table")

      // Should return empty result
      assert(result.isEmpty)
    }
  }

  test("SHOW PARTITIONS works with catalog qualified table name") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, region STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (region)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, 'us', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, 'eu', 200.0)")

      // Show partitions with catalog qualified name
      val result = sql("SHOW PARTITIONS spark_catalog.default.delta_table")

      checkAnswer(
        result,
        Seq(
          Row("eu"),
          Row("us")
        )
      )
    }
  }

  test("SHOW PARTITIONS on managed Delta table resolved as V1Table by the catalog") {
    // Some catalogs (e.g. Unity Catalog-style delegating catalogs) resolve managed tables to a
    // V1Table rather than directly to a DeltaTableV2. Simulate that here by installing a
    // spark_catalog implementation that always returns V1Table, and confirm SHOW PARTITIONS
    // still resolves through ShowDeltaPartitionsCommand instead of falling back to Spark's
    // built-in (unsupported) ShowPartitions.
    // Create and populate the table under the default catalog first: creating a Delta table
    // with an explicit schema through a bare TableCatalog plugin (i.e. without DeltaCatalog in
    // the delegation chain) is rejected by Spark's V2SessionCatalog. Only the read path
    // (loadTable) needs to go through the dummy catalog to simulate V1Table resolution.
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)

      sql("INSERT INTO delta_table VALUES (1, '2024-01-01', 100.0)")
      sql("INSERT INTO delta_table VALUES (2, '2024-01-02', 200.0)")

      spark.sessionState.catalogManager.reset()
      try {
        withSQLConf(
            "spark.sql.catalog.spark_catalog" -> classOf[DummySessionCatalogInner].getName) {
          checkAnswer(
            sql("SHOW PARTITIONS delta_table"),
            Seq(
              Row("2024-01-01"),
              Row("2024-01-02")
            )
          )
          // Also verify the partition spec is actually threaded through, not just that the
          // rewrite returns every partition regardless of the filter.
          checkAnswer(
            sql("SHOW PARTITIONS delta_table PARTITION (date = '2024-01-01')"),
            Seq(Row("2024-01-01"))
          )
        }
      } finally {
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("SHOW PARTITIONS leaves a non-Delta table's ShowPartitionsCommand unchanged") {
    // The ShowPartitionsCommand fallback in DeltaAnalysis must be a no-op for tables that
    // aren't Delta tables, leaving Spark's normal (string-column) SHOW PARTITIONS behavior
    // intact instead of misrouting them into ShowDeltaPartitionsCommand.
    withTable("parquet_table") {
      sql(
        """
          |CREATE TABLE parquet_table (id INT, region STRING, value DOUBLE)
          |USING parquet
          |PARTITIONED BY (region)
        """.stripMargin)

      sql("INSERT INTO parquet_table (id, region, value) VALUES (1, 'us', 100.0)")
      sql("INSERT INTO parquet_table (id, region, value) VALUES (2, 'eu', 200.0)")

      spark.sessionState.catalogManager.reset()
      try {
        withSQLConf(
            "spark.sql.catalog.spark_catalog" -> classOf[DummySessionCatalogInner].getName) {
          // Spark's built-in SHOW PARTITIONS returns a single "key=value" string column, unlike
          // Delta's typed, per-column output. Getting this shape back proves the command was
          // left untouched rather than being (incorrectly) rewritten to ShowDeltaPartitionsCommand.
          checkAnswer(
            sql("SHOW PARTITIONS parquet_table"),
            Seq(
              Row("region=eu"),
              Row("region=us")
            )
          )
        }
      } finally {
        spark.sessionState.catalogManager.reset()
      }
    }
  }

  test("SHOW PARTITIONS resolves against the session catalog even when another catalog is " +
      "current and the legacy v1 identifier setting is enabled") {
    withTable("delta_table") {
      sql(
        """
          |CREATE TABLE delta_table (id INT, date STRING, value DOUBLE)
          |USING delta
          |PARTITIONED BY (date)
        """.stripMargin)
      sql("INSERT INTO delta_table VALUES (1, '2024-01-01', 100.0)")

      withSQLConf(
          "spark.sql.catalog.other_cat" -> classOf[DummyCatalog].getName,
          "spark.sql.legacy.v1IdentifierNoCatalog" -> "true") {
        // Create a same-named table in a *different* catalog, with different data, so that if
        // the ShowPartitionsCommand fallback's table re-resolution mistakenly used the current
        // catalog instead of always pinning to the session catalog, this test would observe the
        // wrong (other_cat) partitions rather than erroring out.
        sql(
          """
            |CREATE TABLE other_cat.default.delta_table (id INT, date STRING)
            |USING delta
            |PARTITIONED BY (date)
          """.stripMargin)
        sql("INSERT INTO other_cat.default.delta_table VALUES (99, '1999-01-01')")

        sql("SET CATALOG other_cat")
        try {
          // Explicitly qualify with "spark_catalog" so this always resolves to the session
          // catalog up front (matching how ResolveSessionCatalog's downgrade to
          // ShowPartitionsCommand actually triggers), regardless of which catalog is current.
          // An unqualified reference wouldn't even reach ShowPartitionsCommand here: with
          // another catalog set as current, Spark resolves it against that catalog directly via
          // the normal V2 path instead.
          checkAnswer(
            sql("SHOW PARTITIONS spark_catalog.default.delta_table"),
            Seq(Row("2024-01-01"))
          )
        } finally {
          sql("SET CATALOG spark_catalog")
        }
      }
    }
  }

  test("SHOW PARTITIONS directly rewrites ShowPartitions on V1Table resolved through a " +
      "non-session catalog") {
    // Unlike the session catalog, a non-session catalog isn't special-cased by Spark's
    // ResolveSessionCatalog rule, so SHOW PARTITIONS on a V1Table it returns reaches
    // DeltaAnalysis's direct ShowPartitions(V1Table) rule rather than the ShowPartitionsCommand
    // fallback above.
    withSQLConf("spark.sql.catalog.v1_cat" -> classOf[DummyV1TableCatalog].getName) {
      val v1Catalog =
        spark.sessionState.catalogManager.catalog("v1_cat").asInstanceOf[DummyV1TableCatalog]
      val tablePath = v1Catalog.getTablePath("delta_table")
      withTable("v1_cat.default.delta_table") {
        sql(
          """
            |CREATE TABLE v1_cat.default.delta_table (id INT, date STRING, value DOUBLE)
            |USING delta
            |PARTITIONED BY (date)
          """.stripMargin)

        // Insert directly into the table's path: writing through this bare TableCatalog plugin
        // (without DeltaCatalog in the chain) doesn't route through Delta's V2 write path.
        sql(s"INSERT INTO delta.`$tablePath` VALUES (1, '2024-01-01', 100.0)")
        sql(s"INSERT INTO delta.`$tablePath` VALUES (2, '2024-01-02', 200.0)")

        checkAnswer(
          sql("SHOW PARTITIONS v1_cat.default.delta_table"),
          Seq(
            Row("2024-01-01"),
            Row("2024-01-02")
          )
        )
      }
    }
  }

  test("SHOW PARTITIONS honors time travel by version in the path") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$path` (id INT, p STRING) USING delta PARTITIONED BY (p)") // v0
      sql(s"INSERT INTO delta.`$path` VALUES (1, 'a')") // v1
      sql(s"INSERT INTO delta.`$path` VALUES (2, 'b')") // v2
      sql(s"DELETE FROM delta.`$path` WHERE p = 'a'") // v3

      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@v0`"), Seq.empty)
      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@v1`"), Seq(Row("a")))
      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@v2`"), Seq(Row("a"), Row("b")))
      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@v3`"), Seq(Row("b")))
      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path`"), Seq(Row("b")))
      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@v2` PARTITION (p = 'a')"), Seq(Row("a")))
    }
  }

  test("SHOW PARTITIONS honors time travel by timestamp in the path") {
    // Format and parse the timestamp suffix in UTC: in a time zone with daylight saving time, a
    // local time in the repeated hour when DST ends can resolve to the wrong instant.
    withSQLConf(SQLConf.SESSION_LOCAL_TIMEZONE.key -> "UTC") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        sql(s"CREATE TABLE delta.`$path` (id INT, p STRING) USING delta PARTITIONED BY (p)") // v0
        sql(s"INSERT INTO delta.`$path` VALUES (1, 'a')") // v1
        sql(s"INSERT INTO delta.`$path` VALUES (2, 'b')") // v2

        val v1Timestamp = sql(s"DESCRIBE HISTORY delta.`$path`")
          .where("version = 1")
          .select("timestamp")
          .head()
          .getTimestamp(0)
        val formatter = DateTimeFormatter.ofPattern("yyyyMMddHHmmssSSS")
          .withZone(ZoneOffset.UTC)
        val v1TimestampString = formatter.format(v1Timestamp.toInstant)

        checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@$v1TimestampString`"), Seq(Row("a")))
      }
    }
  }

  test("SHOW PARTITIONS with time travel returns the partition columns of that version") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$path` (id INT, p STRING) USING delta PARTITIONED BY (p)") // v0
      sql(s"INSERT INTO delta.`$path` VALUES (1, 'a')") // v1
      sql(s"REPLACE TABLE delta.`$path` (id INT, q INT) USING delta PARTITIONED BY (q)") // v2
      sql(s"INSERT INTO delta.`$path` VALUES (1, 10)") // v3

      val latest = sql(s"SHOW PARTITIONS delta.`$path`")
      assert(latest.schema.fieldNames.toSeq == Seq("q"))
      checkAnswer(latest, Seq(Row(10)))

      val atV1 = sql(s"SHOW PARTITIONS delta.`$path@v1`")
      assert(atV1.schema.fieldNames.toSeq == Seq("p"))
      checkAnswer(atV1, Seq(Row("a")))

      // A PARTITION spec is validated against the partition columns of the requested version.
      checkAnswer(sql(s"SHOW PARTITIONS delta.`$path@v1` PARTITION (p = 'a')"), Seq(Row("a")))
      val e = intercept[DeltaAnalysisException] {
        sql(s"SHOW PARTITIONS delta.`$path@v1` PARTITION (q = 10)")
      }
      checkError(
        e,
        "DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN",
        parameters = Map("badCols" -> "[q]"))
    }
  }

  test("SHOW PARTITIONS without time travel refreshes a stale cached snapshot") {
    withTempDir { sourceDir =>
      withTempDir { dir =>
        val sourcePath = sourceDir.getCanonicalPath
        val path = dir.getCanonicalPath
        sql(s"CREATE TABLE delta.`$sourcePath` (id INT, p STRING) USING delta") // v0
        sql(s"REPLACE TABLE delta.`$sourcePath` (id INT, p STRING) USING delta " +
          "PARTITIONED BY (p)") // v1
        sql(s"INSERT INTO delta.`$sourcePath` VALUES (1, 'a')") // v2

        // Start the table at `path` with only v0, where it is not partitioned, and cache that
        // snapshot.
        val logDir = new File(dir, "_delta_log")
        FileUtils.copyFileToDirectory(
          new File(sourceDir, "_delta_log/00000000000000000000.json"), logDir)
        val log = DeltaLog.forTable(spark, path)
        assert(log.update().version == 0)

        // Add v1 and v2 without going through the cached DeltaLog, as another writer would.
        FileUtils.copyDirectory(sourceDir, dir)

        // With a stalenessLimit, a stale-tolerant read returns the cached, unpartitioned snapshot
        // and starts a background refresh. Hold the snapshot lock so that refresh can't finish
        // before the command runs and hide a regression. A synchronous update() on this thread
        // can still take the lock, because it is reentrant.
        withSQLConf(DeltaSQLConf.DELTA_ASYNC_UPDATE_STALENESS_TIME_LIMIT.key -> "1h") {
          log.withSnapshotLockInterruptibly {
            checkAnswer(sql(s"SHOW PARTITIONS delta.`$path`"), Seq(Row("a")))
          }
        }
      }
    }
  }
}
