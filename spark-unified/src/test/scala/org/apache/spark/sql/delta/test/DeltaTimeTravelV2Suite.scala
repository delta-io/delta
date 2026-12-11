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

package org.apache.spark.sql.delta.test

import org.apache.spark.sql.delta.DeltaTimeTravelSuite
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.connector.catalog.{Identifier, TableCatalog}

/**
 * Runs the DSv1 [[DeltaTimeTravelSuite]] under the STRICT V2 connector.
 *
 * Table setup is rerouted to the V1 connector via [[DeltaTimeTravelSuite.setupSql]] /
 * [[DeltaTimeTravelSuite.runSetup]], so the time travel read itself is what runs under V2.
 * [[V2ForceTest]] attempts to guard against a test silently executing a V1 Delta file-source scan.
 */
class DeltaTimeTravelV2Suite extends DeltaTimeTravelSuite with V2ForceTest {

  override protected def assertNoV1Fallback: Boolean = true

  override protected def setupSql(sqlText: String): Unit = executeInV1Mode(sqlText)

  override protected def runSetup[T](f: => T): T = inV1Mode(f)

  override protected def shouldPassTests: Set[String] = Set(
    // History-manager and log-deletion internals: operate on DeltaLog directly.
    "getCommits should monotonize timestamps",
    "describe history timestamps are adjusted according to file timestamp",
    "should filter only delta files when computing earliest version",
    "resolving commits should return commit before timestamp",
    "BufferingLogDeletionIterator: iterator behavior",
    "BufferingLogDeletionIterator: early exit while handling adjusted timestamps due to timestamp",
    "BufferingLogDeletionIterator: early exit while handling adjusted timestamps due to version",
    "BufferingLogDeletionIterator: multiple adjusted timestamps",
    // Input validation that never engages the Delta connector.
    "[SPARK-45383] Time travel on a non-existing table should throw AnalysisException",
    "can't provide both version and timestamp in DataFrameReader",
    "don't time travel a valid non-delta path with @ syntax",
    // Catalog reads.
    "SPARK-41154: Correct relation caching for queries with time travel spec",
    "timestamp as of expression for table in database",
    "Dataframe-based time travel works with different timestamp precisions",
    // Deleted-file retention on catalog time travel is enforced by the shared check.
    "Block time travel beyond deletedFileRetention",
    // Deleted-file retention on catalog time travel, against a fresh latest version.
    "V2 time travel checks retention against a fresh latest version",
    "V2 time travel to a newer latest version succeeds at zero retention"
  )

  override protected def shouldFailTests: Set[String] = Set(
    // Writes to a directory named `base@v0` and both assertions are regular reads, so whole test
    // stays in V1.
    "don't time travel a valid delta path with @ syntax",
    // Path-based DataFrame reads not supported
    "as of timestamp in between commits should use commit before timestamp",
    "as of timestamp on exact timestamp",
    "as of timestamp on invalid timestamp",
    "as of exact timestamp after last commit should fail",
    "time travelling with adjusted timestamps",
    "scans on different versions of same table are executed correctly",
    "time travel support in SQL",
    "as of with versions",
    // Path-based schema/partition-evolution reads.
    "time travel with schema changes - should instantiate old schema",
    "time travel with partition changes - should instantiate old schema",
    // Write / maintenance surfaces not supported.
    "Block CDC beyond deletedFileRetention",
    "Block restore table beyond deletedFileRetention",
    "Block clone table beyond deletedFileRetention"
  )

  private val enforceRetentionKey =
    DeltaSQLConf.ENFORCE_TIME_TRAVEL_WITHIN_DELETED_FILE_RETENTION_DURATION.key
  private val stalenessLimitKey = DeltaSQLConf.DELTA_ASYNC_UPDATE_STALENESS_TIME_LIMIT.key

  private def latestVersion(tbl: String): Long = runSetup {
    sql(s"DESCRIBE HISTORY $tbl").selectExpr("max(version)").head().getLong(0)
  }

  private def loadCatalogTable(tbl: String): DeltaV2Table = {
    val catalog = spark.sessionState.catalogManager.currentCatalog.asInstanceOf[TableCatalog]
    catalog.loadTable(Identifier.of(Array(spark.catalog.currentDatabase), tbl))
      .asInstanceOf[DeltaV2Table]
  }

  test("V2 time travel checks retention against a fresh latest version") {
    // A nonzero stalenessLimit lets the cached latest trail the table. The retention check loads
    // the latest version synchronously anyway, as V1's DeltaLog.update does.
    Seq("0", "1h").foreach { stalenessLimit =>
      withTestTable { (tbl, _, _) =>
        withSQLConf(enforceRetentionKey -> "true", stalenessLimitKey -> stalenessLimit) {
          // With zero retention, every version older than the latest is beyond retention.
          setupSql(s"ALTER TABLE $tbl " +
            s"SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 HOURS')")
          val cachedVersion = latestVersion(tbl)
          // SQL time travel loads the latest table, then pins it with withVersion. Do the two
          // steps separately to put a commit between them.
          val latestTable = loadCatalogTable(tbl)
          // Time travel to the latest version is allowed.
          latestTable.withVersion(cachedVersion)
          // Another writer commits a new version. A V1 commit does not refresh the V2 cache.
          setupSql(s"INSERT INTO $tbl VALUES (100)")
          // The cache may still hold cachedVersion. Like V1, V2 must compare with the new latest
          // version and reject cachedVersion.
          checkError(
            intercept[AnalysisException](latestTable.withVersion(cachedVersion)),
            "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION",
            sqlState = "0AKDC",
            parameters = Map("deletedFileRetention" -> "0"))
        }
      }
    }
  }

  test("V2 time travel to a newer latest version succeeds at zero retention") {
    Seq("0", "1h").foreach { stalenessLimit =>
      withTestTable { (tbl, _, _) =>
        withSQLConf(enforceRetentionKey -> "true", stalenessLimitKey -> stalenessLimit) {
          setupSql(s"ALTER TABLE $tbl " +
            s"SET TBLPROPERTIES ('delta.deletedFileRetentionDuration' = 'interval 0 HOURS')")
          val latestTable = loadCatalogTable(tbl)
          // The latest version is always allowed, even with zero retention.
          latestTable.withVersion(latestVersion(tbl))
          // Another writer commits. The cached latest now trails the table.
          setupSql(s"INSERT INTO $tbl VALUES (100)")
          // The new latest version is allowed too. A stale latest would compare as older and
          // reject it, because its commit is older than zero retention.
          latestTable.withVersion(latestVersion(tbl))
        }
      }
    }
  }
}
