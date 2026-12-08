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

package org.apache.spark.sql.delta.catalog.v2

import java.lang.reflect.Method
import java.util.Optional

import org.apache.spark.sql.delta.{DeltaAnalysisException, DeltaIllegalStateException, DeltaTableProvider}
import org.apache.spark.sql.delta.catalog.{DeltaCatalog, DeltaCatalogLike}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest

import org.apache.spark.SparkConf
import org.apache.spark.sql.{AnalysisException, DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.util.QuotingUtils
import org.apache.spark.sql.connector.catalog.{Identifier, SupportsWrite, TableCatalog, TransactionalCatalogPlugin}
import org.apache.spark.sql.connector.catalog.transactions.{Transaction, TransactionInfo}
import org.apache.spark.sql.connector.write.LogicalWriteInfo
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * End-to-end coverage of the transactional Delta catalog: a v2 write over a transactional Delta
 * session catalog begins a catalog-scoped [[DeltaV2SparkTransaction]].
 */
class DeltaV2SparkTransactionCatalogSuite
    extends QueryTest
    with SharedSparkSession
    with DeltaSQLCommandTest
    with DeltaTableProvider {

  import DeltaV2SparkTransactionCatalogSuite._

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf.set(DeltaSQLConf.V2_TRANSACTIONS_ENABLED.key, "true")
    // A v2 transaction only begins when the catalog serves v2 tables.
    // Exercise these tests under STRICT.
    conf.set(DeltaSQLConf.V2_ENABLE_MODE.key, "STRICT")
    sessionCatalogImpl.foreach(impl =>
      conf.set(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, impl))
    conf
  }

  /**
   * The session catalog implementation to register.
   * Defaults to a recording transactional catalog.
   */
  protected def sessionCatalogImpl: Option[String] =
    Some(classOf[DeltaV2TestTransactionalCatalog].getName)

  /** Whether this build provides the FileWrite API needed for transactional writes. */
  protected def supportsTransactionalWrites: Boolean =
    false

  protected def withV2CompatibleWrite[T](statement: => T): T = statement

  /** Runs a write and checks the transaction boundary supported by this build. */
  protected def validate(write: => DataFrame): Unit = {
    DeltaV2TestTransactionalCatalog.lastTransaction = null
    if (supportsTransactionalWrites) {
      write
    } else {
      checkError(
        exception = intercept[DeltaIllegalStateException](write),
        condition = "INTERNAL_ERROR",
        sqlState = "XX000",
        parameters = Map("message" -> "DSv2 transactions require the FileWrite API."))
    }
    assert(Option(DeltaV2TestTransactionalCatalog.lastTransaction)
      .exists(_.isInstanceOf[DeltaV2SparkTransaction]),
      "a write over the transactional session catalog should begin a DeltaV2SparkTransaction")
  }

  private def executeWithV1(statement: String): Unit = {
    // Use a nontransactional catalog for fixture writes.
    val session = spark.newSession()
    session.conf.set(
      SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key,
      classOf[DeltaCatalog].getName)
    session.conf.set(DeltaSQLConf.V2_ENABLE_MODE.key, "NONE")
    session.conf.set(DeltaSQLConf.V2_TRANSACTIONS_ENABLED.key, "false")
    val database = spark.catalog.currentDatabase
    session.withActive {
      session.catalog.setCurrentDatabase(database)
      session.sql(statement)
    }
  }

  private def currentTableVersion(tableName: String): Long =
    withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "NONE") {
      sql(s"DESCRIBE HISTORY $tableName LIMIT 1").select("version").head().getLong(0)
    }

  test("the session Delta catalog is a TransactionalCatalogPlugin") {
    val sessionCatalog = spark.sessionState.catalogManager.v2SessionCatalog
    assert(sessionCatalog.isInstanceOf[TransactionalCatalogPlugin])
  }

  test("Writes begin a DeltaV2SparkTransaction") {
    withTable("t") {
      sql(s"CREATE TABLE t (id INT) USING $tableProvider")
      val versionBefore = currentTableVersion("t")
      validate { withV2CompatibleWrite(sql("INSERT INTO t VALUES (1), (2)")) }
      val expected = if (supportsTransactionalWrites) Seq(Row(1), Row(2)) else Seq.empty[Row]
      checkAnswer(sql("SELECT id FROM t ORDER BY id"), expected)
      assert(currentTableVersion("t") === versionBefore +
        (if (supportsTransactionalWrites) 1 else 0))
    }
  }

  test("a read+write over the same table begins a transaction") {
    withTable("t") {
      sql(s"CREATE TABLE t (id INT) USING $tableProvider")
      executeWithV1("INSERT INTO t VALUES (1), (2)")
      val versionBefore = currentTableVersion("t")
      validate { withV2CompatibleWrite(sql("INSERT INTO t SELECT id + 10 FROM t")) }
      val expected = if (supportsTransactionalWrites) {
        Seq(Row(1), Row(2), Row(11), Row(12))
      } else {
        Seq(Row(1), Row(2))
      }
      checkAnswer(sql("SELECT id FROM t ORDER BY id"), expected)
      assert(currentTableVersion("t") === versionBefore +
        (if (supportsTransactionalWrites) 1 else 0))
    }
  }

  test("a path-based write begins a DeltaV2SparkTransaction") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      sql(s"CREATE TABLE delta.`$path` (id INT) USING $tableProvider")
      val target = s"delta.`$path`"
      val versionBefore = currentTableVersion(target)
      validate { withV2CompatibleWrite(sql(s"INSERT INTO $target VALUES (1), (2)")) }
      val expected = if (supportsTransactionalWrites) Seq(Row(1), Row(2)) else Seq.empty[Row]
      checkAnswer(sql(s"SELECT id FROM $target ORDER BY id"), expected)
      assert(currentTableVersion(target) === versionBefore +
        (if (supportsTransactionalWrites) 1 else 0))
    }
  }

  test("changes clause resolves through the transactional catalog inside a write") {
    withTable("src", "dst") {
      // The read-time (v2) CDF path needs row tracking on the source.
      sql(
        s"""CREATE TABLE src (id BIGINT) USING $tableProvider TBLPROPERTIES (
          |  'delta.enableChangeDataFeed' = 'false',
          |  'delta.enableRowTracking' = 'true',
          |  'delta.enableDeletionVectors' = 'false'
          |)""".stripMargin)
      executeWithV1("INSERT INTO src VALUES (1)") // v1
      executeWithV1("INSERT INTO src VALUES (2)") // v2
      executeWithV1("INSERT INTO src VALUES (3)") // v3
      sql(s"CREATE TABLE dst (id BIGINT) USING $tableProvider")

      val versionBefore = currentTableVersion("dst")
      withSQLConf(DeltaSQLConf.DELTA_CHANGELOG_V2_ENABLED.key -> "true") {
        // Only version 2 is in range, so a wrong range would put more rows in dst.
        validate {
          withV2CompatibleWrite {
            sql("INSERT INTO dst SELECT id FROM src CHANGES FROM VERSION 2 TO VERSION 2")
          }
        }
      }
      val expected = if (supportsTransactionalWrites) Seq(Row(2L)) else Seq.empty[Row]
      checkAnswer(sql("SELECT id FROM dst"), expected)
      assert(currentTableVersion("dst") === versionBefore +
        (if (supportsTransactionalWrites) 1 else 0))
    }
  }

  Seq("whole table" -> "", "partition" -> " WHERE part = 1").foreach {
    case (description, predicate) =>
      test(s"transactional DELETE of $description leaves the table unchanged") {
        withTable("t") {
          sql(s"CREATE TABLE t (id INT, part INT) USING $tableProvider PARTITIONED BY (part)")
          executeWithV1("INSERT INTO t VALUES (1, 1), (2, 2)")
          val versionBefore = currentTableVersion("t")

          val error = intercept[AnalysisException] {
            withV2CompatibleWrite(sql(s"DELETE FROM t$predicate"))
          }
          checkError(
            exception = error,
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = "0A000",
            parameters = Map(
              "tableName" -> QuotingUtils.quoteIdentifier(
                s"${spark.catalog.currentCatalog}.${spark.catalog.currentDatabase}.t"),
              "operation" -> (if (predicate.isEmpty) {
                "DELETE in a Spark transaction"
              } else {
                "row-level writes in a Spark transaction"
              })))
          assert(currentTableVersion("t") === versionBefore)
          checkAnswer(sql("SELECT * FROM t"), Seq(Row(1, 1), Row(2, 2)))
        }
      }
  }

  test("a pinned streaming writer is rejected before changing the table") {
    withTable("t") {
      sql(s"CREATE TABLE t (id INT) USING $tableProvider")
      executeWithV1("INSERT INTO t VALUES (1)")
      val versionBefore = currentTableVersion("t")
      val catalog = spark.sessionState.catalogManager.catalog(spark.catalog.currentCatalog())
        .asInstanceOf[TransactionalCatalogPlugin]
      val transaction = catalog.beginTransaction(new TransactionInfo {
        override def id(): String = "unsupported-streaming-write"
      })
      try {
        val ident = Identifier.of(Array(spark.catalog.currentDatabase), "t")
        val table = transaction.catalog().asInstanceOf[TableCatalog].loadTable(ident)
          .asInstanceOf[SupportsWrite]
        val info = new LogicalWriteInfo {
          override def queryId(): String = "unsupported-streaming-write"
          override def schema(): StructType = table.schema()
          override def options(): CaseInsensitiveStringMap = CaseInsensitiveStringMap.empty()
          override def rowIdSchema(): Optional[StructType] = Optional.empty()
          override def metadataSchema(): Optional[StructType] = Optional.empty()
        }
        def streamingWrite(): Unit = {
          table.newWriteBuilder(info).build().toStreaming()
        }
        if (supportsTransactionalWrites) {
          checkError(
            exception = intercept[AnalysisException](streamingWrite()),
            condition = "UNSUPPORTED_FEATURE.TABLE_OPERATION",
            sqlState = "0A000",
            parameters = Map(
              "tableName" -> Seq(spark.catalog.currentCatalog, spark.catalog.currentDatabase, "t")
                .map(QuotingUtils.quoteIdentifier).mkString("."),
              "operation" -> "streaming writes in a Spark transaction"))
        } else {
          checkError(
            exception = intercept[DeltaIllegalStateException](streamingWrite()),
            condition = "INTERNAL_ERROR",
            sqlState = "XX000",
            parameters = Map("message" -> "DSv2 transactions require the FileWrite API."))
        }
      } finally {
        try transaction.abort()
        finally transaction.close()
      }
      assert(currentTableVersion("t") === versionBefore)
      checkAnswer(sql("SELECT * FROM t"), Seq(Row(1)))
    }
  }

  test("DeltaV2SparkTransactionCatalog forwards every catalog method DeltaCatalog implements") {
    // Compare the concrete delegate `DeltaCatalog`against the wrapper. Anything the
    // real delegate implements must be forwarded by the DeltaV2SparkTransactionCatalog wrapper
    // to the delegate.
    val impl = classOf[DeltaCatalog]
    val wrapper = classOf[DeltaV2SparkTransactionCatalog]

    def isRealMethod(m: Method): Boolean =
      !m.isSynthetic && !m.isBridge && !m.getName.contains("$")

    def signature(m: Method): String =
      s"${m.getName}(${m.getParameterTypes.map(_.getSimpleName).mkString(", ")})"

    def declaringClassOn(clazz: Class[_], m: Method): Class[_] =
      clazz.getMethod(m.getName, m.getParameterTypes: _*).getDeclaringClass

    // Methods DeltaCatalog implements that the wrapper intentionally does not forward.
    // Each entry should be verified to be safe. Currently none.
    val allowedUnforwardedNames = Set.empty[String]

    // DeltaCatalogLike is the flattened catalog contract (the catalog interfaces plus the
    // Delta-specific declarations), so its method surface is the set the wrapper must forward.
    val missing = classOf[DeltaCatalogLike].getMethods.toSeq
      .filter(isRealMethod)
      .filterNot(m => allowedUnforwardedNames.contains(m.getName))
      // Keep only methods DeltaCatalog implements (not left as an interface default).
      .filter(m => !declaringClassOn(impl, m).isInterface)
      // Flag those the wrapper does not override to forward.
      .filter(m => declaringClassOn(wrapper, m) != wrapper)
      .map(signature)
      .toSet

    assert(missing.isEmpty,
      "The wrapper must forward every catalog method DeltaCatalog implements. Missing " +
        s"forwards: ${missing.toSeq.sorted.mkString(", ")}. Add each to `delegate`, or to " +
        "`allowedUnforwardedNames` if the inherited default already reaches the delegate.")
  }
}

abstract class DeltaV2CatalogTransactionConfigGuardTestBase
    extends QueryTest
    with SharedSparkSession
    with DeltaSQLCommandTest
    with DeltaTableProvider {

  /** The inconsistent startup configuration the session is registered with. */
  protected def inconsistentConf: Seq[(String, String)]

  /** The error condition the guard is expected to raise when the catalog is registered. */
  protected def expectedErrorCondition: String

  override protected def sparkConf: SparkConf = {
    val conf = super.sparkConf.set(
      SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key, classOf[DeltaV2TransactionalCatalog].getName)
    inconsistentConf.foreach { case (key, value) => conf.set(key, value) }
    conf
  }

  test("registering a transactional catalog with an inconsistent config fails fast") {
    checkError(
      exception = intercept[DeltaAnalysisException] {
        sql(s"CREATE TABLE t (id INT) USING $tableProvider")
      },
      condition = expectedErrorCondition)
  }
}

/** v2 transactions disabled while a transactional session catalog is registered. */
class DeltaV2CatalogTransactionsDisabledGuardSuite
    extends DeltaV2CatalogTransactionConfigGuardTestBase {
  override protected def inconsistentConf: Seq[(String, String)] = Seq(
    DeltaSQLConf.V2_TRANSACTIONS_ENABLED.key -> "false",
    DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT")

  override protected def expectedErrorCondition: String =
    "DELTAV2_TRANSACTIONS_INCONSISTENT_CONFIG.CATALOG_MISMATCH"
}

/** v2 transactions enabled but the connector does not serve v2 tables (not STRICT). */
class DeltaV2CatalogTransactionsNonStrictGuardSuite
    extends DeltaV2CatalogTransactionConfigGuardTestBase {
  override protected def inconsistentConf: Seq[(String, String)] = Seq(
    DeltaSQLConf.V2_TRANSACTIONS_ENABLED.key -> "true",
    DeltaSQLConf.V2_ENABLE_MODE.key -> "NONE")

  override protected def expectedErrorCondition: String =
    "DELTAV2_TRANSACTIONS_INCONSISTENT_CONFIG.REQUIRES_V2_CONNECTOR"
}

object DeltaV2SparkTransactionCatalogSuite {
  /**
   * Transactional Delta session catalog that records the last transaction it begins. This allows
   * tests to inspect it. This mirrors Spark's `InMemoryRowLevelOperationTableCatalog`. Can be
   * registered via `spark.sql.catalog.spark_catalog`.
   */
  class DeltaV2TestTransactionalCatalog extends DeltaV2TransactionalCatalog {
    override def beginTransaction(info: TransactionInfo): Transaction = {
      val txn = super.beginTransaction(info)
      DeltaV2TestTransactionalCatalog.lastTransaction = txn
      txn
    }
  }

  object DeltaV2TestTransactionalCatalog {
    @volatile var lastTransaction: Transaction = _
  }
}
