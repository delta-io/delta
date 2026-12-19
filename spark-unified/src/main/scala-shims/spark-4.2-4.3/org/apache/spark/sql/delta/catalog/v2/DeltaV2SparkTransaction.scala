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

import java.util

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.sql.delta.{DeltaErrors, DeltaIllegalStateException, DeltaV2Mode}
import org.apache.spark.sql.delta.catalog.{DeltaTableV2, DeltaV2TableMarker}
import org.apache.spark.sql.delta.catalog.DeltaCatalogLike
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table
import org.apache.spark.sql.delta.v2.transaction.{DeltaV2TableTransaction, DeltaV2TableTransactionSupport, DeltaV2TransactionAssertions}
import org.apache.hadoop.fs.Path

import org.apache.spark.internal.MDC
import org.apache.spark.sql.connector.catalog.{CatalogPlugin, Changelog, ChangelogContext, Column, Identifier, NamespaceChange, StagedTable, Table, TableCatalog, TableCatalogCapability, TableChange}
import org.apache.spark.sql.connector.catalog.TableInfo
import org.apache.spark.sql.connector.catalog.functions.UnboundFunction
import org.apache.spark.sql.connector.catalog.transactions.{Transaction => SparkTransaction, TransactionInfo => SparkTransactionInfo}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.connector.metric.CustomMetric
import org.apache.spark.sql.connector.read.Scan
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Catalog-scoped v2 [[SparkTransaction]]. V2 transactions are initialized by catalogs that
 * implement the [[TransactionalCatalogPlugin]] and are managed by Spark.
 *
 * Transaction layers. One Spark transaction spans the write statement. Under it, the target table
 * owns one operation-scoped table transaction. The latter wraps the DSv1 OptimisticTransaction
 * that actually commits to the log:
 *
 *   DeltaV2SparkTransaction          Catalog-scoped, the only one Spark sees. Initiated by
 *     |                              `DeltaV2TransactionalCatalog` at pre-analysis. Allows to pin
 *     |                              participating tables and keep track of scans.
 *     v
 *   DeltaV2TableTransaction          Target table transaction of the write operation. Initiated
 *     |                              with the pinned table. The write stages its actions into it.
 *     |                              At commit, it opens the Optimistic Transaction and replays
 *     |                              the recorded read set onto it.
 *     v
 *   DeltaV2OptimisticTransaction     The DSv1 optimistic transaction that commits to the log.
 *
 * Thread safety: the lifecycle methods (`commit`, `abort`, `close`) are not thread-safe. Spark
 * calls them from the thread that executes the write, including nested query executions that
 * share the transaction and may abort it again. Table loads through the transaction catalog may
 * run concurrently, so one lock guards both pinning maps. Delta's composite ID is the
 * source of truth for deduplication. Once an identifier resolves to a composite ID, subsequent
 * lookups reuse it. Concurrent misses may load independently before one pin is published.
 */
private[catalog] class DeltaV2SparkTransaction(
    delegate: DeltaCatalogLike,
    val info: SparkTransactionInfo)
  extends SparkTransaction {

  // The transaction-scoped catalog is created along with the transaction.
  private val txnCatalog: DeltaV2SparkTransactionCatalog =
    new DeltaV2SparkTransactionCatalog(delegate)

  override def catalog(): CatalogPlugin = txnCatalog

  // The lifecycle state. `@volatile` is defensive: the lifecycle is single-threaded (see above).
  @volatile private var currentState: DeltaV2SparkTransaction.State =
    DeltaV2SparkTransaction.Active
  private[delta] def state: DeltaV2SparkTransaction.State = currentState

  // Per the `Transaction` contract, committing a finalized transaction is an error.
  override def commit(): Unit = {
    if (currentState != DeltaV2SparkTransaction.Active) {
      throw new DeltaIllegalStateException(
        errorClass = "INTERNAL_ERROR",
        messageParameters =
          Array(s"Cannot commit transaction ${info.id}: it is already $currentState."))
    }
    try {
      // A table transaction must only start at commit (see `DeltaV2TableTransaction`). Outside
      // tests an early start is harmless (the snapshot is pinned), so it is only recorded.
      DeltaV2TransactionAssertions.assert(
        !txnCatalog.tableTransactionStarted,
        "tableTransactionStartedBeforeCommit",
        s"Transaction ${info.id}: a table transaction started before commit.")(
        Map("txnId" -> info.id))

      txnCatalog.tableTransaction match {
        case Some(tableTransaction) => tableTransaction.commit()
        case None =>
          val pinned = txnCatalog.pinnedTableClasses
          DeltaV2TransactionAssertions.assertAndThrow(
            condition = false,
            "writeTargetWithoutTransactionSupport",
            s"Cannot commit transaction ${info.id}: no table staged a write. " +
              s"Pinned tables: ${pinned.mkString(", ")}.")(
            Map("txnId" -> info.id, "pinnedTables" -> pinned))
      }
    } catch {
      case NonFatal(e) =>
        // Spark aborts a transaction whose commit failed.
        DeltaV2SparkTransaction.logAbortOnCommitFailure(info.id, e)
        abort()
        throw e
    }
    currentState = DeltaV2SparkTransaction.Committed
  }

  // Idempotent, as the `Transaction` contract requires. Discards the state of every pinned table.
  override def abort(): Unit = {
    if (currentState == DeltaV2SparkTransaction.Active) {
      try txnCatalog.abortTables()
      finally currentState = DeltaV2SparkTransaction.Aborted
    }
  }

  // Idempotent, as the `Transaction` contract requires.
  override def close(): Unit = txnCatalog.closeTables()

  override def registerScans(scans: Array[Scan]): Boolean = false
}

object DeltaV2SparkTransaction extends DeltaLogging {
  /** Lifecycle state of a [[SparkTransaction]]. */
  sealed trait State
  case object Active extends State
  case object Committed extends State
  case object Aborted extends State

  // Logs from the companion, so the transaction class mixes in no logging trait.
  private def logAbortOnCommitFailure(txnId: String, e: Throwable): Unit =
    logWarning(log"Aborting transaction ${MDC(DeltaLogKeys.TXN_ID, txnId)}: " +
      log"${MDC(DeltaLogKeys.ERROR, e.getMessage)}")
}

/**
 * A transaction-scoped catalog. This is the Delta implementation of a core pattern of the v2
 * transaction machinery. The main idea is to create a dedicated catalog instance for each Spark
 * transaction, tied to the lifecycle of that transaction. It is implemented as a decorator of the
 * actual catalog. It forwards calls to the delegate and pins current-version Delta tables by
 * composite identity (metadata ID and qualified path). Compatible references to the same identity
 * share one table instance and snapshot. Mixing named and path accesses, or different catalog
 * registrations of one identity, is rejected to preserve catalog context. Non-Delta tables pass
 * through unpinned.
 *
 * It extends [[DeltaCatalogLike]] (the shared Delta catalog contract) rather than the concrete
 * catalog, so it inherits none of that catalog's instance state. The contract bundles the full
 * catalog surface the wrapper must expose. Thus, the decorator stays type-compatible with the real
 * catalog. A type check the engine performs on a catalog (e.g. `case c: SupportsNamespaces`)
 * resolves the same on the wrapper as on the real catalog. This matters because the transaction
 * machinery substitutes the wrapper for the session catalog by name, so a namespace, function,
 * or staging check must not start failing on it.
 *
 * The contract alone does NOT force the wrapper to forward every call: a method backed by a Java
 * default is silently satisfied by that default. We therefore exhaustively override every method
 * to forward it to `delegate`; the reflection test in DeltaV2SparkTransactionCatalogSuite enforces
 * that none is missed.
 *
 */
private[catalog] class DeltaV2SparkTransactionCatalog(delegate: DeltaCatalogLike)
  extends DeltaCatalogLike
    with TableCatalog {

  override def name(): String = delegate.name()

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit =
    delegate.initialize(name, options)

  override def setDelegateCatalog(sessionCatalog: CatalogPlugin): Unit =
    delegate.setDelegateCatalog(sessionCatalog)

  private case class CompositeTableId(tableId: String, tablePath: Path)

  private case class PinnedTable(
      table: Table
  )

  // One lock protects both maps. Catalog I/O and table lifecycle operations stay outside it.
  private class PinningState {
    private val tableKeys = mutable.HashMap.empty[Identifier, CompositeTableId]
    private val pinnedTables = mutable.HashMap.empty[CompositeTableId, PinnedTable]

    def lookup(ident: Identifier): Option[Table] = synchronized {
      tableKeys.get(ident).map { key =>
        val pinned = pinnedTables(key)
        validateAccess(key, pinned, ident, loaded = None)
        pinned.table
      }
    }

    def pin(
        ident: Identifier,
        resolvedKey: CompositeTableId,
        loaded: Table): Table = synchronized {
      // Another load may have pinned this identifier while catalog I/O was running.
      // The first resolution of an identifier wins even if analysis settings later change.
      // A discarded candidate is never returned for scan or write planning, so it has no reads
      // or staged actions. Table-transaction starts with empty state during loading,
      // composite-ID access opens no optimistic transaction, and close is a no-op. Discarding
      // the candidate needs no cleanup.
      val key = tableKeys.getOrElse(ident, resolvedKey)
      val pinned = pinnedTables.getOrElse(
        key, PinnedTable(
          loaded
        ))

      // Reject incompatible access before publishing either mapping.
      validateAccess(key, pinned, ident, Some(loaded))
      pinnedTables.getOrElseUpdate(key, pinned)
      tableKeys.getOrElseUpdate(ident, key)
      pinned.table
    }

    private def validateAccess(
        key: CompositeTableId,
        pinned: PinnedTable,
        ident: Identifier,
        loaded: Option[Table]): Unit = {
      loaded.foreach { candidate =>
        (pinned.table, candidate) match {
          case (previous: DeltaV2TableMarker, current: DeltaV2TableMarker) =>
            val previousCatalog = Option(previous.getCatalogTable().orElse(null))
            val currentCatalog = Option(current.getCatalogTable().orElse(null))
            (previousCatalog, currentCatalog) match {
              // A shared instance must not substitute another registration's catalog metadata.
              // Compare resolved registrations so case variants of one name still share a pin.
              case (Some(first), Some(second)) if first.identifier != second.identifier =>
                throw DeltaErrors.deltaV2TransactionMixedCatalogRegistrations(
                  first.identifier.quotedString, second.identifier.quotedString)
              case _ if previousCatalog.isDefined != currentCatalog.isDefined =>
                throw DeltaErrors.deltaV2TransactionMixedTableAccess(key.tablePath)
              case _ =>
            }
          case _ =>
        }
      }

    }

    def tables: Seq[Table] = synchronized {
      pinnedTables.valuesIterator.map(_.table).toVector
    }

    def tablesByIdentity: Map[CompositeTableId, Table] = synchronized {
      pinnedTables.iterator.map { case (key, pinned) => key -> pinned.table }.toMap
    }

    def tablesByIdentifier: Map[Identifier, Table] = synchronized {
      tableKeys.iterator.map { case (ident, key) => ident -> pinnedTables(key).table }.toMap
    }
  }

  // Entries live for this statement. Non-Delta reads remain unpinned, as in DSv1.
  private val pinningState = new PinningState

  /**
   * Finds the table transaction by inspecting the pinned tables.
   * There can be only a single open table transaction per operation.
   */
  private[catalog] def tableTransaction: Option[DeltaV2TableTransaction] =
    writeTarget.flatMap(_.activeTransaction())


  private def writeTarget: Option[DeltaV2TableTransactionSupport] = {
    val targets = pinningState.tables.collect {
      case table: DeltaV2TableTransactionSupport if table.activeTransaction().isDefined => table
    }
    DeltaV2TransactionAssertions.assertAndThrow(
      targets.size <= 1,
      "multipleWriteTargets",
      s"Expected at most one table transaction. Found ${targets.size}")(
      Map("phase" -> "commit", "writeTargets" -> targets.size))
    targets.headOption
  }

  /** `identifier -> table class` of every pinned table. Only used for diagnostics. */
  private[catalog] def pinnedTableClasses: Seq[String] =
    pinningState.tablesByIdentifier.toSeq.map { case (ident, table) =>
      s"$ident -> ${table.getClass.getSimpleName}"
    }

  /** Whether the table transaction of a pinned table started. */
  private[catalog] def tableTransactionStarted: Boolean = pinningState.tables.exists {
    case table: DeltaV2TableTransactionSupport => table.tableTransactionStarted
    case _ => false
  }

  /**
   * Aborts the table transactions of the pinned tables.
   * Note, there can be only a single table with transactional context. We are defensively
   * calling abort in all pinned tables.
   */
  private[catalog] def abortTables(): Unit = {
    // Commit checks this too, but a statement that fails before commit only reaches abort.
    // Abort must still discard the state of every table, so a violation is only recorded.
    val writeTargets = pinningState.tablesByIdentity.toSeq.collect {
      case (compositeId, table: DeltaV2TableTransactionSupport)
          if table.activeTransaction().isDefined => compositeId.toString
    }
    DeltaV2TransactionAssertions.assert(
      writeTargets.size <= 1,
      "multipleWriteTargets",
      s"Aborting with ${writeTargets.size} table transactions. Expected at most one.")(
      Map("phase" -> "abort", "writeTargets" -> writeTargets))

    pinningState.tables.foreach {
      case table: DeltaV2TableTransactionSupport => table.abortTransaction()
      case _ =>
    }
  }

  /**
   * Closes the table transactions of the pinned tables.
   * Note, there can be only a single table with transactional context. We are defensively
   * calling close in all pinned tables.
   */
  private[catalog] def closeTables(): Unit = pinningState.tables.foreach {
    case table: DeltaV2TableTransactionSupport => table.closeTransaction()
    case _ =>
  }

  /** Test accessor: joins identifier aliases to their canonical pinned tables. */
  private[delta] def pinnedTablesForTesting: scala.collection.Map[Identifier, Table] =
    pinningState.tablesByIdentifier

  // Each identifier caches its first resolved composite ID. Compatible aliases of the same Delta
  // identity share one pinned snapshot and scan-tracking state. Mixed name/path references and
  // different catalog registrations of one identity are rejected to preserve catalog context.
  // Entries live until the statement finishes; lifecycle methods do not race with table loads.
  //
  // The other overloads are not overridden: their `TableCatalog` defaults route current-version
  // reads and writes here, and time travel to `loadTable(ident, version | timestamp)`.
  // The write privileges are ignored, as in `DeltaCatalog`.
  //
  // Not pinned:
  // - time travel (fixed to the requested version, neither checked by `requireTransactional`
  //   nor tracked).
  // - `loadChangelog` (CDF reads are not tracked).
  override def loadTable(ident: Identifier): Table = pinningState.lookup(ident).getOrElse {
    // Catalog I/O and composite-ID access must not hold the pinning-state lock.
    val loaded = delegate.loadTable(ident)
    loaded match {
      // The delegate resolves path-suffix time travel inside this ordinary loadTable overload.
      // Historical reads keep their requested snapshot and do not join the transaction.
      case table: DeltaV2Table if table.isTimeTravel => table
      case delta: DeltaV2TableMarker =>
        requireTransactional(ident, delta)
        // Reading the Kernel composite ID does not open an OptimisticTransaction.
        val (tableId, tablePath) = delta.compositeId
        pinningState.pin(ident, CompositeTableId(tableId, tablePath), delta)
      // Non-Delta reads (e.g. parquet) can participate without pinning or scan tracking.
      case table => requireTransactional(ident, table)
    }
  }
  // A V1 Delta table cannot join the transaction. Fail instead of silently
  // falling back. Non-Delta tables pass through: as in DSv1. Their reads are neither pinned
  // nor tracked.
  private def requireTransactional(ident: Identifier, table: Table): Table = table match {
    case transactional: DeltaV2TableTransactionSupport =>
      transactional.markPinnedByTransaction()
      table
    case v1: DeltaTableV2 =>
      val conf = SQLConf.get
      DeltaV2TransactionAssertions.assertAndThrow(
        condition = false,
        "v1TableInTransaction",
        s"Table $ident resolved to non-transactional ${table.getClass.getSimpleName} " +
          "inside a DSv2 transaction.")(
        Map(
          "identifier" -> ident.toString,
          "pathBased" -> v1.catalogTable.isEmpty,
          "timeTravel" -> v1.timeTravelOpt.isDefined,
          "v2EnableMode" -> DeltaV2Mode(conf).getMode,
          "protocol" -> protocolDiagnostics(v1)))
      table // Unreachable: assertAndThrow always throws above.
    case other => other
  }
  // Diagnostics only. Failing to load the snapshot must not replace the error being reported.
  private def protocolDiagnostics(v1: DeltaTableV2): Map[String, Any] =
    try {
      val protocol = v1.initialSnapshot.protocol
      Map(
        "minReaderVersion" -> protocol.minReaderVersion,
        "minWriterVersion" -> protocol.minWriterVersion,
        "features" -> protocol.readerAndWriterFeatureNames.toSeq.sorted)
    } catch {
      case NonFatal(e) => Map("loadFailure" -> e.getClass.getName)
    }

  override def loadTable(ident: Identifier, timestamp: Long): Table =
    delegate.loadTable(ident, timestamp)

  override def loadTable(ident: Identifier, version: String): Table =
    delegate.loadTable(ident, version)

  override def createTable(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table =
    delegate.createTable(ident, columns, partitions, properties)

  override def createTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table =
    delegate.createTable(ident, schema, partitions, properties)

  override def createTableLike(
      ident: Identifier,
      tableInfo: TableInfo,
      sourceTable: Table): Table =
    delegate.createTableLike(ident, tableInfo, sourceTable)

  override def stageCreate(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    delegate.stageCreate(ident, columns, partitions, properties)

  override def stageCreate(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    delegate.stageCreate(ident, schema, partitions, properties)

  override def stageReplace(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    delegate.stageReplace(ident, columns, partitions, properties)

  override def stageReplace(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    delegate.stageReplace(ident, schema, partitions, properties)

  override def stageCreateOrReplace(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    delegate.stageCreateOrReplace(ident, columns, partitions, properties)

  override def stageCreateOrReplace(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    delegate.stageCreateOrReplace(ident, schema, partitions, properties)

  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    delegate.alterTable(ident, changes: _*)

  override def tableExists(ident: Identifier): Boolean = delegate.tableExists(ident)

  override def loadChangelog(
      ident: Identifier,
      changelogContext: ChangelogContext,
      options: CaseInsensitiveStringMap): Changelog =
    delegate.loadChangelog(ident, changelogContext, options)

  override def defaultNamespace(): Array[String] = delegate.defaultNamespace()

  override def capabilities(): util.Set[TableCatalogCapability] = delegate.capabilities()

  override def supportedCustomMetrics(): Array[CustomMetric] = delegate.supportedCustomMetrics()

  override def listTables(namespace: Array[String]): Array[Identifier] =
    delegate.listTables(namespace)

  override def invalidateTable(ident: Identifier): Unit = delegate.invalidateTable(ident)

  override def dropTable(ident: Identifier): Boolean = delegate.dropTable(ident)

  override def purgeTable(ident: Identifier): Boolean = delegate.purgeTable(ident)

  override def renameTable(oldIdent: Identifier, newIdent: Identifier): Unit =
    delegate.renameTable(oldIdent, newIdent)

  override def listNamespaces(): Array[Array[String]] = delegate.listNamespaces()

  override def listNamespaces(namespace: Array[String]): Array[Array[String]] =
    delegate.listNamespaces(namespace)

  override def namespaceExists(namespace: Array[String]): Boolean =
    delegate.namespaceExists(namespace)

  override def loadNamespaceMetadata(namespace: Array[String]): util.Map[String, String] =
    delegate.loadNamespaceMetadata(namespace)

  override def createNamespace(
      namespace: Array[String],
      metadata: util.Map[String, String]): Unit =
    delegate.createNamespace(namespace, metadata)

  override def alterNamespace(namespace: Array[String], changes: NamespaceChange*): Unit =
    delegate.alterNamespace(namespace, changes: _*)

  override def dropNamespace(namespace: Array[String], cascade: Boolean): Boolean =
    delegate.dropNamespace(namespace, cascade)

  override def loadFunction(ident: Identifier): UnboundFunction = delegate.loadFunction(ident)

  override def listFunctions(namespace: Array[String]): Array[Identifier] =
    delegate.listFunctions(namespace)

  override def functionExists(ident: Identifier): Boolean = delegate.functionExists(ident)

}
