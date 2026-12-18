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

// scalastyle:off import.ordering.noEmptyLine
import java.io.IOException
import java.lang.ref.WeakReference
import java.net.URI
import java.util.concurrent.TimeUnit

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try
import scala.util.control.NonFatal

import com.databricks.spark.util.TagDefinition
import com.databricks.spark.util.TagDefinitions._
import org.apache.spark.sql.delta.DataFrameUtils
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.amt.AMTManifestReader
import org.apache.spark.sql.delta.commands.WriteIntoDelta
import org.apache.spark.sql.delta.coordinatedcommits.CoordinatedCommitsUtils
import org.apache.spark.sql.delta.files.{TahoeBatchFileIndex, TahoeLogFileIndex}
import org.apache.spark.sql.delta.metering.{DeltaLogging, DeltaLoggingProvider, ThrottledEventLogger}
import org.apache.spark.sql.delta.redirect.RedirectFeature
import org.apache.spark.sql.delta.schema.{SchemaMergingUtils, SchemaUtils}
import org.apache.spark.sql.delta.sources._
import org.apache.spark.sql.delta.storage.ClosableIterator._
import org.apache.spark.sql.delta.storage.LogStoreProvider
import org.apache.spark.sql.delta.util.{DeltaFileSystemOptions, FileNames, PathWithFileSystem, Utils => DeltaUtils}
import com.google.common.cache.{Cache, CacheBuilder, RemovalNotification}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}

import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.{FileSourceOptions, TableIdentifier}
import org.apache.spark.sql.catalyst.analysis.{Resolver, UnresolvedAttribute}
import org.apache.spark.sql.catalyst.catalog.{BucketSpec, CatalogStatistics, CatalogTable}
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Cast, CommonExpressionRef}
import org.apache.spark.sql.catalyst.expressions.{Expression, Literal, With}
import org.apache.spark.sql.catalyst.plans.logical.AnalysisHelper
import org.apache.spark.sql.catalyst.trees.TreePattern.{COMMON_EXPR_REF, WITH_EXPRESSION}
import org.apache.spark.sql.catalyst.util.FailFastMode
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.expressions.UserDefinedFunction
import org.apache.spark.sql.functions.{coalesce, col}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, InsertableRelation}
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.util._

/**
 * Used to query the current state of the log as well as modify it by adding
 * new atomic collections of actions.
 *
 * Internally, this class implements an optimistic concurrency control
 * algorithm to handle multiple readers or writers. Any single read
 * is guaranteed to see a consistent snapshot of the table.
 *
 * @param logPath Path of the Delta log JSONs.
 * @param dataPath Path of the data files.
 * @param options Filesystem options filtered from `allOptions`.
 * @param allOptions All options provided by the user, for example via `df.write.option()`. This
 *                   includes but not limited to filesystem and table properties.
 * @param clock Clock to be used when starting a new transaction.
 * @param initialCatalogTable The catalog table given when the log is initialized.
 */
class DeltaLog private(
    val logPath: Path,
    val dataPath: Path,
    val options: Map[String, String],
    val allOptions: Map[String, String],
    val clock: Clock,
    val initialCatalogTable: Option[CatalogTable]
  ) extends Checkpoints
  with MetadataCleanup
  with LogStoreProvider
  with SnapshotManagement
  with DeltaFileFormat
  with ProvidesUniFormConverters
  with ReadChecksum
  with DeltaLoggingProvider {

  import org.apache.spark.sql.delta.files.TahoeFileIndex
  import org.apache.spark.sql.delta.util.FileNames._

  /**
   * Recording tags for this `DeltaLog`. Uses the latest volatile snapshot's metadata id, which may
   * lag behind the snapshot a caller is operating on. Callers that hold a specific
   * [[Snapshot]]/[[SnapshotDescriptor]] should prefer logging against that instead, so the tags
   * reflect the exact snapshot version being observed.
   */
  override def getCommonTags: Map[TagDefinition, String] =
    getCommonTags(Try(unsafeVolatileSnapshot.metadata.id).getOrElse(null))

  /**
   * Variant of [[getCommonTags]] where the caller supplies the tahoe id explicitly (typically a
   * specific snapshot's `metadata.id`). Used by [[DeltaLoggingProvider]] implementations that
   * refer to a specific snapshot version (e.g. [[Snapshot]], [[OptimisticTransaction]]).
   */
  def getCommonTags(tahoeId: String): Map[TagDefinition, String] = {
    (
      Map(
        TAG_TAHOE_ID -> tahoeId,
        TAG_TAHOE_PATH -> Try(dataPath.toString).getOrElse(null)
      )
    )
  }

  /**
   * Path to sidecar directory.
   * This is intentionally kept `lazy val` as otherwise any other constructor codepaths in DeltaLog
   * (e.g. SnapshotManagement etc) will see it as null as they are executed before this line is
   * called.
   */
  lazy val sidecarDirPath: Path = FileNames.sidecarDirPath(logPath)


  protected def spark = SparkSession.active

  checkRequiredConfigurations()

  /**
   * Keep a reference to `SparkContext` used to create `DeltaLog`. `DeltaLog` cannot be used when
   * `SparkContext` is stopped. We keep the reference so that we can check whether the cache is
   * still valid and drop invalid `DeltaLog`` objects.
   */
  private val sparkContext = new WeakReference(spark.sparkContext)

  /**
   * Returns the Hadoop [[Configuration]] object which can be used to access the file system. All
   * Delta code should use this method to create the Hadoop [[Configuration]] object, so that the
   * hadoop file system configurations specified in DataFrame options will come into effect.
   */
  // scalastyle:off deltahadoopconfiguration
  final def newDeltaHadoopConf(): Configuration =
    spark.sessionState.newHadoopConfWithOptions(options)
  // scalastyle:on deltahadoopconfiguration

  /** Used to read and write physical log files and checkpoints. */
  lazy val store = createLogStore(spark)

  /** Delta History Manager containing version and commit history. */
  lazy val history = new DeltaHistoryManager(
    this, spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_HISTORY_PAR_SEARCH_THRESHOLD))

  /** Initialize the variables in SnapshotManagement. */
  createSnapshotAtInit(initialCatalogTable)

  /* --------------- *
   |  Configuration  |
   * --------------- */

  /**
   * The max lineage length of a Snapshot before Delta forces to build a Snapshot from scratch.
   * Delta will build a Snapshot on top of the previous one if it doesn't see a checkpoint.
   * However, there is a race condition that when two writers are writing at the same time,
   * a writer may fail to pick up checkpoints written by another one, and the lineage will grow
   * and finally cause StackOverflowError. Hence we have to force to build a Snapshot from scratch
   * when the lineage length is too large to avoid hitting StackOverflowError.
   */
  def maxSnapshotLineageLength: Int =
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_MAX_SNAPSHOT_LINEAGE_LENGTH)

  private[delta] def incrementalCommitEnabled: Boolean = {
    spark.conf.get(DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED)
  }

  private[delta] def shouldVerifyIncrementalCommit: Boolean = {
    spark.conf.get(DeltaSQLConf.INCREMENTAL_COMMIT_VERIFY) ||
      (DeltaUtils.isTesting
        && spark.conf.get(DeltaSQLConf.INCREMENTAL_COMMIT_FORCE_VERIFY_IN_TESTS))
  }

  /**
   * The unique identifier for this table.
   *
   * WARNING: This value is volatile and can change during the lifetime of a DeltaLog instance,
   * e.g., when the snapshot is updated and the new snapshot has a different table id. Use with
   * care.
   */
  def unsafeVolatileTableId: String = unsafeVolatileMetadata.id

  /** Returns the truncated table ID for logging purposes. */
  private[delta] def truncatedUnsafeVolatileTableId: String =
    unsafeVolatileTableId.split("-").head

  /**
   * WARNING: This API is unsafe and deprecated. It will be removed in future versions.
   * Use the above unsafeVolatileTableId to get the most recently cached table id.
   */
  @deprecated("This method is deprecated and will be removed in future versions. " +
    "Use unsafeVolatileTableId instead", "18.0")
  def tableId: String = unsafeVolatileTableId

  def getInitialCatalogTable: Option[CatalogTable] = initialCatalogTable
  /**
   * Combines the table id with the path of the table to ensure uniqueness. Normally the table id
   * should be globally unique, but nothing stops users from copying a Delta table directly to
   * a separate location, where the transaction log is copied directly, causing the table ids to
   * match. When users mutate the copied table, and then try to perform some checks joining the
   * two tables, optimizations that depend on the table id alone may not be correct. Hence we use a
   * composite id.
   */
  private[delta] def compositeId: (String, Path) = unsafeVolatileTableId -> dataPath

  /**
   * Creates a [[LogicalRelation]] for a given [[DeltaLogFileIndex]], with all necessary file source
   * options taken from the Delta Log. All reads of Delta metadata files should use this method.
   */
  def indexToRelation(
      index: DeltaLogFileIndex,
      schema: StructType = Action.logSchema): LogicalRelation = {
    DeltaLog.indexToRelation(spark, index, options, schema)
  }

  /**
   * Load the data using the FileIndex. This allows us to skip many checks that add overhead, e.g.
   * file existence checks, partitioning schema inference.
   */
  def loadIndex(
      index: DeltaLogFileIndex,
      schema: StructType = Action.logSchema): DataFrame = {
    DataFrameUtils.ofRows(spark, indexToRelation(index, schema))
  }

  /* ------------------ *
   |  Delta Management  |
   * ------------------ */

  /**
   * Returns a new [[OptimisticTransaction]] that can be used to read the current state of the log
   * and then commit updates. The reads and updates will be checked for logical conflicts with any
   * concurrent writes to the log, and post-commit hooks can be used to notify the table's catalog
   * of schema changes, etc.
   *
   * Note that all reads in a transaction must go through the returned transaction object, and not
   * directly to the [[DeltaLog]] otherwise they will not be checked for conflicts.
   *
   * @param catalogTableOpt The [[CatalogTable]] for the table this transaction updates. Passing
   * None asserts this is a path-based table with no catalog entry.
   *
   * @param snapshotOpt THe [[Snapshot]] this transaction should use, if not latest.
   */
  def startTransaction(
      catalogTableOpt: Option[CatalogTable],
      snapshotOpt: Option[Snapshot] = None): OptimisticTransaction = {
    TransactionExecutionObserver.getObserver.startingTransaction {
      new OptimisticTransaction(this, catalogTableOpt, snapshotOpt)
    }
  }

  /** Legacy/compat overload that does not require catalog table information. Avoid prod use. */
  @deprecated("Please use the CatalogTable overload instead", "3.0")
  def startTransaction(): OptimisticTransaction = {
    startTransaction(catalogTableOpt = None, snapshotOpt = None)
  }

  /**
   * Execute a piece of code within a new [[OptimisticTransaction]]. Reads/write sets will
   * be recorded for this table, and all other tables will be read
   * at a snapshot that is pinned on the first access.
   *
   * @param catalogTableOpt The [[CatalogTable]] for the table this transaction updates. Passing
   * None asserts this is a path-based table with no catalog entry.
   *
   * @param snapshotOpt THe [[Snapshot]] this transaction should use, if not latest.
   * @note This uses thread-local variable to make the active transaction visible. So do not use
   *       multi-threaded code in the provided thunk.
   */
  def withNewTransaction[T](
      catalogTableOpt: Option[CatalogTable],
      snapshotOpt: Option[Snapshot] = None)(
      thunk: OptimisticTransaction => T): T = {
    val txn = startTransaction(catalogTableOpt, snapshotOpt)
    OptimisticTransaction.setActive(txn)
    try {
      thunk(txn)
    } finally {
      OptimisticTransaction.clearActive()
    }
  }

  /** Legacy/compat overload that does not require catalog table information. Avoid prod use. */
  @deprecated("Please use the CatalogTable overload instead", "3.0")
  def withNewTransaction[T](thunk: OptimisticTransaction => T): T = {
    val txn = startTransaction()
    OptimisticTransaction.setActive(txn)
    try {
      thunk(txn)
    } finally {
      OptimisticTransaction.clearActive()
    }
  }


  /**
   * Upgrade the table's protocol version, by default to the maximum recognized reader and writer
   * versions in this Delta release. This method only upgrades protocol version, and will fail if
   * the new protocol version is not a superset of the original one used by the snapshot.
   */
  def upgradeProtocol(
      catalogTable: Option[CatalogTable],
      snapshot: Snapshot,
      newVersion: Protocol): Unit = {
    val currentVersion = snapshot.protocol
    if (newVersion == currentVersion) {
      logConsole(s"Table $dataPath is already at protocol version $newVersion.")
      return
    }
    if (!currentVersion.canUpgradeTo(newVersion)) {
      throw new ProtocolDowngradeException(currentVersion, newVersion)
    }

    val txn = startTransaction(catalogTable, Some(snapshot))
    try {
      SchemaMergingUtils.checkColumnNameDuplication(txn.metadata.schema, "TABLE_SCHEMA")
    } catch {
      case e: AnalysisException =>
        throw DeltaErrors.duplicateColumnsOnUpdateTable(e)
    }
    txn.commit(Seq(newVersion), DeltaOperations.UpgradeProtocol(newVersion))
    logConsole(s"Upgraded table at $dataPath to $newVersion.")
  }

  /**
   * Get all actions starting from "startVersion" (inclusive). If `startVersion` doesn't exist,
   * return an empty Iterator.
   * Callers are encouraged to use the other override which takes the endVersion if available to
   * avoid I/O and improve performance of this method.
   *
   * @param startVersion the first version to read.
   * @param catalogTableOpt the table's catalog entry, needed to list a catalog-managed table's
   *                        commits.
   * @param failOnDataLoss whether to throw when a version after `startVersion` is missing.
   * @param skipNoDataChangeFileActions whether to omit the AddFile and RemoveFile actions that
   *                                    `dataChange = false`. There is performance benefit on
   *                                    AMT tables when set. This only takes effect when
   *                                    [[DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED]] is enabled.
   */
  def getChanges(
      startVersion: Long,
      catalogTableOpt: Option[CatalogTable] = None,
      failOnDataLoss: Boolean = false,
      skipNoDataChangeFileActions: Boolean = false): Iterator[(Long, Seq[Action])] = {
    if (spark.sessionState.conf.getConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED)) {
      getSingleCommitIterator(startVersion, catalogTableOpt, failOnDataLoss)
        .map(_.asInstanceOf[SingleCommit])
        .map { commit =>
          (commit.version, commit.getActions(skipNoDataChangeFileActions))
        }
    } else {
      getChangeLogFiles(
          startVersion, catalogTableOpt, failOnDataLoss).map { case (version, status) =>
        (version, store.read(status, newDeltaHadoopConf()).map(Action.fromJson(_)))
      }
    }
  }

  /**
   * Get all actions over [startVersion, endVersion] (both inclusive).
   *
   * @param startVersion the first version to read.
   * @param endVersion the last version to read.
   * @param catalogTableOpt the table's catalog entry, needed to list a catalog-managed table's
   *                        commits.
   * @param failOnDataLoss whether to throw when a version after `startVersion` is missing.
   * @param skipNoDataChangeFileActions whether to omit the AddFile and RemoveFile actions that
   *                                    `dataChange = false`. There is performance benefit on
   *                                    AMT tables when set. This only takes effect when
   *                                    [[DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED]] is enabled.
   */
  private[sql] def getChanges(
      startVersion: Long,
      endVersion: Long,
      catalogTableOpt: Option[CatalogTable],
      failOnDataLoss: Boolean,
      skipNoDataChangeFileActions: Boolean): Iterator[(Long, Seq[Action])] = {
    if (spark.sessionState.conf.getConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED)) {
      getSingleCommitIterator(startVersion, endVersion, catalogTableOpt, failOnDataLoss)
        .map(_.asInstanceOf[SingleCommit])
        .map { commit =>
          (commit.version, commit.getActions(skipNoDataChangeFileActions))
        }
    } else {
      getChangeLogFiles(
          startVersion,
          endVersion,
          catalogTableOpt,
          failOnDataLoss).map { case (version, status) =>
        (version, store.read(status, newDeltaHadoopConf()).map(Action.fromJson(_)))
      }
    }
  }

  /**
   * All actions over [startVersion, endVersion] (both inclusive) as a [[DataFrame]] of
   * [[Action.logSchema]] columns plus [[DeltaLogFileIndex.COMMIT_VERSION_COLUMN]], the distributed
   * counterpart of [[getChanges]]. When [[DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED]] is enabled,
   * the AddFile and RemoveFile actions of an inline AMT manifest commit whose log file has none
   * come from its tree. With [[DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED]]
   * disabled, they come from its tree even when the log file has them.
   *
   * @param startVersion the first version to read.
   * @param endVersion the last version to read.
   * @param catalogTableOpt the table's catalog entry, needed to list a catalog-managed table's
   *                        commits.
   * @param failOnDataLoss whether to throw when a version after `startVersion` is missing.
   * @param skipNoDataChangeFileActions whether to omit the AddFile and RemoveFile actions that
   *                                    `dataChange = false`.
   * @param manifestCommitVersionsHintOpt a hint of the versions of all the inline manifest commits
   *                                      in the range. When defined, only the log files of these
   *                                      commits are read to find the trees. Callers should only
   *                                      pass in this parameter when they know AMT and the
   *                                      versions of all the inline manifest commits in the range.
   */
  def loadChangesDf(
      startVersion: Long,
      endVersion: Long,
      catalogTableOpt: Option[CatalogTable],
      failOnDataLoss: Boolean,
      skipNoDataChangeFileActions: Boolean,
      manifestCommitVersionsHintOpt: Option[Set[Long]] = None): DataFrame = {
    val commitFiles = getChangeLogFiles(startVersion, endVersion, catalogTableOpt, failOnDataLoss)
    loadChangesDf(commitFiles, skipNoDataChangeFileActions, manifestCommitVersionsHintOpt)
  }

  /**
   * All actions over [startVersion, endVersion] (both inclusive) as a [[DataFrame]] of
   * [[Action.logSchema]] columns plus [[DeltaLogFileIndex.COMMIT_VERSION_COLUMN]], the distributed
   * counterpart of [[getChanges]]. When [[DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED]] is enabled,
   * the AddFile and RemoveFile actions of an inline AMT manifest commit whose log file has none
   * come from its tree. With [[DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED]]
   * disabled, they come from its tree even when the log file has them.
   *
   * Lists backfilled commits from `_delta_log/` and accepted unbackfilled commits from `snapshot`.
   * Requires `endVersion <= snapshot.version` and does not refresh the table.
   *
   * @param startVersion the first version to read.
   * @param endVersion the last version to read.
   * @param snapshot the snapshot that identifies accepted unbackfilled commits.
   * @param failOnDataLoss whether to throw when a version after `startVersion` is missing.
   * @param skipNoDataChangeFileActions whether to omit the AddFile and RemoveFile actions that
   *                                    `dataChange = false`.
   * @param manifestCommitVersionsHintOpt a hint of the versions of all the inline manifest commits
   *                                      in the range. When defined, only the log files of these
   *                                      commits are read to find the trees. Callers should only
   *                                      pass in this parameter when they know AMT and the
   *                                      versions of all the inline manifest commits in the range.
   */
  def loadChangesDf(
      startVersion: Long,
      endVersion: Long,
      snapshot: Snapshot,
      failOnDataLoss: Boolean,
      skipNoDataChangeFileActions: Boolean,
      manifestCommitVersionsHintOpt: Option[Set[Long]]): DataFrame = {
    require(startVersion <= endVersion,
      s"startVersion ($startVersion) must be <= endVersion ($endVersion)")
    require(endVersion <= snapshot.version,
      s"endVersion ($endVersion) must be <= the snapshot version (${snapshot.version})")

    // Backfilled commits in `_delta_log/`. A recursive LogStore listing also surfaces the files
    // under `_staged_commits/`; `BackfilledDeltaFile` leaves those out, so a staged file is read
    // only when the snapshot's log segment names it.
    val backfilled = store.listFrom(listingPrefix(logPath, startVersion), newDeltaHadoopConf())
      .collect { case BackfilledDeltaFile(file, version) => (file, version) }
      .takeWhile(_._2 <= endVersion)
      .toSeq
    val backfilledVersions = backfilled.map(_._2).toSet

    // Unbackfilled commits, taken from the staged commit files the catalog accepted, as recorded
    // in the snapshot's log segment. A checkpoint is only written once every commit up to it is
    // backfilled, so the log segment covers every unbackfilled commit in the range. A commit may
    // have been backfilled after the snapshot was loaded and then appears in both lists; the
    // backfilled copy wins.
    val unbackfilled = snapshot.logSegment.unbackfilledDeltas.collect {
      case (file, version, _) if version >= startVersion && version <= endVersion &&
          !backfilledVersions.contains(version) => (file, version)
    }
    var lastSeenVersion = startVersion - 1
    val commitFiles = (backfilled ++ unbackfilled).sortBy(_._2).iterator.map {
      case (file, version) =>
        if (failOnDataLoss && version > lastSeenVersion + 1) {
          throw DeltaErrors.failOnDataLossException(lastSeenVersion + 1, version)
        }
        lastSeenVersion = version
        (version, file)
    }
    loadChangesDf(commitFiles, skipNoDataChangeFileActions, manifestCommitVersionsHintOpt)
  }

  private def loadChangesDf(
      commitFiles: Iterator[(Long, FileStatus)],
      skipNoDataChangeFileActions: Boolean,
      manifestCommitVersionsHintOpt: Option[Set[Long]]): DataFrame = {
    val singleCommitRead =
      spark.sessionState.conf.getConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED)
    val preferLogFileActions = spark.sessionState.conf.getConf(
      DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED)
    val isFileAction = col("add").isNotNull || col("remove").isNotNull
    val actions = if (singleCommitRead) {
      val commits = commitFiles.map { case (version, file) =>
        SingleCommit(this, version, file).asInstanceOf[SingleCommit]
      }.toSeq
      val commitJsonActions = loadIndex(SingleCommit.logFileIndex(commits), Action.logSchema)
      val manifestCommitCandidates = manifestCommitVersionsHintOpt match {
        case Some(versions) => commits.filter(commit => versions.contains(commit.version))
        case None => commits
      }
      val manifestCommits =
        DeltaFileProviderUtils.parallelReadDeltaFiles(spark, manifestCommitCandidates) { commit =>
          val singleCommit = commit.asInstanceOf[SingleCommit]
          if (preferLogFileActions) {
            // When log file actions are preferred, a preflight pass over the log file returns
            // (commitInfoOpt, checkpointOpt, logFileHasFileActions):
            // 1. Not an inline manifest commit: stops after the first action, with
            //    (its CommitInfo if any, None, false).
            // 2. An inline manifest commit: stops at the first AddFile or RemoveFile, with
            //    (CommitInfo, the Checkpoint if it came first, true). Without one, every action
            //    is read, with (CommitInfo, Checkpoint, false).
            val (commitInfoOpt, checkpointOpt, logFileHasFileActions) = singleCommit
              .getJsonActionsIterator(maxInMemoryFileSizeBytes = 0)
              .processAndClose { commitJsonIter =>
                val actions = commitJsonIter.buffered
                val commitInfoOpt =
                  actions.headOption.collect { case commitInfo: CommitInfo => commitInfo }
                var checkpointOpt: Option[Checkpoint] = None
                val logFileHasFileActions =
                  commitInfoOpt.exists(_.isAMTInlineManifestCommit(singleCommit.version)) &&
                    actions.exists {
                      case checkpoint: Checkpoint =>
                        if (checkpointOpt.isEmpty) checkpointOpt = Some(checkpoint)
                        false
                      case action => FileAction.isAddOrRemove(action)
                    }
                (commitInfoOpt, checkpointOpt, logFileHasFileActions)
              }
            // A commit whose log file has its file actions is read as written, without its tree.
            if (logFileHasFileActions) {
              None
            } else {
              singleCommit.toAMTManifestCommit(commitInfoOpt, checkpointOpt)
            }
          } else {
            singleCommit.toAMTManifestCommit()
          }
        }.flatten
      val manifestCommitsWithDataChange =
        if (skipNoDataChangeFileActions) manifestCommits.filter(_.dataChange)
        else manifestCommits
      if (preferLogFileActions) {
        AMTManifestReader
          .loadActionsFromAMTManifestCommits(spark, this, manifestCommitsWithDataChange)
          .map(commitJsonActions.unionByName(_))
          .getOrElse(commitJsonActions)
      } else {
        // Drop the inline manifest commits' file actions from the log files; the trees supply them.
        val manifestCommitVersions = manifestCommits.map(_.provider.manifestCommitVersion)
        val filter =
          col(DeltaLogFileIndex.COMMIT_VERSION_COLUMN).isin(manifestCommitVersions: _*) &&
            isFileAction
        val logActions = commitJsonActions.where(!filter)
        AMTManifestReader
          .loadActionsFromAMTManifestCommits(spark, this, manifestCommitsWithDataChange)
          .map(logActions.unionByName(_))
          .getOrElse(logActions)
      }
    } else {
      val logFiles = commitFiles.map(_._2).toArray
      val index = DeltaLogFileIndex(DeltaLogFileIndex.COMMIT_FILE_FORMAT, logFiles)
      loadIndex(index, Action.logSchema)
    }
    // Filter out the data changing file actions still present at this point.
    // This is for those actions in JSON commits.
    if (skipNoDataChangeFileActions) {
      actions.where(!isFileAction || coalesce(col("add.dataChange"), col("remove.dataChange")))
    } else {
      actions
    }
  }

  /**
   * Lazily get all commits starting from "startVersion" (inclusive) as [[DeltaSingleCommit]]
   * handles, without exposing the underlying log files. If startVersion doesn't exist, return an
   * empty Iterator. This is the streaming counterpart of [[getChanges]]
   *
   * Callers are encouraged to use the other override which takes the endVersion if available to
   * avoid I/O and improve performance of this method.
   */
  private[sql] def getSingleCommitIterator(
      startVersion: Long,
      catalogTableOpt: Option[CatalogTable] = None,
      failOnDataLoss: Boolean = false): Iterator[DeltaSingleCommit] =
    getChangeLogFiles(startVersion, catalogTableOpt, failOnDataLoss).map {
      case (version, status) => SingleCommit(this, version, status)
    }

  private[sql] def getSingleCommitIterator(
      startVersion: Long,
      endVersion: Long,
      catalogTableOpt: Option[CatalogTable],
      failOnDataLoss: Boolean): Iterator[DeltaSingleCommit] =
    getChangeLogFiles(startVersion, endVersion, catalogTableOpt, failOnDataLoss).map {
      case (version, status) => SingleCommit(this, version, status)
    }

  /**
   * Get access to all commit log files over [startVersion, endVersion] (both inclusive) via
   * [[FileStatus]].
   *
   * NOTE: This method exposes the log's raw [[FileStatus]]es and will be removed in the future. New
   * callers should use [[getSingleCommitIterator]] instead, which returns [[DeltaSingleCommit]]
   * handles and keeps the log's physical layout internal (a prerequisite for the Adaptive Metadata
   * Tree).
   */
  @deprecated(
    "This method exposes the log's raw file statuses and will be removed in the " +
    "future. Use getSingleCommitIterator instead"
  )
  private[sql] def getChangeLogFiles(
      startVersion: Long,
      endVersion: Long,
      catalogTableOpt: Option[CatalogTable],
      failOnDataLoss: Boolean): Iterator[(Long, FileStatus)] = {
    implicit class IteratorWithStopAtHelper[T](underlying: Iterator[T]) {
      // This method is used to stop the iterator when the condition is met.
      def stopAt(stopAtFunc: (T) => Boolean): Iterator[T] = new Iterator[T] {
        var shouldStop = false

        override def hasNext: Boolean = !shouldStop && underlying.hasNext

        override def next(): T = {
          val v = underlying.next()
          shouldStop = stopAtFunc(v)
          v
        }
      }
    }

    getChangeLogFiles(startVersion, catalogTableOpt, failOnDataLoss)
      // takeWhile always looks at one extra item, which can trigger unnecessary work. Instead, we
      // stop if we've seen the item we believe should be the last interesting item, without
      // examining the one that follows.
      .stopAt { case (version, _) => version >= endVersion }
      // The last element in this iterator may not be <= endVersion, so we need to filter it out.
      .takeWhile { case (version, _) => version <= endVersion }
  }

  /**
   * Get access to all actions starting from "startVersion" (inclusive) via [[FileStatus]].
   * If `startVersion` doesn't exist, return an empty Iterator.
   * Callers are encouraged to use the other override which takes the endVersion if available to
   * avoid I/O and improve performance of this method.
   *
   * NOTE: This method exposes the log's raw [[FileStatus]]es and will be removed in the future. New
   * callers should use [[getSingleCommitIterator]] instead, which returns [[DeltaSingleCommit]]
   * handles and keeps the log's physical layout internal (a prerequisite for the Adaptive Metadata
   * Tree).
   */
  @deprecated(
    "This method exposes the log's raw file statuses and will be removed in the " +
    "future. Use getSingleCommitIterator instead"
  )
  def getChangeLogFiles(
      startVersion: Long,
      catalogTableOpt: Option[CatalogTable] = None,
      failOnDataLoss: Boolean = false): Iterator[(Long, FileStatus)] = {
    val deltasWithVersion = CoordinatedCommitsUtils.commitFilesIterator(
      this, catalogTableOpt, startVersion)
    // Subtract 1 to ensure that we have the same check for the inclusive startVersion
    var lastSeenVersion = startVersion - 1
    val result = deltasWithVersion.map { case (status, version) =>
      if (failOnDataLoss && version > lastSeenVersion + 1) {
        throw DeltaErrors.failOnDataLossException(lastSeenVersion + 1, version)
      }
      lastSeenVersion = version
      (version, status)
    }

    val conf = spark.sessionState.conf
    val logGaps = conf.getConf(DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_LOG_GAPS)
    val failOnGap =
      conf.getConf(DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS) &&
        DeltaUtils.isTesting
    if (!logGaps && !failOnGap) {
      result
    } else {
      // Per-call cap so a single iteration cannot emit more than 2 gap events even if the
      // underlying log has many gaps; the throttler's lifetime is tied to this iterator.
      val gapEventLogger = new ThrottledEventLogger(maxEventsToLog = 2)
      new ContiguousVersionIterator[(Long, FileStatus)](
        underlying = result,
        getVersionFromItem = _._1,
        treatGapAsFatal = failOnGap,
        logGap = if (logGaps) {
          gap => gapEventLogger.recordThrottledDeltaEvent(
            this,
            "delta.getChangeLogFiles.versionGap",
            data = Map(
              "startVersion" -> startVersion,
              "prevVersion" -> gap.prevVersion,
              "prevFileName" -> gap.prevItem._2.getPath.getName,
              "prevModificationTime" -> gap.prevItem._2.getModificationTime,
              "nextVersion" -> gap.nextVersion,
              "nextFileName" -> gap.nextItem._2.getPath.getName,
              "nextModificationTime" -> gap.nextItem._2.getModificationTime))
        } else {
          _ => ()
        })
    }
  }

  /* --------------------- *
   |  Protocol validation  |
   * --------------------- */

  /**
   * Asserts that the table's protocol enabled all features that are active in the metadata.
   *
   * A mismatch shouldn't happen when the table has gone through a proper write process because we
   * require all active features during writes. However, other clients may void this guarantee.
   */
  def assertTableFeaturesMatchMetadata(
      targetProtocol: Protocol,
      targetMetadata: Metadata): Unit = {
    DeltaLog.assertTableFeaturesMatchMetadata(spark, targetProtocol, targetMetadata)
  }

  def protocolRead(protocol: Protocol): Unit = {
    Protocol.protocolRead(spark, protocol, dataPath.toString, this)
  }


  /**
   * Asserts that the client is up to date with the protocol and allowed to write to the table
   * that is using the given `protocol`.
   */
  def protocolWrite(protocol: Protocol): Unit = {
    Protocol.protocolCheck(spark, protocol, "write", dataPath.toString, this)
  }

  /* ---------------------------------------- *
   |  Log Directory Management and Retention  |
   * ---------------------------------------- */

  /**
   * Whether a Delta table exists at this directory.
   * It is okay to use the cached volatile snapshot here, since the worst case is that the table
   * has recently started existing which hasn't been picked up here. If so, any subsequent command
   * that updates the table will see the right value.
   */
  def tableExists: Boolean = unsafeVolatileSnapshot.version >= 0

  def isSameLogAs(otherLog: DeltaLog): Boolean = this.compositeId == otherLog.compositeId

  /** Creates the log directory and commit directory if it does not exist. */
  def createLogDirectoriesIfNotExists(): Unit = {
    val fs = PathWithFileSystem.withConf(logPath, newDeltaHadoopConf()).fs
    def createDirIfNotExists(path: Path): Unit = {
      // Optimistically attempt to create the directory first without checking its existence.
      // This is efficient because we're assuming it's more likely that the directory doesn't
      // exist and it saves an filesystem existence check in that case.
      val (success, mkdirsIOExceptionOpt) = try {
        // Return value of false should mean the directory already existed (not an error) but
        // we will verify below because we're paranoid about buggy FileSystem implementations.
        (fs.mkdirs(path), None)
      } catch {
        // A FileAlreadyExistsException is expected if a non-directory object exists but an explicit
        // check is needed because buggy Hadoop FileSystem.mkdir wrongly throws the exception even
        // on existing directories.
        case io: IOException =>
          val dirExists =
            try {
              fs.getFileStatus(path).isDirectory
            } catch {
              case NonFatal(_) => false
            }
          (dirExists, Some(io))
      }
      if (!success) {
        throw DeltaErrors.cannotCreateLogPathException(
          logPath = logPath.toString,
          cause = mkdirsIOExceptionOpt.orNull)
      }
    }
    createDirIfNotExists(FileNames.commitDirPath(logPath))
  }

  /* ------------  *
   |  Integration  |
   * ------------  */

  /**
   * Returns a [[org.apache.spark.sql.DataFrame]] containing the new files within the specified
   * version range.
   */
  def createDataFrame(
      snapshot: SnapshotDescriptor,
      addFiles: Seq[AddFile],
      isStreaming: Boolean = false,
      actionTypeOpt: Option[String] = None): DataFrame = {
    val actionType = actionTypeOpt.getOrElse(if (isStreaming) "streaming" else "batch")
    // It's ok to not pass down the partitionSchema to TahoeBatchFileIndex. Schema evolution will
    // ensure any partitionSchema changes will be captured, and upon restart, the new snapshot will
    // be initialized with the correct partition schema again.
    val fileIndex = new TahoeBatchFileIndex(spark, actionType, addFiles, this, dataPath, snapshot)
    // Drop null type columns from the relation's schema if it's not a streaming query until
    // null type columns are fully supported.
    val dropNullTypeColumnsFromSchema = if (isStreaming) {
      // Can force the legacy behavior(dropping nullType columns) with a flag.
      SQLConf.get.getConf(DeltaSQLConf.DELTA_STREAMING_CREATE_DATAFRAME_DROP_NULL_COLUMNS)
    } else {
      // Allow configurable behavior for non-streaming sources. This is used for testing.
      SQLConf.get.getConf(DeltaSQLConf.DELTA_CREATE_DATAFRAME_DROP_NULL_COLUMNS)
    }
    val relation = buildHadoopFsRelationWithFileIndex(
      snapshot,
      fileIndex,
      bucketSpec = None,
      dropNullTypeColumnsFromSchema = dropNullTypeColumnsFromSchema)
    DataFrameUtils.ofRows(spark, LogicalRelation(relation, isStreaming = isStreaming))
  }

  /**
   * Returns a [[BaseRelation]] that contains all of the data present
   * in the table. This relation will be continually updated
   * as files are added or removed from the table. However, new [[BaseRelation]]
   * must be requested in order to see changes to the schema.
   */
  def createRelation(
      partitionFilters: Seq[Expression] = Nil,
      snapshotToUseOpt: Option[Snapshot] = None,
      catalogTableOpt: Option[CatalogTable] = None,
      isTimeTravelQuery: Boolean = false): BaseRelation = {

    /** Used to link the files present in the table into the query planner. */
    // TODO: If snapshotToUse is unspecified, get the correct snapshot from update()
    val snapshotToUse = snapshotToUseOpt.getOrElse(unsafeVolatileSnapshot)
    if (snapshotToUse.version < 0) {
      // A negative version here means the dataPath is an empty directory. Read query should error
      // out in this case.
      throw DeltaErrors.pathNotExistsException(dataPath.toString)
    }

    val fileIndex = TahoeLogFileIndex(
      spark, this, dataPath, snapshotToUse, catalogTableOpt, partitionFilters, isTimeTravelQuery)
    var bucketSpec: Option[BucketSpec] = None

    val r = buildHadoopFsRelationWithFileIndex(snapshotToUse, fileIndex, bucketSpec = bucketSpec)
    new HadoopFsRelation(
      r.location,
      r.partitionSchema,
      r.dataSchema,
      r.bucketSpec,
      r.fileFormat,
      r.options
    )(spark) with InsertableRelation {
      def insert(data: DataFrame, overwrite: Boolean): Unit = {
        val mode = if (overwrite) SaveMode.Overwrite else SaveMode.Append
        WriteIntoDelta(
          deltaLog = DeltaLog.this,
          mode = mode,
          new DeltaOptions(Map.empty[String, String], spark.sessionState.conf),
          partitionColumns = Seq.empty,
          configuration = Map.empty,
          data = data,
          catalogTableOpt = catalogTableOpt).run(spark)
      }
    }
  }

  def buildHadoopFsRelationWithFileIndex(
      snapshot: SnapshotDescriptor,
      fileIndex: TahoeFileIndex,
      bucketSpec: Option[BucketSpec],
      dropNullTypeColumnsFromSchema: Boolean = spark.conf
        .get(DeltaSQLConf.DELTA_CREATE_DATAFRAME_DROP_NULL_COLUMNS)
    ): HadoopFsRelation = {
    val dataSchema = if (dropNullTypeColumnsFromSchema) {
      SchemaUtils.dropNullTypeColumns(snapshot.metadata.schema)
    } else {
      snapshot.metadata.schema
    }
    HadoopFsRelation(
      fileIndex,
      partitionSchema = DeltaTableUtils.removeInternalDeltaMetadata(
        spark,
        DeltaTableUtils.removeInternalWriterMetadata(spark, snapshot.metadata.partitionSchema)
      ),
      // We pass all table columns as `dataSchema` so that Spark will preserve the partition
      // column locations. Otherwise, for any partition columns not in `dataSchema`, Spark would
      // just append them to the end of `dataSchema`.
      dataSchema = DeltaTableUtils.removeInternalDeltaMetadata(
        spark, DeltaTableUtils.removeInternalWriterMetadata(spark, dataSchema)
      ),
      bucketSpec = bucketSpec,
      fileFormat(snapshot.protocol, snapshot.metadata),
      // `metadata.format.options` is not set today. Even if we support it in future, we shouldn't
      // store any file system options since they may contain credentials. Hence, it will never
      // conflict with `DeltaLog.options`.
      snapshot.metadata.format.options ++ options)(spark)
  }

  /**
   * Verify the required Spark conf for delta
   * Throw `DeltaErrors.configureSparkSessionWithExtensionAndCatalog` exception if
   * `spark.sql.catalog.spark_catalog` config is missing. We do not check for
   * `spark.sql.extensions` because DeltaSparkSessionExtension can alternatively
   * be activated using the `.withExtension()` API. This check can be disabled
   * by setting DELTA_CHECK_REQUIRED_SPARK_CONF to false.
   */
  protected def checkRequiredConfigurations(): Unit = {
    if (spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_REQUIRED_SPARK_CONFS_CHECK)) {
      if (!spark.conf.contains(SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key)) {
        throw DeltaErrors.configureSparkSessionWithExtensionAndCatalog(None)
      }
    }
  }

  /**
   * Returns a proper path canonicalization function for the current Delta log.
   *
   * If `runsOnExecutors` is true, the returned method will use a broadcast Hadoop Configuration
   * so that the method is suitable for execution on executors. Otherwise, the returned method
   * will use a local Hadoop Configuration and the method can only be executed on the driver.
   */
  private[delta] def getCanonicalPathFunction(runsOnExecutors: Boolean): String => String = {
    val hadoopConf = newDeltaHadoopConf()
    // Wrap `hadoopConf` with a method to delay the evaluation to run on executors.
    val getHadoopConf = if (runsOnExecutors) {
      val broadcastHadoopConf =
        spark.sparkContext.broadcast(new SerializableConfiguration(hadoopConf))
      () => broadcastHadoopConf.value.value
    } else {
      () => hadoopConf
    }

    new DeltaLog.CanonicalPathFunction(getHadoopConf)
  }

  /**
   * Returns a proper path canonicalization UDF for the current Delta log.
   *
   * If `runsOnExecutors` is true, the returned UDF will use a broadcast Hadoop Configuration.
   * Otherwise, the returned UDF will use a local Hadoop Configuration and the UDF can
   * only be executed on the driver.
   */
  private[delta] def getCanonicalPathUdf(runsOnExecutors: Boolean = true): UserDefinedFunction = {
    DeltaUDF.stringFromString(getCanonicalPathFunction(runsOnExecutors))
  }
}

object DeltaLog extends DeltaLogging {

  /**
   * The key type of `DeltaLog` cache. It consists of
   * - The canonicalized table path
   * - File system options (options starting with "fs." or "dfs." prefix) passed into
   *   `DataFrameReader/Writer`
   */
  case class DeltaLogCacheKey(
    path: Path,
    fsOptions: Map[String, String]
  )

  /** The name of the subdirectory that holds Delta metadata files */
  private[delta] val LOG_DIR_NAME = "_delta_log"

  private[delta] def logPathFor(dataPath: String): Path = logPathFor(new Path(dataPath))
  private[delta] def logPathFor(dataPath: Path): Path =
    DeltaTableUtils.safeConcatPaths(dataPath, LOG_DIR_NAME)

  /**
   * We create only a single [[DeltaLog]] for any given `DeltaLogCacheKey` to avoid wasted work
   * in reconstructing the log.
   */
  private[delta] def getOrCreateCache(conf: SQLConf):
      Cache[DeltaLogCacheKey, DeltaLog] = synchronized {
    deltaLogCache match {
      case Some(c) => c
      case None =>
        val builder = createCacheBuilder(conf)
          .removalListener(
              (removalNotification: RemovalNotification[DeltaLogCacheKey, DeltaLog]) => {
            val log = removalNotification.getValue
            // TODO: We should use ref-counting to uncache snapshots instead of a manual timed op
            try log.unsafeVolatileSnapshot.uncache() catch {
              case _: java.lang.NullPointerException =>
              // Various layers will throw null pointer if the RDD is already gone.
            }
          })
        deltaLogCache = Some(builder.build[DeltaLogCacheKey, DeltaLog]())
        deltaLogCache.get
    }
  }

  private var deltaLogCache: Option[Cache[DeltaLogCacheKey, DeltaLog]] = None

  /**
   * Helper to create delta log caches
   */
  private def createCacheBuilder(conf: SQLConf): CacheBuilder[AnyRef, AnyRef] = {
    val cacheRetention = conf.getConf(DeltaSQLConf.DELTA_LOG_CACHE_RETENTION_MINUTES)
    val cacheSize = conf
      .getConf(DeltaSQLConf.DELTA_LOG_CACHE_SIZE)
      .max(sys.props.get("delta.log.cacheSize").map(_.toLong).getOrElse(0L))

    CacheBuilder
      .newBuilder()
      .expireAfterAccess(cacheRetention, TimeUnit.MINUTES)
      .maximumSize(cacheSize)
  }


  /**
   * Creates a [[LogicalRelation]] for a given [[DeltaLogFileIndex]], with all necessary file source
   * options taken from the Delta Log. All reads of Delta metadata files should use this method.
   */
  def indexToRelation(
      spark: SparkSession,
      index: DeltaLogFileIndex,
      additionalOptions: Map[String, String],
      schema: StructType = Action.logSchema): LogicalRelation = {
    val formatSpecificOptions: Map[String, String] = index.format match {
      case DeltaLogFileIndex.COMMIT_FILE_FORMAT =>
        jsonCommitParseOption
      case _ => Map.empty
    }
    // Delta should NEVER ignore missing or corrupt metadata files, because doing so can render the
    // entire table unusable. Hard-wire that into the file source options so the user can't override
    // it by setting spark.sql.files.ignoreCorruptFiles or spark.sql.files.ignoreMissingFiles.
    val allOptions = additionalOptions ++ formatSpecificOptions ++ Map(
      FileSourceOptions.IGNORE_CORRUPT_FILES -> "false",
      FileSourceOptions.IGNORE_MISSING_FILES -> "false"
    )
    val fsRelation = HadoopFsRelation(
      index, index.partitionSchema, schema, None, index.format, allOptions)(spark)
    LogicalRelation(fsRelation)
  }

  // Don't tolerate malformed JSON when parsing Delta log actions (default is PERMISSIVE)
  val jsonCommitParseOption = Map("mode" -> FailFastMode.name)

  /** Helper for creating a log when it stored at the root of the data. */
  def forTable(spark: SparkSession, dataPath: String): DeltaLog = {
    apply(
      spark,
      logPathFor(dataPath),
      options = Map.empty,
      initialCatalogTable = None,
      new SystemClock)
  }

  /** Helper for creating a log when it stored at the root of the data. */
  def forTable(spark: SparkSession, dataPath: Path): DeltaLog = {
    apply(spark, logPathFor(dataPath), initialCatalogTable = None, new SystemClock)
  }

  /** Helper for creating a log when it stored at the root of the data. */
  def forTable(spark: SparkSession, dataPath: Path, options: Map[String, String]): DeltaLog = {
    apply(spark, logPathFor(dataPath), options, initialCatalogTable = None, new SystemClock)
  }

  /** Helper for creating a log when it stored at the root of the data. */
  def forTable(spark: SparkSession, dataPath: Path, clock: Clock): DeltaLog = {
    apply(spark, logPathFor(dataPath), initialCatalogTable = None, clock)
  }

  /** Helper for creating a log for the table. */
  def forTable(spark: SparkSession, tableName: TableIdentifier): DeltaLog = {
    forTable(spark, tableName, new SystemClock)
  }

  /** Helper for creating a log for the table. */
  def forTable(spark: SparkSession, table: CatalogTable): DeltaLog = {
    forTable(spark, table, new SystemClock)
  }

  /** Helper for creating a log for the table. */
  def forTable(spark: SparkSession, tableName: TableIdentifier, clock: Clock): DeltaLog = {
    if (DeltaTableIdentifier.isDeltaPath(spark, tableName)) {
      forTable(spark, new Path(tableName.table), clock)
    } else {
      forTable(spark, spark.sessionState.catalog.getTableMetadata(tableName), clock)
    }
  }

  /** Helper for creating a log for the table. */
  def forTable(spark: SparkSession, table: CatalogTable, options: Map[String, String]): DeltaLog = {
    apply(
      spark,
      logPathFor(new Path(table.location)),
      options,
      Some(table),
      new SystemClock)
  }

  /** Helper for creating a log for the table. */
  def forTable(spark: SparkSession, table: CatalogTable, clock: Clock): DeltaLog = {
    apply(spark, logPathFor(new Path(table.location)), Some(table), clock)
  }

  private def apply(
      spark: SparkSession,
      rawPath: Path,
      initialCatalogTable: Option[CatalogTable],
      clock: Clock): DeltaLog =
    apply(spark, rawPath, options = Map.empty, initialCatalogTable, clock)


  /** Helper for creating a log for the table. */
  private[delta] def forTable(
      spark: SparkSession,
      dataPath: Path,
      options: Map[String, String],
      catalogTable: Option[CatalogTable]): DeltaLog =
    apply(spark, logPathFor(dataPath), options, catalogTable, new SystemClock)

  /** Helper for getting a log, as well as the latest snapshot, of the table */
  def forTableWithSnapshot(spark: SparkSession, dataPath: String): (DeltaLog, Snapshot) =
    withFreshSnapshot { clock =>
      (forTable(spark, new Path(dataPath), clock), None)
    }

  /** Helper for getting a log, as well as the latest snapshot, of the table */
  def forTableWithSnapshot(spark: SparkSession, dataPath: Path): (DeltaLog, Snapshot) =
    withFreshSnapshot { clock =>
      (forTable(spark, dataPath, clock), None)
    }

  /** Helper for getting a log, as well as the latest snapshot, of the table */
  def forTableWithSnapshot(
      spark: SparkSession,
      tableName: TableIdentifier): (DeltaLog, Snapshot) = {
    withFreshSnapshot { clock =>
      if (DeltaTableIdentifier.isDeltaPath(spark, tableName)) {
        (forTable(spark, new Path(tableName.table)), None)
      } else {
        val catalogTable = spark.sessionState.catalog.getTableMetadata(tableName)
        (forTable(spark, catalogTable, clock), Some(catalogTable))
      }
    }
  }

  /** Helper for getting a log, as well as the latest snapshot, of the table */
  def forTableWithSnapshot(
      spark: SparkSession,
      dataPath: Path,
      options: Map[String, String]): (DeltaLog, Snapshot) =
    withFreshSnapshot { clock =>
      val deltaLog =
        apply(spark, logPathFor(dataPath), options, initialCatalogTable = None, clock)
      (deltaLog, None)
    }

  /** Helper for getting a log, as well as the latest snapshot, of the table */
  def forTableWithSnapshot(
      spark: SparkSession,
      table: CatalogTable,
      options: Map[String, String]): (DeltaLog, Snapshot) =
    withFreshSnapshot { clock =>
      val deltaLog =
        apply(spark, logPathFor(new Path(table.location)), options, Some(table), clock)
      (deltaLog, Some(table))
    }

  /**
   * Helper method for transforming a given delta log path to the consistent formal path format.
   */
  def formalizeDeltaPath(
      spark: SparkSession,
      options: Map[String, String],
      rootPath: Path): Path = {
    val fileSystemOptions = DeltaFileSystemOptions.buildFsOptions(spark, options)
    // scalastyle:off deltahadoopconfiguration
    val hadoopConf = spark.sessionState.newHadoopConfWithOptions(fileSystemOptions)
    // scalastyle:on deltahadoopconfiguration
    PathWithFileSystem
      .withConf(rootPath, hadoopConf)
      .fs
      .makeQualified(rootPath)
  }

  /**
   * Helper function to be used with the forTableWithSnapshot calls. Thunk is a
   * partially applied DeltaLog.forTable call, which we can then wrap around with a
   * snapshot update. We use the system clock to avoid back-to-back updates.
   */
  private[delta] def withFreshSnapshot(
      thunk: Clock => (DeltaLog, Option[CatalogTable])): (DeltaLog, Snapshot) = {
    val clock = new SystemClock
    val ts = clock.getTimeMillis()
    val (deltaLog, catalogTableOpt) = thunk(clock)
    val snapshot =
      deltaLog.update(checkIfUpdatedSinceTs = Some(ts), catalogTableOpt = catalogTableOpt)
    (deltaLog, snapshot)
  }

  private def apply(
      spark: SparkSession,
      rawPath: Path,
      options: Map[String, String],
      initialCatalogTable: Option[CatalogTable],
      clock: Clock
  ): DeltaLog = {
    val fileSystemOptions =
      DeltaFileSystemOptions.buildFsOptions(spark, options, initialCatalogTable)

    // scalastyle:off deltahadoopconfiguration
    val hadoopConf = spark.sessionState.newHadoopConfWithOptions(fileSystemOptions)
    // scalastyle:on deltahadoopconfiguration
    val path = PathWithFileSystem
      .withConf(rawPath, hadoopConf)
      .fs
      .makeQualified(rawPath)
    def createDeltaLog(tablePath: Path = path): DeltaLog = recordDeltaOperation(
      null,
      "delta.log.create",
      Map(TAG_TAHOE_PATH -> tablePath.getParent.toString)) {
        AnalysisHelper.allowInvokingTransformsInAnalyzer {
          new DeltaLog(
            logPath = tablePath,
            dataPath = tablePath.getParent,
            options = fileSystemOptions,
            allOptions = options,
            clock = clock,
            initialCatalogTable = initialCatalogTable
          )
        }
    }
    val cacheKey = DeltaLogCacheKey(
      path,
      fileSystemOptions)

    def getDeltaLogFromCache: DeltaLog = {
      // The following cases will still create a new ActionLog even if there is a cached
      // ActionLog using a different format path:
      // - Different `scheme`
      // - Different `authority` (e.g., different user tokens in the path)
      // - Different mount point.
      try {
        getOrCreateCache(spark.sessionState.conf)
          .get(cacheKey, () => {
            createDeltaLog()
          }
        )
      } catch {
        case e: com.google.common.util.concurrent.UncheckedExecutionException => throw e.getCause
        case e: java.util.concurrent.ExecutionException => throw e.getCause
      }
    }

    def initializeDeltaLog(): DeltaLog = {
      val deltaLog = getDeltaLogFromCache
      if (Option(deltaLog.sparkContext.get).map(_.isStopped).getOrElse(true)) {
        // Invalid the cached `DeltaLog` and create a new one because the `SparkContext` of the
        // cached `DeltaLog` has been stopped.
        getOrCreateCache(spark.sessionState.conf).invalidate(cacheKey)
        getDeltaLogFromCache
      } else {
        deltaLog
      }
    }

    val deltaLog = initializeDeltaLog()
    // The deltaLog object may be cached while other session updates table redirect property.
    // To avoid this potential race condition, we would add a validation inside deltaLog.update
    // method to ensure deltaLog points to correct place after snapshot is updated.
    val redirectConfigOpt = RedirectFeature.needDeltaLogRedirect(
      spark,
      deltaLog,
      initialCatalogTable
    )
    redirectConfigOpt.map { redirectConfig =>
      val (redirectLoc, catalogTableOpt) = RedirectFeature
        .getRedirectLocationAndTable(spark, deltaLog, redirectConfig)
      val formalizedPath = formalizeDeltaPath(spark, options, redirectLoc)
      //  with redirect prefix to prevent interference between redirection and normal access.
      val redirectKey = new Path(RedirectFeature.DELTALOG_PREFIX, redirectLoc)
      val deltaLogCacheKey = DeltaLogCacheKey(
        redirectKey,
        fileSystemOptions)
      getOrCreateCache(spark.sessionState.conf).get(
        deltaLogCacheKey,
        () => {
            var redirectedDeltaLog = new DeltaLog(
              logPath = formalizedPath,
              dataPath = formalizedPath.getParent,
              options = fileSystemOptions,
              allOptions = options,
              clock = clock,
              initialCatalogTable = catalogTableOpt
            )
            redirectedDeltaLog
        }
      )
    }.getOrElse(deltaLog)
  }

  /** Invalidate the cached DeltaLog object for the given `dataPath`. */
  def invalidateCache(spark: SparkSession, dataPath: Path): Unit = {
    try {
      val rawPath = logPathFor(dataPath)
      // scalastyle:off deltahadoopconfiguration
      // This method cannot be called from DataFrameReader/Writer so it's safe to assume the user
      // has set the correct file system configurations in the session configs.
      val fs = PathWithFileSystem.withConf(rawPath, spark.sessionState.newHadoopConf()).fs
      // scalastyle:on deltahadoopconfiguration
      val path = fs.makeQualified(rawPath)

      val deltaLogCache = getOrCreateCache(spark.sessionState.conf)
      if (spark.sessionState.conf.getConf(
          DeltaSQLConf.LOAD_FILE_SYSTEM_CONFIGS_FROM_DATAFRAME_OPTIONS)) {
        // We rely on the fact that accessing the key set doesn't modify the entry access time. See
        // `CacheBuilder.expireAfterAccess`.
        val keysToBeRemoved = mutable.ArrayBuffer[DeltaLogCacheKey]()
        val iter = deltaLogCache.asMap().keySet().iterator()
        while (iter.hasNext) {
          val key = iter.next()
          if (key.path == path) {
            keysToBeRemoved += key
          }
        }
        deltaLogCache.invalidateAll(keysToBeRemoved.asJava)
      } else {
        deltaLogCache.invalidate(DeltaLogCacheKey(
          path,
          fsOptions = Map.empty))
      }
    } catch {
      case NonFatal(e) => logWarning(e.getMessage, e)
    }
  }

  def clearCache(): Unit = {
    deltaLogCache.foreach(_.invalidateAll())
  }

  /** Unset the caches. Exposing for testing */
  private[delta] def unsetCache(): Unit = {
    synchronized {
      deltaLogCache = None
    }
  }

  /** Return the number of cached `DeltaLog`s. Exposing for testing */
  private[delta] def cacheSize: Long = {
    deltaLogCache.map(_.size()).getOrElse(0L)
  }

  /**
   * Filters the given [[Dataset]] by the given `partitionFilters`, returning those that match.
   * @param files The active files in the DeltaLog state, which contains the partition value
   *              information
   * @param partitionFilters Filters on the partition columns
   * @param partitionColumnPrefixes The path to the `partitionValues` column, if it's nested
   * @param shouldRewritePartitionFilters Whether to rewrite `partitionFilters` to be over the
   *                                      [[AddFile]] schema
   */
  def filterFileList(
      partitionSchema: StructType,
      files: DataFrame,
      partitionFilters: Seq[Expression],
      partitionColumnPrefixes: Seq[String] = Nil,
      shouldRewritePartitionFilters: Boolean = true): DataFrame = {
    DeltaLogUtils.filterFileList(
      partitionSchema,
      files,
      partitionFilters,
      partitionColumnPrefixes,
      shouldRewritePartitionFilters)
  }

  /**
   * Rewrite the given `partitionFilters` to be used for filtering partition values.
   * We need to explicitly resolve the partitioning columns here because the partition columns
   * are stored as keys of a Map type instead of attributes in the AddFile schema (below) and thus
   * cannot be resolved automatically.
   *
   * @param partitionFilters Filters on the partition columns
   * @param partitionColumnPrefixes The path to the `partitionValues` column, if it's nested
   */
  def rewritePartitionFilters(
      partitionSchema: StructType,
      resolver: Resolver,
      partitionFilters: Seq[Expression],
      partitionColumnPrefixes: Seq[String] = Nil): Seq[Expression] = {
    DeltaLogUtils.rewritePartitionFilters(
      partitionSchema, resolver, partitionFilters, partitionColumnPrefixes)
  }


  /**
   * Checks whether this table only accepts appends. If so it will throw an error in operations that
   * can remove data such as DELETE/UPDATE/MERGE.
   */
  def assertRemovable(snapshot: SnapshotDescriptor): Unit = {
    val metadata = snapshot.metadata
    if (DeltaConfigs.IS_APPEND_ONLY.fromMetaData(metadata)) {
      throw DeltaErrors.modifyAppendOnlyTableException(metadata.name)
    }
  }

  /**
   * Asserts that the protocol lists every table feature that the metadata makes active. It takes
   * the session instead of a [[DeltaLog]], so that a caller without one, such as a reader of a
   * V2 snapshot, can run the same check.
   *
   * A mismatch shouldn't happen when the table has gone through a proper write process because we
   * require all active features during writes. However, other clients may void this guarantee.
   */
  private[delta] def assertTableFeaturesMatchMetadata(
      spark: SparkSession,
      targetProtocol: Protocol,
      targetMetadata: Metadata): Unit = {
    if (targetProtocol.supportsReaderFeatures || targetProtocol.supportsWriterFeatures) {
      val protocolEnabledFeatures = targetProtocol.writerFeatureNames
        .flatMap(TableFeature.featureNameToFeature)
      val activeFeatures =
        Protocol.extractAutomaticallyEnabledFeatures(spark, targetMetadata, targetProtocol)
      val activeButNotEnabled = activeFeatures.diff(protocolEnabledFeatures)
      if (activeButNotEnabled.nonEmpty) {
        throw DeltaErrors.tableFeatureMismatchException(activeButNotEnabled.map(_.name))
      }
    }
  }

  /** How long to keep around SetTransaction actions before physically deleting them. */
  def minSetTransactionRetentionInterval(metadata: Metadata): Option[Long] = {
    DeltaConfigs.TRANSACTION_ID_RETENTION_DURATION
      .fromMetaData(metadata)
      .map(DeltaConfigs.getMilliSeconds)
  }

  /**
   * The timestamp before which [[SetTransaction]]s expire under the txn retention of `metadata`,
   * measured from the current time of `clock`. None when `metadata` sets no txn retention.
   */
  def minSetTransactionRetentionTimestamp(metadata: Metadata, clock: Clock): Option[Long] = {
    minSetTransactionRetentionInterval(metadata).map(clock.getTimeMillis() - _)
  }

  /** How long to keep around logically deleted files before physically deleting them. */
  def tombstoneRetentionMillis(metadata: Metadata): Long = {
    DeltaConfigs.getMilliSeconds(DeltaConfigs.TOMBSTONE_RETENTION.fromMetaData(metadata))
  }

  /** Get a function that canonicalizes a given `path`. */
  private[delta] class CanonicalPathFunction(getHadoopConf: () => Configuration)
      extends Function[String, String] with Serializable {
    // Mark it `@transient lazy val` so that de-serialization happens only once on every executor.
    @transient
    private lazy val fs = {
      // scalastyle:off FileSystemGet
      FileSystem.get(getHadoopConf())
      // scalastyle:on FileSystemGet
    }

    override def apply(path: String): String = {
      // scalastyle:off pathfromuri
      val hadoopPath = new Path(new URI(path))
      // scalastyle:on pathfromuri
      if (hadoopPath.isAbsoluteAndSchemeAuthorityNull) {
        fs.makeQualified(hadoopPath).toUri.toString
      } else {
        // return untouched if it is a relative path or is already fully qualified
        hadoopPath.toUri.toString
      }
    }
  }
}

/** Partition-filtering helpers shared by DeltaLog and snapshot readers. */
object DeltaLogUtils extends DeltaLogging {

  /**
   * Filters the given [[Dataset]] by the given `partitionFilters`, returning those that match.
   * @param files The active files in the log state, which contain partition value information
   * @param partitionFilters Filters on the partition columns
   * @param partitionColumnPrefixes The path to the `partitionValues` column, if it's nested
   * @param shouldRewritePartitionFilters Whether to rewrite `partitionFilters` to be over the
   *                                      [[AddFile]] schema
   */
  def filterFileList(
      partitionSchema: StructType,
      files: DataFrame,
      partitionFilters: Seq[Expression],
      partitionColumnPrefixes: Seq[String] = Nil,
      shouldRewritePartitionFilters: Boolean = true): DataFrame = {

    val rewrittenFilters = if (shouldRewritePartitionFilters) {
      rewritePartitionFilters(
        partitionSchema,
        files.sparkSession.sessionState.conf.resolver,
        partitionFilters,
        partitionColumnPrefixes)
    } else {
      partitionFilters
    }
    val expr = rewrittenFilters.reduceLeftOption(And).getOrElse(Literal.TrueLiteral)
    val columnFilter = Column(expr)
    files.filter(columnFilter)
  }

  /**
   * Rewrite the given `partitionFilters` to be used for filtering partition values.
   * We need to explicitly resolve the partitioning columns here because the partition columns
   * are stored as keys of a Map type instead of attributes in the AddFile schema and thus
   * cannot be resolved automatically.
   *
   * @param partitionFilters Filters on the partition columns
   * @param partitionColumnPrefixes The path to the `partitionValues` column, if it's nested
   */
  def rewritePartitionFilters(
      partitionSchema: StructType,
      resolver: Resolver,
      partitionFilters: Seq[Expression],
      partitionColumnPrefixes: Seq[String] = Nil): Seq[Expression] = {
    partitionFilters
      .map(inlineCommonExpressions)
      .map(_.transformUp {
      case a: Attribute =>
        // If we have a special column name, e.g. `a.a`, then an UnresolvedAttribute returns
        // the column name as '`a.a`' instead of 'a.a', therefore we need to strip the backticks.
        val unquoted = a.name.stripPrefix("`").stripSuffix("`")
        val partitionCol = partitionSchema.find { field => resolver(field.name, unquoted) }
        partitionCol match {
          case Some(f: StructField) =>
            val name = DeltaColumnMapping.getPhysicalName(f)
            Cast(
              UnresolvedAttribute(partitionColumnPrefixes ++ Seq("partitionValues", name)),
              f.dataType)
          case None =>
            // This should not be able to happen, but the case was present in the original code so
            // we kept it to be safe.
            log.error(s"Partition filter referenced column ${a.name} not in the partition schema")
            UnresolvedAttribute(partitionColumnPrefixes ++ Seq("partitionValues", a.name))
        }
    })
  }

  private def inlineCommonExpressions(filter: Expression): Expression =
    filter.transformUpWithPruning(_.containsPattern(WITH_EXPRESSION)) {
      case With(child, defs) =>
        val defsById = defs.map(d => d.id -> d.child).toMap
        child.transformWithPruning(_.containsPattern(COMMON_EXPR_REF)) {
          case ref: CommonExpressionRef if defsById.contains(ref.id) => defsById(ref.id)
        }
    }
}
