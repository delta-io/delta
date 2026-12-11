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
import java.nio.file.FileAlreadyExistsException
import java.time.Instant
import java.util.{ConcurrentModificationException, Optional, Set => JSet, UUID}
import java.util.concurrent.ConcurrentHashMap
import java.util.concurrent.TimeUnit.{MINUTES, NANOSECONDS}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.collection.mutable.ArrayBuffer
import scala.jdk.OptionConverters._
import scala.util.Try
import scala.util.control.NonFatal

import com.databricks.spark.util.TagDefinition
import com.databricks.spark.util.TagDefinitions.TAG_LOG_STORE_CLASS
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.DeltaGeoSpatial
import org.apache.spark.sql.delta.DeltaOperations.{ChangeColumn, ChangeColumns, CreateTable, Operation, ReplaceColumns, ReplaceTable, UpdateSchema}
import org.apache.spark.sql.delta.RowId.RowTrackingMetadataDomain
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.amt.{AMTCheckpointProvider, AMTCommitStats, AMTDowngrade, AMTSnapshotId, AMTUsageLogs, AMTUtils, AMTWriteResult, AMTWriterManager, LazyCompleteAMTCheckpointProvider}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.constraints.{Constraints, Invariants}
import org.apache.spark.sql.delta.coordinatedcommits.{CatalogManagedTableUtils, CoordinatedCommitsUtils, TableCommitCoordinatorClient}
import org.apache.spark.sql.delta.coordinatedcommits.CatalogTrackedInfo
import org.apache.spark.sql.delta.files._
import org.apache.spark.sql.delta.hooks.{CheckpointHook, ChecksumHook, GenerateSymlinkManifest, HudiConverterHook, IcebergConverterHook, PostCommitHook, UpdateCatalogFactory}
import org.apache.spark.sql.delta.hooks.metrics.UpdateMetricsHook
import org.apache.spark.sql.delta.util.CatalogTableUtils
import org.apache.spark.sql.delta.implicits.addFileEncoder
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.{DeltaLogging, DeltaLoggingProvider, ThrottledEventLogger}
import org.apache.spark.sql.delta.redirect.{RedirectFeature, TableRedirectConfiguration}
import org.apache.spark.sql.delta.schema.{SchemaMergingUtils, SchemaUtils, UnsupportedDataTypeInfo}
import org.apache.spark.sql.delta.sources.{DeltaSourceUtils, DeltaSQLConf}
import org.apache.spark.sql.delta.stats._
import org.apache.spark.sql.delta.stats.FileSizeHistogramUtils
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, JsonUtils, PartitionUtils, SamePathFileActionMetrics, TransactionHelper}
import org.apache.spark.sql.delta.util.{Utils => DeltaUtils}
import org.apache.spark.sql.util.ScalaExtensions._
import com.fasterxml.jackson.databind.annotation.JsonDeserialize
import io.delta.storage.commit._
import io.delta.storage.commit.actions.{AbstractDomainMetadata, AbstractMetadata, AbstractProtocol}
import io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorClient
import io.delta.storage.commit.uniform.{IcebergMetadata, UniformMetadata}
import org.apache.commons.lang3.NotImplementedException
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.SparkException
import org.apache.spark.internal.{MDC, MessageWithContext}
import org.apache.spark.sql.{AnalysisException, Column, DataFrame, SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.plans.logical.UnsetTableProperties
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.catalyst.util.{CharVarcharUtils, ResolveDefaultColumns}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StructField, StructType}
import org.apache.spark.sql.types.DataType
import org.apache.spark.util.{Clock, Utils}

object CoordinatedCommitType extends Enumeration {
  type CoordinatedCommitType = Value
  val FS_COMMIT, CC_COMMIT, CO_COMMIT,
    FS_TO_CC_UPGRADE_COMMIT, FS_TO_CO_UPGRADE_COMMIT, CC_TO_FS_DOWNGRADE_COMMIT = Value
}

case class CoordinatedCommitsStats(
  coordinatedCommitsType: String,
  commitCoordinatorName: String,
  commitCoordinatorConf: Map[String, String])

/**
 * Metrics gathered while preparing a commit attempt, carried through to the
 * final [[CommitStats]].
 */
case class CommitPrepMetrics(
    icebergMetadataGenerationDurationMsOpt: Option[Long] = None)

/**
 * The prepared state of one commit attempt, ready for the write step. Produced by
 * [[OptimisticTransaction.prepareCommit]] on the first attempt and by
 * [[OptimisticTransaction.rebaseCurrentTransactionInfo]] on a conflict retry -- the only two places
 * that edit the [[CurrentTransactionInfo]] once a commit attempt begins.
 *
 * @param commitVersion the version this attempt targets (the rebased version on a retry)
 * @param currentTransactionInfo the fully prepared txn info (Uniform + AMT checkpoint ref applied)
 * @param currentTransactionInfoBeforePreparedResult the txn info before this attempt's preparation
 *        (conflict-resolved, but without the Uniform/AMT edits). The retry loop feeds this -- not
 *        the prepared `currentTransactionInfo` -- into the next `checkForConflicts`, so prepared
 *        state never leaks into a later conflict check.
 * @param actionsToWriteInLogFile the final actions to persist, incl. the inline AMT checkpoint
 * @param amtWriteResultForLastCheckpointOpt the AMT write result, for the _last_checkpoint write
 * @param amtCheckpointProviderForPostCommitSnapshot the latest AMT provider through this commit,
 *        either written by this attempt or discovered before it, including during conflict
 *        resolution
 * @param prepMetrics metrics gathered during preparation
 */
case class PrepareCommitResult(
    commitVersion: Long,
    currentTransactionInfo: CurrentTransactionInfo,
    currentTransactionInfoBeforePreparedResult: CurrentTransactionInfo,
    actionsToWriteInLogFile: Seq[Action],
    amtWriteResultForLastCheckpointOpt: Option[AMTWriteResult],
    amtCheckpointProviderForPostCommitSnapshot: Option[AMTCheckpointProvider],
    prepMetrics: CommitPrepMetrics)

/**
 * A semantic classification of a commit derived only from its [[AddFile]] and [[RemoveFile]]
 * actions. This is intentionally separate from [[CommitInfo.operation]], which records the command
 * that produced the commit.
 */
private[delta] object FileActionOperationClass extends Enumeration {
  val COMPUTE_STATS, REORGANIZATION, LOGICAL_DATA_REPLACEMENT, INSERT, DELETE,
    INVALID_REMOVE_ONLY, INVALID, NO_FILE_ACTIONS = Value

  def classify(
      numAdd: Int,
      numRemove: Int,
      dataChange: Boolean): Value = {
    if (numAdd < 0 || numRemove < 0) {
      INVALID
    } else {
      (dataChange, numAdd > 0, numRemove > 0) match {
        case (false, false, false) => NO_FILE_ACTIONS
        case (false, true, false) => COMPUTE_STATS
        case (false, true, true) => REORGANIZATION
        case (false, false, true) => INVALID_REMOVE_ONLY
        case (true, true, false) => INSERT
        case (true, true, true) => LOGICAL_DATA_REPLACEMENT
        case (true, false, true) => DELETE
        case _ => INVALID
      }
    }
  }
}

/** Record metrics about a successful commit. */
case class CommitStats(
  /** The version read by the txn when it starts. */
  startVersion: Long,
  /** The version committed by the txn. */
  commitVersion: Long,
  /** The version read by the txn right after it commits. It usually equals to commitVersion,
   * but can be larger than commitVersion when there are concurrent commits. */
  readVersion: Long,
  txnDurationMs: Long,
  commitDurationMs: Long,
  fsWriteDurationMs: Long,
  stateReconstructionDurationMs: Long,
  /** Added data-file count, excluding same-path pairs when DV-aware metrics are enabled. */
  numAdd: Int,
  /** Removed data-file count, excluding same-path pairs when DV-aware metrics are enabled. */
  numRemove: Int,
  /** The number of [[SetTransaction]] actions in the committed actions. */
  numSetTransaction: Int,
  /** Added dataChange=true bytes, excluding same-path pairs when DV-aware metrics are enabled. */
  bytesNew: Long,
  /** The number of files in the table as of version `readVersion`. */
  numFilesTotal: Long,
  /** The table size in bytes as of version `readVersion`. */
  sizeInBytesTotal: Long,
  /** The number and size of CDC files added in this operation. */
  numCdcFiles: Long,
  cdcBytesNew: Long,
  /** The protocol as of version `readVersion`. */
  protocol: Protocol,
  /** The size of the newly committed (usually json) file */
  commitSizeBytes: Long,
  /** The size of the checkpoint committed, if present */
  checkpointSizeBytes: Long,
  totalCommitsSizeSinceLastCheckpoint: Long,
  /** Will we attempt a checkpoint after this commit is completed */
  checkpointAttempt: Boolean,
  info: CommitInfo,
  newMetadata: Option[Metadata],
  numAbsolutePathsInAdd: Int,
  numDistinctPartitionsInAdd: Int,
  numPartitionColumnsInTable: Int,
  isolationLevel: String,
  coordinatedCommitsInfo: CoordinatedCommitsStats,
  fileSizeHistogram: Option[FileSizeHistogram] = None,
  addFilesHistogram: Option[FileSizeHistogram] = None,
  removeFilesHistogram: Option[FileSizeHistogram] = None,
  isIdempotentRetry: Boolean = false,
  numOfDomainMetadatas: Long = 0,
  txnId: Option[String] = None,
  /** Metrics for the AMT (Adaptive Metadata Tree) write used by this commit, if any. */
  amtCommitStats: Option[AMTCommitStats] = None,
  /** The operation class derived from this commit's AddFile and RemoveFile actions. */
  fileActionOperationClass: Option[String] = None,
  /** Bytes in removed physical data files, excluding same-path AddFile/RemoveFile pairs. */
  @JsonDeserialize(contentAs = classOf[java.lang.Long])
  bytesRemoved: Option[Long] = None,
  /** Gross number of AddFile actions carrying a deletion vector. */
  @JsonDeserialize(contentAs = classOf[java.lang.Long])
  numDeletionVectorsAdded: Option[Long] = None,
  /** Gross number of RemoveFile actions carrying a deletion vector. */
  @JsonDeserialize(contentAs = classOf[java.lang.Long])
  numDeletionVectorsRemoved: Option[Long] = None,
  /** Gross bytes of deletion vectors referenced by AddFile actions. */
  @JsonDeserialize(contentAs = classOf[java.lang.Long])
  numDeletionVectorsBytesAdded: Option[Long] = None,
  /** Gross bytes of deletion vectors referenced by RemoveFile actions. */
  @JsonDeserialize(contentAs = classOf[java.lang.Long])
  numDeletionVectorsBytesRemoved: Option[Long] = None
)

/**
 * Represents the partition and data predicates of a query on a Delta table.
 *
 * Partition predicates can either reference the table's logical partition columns, or the
 * physical [[AddFile]]'s schema. When a predicate refers to the logical partition columns it needs
 * to be rewritten to be over the [[AddFile]]'s schema before filtering files. This is indicated
 * with shouldRewriteFilter=true.
 *
 * Currently the only path for a predicate with shouldRewriteFilter=false is through DPO
 * (dynamic partition overwrite) since we filter directly on [[AddFile.partitionValues]].
 *
 * For example, consider a table with the schema below and partition column "a"
 * |-- a: integer {physicalName = "XX"}
 * |-- b: integer {physicalName = "YY"}
 *
 * An example of a predicate that needs to be written is: (a = 0)
 * Before filtering the [[AddFile]]s, this predicate needs to be rewritten to:
 * (partitionValues.XX = 0)
 *
 * An example of a predicate that does not need to be rewritten is:
 * (partitionValues = Map(XX -> 0))
 */
private[delta] case class DeltaTableReadPredicate(
    partitionPredicates: Seq[Expression] = Seq.empty,
    dataPredicates: Seq[Expression] = Seq.empty,
    shouldRewriteFilter: Boolean = true) {

  val partitionPredicate: Expression =
    partitionPredicates.reduceLeftOption(And).getOrElse(Literal.TrueLiteral)
}

  /**
 * Used to perform a set of reads in a transaction and then commit a set of updates to the
 * state of the log.  All reads from the [[DeltaLog]], MUST go through this instance rather
 * than directly to the [[DeltaLog]] otherwise they will not be check for logical conflicts
 * with concurrent updates.
 *
 * This class is not thread-safe.
 *
 * @param deltaLog The Delta Log for the table this transaction is modifying.
 * @param snapshot The snapshot that this transaction is reading at.
 */
class OptimisticTransaction(
    override val deltaLog: DeltaLog,
    override val catalogTable: Option[CatalogTable],
    override val snapshot: Snapshot)
  extends OptimisticTransactionImpl
  with DeltaLogging {
  def this(
      deltaLog: DeltaLog,
      catalogTable: Option[CatalogTable],
      snapshotOpt: Option[Snapshot] = None) =
    this(
      deltaLog,
      catalogTable,
      snapshotOpt.getOrElse(deltaLog.update(catalogTableOpt = catalogTable)))
}

object CommitConflictFailure {
  def unapply(e: Exception): Option[Exception] = e match {
    case _: FileAlreadyExistsException => Some(e)
    case e: CommitFailedException if e.getConflict => Some(e)
    case _ => None
  }
}

object OptimisticTransaction {

  private val active = new ThreadLocal[OptimisticTransaction]

  /** Get the active transaction */
  def getActive(): Option[OptimisticTransaction] = Option(active.get())

  /**
   * Runs the passed block of code with the given active transaction. This fails if a transaction is
   * already active unless `overrideExistingTransaction` is set.
   */
  def withActive[T](
      activeTransaction: OptimisticTransaction,
      overrideExistingTransaction: Boolean = false)(block: => T): T = {
    val original = getActive()
    if (overrideExistingTransaction) {
      clearActive()
    }
    setActive(activeTransaction)
    try {
      block
    } finally {
      clearActive()
      if (original.isDefined) {
        setActive(original.get)
      }
    }
  }

  /**
   * Sets a transaction as the active transaction.
   *
   * @note This is not meant for being called directly, only from
   *       `OptimisticTransaction.withNewTransaction`. Use that to create and set active txns.
   */
  private[delta] def setActive(txn: OptimisticTransaction): Unit = {
    getActive() match {
      case Some(activeTxn) =>
        if (!(activeTxn eq txn)) {
          throw DeltaErrors.activeTransactionAlreadySet()
        }
      case _ =>
        active.set(txn)
    }
  }

  /**
   * Clears the active transaction as the active transaction.
   *
   * @note This is not meant for being called directly, `OptimisticTransaction.withNewTransaction`.
   */
  private[delta] def clearActive(): Unit = {
    active.set(null)
  }
}

/**
 * Used to perform a set of reads in a transaction and then commit a set of updates to the
 * state of the log.  All reads from the [[DeltaLog]], MUST go through this instance rather
 * than directly to the [[DeltaLog]] otherwise they will not be check for logical conflicts
 * with concurrent updates.
 *
 * This trait is not thread-safe.
 */
trait OptimisticTransactionImpl extends TransactionHelper
  with TransactionalWrite
  with SQLMetricsReporting
  with DeltaScanGenerator
  with RecordChecksum
  with DeltaLogging
  with DeltaLoggingProvider {

  /**
   * Whether this transaction may be constructed without a V1 [[DeltaLog]]. Defaults to `false`:
   * a V1 transaction must always have a real `deltaLog`. Only the Kernel-backed
   * [[org.apache.spark.sql.delta.v2.interop.DeltaV2OptimisticTransaction]] legitimately
   * has none and opts in by overriding this.
   */
  protected def allowNullDeltaLog: Boolean = false

  // Invariant: a V1 OptimisticTransaction must always be constructed with a non-null deltaLog.
  // Guards against accidentally constructing one with null deltaLog which would otherwise
  // surface as a confusing NPE deep in the commit path rather than at construction.
  require(
    allowNullDeltaLog || deltaLog != null,
    "A V1 OptimisticTransaction must be constructed with a non-null deltaLog.")

  /**
   * Recording tags for this transaction, anchored to the read snapshot's `metadata.id`. Lets
   * `recordDeltaEvent(txn, ...)` attribute events to the table being mutated without reaching
   * through `txn.deltaLog`.
   */
  override def getCommonTags: Map[TagDefinition, String] =
    deltaLog.getCommonTags(Try(snapshot.metadata.id).getOrElse(null))

  import org.apache.spark.sql.delta.util.FileNames._

  // Intentionally cache the values of these configs to ensure stable commit code path
  // and avoid race conditions between committing and dynamic config changes.
  // The cached vals are initialized from overridable compute-hooks.
  protected def computeIncrementalCommitEnabled: Boolean = deltaLog.incrementalCommitEnabled
  protected def computeShouldVerifyIncrementalCommit: Boolean =
    deltaLog.shouldVerifyIncrementalCommit
  protected val incrementalCommitEnabled = computeIncrementalCommitEnabled
  protected val shouldVerifyIncrementalCommit = computeShouldVerifyIncrementalCommit
  protected val forcedChecksumValidationInterval =
    spark.conf.get(DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_INTERVAL)
  protected val forcedChecksumValidationMinTimeIntervalMinutes =
    spark.conf.get(DeltaSQLConf.FORCED_CHECKSUM_VALIDATION_MIN_TIME_INTERVAL_MINUTES)

  def clock: Clock = deltaLog.clock

  override def dataPath: Path = deltaLog.dataPath

  override def logPath: Path = deltaLog.logPath

  override def newDeltaHadoopConf(): Configuration = deltaLog.newDeltaHadoopConf()

  // This would be a quick operation if we already validated the checksum
  // Otherwise, we should at least perform the validation here.
  // NOTE: When incremental commits are enabled, skip validation unless it was specifically
  // requested. This allows us to maintain test converage internally, while avoiding the extreme
  // overhead of those checks in prod or benchmark settings.
  if (!incrementalCommitEnabled || shouldVerifyIncrementalCommit) {
    snapshot.validateChecksum(Map("context" -> "transactionInitialization"))
  } else if (
      forcedChecksumValidationInterval >= 0 &&
      snapshot.version - snapshot.checkpointProvider.version >= forcedChecksumValidationInterval) {
    val fileToUseForFreshnessCheck = snapshot.checkpointProvider.topLevelFiles
      .headOption
      .getOrElse(snapshot.logSegment.deltas.head)
    // If the table is very fast moving, the checkpoint could much longer than
    // forcedChecksumValidationInterval to land. To avoid slowing down
    // such tables, we skip validation if the checkpoint is fresh as per
    // the modification time.
    val skipValidationForFastMovingTable = {
      val checkpointModificationTime = fileToUseForFreshnessCheck.getModificationTime
      val currentTime = System.currentTimeMillis()
      val timeGapMillis = Math.max(currentTime - checkpointModificationTime, 0L)
      // Only force validation if checkpoint is older than the minimum time gap
      timeGapMillis < MINUTES.toMillis(forcedChecksumValidationMinTimeIntervalMinutes)
    }

    if (
      !skipValidationForFastMovingTable
      ) {
      snapshot.validateChecksum(
        Map(
          "context" -> "forceValidateChecksumDueToStaleCheckpoint::transactionInitialization",
          "currentVersion" -> snapshot.version.toString,
          "checkpointVersion" -> snapshot.checkpointProvider.version.toString,
          "forcedValidationInterval" -> forcedChecksumValidationInterval.toString,
          "forcedValidationMinTimeGap" -> forcedChecksumValidationMinTimeIntervalMinutes.toString
        )
      )
    }
  }

  /** Tracks the appIds that have been seen by this transaction. */
  protected val readTxn = new ArrayBuffer[String]

  /**
   * Tracks the data that could have been seen by recording the partition
   * predicates by which files have been queried by this transaction.
   */
  protected val readPredicates =
    new java.util.concurrent.ConcurrentLinkedQueue[DeltaTableReadPredicate]

  /** Tracks specific files that have been seen by this transaction. */
  protected val readFiles: JSet[AddFile] = ConcurrentHashMap.newKeySet[AddFile]()

  /** Whether the whole table was read during the transaction. */
  @volatile protected var readTheWholeTable = false

  /** Tracks if this transaction has already committed. */
  protected var committed: Option[CommittedTransaction] = None
  def getCommitted: Option[CommittedTransaction] = committed

  /** Contains the execution instrumentation set via thread-local. No-op by default. */
  protected[delta] var executionObserver: TransactionExecutionObserver =
    TransactionExecutionObserver.getObserver

  /**
   * Stores the updated metadata (if any) that will result from this txn.
   *
   * This is just one way to change metadata.
   * New metadata can also be added during commit from actions.
   * But metadata should *not* be updated via both paths.
   */
  protected var newMetadata: Option[Metadata] = None

  /** Stores the updated protocol (if any) that will result from this txn. */
  protected var newProtocol: Option[Protocol] = None

  /** The transaction start time. */
  private val txnStartNano = System.nanoTime()

  /** The snapshot ID assigned to AMT changes made by this transaction. */
  private val amtSnapshotId: Long = AMTSnapshotId.generate()

  override val snapshotToScan: Snapshot = snapshot

  /**
   * Tracks the first-access snapshots of other Delta logs read by this transaction.
   * The snapshots are keyed by the log's unique id.
   */
  protected var readSnapshots = new java.util.concurrent.ConcurrentHashMap[(String, Path), Snapshot]

  /** The transaction commit start time. */
  protected var commitStartNano = -1L

  /** The transaction commit end time. */
  protected var commitEndNano = -1L;

  protected var commitInfo: CommitInfo = _
  def getCommitInfo: CommitInfo = commitInfo

  /** The log-maintenance work this txn decided after committing. */
  private[delta] var maintenanceOperation: MaintenanceOperation = MaintenanceOperation()

  // Whether this transaction is creating a new table.
  private var isCreatingNewTable: Boolean = false

  // Whether this transaction is overwriting the existing schema (i.e. overwriteSchema = true).
  // When overwriting schema (and data) of a table, `isCreatingNewTable` should not be true,
  // except for config REUSE_COLUMN_METADATA_DURING_REPLACE_TABLE is set to true.
  private var isOverwritingSchema: Boolean = false

  // Whether this is a transaction that can select any new protocol, potentially downgrading
  // the existing protocol of the table during REPLACE table operations.
  private def canAssignAnyNewProtocol: Boolean =
    readVersion == -1 ||
      (isCreatingNewTable && spark.conf.get(DeltaSQLConf.REPLACE_TABLE_PROTOCOL_DOWNGRADE_ALLOWED))

  /**
   * Tracks the start time since we started trying to write a particular commit.
   * Used for logging duration of retried transactions.
   */
  protected var commitAttemptStartTimeMillis: Long = _

  /**
   * Tracks actions within the transaction, will commit along with the passed-in actions in the
   * commit function.
   */
  protected val actions = new ArrayBuffer[Action]

  /**
   * Record a SetTransaction action that will be committed as part of this transaction.
   */
  def updateSetTransaction(appId: String, version: Long, lastUpdate: Option[Long]): Unit = {
    actions += SetTransaction(appId, version, lastUpdate)
  }

  /** The version that this transaction is reading from. */
  def readVersion: Long = snapshot.version

  /** Creates new metadata with global Delta configuration defaults. */
  private def withGlobalConfigDefaults(metadata: Metadata): Metadata = {
    val isActiveReplaceCommand = isCreatingNewTable && readVersion != -1
    val shouldUnsetCatalogManagedConf =
      isActiveReplaceCommand && CatalogManagedTableUtils.defaultCatalogManagedEnabled(spark)
    val conf = if (shouldUnsetCatalogManagedConf) {
      // Unset default CatalogManaged enablement iff:
      // 0. `isCreatingNewTable` indicates that this either is a REPLACE or CREATE command.
      // 1. `readVersion != 1` indicates the table already exists.
      //    - 0) and 1) suggest that this is an active REPLACE command.
      // 2. Default CC enablement is set in the spark conf.
      // This prevents any unintended modifications to the `newProtocol`.
      // E.g., [[CatalogManagedTableFeature]] and its dependent features
      //       [[InCommitTimestampTableFeature]] & [[VacuumProtocolCheckTableFeature]].
      //
      // Note that this does *not* affect global spark conf state as we are modifying
      // the copy of `spark.sessionState.conf`. Thus, `defaultCatalogManagedFeatureEnabledKey`
      // will remain unchanged for any concurrent operations that use the same SparkSession.
      val defaultCatalogManagedFeatureEnabledKey =
        TableFeatureProtocolUtils.defaultPropertyKey(CatalogManagedTableFeature)
      // Isolate the spark conf to be used in the subsequent [[DeltaConfigs.mergeGlobalConfigs]]
      // by cloning the existing configuration.
      // Note: [[SQLConf.clone]] is already atomic so no extra synchronization is needed.
      val clonedConf = spark.sessionState.conf.clone()
      // Unset default CC conf on the cloned spark conf.
      clonedConf.unsetConf(defaultCatalogManagedFeatureEnabledKey)
      clonedConf
    } else {
      spark.sessionState.conf
    }
    metadata.copy(configuration = DeltaConfigs.mergeGlobalConfigs(
      conf, metadata.configuration))
  }

  protected val postCommitHooks = new ArrayBuffer[PostCommitHook]()
  registerPostCommitHook(ChecksumHook)
  catalogTable.foreach { ct =>
    registerPostCommitHook(UpdateCatalogFactory.getUpdateCatalogHook(ct, spark))
    if (CatalogTableUtils.isUnityCatalogManagedTable(ct)) {
      registerPostCommitHook(UpdateMetricsHook(Some(ct)))
    }
  }
  // The CheckpointHook will only checkpoint if necessary, so always register it to run.
  registerPostCommitHook(CheckpointHook)
  registerPostCommitHook(HudiConverterHook)

  /** The protocol of the snapshot that this transaction is reading at. */
  def protocol: Protocol = newProtocol.getOrElse(snapshot.protocol)

  /** Start time of txn in nanoseconds */
  def txnStartTimeNs: Long = txnStartNano

  /** Unique identifier for the transaction */
  val txnId: String = UUID.randomUUID().toString

  /** Whether to check unsupported data type when updating the table schema */
  protected var checkUnsupportedDataType: Boolean =
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_SCHEMA_TYPE_CHECK)

  // An array of tuples where each tuple represents a pair (colName, newHighWatermark).
  // This is collected after a write into Delta table with IDENTITY columns. If it's not
  // empty, we will update the high water marks during transaction commit. Note that the same
  // column can have multiple entries here if A single transaction involves multiple write
  // operations. E.g. Overwrite+ReplaceWhere operation involves two phases: Phase-1 to write just
  // new data and Phase-2 to delete old data. So both phases can generate tuples for a given column
  // here.
  protected val updatedIdentityHighWaterMarks = ArrayBuffer.empty[(String, Long)]

  // The names of columns for which we will track the IDENTITY high water marks at transaction
  // writes.
  protected var trackHighWaterMarks: Option[Set[String]] = None

  // Set to true if this transaction is ALTER TABLE ALTER COLUMN SYNC IDENTITY.
  protected var syncIdentity: Boolean = false

  def setTrackHighWaterMarks(track: Set[String]): Unit = {
    assert(trackHighWaterMarks.isEmpty, "The tracking set shouldn't have been set")
    trackHighWaterMarks = Some(track)
  }

  def setSyncIdentity(): Unit = {
    syncIdentity = true
  }

  /**
   * Records an update to the metadata that should be committed with this transaction. As this is
   * called after write, it skips checking `!hasWritten`. We do not have a full protocol of what
   * `updating metadata after write` should behave, as currently this is only used to update
   * IDENTITY columns high water marks. As a result, it goes through all the steps needed to update
   * schema BEFORE writes, except skipping the check mentioned above. Note that schema evolution
   * and IDENTITY update can happen inside a single transaction so this function does not check
   * we have only one metadata update in a transaction.
   *
   * IMPORTANT: It is the responsibility of the caller to ensure that files currently present in
   * the table and written by this transaction are valid under the new metadata.
   */
  private def updateMetadataAfterWrite(updatedMetadata: Metadata): Unit = {
    updateMetadataInternal(updatedMetadata, ignoreDefaultProperties = false)
  }

  // Returns whether this transaction updates metadata solely for IDENTITY high water marks (this
  // can be either a write that generates IDENTITY values or an ALTER TABLE ALTER COLUMN SYNC
  // IDENTITY command). This must be called before precommitUpdateSchemaWithIdentityHighWaterMarks
  // as it might update `newMetadata`.
  def isIdentityOnlyMetadataUpdate(): Boolean = {
    syncIdentity || (updatedIdentityHighWaterMarks.nonEmpty && newMetadata.isEmpty)
  }

  // Called before commit to update table schema with collected IDENTITY column high water marks
  // so that the change can be committed to delta log.
  def precommitUpdateSchemaWithIdentityHighWaterMarks(): Unit = {
    if (updatedIdentityHighWaterMarks.nonEmpty) {
      val newSchema = IdentityColumn.updateSchema(
        deltaLog,
        metadata.schema,
        updatedIdentityHighWaterMarks.toSeq
      )
      val updatedMetadata = metadata.copy(schemaString = newSchema.json)
      updateMetadataAfterWrite(updatedMetadata)
    }
  }

  /** The set of distinct partitions that contain added files by current transaction. */
  protected[delta] var partitionsAddedToOpt: Option[mutable.HashSet[Map[String, String]]] = None

  /** True if this transaction is a blind append. This is only valid after commit. */
  protected[delta] var isBlindAppend: Boolean = false

  /**
   * The initial value of [[preCommitLogSegment]]. V1 copies the read snapshot's own
   * [[LogSegment]].
   */
  protected def initialPreCommitLogSegment: LogSegment =
    snapshot.logSegment.copy(checkpointProvider = snapshot.checkpointProvider)

  /**
   * The logSegment of the snapshot prior to the commit.
   * Will be updated only when retrying due to a conflict.
   */
  private[delta] var preCommitLogSegment: LogSegment = initialPreCommitLogSegment

  /** The end to end execution time of this transaction. */
  def txnExecutionTimeMs: Option[Long] = if (commitEndNano == -1) {
    None
  } else {
    Some(NANOSECONDS.toMillis(commitEndNano - txnStartNano))
  }

  /** Gets the stats collector for the table at the snapshot this transaction has. */
  def statsCollector: Column = snapshot.statsCollector

  /**
   * Returns the metadata for this transaction. The metadata refers to the metadata of the snapshot
   * at the transaction's read version unless updated during the transaction.
   */
  def metadata: Metadata = newMetadata.getOrElse(snapshot.metadata)

  /**
   * Records an update to the metadata that should be committed with this transaction.
   * Note that this must be done before writing out any files so that file writing
   * and checks happen with the final metadata for the table.
   *
   * IMPORTANT: It is the responsibility of the caller to ensure that files currently
   * present in the table are still valid under the new metadata.
   */
  def updateMetadata(
      proposedNewMetadata: Metadata,
      ignoreDefaultProperties: Boolean = false): Unit = {
    assert(!hasWritten,
      "Cannot update the metadata in a transaction that has already written data.")
    assert(newMetadata.isEmpty,
      "Cannot change the metadata more than once in a transaction.")
    updateMetadataInternal(proposedNewMetadata, ignoreDefaultProperties)
  }

  /**
   * Can this transaction still update the metadata?
   * This is allowed only once per transaction.
   */
  def canUpdateMetadata: Boolean = {
    !hasWritten && newMetadata.isEmpty
  }

  /**
   * This updates the protocol for the table with a given protocol.
   * Note that the protocol set by this method can be overwritten by other methods,
   * such as [[updateMetadata]].
   */
  def updateProtocol(protocol: Protocol): Unit = {
      newProtocol = Some(protocol)
  }

  /**
   * Do the actual checks and works to update the metadata and save it into the `newMetadata`
   * field, which will be added to the actions to commit in [[prepareInitialActions]].
   */
  protected def updateMetadataInternal(
      proposedNewMetadata: Metadata,
      ignoreDefaultProperties: Boolean): Unit = {
    var newMetadataTmp = proposedNewMetadata
    // Validate all indexed columns are inside table's schema.
    StatisticsCollection.validateDeltaStatsColumns(newMetadataTmp)
    if (readVersion == -1 || isCreatingNewTable) {
      // We need to ignore the default properties when trying to create an exact copy of a table
      // (as in CLONE and SHALLOW CLONE).
      if (!ignoreDefaultProperties) {
        newMetadataTmp = withGlobalConfigDefaults(newMetadataTmp)
      }
      isCreatingNewTable = true
    }

    val identityColumnAllowed =
      spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_IDENTITY_COLUMN_ENABLED)
    if (!identityColumnAllowed &&
        ColumnWithDefaultExprUtils.hasIdentityColumn(newMetadataTmp.schema)) {
      throw DeltaErrors.unsupportedWriterTableFeaturesInTableException(
        dataPath.toString, Seq(IdentityColumnsTableFeature.name))
    }

    val protocolBeforeUpdate = protocol
    newMetadataTmp = enableAdaptiveMetadataDependentFeatures(newMetadataTmp)

    // `readVersion == -1` indicates the current transaction is reading from a snapshot
    // where the table has not existed yet.
    // `isCreatingNewTable` will be true for commands like REPLACE and CREATE,
    // this is just a double check since we only want to auto-enable QoL features
    // when creating a new CatalogManaged table through CREATE.
    if (CatalogManagedTableUtils.shouldEnableCatalogManaged(
        spark, propertyOverrides = newMetadataTmp.configuration) &&
        isCreatingNewTable && this.readVersion == -1) {

      // For CatalogManaged table, we add "quality of life" table features as a part of CCv2 table
      // creation. Look for [[CatalogManagedTableUtils.updateMetadataForQoLFeatures]] to see
      // what features are in the list.
      // Note that we need to add features here because features like `ColumnMapping` or
      // `RowTracking` have their own validation/update logic below.
      newMetadataTmp = CatalogManagedTableUtils.updateMetadataForQoLFeatures(
        spark,
        metadata = newMetadataTmp
        )
    }
    // The `.schema` cannot be generated correctly unless the column mapping metadata is correctly
    // filled for all the fields. Therefore, the column mapping changes need to happen first.
    newMetadataTmp = DeltaColumnMapping.verifyAndUpdateMetadataChange(
      spark,
      deltaLog,
      protocolBeforeUpdate,
      snapshot.metadata,
      newMetadataTmp,
      isCreatingNewTable,
      isOverwritingSchema)

    if (newMetadataTmp.schemaString != null) {
      // Replace CHAR and VARCHAR with StringType
      val schema = CharVarcharUtils.replaceCharVarcharWithStringInSchema(
        newMetadataTmp.schema)
      newMetadataTmp = newMetadataTmp.copy(schemaString = schema.json)
    }

    newMetadataTmp = if (snapshot.metadata.schemaString == newMetadataTmp.schemaString) {
      // Shortcut when the schema hasn't changed to avoid generating spurious schema change logs.
      // It's fine if two different but semantically equivalent schema strings skip this special
      // case - that indicates that something upstream attempted to do a no-op schema change, and
      // we'll just end up doing a bit of redundant work in the else block.
      newMetadataTmp
    } else {
      val fixedSchema = SchemaUtils.removeUnenforceableNotNullConstraints(
        newMetadataTmp.schema, spark.sessionState.conf).json
      newMetadataTmp.copy(schemaString = fixedSchema)
    }


    if (canAssignAnyNewProtocol) {
      // Check for the new protocol version after the removal of the unenforceable not null
      // constraints
      newProtocol = Some(Protocol.forNewTable(spark, Some(newMetadataTmp)))
    } else if (newMetadataTmp.configuration.contains(Protocol.MIN_READER_VERSION_PROP) ||
      newMetadataTmp.configuration.contains(Protocol.MIN_WRITER_VERSION_PROP)) {
      // Table features Part 1: bump protocol version numbers
      //
      // Collect new reader and writer versions from table properties, which could be provided by
      // the user in `ALTER TABLE TBLPROPERTIES` or copied over from session defaults.
      val readerVersionAsTableProp =
        Protocol.getReaderVersionFromTableConf(newMetadataTmp.configuration)
          .getOrElse(protocolBeforeUpdate.minReaderVersion)
      val writerVersionAsTableProp =
        Protocol.getWriterVersionFromTableConf(newMetadataTmp.configuration)
          .getOrElse(protocolBeforeUpdate.minWriterVersion)

      val newProtocolForLatestMetadata =
        Protocol(readerVersionAsTableProp, writerVersionAsTableProp)

      // The user-supplied protocol version numbers are treated as a group of features
      // that must all be enabled. This ensures that the feature-enabling behavior is the
      // same on Table Features-enabled protocols as on legacy protocols, i.e., exactly
      // the same set of features are enabled.
      //
      // This is useful for supporting protocol downgrades to legacy protocol versions.
      // When the protocol versions are explicitly set on table features protocol we may
      // normalize to legacy protocol versions. Legacy protocol versions can only be
      // used if a table supports *exactly* the set of features in that legacy protocol
      // version, with no "gaps". By merging in the protocol features from a particular
      // protocol version, we may end up with such a "gap-free" protocol. E.g. if a table
      // has only table feature "checkConstraints" (added by writer protocol version 3)
      // but not "invariants" and "appendOnly", then setting the minWriterVersion to
      // 2 or 3 will add "invariants" and "appendOnly", filling in the gaps for writer
      // protocol version 3, and then we can downgrade to version 3.
      val proposedNewProtocol = protocolBeforeUpdate.merge(newProtocolForLatestMetadata)

      if (proposedNewProtocol != protocolBeforeUpdate) {
        // The merged protocol has higher versions and/or supports more features.
        // It's a valid upgrade.
        newProtocol = Some(proposedNewProtocol)
      } else {
        // The merged protocol is identical to the original one. Two possibilities:
        // (1) the provided versions are lower than the original one, and all features supported by
        //     the provided versions are already supported. This is a no-op.
        if (readerVersionAsTableProp < protocolBeforeUpdate.minReaderVersion ||
          writerVersionAsTableProp < protocolBeforeUpdate.minWriterVersion) {
          recordProtocolChanges(
            "delta.protocol.downgradeIgnored",
            fromProtocol = protocolBeforeUpdate,
            toProtocol = newProtocolForLatestMetadata,
            isCreatingNewTable = false)
        } else {
          // (2) the new protocol versions is identical to the existing versions. Also a no-op.
        }
      }
    }

    newMetadataTmp = if (isCreatingNewTable) {
      // Creating a new table will drop all existing data, so we don't need to fix the old
      // metadata.
      newMetadataTmp
    } else {
      // This is not a new table. The new schema may be merged from the existing schema. We
      // decide whether we should keep the Generated or IDENTITY columns by checking whether the
      // protocol satisfies the requirements.
      val keepGeneratedColumns =
        GeneratedColumn.satisfyGeneratedColumnProtocol(protocolBeforeUpdate)
      val keepIdentityColumns =
        ColumnWithDefaultExprUtils.satisfiesIdentityColumnProtocol(protocolBeforeUpdate)
      if (keepGeneratedColumns && keepIdentityColumns) {
        // If a protocol satisfies both requirements, we do nothing here.
        newMetadataTmp
      } else {
        // As the protocol doesn't match, this table is created by an old version that doesn't
        // support generated columns or identity columns. We should remove the generation
        // expressions to fix the schema to avoid bumping the writer version incorrectly.
        val newSchema = ColumnWithDefaultExprUtils.removeDefaultExpressions(
          newMetadataTmp.schema,
          keepGeneratedColumns = keepGeneratedColumns,
          keepIdentityColumns = keepIdentityColumns)
        if (newSchema ne newMetadataTmp.schema) {
          newMetadataTmp.copy(schemaString = newSchema.json)
        } else {
          newMetadataTmp
        }
      }
    }

    // Table features Part 2: add manually-supported features specified in table properties, aka
    // those start with [[FEATURE_PROP_PREFIX]].
    //
    // This transaction's new metadata might contain some table properties to support some
    // features (props start with [[FEATURE_PROP_PREFIX]]). We silently add them to the `protocol`
    // action, and bump the protocol version to (3, 7) or (_, 7), depending on the existence of
    // any reader-writer feature.
    val newProtocolBeforeAddingFeatures = newProtocol.getOrElse(protocolBeforeUpdate)
    val newFeaturesFromTableConf =
      TableFeatureProtocolUtils.getSupportedFeaturesFromTableConfigs(newMetadataTmp.configuration)
    val readerVersionForNewProtocol = {
      // All features including those required features are considered to decide reader version.
      if (Protocol()
        .withFeatures(newFeaturesFromTableConf)
        .readerAndWriterFeatureNames
        .flatMap(TableFeature.featureNameToFeature)
        .exists(_.isReaderWriterFeature)) {
        TableFeatureProtocolUtils.TABLE_FEATURES_MIN_READER_VERSION
      } else {
        newProtocolBeforeAddingFeatures.minReaderVersion
      }
    }
    val existingFeatureNames = newProtocolBeforeAddingFeatures.readerAndWriterFeatureNames
    if (!newFeaturesFromTableConf.map(_.name).subsetOf(existingFeatureNames)) {
      newProtocol = Some(
        Protocol(
          readerVersionForNewProtocol,
          TableFeatureProtocolUtils.TABLE_FEATURES_MIN_WRITER_VERSION)
          .withFeatures(newFeaturesFromTableConf)
          .merge(newProtocolBeforeAddingFeatures))
    }
    // For CatalogManaged table feature, we don't support the upgrade yet.
    newProtocol.foreach { p =>
      if (!isCreatingNewTable &&
          p.readerAndWriterFeatureNames.contains(CatalogManagedTableFeature.name) &&
          !existingFeatureNames.contains(CatalogManagedTableFeature.name)) {
        throw new NotImplementedException("Upgrading to CatalogManaged table is not yet " +
          s"supported. Please create a new table with the CatalogManaged table feature.")
      }
    }

    // We are done with protocol versions and features, time to remove related table properties.
    val configsWithoutProtocolProps =
      Protocol.filterProtocolPropsFromTableProps(newMetadataTmp.configuration)
    // Table features Part 3: add automatically-enabled features by looking at the new table
    // metadata.
    //
    // This code path is for existing tables and during `REPLACE` if the downgrade flag is not set.
    // The new table case has been handled by [[Protocol.forNewTable]] earlier in this method.
    if (!canAssignAnyNewProtocol) {
      setNewProtocolWithFeaturesEnabledByMetadata(newMetadataTmp)
    }

    if (isCreatingNewTable) {
      IdentityColumn.logTableCreation(deltaLog, newMetadataTmp.schema)
    }

    newMetadataTmp = newMetadataTmp.copy(configuration = configsWithoutProtocolProps)
    Protocol.assertMetadataContainsNoProtocolProps(newMetadataTmp)

    newMetadataTmp = MaterializedRowId.updateMaterializedColumnName(
      protocol, oldMetadata = snapshot.metadata, newMetadataTmp)
    newMetadataTmp = MaterializedRowCommitVersion.updateMaterializedColumnName(
      protocol, oldMetadata = snapshot.metadata, newMetadataTmp)

    assertMetadata(newMetadataTmp)
    logInfo(log"Updated metadata from " +
      log"${MDC(DeltaLogKeys.METADATA_OLD, newMetadata.getOrElse("-"))} to " +
      log"${MDC(DeltaLogKeys.METADATA_NEW, newMetadataTmp)}")
    newMetadata = Some(newMetadataTmp)

    // Check that the metadata change is valid for CDC enabled tables.
    performCdcMetadataCheck()
  }

  /**
   * Records an update to the metadata that should be committed with this transaction and when
   * this transaction is logically creating a new table, e.g. replacing a previous table with new
   * metadata. Note that this must be done before writing out any files so that file writing
   * and checks happen with the final metadata for the table.
   * IMPORTANT: It is the responsibility of the caller to ensure that files currently
   * present in the table are still valid under the new metadata.
   */
  def updateMetadataForNewTable(metadata: Metadata): Unit = {
    isCreatingNewTable = true
    updateMetadata(metadata)
  }

  /**
   * Updates the metadata of the target table in an effective REPLACE command. Note that replacing
   * a table is similar to dropping a table and then recreating it. However, the backing catalog
   * object does not change. For now, for Coordinated Commit tables, this function retains the
   * coordinator details (and other associated Coordinated Commits properties) from the original
   * table during a REPLACE. And if the table had a coordinator, existing ICT properties are also
   * retained; otherwise, default ICT properties are included.
   * TODO (YumingxuanGuo): Remove this once the exact semantic on default Coordinated Commits
   *   configurations is finalized.
   */
  def updateMetadataForNewTableInReplace(metadata: Metadata): Unit = {
    assert(!metadata.configuration.contains(UCCommitCoordinatorClient.UC_TABLE_ID_KEY),
      "Command-specified catalog-managed table UUID (ucTableId) should have been blocked earlier.")
    // Extract any existing ucTableId from the snapshot metadata.
    val existingUCTableIdConf: Map[String, String] =
      snapshot.metadata.configuration.filter { case (k, v) =>
        k == UCCommitCoordinatorClient.UC_TABLE_ID_KEY
      }
    // Extract the existing Coordinated Commits configurations and ICT dependency configurations
    // from the existing table metadata.
    val existingCCConfs =
      CoordinatedCommitsUtils.getExplicitCCConfigurations(snapshot.metadata.configuration)
    val existingICTConfs =
      CoordinatedCommitsUtils.getExplicitICTConfigurations(snapshot.metadata.configuration)
    val existingQoLConfs =
      CoordinatedCommitsUtils.getExplicitQoLConfigurations(snapshot.metadata.configuration)
    val oldMappingMode = snapshot.metadata.columnMappingMode
    val newMappingMode = metadata.columnMappingMode
    val shouldReuseColumnMetadataForReplaceTable =
      spark.conf.get(DeltaSQLConf.REUSE_COLUMN_METADATA_DURING_REPLACE_TABLE)

    if (oldMappingMode == newMappingMode && shouldReuseColumnMetadataForReplaceTable) {
      isOverwritingSchema = true
    }
    // Update the metadata.
    updateMetadataForNewTable(metadata)
    // Now the `txn.metadata` contains all the command-specified properties and all the default
    // properties. The latter might still contain Coordinated Commits configurations, so we need
    // to remove them and retain the Coordinated Commits configurations from the existing table.
    val newConfsWithoutCC = newMetadata.get.configuration --
      CoordinatedCommitsUtils.TABLE_PROPERTY_KEYS
    // An AMT table cannot keep a QoL feature that AMT is incompatible with (e.g. v2Checkpoint).
    val amtIncompatibleQoLKeys = if (AMTUtils.amtRequested(metadata.configuration)) {
      CatalogManagedTableUtils.QOL_TABLE_FEATURES_AND_PROPERTIES.collect {
        case (feature, config, _)
            if AdaptiveMetadataTableFeature.incompatibleFeatures.contains(feature) => config.key
      }.toSet
    } else {
      Set.empty[String]
    }
    val existingQoLConfsToRetain = existingQoLConfs.filterNot { case (key, _) =>
      newConfsWithoutCC.contains(key) || amtIncompatibleQoLKeys.contains(key)
    }
    var newConfs: Map[String, String] =
      newConfsWithoutCC ++ existingCCConfs ++ existingQoLConfsToRetain ++ existingUCTableIdConf
    // We also need to retain the existing ICT dependency configurations, but only when the
    // existing table does have Coordinated Commits configurations or Catalog-Managed enabled.
    // Otherwise, we treat the ICT configurations the same as any other configurations,
    // by merging them from the default.
    val isCatalogManagedEnabledBeforeReplace = snapshot.protocol
      .readerAndWriterFeatureNames.contains(CatalogManagedTableFeature.name)
    if (existingCCConfs.nonEmpty || isCatalogManagedEnabledBeforeReplace) {
      val newConfsWithoutICT = newConfs -- CoordinatedCommitsUtils.ICT_TABLE_PROPERTY_KEYS
      newConfs = newConfsWithoutICT ++ existingICTConfs
    }
    newMetadata = Some(newMetadata.get.copy(configuration = newConfs))
  }

  /**
   * Records an update to the metadata that should be committed with this transaction and when
   * this transaction is attempt to overwrite the data and schema using .mode('overwrite') and
   * .option('overwriteSchema', true).
   * REPLACE the table is not considered in this category, because that is logically equivalent
   * to DROP and RECREATE the table.
   */
  def updateMetadataForTableOverwrite(proposedNewMetadata: Metadata): Unit = {
    isOverwritingSchema = true
    updateMetadata(proposedNewMetadata)
  }

  /**
   * Remove the 'EXISTS_DEFAULT' metadata key from the schema. This is used for new tables that are
   * not re-using data files of existing tables (i.e. CREATE TABLE, REPLACE TABLE, CTAS). It is not
   * used on code paths of commands that create new tables but re-use data files (i.e. CONVERT TO
   * DELTA, CLONE) because we cannot assure that 'EXISTS_DEFAULT' values is actually not required
   * without reading the data.
   */
  def removeExistsDefaultFromSchema(): Unit = {
    if (spark.sessionState.conf.getConf(DeltaSQLConf.REMOVE_EXISTS_DEFAULT_FROM_SCHEMA)) {
      if (newMetadata.isDefined) {
        val schemaWithRemovedExistsDefaults =
          SchemaUtils.removeExistsDefaultMetadata(newMetadata.get.schema)
        if (schemaWithRemovedExistsDefaults != newMetadata.get.schema) {
          newMetadata = newMetadata.map(_.copy(schemaString = schemaWithRemovedExistsDefaults.json))
        }
      }
    }
  }

  protected def assertMetadata(metadata: Metadata): Unit = {
    assert(!CharVarcharUtils.hasCharVarchar(metadata.schema),
      "The schema in Delta log should not contain char/varchar type.")
    SchemaMergingUtils.checkColumnNameDuplication(metadata.schema, "METADATA_UPDATE")
    if (metadata.columnMappingMode == NoMapping) {
      SchemaUtils.checkSchemaFieldNames(metadata.dataSchema, metadata.columnMappingMode)
      val partitionColCheckIsFatal =
        spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_PARTITION_COLUMN_CHECK_ENABLED)
      try {
        SchemaUtils.checkFieldNames(metadata.partitionColumns)
      } catch {
        case e: AnalysisException =>
          recordDeltaEvent(
            deltaLog,
            "delta.schema.invalidPartitionColumn",
            data = Map(
              "checkEnabled" -> partitionColCheckIsFatal,
              "columns" -> metadata.partitionColumns
            )
          )
          if (partitionColCheckIsFatal) throw DeltaErrors.invalidPartitionColumn(e)
      }
    } else {
      DeltaColumnMapping.checkColumnIdAndPhysicalNameAssignments(metadata)
    }

    if (GeneratedColumn.hasGeneratedColumns(metadata.schema)) {
      recordDeltaOperation(deltaLog, "delta.generatedColumns.check") {
        GeneratedColumn.validateGeneratedColumns(spark, metadata.schema)
      }
      recordDeltaEvent(deltaLog, "delta.generatedColumns.definition")
    }

    if (checkUnsupportedDataType) {
      val unsupportedTypes = SchemaUtils.findUnsupportedDataTypes(metadata.schema)
      if (unsupportedTypes.nonEmpty) {
        throw DeltaErrors.unsupportedDataTypes(unsupportedTypes.head, unsupportedTypes.tail: _*)
      }
    }

    // even though we've just called SchemaUtils.findUnsupportedDataTypes, we didn't have
    // spark config there.
    // so we need to check again here.
    if (!DeltaGeoSpatial.isPreviewEnabled(spark)) {
      val geoTypeOpt = DeltaGeoSpatial.findGeoColumnsRecursively(metadata.schema)
      geoTypeOpt.foreach { geoType =>
        throw new AnalysisException("UNSUPPORTED_DATATYPE", Map("typeName" -> geoType.toString))
      }
    } else {
      DeltaGeoSpatial.assertSridSupported(metadata.schema)
    }


    if (spark.conf.get(DeltaSQLConf.DELTA_TABLE_PROPERTY_CONSTRAINTS_CHECK_ENABLED)) {
      Protocol.assertTablePropertyConstraintsSatisfied(spark, metadata, snapshot)
    }
    MaterializedRowId.throwIfMaterializedColumnNameConflictsWithSchema(metadata)
    MaterializedRowCommitVersion.throwIfMaterializedColumnNameConflictsWithSchema(metadata)
  }

  /**
   * Some features require their pre-requisite features to not only be present
   * in the protocol but also be enabled. This method sets the flags required
   * to enable these pre-requisite features.
   */
  private def getMetadataWithDependentFeaturesEnabled(
      metadata: Metadata, protocols: Seq[Protocol]): Metadata = {
    if (DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.fromMetaData(metadata).isDefined ||
        protocols.exists(_.readerAndWriterFeatureNames.contains(CatalogManagedTableFeature.name))) {
      // coordinated-commits/catalog-managed require ICT to be enabled as per the spec.
      // If ICT is just in Protocol and not in Metadata,
      // then it is in a 'supported' state but not enabled.
      // In order to enable ICT, we have to set the table property in Metadata.
      val ictEnablementConfigOpt =
        Option.when(!DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.fromMetaData(metadata))(
          (DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key -> "true"))
      val configWithICT = metadata.configuration ++ ictEnablementConfigOpt
      metadata.copy(configuration = configWithICT)
    } else {
      metadata
    }
  }

  /**
   * Enable the dependencies of the AMT table feature (see [[AdaptiveMetadataTableFeatureBase]]) in
   * the metadata. Its `requiredFeatures` only guarantees these features are present
   * in the protocol (supported); several of them additionally need a metadata flag to be truly
   * enabled(rowTracking, deletionVectors) or a specific configuration (column mapping `id` mode).
   */
  private def enableAdaptiveMetadataDependentFeatures(metadata: Metadata): Metadata = {
    val amtProperty = AMTUtils.amtPropertyValue(metadata.configuration)
    val existingTableHasAdaptiveMetadata =
      AMTUtils.amtSupported(snapshot.protocol, isPreviewCompatible = true)
    val isUpgrade = !isCreatingNewTable && !existingTableHasAdaptiveMetadata
    // The AMT feature the table has or is being given, which names it in the errors below. A table
    // has at most one; `performTableFeatureIncompatibilityCheck` checks that on the final protocol.
    val amtFeatureOpt = AdaptiveMetadataTableFeatureBase.features.find { feature =>
      protocol.isFeatureSupported(feature) ||
        TableFeatureProtocolUtils.isFeatureSupportedInTableConfigs(metadata.configuration, feature)
    }.orElse(Option.when(isUpgrade && amtProperty.contains(true))(AdaptiveMetadataTableFeature))
    val adaptiveMetadataEnabled = amtFeatureOpt.isDefined
    // With the AMT property false, the commit writes no AMT state, so it needs no AMT dependency.
    if (!adaptiveMetadataEnabled || amtProperty.contains(false)) {
      return metadata
    }
    // Iceberg-native V4 tables get the preview feature; see `IcebergNativeV4TableFeature`.
    val amtFeature = amtFeatureOpt.getOrElse(AdaptiveMetadataPreviewTableFeature)
    val amtFeatureName = amtFeature.name

    // An existing table without AMT. Only the enablement commit of an upgrade may add AMT to it: it
    // sets the AMT property to true. REPLACE is never one: it keeps the table and its history. For
    // the enablement commit, this block checks only the dependencies.
    if (readVersion >= 0 && !existingTableHasAdaptiveMetadata) {
      val setsAMTProperty =
        amtFeature == AdaptiveMetadataTableFeature && amtProperty.contains(true)
      if (isCreatingNewTable || !setsAMTProperty) {
        throw DeltaErrors.adaptiveMetadataUpgradeNotSupported(amtFeatureName)
      }
      // Row tracking on an existing table needs a backfill, so the upgrade cannot enable it.
      Seq(
        DeltaConfigs.ROW_TRACKING_ENABLED ->
          RowTracking.isEnabled(snapshot.protocol, snapshot.metadata),
        DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION ->
          DeletionVectorUtils.deletionVectorsWritable(snapshot.protocol, snapshot.metadata))
        .collectFirst { case (config, false) => config }
        .foreach { config =>
          throw DeltaErrors.adaptiveMetadataRequiresDependentFeatureEnabled(amtFeatureName,
            config.key, snapshot.metadata.configuration.getOrElse(config.key, "false"))
        }
      if (metadata.columnMappingMode != IdMapping) {
        throw DeltaErrors.adaptiveMetadataRequiresColumnMappingIdMode(
          amtFeatureName, metadata.columnMappingMode.name)
      }
      return metadata
    }

    // rowTracking / deletionVectors: these dependencies must be enabled via their metadata flag.
    // If the flag is not set, auto-enable it. If it is explicitly set to `false`, the user is
    // asking for behavior that conflicts with the feature's requirement, so fail rather than
    // silently overriding.
    val flagEnablements = Seq(
      DeltaConfigs.ROW_TRACKING_ENABLED.key,
      DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key)
      .flatMap { key =>
        metadata.configuration.get(key) match {
          case None => Some(key -> "true")
          case Some(v) if v.toBoolean => None
          case Some(v) =>
            throw DeltaErrors.adaptiveMetadataRequiresDependentFeatureEnabled(
              amtFeatureName, key, v)
        }
      }
    var updatedConfig = metadata.configuration ++ flagEnablements

    // columnMapping: the feature requires `id` mode.
    //  - New table, mode unspecified: auto-set `id`.
    //  - Otherwise (e.g. an explicit mode was requested at CREATE) the resulting mode must be `id`,
    //    else fail.
    val modeExplicitlySet = metadata.configuration.contains(DeltaConfigs.COLUMN_MAPPING_MODE.key)
    if (!modeExplicitlySet && isCreatingNewTable) {
      updatedConfig += (DeltaConfigs.COLUMN_MAPPING_MODE.key -> IdMapping.name)
    } else if (metadata.columnMappingMode != IdMapping) {
      throw DeltaErrors.adaptiveMetadataRequiresColumnMappingIdMode(
        amtFeatureName, metadata.columnMappingMode.name)
    }

    // The AMT property is false when unset, and only `adaptiveMetadata-dev` reads it. CREATE sets
    // it to true. REPLACE keeps the value of the table it replaces, so it does not turn AMT writes
    // on or off.
    val amtPropertyKey = DeltaConfigs.ADAPTIVE_METADATA_ENABLED.key
    if (isCreatingNewTable && amtFeature == AdaptiveMetadataTableFeature &&
        !metadata.configuration.contains(amtPropertyKey)) {
      val valueOpt =
        if (readVersion >= 0) snapshot.metadata.configuration.get(amtPropertyKey) else Some("true")
      valueOpt.foreach(value => updatedConfig += (amtPropertyKey -> value))
    }

    metadata.copy(configuration = updatedConfig)
  }

  private def setNewProtocolWithFeaturesEnabledByMetadata(metadata: Metadata): Unit = {
    val requiredProtocolOpt =
      Protocol.upgradeProtocolFromMetadataForExistingTable(spark, metadata, protocol)
    if (requiredProtocolOpt.isDefined) {
      newProtocol = requiredProtocolOpt
    }
  }

  // Make sure shredded writes are only performed if the shredding table property was set.
  private def assertShreddingStateConsistent() = {
    if (!DeltaConfigs.ENABLE_VARIANT_SHREDDING.fromMetaData(metadata)) {
      val isVariantShreddingSchemaForced =
        spark.sessionState.conf
          .getConfString("spark.sql.variant.forceShreddingSchemaForTest", "").nonEmpty
      if (isVariantShreddingSchemaForced) {
        throw DeltaErrors.variantShreddingUnsupported()
      }
    }
  }

  /**
   * Must make sure that deletion vectors are never added to a table where that isn't allowed.
   * Note, statistics recomputation is still allowed even though DVs might be currently disabled.
   *
   * This method returns a function that can be used to validate a single Action.
   */
  protected def getAssertDeletionVectorWellFormedFunc(
      spark: SparkSession,
      op: DeltaOperations.Operation): (Action => Unit) = {
    val commitCheckEnabled = spark.conf.get(DeltaSQLConf.DELETION_VECTORS_COMMIT_CHECK_ENABLED)
    if (!commitCheckEnabled) {
      return _ => {}
    }

    // Whether DVs are supported, i.e. the table is allowed to contain any DVs.
    val deletionVectorsSupported =
      DeletionVectorUtils.deletionVectorsReadable(snapshot, newProtocol, newMetadata)
    // Whether DVs are enabled, i.e. operations are allowed to create new DVs.
    val deletionVectorsEnabled =
      DeletionVectorUtils.deletionVectorsWritable(snapshot, newProtocol, newMetadata)

    // If the operation does not define whether it performs in-place metadata updates, we are
    // conservative and assume that it is not, which makes the check stricter.
    val isInPlaceFileMetadataUpdate = op.isInPlaceFileMetadataUpdate.getOrElse(false)
    val deletionVectorAllowedForAddFiles =
      deletionVectorsSupported && (deletionVectorsEnabled || isInPlaceFileMetadataUpdate)

    val addFileMustHaveWideBounds = op.checkAddFileWithDeletionVectorStatsAreNotTightBounds

    // A manifest tree cannot store inline DVs, so the next tree build would fail on such a file.
    val inlineDeletionVectorDisallowed =
      AMTUtils.amtEnabled(metadata, protocol, isPreviewCompatible = true)

    action => action match {
      case a: AddFile if a.deletionVector != null =>
        if (!deletionVectorAllowedForAddFiles) {
          throw DeltaErrors.addingDeletionVectorsDisallowedException()
        }

        if (inlineDeletionVectorDisallowed && a.deletionVector.isInline) {
          throw DeltaErrors.adaptiveMetadataInlineDeletionVectorDisallowed(
            AdaptiveMetadataTableFeature.name)
        }

        // Protocol requirement checks:
        // 1. All files with DVs must have `stats` with `numRecords`.
        if (a.stats == null || a.numPhysicalRecords.isEmpty) {
          throw DeltaErrors.addFileWithDVsMissingNumRecordsException
        }

        // 2. All operations that add new DVs should always turn bounds to wide.
        //    Operations that only update files with existing DVs may opt-out from this rule
        //    via `checkAddFileWithDeletionVectorStatsAreNotTightBounds`.
        //    See that field comment in DeltaOperation for more details.
        //    Note, the absence of the tightBounds column when DVs exist is also an illegal state.
        if (addFileMustHaveWideBounds &&
            // Extra inversion to also catch absent `tightBounds`.
            !a.tightBounds.contains(false)) {
          throw DeltaErrors.addFileWithDVsAndTightBoundsException()
        }
      case _ => // Not an AddFile, nothing to do.
    }
  }

  /**
   * Returns the [[DeltaScanGenerator]] for the given log, which will be used to generate
   * [[DeltaScan]]s. Every time this method is called on a log, the returned generator
   * generator will read a snapshot that is pinned on the first access for that log.
   *
   * Internally, if the given log is the same as the log associated with this
   * transaction, then it returns this transaction, otherwise it will return a snapshot of
   * given log
   */
  def getDeltaScanGenerator(index: TahoeLogFileIndex): DeltaScanGenerator = {
    if (index.deltaLog.isSameLogAs(deltaLog)) return this

    val compositeId = index.deltaLog.compositeId
    // Will be called only when the log is accessed the first time
    readSnapshots.computeIfAbsent(compositeId, _ => index.getSnapshot)
  }

  /** Returns a[[DeltaScan]] based on the given filters. */
  override def filesForScan(
    filters: Seq[Expression],
    keepNumRecords: Boolean = false
  ): DeltaScan = {
    val scan = snapshot.filesForScan(filters, keepNumRecords)
    trackReadPredicates(filters)
    trackFilesRead(scan.files)
    scan
  }

  /** Returns a[[DeltaScan]] based on the given partition filters, projections and limits. */
  override def filesForScan(
      limit: Long,
      partitionFilters: Seq[Expression]): DeltaScan = {
    partitionFilters.foreach { f =>
      assert(
        DeltaTableUtils.isPredicatePartitionColumnsOnly(f, metadata.partitionColumns, spark),
        s"Only filters on partition columns [${metadata.partitionColumns.mkString(", ")}]" +
          s" expected, found $f")
    }
    val scan = snapshot.filesForScan(limit, partitionFilters)
    trackReadPredicates(partitionFilters, partitionOnly = true)
    trackFilesRead(scan.files)
    scan
  }

  override def filesWithStatsForScan(partitionFilters: Seq[Expression]): DataFrame = {
    val metadata = snapshot.filesWithStatsForScan(partitionFilters)
    trackReadPredicates(partitionFilters, partitionOnly = true)
    trackFilesRead(filterFiles(partitionFilters))
    metadata
  }

  /** Returns files matching the given predicates. */
  def filterFiles(): Seq[AddFile] = filterFiles(Seq(Literal.TrueLiteral))

  /** Returns files matching the given predicates. */
  def filterFiles(filters: Seq[Expression], keepNumRecords: Boolean = false): Seq[AddFile] = {
    val scan = snapshot.filesForScan(filters, keepNumRecords)
    trackReadPredicates(filters)
    trackFilesRead(scan.files)
    scan.files
  }

  /**
   * Returns files within the partitions of the given [[AddFile]]s.
   */
  def filterFiles(newFiles: Seq[AddFile]): Seq[AddFile] = {
    import org.apache.spark.sql.functions.col
    val df = snapshot.allFiles.toDF()
    val parseToTypedLiterals =
      spark.conf.get(DeltaSQLConf.DELTA_DYNAMIC_PARTITION_OVERWRITE_PARSE_PARTITION_VALUES)
    val typeWideningFixEnabled =
      spark.conf.get(DeltaSQLConf.DELTA_DYNAMIC_PARTITION_OVERWRITE_TYPE_WIDENING_FIX_ENABLED)
    val timeZone = spark.sessionState.conf.sessionLocalTimeZone
    val existingFilesPartitionSchema = snapshot.metadata.physicalPartitionSchema
    val currentPartitionSchema = metadata.physicalPartitionSchema
    val (filteredFiles, filterPredicate) = try {
      // Always fail on error. We log and throw it again or fall back depending on the config.
      def normalizePartitionValues(
          partitionValues: Map[String, String]): Map[String, Literal] =
        Action.normalizePartitionValues(
          partitionValues,
          currentPartitionSchema,
          timeZone,
          parseToTypedLiterals,
          failOnParsingError = true)

      val newFilesNormalizedPartitionValues =
        newFiles.map(f => normalizePartitionValues(f.partitionValues)).toSet
      // Fall back to legacy matching if the physical partition keys differ.
      val matchesPartition: Map[String, String] => Boolean = if (typeWideningFixEnabled &&
          existingFilesPartitionSchema.names.toSet == currentPartitionSchema.names.toSet) {
        // Use the same schema as readers to determine the partition value after type widening.
        filePartValues =>
          newFilesNormalizedPartitionValues.contains(normalizePartitionValues(filePartValues))
      } else {
        filePartValues =>
          newFilesNormalizedPartitionValues.contains(Action.normalizePartitionValues(
            filePartValues,
            existingFilesPartitionSchema,
            timeZone,
            parseToTypedLiterals,
            failOnParsingError = true))
      }
      val pred = DeltaUDF.booleanFromMap(matchesPartition)(col("partitionValues"))
      val files = df.filter(pred)
          .withColumn("stats", DataSkippingReader.nullStringLiteral)
          .as[AddFile]
          .collect()
      (files, pred)
    } catch {
      case NonFatal(e) =>
        val opTypeSuffix = PartitionUtils.classifyPartitionValueParsingError(e)
        recordDeltaEvent(
          deltaLog,
          opType = "delta.dynamicPartitionOverwrite.partitionValueParsingError" + opTypeSuffix,
          data = getErrorData(e) ++ Map(
            "readSnapshotMetadata" -> snapshot.metadata,
            "txnMetadata" -> metadata,
            "commitInfo" -> commitInfo,
            "readSnapshotVersion" -> snapshot.version,
            "timeZone" -> timeZone
          )
        )
        if (spark.conf.get(DeltaSQLConf.DELTA_FAIL_ON_PARTITION_VALUE_PARSING_ERROR)) {
          e match {
            // UDF exceptions get wrapped in SparkException. Unwrap to throw the root cause.
            case se: SparkException => throw Option(se.getCause).getOrElse(se)
            case _ => throw e
          }
        }
        // Partition value parsing failed, fall back to raw string comparison.
        val rawPartitions = newFiles.map(_.partitionValues).toSet
        val pred = DeltaUDF.booleanFromMap(rawPartitions.contains)(col("partitionValues"))
        val files = df.filter(pred)
            .withColumn("stats", DataSkippingReader.nullStringLiteral)
            .as[AddFile]
            .collect()
        (files, pred)
    }

    try {
      val changes = currentPartitionSchema.fields.sortBy(_.name).flatMap { field =>
        existingFilesPartitionSchema.find(_.name == field.name)
          .filter(_.dataType != field.dataType)
          .map { oldField =>
            Map("fromType" -> oldField.dataType.sql, "toType" -> field.dataType.sql)
          }
      }.toSeq
      if (changes.nonEmpty) {
        // Tracks partition type changes, fix/parsing settings, and files selected for removal.
        // Cannot identify missed files or prove matching correctness.
        recordDeltaEvent(
          this,
          opType = "delta.dynamicPartitionOverwrite.partitionTypeWidening",
          data = Map(
            "partitionTypeWideningFixEnabled" -> typeWideningFixEnabled,
            "parsePartitionValues" -> parseToTypedLiterals,
            "hasFilesToRemove" -> filteredFiles.nonEmpty,
            "numIncomingFiles" -> newFiles.size,
            "changes" -> changes))
      }
    } catch {
      case NonFatal(_) => ()
    }

    trackReadPredicates(
      Seq(filterPredicate.expr), partitionOnly = true, shouldRewriteFilter = false)
    filteredFiles
  }

  /** Mark the entire table as tainted by this transaction. */
  def readWholeTable(): Unit = {
    trackReadPredicates(Seq.empty)
    readTheWholeTable = true
  }

  /** Mark the given files as read within this transaction. */
  def trackFilesRead(files: Seq[AddFile]): Unit = {
    readFiles.addAll(files.asJava)
  }

  /** Mark the predicates that have been queried by this transaction. */
  def trackReadPredicates(
      filters: Seq[Expression],
      partitionOnly: Boolean = false,
      shouldRewriteFilter: Boolean = true): Unit = {
    val (partitionFilters, dataFilters) = if (partitionOnly) {
      (filters, Seq.empty[Expression])
    } else {
      filters.partition { f =>
        DeltaTableUtils.isPredicatePartitionColumnsOnly(f, metadata.partitionColumns, spark)
      }
    }

    readPredicates.add(DeltaTableReadPredicate(
      partitionPredicates = partitionFilters,
      dataPredicates = dataFilters,
      shouldRewriteFilter = shouldRewriteFilter)
    )
  }

  /**
   * Returns the latest version that has committed for the idempotent transaction with given `id`.
   */
  def txnVersion(id: String): Long = {
    readTxn += id
    snapshot.transactions.getOrElse(id, -1L)
  }

  /**
   * Return the operation metrics for the operation if it is enabled
   */
  def getOperationMetrics(op: Operation): Option[Map[String, String]] = {
    if (spark.conf.get(DeltaSQLConf.DELTA_HISTORY_METRICS_ENABLED)) {
      Some(getMetricsForOperation(op))
    } else {
      None
    }
  }

  def reportAutoCompactStatsError(e: Throwable): Unit = {
    recordDeltaEvent(deltaLog, "delta.collectStats", data = Map("message" -> e.getMessage))
    logError(e.getMessage)
  }

  /**
   * Collects auto optimize stats from the given actions.
   * This method computes the stats as a side effect of iterating through the actions.
   * The computed stats are only available after the returned iterator is fully consumed.
   * `finalizeStats` must be called on the returned collector to finalize the stats.
   * @param actions An iterator of actions that are being committed in this transaction.
   * @return A tuple containing:
   *         1. An iterator of actions with the auto optimize stats computed as a side effect.
   *         2. An instance of [[AutoCompactPartitionStatsCollector]] that contains the
   *          computed stats.
   */
  private def collectAutoOptimizeStats(
      actions: Iterator[Action]): (Iterator[Action], AutoCompactPartitionStatsCollector) = {
    val collector = createAutoCompactStatsCollector()
    if (collector.isInstanceOf[DisabledAutoCompactPartitionStatsCollector]) {
      return (actions, collector)
    }
    val actionsIter = AutoCompactPartitionStats.instance(spark)
      .collectPartitionStats(collector, actions)
    (actionsIter, collector)
  }

  /**
   * Collects auto optimize stats from the given actions and finalizes the stats.
   * This method consumes the actions iterator to compute the stats and then finalizes them.
   * @param actions A sequence of actions that are being committed in this transaction.
   * @param tableId The ID of the table for which the stats are being collected.
   */
  def collectAutoOptimizeStatsAndFinalize(
      actions: Seq[Action],
      tableId: String): Unit = {
    val (actionsIter, acStatsCollector) =
      collectAutoOptimizeStats(actions.toIterator)
    // Consume the iterator to hydrate the stats collector.
    actionsIter.foreach(_ => ())
    acStatsCollector.finalizeStats(tableId)
  }

  /**
   * A subclass of AutoCompactPartitionStatsCollector that's to be used if the config to collect
   * auto compaction stats is turned off. This subclass intentionally does nothing.
   */
  class DisabledAutoCompactPartitionStatsCollector extends AutoCompactPartitionStatsCollector {
    override def collectPartitionStatsForAdd(file: AddFile): Unit = {}
    override def collectPartitionStatsForRemove(file: RemoveFile): Unit = {}
    override def finalizeStats(tableId: String): Unit = {}
  }

  def createAutoCompactStatsCollector(): AutoCompactPartitionStatsCollector = {
    try {
      if (spark.conf.get(DeltaSQLConf.DELTA_AUTO_COMPACT_RECORD_PARTITION_STATS_ENABLED)) {
        val minFileSize = spark.conf
              .get(DeltaSQLConf.DELTA_AUTO_COMPACT_MIN_FILE_SIZE)
              .getOrElse(Long.MaxValue)
        return AutoCompactPartitionStats.instance(spark)
          .createStatsCollector(minFileSize, reportAutoCompactStatsError)
      }
    } catch {
      case NonFatal(e) => reportAutoCompactStatsError(e)
    }

    // If config-disabled, or error caught, fall though and use a no-op stats collector.
    new DisabledAutoCompactPartitionStatsCollector
  }

  /**
   * Checks if the new schema contains any CDC columns (which is invalid) and throws the appropriate
   * error
   */
  protected def performCdcMetadataCheck(): Unit = {
    if (newMetadata.nonEmpty) {
      CDCReader.checkMetadataChange(
        spark,
        newMetadata = newMetadata.get,
        oldMetadata = snapshot.metadata)
    }
  }

  /**
   * Rejects incompatible feature combinations in the protocol and metadata being committed, and a
   * change of the AMT state by an operation that may not make it.
   */
  protected def performTableFeatureIncompatibilityCheck(op: DeltaOperations.Operation): Unit = {
    val tableName = catalogTable.map(_.qualifiedName).getOrElse(dataPath.toString)
    AMTUtils.assertFeatureCompatibility(
      spark, snapshot, protocol, metadata, isCreatingNewTable, tableName)
    // Only a commit that changes the metadata can change the AMT state.
    newMetadata.foreach(AMTUtils.checkPropertyChange(snapshot, _, protocol, op))
  }

  /**
   * Per-commit usage-log throttlers for the AddFile sanity checks. A single commit can contain
   * many invalid AddFiles; in logging-only mode that would emit one event per invalid action and
   * flood usage logs, so we cap each check to [[maxSanityCheckEventsToLog]] events per commit.
   * These are instance fields, so each [[OptimisticTransaction]] (i.e. each commit) gets a fresh
   * count.
   */
  private val maxSanityCheckEventsToLog = 2
  private val emptyFileCheckEventLogger = new ThrottledEventLogger(maxSanityCheckEventsToLog)
  private val nullPartitionCheckEventLogger = new ThrottledEventLogger(maxSanityCheckEventsToLog)

  /**
   * Validates that an AddFile does not reference a zero-byte parquet file.
   * Logs a delta event regardless of the flag; throws only when
   * [[DeltaSQLConf.DELTA_EMPTY_FILE_CHECK_THROW_ENABLED]] is set.
   */
  protected def validateAddFileNotEmpty(addFile: AddFile): Unit = {
    if (addFile.size == 0) {
      emptyFileCheckEventLogger.recordThrottledDeltaEvent(
        deltaLog,
        "delta.sanityCheck.emptyParquetFile",
        data = Map(
          "addFile" -> addFile.json,
          "stackTrace" -> Thread.currentThread().getStackTrace.take(20).mkString("\n")
        ))
      if (spark.conf.get(DeltaSQLConf.DELTA_EMPTY_FILE_CHECK_THROW_ENABLED)) {
        throw new IllegalStateException(
          s"AddFile ${addFile.path} references a zero-byte (empty) parquet file")
      }
    }
  }

  /**
   * Validates that partition columns that have NOT NULL
   * constraints are not null in the AddFile action.
   *
   * @param addFile The AddFile action to validate
   * @param notNullPartitionCols Partition columns with NOT NULL constraints
   */
  protected def validateAddFileForNullPartitions(
      addFile: AddFile,
      notNullPartitionCols: Set[String]): Unit = {
    notNullPartitionCols.foreach { col =>
      addFile.partitionValues.get(col) match {
        case None | Some(null) =>
          nullPartitionCheckEventLogger.recordThrottledDeltaEvent(
            deltaLog,
            "delta.constraints.nullPartitionViolation",
            data = Map(
              "addFile" -> addFile.json,
              "notNullPartitionCols" -> notNullPartitionCols.toSeq.mkString(","),
              "stackTrace" -> Thread.currentThread().getStackTrace.take(20).mkString("\n")
            ))
          if (spark.conf.get(DeltaSQLConf.DELTA_NULL_PARTITION_CHECK_THROW_ENABLED)) {
            throw new IllegalStateException(
              s"AddFile ${addFile.path} has null partition value for NOT NULL column '$col'")
          }
        case Some(_) => // Valid non-null partition value
      }
    }
  }

  /**
   * Returns the physical names of partition columns that have NOT NULL constraints.
   * Physical names are used because AddFile.partitionValues keys use physical column names
   * when column mapping is enabled.
   */
  protected def getNotNullPartitionCols(metadata: Metadata): Set[String] = {
    val notNullColumns = Invariants.getFromSchema(metadata.schema, spark)
      .collect { case Constraints.NotNull(cols) => cols.mkString(".") }
      .toSet
    metadata.partitionSchema
      .filter(f => notNullColumns.contains(f.name))
      .map(DeltaColumnMapping.getPhysicalName)
      .toSet
  }

  /**
   * Runs all AddFile sanity checks: empty-file detection and null-partition validation, and in
   * tests, that the file's tightness flags agree (see [[StatsTightness]]).
   */
  protected def validateAddFileInvariants(
      addFile: AddFile,
      notNullPartitionCols: Set[String]): Unit = {
    validateAddFileNotEmpty(addFile)
    validateAddFileForNullPartitions(addFile, notNullPartitionCols)
    if (Utils.isTesting) StatsTightness.checkTightnessFlags(addFile, protocol)
  }

  /**
   * Iterates over all actions and validates AddFile invariants.
   */
  protected def validateActionsAddFileInvariants(
      actions: Seq[Action],
      metadata: Metadata): Unit = {
    val notNullPartitionCols = getNotNullPartitionCols(metadata)
    actions.foreach {
      case a: AddFile => validateAddFileInvariants(a, notNullPartitionCols)
      case _ =>
    }
  }

  /**
   * Ensure that actions do not contain duplicates for the same path.
   * This check is performed using AMT-aware object identity mode.
   */
  protected def checkNoDuplicateActions(actions: Seq[Action]): Unit = {
    val useDVObjectIdentity =
      FileAction.useDeletionVectorObjectIdentity(metadata, protocol, spark)
    ConflictChecker.checkNoDuplicateActions(
      spark, actions.iterator, dataPath, useDVObjectIdentity)
      .foreach(_ => ())
  }

  /**
   * Checks if the passed-in actions have internal SetTransaction conflicts, will throw exceptions
   * in case of conflicts. This function will also remove duplicated [[SetTransaction]]s.
   */
  protected def checkForSetTransactionConflictAndDedup(actions: Seq[Action]): Seq[Action] = {
    val finalActions = new ArrayBuffer[Action]
    val txnIdToVersionMap = new mutable.HashMap[String, Long].empty
    for (action <- actions) {
      action match {
        case st: SetTransaction =>
          txnIdToVersionMap.get(st.appId).map { version =>
            if (version != st.version) {
              throw DeltaErrors.setTransactionVersionConflict(st.appId, version, st.version)
            }
          } getOrElse {
            txnIdToVersionMap += (st.appId -> st.version)
            finalActions += action
          }
        case _ => finalActions += action
      }
    }
    finalActions.toSeq
  }

  /**
   * We want to future-proof and explicitly block any occurrences of
   * - table has CDC enabled and there are FileActions to write, AND
   * - table has column mapping enabled and there is a column mapping related metadata action
   *
   * This is because the semantics for this combination of features and file changes is undefined.
   */
  private def performCdcColumnMappingCheck(
      actions: Seq[Action],
      op: DeltaOperations.Operation): Unit = {
    if (newMetadata.nonEmpty) {
      val _newMetadata = newMetadata.get
      val _currentMetadata = snapshot.metadata

      val cdcEnabled = CDCReader.isCDCEnabledOnTable(_newMetadata, spark)

      val columnMappingEnabled = _newMetadata.columnMappingMode != NoMapping

      val isColumnMappingUpgrade = DeltaColumnMapping.isColumnMappingUpgrade(
        oldMode = _currentMetadata.columnMappingMode,
        newMode = _newMetadata.columnMappingMode
      )

      val isBothColumnMappingEnabled =
        _newMetadata.columnMappingMode != NoMapping &&
          _currentMetadata.columnMappingMode != NoMapping

      def dropColumnOp: Boolean = DeltaColumnMapping.isDropColumnOperation(
        _newMetadata.schema, _currentMetadata.schema, isBothColumnMappingEnabled)

      def renameColumnOp: Boolean = DeltaColumnMapping.isRenameColumnOperation(
        _newMetadata.schema, _currentMetadata.schema, isBothColumnMappingEnabled)

      def columnMappingChange: Boolean = isColumnMappingUpgrade || dropColumnOp || renameColumnOp

      def existsFileActions: Boolean = actions.exists { _.isInstanceOf[FileAction] }

      if (cdcEnabled && columnMappingEnabled && columnMappingChange && existsFileActions) {
        throw DeltaErrors.blockColumnMappingAndCdcOperation(op)
      }
    }
  }

  /**
   * Validates that partition column changes are only performed by operations that explicitly
   * allow them. This check helps prevent accidental partition schema changes that could lead
   * to data inconsistencies.
   *
   * The validation can be configured via [[DeltaSQLConf.DELTA_PARTITION_COLUMN_CHANGE_CHECK]].
   *
   * @param op The operation being performed
   * @param newMetadata The new metadata (if any) being set in this transaction
   */
  private def validatePartitionColumnChanges(
      op: DeltaOperations.Operation,
      newMetadata: Option[Metadata]): Unit = {
    val checkMode = spark.sessionState.conf.getConf(
      DeltaSQLConf.DELTA_PARTITION_COLUMN_CHANGE_CHECK)

    if (checkMode != DeltaSQLConf.BooleanStringOrLogOnly.FALSE) {
      val isNewTable = snapshot.version == -1L

      // Validate that partition column changes are only performed by allowed operations.
      newMetadata.foreach { newMeta =>
        val oldCols = snapshot.metadata.partitionColumns
        val newCols = newMeta.partitionColumns
        val partitionColsChanged = oldCols != newCols
        val illegalColChange = !isNewTable && partitionColsChanged && !op.canChangePartitionColumns

        if (illegalColChange) {
          recordDeltaEvent(
            provider = deltaLog,
            opType = "delta.metadataCheck.illegalPartitionColumnChange",
            data = Map(
              "operation" -> op.name,
              "operationParameters" -> op.jsonEncodedValues,
              "oldPartitionColumns" -> oldCols,
              "newPartitionColumns" -> newCols
            )
          )
          if (checkMode == DeltaSQLConf.BooleanStringOrLogOnly.TRUE) {
            throw DeltaErrors.unsupportedPartitionColumnChange(
              operation = op.name,
              oldPartitionColumns = oldCols,
              newPartitionColumns = newCols
            )
          }
        }
      }
    }
  }

  /**
   * Modifies the state of the log by adding a new commit that is based on a read at
   * [[readVersion]]. In the case of a conflict with a concurrent writer this
   * method will throw an exception.
   *
   * Also skips creating the commit if the configured [[IsolationLevel]] doesn't need us to record
   * the commit from correctness perspective.
   *
   * Returns the new version the transaction committed or None if the commit was skipped.
   */
  def commitIfNeeded(
      actions: Seq[Action],
      op: DeltaOperations.Operation,
      tags: Map[String, String] = Map.empty): Option[Long] = {
    commitImpl(actions, op, canSkipEmptyCommits = true, tags = tags)
  }

  /**
   * Modifies the state of the log by adding a new commit that is based on a read at
   * [[readVersion]]. In the case of a conflict with a concurrent writer this
   * method will throw an exception.
   *
   * @param actions     Set of actions to commit
   * @param op          Details of operation that is performing this transactional commit
   */
  def commit(
      actions: Seq[Action],
      op: DeltaOperations.Operation): Long = {
    commitImpl(actions, op, canSkipEmptyCommits = false, tags = Map.empty).getOrElse {
      throw new SparkException(s"Unknown error while trying to commit for operation $op")
    }
  }

  /**
   * Modifies the state of the log by adding a new commit that is based on a read at
   * [[readVersion]]. In the case of a conflict with a concurrent writer this
   * method will throw an exception.
   *
   * @param actions     Set of actions to commit
   * @param op          Details of operation that is performing this transactional commit
   * @param tags        Extra tags to set to the CommitInfo action
   */
  def commit(
      actions: Seq[Action],
      op: DeltaOperations.Operation,
      tags: Map[String, String]): Long = {
    commitImpl(actions, op, canSkipEmptyCommits = false, tags = tags).getOrElse {
      throw new SparkException(s"Unknown error while trying to commit for operation $op")
    }
  }

  /**
   * This method goes through all no-redirect-rules inside redirect feature to determine
   * whether the current operation is valid to run on this table.
   */
  private def performNoRedirectRulesCheck(
      op: DeltaOperations.Operation,
      redirectConfig: TableRedirectConfiguration
  ): Unit = {
    // If this transaction commits to the redirect destination location, then there is no
    // need to validate the subsequent no-redirect rules.
    val configuration = newDeltaHadoopConf()
    val tableDataPath = dataPath.toUri.getPath
    val catalog = spark.sessionState.catalog
    val isRedirectDest = redirectConfig.spec.isRedirectDest(catalog, configuration, tableDataPath)
    if (isRedirectDest) return
    // Find all rules that match with the current application name.
    // If appName is not present, its no-redirect-rule are included.
    // If appName is present, includes its no-redirect-rule only when appName
    // matches with "spark.app.name".
    val rulesOfMatchedApps = redirectConfig.noRedirectRules.filter { rule =>
      rule.appName.forall(_.equalsIgnoreCase(spark.conf.get("spark.app.name")))
    }
    // Determine whether any rule is satisfied the given operation.
    val noRuleSatisfied = !rulesOfMatchedApps.exists(_.allowedOperations.contains(op.name))
    // If there is no rule satisfied, block the given operation.
    if (noRuleSatisfied) {
      throw DeltaErrors.noRedirectRulesViolated(op, redirectConfig.noRedirectRules)
    }
  }

  /**
   * This method determines whether `op` is valid when the table redirect feature is
   * set on current table.
   * 1. If redirect table feature is in progress state, no DML/DDL is allowed to execute.
   * 2. If user tries to access redirect source table, only the allowed operations listed
   *    inside no-redirect-rules are valid.
   */
  protected def performRedirectCheck(op: DeltaOperations.Operation): Unit = {
    // If redirect conflict check is not enable, skips all remaining validations.
    if (spark.conf.get(DeltaSQLConf.SKIP_REDIRECT_FEATURE)) return
    // If redirect feature is not set, then skips validation.
    if (!RedirectFeature.isFeatureSupported(snapshot)) return
    // If this transaction tried to unset redirect feature, then skips validation.
    if (RedirectFeature.isUpdateProperty(snapshot, op)) return
    // If this transaction tried to drop redirect feature, then skips validation.
    if (RedirectFeature.isDropFeature(op)) return
    // Get the redirect configuration from current snapshot.
    val redirectConfigOpt = RedirectFeature.getRedirectConfiguration(snapshot)
    redirectConfigOpt.foreach { redirectConfig =>
      // If the redirect state is in EnableRedirectInProgress or DropRedirectInProgress,
      // all DML and DDL operation should be aborted.
      if (redirectConfig.isInProgressState) {
        throw DeltaErrors.invalidCommitIntermediateRedirectState(redirectConfig.redirectState)
      }
      // Validates the no redirect rules on the transactions that access redirect source table.
      performNoRedirectRulesCheck(op, redirectConfig)
    }
  }

  /**
   * Records a delta event for a commit conflict exception, including the operation type
   * of the winning/conflicting transaction for observability purposes.
   */
  protected def recordConflictEvent(e: DeltaConcurrentModificationException): Unit = {
    // Extract the operation of the winning/conflicting transaction from the exception message.
    // This is for visibility/observability purpose to track which type of transaction
    // (e.g., OPTIMIZE/VACUUM) is causing the conflict.
    // Handle two message formats:
    // 1. New structured errors: "A concurrent <operation> added/modified/deleted data..."
    // 2. Old JSON format in conflicting commit: "operation":"<operation>"
    val newFormatPattern = """[Aa] concurrent (.+?) (?:added|modified|deleted)""".r
    val oldFormatPattern = """"operation"\s*:\s*"([^"]+)"""".r
    val winningTxnOperation = newFormatPattern
      .findFirstMatchIn(e.getMessage).map(_.group(1))
      .orElse(oldFormatPattern.findFirstMatchIn(e.getMessage).map(_.group(1)))
      .getOrElse("Unknown Operation")
    recordDeltaEvent(
      deltaLog,
      opType = "delta.commit.conflict." + e.conflictType,
      data = Map("winningTxnOperation" -> winningTxnOperation))
  }

  @throws(classOf[ConcurrentModificationException])
  protected def commitImpl(
      actions: Seq[Action],
      op: DeltaOperations.Operation,
      canSkipEmptyCommits: Boolean,
      tags: Map[String, String]): Option[Long] = recordDeltaOperation(deltaLog, "delta.commit") {
    commitStartNano = System.nanoTime()

    val version = try {
      // Check for satisfaction of no redirect rules
      performRedirectCheck(op)

      // Check for CDC metadata columns
      performCdcMetadataCheck()

      // Check for internal SetTransaction conflicts and dedup.
      val finalActions = checkForSetTransactionConflictAndDedup(actions ++ this.actions.toSeq)

      val identityOnlyMetadataUpdate = isIdentityOnlyMetadataUpdate()
      // Update schema for IDENTITY column writes if necessary. This has to be called before
      // `prepareInitialActions` because it might change metadata and `prepareInitialActions` is
      // responsible for converting updated metadata into a `Metadata` action.
      precommitUpdateSchemaWithIdentityHighWaterMarks()

      // Try to commit at the next version.
      var preparedActions =
        executionObserver.preparingCommit {
          prepareInitialActions(finalActions, op)
        }

      validateActionsAddFileInvariants(preparedActions, metadata)

      checkNoDuplicateActions(preparedActions)

      // Find the isolation level to use for this commit
      val isolationLevelToUse = getIsolationLevelToUse(preparedActions, op)

      // Check for duplicated [[MetadataAction]] with the same domain names and validate the table
      // feature is enabled if [[MetadataAction]] is submitted.
      val domainMetadata =
        DomainMetadataUtils.validateDomainMetadataSupportedAndNoDuplicate(finalActions, protocol)

      isBlindAppend = {
        val dependsOnFiles = !readPredicates.isEmpty || !readFiles.isEmpty
        val onlyAddFiles =
          preparedActions.collect { case f: FileAction => f }.forall(_.isInstanceOf[AddFile])
        onlyAddFiles && !dependsOnFiles
      }

      val readRowIdHighWatermark =
        RowId.extractHighWatermark(snapshot).getOrElse(RowId.MISSING_HIGH_WATER_MARK)

      val autoTags = mutable.HashMap.empty[String, String]
      if (identityOnlyMetadataUpdate) {
        autoTags += (DeltaSourceUtils.IDENTITY_COMMITINFO_TAG -> "true")
      }
      val allTags = tags ++ autoTags

      commitAttemptStartTimeMillis = clock.getTimeMillis()
      commitInfo = CommitInfo(
        time = commitAttemptStartTimeMillis,
        operation = op.name,
        inCommitTimestamp =
          generateInCommitTimestampForFirstCommitAttempt(commitAttemptStartTimeMillis),
        operationParameters = op.jsonEncodedValues,
        commandContext = Map.empty,
        readVersion = Some(readVersion).filter(_ >= 0),
        isolationLevel = Option(isolationLevelToUse.toString),
        isBlindAppend = Some(isBlindAppend),
        dataChange = CommitInfo.dataChangeForCommitInfo(
          preparedActions, metadata, protocol, spark),
        operationMetrics = getOperationMetrics(op),
        userMetadata = getUserMetadata(op),
        tags = if (allTags.nonEmpty) Some(allTags) else None,
        txnId = Some(txnId),
        // We initialize lastManifestCommit by carrying forward the previous one, until the drop
        // commit removes AMT. If this commit writes a new AMT checkpoint, the commitInfo will be
        // updated afterwards.
        lastManifestCommit = AMTUtils.carriedLastManifestCommit(snapshot, protocol))

      val firstAttemptVersion = getFirstAttemptVersion
      val metadataUpdatedWithCoordinatedCommitsInfo = updateMetadataWithCoordinatedCommitsConfs()
      val metadataUpdatedWithIctInfo = updateMetadataWithInCommitTimestamp(commitInfo)
      if (metadataUpdatedWithIctInfo || metadataUpdatedWithCoordinatedCommitsInfo) {
        preparedActions = preparedActions.map {
          case _: Metadata => metadata
          case other => other
        }
      }
      val preCommitLatestAMTCheckpointOpt = amtCheckpointProviderOpt.map(_.checkpointAction)
      val currentTransactionInfo = CurrentTransactionInfo(
        txnId = txnId,
        readPredicates = readPredicates.asScala.toVector,
        readFiles = readFiles.asScala.toSet,
        readWholeTable = readTheWholeTable,
        readAppIds = readTxn.toSet,
        metadata = metadata,
        protocol = protocol,
        actions = preparedActions,
        readSnapshot = snapshot,
        commitInfo = Some(commitInfo),
        readRowIdHighWatermark = readRowIdHighWatermark,
        catalogTable = catalogTable,
        domainMetadata = domainMetadata,
        op = op,
        preCommitLatestAMTCheckpointOpt = preCommitLatestAMTCheckpointOpt)

      // Register post-commit hooks if any
      lazy val hasFileActions = preparedActions.exists {
        case _: FileAction => true
        case _ => false
      }
      if (DeltaConfigs.SYMLINK_FORMAT_MANIFEST_ENABLED.fromMetaData(metadata) && hasFileActions) {
        registerPostCommitHook(GenerateSymlinkManifest)
      }

      if (preparedActions.isEmpty && canSkipEmptyCommits &&
          skipRecordingEmptyCommitAllowed(isolationLevelToUse)) {
        return None
      }

      // Try to commit at the next version.
      executionObserver.beginDoCommit()

      val (commitVersion, postCommitSnapshot, updatedCurrentTransactionInfo) =
        doCommitRetryIteratively(firstAttemptVersion, currentTransactionInfo, isolationLevelToUse)
      setCommitted(
        commitVersion,
        postCommitSnapshot,
        Some(updatedCurrentTransactionInfo))
      logInfo(log"Committed delta #${MDC(DeltaLogKeys.VERSION, commitVersion)} to " +
        log"${MDC(DeltaLogKeys.PATH, logPath)}")
      commitVersion
    } catch {
      case e: DeltaConcurrentModificationException =>
        recordConflictEvent(e)
        executionObserver.transactionAborted()
        throw e
      case NonFatal(e) =>
        recordDeltaEvent(
          deltaLog, "delta.commit.failure", data = Map("exception" -> Utils.exceptionString(e)))
        executionObserver.transactionAborted()
        throw e
    }

    runPostCommitHooks(committed.get)

    executionObserver.transactionCommitted()
    Some(version)
  }

  /**
   * This method makes the necessary changes to Metadata based on ICT: If ICT is getting enabled as
   * part of this commit, then it updates the Metadata with the ICT enablement information.
   *
   * @param commitInfo commitInfo for the commit
   * @return true if changes were made to Metadata else false.
   */
  protected def updateMetadataWithInCommitTimestamp(commitInfo: CommitInfo): Boolean = {
    val firstAttemptVersion = getFirstAttemptVersion
    val metadataWithIctInfo = commitInfo.inCommitTimestamp
      .flatMap { inCommitTimestamp =>
        InCommitTimestampUtils.getUpdatedMetadataWithICTEnablementInfo(
          spark = spark,
          inCommitTimestamp = inCommitTimestamp,
          currentMetadataWithVersion =
            InCommitTimestampUtils.MetadataWithVersion(firstAttemptVersion, metadata),
          priorMetadataWithVersion =
            InCommitTimestampUtils.MetadataWithVersion(snapshot.version, snapshot.metadata))
      }.getOrElse { return false }
    newMetadata = Some(metadataWithIctInfo)
    true
  }

  /**
   * This method makes the necessary changes to Metadata based on coordinated-commits: If the table
   * is being converted from file-system to coordinated commits, then it registers the table with
   * the commit-coordinator and updates the Metadata with the necessary configuration information
   * from the commit-coordinator.
   *
   * @return A boolean which represents whether we have updated the table Metadata with
   *         coordinated-commits information. If no changed were made, returns false.
   */
  protected def updateMetadataWithCoordinatedCommitsConfs(): Boolean = {
    validateCoordinatedCommitsConfInMetadata(newMetadata)
    val newCoordinatedCommitsTableConfOpt =
      registerTableForCoordinatedCommitsIfNeeded(metadata)
    val newCoordinatedCommitsTableConf = newCoordinatedCommitsTableConfOpt.getOrElse {
      return false
    }

    // FS to CC conversion
    val finalMetadata = metadata
    val coordinatedCommitsTableConfJson = JsonUtils.toJson(newCoordinatedCommitsTableConf)
    val extraKVConf =
      DeltaConfigs.COORDINATED_COMMITS_TABLE_CONF.key -> coordinatedCommitsTableConfJson
    newMetadata = Some(finalMetadata.copy(
      configuration = finalMetadata.configuration + extraKVConf))
    true
  }

  protected def validateCoordinatedCommitsConfInMetadata(newMetadataOpt: Option[Metadata]): Unit = {
    // Validate that the [[DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF]] is json parse-able.
    // Also do this validation if this table property has changed.
    newMetadataOpt
      .filter { newMetadata =>
        val newCoordinatedCommitsConf =
          newMetadata.configuration.get(DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.key)
        val oldCoordinatedCommitsConf =
          snapshot.metadata.configuration.get(DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.key)
        newCoordinatedCommitsConf != oldCoordinatedCommitsConf
      }.foreach(DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.fromMetaData)
  }


  /** Whether to skip recording the commit in DeltaLog */
  protected def skipRecordingEmptyCommitAllowed(isolationLevelToUse: IsolationLevel): Boolean = {
    if (!spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_SKIP_RECORDING_EMPTY_COMMITS)) {
      return false
    }
    // Recording of empty commits in deltalog can be skipped only for SnapshotIsolation and
    // Serializable mode.
    Seq(SnapshotIsolation, Serializable).contains(isolationLevelToUse)
  }

  /**
   * Create a large commit on the Delta log by directly writing an iterator of FileActions to the
   * LogStore. This function only commits the next possible version and will not check whether the
   * commit is retry-able. If the next version has already been committed, then this function
   * will fail.
   * This bypasses all optimistic concurrency checks. We assume that transaction conflicts should be
   * rare because this method is typically used to create new tables (e.g. CONVERT TO DELTA) or
   * apply some commands which rarely receive other transactions (e.g. CLONE/RESTORE).
   * In addition, the expectation is that the list of actions performed by the transaction
   * remains an iterator and is never materialized, given the nature of a large commit potentially
   * touching many files.
   * The `nonProtocolMetadataActions` parameter should only contain non-{protocol, metadata}
   * actions only. If the protocol of table needs to be updated, it should be passed in the
   * `newProtocolOpt` parameter.
   * Callers with same-path file pairs supply their precomputed metrics so the action iterator
   * can be consumed in one pass.
   */
  def commitLarge(
      spark: SparkSession,
      nonProtocolMetadataActions: Iterator[Action],
      newProtocolOpt: Option[Protocol],
      op: DeltaOperations.Operation,
      context: Map[String, String],
      metrics: Map[String, String],
      dataChange: Boolean,
      samePathPairMetrics: SamePathFileActionMetrics.SamePathPairMetrics =
        SamePathFileActionMetrics.empty
  ): (Long, Snapshot) = recordDeltaOperation(deltaLog, "delta.commit.large") {
    assert(committed.isEmpty, "Transaction already committed.")
    commitStartNano = System.nanoTime()
    val attemptVersion = getFirstAttemptVersion
    executionObserver.preparingCommit()

    // From this point onwards, newProtocolOpt should not be used.
    // `newProtocol` or `protocol` should be used instead.
    // The updateMetadataAndProtocolWithRequiredFeatures method will
    // directly update the global `newProtocol` if needed.
    newProtocol = newProtocolOpt
    // If a feature requires another feature to be enabled, we enable the required
    // feature in the metadata (if needed) and add it to the protocol.
    // e.g. Coordinated Commits requires ICT and VacuumProtocolCheck to be enabled.
    updateMetadataAndProtocolWithRequiredFeatures(newMetadata, newProtocol.toSeq)
    performTableFeatureIncompatibilityCheck(op)

    def recordCommitLargeFailure(ex: Throwable, op: DeltaOperations.Operation): Unit = {
      val coordinatedCommitsExceptionOpt = ex match {
        case e: CommitFailedException => Some(e)
        case _ => None
      }
      val data = Map(
        "exception" -> Utils.exceptionString(ex),
        "operation" -> op.name,
        "fromCoordinatedCommits" -> coordinatedCommitsExceptionOpt.isDefined,
        "fromCoordinatedCommitsConflict" ->
          coordinatedCommitsExceptionOpt.map(_.getConflict).getOrElse(""),
        "fromCoordinatedCommitsRetryable" ->
          coordinatedCommitsExceptionOpt.map(_.getRetryable).getOrElse(""))
      recordDeltaEvent(deltaLog, "delta.commitLarge.failure", data = data)
    }

    try {
      val tags = Map.empty[String, String]
      val commitTimestampMs = clock.getTimeMillis()
      val commitInfo = CommitInfo(
        commitTimestampMs,
        operation = op.name,
        generateInCommitTimestampForFirstCommitAttempt(commitTimestampMs),
        operationParameters = op.jsonEncodedValues,
        context,
        readVersion = Some(readVersion),
        isolationLevel = Some(Serializable.toString),
        isBlindAppend = Some(false),
        dataChange = CommitInfo.dataChangeForCommitInfo(dataChange, metadata, protocol, spark),
        operationMetrics = Some(metrics),
        userMetadata = getUserMetadata(op),
        tags = if (tags.nonEmpty) Some(tags) else None,
        txnId = Some(txnId),
        // `commitLarge` never emits an inline AMT checkpoint, so it only carries the read
        // snapshot's lastManifestCommitOpt forward, until the drop commit removes AMT.
        lastManifestCommit = AMTUtils.carriedLastManifestCommit(snapshot, protocol))

      val assertDeletionVectorWellFormed = getAssertDeletionVectorWellFormedFunc(spark, op)
      updateMetadataWithCoordinatedCommitsConfs()
      updateMetadataWithInCommitTimestamp(commitInfo)

      // Precompute NOT NULL partition columns for validation during action processing
      val notNullPartitionCols = getNotNullPartitionCols(metadata)
      // While the table is downgrading, every commit writes its file actions in Delta form.
      // RESTORE and CLONE copy files from another snapshot. In a snapshot that Delta built from a
      // tree, in-table DVs are `r`. See `AMTDowngrade.toNonAMTForm`.
      val isDowngrading = AMTUtils.amtState(metadata, protocol) == AMTUtils.Downgrading
      var allActions =
        Iterator(commitInfo, metadata) ++
          nonProtocolMetadataActions.map { action =>
            if (isDowngrading) AMTDowngrade.toNonAMTForm(action, deltaLog.dataPath) else action
          } ++
          newProtocol.toIterator
      allActions = allActions.map { action =>
        action match {
          case a: AddFile =>
            assertDeletionVectorWellFormed(a)
            validateAddFileInvariants(a, notNullPartitionCols)
          case p: Protocol =>
            recordProtocolChanges(
              "delta.protocol.change",
              fromProtocol = snapshot.protocol,
              toProtocol = p,
              isCreatingNewTable)
            DeltaTableV2.withEnrichedUnsupportedTableException(catalogTable) {
              validateProtocolWrite(p)
            }
          case _ =>
        }
        action
      }
      val (allActions2, acStatsCollector) = collectAutoOptimizeStats(allActions)
      allActions = allActions2

      // Validate protocol support, specifically writer features.
      DeltaTableV2.withEnrichedUnsupportedTableException(catalogTable) {
        validateProtocolWrite(snapshot.protocol)
      }

      allActions = RowId.assignFreshRowIds(spark, protocol, snapshot, allActions, op)
      allActions = DefaultRowCommitVersion.assignIfMissing(
        spark, protocol, snapshot, allActions, getFirstAttemptVersion)
      allActions = AMTSnapshotId.assignIfMissing(
        metadata, protocol, allActions, amtSnapshotId)
      val (allActions3, icebergTrackedInfo) = generateIcebergMetadataForCommitLarge(
        allActions, catalogTable, attemptVersion, commitInfo)
      // Capture the committed DomainMetadata (e.g. clustering columns) for ALL tables so a
      // catalog-managed commit coordinator (e.g. Unity Catalog) is informed of it, mirroring the
      // regular doCommit() path. The buffer fills as the commit file is streamed out and is read by
      // the coordinator afterwards for the metadata update -- the same streaming collector pattern
      // used by collectAutoOptimizeStats above.
      val capturedDomainMetadata = mutable.ArrayBuffer.empty[AbstractDomainMetadata]
      allActions = allActions3.map {
        case dm: DomainMetadata =>
          capturedDomainMetadata += dm
          dm
        case other => other
      }
      val catalogTrackedInfo = new CatalogTrackedInfo(
        icebergTrackedInfo.deltaUniformIceberg(), capturedDomainMetadata.asJava)

      val commitStatsComputer = new CommitStatsComputer(samePathPairMetrics)
      allActions = commitStatsComputer.addToCommitStats(allActions)
      allActions = ConflictChecker.trackDataChange(
        spark, allActions, deltaLog, op, callerContext = "commitLarge")
      executionObserver.beginDoCommit()
      if (readVersion < 0) {
        deltaLog.createLogDirectoriesIfNotExists()
      }
      val fsWriteStartNano = System.nanoTime()
      val jsonActions = allActions.map(_.json)
      var commitSizeBytes = 0L
      jsonActions.map { action =>
          commitSizeBytes += action.size
      }
      val effectiveTableCommitCoordinatorClient =
        readSnapshotTableCommitCoordinatorClientOpt.getOrElse {
          TableCommitCoordinatorClient(
            commitCoordinatorClient = new FileSystemBasedCommitCoordinatorClient(deltaLog),
            deltaLog = deltaLog,
            coordinatedCommitsTableConf = snapshot.metadata.coordinatedCommitsTableConf
          )
        }
      val updatedActions = new UpdatedActions(
        commitInfo, metadata, protocol, snapshot.metadata, snapshot.protocol)
      val commitResponse = TransactionExecutionObserver.withObserver(executionObserver) {
        effectiveTableCommitCoordinatorClient.commit(
          attemptVersion,
          jsonActions,
          updatedActions,
          catalogTable.map(_.identifier),
          catalogTrackedInfo
        )
      }
      // TODO(coordinated-commits): Use the right timestamp method on top of CommitInfo once ICT is
      //  merged.
      partitionsAddedToOpt = Some(commitStatsComputer.getPartitionsAddedByTransaction)
      // If the metadata didn't change, `newMetadata` is empty, and we can re-use the old id.
      acStatsCollector.finalizeStats(newMetadata.map(_.id).getOrElse(snapshot.metadata.id))
      spark.sessionState.conf.setConf(
        DeltaSQLConf.DELTA_LAST_COMMIT_VERSION_IN_SESSION,
        Some(attemptVersion))
      commitEndNano = System.nanoTime()
      executionObserver.beginPostCommit()
      // NOTE: commitLarge cannot run postCommitHooks (such as the CheckpointHook).
      // Instead, manually run any necessary actions in updateAndCheckpoint.
      val postCommitSnapshot = updateAndCheckpoint(
        spark,
        deltaLog,
        commitStatsComputer.getNumActions,
        attemptVersion,
        commitResponse.getCommit,
        txnId)
      setCommitted(
        attemptVersion,
        postCommitSnapshot,
        committedTransactionInfoOpt = None)
      val postCommitReconstructionTime = System.nanoTime()
      commitStatsComputer.finalizeAndEmitCommitStats(
        spark,
        attemptVersion,
        snapshot.version,
        commitDurationMs = NANOSECONDS.toMillis(commitEndNano - commitStartNano),
        fsWriteDurationMs = NANOSECONDS.toMillis(commitEndNano - fsWriteStartNano),
        txnExecutionTimeMs = NANOSECONDS.toMillis(commitEndNano - txnStartTimeNs),
        stateReconstructionDurationMs =
            NANOSECONDS.toMillis(postCommitReconstructionTime - commitEndNano),
        postCommitSnapshot,
        // We manually triggered a checkpoint in `updateAndCheckpoint` above.
        computedNeedsCheckpoint = true,
        isolationLevel = Serializable,
        // commitLarge always triggers state reconstruction, so it is safe to
        // access postCommitSnapshot.fileSizeHistogram here as opposed to the other
        // commit code path.
        fileSizeHistogramOpt = postCommitSnapshot.fileSizeHistogram,
        commitInfoOpt = Some(commitInfo),
        commitSizeBytes = commitSizeBytes
      )

      executionObserver.transactionCommitted()
      (attemptVersion, postCommitSnapshot)
    } catch {
      case e: Throwable =>
        e match {
          case CommitConflictFailure(e) =>
            recordCommitLargeFailure(e, op)
            // Actions of a commit which went in before ours.
            // Requires updating deltaLog to retrieve these actions, as another writer may have used
            // CommitCoordinatorClient for writing.
            val fileProvider = DeltaCommitFileProvider(
              deltaLog.update(catalogTableOpt = catalogTable))
            val logs = deltaLog.store.readAsIterator(
              fileProvider.deltaFile(attemptVersion),
              newDeltaHadoopConf())
            try {
              val winningCommitActions = logs.map(Action.fromJson)
              val commitInfo = winningCommitActions.collectFirst { case a: CommitInfo => a }
                .map(ci => ci.copy(version = Some(attemptVersion)))
              throw DeltaErrors.concurrentWriteException(commitInfo)
            } finally {
              logs.close()
              executionObserver.transactionAborted()
            }
          case NonFatal(_) =>
            recordCommitLargeFailure(e, op)
            executionObserver.transactionAborted()
            throw e
          case _ =>
            throw e
        }
    }
  }

  /**
   * If the table has UniForm Iceberg enabled,
   * generate Iceberg metadata atomically before Delta commits.
   * Unfortunately this requires materializing the streaming action iterator
   * as Iceberg keeps track of actions to append inside memory.
   * Thus, a validation on number of actions to convert exists for reminding users.
   */
  def generateIcebergMetadataForCommitLarge(
      allActions: Iterator[Action],
      catalogTable: Option[CatalogTable],
      attemptVersion: Long,
      commitInfo: CommitInfo): (Iterator[Action], CatalogTrackedInfo) = {
    val (allActionsCopy, catalogTrackedInfo) = catalogTable match {
      case Some(table) if UniversalFormat.icebergEnabled(metadata) =>
        val maxActions = spark.conf.get(
          DeltaSQLConf.DELTA_UNIFORM_ICEBERG_MAX_ACTIONS_TO_CONVERT_FOR_COMMIT_LARGE
        )
        val bufferedActions = allActions.zipWithIndex.map { case (action, idx) =>
          if (idx >= maxActions) {
            throw new IllegalStateException(
              s"There are more than $maxActions actions in this commitLarge. " +
                "Please use a writer with large memory and increase threshold" +
                "in DeltaSQLConf.DELTA_UNIFORM_ICEBERG_MAX_ACTIONS_TO_CONVERT_FOR_COMMIT_LARGE" +
                "to retry.")
          }
          action
        }.toSeq
        val txnInfo = CurrentTransactionInfo.forIcebergConversion(
          metadata = metadata,
          protocol = protocol,
          readSnapshot = snapshot,
          actions = bufferedActions,
          commitInfo = Some(commitInfo)
        )
        val (updatedTxnInfo, _) = generateIcebergAndUpdateCurrentTransactionInfo(
          spark, this, attemptVersion, txnInfo
          , table
        )
        (bufferedActions.iterator: Iterator[Action],
          new CatalogTrackedInfo(updatedTxnInfo.convertedIcebergMetadata.toJava)
        )
      case _ =>
        (allActions, CatalogTrackedInfo.EMPTY)
    }
    (allActionsCopy, catalogTrackedInfo)
  }

  /**
   * Splits a transaction into smaller child transactions that operate on disjoint sets of the files
   * read by the parent transaction. This function is typically used when you want to break a large
   * operation into one that can be committed separately / incrementally.
   *
   * @param readFilesSubset The subset of files read by the current transaction that will be handled
   *                        by the new transaction.
   */
  def split(readFilesSubset: Seq[AddFile]): OptimisticTransaction = {
    assert(newMetadata.isEmpty)
    assert(OptimisticTransaction.getActive().isEmpty,
      "Splitting a transaction is not supported when there is an active transaction.")

    val t = new OptimisticTransaction(deltaLog, catalogTable, snapshot)
    t.executionObserver = executionObserver.createChild()
    t.readPredicates.addAll(readPredicates)
    t.readFiles.addAll(readFilesSubset.asJava)
    t.readTxn ++= readTxn
    t
  }

  /**
   * This method registers the table with the commit-coordinator via the [[CommitCoordinatorClient]]
   * if the table is transitioning from file-system based table to coordinated-commits table.
   * @param finalMetadata the effective [[Metadata]] of the table. Note that this refers to the
   *                      new metadata if this commit is updating the table Metadata.
   * @return The new coordinated-commits table metadata if the table is transitioning from
   *         file-system based table to coordinated-commits table. Otherwise, None.
   *         This metadata should be added to the [[Metadata.configuration]] before doing the
   *         commit.
   */
  protected def registerTableForCoordinatedCommitsIfNeeded(
      finalMetadata: Metadata): Option[Map[String, String]] = {
    val (oldOwnerName, oldOwnerConf) =
      CoordinatedCommitsUtils.getCoordinatedCommitsConfs(snapshot.metadata)
    var newCoordinatedCommitsTableConf: Option[Map[String, String]] = None
    if (finalMetadata.configuration != snapshot.metadata.configuration || snapshot.version == -1L) {
      val newCommitCoordinatorClientOpt = CoordinatedCommitsUtils.getCommitCoordinatorClient(
        spark, deltaLog, finalMetadata, failIfImplUnavailable = true)
      (newCommitCoordinatorClientOpt, readSnapshotTableCommitCoordinatorClientOpt) match {
        case (Some(newCommitCoordinatorClient), None) =>
          // FS -> CC conversion
          val (commitCoordinatorName, commitCoordinatorConf) =
            CoordinatedCommitsUtils.getCoordinatedCommitsConfs(finalMetadata)
          logInfo(log"Table ${MDC(DeltaLogKeys.PATH, logPath)} transitioning from " +
            log"file-system based table to coordinated-commits table: " +
            log"[commit-coordinator: ${MDC(DeltaLogKeys.COORDINATOR_NAME, commitCoordinatorName)}" +
            log", conf: ${MDC(DeltaLogKeys.COORDINATOR_CONF, commitCoordinatorConf)}]")
          val tableIdentifierOpt =
            CoordinatedCommitsUtils.toCCTableIdentifier(catalogTable.map(_.identifier))
          newCoordinatedCommitsTableConf = Some(newCommitCoordinatorClient.registerTable(
            logPath,
            tableIdentifierOpt,
            readVersion,
            finalMetadata,
            protocol).asScala.toMap)
        case (None, Some(readCommitCoordinatorClient)) =>
          // CC -> FS conversion
          val (newOwnerName, newOwnerConf) =
            CoordinatedCommitsUtils.getCoordinatedCommitsConfs(snapshot.metadata)
          logInfo(log"Table ${MDC(DeltaLogKeys.PATH, logPath)} transitioning from " +
            log"coordinated-commits table to file-system table: " +
            log"[commit-coordinator: ${MDC(DeltaLogKeys.COORDINATOR_NAME, newOwnerName)}, " +
            log"conf: ${MDC(DeltaLogKeys.COORDINATOR_CONF, newOwnerConf)}]")
        case (Some(newCommitCoordinatorClient), Some(readCommitCoordinatorClient))
            if !readCommitCoordinatorClient.semanticsEquals(newCommitCoordinatorClient) =>
          // CC1 -> CC2 conversion is not allowed.
          // In order to transfer the table from one commit-coordinator to another, transfer the
          // table from current commit-coordinator to filesystem first and then filesystem to the
          // commit-coordinator.
          val (newOwnerName, newOwnerConf) =
            CoordinatedCommitsUtils.getCoordinatedCommitsConfs(finalMetadata)
          val message = s"Transition of table ${logPath} from one commit-coordinator to" +
            s" another commit-coordinator is not allowed: [old commit-coordinator: $oldOwnerName," +
            s" new commit-coordinator: $newOwnerName, old commit-coordinator conf: $oldOwnerConf," +
            s" new commit-coordinator conf: $newOwnerConf]."
          throw new IllegalStateException(message)
        case _ =>
          // no owner change
          ()
      }
    }
    newCoordinatedCommitsTableConf
  }

  /** Update the table now that the commit has been made, and write a checkpoint. */
  protected def updateAndCheckpoint(
      spark: SparkSession,
      deltaLog: DeltaLog,
      commitSize: Int,
      attemptVersion: Long,
      commit: Commit,
      txnId: String): Snapshot = {

    val currentSnapshot = deltaLog.updateAfterCommit(
      attemptVersion,
      Some(commit),
      newChecksumOpt = None,
      preCommitLogSegment = preCommitLogSegment,
      catalogTable,
      // Since commitLarge neither retries nor writes an inline AMT, the read snapshot's provider
      // remains authoritative through the successfully committed version.
      amtCheckpointProviderForPostCommitSnapshot = amtCheckpointProviderOpt)
    if (currentSnapshot.version != attemptVersion) {
      throw DeltaErrors.invalidCommittedVersion(attemptVersion, currentSnapshot.version)
    }

    logInfo(log"Committed delta #${MDC(DeltaLogKeys.VERSION, attemptVersion)} to " +
      log"${MDC(DeltaLogKeys.PATH, logPath)}. Wrote " +
      log"${MDC(DeltaLogKeys.NUM_ACTIONS, commitSize.toLong)} actions.")

    deltaLog.checkpoint(currentSnapshot, catalogTable)
    currentSnapshot
  }

  /**
   * A metadata update can enable a feature that requires a protocol upgrade.
   * Furthermore, a feature can have dependencies on other features. This method
   * enables the dependent features in the metadata.
   * It then updates the protocol with the features enabled by the metadata.
   * The global `newMetadata` and `newProtocol` are updated with the new
   * metadata and protocol if needed.
   * @param metadataOpt The new metadata that is being set.
   * @param protocols The new protocols that are being set.
   */
  protected def updateMetadataAndProtocolWithRequiredFeatures(
      metadataOpt: Option[Metadata], protocols: Seq[Protocol]): Unit = {
    metadataOpt.foreach { m =>
      assertMetadata(m)
      val metadataWithRequiredFeatureEnablementFlags =
        getMetadataWithDependentFeaturesEnabled(m, protocols)
      setNewProtocolWithFeaturesEnabledByMetadata(metadataWithRequiredFeatureEnablementFlags)

      // Also update `newMetadata` so that the behaviour later is consistent irrespective of whether
      // metadata was set via `updateMetadata` or `actions`.
      newMetadata = Some(metadataWithRequiredFeatureEnablementFlags)
    }
  }

  /**
   * Prepare for a commit by doing all necessary pre-commit checks and modifications to the actions.
   * @return The finalized set of actions.
   */
  protected def prepareInitialActions(
      actions: Seq[Action],
      op: DeltaOperations.Operation): Seq[Action] = {

    assert(committed.isEmpty, "Transaction already committed.")

    val (metadatasAndProtocols, otherActions) = actions
      .partition(a => a.isInstanceOf[Metadata] || a.isInstanceOf[Protocol])

    // New metadata can come either from `newMetadata` or from the `actions` there.
    val metadataChanges =
      newMetadata.toSeq ++ metadatasAndProtocols.collect { case m: Metadata => m }
    if (metadataChanges.length > 1) {
      recordDeltaEvent(deltaLog, "delta.metadataCheck.multipleMetadataActions", data = Map(
        "metadataChanges" -> metadataChanges
      ))
      assert(
        metadataChanges.length <= 1, "Cannot change the metadata more than once in a transaction.")
    }
    // There be at most one metadata entry at this point.
    // Update the global `newMetadata` and `newProtocol` with any extra metadata and protocol
    // changes needed for pre-requisite features.
    val protocolActions = metadatasAndProtocols.collect { case p: Protocol => p }
    val protocolChangesBeforeUpdate = newProtocol.toSeq ++ protocolActions
    updateMetadataAndProtocolWithRequiredFeatures(
      metadataChanges.headOption, protocolChangesBeforeUpdate)

    // A protocol change can be *explicit*, i.e. specified as a Protocol action as part of the
    // commit actions, or *implicit*. Implicit protocol changes are mostly caused by setting
    // new table properties that enable features that require a protocol upgrade. These implicit
    // changes are usually captured in newProtocol. In case there is more than one protocol action,
    // it is likely that it is due to a mix of explicit and implicit changes.
    val protocolChanges = newProtocol.toSeq ++ protocolActions
    if (protocolChanges.length > 1) {
      recordDeltaEvent(deltaLog, "delta.protocolCheck.multipleProtocolActions", data = Map(
        "protocolChanges" -> protocolChanges
      ))
      assert(protocolChanges.length <= 1, "Cannot change the protocol more than once in a " +
        "transaction. More than one protocol change in a transaction is likely due to an " +
        "explicitly specified Protocol action and an implicit protocol upgrade triggered by " +
        "a table property.")
    }
    // Update newProtocol so that the behaviour later is consistent irrespective of whether
    // the protocol was set via update/verifyMetadata or actions.
    // NOTE: There is at most one protocol change at this point.
    protocolChanges.foreach { p =>
      newProtocol = Some(p)
      recordProtocolChanges(
        "delta.protocol.change",
        snapshot.protocol,
        p,
        isCreatingNewTable,
        operationNameOpt = Some(op.name))
      DeltaTableV2.withEnrichedUnsupportedTableException(catalogTable) {
        validateProtocolWrite(p)
      }
    }

    // Now, we know that there is at most 1 Metadata change (stored in newMetadata) and at most 1
    // Protocol change (stored in newProtocol)

    val (protocolUpdate1, metadataUpdate1) =
      UniversalFormat.enforceInvariantsAndDependencies(
        spark,
        catalogTable,
        // Note: if this txn has no protocol or metadata updates, then `prev` will equal `newest`.
        snapshot,
        newestProtocol = protocol, // Note: this will try to use `newProtocol`
        newestMetadata = metadata, // Note: this will try to use `newMetadata`
        Some(op),
        otherActions
      )
    newProtocol = protocolUpdate1.orElse(newProtocol)
    newMetadata = metadataUpdate1.orElse(newMetadata)
    performTableFeatureIncompatibilityCheck(op)

    var finalActions = newMetadata.toSeq ++ newProtocol.toSeq ++ otherActions

    DeltaGeoSpatial.validateCommitActions(spark, protocol, finalActions)

    // Block future cases of CDF + Column Mapping changes + file changes
    // This check requires having called
    // DeltaColumnMapping.checkColumnIdAndPhysicalNameAssignments which is done in the
    // `assertMetadata` call above.
    performCdcColumnMappingCheck(finalActions, op)

    // Ensure Commit Directory exists when coordinated commits is enabled on an existing table.
    lazy val isFsToCcConversion = snapshot.metadata.coordinatedCommitsCoordinatorName.isEmpty &&
      newMetadata.flatMap(_.coordinatedCommitsCoordinatorName).nonEmpty
    val shouldCreateLogDirs = snapshot.version == -1 || isFsToCcConversion
    if (shouldCreateLogDirs) {
      deltaLog.createLogDirectoriesIfNotExists()
    }

    if (snapshot.version == -1) {
      // If this is the first commit and no protocol is specified, initialize the protocol version.
      if (!finalActions.exists(_.isInstanceOf[Protocol])) {
        finalActions = protocol +: finalActions
      }
      // If this is the first commit and no metadata is specified, throw an exception
      if (!finalActions.exists(_.isInstanceOf[Metadata])) {
        recordDeltaEvent(
          deltaLog,
          opType = "delta.metadataCheck.noMetadataInInitialCommit",
          data =
            Map("stacktrace" -> Thread.currentThread.getStackTrace.toSeq.take(20).mkString("\n\t"))
        )
        if (spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_COMMIT_VALIDATION_ENABLED)) {
          throw DeltaErrors.metadataAbsentException()
        }
        logWarning(
          log"Detected no metadata in initial commit but commit validation was turned off.")
      }
    }

    // Validate that partition column changes are only performed by allowed operations.
    validatePartitionColumnChanges(op, newMetadata)

    val partitionColumns = metadata.physicalPartitionSchema.fieldNames.toSet
    finalActions = finalActions.map {
      case newVersion: Protocol =>
        require(newVersion.minReaderVersion > 0, "The reader version needs to be greater than 0")
        require(newVersion.minWriterVersion > 0, "The writer version needs to be greater than 0")
        if (!canAssignAnyNewProtocol) {
          val currentVersion = snapshot.protocol
          if (!currentVersion.canTransitionTo(newVersion, op)) {
            throw new ProtocolDowngradeException(currentVersion, newVersion)
          }
        }
        newVersion

      case a: AddFile if partitionColumns != a.partitionValues.keySet =>
        // If the partitioning in metadata does not match the partitioning in the AddFile
        recordDeltaEvent(deltaLog, "delta.metadataCheck.partitionMismatch", data = Map(
          "tablePartitionColumns" -> metadata.partitionColumns,
          "filePartitionValues" -> a.partitionValues
        ))
        if (spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_COMMIT_VALIDATION_ENABLED)) {
          throw DeltaErrors.addFilePartitioningMismatchException(
            a.partitionValues.keySet.toSeq, partitionColumns.toSeq)
        }
        logWarning(
          log"""
             |Detected mismatch in partition values between AddFile and table metadata but
             |commit validation was turned off.
             |To turn it back on set
             |${MDC(DeltaLogKeys.CONFIG_KEY, DeltaSQLConf.DELTA_COMMIT_VALIDATION_ENABLED.key)}
             |to "true"
          """.stripMargin)
        a
      case other => other
    }

    DeltaTableV2.withEnrichedUnsupportedTableException(catalogTable) {
      newProtocol.foreach(validateProtocolWrite)
      validateProtocolWrite(snapshot.protocol)
    }

    finalActions = RowId.assignFreshRowIds(
      spark, protocol, snapshot, finalActions.toIterator, op).toList
    finalActions = DefaultRowCommitVersion.assignIfMissing(
      spark, protocol, snapshot, finalActions.toIterator, getFirstAttemptVersion).toList

    // We make sure that this isn't an appendOnly table as we check if we need to delete
    // files.
    val removes = actions.collect { case r: RemoveFile => r }
    if (removes.exists(_.dataChange)) DeltaLog.assertRemovable(snapshot)

    val assertDeletionVectorWellFormed = getAssertDeletionVectorWellFormedFunc(spark, op)
    actions.foreach(assertDeletionVectorWellFormed)

    // Make sure shredded writes are only performed if the shredding table property was set
    assertShreddingStateConsistent()

    // Make sure this operation does not include default column values if the corresponding table
    // feature is not enabled.
    if (!protocol.isFeatureSupported(AllowColumnDefaultsTableFeature)) {
      checkNoColumnDefaults(op)
    } else {
      checkColumnDefaults(op)
    }

    verifyAmtBackReferences(finalActions, amtCheckpointProviderOpt)
    finalActions
  }

  /**
   * Test-only invariant check for AMT back references, run on every commit to an AMT-backed table.
   */
  private def verifyAmtBackReferences(
      finalActions: Seq[Action],
      amtProviderOpt: => Option[AMTCheckpointProvider]): Unit = {
    if (!DeltaUtils.isTesting) return
    amtProviderOpt match {
      case Some(amt) =>
        amt.verifyCommitBackReferences(spark, deltaLog, catalogTable, finalActions)
      case None =>
        // Not an AMT-backed table: no file action may carry a back reference.
        finalActions.foreach {
          case a: AddFile if a.backReference.isDefined =>
            throw new IllegalStateException(
              s"AddFile '${a.path}' carries a back reference ${a.backReference} on a " +
              "non-AMT table, which must not happen.")
          case r: RemoveFile if r.backReference.isDefined =>
            throw new IllegalStateException(
              s"RemoveFile '${r.path}' carries a back reference ${r.backReference} on a " +
              "non-AMT table, which must not happen.")
          case _ => // File action without a back reference, or a non-file action: nothing to check.
        }
    }
  }

  /**
   * Test-only invariant check that an inline manifest commit's tree reconstructs the commit's own
   * AddFiles and RemoveFiles, compared by (path, dv, add or remove). `AddCDCFile`s are not recorded
   * in the tree, so they are left out of the comparison.
   */
  private[delta] def verifyAmtCommitReconstruction(
      actionsToCommit: Seq[Action],
      attemptVersion: Long,
      amtWriteResultOpt: Option[AMTWriteResult]): Unit = {
    if (!DeltaUtils.isTesting) return
    // Only an incremental AMT that describes this commit records the commit's changes:
    //  - A deferred tree describes the previous table version.
    //  - A full rewrite marks every live entry EXISTING and has no tombstones or changed positions.
    //  - A non-AMT doesn't perform such check at all.
    val result = amtWriteResultOpt match {
      case Some(result) if result.checkpoint.contentRoot.version == attemptVersion &&
          result.checkpoint.contentRoot.isIncremental.contains(true) => result
      case _ => return
    }
    val committedFileActions: Seq[FileAction] = actionsToCommit.collect {
      case a: AddFile => a
      case r: RemoveFile => r
    }
    // Look for commit level dataChange.
    val dataChange =
      actionsToCommit.collectFirst { case commitInfo: CommitInfo => commitInfo }
        .flatMap(_.dataChange) match {
        case Some(dataChange) => dataChange
        case None =>
          deltaAssert(
            check = false,
            name = AMTUsageLogs.ALERT_COMMIT_MISSING_DATA_CHANGE,
            msg = s"Manifest commit $attemptVersion has no dataChange in its CommitInfo.",
            deltaLog = deltaLog)
          return
      }
    // A metadata-only re-add (a dataChange=false commit without removes, e.g. a stats backfill)
    // re-commits already-live files, which stay EXISTING in the tree, so the tree cannot
    // reconstruct it.
    if (!dataChange && !committedFileActions.exists(_.isInstanceOf[RemoveFile])) return

    val tableRoot = deltaLog.dataPath
    val committedKeys =
      committedFileActions.map(AMTCheckpointProvider.FileActionKey(_, tableRoot)).toSet
    val provider = AMTCheckpointProvider(
      manifestCommitVersion = attemptVersion,
      checkpointAction = result.checkpoint,
      leaves = result.leaves,
      tableRoot = tableRoot)
    // Only file identities are compared, so neither the deletion timestamp stamped on the
    // reconstructed RemoveFiles nor the order of the actions matters.
    val treeKeys =
        provider.reconstructFileActions(
          spark, deltaLog, dataChange, commitTimestamp = 0L, ordered = false)
        .map(AMTCheckpointProvider.FileActionKey(_, tableRoot)).toSet
    if (treeKeys != committedKeys) {
      val onlyInTree = treeKeys -- committedKeys
      val onlyInCommit = committedKeys -- treeKeys
      // Bound the number of files named in the message.
      val maxFilesToReport = 10
      deltaAssert(
        check = false,
        name = AMTUsageLogs.ALERT_COMMIT_RECONSTRUCTION_MISMATCH,
        msg = s"The AMT of manifest commit $attemptVersion reconstructs file actions that " +
          s"disagree with the committed ones. Only in the tree (${onlyInTree.size}): " +
          s"${onlyInTree.take(maxFilesToReport)}. Only in the commit (${onlyInCommit.size}): " +
          s"${onlyInCommit.take(maxFilesToReport)}.",
        deltaLog = deltaLog,
        data = Map(
          "manifestCommitVersion" -> attemptVersion,
          "numOnlyInTree" -> onlyInTree.size,
          "numOnlyInCommit" -> onlyInCommit.size))
    }
  }

  // Returns the isolation level to use for committing the transaction
  protected def getIsolationLevelToUse(
      preparedActions: Seq[Action], op: DeltaOperations.Operation): IsolationLevel = {
    val isolationLevelToUse =
      if (canDowngradeToSnapshotIsolation(preparedActions, op.changesData)) {
        SnapshotIsolation
      } else {
        getDefaultIsolationLevel()
      }
    isolationLevelToUse
  }

  /** Log protocol change events. */
  private def recordProtocolChanges(
      opType: String,
      fromProtocol: Protocol,
      toProtocol: Protocol,
      isCreatingNewTable: Boolean,
      operationNameOpt: Option[String] = None): Unit = {
    val payload: Map[String, Any] = if (isCreatingNewTable) {
      Map("toProtocol" -> toProtocol.fieldsForLogging,
        "operationName" -> "CREATE TABLE")
    } else {
      Map(
        "fromProtocol" -> fromProtocol.fieldsForLogging,
        "toProtocol" -> toProtocol.fieldsForLogging,
        "operationName" -> operationNameOpt.orNull)
    }
    recordDeltaEvent(deltaLog, opType, data = payload)
  }

  private[delta] def isCommitLockEnabled: Boolean = {
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_COMMIT_LOCK_ENABLED).getOrElse(
      deltaLog.store.isPartialWriteVisible(logPath, newDeltaHadoopConf()))
  }

  private def lockCommitIfEnabled[T](body: => T): T = {
    if (isCommitLockEnabled) {
      // We are borrowing the `snapshotLock` even for commits. Ideally we should be
      // using a separate lock for this purpose, because multiple threads fighting over
      // a commit shouldn't interfere with normal snapshot updates by readers.
      deltaLog.withSnapshotLockInterruptibly(body)
    } else {
      body
    }
  }

  /**
   * Commit the txn represented by `currentTransactionInfo` using `attemptVersion` version number.
   * If there are any conflicts that are found, we will retry a fixed number of times.
   *
   * @return the real version that was committed, the postCommitSnapshot, and the txn info
   *         NOTE: The postCommitSnapshot may not be the same as the version committed if racing
   *         commits were written while we updated the snapshot.
   */
  protected def doCommitRetryIteratively(
      attemptVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo,
      isolationLevel: IsolationLevel)
    : (Long, Snapshot, CurrentTransactionInfo) = recordDeltaOperation(
      deltaLog, "delta.commit.allAttempts") {
    lockCommitIfEnabled {
      var commitVersion = attemptVersion
      // The [[CurrentTransactionInfo]] with everything except the prepareCommit (Uniform/AMT)
      // edits. This is the logical set of actions we want to commit, and it is what gets fed to
      // the ConflictChecker in case of a conflict.
      var updatedUnpreparedCurrentTransactionInfo = currentTransactionInfo
      val amtWriterManager = new AMTWriterManager(
        currentTransactionInfo.txnId,
        amtSnapshotId,
        snapshot,
        currentTransactionInfo.op)
      val isFsToCcCommit =
        snapshot.metadata.coordinatedCommitsCoordinatorName.isEmpty &&
          metadata.coordinatedCommitsCoordinatorName.nonEmpty
      val maxRetryAttempts = spark.conf.get(DeltaSQLConf.DELTA_MAX_RETRY_COMMIT_ATTEMPTS)
      val maxNonConflictRetryAttempts =
        spark.conf.get(DeltaSQLConf.DELTA_MAX_NON_CONFLICT_RETRY_COMMIT_ATTEMPTS)
      var nonConflictAttemptNumber = 0
      var shouldCheckForConflicts = false
      // Idempotent handling: sometimes the commit RPC fails but the commit actually landed. We
      // discover that in the next iteration during rebase. Once we establish that our commit from
      // the previous attempt really succeeded, we finalize it by invoking performPostCommitActions
      // with this lastPreparedCommitResult (the exact actions, metrics, and AMT write result of the
      // attempt that landed) rather than re-reading them back.
      var lastPreparedCommitResult: Option[PrepareCommitResult] = None

      for (attemptNumber <- 0 to maxRetryAttempts) {
        try {
          val (postCommitSnapshot, committedTransactionInfo) = if (!shouldCheckForConflicts) {
            val prepareCommitResult = prepareCommit(
              commitVersion,
              updatedUnpreparedCurrentTransactionInfo,
              amtWriterManager)
            lastPreparedCommitResult = Some(prepareCommitResult)
            doCommit(
              prepareCommitResult.commitVersion,
              prepareCommitResult.currentTransactionInfo,
              prepareCommitResult.actionsToWriteInLogFile,
              prepareCommitResult.amtWriteResultForLastCheckpointOpt,
              prepareCommitResult.amtCheckpointProviderForPostCommitSnapshot,
              prepareCommitResult.prepMetrics,
              attemptNumber,
              isolationLevel)
          } else recordDeltaOperation(deltaLog, "delta.commit.retry") {
            val rebaseResult = rebaseCurrentTransactionInfo(
              commitVersion,
              updatedUnpreparedCurrentTransactionInfo,
              attemptNumber,
              isolationLevel,
              lastPreparedCommitResult,
              amtWriterManager
            )
            // Check if we may have already committed this version but retried due to
            // a transient error. If that's the case, just return success.
            rebaseResult.currentTransactionInfo.idempotentCommitAlreadyLandedAt match {
              case Some(committedVersion) =>
                // The idempotent self-commit is expected to land at exactly the version we were
                // attempting. If it landed at a different version, surface it.
                if (committedVersion != commitVersion) {
                  throw new IllegalStateException(
                    s"Idempotent self-commit landed at version $committedVersion but the " +
                      s"transaction was attempting version $commitVersion.")
                }
                // rebaseResult is the prepared result from the attempt that already landed (the
                // commit RPC failed but the write succeeded); it was validated against the landed
                // commit inside rebaseCurrentTransactionInfo. Finalize it directly -- its actions,
                // metrics, and AMT write result are exactly what was committed.
                val actions = rebaseResult.actionsToWriteInLogFile
                val jsonActions = actions.map(_.json)
                val (postCommitSnapshot, txnInfo) = performPostCommitActions(
                  committedVersion,
                  actions,
                  jsonActions,
                  rebaseResult.currentTransactionInfo,
                  isolationLevel,
                  fsWriteStartNanoOpt = None,
                  prepMetrics = rebaseResult.prepMetrics,
                  newChecksumOpt = None,
                  amtWriteResultOpt = rebaseResult.amtWriteResultForLastCheckpointOpt,
                  // An idempotent retry reconciles the post-commit AMT provider with the last
                  // manifest commit, so it supplies none.
                  amtCheckpointProviderForPostCommitSnapshot = None,
                  commitOpt = None,
                  isIdempotentRetry = true
                )
                return (committedVersion, postCommitSnapshot, txnInfo)
              case None => // fall through to the normal retry commit below
            }
            commitVersion = rebaseResult.commitVersion
            // Feed the unprepared (conflict-resolved) txn info -- not this attempt's Uniform/AMT
            // edits -- into any later retry's conflict check.
            updatedUnpreparedCurrentTransactionInfo =
              rebaseResult.currentTransactionInfoBeforePreparedResult
            lastPreparedCommitResult = Some(rebaseResult)
            // Re-check the AMT back references on the rebased actions after conflict resolution.
            verifyAmtBackReferences(
              rebaseResult.currentTransactionInfo.finalActionsToCommit,
              amtWriterManager.preCommitLatestAMTCheckpointProviderOpt)
            doCommit(
              rebaseResult.commitVersion,
              rebaseResult.currentTransactionInfo,
              rebaseResult.actionsToWriteInLogFile,
              rebaseResult.amtWriteResultForLastCheckpointOpt,
              rebaseResult.amtCheckpointProviderForPostCommitSnapshot,
              rebaseResult.prepMetrics,
              attemptNumber,
              isolationLevel)
          }
          return (commitVersion, postCommitSnapshot, updatedUnpreparedCurrentTransactionInfo)
        } catch {
          case _: FileAlreadyExistsException if isFsToCcCommit =>
            // Don't retry if this commit tries to upgrade the table from filesystem to managed
            // commits and the first attempt failed due to a conflict.
            throw DeltaErrors.concurrentWriteException(conflictingCommit = None)
          case _: FileAlreadyExistsException
            if readSnapshotTableCommitCoordinatorClientOpt.isEmpty =>
            // For filesystem based tables, we use LogStore to do the commit. On a conflict,
            // LogStore returns FileAlreadyExistsException necessitating conflict resolution.
            // For commit-coordinators, FileAlreadyExistsException isn't expected under normal
            // operations and thus retries are not performed if this exception is thrown by
            // CommitCoordinatorClient.
            shouldCheckForConflicts = true
            // Do nothing, retry with next available attemptVersion
          case ex: CommitFailedException if ex.getRetryable && ex.getConflict =>
            shouldCheckForConflicts = true
            // Reset nonConflictAttemptNumber if a conflict is detected.
            nonConflictAttemptNumber = 0
            // For coordinated-commits, only retry with next available attemptVersion when
            // retryable is set and it was a case of conflict.
          case ex: CommitFailedException if ex.getRetryable && !ex.getConflict =>
            if (nonConflictAttemptNumber < maxNonConflictRetryAttempts) {
              nonConflictAttemptNumber += 1
            } else {
              // Rethrow the exception if max retries for non-conflict case have been reached
              throw ex
            }
        }
      }

      // retries all failed
      val totalCommitAttemptTime = clock.getTimeMillis() - commitAttemptStartTimeMillis
      throw DeltaErrors.maxCommitRetriesExceededException(
        maxRetryAttempts + 1,
        commitVersion,
        attemptVersion,
        updatedUnpreparedCurrentTransactionInfo.finalActionsToCommit.length,
        totalCommitAttemptTime)
    }
  }

  /**
   * If we believe that this is an idempotent self-commit, the actions that we read from the
   * winning commit should match exactly with what we were trying to write. Note that the
   * conflict checking logic injects a `version` in the winning commit's CommitInfo (see
   * [[WinningCommitSummary]]), which we explicitly ignore during the comparison.
   *
   * Here if the commit itself is an AMT inline manifest commit, we intentionally do not
   * validate file actions. The prepared files actions may not be equal to those read from
   * the tree. The checkpoint itself is still compared.
   */
  private def validateIdempotentCommitInvariants(
      prepared: PrepareCommitResult,
      landedActions: Seq[Action]): Unit = {
    // Comparing the full action lists has a performance cost, so this validation is gated behind a
    // flag and is intended to be removed once the idempotent self-commit finalization path is
    // proven.
    if (!spark.conf.get(
        DeltaSQLConf.DELTA_COMMIT_IDEMPOTENCY_CHECK_VALIDATE_PREPARED_ACTIONS_ENABLED)) {
      return
    }
    val clearCommitInfoVersion: Action => Action = {
      case ci: CommitInfo => ci.copy(version = None)
      case other => other
    }
    val shouldOmitFileActions = landedActions.collectFirst { case ci: CommitInfo => ci }
      .exists(_.isAMTInlineManifestCommit(prepared.commitVersion))
    def comparedActions(actions: Seq[Action]): Seq[Action] =
      (if (shouldOmitFileActions) actions.filter(!FileAction.isAddOrRemove(_)) else actions)
        .map(clearCommitInfoVersion)

    val msg = "Prepared commit actions do not match the actions read back from the landed " +
      "idempotent self-commit (ignoring CommitInfo.version)."
    deltaAssertAndThrow(
      comparedActions(prepared.actionsToWriteInLogFile) == comparedActions(landedActions),
      name = "idempotentCommitPreparedActionsMismatch",
      msg = msg,
      throwable = new IllegalStateException(msg),
      deltaLog = deltaLog)
  }

  /**
   * Prepares one commit attempt:
   *   - handles writing Adaptive metadata tree
   *   - generates Uniform/Iceberg metadata
   * Invoked directly on the first attempt;
   * On a conflict retry, [[rebaseCurrentTransactionInfo]] invokes it after conflict resolution.
   *
   */
  protected def prepareCommit(
      attemptVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo,
      amtWriterManager: AMTWriterManager,
      winningCommitMetrics: Seq[WinningCommitMetrics] = Seq.empty): PrepareCommitResult = {
    val targetCatalogTable = catalogTable
    // Validate resolved file actions before writing AMT. Iceberg conversion does not change them.
    ConflictChecker.trackDataChange(
      spark,
      currentTransactionInfo.finalActionsToCommit.iterator,
      deltaLog,
      currentTransactionInfo.op,
      callerContext = "doCommit").foreach(_ => ())
    // DefaultRowCommitVersion is assigned while building CurrentTransactionInfo and updated by
    // ConflictChecker when a winning commit advances the target version.
    // AMT snapshot IDs are assigned here and preserved across retries.
    val transactionInfoWithSnapshotIds: CurrentTransactionInfo = {
        val actionsWithSnapshotIds = AMTSnapshotId.assignIfMissing(
          currentTransactionInfo.metadata,
          currentTransactionInfo.protocol,
          currentTransactionInfo.actions.iterator,
          amtSnapshotId).toSeq
        if (actionsWithSnapshotIds == currentTransactionInfo.actions) {
          currentTransactionInfo
        } else {
          currentTransactionInfo.copy(actions = actionsWithSnapshotIds)
        }
    }
    val isDowngrading = AMTUtils.amtState(
      currentTransactionInfo.metadata, currentTransactionInfo.protocol) == AMTUtils.Downgrading
    val transactionInfoToWrite = if (isDowngrading) {
      transactionInfoWithSnapshotIds.copy(actions = transactionInfoWithSnapshotIds.actions
        .map(AMTDowngrade.toNonAMTForm(_, deltaLog.dataPath)))
    } else {
      transactionInfoWithSnapshotIds
    }
    val amtWriteResultOpt = amtWriterManager.writeAMT(
      nextAttemptVersion = attemptVersion,
      currentTransactionInfo = transactionInfoToWrite,
      preCommitLogSegment = preCommitLogSegment,
      winningCommitMetricsForConflictedRange = winningCommitMetrics)

    // If the table requires atomic Iceberg metadata generation
    // , generate iceberg metadata and update the transaction info.
    var icebergMetadataGenerationDurationMsOpt: Option[Long] = None
    var updatedCurrentTransactionInfo =
      targetCatalogTable.map { table =>
        val startNanos = System.nanoTime()
        // Following call generates Iceberg metadata and updates CurrentTransactionInfo
        val (updatedInfo, isConversionPerformed) =
          generateIcebergAndUpdateCurrentTransactionInfo(
            spark,
            this,
            attemptVersion,
            transactionInfoToWrite
            , table
          )
        if (isConversionPerformed) {
          icebergMetadataGenerationDurationMsOpt = Some(
            NANOSECONDS.toMillis(System.nanoTime() - startNanos))
        }
        updatedInfo
      }.getOrElse(transactionInfoToWrite)

    val baseActions = updatedCurrentTransactionInfo.finalActionsToCommit
    val actions = amtWriteResultOpt match {
      case Some(result) if !result.includeActionsInCommitJson =>
        throw new UnsupportedOperationException(
          "Omitting file actions from the commit JSON is not yet supported.")
      case Some(result) =>
        // When we have become a manifest commit, update the reference in the current commitInfo so
        // the persisted commit (and its derived CRC) records where the AMT checkpoint lives.
        updatedCurrentTransactionInfo = AMTUtils.updateCurrentTransactionInfo(
          updatedCurrentTransactionInfo,
          newLastManifestCommit = LastManifestCommit(
            version = attemptVersion,
            contentRootVersion = result.contentRootVersion)
        )
        // CatalogManaged tables assume that before a checkpoint is written, all the commits till
        // the checkpoint version (inclusive) have been backfilled (in
        // [[Checkpoints.writeCheckpoint]]). For AMT though, since the checkpoint itself is a
        // (manifest) commit, we lose the inclusive guarantee: the manifest commit itself cannot be
        // backfilled as it hasn't been written yet. We still backfill up to the previous version
        // (attemptVersion - 1), and we store the unbackfilled manifest commit file status in an
        // extra field in LogSegment. We assume the readSnapshot's commit-coordinator is unchanged,
        // otherwise the conflict checker would have detected a conflict earlier.
        CatalogManagedTableUtils
          .populateTableCommitCoordinatorFromCatalog(spark, targetCatalogTable, snapshot)
          .foreach { readSnapshotTableCommitCoordinatorClient =>
            CoordinatedCommitsUtils.ensureCommitFilesBackfilled(
              version = attemptVersion - 1,
              deltaLog = deltaLog,
              tableCommitCoordinatorClient = readSnapshotTableCommitCoordinatorClient,
              deltaCommitFileProvider = DeltaCommitFileProvider(logPath, preCommitLogSegment),
              catalogTableOpt = targetCatalogTable)
          }
        // Recompute the actions from the patched txn info so the committed CommitInfo carries the
        // reference, then append the inline checkpoint action.
        updatedCurrentTransactionInfo.finalActionsToCommit :+ result.checkpoint
      case None => baseActions
    }
    // Surface the AMT checkpoint that this commit emits inline (at `attemptVersion`) so the
    // incremental CRC can tell whether the resulting tree is root-only. This is the current
    // attempt's tree, not `preCommitLatestAMTCheckpointOpt` (which tracks [0, attemptVersion-1]).
    val txnInfoForCommit = amtWriteResultOpt.map(_.checkpoint) match {
      case Some(amtCheckpoint) =>
        updatedCurrentTransactionInfo.copy(
          currentCommitAttemptAMTCheckpointOpt = Some(amtCheckpoint))
      case None => updatedCurrentTransactionInfo
    }
    // If this commit writes an AMT, it becomes the latest AMT for the table.
    // Otherwise, use the latest AMT identified before commit, including conflict checking.
    val amtCheckpointProviderForPostCommitSnapshot = amtWriteResultOpt
      .map(AMTCheckpointProvider.fromWriteResult(deltaLog, _, attemptVersion))
      .orElse(amtWriterManager.preCommitLatestAMTCheckpointProviderOpt)
    PrepareCommitResult(
      commitVersion = attemptVersion,
      currentTransactionInfo = txnInfoForCommit,
      currentTransactionInfoBeforePreparedResult = currentTransactionInfo,
      actionsToWriteInLogFile = actions,
      amtWriteResultForLastCheckpointOpt = amtWriteResultOpt,
      amtCheckpointProviderForPostCommitSnapshot = amtCheckpointProviderForPostCommitSnapshot,
      prepMetrics = CommitPrepMetrics(
        icebergMetadataGenerationDurationMsOpt = icebergMetadataGenerationDurationMsOpt))
  }

  /**
   * Resolves conflicts against the winning commits and re-prepares this transaction on top of them.
   * Runs on a conflict retry: resolves conflicts, updates the post-conflict metrics, then re-runs
   * the Uniform + AMT preparation via [[prepareCommit]]. Together with [[prepareCommit]]
   * (used on the first attempt) it is the only place that edits the [[CurrentTransactionInfo]] once
   * a commit attempt has begun.
   *
   * On the idempotent self-commit path (our commit already landed under a transient-error retry)
   * returns the last prepared result directly.
   *
   */
  protected def rebaseCurrentTransactionInfo(
      commitVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo,
      attemptNumber: Int,
      isolationLevel: IsolationLevel,
      lastPreparedCommitResult: Option[PrepareCommitResult],
      amtWriterManager: AMTWriterManager): PrepareCommitResult = {
    // The [[CurrentTransactionInfo]] might keep on getting updated while resolving
    // conflicts against the already committed concurrent transactions. This can happen
    // when we resolve conflicts against no-data-change transaction - we might map our
    // readFiles or we might rollback the no-data-change transaction and update our actions
    // that we want to commit.
    val (newCommitVersion, newCurrentTransactionInfo, winningCommitMetrics) = checkForConflicts(
      commitVersion,
      currentTransactionInfo,
      attemptNumber,
      isolationLevel,
      amtWriterManager)
    newCurrentTransactionInfo.idempotentCommitAlreadyLandedAt match {
      case Some(landedVersion) =>
        // Our commit from a previous attempt already landed (the commit RPC failed but the write
        // succeeded), so there is nothing new to prepare.
        val prepared = lastPreparedCommitResult.getOrElse(
          throw new IllegalStateException(
            "Idempotent self-commit detected but no prior prepared commit result is " +
              "available to finalize it."))
        validateIdempotentCommitInvariants(
          prepared, newCurrentTransactionInfo.finalActionsToCommit)
        return prepared.copy(
          currentTransactionInfo = prepared.currentTransactionInfo.copy(
            idempotentCommitAlreadyLandedAt = Some(landedVersion)))
      case None => // nothing landed yet; prepare this attempt normally below
    }
    var rebasedTransactionInfo = newCurrentTransactionInfo
    prepareCommit(
      newCommitVersion,
      rebasedTransactionInfo,
      amtWriterManager,
      winningCommitMetrics)
  }

  /**
   * Persists a prepared commit attempt: writes the commit file and runs the post-commit actions.
   * Throws a FileAlreadyExistsException if any conflicts are detected. The [[PrepareCommitResult]]
   * carries everything to persist -- all [[CurrentTransactionInfo]] preparation happened in
   * [[prepareCommit]] / [[rebaseCurrentTransactionInfo]] before this is called.
   *
   * @return the post-commit snapshot and transaction info used by the successful commit.
   */
  protected def doCommit(
      attemptVersion: Long,
      txnInfoForCommit: CurrentTransactionInfo,
      actions: Seq[Action],
      amtWriteResultForLastCheckpointOpt: Option[AMTWriteResult],
      amtCheckpointProviderForPostCommitSnapshot: Option[AMTCheckpointProvider],
      prepMetrics: CommitPrepMetrics,
      attemptNumber: Int,
      isolationLevel: IsolationLevel): (Snapshot, CurrentTransactionInfo) = {
    val targetCatalogTable = catalogTable
    logInfo(
      log"Attempting to commit version ${MDC(DeltaLogKeys.VERSION, attemptVersion)} with " +
      log"${MDC(DeltaLogKeys.NUM_ACTIONS, actions.size.toLong)} actions with " +
      log"${MDC(DeltaLogKeys.ISOLATION_LEVEL, isolationLevel)} isolation level")

    if (readVersion > -1 && metadata.id != snapshot.metadata.id) {
      val msg = s"Change in the table id detected in txn. Table id for txn on table at " +
        s"${dataPath} was ${snapshot.metadata.id} when the txn was created and " +
        s"is now changed to ${metadata.id}."
      logWarning(msg)
      recordDeltaEvent(deltaLog, "delta.metadataCheck.commit", data = Map(
        "readSnapshotVersion" -> snapshot.version,
        "readSnapshotMetadata" -> snapshot.metadata,
        "txnMetadata" -> metadata,
        "commitAttemptVersion" -> attemptVersion,
        "commitAttemptNumber" -> attemptNumber))
    }

    val fsWriteStartNano = System.nanoTime()
    val jsonActions = actions.map(_.json)

    val (newChecksumOpt, commit, committedTransactionInfo) =
      writeCommitFile(attemptVersion, jsonActions.toIterator, txnInfoForCommit)

    performPostCommitActions(
      attemptVersion,
      actions,
      jsonActions,
      committedTransactionInfo,
      isolationLevel,
      Some(fsWriteStartNano),
      prepMetrics,
      newChecksumOpt,
      amtWriteResultForLastCheckpointOpt,
      amtCheckpointProviderForPostCommitSnapshot,
      commitOpt = Some(commit)
    )
  }

  // scalastyle:off argcount
  private def performPostCommitActions(
      attemptVersion: Long,
      actions: Seq[Action],
      jsonActions: Seq[String],
      committedTransactionInfo: CurrentTransactionInfo,
      isolationLevel: IsolationLevel,
      fsWriteStartNanoOpt: Option[Long],
      prepMetrics: CommitPrepMetrics,
      newChecksumOpt: Option[VersionChecksum],
      amtWriteResultOpt: Option[AMTWriteResult],
      amtCheckpointProviderForPostCommitSnapshot: Option[AMTCheckpointProvider],
      commitOpt: Option[Commit],
      isIdempotentRetry: Boolean = false): (Snapshot, CurrentTransactionInfo) = {
    spark.sessionState.conf.setConf(
      DeltaSQLConf.DELTA_LAST_COMMIT_VERSION_IN_SESSION,
      Some(attemptVersion))

    commitEndNano = System.nanoTime()

    executionObserver.beginPostCommit()
    // Verify the AMT reconstruction is correct according to file actions.
    verifyAmtCommitReconstruction(
      committedTransactionInfo.finalActionsToCommit, attemptVersion, amtWriteResultOpt)
    val catalogTableForPostCommitSnapshot = catalogTable
    val postCommitSnapshot = resolvePostCommitSnapshot(
      attemptVersion,
      commitOpt,
      newChecksumOpt,
      catalogTableForPostCommitSnapshot,
      amtCheckpointProviderForPostCommitSnapshot = amtCheckpointProviderForPostCommitSnapshot,
      isIdempotentRetry = isIdempotentRetry)
    val postCommitReconstructionTime = System.nanoTime()
    maintenanceOperation = if (
        !AMTUtils.amtEnabled(postCommitSnapshot, isPreviewCompatible = true)) {
      MaintenanceOperation(
        shouldCheckpoint = isCheckpointNeeded(attemptVersion, postCommitSnapshot))
    } else if (amtWriteResultOpt.isEmpty) {
      // The AMT writer did not write inline, so schedule a follow-up OPTIMIZE CHECKPOINT commit
      // (issued by the post-commit checkpoint hook)
      // if needed.
      AMTWriterManager.planMaintenance(
        spark,
        snapshot,
        committedTransactionInfo.actions.collectFirst { case p: Protocol => p },
        committedTransactionInfo.op,
        attemptVersion,
        postCommitSnapshot)
    } else {
      // The _last_checkpoint file must be updated here rather than the checkpoint hook, because the
      // hook does not know about the new AMT checkpoint emitted in this commit.
      amtWriteResultOpt.foreach { writeResult =>
        deltaLog.writeLastCheckpointFileForAMT(manifestCommitVersion = attemptVersion, writeResult)
      }
      // The AMT was written inline with this commit (always incremental). A full rewrite is never
      // inlined, so schedule a follow-up full OPTIMIZE CHECKPOINT commit when the full-rewrite
      // cadence is due -- otherwise a table whose commits consistently inline would never get a
      // full tree. When the inline write itself lands on the full-rewrite cadence, the tree is
      // materialized twice (incrementally inline at this version, then fully at the follow-up
      // version). We deliberately do not suppress the inline write in that case: the inline write
      // exists to pack a large writer's file actions into the manifest tree instead of
      // the commit JSON, and skipping it would push those actions back inline and bloat the commit
      // JSON -- exactly what the inline path avoids. The rare double materialization is the
      // accepted cost of never writing a very large commit JSON.
      AMTWriterManager.planMaintenanceAfterInlineWrite(
        spark, snapshot, committedTransactionInfo.op, attemptVersion, postCommitSnapshot)
    }
    val commitStatsComputer = new CommitStatsComputer(getSamePathFileActionMetrics(actions))
    // Add to commit stats and consume the returned iterator.
    commitStatsComputer.addToCommitStats(actions.toIterator).foreach(_ => ())
    partitionsAddedToOpt = Some(commitStatsComputer.getPartitionsAddedByTransaction)
    collectAutoOptimizeStatsAndFinalize(actions, commitTableId)
    val commitSizeBytes: Long = jsonActions.map(_.length.toLong).sum
    commitStatsComputer.finalizeAndEmitCommitStats(
      spark,
      attemptVersion,
      startVersion = snapshot.version,
      commitDurationMs = NANOSECONDS.toMillis(commitEndNano - commitStartNano),
      fsWriteDurationMs = fsWriteStartNanoOpt.map { fsWriteStartNano =>
        NANOSECONDS.toMillis(commitEndNano - fsWriteStartNano)}.getOrElse(-1),
      txnExecutionTimeMs = NANOSECONDS.toMillis(commitEndNano - txnStartNano),
      stateReconstructionDurationMs =
        NANOSECONDS.toMillis(postCommitReconstructionTime - commitEndNano),
      postCommitSnapshot = postCommitSnapshot,
      computedNeedsCheckpoint = maintenanceOperation.shouldCheckpoint,
      isolationLevel = isolationLevel,
      // We don't use postCommitSnapshot.fileSizeHistogram here
      // because it can trigger full state reconstruction.
      fileSizeHistogramOpt = postCommitSnapshot.checksumOpt.flatMap(_.fileSizeHistogram),
      commitInfoOpt = committedTransactionInfo.commitInfo,
      commitSizeBytes = commitSizeBytes,
      amtCommitStatsOpt = amtWriteResultOpt.map { result =>
        AMTCommitStats(
          contentRootVersion = result.contentRootVersion,
          lastAMTWriteMetrics = result.amtWriteMetrics,
          includeActionsInCommitJson = result.includeActionsInCommitJson)
      },
      isIdempotentRetry = isIdempotentRetry
    )

    (postCommitSnapshot, committedTransactionInfo)
  }
  // scalastyle:on argcount

  class FileSystemBasedCommitCoordinatorClient(val deltaLog: DeltaLog)
    extends CommitCoordinatorClient {
    override def commit(
        logStore: io.delta.storage.LogStore,
        hadoopConf: Configuration,
        tableDesc: TableDescriptor,
        commitVersion: Long,
        actions: java.util.Iterator[String],
        updatedActions: UpdatedActions): CommitResponse = {
      val logPath = tableDesc.getLogPath
      // Get thread local observer for Fuzz testing purpose.
      val executionObserver = TransactionExecutionObserver.getObserver
      val commitFile = util.FileNames.unsafeDeltaFile(logPath, commitVersion)
      val commitFileStatus =
        doCommit(logStore, hadoopConf, logPath, commitFile, commitVersion, actions)
      executionObserver.beginBackfill()
      val ictEnabled = updatedActions.getNewMetadata.getConfiguration.asScala.getOrElse(
        DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key, "false") == "true"
      val commitTimestamp = if (ictEnabled) {
        // CommitInfo.getCommitTimestamp will return the inCommitTimestamp.
        updatedActions.getCommitInfo.getCommitTimestamp
      } else {
        commitFileStatus.getModificationTime
      }
      new CommitResponse(new Commit(
        commitVersion,
        commitFileStatus,
        commitTimestamp
      ))
    }

    protected def doCommit(
        logStore: io.delta.storage.LogStore,
        hadoopConf: Configuration,
        logPath: Path,
        commitFile: Path,
        commitVersion: Long,
        actions: java.util.Iterator[String]): FileStatus = {
      logStore.write(commitFile, actions, false, hadoopConf)
      logPath.getFileSystem(hadoopConf).getFileStatus(commitFile)
    }

    override def getCommits(
        tableDesc: TableDescriptor,
        startVersion: java.lang.Long,
        endVersion: java.lang.Long): GetCommitsResponse =
      new GetCommitsResponse(Seq.empty.asJava, -1)

    override def backfillToVersion(
        logStore: io.delta.storage.LogStore,
        hadoopConf: Configuration,
        tableDesc: TableDescriptor,
        version: Long,
        lastKnownBackfilledVersion: java.lang.Long): Unit = {}

    /**
     * [[FileSystemBasedCommitCoordinatorClient]] is supposed to be treated as a singleton object
     * for a Delta Log and is equal to all other instances of
     * [[FileSystemBasedCommitCoordinatorClient]] for the same Delta Log.
     */
    override def semanticEquals(other: CommitCoordinatorClient): Boolean = {
      other match {
        case fsCommitCoordinatorClient: FileSystemBasedCommitCoordinatorClient =>
          fsCommitCoordinatorClient.deltaLog == deltaLog
        case _ => false
      }
    }

    override def registerTable(
        logPath: Path,
        tableIdentifier: Optional[TableIdentifier],
        currentVersion: Long,
        currentMetadata: AbstractMetadata,
        currentProtocol: AbstractProtocol): java.util.Map[String, String] =
      Map.empty[String, String].asJava
  }

  /**
   * Writes the json actions provided to the commit file corresponding to attemptVersion.
   * If coordinated-commits are enabled, this method must return a non-empty [[Commit]]
   * since we can't guess it from the FileSystem.
   */
  protected def writeCommitFile(
      attemptVersion: Long,
      jsonActions: Iterator[String],
      currentTransactionInfo: CurrentTransactionInfo)
      : (Option[VersionChecksum], Commit, CurrentTransactionInfo) = {
    val commitCoordinatorClient = readSnapshotTableCommitCoordinatorClientOpt.getOrElse {
      TableCommitCoordinatorClient(
        new FileSystemBasedCommitCoordinatorClient(deltaLog),
        deltaLog,
        snapshot.metadata.coordinatedCommitsTableConf
      )
    }
    val (commitFile, committedTransactionInfo) = writeCommitFileImpl(
      attemptVersion, jsonActions, commitCoordinatorClient, currentTransactionInfo)
    // Derive the checksum from currentTransactionInfo, not committedTransactionInfo.
    // The checksum uses Delta log inputs.
    // Those inputs are actions, metadata, protocol, operation name, and txn id.
    // committedTransactionInfo may carry a refreshed CatalogTable for UC commit metadata.
    // CatalogTable is not a checksum input.
    val newChecksumOpt = incrementallyDeriveChecksum(attemptVersion, currentTransactionInfo)
    (newChecksumOpt, commitFile, committedTransactionInfo)
  }

  protected def writeCommitFileImpl(
    attemptVersion: Long,
    jsonActions: Iterator[String],
    tableCommitCoordinatorClient: TableCommitCoordinatorClient,
    currentTransactionInfo: CurrentTransactionInfo
  ): (Commit, CurrentTransactionInfo) = {
    val updatedActions =
      currentTransactionInfo.getUpdatedActions(snapshot.metadata, snapshot.protocol)
    val (commitResponse, committedTransactionInfo) =
      TransactionExecutionObserver.withObserver(executionObserver) {
      (
        tableCommitCoordinatorClient.commit(
          attemptVersion,
          jsonActions,
          updatedActions,
          catalogTable.map(_.identifier),
          new CatalogTrackedInfo(
            currentTransactionInfo.convertedIcebergMetadata.toJava,
            currentTransactionInfo.domainMetadata.map(dm => dm: AbstractDomainMetadata).asJava)
        ),
        currentTransactionInfo
      )
    }
    if (attemptVersion == 0L) {
      val expectedPathForCommitZero = unsafeDeltaFile(logPath, version = 0L).toUri
      val actualCommitPath = commitResponse.getCommit.getFileStatus.getPath.toUri
      if (actualCommitPath != expectedPathForCommitZero) {
        throw new IllegalStateException("Expected 0th commit to be written to " +
          s"$expectedPathForCommitZero but was written to $actualCommitPath")
      }
    }
    (commitResponse.getCommit, committedTransactionInfo)
  }


  /**
   * Given an attemptVersion, obtain checksum for previous snapshot version
   * (i.e., attemptVersion - 1) and incrementally derives a new checksum from
   * the actions of the current transaction.
   *
   * @param attemptVersion that the current transaction is committing
   * @param currentTransactionInfo containing actions of the current transaction
   * @return
   */
  protected def incrementallyDeriveChecksum(
      attemptVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo): Option[VersionChecksum] = {
    val effectiveLatestAMTCheckpointAtCommitVersion =
      currentTransactionInfo.currentCommitAttemptAMTCheckpointOpt
        .orElse(currentTransactionInfo.preCommitLatestAMTCheckpointOpt)
    incrementallyDeriveChecksum(
      spark,
      deltaLog,
      attemptVersion,
      actions = currentTransactionInfo.finalActionsToCommit,
      metadataOpt = Some(currentTransactionInfo.metadata),
      protocolOpt = Some(currentTransactionInfo.protocol),
      operationName = currentTransactionInfo.op.name,
      txnIdOpt = Some(currentTransactionInfo.txnId),
      previousVersionState = scala.Left(snapshot),
      mustIncludeFileSizeHistogram =
        spark.conf.get(DeltaSQLConf.DELTA_FILE_SIZE_HISTOGRAM_ENABLED),
      includeAddFilesInCrc = Snapshot.shouldIncludeAddFilesInCrc(
        spark, snapshot, metadata, effectiveLatestAMTCheckpointAtCommitVersion)
    ).toOption
  }

  /**
   * Looks at actions that have happened since the txn started and checks for logical
   * conflicts with the read/writes. Resolve conflicts and returns a tuple representing
   * the commit version to attempt next and the commit summary which we need to commit.
   */
  protected def checkForConflicts(
      checkVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo,
      attemptNumber: Int,
      commitIsolationLevel: IsolationLevel,
      amtWriterManager: AMTWriterManager)
    : (Long, CurrentTransactionInfo, Seq[WinningCommitMetrics]) = recordDeltaOperation(
        deltaLog,
        "delta.commit.retry.conflictCheck",
        tags = Map(TAG_LOG_STORE_CLASS -> commitLogStoreClassNameForTag)) {

    DeltaTableV2.withEnrichedUnsupportedTableException(catalogTable) {
      val fileStatuses = getConflictingVersions(checkVersion)
      val nextAttemptVersion = checkVersion + fileStatuses.size

      // validate that information about conflicting winning commit files is continuous and in the
      // right order.
      val expected = (checkVersion until nextAttemptVersion)
      val found = fileStatuses.map(deltaVersion)
      val mismatch = expected.zip(found).dropWhile{ case (v1, v2) => v1 == v2 }.take(10)
      assert(mismatch.isEmpty,
        s"Expected ${mismatch.map(_._1).mkString(",")} but got ${mismatch.map(_._2).mkString(",")}")

      val logPrefix = log"[attempt ${MDC(DeltaLogKeys.NUM_ATTEMPT, attemptNumber)}] "
      val txnDetailsLog = {
        var adds = 0L
        var removes = 0L
        currentTransactionInfo.actions.foreach {
          case _: AddFile => adds += 1
          case _: RemoveFile => removes += 1
          case _ =>
        }
        log"${MDC(DeltaLogKeys.NUM_ACTIONS, adds)} adds, " +
        log"${MDC(DeltaLogKeys.NUM_ACTIONS2, removes)} removes, " +
        log"${MDC(DeltaLogKeys.NUM_PREDICATES, readPredicates.size)} read predicates, " +
        log"${MDC(DeltaLogKeys.NUM_FILES, readFiles.size.toLong)} read files"
      }

      logInfo(logPrefix +
        log"Checking for conflicts with versions " +
        log"[${MDC(DeltaLogKeys.VERSION, checkVersion)}, " +
        log"${MDC(DeltaLogKeys.VERSION2, nextAttemptVersion)}) " +
        log"with current txn having " + txnDetailsLog)

      val (updatedCurrentTransactionInfo, winningCommitMetrics) = {
        if (expected.isEmpty) {
          (currentTransactionInfo, Seq.empty[WinningCommitMetrics])
        }
        else {
          val (currentTransactionInfoAfterResolvingConflicts, metrics) = resolveConflicts(
            currentTransactionInfo = currentTransactionInfo,
            firstWinningVersion = expected.head,
            lastWinningVersion = expected.last,
            conflictingCommitFiles = fileStatuses,
            commitIsolationLevel = commitIsolationLevel)
          // On an AMT rebase where a winning commit installed a new tree, re-point the writer's
          // cached AMT provider at the folded tree, then re-derive the committed file actions' back
          // references against it (a no-op otherwise).
          amtWriterManager.updatePreCommitLatestAMTCheckpointProvider(
            currentTransactionInfoAfterResolvingConflicts)
          (amtWriterManager.rebaseBackReferences(currentTransactionInfoAfterResolvingConflicts),
            metrics)
        }
      }


      logInfo(logPrefix +
        log"No conflicts with versions " +
        log"[${MDC(DeltaLogKeys.VERSION, checkVersion)}, " +
        log"${MDC(DeltaLogKeys.VERSION2, nextAttemptVersion)}) " +
        log"with current txn having " + txnDetailsLog +
        log"${MDC(DeltaLogKeys.TIME_MS, clock.getTimeMillis() - commitAttemptStartTimeMillis)} " +
        log"ms since start")
      (nextAttemptVersion, updatedCurrentTransactionInfo, winningCommitMetrics)
    }
  }

  /**
   * Loads the summaries of the conflicting commits and uses [[ConflictChecker]] to
   * resolve conflicts.
   *
   * @param currentTransactionInfo The current transaction information to check for conflicts
   * @param firstWinningVersion The first version number for conflict checking (inclusive)
   * @param lastWinningVersion The last version number for conflict checking (inclusive)
   * @param conflictingCommitFiles The sequence of file statuses representing conflicting commits
   * @param commitIsolationLevel The isolation level to use for conflict checking
   * @return Updated transaction information after resolving all conflicts
   */
  protected def resolveConflicts(
      currentTransactionInfo: CurrentTransactionInfo,
      firstWinningVersion: Long,
      lastWinningVersion: Long,
      conflictingCommitFiles: Seq[FileStatus],
      commitIsolationLevel: IsolationLevel)
    : (CurrentTransactionInfo, Seq[WinningCommitMetrics]) = {

    var updatedCurrentTransactionInfo = currentTransactionInfo
    val winningCommitMetrics = Seq.newBuilder[WinningCommitMetrics]
    (firstWinningVersion to lastWinningVersion)
      .zip(conflictingCommitFiles)
      .foreach { case (otherCommitVersion, otherCommitFileStatus) =>
        val winningCommitSummary = readWinningCommitSummary(otherCommitFileStatus)
        winningCommitMetrics += WinningCommitMetrics.fromWinningCommitSummary(winningCommitSummary)

        val conflictChecker = new ConflictChecker(
          spark,
          updatedCurrentTransactionInfo,
          winningCommitSummary,
          commitIsolationLevel)

        // The winners after this transaction's own landed commit committed on top of it.
        if (updatedCurrentTransactionInfo.idempotentCommitAlreadyLandedAt.isEmpty) {
          updatedCurrentTransactionInfo = resolveAgainstWinningCommit(
              winningCommitSummary, firstWinningVersion, updatedCurrentTransactionInfo).getOrElse {
            conflictChecker.checkConflictsAndValidateActions()
          }
        }

        logInfo(logPrefix +
          log"No conflicts in version ${MDC(DeltaLogKeys.VERSION, otherCommitVersion)}, " +
          log"${MDC(DeltaLogKeys.DURATION,
            clock.getTimeMillis() - commitAttemptStartTimeMillis)} ms since start")
      }
    (updatedCurrentTransactionInfo, winningCommitMetrics.result())
  }

  /**
   * Resolve conflicts against a single winning commit. If a winning commit turns out
   * to be this txn's own already-landed commit (a lost-response retry, only possible at
   * firstWinningVersion), we record the landed version instead in the
   * updatedCurrentTransactionInfo.
   */
  protected def resolveAgainstWinningCommit(
      summary: WinningCommitSummary,
      firstWinningVersion: Long,
      currentTransactionInfo: CurrentTransactionInfo): Option[CurrentTransactionInfo] =
    detectIdempotentSelfCommit(summary, firstWinningVersion).map { version =>
      // If this is an idempotent retry, reuse the winning commit file's actions
      // in the current transaction info because these are the ones that were already
      // committed by this attempt.
      currentTransactionInfo.copy(
        commitInfo = summary.commitInfo,
        actions = summary.actions.filterNot(_.isInstanceOf[CommitInfo]),
        idempotentCommitAlreadyLandedAt = Some(version))
    }

  /**
   * Detects whether the winning transaction is this transaction's own commit
   * by comparing the transaction IDs of the winning and losing transactions.
   * The only version for which this can happen is the first conflicting version.
   */
  protected def detectIdempotentSelfCommit(
      winningCommitSummary: WinningCommitSummary,
      firstWinningVersion: Long): Option[Long] = {
    if (winningCommitSummary.commitVersion == firstWinningVersion &&
      spark.conf.get(DeltaSQLConf.DELTA_COMMIT_IDEMPOTENCY_CHECK_ENABLED) &&
      winningCommitSummary.commitInfo.flatMap(_.txnId).contains(txnId)) {
      recordDeltaEvent(
        deltaLog,
        "delta.commit.idempotentSelfCommitDetected",
        data = Map(
          "txnId" -> txnId,
          "attemptedVersion" -> winningCommitSummary.commitVersion,
          "winningCommitTimestamp" -> winningCommitSummary.commitFileTimestamp))
      logInfo(log"Detected idempotent self-commit at version " +
        log"${MDC(DeltaLogKeys.VERSION, winningCommitSummary.commitVersion)}; " +
        log"treating as already committed.")
      Some(winningCommitSummary.commitVersion)
    } else {
      None
    }
  }

  /**
   * Reads the actions of a winning commit into a [[WinningCommitSummary]] for conflict resolution.
   */
  protected def readWinningCommitSummary(fileStatus: FileStatus): WinningCommitSummary =
    WinningCommitSummary.createFromFileStatus(deltaLog, fileStatus)

  /** Returns the version that the first attempt will try to commit at. */
  private[delta] def getFirstAttemptVersion: Long = readVersion + 1L

  /**
   * Validates that this client may write with the given protocol.
   */
  protected def validateProtocolWrite(protocol: Protocol): Unit =
    deltaLog.protocolWrite(protocol)

  /**
   * Resolves the post-commit snapshot after a successful commit-file write. It resolves it and
   * installs it as the DeltaLog's current snapshot.
   */
  protected def resolvePostCommitSnapshot(
      committedVersion: Long,
      commitOpt: Option[Commit],
      newChecksumOpt: Option[VersionChecksum],
      catalogTableOpt: Option[CatalogTable],
      amtCheckpointProviderForPostCommitSnapshot: Option[AMTCheckpointProvider],
      isIdempotentRetry: Boolean = false): Snapshot =
    deltaLog.updateAfterCommit(
      committedVersion, commitOpt, newChecksumOpt, preCommitLogSegment, catalogTableOpt,
      amtCheckpointProviderForPostCommitSnapshot = amtCheckpointProviderForPostCommitSnapshot,
      isIdempotentRetry = isIdempotentRetry)

  /**
   * The table id used for auto-optimize commit stats. V1 uses `deltaLog.unsafeVolatileTableId`
   */
  protected def commitTableId: String = deltaLog.unsafeVolatileTableId

  /**
   * The read snapshot's [[AMTCheckpointProvider]], or None if the table is not AMT-backed.
   */
  protected def amtCheckpointProviderOpt: Option[AMTCheckpointProvider] =
    snapshot.checkpointProvider match {
      case amt: AMTCheckpointProvider => Some(amt)
      case lazyAmt: LazyCompleteAMTCheckpointProvider =>
        Some(lazyAmt.underlyingCheckpointProvider)
      case _ => None
    }

  /** Returns the conflicting commit information */
  protected def getConflictingVersions(previousAttemptVersion: Long): Seq[FileStatus] = {
    assert(previousAttemptVersion == preCommitLogSegment.version + 1)
    val (newPreCommitLogSegment, newCommitFileStatuses) = deltaLog.getUpdatedLogSegment(
      preCommitLogSegment,
      readSnapshotTableCommitCoordinatorClientOpt,
      catalogTable)
    assert(preCommitLogSegment.version + newCommitFileStatuses.size ==
      newPreCommitLogSegment.version)
    preCommitLogSegment = newPreCommitLogSegment
    newCommitFileStatuses
  }

  protected def setCommitted(
      committedVersion: Long,
      postCommitSnapshot: Snapshot,
      committedTransactionInfoOpt: Option[CurrentTransactionInfo]): Unit = {
    // Normal commit paths carry CurrentTransactionInfo with refreshed catalog state and actions.
    // commitLarge passes None because it streams the payload and records no committed actions.
    val actionsForCommittedTransaction =
      committedTransactionInfoOpt.map(_.finalActionsToCommit).getOrElse(Seq.empty)
    val catalogTableForCommittedTransaction =
      committedTransactionInfoOpt.flatMap(_.catalogTable).orElse(catalogTable)
    committed = Some(CommittedTransaction(
      txnId = txnId,
      deltaLog = deltaLog,
      catalogTable = catalogTable,
      readSnapshot = snapshot,
      committedVersion = committedVersion,
      committedActions = actionsForCommittedTransaction,
      postCommitSnapshot = postCommitSnapshot,
      postCommitHooks = postCommitHooks.toSeq,
      txnExecutionTimeMs = txnExecutionTimeMs.get,
      maintenanceOperation = maintenanceOperation,
      partitionsAddedToOpt = partitionsAddedToOpt,
      isBlindAppend = isBlindAppend
    ))
  }

  /** Register a hook that will be executed once a commit is successful. */
  def registerPostCommitHook(hook: PostCommitHook): Unit = {
    if (!postCommitHooks.contains(hook)) {
      postCommitHooks.append(hook)
    }
  }

  def containsPostCommitHook(hook: PostCommitHook): Boolean = postCommitHooks.contains(hook)

  /** Executes the registered post commit hooks. */
  protected def runPostCommitHooks(committedTransaction: CommittedTransaction): Unit = {
    assert(committed.isDefined, "Can't call post commit hooks before committing")
    val postCommitHooksToRun = committedTransaction.postCommitHooks

    // Keep track of the active txn because hooks may create more txns and overwrite the active one.
    val activeCommit = OptimisticTransaction.getActive()
    OptimisticTransaction.clearActive()

    try {
      postCommitHooksToRun.foreach(runPostCommitHook(_, committedTransaction))
    } finally {
      activeCommit.foreach(OptimisticTransaction.setActive)
    }
  }

  private[delta] def unregisterPostCommitHooksWhere(predicate: PostCommitHook => Boolean): Unit =
    postCommitHooks --= postCommitHooks.filter(predicate)

  protected lazy val logPrefix: MessageWithContext = {
    def truncate(uuid: String): String = uuid.split("-").head
    log"[tableId=${MDC(DeltaLogKeys.METADATA_ID, truncate(snapshot.metadata.id))}," +
    log"txnId=${MDC(DeltaLogKeys.TXN_ID, truncate(txnId))}] "
  }

  def logInfo(msg: MessageWithContext): Unit = {
    super.logInfo(logPrefix + msg)
  }

  def logWarning(msg: MessageWithContext): Unit = {
    super.logWarning(logPrefix + msg)
  }

  def logWarning(msg: MessageWithContext, throwable: Throwable): Unit = {
    super.logWarning(logPrefix + msg, throwable)
  }

  def logError(msg: MessageWithContext): Unit = {
    super.logError(logPrefix + msg)
  }

  def logError(msg: MessageWithContext, throwable: Throwable): Unit = {
    super.logError(logPrefix + msg, throwable)
  }

  /**
   * If the operation assigns or modifies column default values, this method checks that the
   * corresponding table feature is enabled and throws an error if not.
   */
  protected def checkNoColumnDefaults(op: DeltaOperations.Operation): Unit = {
    def usesDefaults(column: StructField): Boolean = {
      column.metadata.contains(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY) ||
        column.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
    }

    def throwError(errorClass: String, parameters: Array[String]): Unit = {
      throw new DeltaAnalysisException(
        errorClass = errorClass,
        messageParameters = parameters)
    }

    op match {
      case change: ChangeColumn if usesDefaults(change.newColumn) =>
        throwError("WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED",
          Array("ALTER TABLE"))
      case changes: ChangeColumns if changes.columns.exists(c => usesDefaults(c.newColumn)) =>
        throwError("WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED",
          Array("ALTER TABLE"))
      case create: CreateTable if create.metadata.schema.fields.exists(usesDefaults) =>
        throwError("WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED",
          Array("CREATE TABLE"))
      case replace: ReplaceColumns if replace.columns.exists(usesDefaults) =>
        throwError("WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED",
          Array("CREATE TABLE"))
      case replace: ReplaceTable if replace.metadata.schema.fields.exists(usesDefaults) =>
        throwError("WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED",
          Array("CREATE TABLE"))
      case update: UpdateSchema if update.newSchema.fields.exists(usesDefaults) =>
        throwError("WRONG_COLUMN_DEFAULTS_FOR_DELTA_FEATURE_NOT_ENABLED",
          Array("ALTER TABLE"))
      case _ =>
    }
  }

  /**
   * Generate Iceberg metadata and update current transaction Info accordingly
   * return (the updated transaction info, if iceberg conversion has performed)
   */
  def generateIcebergAndUpdateCurrentTransactionInfo(
      spark: SparkSession,
      txn: TransactionHelper,
      deltaAttemptVersion: Long,
      txnInfo: CurrentTransactionInfo
      , table: CatalogTable
  ): (CurrentTransactionInfo, Boolean) = {
   if (UniversalFormat.icebergEnabled(txnInfo.metadata)) {
      logInfo(log"Generate Iceberg metadata for atomic Delta UniForm table pre-commit")
      val icebergConverter = txn.deltaLog.icebergConverter
      val (metadataLocation, baseConvertedDeltaVersion) = icebergConverter.convertUncommitedTxn(
        txnInfo,
        deltaAttemptVersion,
        txn.deltaLog,
        table
      )
      val newDeltaUniFormIceberg = new UniformMetadata(
        new IcebergMetadata(
          metadataLocation,
          deltaAttemptVersion,
          Instant.now.toString,
          baseConvertedDeltaVersion.map(Long.box).toJava
        )
      )
      (txnInfo.copy(convertedIcebergMetadata = Some(newDeltaUniFormIceberg)), true)
    } else {
      logInfo(log"No need to generate Iceberg metadata for the table pre-commit")
      (txnInfo, false)
    }
  }

  /**
   * If the operation assigns or modifies column default values, this method checks that the
   * default values are only added on types that support them and throws an error if not.
   */
  protected def checkColumnDefaults(op: DeltaOperations.Operation): Unit = {
    def isDefaultUsedOnUnsupportedColumn(column: StructField): Boolean = {
      usesDefaults(column) && !typeAllowedForDefaults(column.dataType)
    }

    def typeAllowedForDefaults(dataType: DataType): Boolean = {
      !SchemaUtils.typeExistsRecursively(dataType) {
        case dt if DeltaGeoSpatial.isGeoSpatialType(dt) => true
        case _ => false
      }
    }

    def usesDefaults(column: StructField): Boolean = {
      column.metadata.contains(ResolveDefaultColumns.CURRENT_DEFAULT_COLUMN_METADATA_KEY) ||
        column.metadata.contains(ResolveDefaultColumns.EXISTS_DEFAULT_COLUMN_METADATA_KEY)
    }

    val unsupportedColumns: Seq[StructField] = op match {
      case change: ChangeColumn if isDefaultUsedOnUnsupportedColumn(change.newColumn) =>
        Seq(change.newColumn)
      case changes: ChangeColumns =>
        changes.columns.collect {
          case c if isDefaultUsedOnUnsupportedColumn(c.newColumn) => c.newColumn
        }
      case create: CreateTable =>
        create.metadata.schema.fields.filter(c => isDefaultUsedOnUnsupportedColumn(c))
      case replace: ReplaceColumns =>
        replace.columns.filter(c => isDefaultUsedOnUnsupportedColumn(c))
      case replace: ReplaceTable =>
        replace.metadata.schema.fields.filter(c => isDefaultUsedOnUnsupportedColumn(c))
      case update: UpdateSchema =>
        update.newSchema.fields.filter(c => isDefaultUsedOnUnsupportedColumn(c))
      case _ =>
        Seq.empty
    }

    if (unsupportedColumns.nonEmpty) {
      val unsupportedColInfos = unsupportedColumns.map(
        c => UnsupportedDataTypeInfo(c.name, c.dataType))
      throw DeltaErrors.operationNotSupportedForDataTypes(
        "COLUMN DEFAULT",
        unsupportedColInfos.head, unsupportedColInfos.tail: _*)
    }
  }

  // Backfill any unbackfilled commits if coordinated commits are disabled -- in the Optimistic
  // Transaction constructor.
  protected def maybeBackfillOnConstruction(): Unit =
    CoordinatedCommitsUtils.backfillWhenCoordinatedCommitsDisabled(snapshot)
  maybeBackfillOnConstruction()
}
