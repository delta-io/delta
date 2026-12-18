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
import java.util.concurrent.TimeUnit

import scala.collection.mutable
import scala.util.control.NonFatal

import org.apache.spark.sql.delta.DeltaOperations.{OP_SET_TBLPROPERTIES, ROW_TRACKING_BACKFILL_OPERATION_NAME, ROW_TRACKING_UNBACKFILL_OPERATION_NAME}
import org.apache.spark.sql.delta.RowId.RowTrackingMetadataDomain
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.amt.AMTUtils
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSourceUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.DeltaSparkPlanUtils.CheckDeterministicOptions
import org.apache.spark.sql.delta.util.FileNames
import io.delta.storage.commit.UpdatedActions
import io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorClient
import io.delta.storage.commit.uniform.UniformMetadata
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.internal.{MDC, MessageWithContext}
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Expression, ExpressionSet, Or}
import org.apache.spark.sql.types.{Metadata => FieldMetadata, MetadataBuilder, StructType}

/**
 * A class representing different attributes of current transaction needed for conflict detection.
 *
 * @param readPredicates predicates by which files have been queried by the transaction
 * @param readFiles files that have been seen by the transaction
 * @param readWholeTable whether the whole table was read during the transaction
 * @param readAppIds appIds that have been seen by the transaction
 * @param metadata table metadata for the transaction
 * @param actions delta log actions that the transaction wants to commit
 * @param readSnapshot read [[Snapshot]] used for the transaction
 * @param commitInfo [[CommitInfo]] for the commit
 */
private[delta] case class CurrentTransactionInfo(
    val txnId: String,
    val readPredicates: Vector[DeltaTableReadPredicate],
    val readFiles: Set[AddFile],
    val readWholeTable: Boolean,
    val readAppIds: Set[String],
    val metadata: Metadata,
    val protocol: Protocol,
    val actions: Seq[Action],
    val readSnapshot: Snapshot,
    val commitInfo: Option[CommitInfo],
    val readRowIdHighWatermark: Long,
    val catalogTable: Option[CatalogTable],
    val domainMetadata: Seq[DomainMetadata],
    val op: DeltaOperations.Operation,
    val preCommitLatestAMTCheckpointOpt: Option[Checkpoint] = None,
    val currentCommitAttemptAMTCheckpointOpt: Option[Checkpoint] = None
    , val convertedIcebergMetadata: Option[UniformMetadata] = None
    , idempotentCommitAlreadyLandedAt: Option[Long] = None
 ) {

  /**
   * Final actions to commit - including the [[CommitInfo]] which should always come first so we can
   * extract it easily from a commit without having to parse an arbitrarily large file.
   *
   * TODO: We might want to cluster all non-file actions at the front, for similar reasons.
   */
  lazy val finalActionsToCommit: Seq[Action] = commitInfo ++: actions

  private var newMetadata: Option[Metadata] = None

  actions.foreach {
    case m: Metadata => newMetadata = Some(m)
    case _ => // do nothing
  }
  def getUpdatedActions(
      oldMetadata: Metadata,
      oldProtocol: Protocol): UpdatedActions = {
    new UpdatedActions(commitInfo.get, metadata, protocol, oldMetadata, oldProtocol)
  }

  /** Whether this transaction wants to make any [[Metadata]] update */
  lazy val metadataChanged: Boolean = newMetadata.nonEmpty

  /**
   * Partition schema corresponding to the read snapshot for this transaction.
   * NOTE: In conflict detection, we should be careful around whether we want to use the new schema
   * which this txn wants to update OR the old schema from the read snapshot.
   * e.g. the ConcurrentAppend check makes sure that no new files have been added concurrently
   * that this transaction should have read. So this should use the read snapshot partition schema
   * and not the new partition schema which this txn is introducing. Using the new schema can cause
   * issues.
   */
  val partitionSchemaAtReadTime: StructType = readSnapshot.metadata.partitionSchema

  // Whether this is a row tracking backfill transaction or not.
  val isRowTrackingBackfillTxn = op.name == ROW_TRACKING_BACKFILL_OPERATION_NAME
  val isRowTrackingUnBackfillTxn = op.name == ROW_TRACKING_UNBACKFILL_OPERATION_NAME

  def isConflict(winningTxn: SetTransaction): Boolean = readAppIds.contains(winningTxn.appId)
}

object CurrentTransactionInfo {
  // A helper method to construct dummy txnInfo that only
  // fills in fields needed for Iceberg conversion
  def forIcebergConversion(
      metadata: Metadata,
      protocol: Protocol,
      readSnapshot: Snapshot,
      actions: Seq[Action],
      commitInfo: Option[CommitInfo]): CurrentTransactionInfo =
    CurrentTransactionInfo(
      txnId = "",
      readPredicates = Vector.empty,
      readFiles = Set.empty,
      readWholeTable = false,
      readAppIds = Set.empty,
      metadata = metadata,
      protocol = protocol,
      actions = actions,
      readSnapshot = readSnapshot,
      commitInfo = commitInfo,
      readRowIdHighWatermark = 0L,
      catalogTable = None,
      domainMetadata = Seq.empty,
      op = DeltaOperations.ManualUpdate
    )
}

/**
 * Summary of the Winning commit against which we want to check the conflict
 * @param actions - delta log actions committed by the winning commit. An inline AMT manifest
 *                  commit's AddFile and RemoveFile actions come from its tree (see
 *                  [[SingleCommit.getActionsIterator]]).
 * @param fileStatus - descriptor for the commit file
 * @param readTimeMs - time taken to read `actions`
 */
private[delta] class WinningCommitSummary(
      val actions: Seq[Action],
      val fileStatus: FileStatus,
      val readTimeMs: Long) {

  val commitVersion: Long = FileNames.deltaVersion(fileStatus)
  val commitFileTimestamp: Long = fileStatus.getModificationTime
  val metadataUpdates: Seq[Metadata] = actions.collect { case a: Metadata => a }
  val appLevelTransactions: Seq[SetTransaction] = actions.collect { case a: SetTransaction => a }
  val protocol: Option[Protocol] = actions.collectFirst { case a: Protocol => a }
  val commitInfo: Option[CommitInfo] = actions.collectFirst { case a: CommitInfo => a }.map(
    ci => ci.copy(version = Some(commitVersion)))
  // Whether this is a row tracking backfill transaction or not.
  val isRowTrackingBackfillTxn =
    commitInfo.exists(_.operation == ROW_TRACKING_BACKFILL_OPERATION_NAME)
  val isRowTrackingUnBackfillTxn =
    commitInfo.exists(_.operation == ROW_TRACKING_UNBACKFILL_OPERATION_NAME)
  val removedFiles: Seq[RemoveFile] = actions.collect { case a: RemoveFile => a }
  val addedFiles: Seq[AddFile] = actions.collect { case a: AddFile => a }
  // The inline AMT (Adaptive Metadata Tree) checkpoint this winning commit emitted, if any.
  val amtCheckpoint: Option[Checkpoint] = actions.collectFirst { case a: Checkpoint => a }
  // This is used in resolveRowTrackingBackfillConflicts.
  lazy val addedFilePathToActionMap: Map[String, AddFile] =
    addedFiles.map(af => (af.path, af)).toMap
  val isBlindAppendOption: Option[Boolean] = commitInfo.flatMap(_.isBlindAppend)
  val blindAppendAddedFiles: Seq[AddFile] = if (isBlindAppendOption.getOrElse(false)) {
    addedFiles
  } else {
    Seq()
  }
  val changedDataAddedFiles: Seq[AddFile] = if (isBlindAppendOption.getOrElse(false)) {
    Seq()
  } else {
    addedFiles
  }
  val onlyAddFiles: Boolean = actions.collect { case f: FileAction => f }
    .forall(_.isInstanceOf[AddFile])

  // This indicates this commit contains metadata action that is solely for the purpose for
  // updating IDENTITY high water marks. This is used by [[ConflictChecker]] to avoid certain
  // conflict in [[checkNoMetadataUpdates]].
  val identityOnlyMetadataUpdate = DeltaCommitTag
    .getTagValueFromCommitInfo(commitInfo, DeltaSourceUtils.IDENTITY_COMMITINFO_TAG)
    .exists(_.toBoolean)
}

/** Compact information about [[WinningCommitSummary]]. */
private[delta] case class WinningCommitMetrics(
    isBlindAppend: Boolean,
    minDefaultRowCommitVersion: Option[Long],
    numAdds: Int,
    numRemoves: Int,
    numAddFilesWithBackreferences: Int,
    numRemoveFilesWithBackreferences: Int,
    checkpointAction: Option[Checkpoint],
    commitInfo: Option[CommitInfo]) {

  /**
   * Whether every Add/Remove file action in this winning commit was created strictly after
   * `baseVersion` (min `defaultRowCommitVersion` > `baseVersion`)
   */
  def allFileActionsHaveDefaultCommitVersionNewerThan(baseVersion: Long): Boolean =
    (numAdds + numRemoves == 0) || minDefaultRowCommitVersion.exists(_ > baseVersion)
}

object WinningCommitMetrics {
  def fromWinningCommitSummary(summary: WinningCommitSummary): WinningCommitMetrics = {
    val defaultRowCommitVersions: Seq[Option[Long]] =
      summary.addedFiles.map(_.defaultRowCommitVersion) ++
        summary.removedFiles.map(_.defaultRowCommitVersion)
    // If any AddFile/RemoveFile is missing defaultRowCommitVersion, then make
    // minDefaultRowCommitVersion = None.
    val minDefaultRowCommitVersion =
      if (defaultRowCommitVersions.nonEmpty && defaultRowCommitVersions.forall(_.isDefined)) {
        Some(defaultRowCommitVersions.flatten.min)
      } else {
        None
      }
    val numAdds = summary.addedFiles.size
    val numRemoves = summary.removedFiles.size
    val numAddFilesWithBackreferences = summary.addedFiles.count(_.backReference.isDefined)
    val numRemoveFilesWithBackreferences = summary.removedFiles.count(_.backReference.isDefined)
    WinningCommitMetrics(
      isBlindAppend = summary.isBlindAppendOption.getOrElse(false),
      minDefaultRowCommitVersion = minDefaultRowCommitVersion,
      numAdds = numAdds,
      numRemoves = numRemoves,
      numAddFilesWithBackreferences = numAddFilesWithBackreferences,
      numRemoveFilesWithBackreferences = numRemoveFilesWithBackreferences,
      checkpointAction = summary.amtCheckpoint,
      commitInfo = summary.commitInfo)
  }
}

object WinningCommitSummary {

  /**
   * Read a commit file and create the [[WinningCommitSummary]].
   */
  def createFromFileStatus(
      deltaLog: DeltaLog,
      fileStatus: FileStatus): WinningCommitSummary = {
    val startTimeNs = System.nanoTime()

    val actions = SingleCommit(deltaLog, FileNames.deltaVersion(fileStatus), fileStatus)
      .getActionsIterator()
      .processAndClose(_.toList)

    val readTimeMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNs)

    new WinningCommitSummary(
      actions = actions,
      fileStatus = fileStatus,
      readTimeMs = readTimeMs
    )
  }
}

private[delta] class ConflictChecker(
    spark: SparkSession,
    initialCurrentTransactionInfo: CurrentTransactionInfo,
    winningCommitSummary: WinningCommitSummary,
    isolationLevel: IsolationLevel)
  extends DeltaLogging with ConflictCheckerPredicateElimination {

  protected val dataPath = initialCurrentTransactionInfo.readSnapshot.dataPath
  protected val winningCommitVersion = winningCommitSummary.commitVersion
  protected val startTimeMs = System.currentTimeMillis()
  protected val timingStats = mutable.HashMap[String, Long]()
  protected val deltaLog = initialCurrentTransactionInfo.readSnapshot.deltaLog

  protected var currentTransactionInfo: CurrentTransactionInfo = initialCurrentTransactionInfo

  protected def recordSkippedPhase(phase: String): Unit = timingStats += phase -> 0

  /** Set when conflict-time data skipping was evaluated by a checked-appends probe. */
  private var dataSkippingApplied = false

  /**
   * Whether conflict-time data skipping was applied while checking against the winning commit.
   * Read by the transaction, which reports it once the commit succeeds.
   */
  private[delta] def conflictDataSkippingApplied: Boolean = dataSkippingApplied

  /**
   * This function checks conflict of the `initialCurrentTransactionInfo` against the
   * `winningCommitVersion` and returns an updated [[CurrentTransactionInfo]] that represents
   * the transaction as if it had started while reading the `winningCommitVersion`. It also
   * validates the actions.
   */
  def checkConflictsAndValidateActions(): CurrentTransactionInfo = {
    val updatedInfo = checkConflicts()

    // In case the actions of the current transaction changed, re-run the invariant
    // checks against the rebased action set.
    checkInvariants(updatedInfo)
    updatedInfo
  }

  /**
   * Returns true when conflict resolution produced a different action set than the one the
   * transaction started with.
   */
  protected def hasActionsChanged(updatedInfo: CurrentTransactionInfo): Boolean = {
    updatedInfo.actions ne initialCurrentTransactionInfo.actions
  }

  /** Run invariants on new set of actions in case they changed. */
  private def checkInvariants(updatedInfo: CurrentTransactionInfo): Unit = {
    if (!hasActionsChanged(updatedInfo)) return
    val useDVObjectIdentity = FileAction.useDeletionVectorObjectIdentity(
      updatedInfo.metadata, updatedInfo.protocol, spark)
    ConflictChecker.checkNoDuplicateActions(
      spark, updatedInfo.actions.iterator, dataPath, useDVObjectIdentity)
      .foreach(_ => ())
  }

  /**
   * This function checks conflict of the `initialCurrentTransactionInfo` against the
   * `winningCommitVersion` and returns an updated [[CurrentTransactionInfo]] that represents
   * the transaction as if it had started while reading the `winningCommitVersion`.
   */
  protected def checkConflicts(): CurrentTransactionInfo = {
    // Add time to read commit in the metrics.
    recordTime("initialize-old-commit", winningCommitSummary.readTimeMs)

    // Check early the protocol and metadata compatibility that is required for subsequent
    // file-level checks.
    checkProtocolCompatibility()
    if (spark.conf.get(DeltaSQLConf.FEATURE_ENABLEMENT_CONFLICT_RESOLUTION_ENABLED)) {
      attemptToResolveMetadataConflicts()
    } else {
      checkNoMetadataUpdates()
    }
    checkIfDomainMetadataConflict()

    // Perform cheap check for transaction dependencies before we start checks files.
    checkForUpdatedApplicationTransactionIdsThatCurrentTxnDependsOn()

    resolveRowTrackingBackfillConflicts()
    resolveRowTrackingUnBackfillConflicts()
    // Row Tracking reconciliation. We perform this before the file checks to ensure that
    // no files have duplicate row IDs and avoid interacting with files that don't comply with
    // the protocol.
    reassignOverlappingRowIds()
    reassignRowCommitVersions()

    // Update the table version in newly added type widening metadata.
    updateTypeWideningMetadata()

    // Data file checks.
    checkForAddedFilesThatShouldHaveBeenReadByCurrentTxn()
    checkForDeletedFilesAgainstCurrentTxnReadFiles()
    checkForDeletedFilesAgainstCurrentTxnDeletedFiles()
    resolveTimestampOrderingConflicts()

    // Fold the winning commit into our transaction info before the next attempt: this advances
    // `preCommitLatestAMTCheckpointOpt` to the winner's inline AMT checkpoint (when the winner
    // wrote one) and clears `currentCommitAttemptAMTCheckpointOpt`.
    currentTransactionInfo =
      AMTUtils.updateCurrentTransactionInfo(currentTransactionInfo, winningCommitSummary)

    logMetrics()
    currentTransactionInfo
  }

  /**
   * Asserts that the client is up to date with the protocol and is allowed to read and write
   * against the protocol set by the committed transaction.
   */
  protected def checkProtocolCompatibility(): Unit = {
    if (winningCommitSummary.protocol.nonEmpty) {
      winningCommitSummary.protocol.foreach { p =>
        deltaLog.protocolRead(p)
        deltaLog.protocolWrite(p)
        currentTransactionInfo = currentTransactionInfo.copy(protocol = p)
      }
      if (currentTransactionInfo.actions.exists(_.isInstanceOf[Protocol])) {
        throw DeltaErrors.protocolChangedException(winningCommitSummary.commitInfo)
      }
      // When a protocol downgrade occurs all other interleaved txns abort. Note, that in the
      // opposite scenario, when the current transaction is the protocol downgrade, we resolve
      // the conflict and proceed with the downgrade. This is because a protocol downgrade would
      // be hard to succeed in concurrent workloads. On the other hand, a protocol downgrade is
      // a rare event and thus not that disruptive if other concurrent transactions fail.
      val winningProtocol = winningCommitSummary.protocol.get
      val readProtocol = currentTransactionInfo.readSnapshot.protocol
      val isWinnerDroppingFeatures = TableFeature.isProtocolRemovingFeatures(
        newProtocol = winningProtocol,
        oldProtocol = readProtocol)
      if (isWinnerDroppingFeatures) {
        throw DeltaErrors.protocolChangedException(winningCommitSummary.commitInfo)
      }

      if (spark.conf.get(
          DeltaSQLConf.DELTA_CONFLICT_CHECKER_ENFORCE_FEATURE_ENABLEMENT_VALIDATION)) {
        // Check if the winning protocol adds features that should fail concurrent transactions at
        // upgrade. These features are identified by the `failConcurrentTransactionsAtUpgrade`
        // method returning true. These features impose write-time requirements that need to be
        // respected by all writers beyond the protocol upgrade, and there's no custom feature
        // specific conflict resolution logic below to be able to have the current transaction meet
        // these requirements on-the-fly.
        val winningTxnAddedFeatures = TableFeature.getAddedFeatures(winningProtocol, readProtocol)

        val winningTxnUnsafeAddedFeatures = winningTxnAddedFeatures
          .filter(_.failConcurrentTransactionsAtUpgrade)
        if (winningTxnUnsafeAddedFeatures.nonEmpty) {
          throw DeltaErrors.protocolChangedException(winningCommitSummary.commitInfo)
        }
      }
    }
    // When the winning transaction does not change the protocol but the losing txn is
    // a protocol downgrade, we re-validate the invariants of the removed feature.
    // Furthermore, when dropping with the fast drop feature we need to adjust
    // requireCheckpointProtectionBeforeVersion.
    // TODO: only revalidate against the snapshot of the last interleaved txn.
    val newProtocol = currentTransactionInfo.protocol
    val readProtocol = currentTransactionInfo.readSnapshot.protocol
    if (TableFeature.isProtocolRemovingFeatures(newProtocol, readProtocol)) {
      // Feature specific conflict resolution logic.
      if (TableFeature.isFeatureDropped(newProtocol, readProtocol, RowTrackingFeature)) {
        currentTransactionInfo = resolveRowTrackingUnBackfillConflicts(
          currentTransactionInfo, winningCommitSummary)
      } else {
        val winningSnapshot = deltaLog.getSnapshotAt(
          winningCommitSummary.commitVersion,
          catalogTableOpt = currentTransactionInfo.catalogTable)
        val isDowngradeCommitValid = TableFeature.validateFeatureRemovalAtSnapshot(
          newProtocol = newProtocol,
          oldProtocol = readProtocol,
          table = DeltaTableV2(
            spark = spark,
            path = dataPath,
            catalogTable = currentTransactionInfo.catalogTable),
          snapshot = winningSnapshot)
        if (!isDowngradeCommitValid) {
          throw DeltaErrors.dropTableFeatureConflictRevalidationFailed(
            winningCommitSummary.commitInfo)
        }
      }
      // When the current transaction is removing a feature and CheckpointProtectionTableFeature
      // is enabled, the current transaction will set the requireCheckpointProtectionBeforeVersion
      // table property to the version of the current transaction.
      // So we need to update it after resolving conflicts with winning transactions.
      if (newProtocol.isFeatureSupported(CheckpointProtectionTableFeature) &&
          TableFeature.isProtocolRemovingFeatureWithHistoryProtection(newProtocol, readProtocol)) {
        val newVersion = winningCommitVersion + 1L
        val newMetadata = CheckpointProtectionTableFeature.metadataWithCheckpointProtection(
          currentTransactionInfo.metadata, newVersion)
        val newActions = currentTransactionInfo.actions.collect {
          // Sanity check.
          case m: Metadata if m != currentTransactionInfo.metadata =>
            recordDeltaEvent(
              currentTransactionInfo.readSnapshot,
              opType = "dropFeature.conflictCheck.metadataMismatch",
              data = Map(
                "transactionInfoMetadata" -> currentTransactionInfo.metadata,
                "actionMetadata" -> m))
            CheckpointProtectionTableFeature.metadataWithCheckpointProtection(m, newVersion)
          case _: Metadata => newMetadata
          case a => a
        }
        currentTransactionInfo = currentTransactionInfo.copy(
          metadata = newMetadata, actions = newActions)
      }
    }
  }

  /**
   * RowTrackingBackfill (or backfill for short for this function) is a special operation that
   * materializes and recommits all existing files in table using one or several commits to ensure
   * that every AddFile has a base row ID and a default row commit version. When enabling
   * row tracking on an existing table, the following occurs:
   *    1. (If necessary) Protocol upgrade + Table Feature Support is added
   *    2. RowTrackingBackfill commit(s)
   *    3. Table property and metadata are updated.
   * RowTrackingBackfill does not do any data change. It doesn't matter whether a file is
   * recommitted after the table feature support from Backfill or some other concurrent transaction;
   * every AddFile just needs to have a base row ID and a default row commit version somehow.
   * However, correctness issues can arise if we don't do the checks in this method.
   *
   * Check that RowTrackingBackfill is not resurrecting files that were removed concurrently and
   * that an AddFile and its corresponding RemoveFile have the same base row ID and
   * default row commit version. To do this, we:
   *    1. remove AddFile's from a backfill commit if an AddFile or a RemoveFile with the same path
   *       was added in the winning concurrent transactions. Files in a winning transaction can be
   *       removed from backfill because they were already re-committed.
   *    2. copy over base row IDs and default row commit versions if the current transaction re-adds
   *       or delete an AddFile with the same path as an Addfile from a winning backfill commit.
   */
  private def resolveRowTrackingBackfillConflicts(): Unit = {
    // If row tracking is not supported, there can be no backfill commit.
    if (!RowTracking.isSupported(currentTransactionInfo.protocol)) {
      assert(!currentTransactionInfo.isRowTrackingBackfillTxn)
      assert(!winningCommitSummary.isRowTrackingBackfillTxn)
      return
    }

    val timerPhaseName = "checked-row-tracking-backfill"
    if (currentTransactionInfo.isRowTrackingBackfillTxn) {
      recordTime(timerPhaseName) {
        // Any winning commit seen by backfill must have row IDs and row commit versions, because
        // `reassignOverlappingRowIds` will add a base row ID and `reassignRowCommitVersions`
        // will add a default row commit versions to all files. So we don't need
        // Backfill to commit the same file again.
        val filePathsToRemoveFromBackfill = winningCommitSummary.actions.collect {
          case a: AddFile => a.path
          case r: RemoveFile => r.path
        }.toSet

        // Remove files from this Backfill commit if they were removed or re-committed by
        // a concurrent winning txn.
        if (filePathsToRemoveFromBackfill.nonEmpty) {
          // We keep the Row Tracking high-water mark action here but it might
          // be outdated since the winning commit could have increased the high-water mark.
          // We will reassign the current transaction's high water-mark if that is
          // the case, in `reassignOverlappingRowIds` which is called after
          // `resolveRowTrackingBackfillConflicts` in `checkConflicts`.
          val newActions = currentTransactionInfo.actions.filterNot {
            case a: AddFile => filePathsToRemoveFromBackfill.contains(a.path)
            case d: DomainMetadata if RowTrackingMetadataDomain.isSameDomain(d) => false
            case _ => throw new IllegalStateException(
              "RowTrackingBackfill commit has an unexpected action")
          }

          val newReadFiles = currentTransactionInfo.readFiles.filterNot(
            a => filePathsToRemoveFromBackfill.contains(a.path))

          currentTransactionInfo = currentTransactionInfo.copy(
            actions = newActions, readFiles = newReadFiles)
        }
      }
    }

    if (winningCommitSummary.isRowTrackingBackfillTxn) {
      recordTime(timerPhaseName) {
        val backfillActionMap = winningCommitSummary.addedFilePathToActionMap
        // Copy over the base row ID and default row commit version assigned so that the AddFiles
        // and RemoveFiles have matching base row ID and default row commit version.
        // If an AddFile is re-committed, it should have the same base row ID and
        // default row commit version as the one assigned by Backfill.
        val newActions = currentTransactionInfo.actions.map {
          case a: AddFile if backfillActionMap.contains(a.path) =>
            val backfillAction = backfillActionMap(a.path)
            a.copy(baseRowId = backfillAction.baseRowId,
              defaultRowCommitVersion = backfillAction.defaultRowCommitVersion)
          case r: RemoveFile if backfillActionMap.contains(r.path) =>
            val backfillAction = backfillActionMap(r.path)
            r.copy(baseRowId = backfillAction.baseRowId,
              defaultRowCommitVersion = backfillAction.defaultRowCommitVersion)
          case a => a
        }
        currentTransactionInfo = currentTransactionInfo.copy(actions = newActions)
      }
    }
  }

  /**
   * Row tracking unbackfill is an operation that removes row tracking metadata from the table.
   * This is achieved by recommiting existing add files without base row ID and default
   * row commit version. The operation is invoked as part of the cleanup process when dropping
   * the row tracking feature from the table.
   *
   * In general, Delta writers should never generate baseRowIds while
   * `delta.rowTrackingSuspended` is enabled. However, the delta protocol does not enforce
   * the config and as a result third party writers may not respect it. The unbackfill conflict
   * resolver unbackfills the addFiles of the winning commits to compensate for this.
   */
  private def resolveRowTrackingUnBackfillConflicts(): Unit = {
    // If row tracking is not supported, there can be no unbackfill commit.
    if (!RowTracking.isSupported(currentTransactionInfo.protocol)) {
      assert(!currentTransactionInfo.isRowTrackingUnBackfillTxn)
      assert(!winningCommitSummary.isRowTrackingUnBackfillTxn)
      return
    }

    if (!currentTransactionInfo.isRowTrackingUnBackfillTxn) {
      return
    }
    // Third party writers might not use the same operation name for backfill.
    // In that case we will proceed to conflict resolution.
    if (winningCommitSummary.isRowTrackingBackfillTxn) {
      throw DeltaErrors.rowTrackingBackfillRunningConcurrentlyWithUnbackfill()
    }

    val timerPhaseName = "checked-row-tracking-unbackfill"
    recordTime(timerPhaseName) {
      currentTransactionInfo = resolveRowTrackingUnBackfillConflicts(
        currentTransactionInfo,
        winningCommitSummary)
    }
  }

  /**
   * Resolve conflicts by cleaning up addFiles of winning commits. Furthermore, make sure
   * sure that removed files are not resurrected.
   */
  private def resolveRowTrackingUnBackfillConflicts(
      currentTransactionInfo: CurrentTransactionInfo,
      winningCommitSummary: WinningCommitSummary): CurrentTransactionInfo = {

    // Unbackfill new AddFiles. This has the advantage that will cleanup commits
    // from third party writers that do not respect `delta.rowTrackingSuspended`.
    val (pathsToRemoveFromUnBackfill, filesToAddToUnBackfill) =
      winningCommitSummary.actions.collect {
        case a: AddFile =>
          val fileToAdd = if (a.baseRowId.nonEmpty || a.defaultRowCommitVersion.nonEmpty) {
            Some(a.copy(dataChange = false, baseRowId = None, defaultRowCommitVersion = None))
          } else {
            None
          }
          (a.path, fileToAdd)
        case r: RemoveFile => (r.path, None)
      }.unzip
    val pathsToRemoveFromUnBackfillSet = pathsToRemoveFromUnBackfill.toSet
    val filesToAddToUnBackfillSet = filesToAddToUnBackfill.flatten.toSet

    val newActions = currentTransactionInfo.actions.filterNot {
      case a: AddFile => pathsToRemoveFromUnBackfillSet.contains(a.path)
      case _ => false
    } ++ filesToAddToUnBackfillSet

    // We can remove pruned files from the read list. However, we should not add
    // the new AddFiles because that would cause a conflict, albeit, we already
    // resolved it.
    val newReadFiles = currentTransactionInfo.readFiles.filterNot(
      a => pathsToRemoveFromUnBackfillSet.contains(a.path))

    currentTransactionInfo.copy(actions = newActions, readFiles = newReadFiles)
  }

  /**
   * If the winning commit only does row tracking enablement (i.e. set the table property to
   * true and assigns materialized row tracking column names), we can safely allow the metadata
   * update not to fail the current txn if we copy over the table property, materialized column
   * name assignments and correctly tag the current commit as not preserving row tracking data. It
   * is not possible to preserve row tracking data prior to the table property being set to true
   * since there is no guarantee of row tracking data being available on all rows.
   */
  protected def tryResolveRowTrackingEnablementOnlyMetadataUpdateConflict(): Boolean = {
    if (RowTracking.canResolveMetadataUpdateConflict(
        currentTransactionInfo, winningCommitSummary)) {
      currentTransactionInfo = RowTracking.resolveRowTrackingEnablementOnlyMetadataUpdateConflict(
        currentTransactionInfo, winningCommitSummary)
      return true
    }
    false
  }

  // scalastyle:off line.size.limit
  /**
   * Check if the committed transaction has changed metadata.
   *
   * We want to deal with (and optimize for) the case where the winning commit's metadata update is
   * solely for updating IDENTITY high water marks. In addition, we want to allow a metadata update
   * that only sets the table property for row tracking enablement to true not to fail concurrent
   * transactions if the current transaction does not do a metadata update.
   *
   * The conflict matrix is as follows:
   *
   * |                                               | Winning Metadata (id) | Winning Metadata Row Tracking Enablement Only | Winning Metadata (other) | Winning No Metadata |
   * | --------------------------------------------- | --------------------- | --------------------------------------------- | ------------------------ | ------------------- |
   * | Current Metadata (id)                         | Conflict              | Conflict (3)                                  | Conflict                 | No conflict         |
   * | Current Metadata Row Tracking Enablement Only | Conflict (1)          | Conflict (3)                                  | Conflict                 | No conflict         |
   * | Current Metadata (other)                      | Conflict (1)          | Conflict (3)                                  | Conflict                 | No conflict         |
   * | Current No Metadata                           | No conflict (2)       | No conflict (4)                               | Conflict                 | No conflict         |
   *
   * The differences in cases (1), (2), (3), and (4) are:
   * (1) This is a case we could have done something to avoid conflict, e.g., current transaction
   * adds a column, while winning transaction does blind append that generates IDENTITY values. But
   * it's not a common case and the change to avoid conflict is non-trivial (we have to somehow
   * merge the metadata from winning txn and current txn). We decide to not do that and let it
   * conflict.
   * (2) This is a case that is more common (e.g., current = delete/update, winning = update high
   * water mark) and we will not let it conflict here. Note that it might still cause conflict in
   * other conflict checks.
   * (3) If the current txn changes the metadata too, we will fail the current txn. While it is
   * possible to copy over the metadata information, this scenario is unlikely to happen in practice
   * and properly handling this for the many edge case (e.g current txn sets the table property
   * to false) is risky.
   * (4) In a row tracking enablement only metadata update, the only difference with the previous
   * metadata are the row tracking table property and materialized column names. These metadata
   * information only affect the preservation of row tracking. If we copy over the new metadata
   * configurations and mark the current txn as not preserving row tracking, then the current txn
   * is respecting the metadata update and does not need to fail.
   *
   */
  // scalastyle:on line.size.limit
  protected def checkNoMetadataUpdates(): Unit = {
    // If winning commit does not contain metadata update, no conflict.
    if (winningCommitSummary.metadataUpdates.isEmpty) return

    if (tryResolveRowTrackingEnablementOnlyMetadataUpdateConflict()) {
      return
    }

    // The only case in the remaining cases that we will not conflict is winning commit is
    // identity only metadata update and current commit has no metadata update.
    val tolerateIdentityOnlyMetadataUpdate = winningCommitSummary.identityOnlyMetadataUpdate &&
      !currentTransactionInfo.metadataChanged

    if (!tolerateIdentityOnlyMetadataUpdate) {
      if (winningCommitSummary.identityOnlyMetadataUpdate) {
        IdentityColumn.logTransactionAbort(deltaLog)
      }
      throw DeltaErrors.metadataChangedException(
        getTableNameOrPath, winningCommitSummary.commitInfo)
    }
  }

  /**
   * Attempts to resolve metadata conflicts between the current and winning transactions.
   * Currently, we only support the resolution of configuration changes. This is achieved with
   * the use of an allow-list that defines which configuration changes are allowed.
   *
   * We primarily focus on feature enablement. Features should be considered on a case-by-case
   * basis whether they are eligible for white listing. The main consideration is whether
   * transactions that produce the output before the feature enablement are safe to commit
   * with the feature enabled. For some features the answer might be simply yes while some other
   * features might require reconciliation logic at conflict resolution. Features that require
   * data rewrite for reconciliation are not good candidates for white listing.
   */
  protected def attemptToResolveMetadataConflicts(): Unit = {
    def throwMetadataChangedException(): Unit =
      throw DeltaErrors.metadataChangedException(
        getTableNameOrPath, winningCommitSummary.commitInfo)

    // If winning commit does not contain metadata update, no conflict.
    if (winningCommitSummary.metadataUpdates.isEmpty) return

    // Cannot resolve when both transactions have metadata updates.
    if (currentTransactionInfo.metadataChanged) {
      if (winningCommitSummary.identityOnlyMetadataUpdate) {
        IdentityColumn.logTransactionAbort(deltaLog)
      }
      throwMetadataChangedException()
    }

    // Add all special cases here.
    if (winningCommitSummary.identityOnlyMetadataUpdate) {
      return
    }

    val currentMetadata = currentTransactionInfo.metadata
    val winningCommitMetadata = winningCommitSummary.metadataUpdates.head
    val propertyNamesDiff = currentMetadata.diffFieldNames(winningCommitMetadata)

    // We only support the resolution of configuration changes at the moment and metadata
    // only schema changes.
    if (!propertyNamesDiff.subsetOf(Set("configuration", "schemaString"))) {
      throwMetadataChangedException()
    }

    // Clear configuration changes.
    var configurationChanges = ConfigurationChanges(areValid = false)
    if (propertyNamesDiff.contains("configuration")) {
      configurationChanges = checkConfigurationChangesForConflicts(
        currentMetadata, winningCommitMetadata)
      if (!configurationChanges.areValid) {
        throwMetadataChangedException()
      }
    }

    // Clear schema changes.
    if (propertyNamesDiff.contains("schemaString")) {
      if (!checkSchemaChangesForConflicts(currentMetadata, winningCommitMetadata)) {
        throwMetadataChangedException()
      }
    }

    // Metadata changes are accepted. Consolidate them.
    val rowTrackingEnabled = configurationChanges
      .addedAndChanged
      .getOrElse(DeltaConfigs.ROW_TRACKING_ENABLED.key, "false")
      .toBoolean
    if (rowTrackingEnabled) {
      currentTransactionInfo = currentTransactionInfo.copy(
        commitInfo = currentTransactionInfo
          .commitInfo
          .map(RowTracking.addRowTrackingNotPreservedTag))
    }

    currentTransactionInfo = currentTransactionInfo.copy(metadata = winningCommitMetadata)
  }

  /**
   * Return type of [[checkConfigurationChangesForConflicts]]. It indicates whether the
   * configuration changes are valid and provides the details of the changes.
   */
  private[delta] case class ConfigurationChanges(
      areValid: Boolean,
      removed: Set[String] = Set.empty,
      added: Map[String, String] = Map.empty,
      changed: Map[String, String] = Map.empty) {
    def addedAndChanged : Map[String, String] = added ++ changed
  }

  /** Allow list for [[checkConfigurationChangesForConflicts]]. */
  private lazy val metadataConfigurationChangeAllowList: Set[String] = {
    val rowTrackingAllowList =
        Set(
          MaterializedRowId.MATERIALIZED_COLUMN_NAME_PROP,
          MaterializedRowCommitVersion.MATERIALIZED_COLUMN_NAME_PROP,
          DeltaConfigs.ROW_TRACKING_ENABLED.key)

    // We can suppress column mapping enablement conflict error since we do not need any
    // data rewrite to reconcile the txns. No metadata is pushed to the parquet
    // footers. The new schema with all the necessary column metadata is copied over
    // to the current transaction.
    val columnMappingAllowList =
        Set(
          DeltaConfigs.COLUMN_MAPPING_MODE.key,
          DeltaConfigs.COLUMN_MAPPING_MAX_ID.key)

    // Resolving a deletion vectors enablement conflict with another transaction is equivalent
    // of the latter transaction choosing not to generate DVs although DVs are enabled. This
    // is valid behavior.
    val dvsAllowList =
        Set(DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key)

    val v2CheckpointAllowList =
        Set(DeltaConfigs.CHECKPOINT_POLICY.key)

    // Resolving an inCommitTimestamps enablement conflict with another transaction is valid
    // since a transaction that was prepared before ICT was enabled can be safely rebased:
    // resolveTimestampOrderingConflicts() will assign it a valid ICT timestamp on the fly.
    val ictAllowList =
        InCommitTimestampUtils.TABLE_PROPERTY_KEYS.toSet

    val catalogManagedAllowList =
        Set(UCCommitCoordinatorClient.UC_TABLE_ID_KEY)

    rowTrackingAllowList ++ columnMappingAllowList ++ dvsAllowList
      .++(v2CheckpointAllowList)
      .++(catalogManagedAllowList)
      .++(ictAllowList)
      .++(Set(DeltaConfigs.ADAPTIVE_METADATA_ENABLED.key))
  }

  /**
   * Validates configuration changes between the current metadata and the winning metadata.
   * Returns a [[ConfigurationChanges]] object that indicates whether the changes are valid.
   */
  protected[delta] def checkConfigurationChangesForConflicts(
      currentMetadata: Metadata,
      winningMetadata: Metadata,
      allowList: Set[String] = metadataConfigurationChangeAllowList): ConfigurationChanges = {

    val currentConf = currentMetadata.configuration
    val winningConf = winningMetadata.configuration
    val currentConfKeys = currentConf.keySet
    val winningConfKeys = winningConf.keySet

    val removedKeys = currentConfKeys -- winningConfKeys
    val addedKeys = winningConfKeys -- currentConfKeys
    val changedKeys = currentConfKeys.intersect(winningConfKeys).filter { key =>
      currentConf(key) != winningConf(key)
    }
    val addedAndChangedKeys = addedKeys ++ changedKeys

    def configurationChanges(areValid: Boolean): ConfigurationChanges = {
      ConfigurationChanges(
        areValid = areValid,
        removed = removedKeys,
        added = addedKeys.map(key => key -> winningConf(key)).toMap,
        changed = changedKeys.map(key => key -> winningConf(key)).toMap)
    }

    def INVALID_CONFIGURATION_CHANGES = configurationChanges(areValid = false)
    def VALID_CONFIGURATION_CHANGES = configurationChanges(areValid = true)

    // Unsetting a configuration is not supported at the moment.
    if (removedKeys.nonEmpty) {
      return INVALID_CONFIGURATION_CHANGES
    }

    // Every added or changed configuration must be in the allow list.
    if (!addedAndChangedKeys.subsetOf(allowList)) {
      return INVALID_CONFIGURATION_CHANGES
    }

    // Schema: Key, value, isNew.
    val allChanges =
      addedKeys.map(key => (key, winningConf(key), true)) ++
      changedKeys.map(key => (key, winningConf(key), false))

    val validChanges = allChanges.map { case (key, value, isNew) =>
      key match {
        // Row tracking related configurations.
        case DeltaConfigs.ROW_TRACKING_ENABLED.key =>
          isRowTrackingConfigChangeConflictFree(value.toBoolean)
        case MaterializedRowId.MATERIALIZED_COLUMN_NAME_PROP =>
          areRowTrackingPropertyChangesConflictFree(winningMetadata)
        case MaterializedRowCommitVersion.MATERIALIZED_COLUMN_NAME_PROP =>
          areRowTrackingPropertyChangesConflictFree(winningMetadata)
        // Column mapping related configurations.
        case DeltaConfigs.COLUMN_MAPPING_MODE.key =>
          areColumnMappingChangesConflictFree(currentMetadata, winningMetadata)
        case DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key =>
          currentTransactionInfo.protocol.isFeatureSupported(DeletionVectorsTableFeature) &&
            value.toBoolean
        case DeltaConfigs.CHECKPOINT_POLICY.key =>
          currentTransactionInfo.protocol.isFeatureSupported(V2CheckpointTableFeature) &&
            value == CheckpointPolicy.V2.name
        case DeltaConfigs.ADAPTIVE_METADATA_ENABLED.key =>
          // The enablement commit of an AMT upgrade sets it to true. A manifest tree cannot store
          // inline DVs, so a writer with one fails to rebase.
          val hasInlineDV = currentTransactionInfo.actions.exists {
            case a: AddFile => Option(a.deletionVector).exists(_.isInline)
            case _ => false
          }
          AMTUtils.amtSupported(currentTransactionInfo.protocol, isPreviewCompatible = false) &&
            value.toBoolean &&
            !hasInlineDV
        // ICT enablement configurations.
        case DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key =>
          currentTransactionInfo.protocol.isFeatureSupported(InCommitTimestampTableFeature) &&
            value.toBoolean // only allow enabling, not disabling
        case DeltaConfigs.IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION.key => isNew
        case DeltaConfigs.IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP.key => isNew
        // Catalog-managed enablement configuration
        case UCCommitCoordinatorClient.UC_TABLE_ID_KEY
            if currentTransactionInfo.protocol.isFeatureSupported(CatalogManagedTableFeature) =>
          isNew
        case _ => true
      }
    }

    if (validChanges.contains(false)) {
      return INVALID_CONFIGURATION_CHANGES
    }

    VALID_CONFIGURATION_CHANGES
  }

  protected def isRowTrackingConfigChangeConflictFree(value: Boolean): Boolean = {
    if (!currentTransactionInfo.protocol.isFeatureSupported(RowTrackingFeature)) {
      return false
    }
    // Currently, we only allow enabling row tracking.
    value
  }

  protected def areRowTrackingPropertyChangesConflictFree(winningMetadata: Metadata): Boolean = {
    winningMetadata
      .configuration
      .getOrElse(DeltaConfigs.ROW_TRACKING_ENABLED.key, "false")
      .toBoolean
  }

  protected def areColumnMappingChangesConflictFree(
      currentMetadata: Metadata,
      winningMetadata: Metadata): Boolean = {
    // Enabling column mapping name mode is the only transition we allow.
    // Enabling ID mapping on an existing table is generally not allowed.
    // This should be already blocked by column mapping at an earlier stage.
    // We add an extra check here for safety.
    val columnMappingEnabled =
      currentMetadata.columnMappingMode == NoMapping &&
      winningMetadata.columnMappingMode == NameMapping
    if (!columnMappingEnabled) {
      return false
    }

    currentTransactionInfo.protocol.isFeatureSupported(ColumnMappingTableFeature)
  }

  /** Allows key comparison between two sql.types.Metadata objects. */
  class DeltaFieldMetadataComparator(metadata: FieldMetadata) extends MetadataBuilder {
    withMetadata(metadata)

    /** Returns a set of added keys by `other`. */
    def addedKeys(other: DeltaFieldMetadataComparator): Set[String] = {
      other.getMap.keySet -- getMap.keySet
    }

    /** Returns a set of removed keys by `other`. */
    def removedKeys(other: DeltaFieldMetadataComparator): Set[String] = {
      getMap.keySet -- other.getMap.keySet
    }

    /** Returns a set of changed keys by `other`. */
    def changedKeys(other: DeltaFieldMetadataComparator): Set[String] = {
      getMap.keySet.intersect(other.getMap.keySet).filterNot { key =>
        val ourValue = getMap(key)
        val otherValue = other.getMap(key)
        (ourValue, otherValue) match {
          case (v0: Array[Long], v1: Array[Long]) => java.util.Arrays.equals(v0, v1)
          case (v0: Array[Double], v1: Array[Double]) => java.util.Arrays.equals(v0, v1)
          case (v0: Array[Boolean], v1: Array[Boolean]) => java.util.Arrays.equals(v0, v1)
          case (v0: Array[AnyRef], v1: Array[AnyRef]) => java.util.Arrays.equals(v0, v1)
          case (v0, v1) => v0 == v1
        }
      }
    }

    /** Returns a set of keys that were either added, removed or changed by `other`. */
    def keysWithAnyChanges(other: DeltaFieldMetadataComparator): Set[String] = {
      removedKeys(other)
        .union(addedKeys(other))
        .union(changedKeys(other))
    }
  }

  /** Verifies whether any changes between currentMetadata and winningMetadata are valid. */
  protected def checkSchemaChangesForConflicts(
      currentMetadata: Metadata,
      winningMetadata: Metadata): Boolean = {

    val currentSchema = currentMetadata.schema
    val winningSchema = winningMetadata.schema

    if (currentSchema.fields.length != winningSchema.fields.length) {
      return false
    }

    // Currently we only support column mapping metadata changes. If column mapping is not
    // enabled fail (assumes the method was called because schema changes were detected).
    val columnMappingEnabled =
      currentMetadata.columnMappingMode == NoMapping &&
      winningMetadata.columnMappingMode == NameMapping
    if (!columnMappingEnabled) {
      return false
    }

    val allowedMetadataFields = DeltaColumnMapping.COLUMN_MAPPING_METADATA_KEYS

    currentSchema.fields.zipWithIndex.foreach { case (currentField, index) =>
      val winningField = winningSchema.fields(index)
      // Currently we only allow metadata changes.
      if (currentField.name != winningField.name ||
          currentField.dataType != winningField.dataType ||
          currentField.nullable != winningField.nullable) {
        return false
      }

      if (currentField.metadata != winningField.metadata) {
        val currentFieldMetadataComparator = new DeltaFieldMetadataComparator(currentField.metadata)
        val winningFieldMetadataComparator = new DeltaFieldMetadataComparator(winningField.metadata)
        val keysWithAnyChanges = currentFieldMetadataComparator
          .keysWithAnyChanges(winningFieldMetadataComparator)

        // We allow all operations on white listed metadata fields.
        if (!keysWithAnyChanges.subsetOf(allowedMetadataFields)) {
          return false
        }
      }
    }

    true
  }

  /**
   * Filters the [[files]] list with the partition predicates of the current transaction
   * and returns the first file that is matching.
   */
  protected def getFirstFileMatchingPartitionPredicates(files: Seq[AddFile]): Option[AddFile] = {
    // Blind appends do not read the table.
    if (currentTransactionInfo.commitInfo.flatMap(_.isBlindAppend).getOrElse(false)) {
      assert(currentTransactionInfo.readPredicates.isEmpty)
      return None
    }

    // Reader-side data skipping: a concurrently-added file whose column stats prove it cannot match
    // the read predicates is not a conflict -- this is what lets unpartitioned / liquid-clustered
    // tables avoid conflicting on every added file. Not applied for a whole-table read, nor when
    // there are no read predicates: a non-blind-append (e.g. it removed files) can have no read
    // predicates, and then every added file must remain a conflict candidate, exactly as when the
    // feature is disabled.
    val useDataSkipping =
      spark.conf.get(DeltaSQLConf.DELTA_CONFLICT_DETECTION_DATA_SKIPPING_ENABLED) &&
        !currentTransactionInfo.readWholeTable &&
        currentTransactionInfo.readPredicates.nonEmpty

    val candidates = {
      import org.apache.spark.sql.delta.implicits._
      new ConflictCandidateFiles(
        files,
        spark.conf.get(DeltaSQLConf.DELTA_CONFLICT_DETECTION_DATA_SKIPPING_BATCH_SIZE),
        toDF = _.toDF(spark))
    }

    // There is no reason to filter files if the table is not partitioned.
    if (currentTransactionInfo.readWholeTable ||
        currentTransactionInfo.readSnapshot.metadata.partitionColumns.isEmpty) {
      if (!useDataSkipping) return files.headOption
      return getFirstFileMatchingDataPredicates(
        candidates, currentTransactionInfo.readPredicates.map(_.dataPredicates),
        partitionFilter = None)
    }

    spark.conf.get(DeltaSQLConf.DELTA_CONFLICT_DETECTION_WIDEN_NONDETERMINISTIC_PREDICATES) match {
      case DeltaSQLConf.NonDeterministicPredicateWidening.OFF =>
        getFirstFileMatchingPartitionPredicatesInternal(
          candidates, shouldWidenNonDeterministicPredicates = false, shouldWidenAllUdf = false,
          useDataSkipping)
      case wideningMode =>
        val fileWithWidening = getFirstFileMatchingPartitionPredicatesInternal(
          candidates, shouldWidenNonDeterministicPredicates = true, shouldWidenAllUdf = true,
          useDataSkipping)

        fileWithWidening.flatMap { fileWithWidening =>
          val fileWithoutWidening =
            getFirstFileMatchingPartitionPredicatesInternal(
              candidates, shouldWidenNonDeterministicPredicates = false,
              shouldWidenAllUdf = false, useDataSkipping)
          if (fileWithoutWidening.isEmpty) {
            // Conflict due to widening of non-deterministic predicate.
            recordDeltaEvent(deltaLog,
              opType = "delta.conflictDetection.partitionLevelConcurrency." +
                "additionalConflictDueToWideningOfNonDeterministicPredicate",
              data = Map(
                "wideningMode" -> wideningMode,
                "predicate" ->
                  currentTransactionInfo.readPredicates.map(_.partitionPredicate.toString),
                "deterministicUDFs" -> containsDeterministicUDF(
                  currentTransactionInfo.readPredicates, partitionedOnly = true))
            )
          }
          if (wideningMode == DeltaSQLConf.NonDeterministicPredicateWidening.ON) {
            Some(fileWithWidening)
          } else {
            fileWithoutWidening
          }
        }
    }
  }

  private def getFirstFileMatchingPartitionPredicatesInternal(
      candidates: ConflictCandidateFiles,
      shouldWidenNonDeterministicPredicates: Boolean,
      shouldWidenAllUdf: Boolean,
      useDataSkipping: Boolean): Option[AddFile] = {

    def rewritePredicateFn(
        predicate: Expression,
        shouldRewriteFilter: Boolean): DeltaTableReadPredicate = {
      val rewrittenPredicate = if (shouldWidenNonDeterministicPredicates) {
        val checkDeterministicOptions =
          CheckDeterministicOptions(allowDeterministicUdf = !shouldWidenAllUdf)
        eliminateNonDeterministicPredicates(Seq(predicate), checkDeterministicOptions).newPredicates
      } else {
        Seq(predicate)
      }
      DeltaTableReadPredicate(
        partitionPredicates = rewrittenPredicate,
        shouldRewriteFilter = shouldRewriteFilter)
    }

    // we need to canonicalize the partition predicates per each group of rewrites vs. nonRewrites
    val canonicalPredicates = currentTransactionInfo.readPredicates
      .partition(_.shouldRewriteFilter) match {
        case (rewrites, nonRewrites) =>
          val canonicalRewrites =
            ExpressionSet(rewrites.map(_.partitionPredicate)).map(
              predicate => rewritePredicateFn(predicate, shouldRewriteFilter = true))
          val canonicalNonRewrites =
            ExpressionSet(nonRewrites.map(_.partitionPredicate)).map(
              predicate => rewritePredicateFn(predicate, shouldRewriteFilter = false))
          canonicalRewrites ++ canonicalNonRewrites
      }

    // With data skipping, each probe is a partition predicate plus the data predicates of the reads
    // that share it, so a read's data predicates are only combined with that same read's partition
    // predicate: a file conflicts iff it could match (P_i AND D_i) for some read i, not the looser
    // (P_1 OR P_2) AND (D_1 OR D_2). Reads are grouped by their partition predicate after widening,
    // so predicates that widen to the same one share a probe. Like ExpressionSet, non-deterministic
    // predicates are never merged.
    val probes: Seq[(DeltaTableReadPredicate, Seq[Seq[Expression]])] = if (useDataSkipping) {
      val groups =
        mutable.LinkedHashMap[Any, (DeltaTableReadPredicate, mutable.Buffer[Seq[Expression]])]()
      currentTransactionInfo.readPredicates.zipWithIndex.foreach { case (rp, i) =>
        val widened = rewritePredicateFn(rp.partitionPredicate, rp.shouldRewriteFilter)
        val key = if (widened.partitionPredicate.deterministic) {
          (widened.shouldRewriteFilter, widened.partitionPredicate.canonicalized)
        } else {
          i
        }
        groups.getOrElseUpdate(key, (widened, mutable.ArrayBuffer.empty))._2 += rp.dataPredicates
      }
      groups.values.toSeq.map { case (widened, dataFiltersPerRead) =>
        widened -> dataFiltersPerRead.toSeq
      }
    } else {
      canonicalPredicates.toSeq.map(_ -> Seq.empty[Seq[Expression]])
    }

    import org.apache.spark.sql.delta.implicits._
    val filesMatchingPartitionPredicates = probes.iterator
      .flatMap { case (readPredicate, dataFiltersPerRead) =>
        def filterByPartition(filesDf: DataFrame): DataFrame = DeltaLog.filterFileList(
          partitionSchema = currentTransactionInfo.partitionSchemaAtReadTime,
          files = filesDf,
          partitionFilters = readPredicate.partitionPredicates,
          shouldRewritePartitionFilters = readPredicate.shouldRewriteFilter
        )
        val matchingFileOpt = if (useDataSkipping) {
          getFirstFileMatchingDataPredicates(
            candidates, dataFiltersPerRead, partitionFilter = Some(filterByPartition))
        } else {
          filterByPartition(candidates.all).as[AddFile].head(1).headOption
        }
        matchingFileOpt.foreach { f =>
          logInfo(log"Partition predicate is matching a file changed by the winning transaction: " +
            log"predicate=${MDC(DeltaLogKeys.DATA_FILTER,
              readPredicate.partitionPredicates.toVector)}, " +
            log"matchingFile=${MDC(DeltaLogKeys.PATH, f.path)}")
        }
        matchingFileOpt
      }.take(1).toArray

    filesMatchingPartitionPredicates.headOption
  }

  /**
   * Returns the first candidate file that passes `partitionFilter` and whose column stats do not
   * prove it fails every read in `dataFiltersPerRead`, i.e. a file that must still be treated as a
   * conflict. The partition and skipping filters are fused into the same query, run over bounded
   * batches of candidates until one holds a match. When there are no candidates or nothing can be
   * skipped, no stats are parsed, and an unpartitioned check (`partitionFilter = None`) runs no
   * query at all.
   *
   * Skipping is a pure optimization over conservative conflict detection: if building or
   * evaluating the skipping filter fails, this records an event and falls back to checking without
   * skipping, exactly as when the feature is disabled.
   */
  private def getFirstFileMatchingDataPredicates(
      candidates: ConflictCandidateFiles,
      dataFiltersPerRead: Seq[Seq[Expression]],
      partitionFilter: Option[DataFrame => DataFrame]): Option[AddFile] = {
    // Nothing to check, so nothing is skipped: do not report skipping as applied.
    if (candidates.files.isEmpty) return None
    import org.apache.spark.sql.delta.implicits._
    def firstFile(df: DataFrame): Option[AddFile] = df.as[AddFile].head(1).headOption
    def firstFileWithoutSkipping: Option[AddFile] = partitionFilter match {
      case Some(filter) => firstFile(filter(candidates.all))
      case None => candidates.files.headOption
    }
    val readSnapshot = currentTransactionInfo.readSnapshot
    try {
      readSnapshot.conflictSkippingCondition(dataFiltersPerRead) match {
        case None => firstFileWithoutSkipping
        case Some(condition) =>
          val matchingFileOpt = candidates.batches.iterator.map { batch =>
            val filtered = partitionFilter.map(filter => filter(batch)).getOrElse(batch)
            firstFile(readSnapshot.applyConflictSkippingCondition(filtered, condition))
          }.collectFirst { case Some(file) => file }
          dataSkippingApplied = true
          matchingFileOpt
      }
    } catch {
      case NonFatal(e) =>
        logWarning(log"Conflict-time data skipping failed; falling back to treating all added " +
          log"files as conflict candidates", e)
        recordDeltaEvent(deltaLog,
          opType = "delta.conflictDetection.dataSkipping.fallback",
          data = Map(
            "winningCommitVersion" -> winningCommitVersion,
            "exceptionClass" -> e.getClass.getName,
            "exceptionMessage" -> e.getMessage))
        firstFileWithoutSkipping
    }
  }

  /**
   * RowTrackingBackfill does not do any data change. If backfill is the winning commit, the
   * current transaction does not need to read its AddFiles -- the exact same AddFiles have
   * already been read. If the current commit is backfill, it doesn't need to read the AddFiles
   * added by the winning transaction. Any winning transaction seen by backfill will commit base
   * row IDs and default row commit versions, since backfill is only done after table feature
   * support is added. Removing duplicate AddFiles is handled in
   * [[resolveRowTrackingBackfillConflicts]].
   *
   * RowTrackingUnBackfill behaves in a similar way. It does not do any data change. When it is
   * the winning commit, the current transaction does not need to read its AddFiles. However, when
   * unbackfill it is the current transaction, it pulls the addFiles added by the winning
   * transaction and unbackfills them. Again, this is a metadata only change. AddFile deduplication
   * is handled in [[resolveRowTrackingUnBackfillConflicts]].
   */
  protected def skipCheckedAppendsIfExistsRowTrackingBackfillTransaction(): Boolean = {
    if (winningCommitSummary.isRowTrackingBackfillTxn ||
        winningCommitSummary.isRowTrackingUnBackfillTxn ||
        currentTransactionInfo.isRowTrackingBackfillTxn ||
        currentTransactionInfo.isRowTrackingUnBackfillTxn) {
      recordSkippedPhase("checked-appends")
      return true
    }
    false
  }

  /**
   * Check if the new files added by the already committed transactions should have been read by
   * the current transaction.
   */
  protected def checkForAddedFilesThatShouldHaveBeenReadByCurrentTxn(): Unit = {
    if (skipCheckedAppendsIfExistsRowTrackingBackfillTransaction()) {
      return
    }

    recordTime("checked-appends") {
      // Fail if new files have been added that the txn should have read.
      val addedFilesToCheckForConflicts = isolationLevel match {
        case WriteSerializable if !currentTransactionInfo.metadataChanged =>
          winningCommitSummary.changedDataAddedFiles // don't conflict with blind appends
        case Serializable | WriteSerializable =>
          winningCommitSummary.changedDataAddedFiles ++ winningCommitSummary.blindAppendAddedFiles
        case SnapshotIsolation =>
          Seq.empty
      }

      val fileMatchingPartitionReadPredicates =
        getFirstFileMatchingPartitionPredicates(addedFilesToCheckForConflicts)

      if (fileMatchingPartitionReadPredicates.nonEmpty) {
        throw DeltaErrors.concurrentAppendException(
          winningCommitSummary.commitInfo,
          getTableNameOrPath,
          winningCommitVersion,
          getPrettyPartitionMessage(fileMatchingPartitionReadPredicates.get.partitionValues))
      }
    }
  }

  /**
   * Check if [[RemoveFile]] actions added by already committed transactions conflicts with files
   * read by the current transaction.
   */
  protected def checkForDeletedFilesAgainstCurrentTxnReadFiles(): Unit = {
    recordTime("checked-deletes") {
      // Fail if files have been deleted that the txn read.
      val readFilePaths = currentTransactionInfo.readFiles.map(
        f => f.path -> f.partitionValues).toMap
      val deleteReadOverlap = winningCommitSummary.removedFiles
        .find(r => readFilePaths.contains(r.path))
      if (deleteReadOverlap.nonEmpty) {
        val partitionOpt = getPrettyPartitionMessage(readFilePaths(deleteReadOverlap.get.path))
        throw DeltaErrors.concurrentDeleteReadException(
          winningCommitSummary.commitInfo,
          getTableNameOrPath,
          winningCommitVersion,
          partitionOpt)
      }
      if (winningCommitSummary.removedFiles.nonEmpty && currentTransactionInfo.readWholeTable) {
        throw DeltaErrors.concurrentDeleteReadException(
          winningCommitSummary.commitInfo,
          getTableNameOrPath,
          winningCommitVersion,
          partitionOpt = None)
      }
    }
  }

  /**
   * Check if [[RemoveFile]] actions added by already committed transactions conflicts with
   * [[RemoveFile]] actions this transaction is trying to add.
   */
  protected def checkForDeletedFilesAgainstCurrentTxnDeletedFiles(): Unit = {
    recordTime("checked-2x-deletes") {
      // Fail if a file is deleted twice.
      val deletedFilePaths = currentTransactionInfo.actions
        .collect { case r: RemoveFile => r.path -> r.partitionValues }
        .toMap
      val deleteOverlap = winningCommitSummary.removedFiles
        .find(r => deletedFilePaths.contains(r.path))
      if (deleteOverlap.nonEmpty) {
        val partitionOpt = getPrettyPartitionMessage(deletedFilePaths(deleteOverlap.get.path))
        throw DeltaErrors.concurrentDeleteDeleteException(
          winningCommitSummary.commitInfo,
          getTableNameOrPath,
          winningCommitVersion,
          partitionOpt)
      }
    }
  }

  /**
   * Checks if the winning transaction corresponds to some AppId on which current transaction
   * also depends.
   */
  protected def checkForUpdatedApplicationTransactionIdsThatCurrentTxnDependsOn(): Unit = {
    // Fail if the appIds seen by the current transaction has been updated by the winning
    // transaction i.e. the winning transaction have [[SetTransaction]] corresponding to
    // some appId on which current transaction depends on. Example - This can happen when
    // multiple instances of the same streaming query are running at the same time.
    if (winningCommitSummary.appLevelTransactions.exists(currentTransactionInfo.isConflict(_))) {
      throw DeltaErrors.concurrentTransactionException(winningCommitSummary.commitInfo)
    }
  }

  private lazy val currentTransactionIsReplaceTable: Boolean = currentTransactionInfo.op match {
    case _: DeltaOperations.ReplaceTable => true
    case _ => false
  }

  /**
   * Checks [[DomainMetadata]] to capture whether the current transaction conflicts with the
   * winning transaction at any domain.
   *     1. Accept the current transaction if its set of metadata domains do not overlap with the
   *        winning transaction's set of metadata domains.
   *     2. Otherwise, fail the current transaction unless each conflicting domain is associated
   *        with a table feature that defines a domain-specific way of resolving the conflict.
   */
  private def checkIfDomainMetadataConflict(): Unit = {
    if (!DomainMetadataUtils.domainMetadataSupported(currentTransactionInfo.protocol)) {
      return
    }
    val winningDomainMetadataMap =
      DomainMetadataUtils.extractDomainMetadatasMap(winningCommitSummary.actions)

    /**
     * Any new well-known domains that need custom conflict resolution need to add new cases in
     * below case match clause. E.g.
     * case MonotonicCounter(value), Some(MonotonicCounter(conflictingValue)) =>
     *   MonotonicCounter(Math.max(value, conflictingValue))
     */
    def resolveConflict(domainMetadataFromCurrentTransaction: DomainMetadata): DomainMetadata =
      (domainMetadataFromCurrentTransaction,
        winningDomainMetadataMap.get(domainMetadataFromCurrentTransaction.domain)) match {
        // No-conflict case.
        case (domain, None) => domain
        case (domain, _) if RowTrackingMetadataDomain.isSameDomain(domain) => domain
        case (_, Some(_)) =>
          // Any conflict not specifically handled by a previous case must fail the transaction.
          throw DeltaErrors.conflictingMetadataDomainException(
            domainMetadataFromCurrentTransaction.domain)
      }

    val mergedDomainMetadata = mutable.Buffer.empty[DomainMetadata]
    // Resolve physical [[DomainMetadata]] conflicts (fail on logical conflict).
    val updatedActions: Seq[Action] = currentTransactionInfo.actions.map {
      case domainMetadata: DomainMetadata =>
        val mergedAction = resolveConflict(domainMetadata)
        mergedDomainMetadata += mergedAction
        mergedAction
      case other => other
    }


    // For the REPLACE TABLE command, if domain metadata of a given domain is added for the first
    // time by the winning transaction, it may need to be marked as removed.
    val replaceTableRemoveNewDomainMetadataEnabled = spark.conf.get(
      DeltaSQLConf.DELTA_CONFLICT_DETECTION_ALLOW_REPLACE_TABLE_TO_REMOVE_NEW_DOMAIN_METADATA)
    val (finalUpdatedActions, finalMergedDomainMetadata) =
      if (replaceTableRemoveNewDomainMetadataEnabled && currentTransactionIsReplaceTable) {
        val (domainMetadataActions, nonDomainMetadataActions) =
          currentTransactionInfo.actions.partition(_.isInstanceOf[DomainMetadata])
        val updatedDomainMetadataActions = DomainMetadataUtils.handleDomainMetadataForReplaceTable(
          winningDomainMetadataMap.values.toSeq,
          domainMetadataActions.map(_.asInstanceOf[DomainMetadata]))
        ((nonDomainMetadataActions ++ updatedDomainMetadataActions), updatedDomainMetadataActions)
      } else {
        (updatedActions, mergedDomainMetadata)
      }

    currentTransactionInfo = currentTransactionInfo.copy(
      domainMetadata = finalMergedDomainMetadata.toSeq,
      actions = finalUpdatedActions)
  }

  /**
   * Metadata is recorded in the table schema on type changes. This includes the table version that
   * the change was made in, which needs to be updated when there's a conflict.
   */
  private def updateTypeWideningMetadata(): Unit = {
    if (!TypeWidening.isEnabled(currentTransactionInfo.protocol, currentTransactionInfo.metadata)) {
      return
    }
    val newActions = currentTransactionInfo.actions.map {
      case metadata: Metadata =>
        val updatedSchema = TypeWideningMetadata.updateTypeChangeVersion(
          schema = metadata.schema,
          fromVersion = winningCommitVersion,
          toVersion = winningCommitVersion + 1L)
        metadata.copy(schemaString = updatedSchema.json)
      case a => a
    }
    currentTransactionInfo = currentTransactionInfo.copy(actions = newActions)
  }

  /**
   * Checks whether the Row IDs assigned by the current transaction overlap with the Row IDs
   * assigned by the winning transaction. I.e. this function checks whether both the winning and the
   * current transaction assigned new Row IDs. If this the case, then this check assigns new Row IDs
   * to the new files added by the current transaction so that they no longer overlap.
   */
  private def reassignOverlappingRowIds(): Unit = {
    // The current transaction should only assign Row Ids if they are supported.
    val currentProtocol = currentTransactionInfo.protocol
    val currentMetadata = currentTransactionInfo.metadata
    if (!RowId.isSupported(currentProtocol)) return
    if (RowTracking.isSuspended(spark, currentMetadata)) return

    val readHighWaterMark = currentTransactionInfo.readRowIdHighWatermark

    // The winning transaction might have bumped the high water mark or not in case it did
    // not add new files to the table.
    val winningHighWaterMark = winningCommitSummary.actions.collectFirst {
      case RowTrackingMetadataDomain(domain) => domain.rowIdHighWaterMark
    }.getOrElse(readHighWaterMark)

    var highWaterMark = winningHighWaterMark
    val actionsWithReassignedRowIds = currentTransactionInfo.actions.flatMap {
      // We should only set missing row IDs and update the row IDs that were assigned by this
      // transaction, and not the row IDs that were assigned by an earlier transaction and merely
      // copied over to a new AddFile as part of this transaction. I.e., we should only update the
      // base row IDs that are larger than the read high watermark.
      case a: AddFile if !a.baseRowId.exists(_ <= readHighWaterMark) =>
        val newBaseRowId = highWaterMark + 1L
        highWaterMark += a.numPhysicalRecords.getOrElse {
          throw DeltaErrors.rowIdAssignmentWithoutStats
        }
        Some(a.copy(baseRowId = Some(newBaseRowId)))
      // The row ID high water mark will be replaced if it exists.
      case d: DomainMetadata if RowTrackingMetadataDomain.isSameDomain(d) => None
      case a => Some(a)
    }
    currentTransactionInfo = currentTransactionInfo.copy(
      // Add row ID high water mark at the front for faster retrieval.
      actions = RowTrackingMetadataDomain(highWaterMark).toDomainMetadata +:
        actionsWithReassignedRowIds,
      readRowIdHighWatermark = winningHighWaterMark)
  }

  /**
   * Reassigns default row commit versions to correctly handle the winning transaction.
   * Concretely:
   *  1. Reassigns all default row commit versions (of AddFiles in the current transaction) equal to
   *     the version of the winning transaction to the next commit version.
   *  2. Assigns all unassigned default row commit versions that do not have one assigned yet
   *     to handle the row tracking feature being enabled by the winning transaction.
   */
  private def reassignRowCommitVersions(): Unit = {
    if (!RowId.isSupported(currentTransactionInfo.protocol)) return
    if (RowTracking.isSuspended(spark, currentTransactionInfo.metadata)) return

    val newActions = currentTransactionInfo.actions.map {
      case a: AddFile if a.defaultRowCommitVersion.contains(winningCommitVersion) =>
        a.copy(defaultRowCommitVersion = Some(winningCommitVersion + 1L))

      case a: AddFile if a.defaultRowCommitVersion.isEmpty =>
        // A concurrent transaction has turned on support for Row Tracking.
        a.copy(defaultRowCommitVersion = Some(winningCommitVersion + 1L))

      case a => a
    }

    currentTransactionInfo = currentTransactionInfo.copy(actions = newActions)
  }

  /**
   * Adjust the current transaction's commit timestamp to account for the winning
   * transaction's commit timestamp. If this transaction newly enabled ICT, also update
   * the table properties to reflect the adjusted enablement version and timestamp.
   */
  private def resolveTimestampOrderingConflicts(): Unit = {
    if (!DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.fromMetaData(currentTransactionInfo.metadata)) {
      return
    }
      resolveTimestampOrderingConflictsWithICTEnablementResolution()
  }


  /**
   * Implements [[resolveTimestampOrderingConflicts]], handling the case where a DML transaction
   * retries over a concurrent ICT enablement commit, using graceful fallbacks instead of
   * throwing when inCommitTimestamp is absent.
   */
  private def resolveTimestampOrderingConflictsWithICTEnablementResolution(): Unit = {
    // There are three possible cases at this point based on which commits have an ICT timestamp:
    //   (1) Both winning and current have ICT: ICT was enabled before both transactions started.
    //       Note: two racing ICT enablements cannot both reach this point -- the losing one would
    //       fail with a protocolChangedException in checkProtocolCompatibility().
    //   (2) Winning has no ICT, current has ICT: the current transaction is the ICT enablement.
    //       The winning commit predates ICT, so we fall back to its file modification timestamp.
    //   (3) Winning has ICT, current has no ICT: the current transaction was prepared before ICT
    //       was enabled. A concurrent ICT enablement won the race, so the current transaction's
    //       commitInfo has no inCommitTimestamp; we fall back to its wall-clock timestamp.
    //
    // A fourth case -- neither has ICT -- is impossible. The guard above ensures ICT is enabled
    // in the current transaction's metadata, which is either the transaction's own or was
    // adopted from a winning commit by attemptToResolveMetadataConflicts(). In either case,
    // at least one of the two commits must carry an inCommitTimestamp.

    // Use the winning commit's ICT timestamp if available. If the winning commit predates ICT
    // (i.e. it has no inCommitTimestamp), fall back to its file timestamp as an approximation.
    val winningCommitTimestamp =
      winningCommitSummary.commitInfo
        .flatMap(_.inCommitTimestamp)
        .getOrElse(winningCommitSummary.commitFileTimestamp)
    // Use the ICT timestamp from CommitInfo if present. If the transaction was prepared before
    // ICT was enabled (e.g. a DML concurrent with an ICT enablement), fall back to the
    // wall-clock time recorded in CommitInfo. Math.max below ensures monotonicity regardless.
    val currentTransactionTimestamp =
      currentTransactionInfo.commitInfo.flatMap(_.inCommitTimestamp).getOrElse {
        currentTransactionInfo.commitInfo.map(_.getTimestamp).getOrElse {
          throw DeltaErrors.missingCommitInfo(InCommitTimestampTableFeature.name, "NEW_COMMIT")
        }
      }
    val currentTransactionCommitInfo = currentTransactionInfo.commitInfo.get
    val updatedCommitTimestamp = Math.max(currentTransactionTimestamp, winningCommitTimestamp + 1)
    val updatedCommitInfo =
      currentTransactionCommitInfo.copy(inCommitTimestamp = Some(updatedCommitTimestamp))
    currentTransactionInfo = currentTransactionInfo.copy(commitInfo = Some(updatedCommitInfo))
    val nextAvailableVersion = winningCommitVersion + 1L
    // The winning commit's Metadata action if present, otherwise the read snapshot's metadata.
    // This is an approximation of the metadata at winningCommitVersion: when the winning commit
    // has no metadata update, the read snapshot's metadata may be stale in multi-winner scenarios
    // where a prior winner updated metadata without this winning commit doing so.
    val priorMetadata = winningCommitSummary.metadataUpdates.headOption
      .getOrElse(currentTransactionInfo.readSnapshot.metadata)
    currentTransactionInfo.actions.collectFirst { case m: Metadata => m }
        .foreach { currentMetadata =>
      val updatedMetadataOpt = InCommitTimestampUtils.getUpdatedMetadataWithICTEnablementInfo(
        spark = spark,
        inCommitTimestamp = updatedCommitTimestamp,
        currentMetadataWithVersion =
          InCommitTimestampUtils.MetadataWithVersion(nextAvailableVersion, currentMetadata),
        priorMetadataWithVersion =
          InCommitTimestampUtils.MetadataWithVersion(winningCommitVersion, priorMetadata))
      updatedMetadataOpt.foreach { updatedMetadata =>
        currentTransactionInfo = currentTransactionInfo.copy(
          metadata = updatedMetadata,
          actions = currentTransactionInfo.actions.map {
            case _: Metadata => updatedMetadata
            case other => other
          })
      }
      val finalMetadata = updatedMetadataOpt.getOrElse(currentMetadata)
      if (DeltaConfigs.IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION.fromMetaData(finalMetadata)
          .contains(nextAvailableVersion)) {
        DeltaConfigs.IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP.fromMetaData(finalMetadata)
            .foreach { ts =>
          // Post-condition: CommitInfo.inCommitTimestamp and Metadata.enablementTimestamp are
          // updated through separate code paths above; this assert verifies they agree for the
          // ICT enablement commit. The guard `contains(nextAvailableVersion)` restricts the
          // check to the enablement commit itself -- any other transaction that writes a Metadata
          // action on an already-ICT-enabled table carries a historical enablementTimestamp from
          // a prior commit, which would make the assertion fail incorrectly without the guard.
          assert(ts == updatedCommitTimestamp,
            s"ICT enablementTimestamp $ts must equal inCommitTimestamp $updatedCommitTimestamp")
        }
      }
    }
  }

  /** A helper function for pretty printing a specific partition directory. */
  protected def getPrettyPartitionMessage(partitionValues: Map[String, String]): Option[String] = {
    val partitionColumns = currentTransactionInfo.partitionSchemaAtReadTime
    // Guard against null (e.g. RemoveFile written without extended metadata) and empty map
    // (e.g. RemoveFile for a non-partitioned file or written by a client that omits partition
    // values). Using getOrElse defensively also handles partially populated maps.
    if (partitionColumns.isEmpty || partitionValues == null || partitionValues.isEmpty) {
      None
    } else {
      Some(
        partitionColumns.map { field =>
          val value =
            partitionValues.getOrElse(DeltaColumnMapping.getPhysicalName(field), "null")
          s"${field.name}=$value"
        }.mkString("[", ", ", "]")
      )
    }
  }

  protected def getTableNameOrPath: String =
    currentTransactionInfo.readSnapshot.tableNameOrPath(currentTransactionInfo.catalogTable)

  protected def recordTime[T](phase: String)(f: => T): T = {
    val startTimeNs = System.nanoTime()
    val ret = f
    val timeTakenMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNs)
    timingStats += phase -> timeTakenMs
    ret
  }

  protected def recordTime(phase: String, timeTakenMs: Long) = {
    timingStats += phase -> timeTakenMs
  }

  protected def logMetrics(): Unit = {
    val totalTimeTakenMs = System.currentTimeMillis() - startTimeMs
    val timingStr = timingStats.keys.toSeq.sorted.map(k => s"$k=${timingStats(k)}").mkString(",")
    logInfo(log"[" + logPrefix + log"] Timing stats against " +
      log"${MDC(DeltaLogKeys.VERSION, winningCommitVersion)} " +
      log"[${MDC(DeltaLogKeys.TIME_STATS, timingStr)}, totalTimeTakenMs: " +
      log"${MDC(DeltaLogKeys.TIME_MS, totalTimeTakenMs)}]")
  }

  protected lazy val logPrefix: MessageWithContext = {
    def truncate(uuid: String): String = uuid.split("-").head
    log"[tableId=${MDC(DeltaLogKeys.TABLE_ID,
      truncate(initialCurrentTransactionInfo.readSnapshot.metadata.id))}," +
    log"txnId=${MDC(DeltaLogKeys.TXN_ID, truncate(initialCurrentTransactionInfo.txnId))}] "
  }
}

private[delta] object ConflictChecker extends DeltaLogging {
  /**
   * Returns an iterator that validates two `dataChange` invariants in one pass:
   *  - all [[AddFile]] and [[RemoveFile]] actions share a consistent value; and
   *  - every file action matches [[DeltaOperations.Operation.expectedFileDataChange]], when set.
   *
   * [[AddCDCFile]] is excluded because change-data-feed files always carry `dataChange = false`.
   * Each check is independently controlled by its corresponding commit-validation mode. A
   * violation is reported only once per invariant, and fatal mode throws on the first violation.
   *
   * When consistency validation is enabled and the commit carries a [[CommitInfo]] with a
   * [[CommitInfo.dataChange]], this also records whether that value matches the file actions.
   */
  def trackDataChange(
      spark: SparkSession,
      actions: Iterator[Action],
      deltaLog: DeltaLog,
      op: DeltaOperations.Operation,
      callerContext: String): Iterator[Action] = {
    val consistentMode = DeltaSQLConf.DataChangeValidationMode.consistentDataChangeMode(
      spark.sessionState.conf)
    val expectedMode = DeltaSQLConf.DataChangeValidationMode.expectedDataChangeMode(
      spark.sessionState.conf)
    val expectedDataChange = op.expectedFileDataChange

    val consistentCheckEnabled =
      consistentMode != DeltaSQLConf.DataChangeValidationMode.OFF
    val expectedCheckEnabled =
      expectedMode != DeltaSQLConf.DataChangeValidationMode.OFF &&
        expectedDataChange.isDefined

    if (!consistentCheckEnabled && !expectedCheckEnabled) return actions

    var firstDataChangeAction: Option[FileAction] = None
    var firstNoDataChangeAction: Option[FileAction] = None
    var inconsistentDataChangeReported = false
    var unexpectedDataChangeReported = false
    var commitInfoMismatchReported = false
    var declaredDataChange: Option[Boolean] = None

    def isCommitInfoDataChangeViolated(): Boolean =
      declaredDataChange.exists { declared =>
        (declared && firstNoDataChangeAction.isDefined) ||
          (!declared && firstDataChangeAction.isDefined) ||
          (!actions.hasNext && declared && firstDataChangeAction.isEmpty)
      }

    new Iterator[Action] {
      override def hasNext: Boolean = actions.hasNext
      override def next(): Action = {
        val action = actions.next()
        action match {
          case c: CommitInfo if consistentCheckEnabled =>
            declaredDataChange = c.dataChange
          case f: FileAction if consistentCheckEnabled && !f.isInstanceOf[AddCDCFile] =>
            if (f.dataChange) {
              if (firstDataChangeAction.isEmpty) firstDataChangeAction = Some(f)
            } else {
              if (firstNoDataChangeAction.isEmpty) firstNoDataChangeAction = Some(f)
            }
          case _ =>
        }
        if (consistentCheckEnabled && !inconsistentDataChangeReported &&
            firstDataChangeAction.isDefined && firstNoDataChangeAction.isDefined) {
          inconsistentDataChangeReported = true
          val message = "All FileActions in a single commit must share a consistent " +
            "dataChange value, but this commit mixes dataChange = true and " +
            "dataChange = false actions."
          recordDeltaEvent(
            deltaLog,
            "delta.commit.inconsistentDataChange",
            data = Map(
              "callerContext" -> callerContext,
              "operation" -> op.name,
              "operationParameters" -> op.jsonEncodedValues,
              "firstDataChangeAction" -> firstDataChangeAction,
              "firstNoDataChangeAction" -> firstNoDataChangeAction))
          if (consistentMode == DeltaSQLConf.DataChangeValidationMode.FATAL) {
            throw new IllegalStateException(message)
          }
        } else if (consistentCheckEnabled && !commitInfoMismatchReported &&
            isCommitInfoDataChangeViolated()) {
          commitInfoMismatchReported = true
          val declared = declaredDataChange.get
          recordDeltaEvent(
            deltaLog,
            "delta.commit.commitInfoDataChangeMismatch",
            data = Map(
              "callerContext" -> callerContext,
              "operation" -> op.name,
              "operationParameters" -> op.jsonEncodedValues,
              "declaredDataChange" -> declared,
              "derivedDataChange" -> firstDataChangeAction.isDefined,
              "firstDataChangeAction" -> firstDataChangeAction,
              "firstNoDataChangeAction" -> firstNoDataChangeAction))
        }

        action match {
          case f: FileAction if expectedCheckEnabled && !f.isInstanceOf[AddCDCFile] &&
              !unexpectedDataChangeReported && expectedDataChange.exists(_ != f.dataChange) =>
            unexpectedDataChangeReported = true
            val expected = expectedDataChange.get
            val error = DeltaErrors.unexpectedCommittedDataChange(
              op.name, f.getClass.getSimpleName, f.dataChange, expected)
            recordDeltaEvent(
              deltaLog,
              "delta.commit.unexpectedDataChange",
              data = Map(
                "callerContext" -> callerContext,
                "operation" -> op.name,
                "operationParameters" -> op.jsonEncodedValues,
                "actualDataChange" -> f.dataChange,
                "path" -> f.path))
            if (expectedMode == DeltaSQLConf.DataChangeValidationMode.FATAL) {
              throw error
            }
            logError(error.getMessage)
          case _ =>
        }
        action
      }
    }
  }

  /**
   * Returns an iterator that validates no duplicate file actions exist as it
   * streams. Checks: duplicate adds, duplicate removes, and same path+DV both
   * added and removed. Single pass, no materialization. Returns `actions`
   * unchanged when [[DeltaSQLConf.DELTA_DUPLICATE_ACTION_CHECK_ENABLED]] is off.
   *
   * This check is performed using AMT-aware object identity mode. In most cases,
   * using object identity or not doesn't influence outcome given actions comes
   * from the same snapshot. Some callers, e.g. conflict resolution, must pass
   * `true` for AMT compatibility.
   */
  def checkNoDuplicateActions(
      spark: SparkSession,
      actions: Iterator[Action],
      tableRoot: Path,
      useDVObjectIdentity: Boolean): Iterator[Action] = {
    if (!spark.conf.get(DeltaSQLConf.DELTA_DUPLICATE_ACTION_CHECK_ENABLED)) return actions
    val addPaths = mutable.Map.empty[String, Option[String]]
    val removePaths = mutable.Map.empty[String, Option[String]]
    def dvIdOf(fileAction: FileAction): Option[String] =
      Option(fileAction.deletionVector).map(_.uniqueId(tableRoot, useDVObjectIdentity))
    def pathAndDVString(path: String, dvIdOpt: Option[String]): String = {
      dvIdOpt.map(dvId => s"$path DV $dvId").getOrElse(path)
    }
    def failDuplicate(
      actionType: String, path: String,
      addingDVId: Option[String],
      existingDVId: Option[String]): Unit = {
      throw DeltaErrors.duplicateActionCheckFailed(
        actionType,
        pathAndDVString(path, addingDVId),
        pathAndDVString(path, existingDVId))
    }
    actions.map { action =>
      action match {
        case add: AddFile =>
          val dvId = dvIdOf(add)
          addPaths.put(add.path, dvId).foreach { existingDVId =>
            failDuplicate("add", add.path, dvId, existingDVId)
          }
          // Check add/remove overlap inline.
          removePaths.get(add.path).foreach { removeDVId =>
            if (dvId == removeDVId) {
              failDuplicate("add/remove", add.path, dvId, removeDVId)
            }
          }
        case remove: RemoveFile =>
          val dvId = dvIdOf(remove)
          removePaths.put(remove.path, dvId).foreach { existingDVId =>
            failDuplicate("remove", remove.path, dvId, existingDVId)
          }
          // Check add/remove overlap inline.
          addPaths.get(remove.path).foreach { addDVId =>
            if (dvId == addDVId) {
              failDuplicate("add/remove", remove.path, addDVId, dvId)
            }
          }
        case _ =>
      }
      action
    }
  }
}

/**
 * The concurrently-added files a conflict check tests against the current transaction's reads,
 * as the DataFrames its probes need. Built lazily on first use and shared by every probe.
 *
 * @param toDF builds a DataFrame of [[AddFile]]s from a group of files.
 */
private[delta] class ConflictCandidateFiles(
    val files: Seq[AddFile],
    batchSize: Int,
    toDF: Seq[AddFile] => DataFrame) {
  lazy val all: DataFrame = toDF(files)
  // The files form a local relation, whose filters the optimizer evaluates over every row before
  // applying a limit, so `head(1)` alone does not stop early. Bounded batches let a probe stop at
  // the first batch that holds a conflicting file. The groups are memoized before `toDF` runs, so
  // a `toDF` failure is retried for the same group by the next probe instead of skipping it.
  lazy val batches: LazyList[DataFrame] =
    files.grouped(batchSize).to(LazyList).map(toDF)
}
