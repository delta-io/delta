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

package org.apache.spark.sql.delta.amt

import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.delta.{DeltaFileProviderUtils, DeltaLog, RangedSingleCommit}
import org.apache.spark.sql.delta.RowId.RowTrackingMetadataDomain
import org.apache.spark.sql.delta.actions.{Action, AddFile, BackReference, Checkpoint, ContentRoot, DomainMetadata, FileAction, InMemoryLogReplay, Metadata, Protocol, RemoveFile, SetTransaction, SidecarType}
import org.apache.spark.sql.delta.actions.FileAction.UniqueFileActionTuple
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.FileNames
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.sql.SparkSession

/**
 * Writes an *incremental* AMT on top of an existing AMT without rewriting a single existing leaf.
 *
 * The new root is built from three parts:
 *   [        Part-1        ][             Part-2              ][      Part-3      ]
 *   [       old AMT        ][ -- log commits / minor          ][ this commit's    ]
 *   [       root           ][    compactions after it --      ][ actions          ]
 *
 * Algorithm:
 * - Take [[DataEntry]] from old root (part-1) + logCommits since then until attemptVersion
 *   (part-2) + commitActions that we want to commit (part-3) -- the logReplay of above becomes
 *   [[DataEntry]]s for the new AMT root.
 * - The previous tree's leaves ([[DataManifestEntry]]s) are carried forward by pointer.
 * - The [[AddFile]] / [[RemoveFile]] actions from part-2 / part-3 that have backreferences
 *   contribute towards MDVs for existing leafs.
 * - Tombstones:
 *   - The RemoveFile from the current proposed commit (part-3) contributes for CDF.
 *   - The one with backreferences contributes to deleted_positions / replaced_positions on the
 *     [[DataManifestEntry]] corresponding to existing leafs.
 *   - The one without backreferences contributes to a tombstone [[DataEntry]] in the new root /
 *     spilled leaves.
 * - If the root crosses the maxEntriesPerLeaf threshold, live [[DataEntry]]s / tombstone
 *   [[DataEntry]]s are spilled to a new leaf.
 *
 * [[DataEntry]] tracking.status is set to reflect THIS commit's CDF: only this commit's own actions
 * contribute ADDED (inserts), DELETED (deletes), and REPLACED + MODIFIED (updates -- the prior and
 * new copies of a re-added file). A file carried forward untouched is EXISTING and contributes no
 * CDF. Window (intermediate) commits already emitted their CDF, so their files carry forward as
 * EXISTING, not re-attributed to this commit.
 *
 * [[DataManifestEntry]] tracking.status state transitions (re-derived on every carry-forward to a
 * new AMT, from the masking the leaf gains that commit -- prior live status does not matter):
 * - A new leaf is always born ADDED, whether it holds spilled live [[DataEntry]]s or only spilled
 *   tombstones (a tombstone-only leaf holds no live file, but is still born ADDED).
 * - ADDED ->
 *   - EXISTING -- the leaf still holds a live file and gains no new masking this commit.
 *   - MODIFIED -- this commit masks some, but not all, of its live entries.
 *   - DELETED  -- the leaf holds no live file: this commit masks its last live entry, or it only
 *     ever held tombstones; the pointer becomes a tombstone.
 * - EXISTING ->
 *   - EXISTING / MODIFIED / DELETED -- same rule as ADDED, from this commit's masking.
 * - MODIFIED ->
 *   - MODIFIED / EXISTING / DELETED -- same rule as ADDED, from this commit's masking.
 * - DELETED is terminal: the tombstone pointer is emitted once, then dropped from the next AMT.
 */
class IncrementalAMTWriter(spark: SparkSession, deltaLog: DeltaLog) extends DeltaLogging {

  private def entriesPerLeaf: Int =
    spark.sessionState.conf.getConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF)

  private val hadoopConf = deltaLog.newDeltaHadoopConf()
  private val tableRoot = deltaLog.dataPath
  // Always use object identity for AMT tables here.
  private val useDeletionVectorObjectIdentity = true
  private val fs = tableRoot.getFileSystem(hadoopConf)
  private val metadataDir = FileNames.amtMetadataDirPath(tableRoot)

  /**
   * Materializes the incremental manifest for `attemptVersion` and returns the inline
   * [[Checkpoint]] write result plus its metrics.
   *
   * @param oldAMTActionsProvider     provider for the previous AMT (version, root files, leaves,
   *                                  inline state); loaded once at the start of this write.
   * @param intermediateLogCommits    the commit log files written after the old AMT and up to the
   *                                  last committed version (the window between the old AMT and
   *                                  this commit), in commit order.
   * @param attemptVersion            the version this commit targets.
   * @param actionsToCommit           this commit's actions (empty for a deferred OPTIMIZE
   *                                  CHECKPOINT).
   * @param snapshotId                random ID of the transaction generating this AMT tree.
   * @param trigger                   trigger name recorded in metrics.
   * @param minSetTransactionRetentionTimestamp the txn retention cutoff of the metadata at
   *                                  attemptVersion; set transactions last updated at or before
   *                                  it, or with no `lastUpdated`, are dropped from the new
   *                                  checkpoint, as a full rewrite at that version drops them.
   *                                  None keeps every txn.
   */
  def writeIncremental(
      oldAMTActionsProvider: BaseAMTActionsProvider,
      intermediateLogCommits: Seq[FileStatus],
      attemptVersion: Long,
      actionsToCommit: Seq[Action],
      snapshotId: Long,
      trigger: String,
      minSetTransactionRetentionTimestamp: Option[Long] = None): AMTWriteResult = {
    val startNanos = System.nanoTime()
    val oldAMT = oldAMTActionsProvider.load()
    val oldAMTVersion = oldAMT.version

    // ---- Step 0: validate the window is contiguous and lines up with our assumptions. ----
    // The intermediate commits after the old AMT must contiguously cover
    // [oldAMTVersion + 1, attemptVersion) with no holes.
    assertWindowCoversRange(intermediateLogCommits, oldAMTVersion, attemptVersion)

    // ---- Step 1: gather the actions of all three parts and process them. ----
    // 1.a: old AMT root -- its live root-resident files. Leaf-resident files are NOT read here.
    val fileActionsFromOldRoot = oldAMT.fileActionsFromRoot
    // 1.b: the log commits / minor compactions committed after the old AMT, read in parallel (the
    // MinorCompactionHook primitive). Each segment delta file becomes a RangedSingleCommit with its
    // start and end version, so that compacted deltas can be replayed correctly.
    val windowCommits = intermediateLogCommits.map(RangedSingleCommit(deltaLog, _))
    val actionsFromDeltas =
      DeltaFileProviderUtils.parallelReadAndParseDeltaFilesAsSeq(spark, windowCommits.map(_.commit))
    // 1.a (cont.): the old AMT's non-content state (protocol, metadata, setTxns, domainMetadata).
    // A kind (txn, spillable domain metadata) that no window commit and not this commit touched
    // may reference the old checkpoint's sidecars again unread (see planReuse); every other kind
    // seeds the replay with its full old set, the inline entries plus the entries of its
    // sidecars read here on the driver, and is written afresh.
    // Note: We are collecting all non-content actions from sidecars on driver. For non-amt
    // tables, we already do this when a user access any domain metadata or set transaction.
    val reusePlan = AMTNonContentSidecarWriter.planReuse(
      spark, oldAMT, actionsFromDeltas.iterator.flatten ++ actionsToCommit.iterator)
    val oldSidecarTxns = reusePlan.reusedTxnSidecars match {
      case Some(_) => Seq.empty[SetTransaction]
      case None =>
        AMTNonContentSidecarReader.readTxnSidecars(deltaLog, oldAMT.nonContentSidecars)
    }
    val oldSidecarDomainMetadata = reusePlan.reusedDomainMetadataSidecars match {
      case Some(_) => Seq.empty[DomainMetadata]
      case None =>
        AMTNonContentSidecarReader.readDomainMetadataSidecars(deltaLog, oldAMT.nonContentSidecars)
    }
    // Each key of the old checkpoint is inline or in exactly one sidecar. A duplicated key makes
    // the old state ambiguous (the replay would keep whichever entry it sees last, which can be
    // an older txn version), so the commit fails instead of writing a new checkpoint from it.
    // Only the kinds read here are checked: a reused kind is not read, and planReuse reuses a kind
    // only when none of its spillable entries are inline.
    if (oldAMT.nonContentSidecars.nonEmpty) {
      assertNoDuplicateKeys(SidecarType.Type.Txn, oldAMTVersion,
        (oldAMT.inlineSetTransactions ++ oldSidecarTxns).map(_.appId))
      assertNoDuplicateKeys(SidecarType.Type.DomainMetadata, oldAMTVersion,
        (oldAMT.inlineDomainMetadatas ++ oldSidecarDomainMetadata).map(_.domain))
    }
    val nonContentFromOldCheckpoint: Seq[Action] =
      Seq[Action](oldAMT.protocol, oldAMT.metadata) ++
        oldAMT.inlineSetTransactions ++ oldSidecarTxns ++
        oldAMT.inlineDomainMetadatas ++ oldSidecarDomainMetadata
    // 1.c: this commit attempt's own actions (actionsToCommit).
    val processedActions = new ProcessedActions(
      oldAMTVersion = oldAMTVersion,
      oldRootAdds = fileActionsFromOldRoot,
      nonContentFromOldCheckpoint = nonContentFromOldCheckpoint,
      windowCommits = windowCommits,
      windowCommitActions = actionsFromDeltas,
      attemptVersion = attemptVersion,
      actionsToCommit = actionsToCommit,
      tableRoot = tableRoot,
      useDeletionVectorObjectIdentity = useDeletionVectorObjectIdentity,
      minSetTransactionRetentionTimestamp = minSetTransactionRetentionTimestamp)

    // ---- Step 2: carry the old leaf pointers forward, patching MDV + CDF positions. ----
    val (carriedLeafPointers, leafPositions) =
      carryForwardLeaves(
        oldAMT.allLeafs,
        oldAMTVersion,
        processedActions.mdvSupersededBackrefs,
        processedActions.cdfDeletedBackrefs,
        processedActions.cdfReplacedBackrefs,
        snapshotId)

    // ---- Step 3: build the root DATA entries (with per-file status). ----
    // 3.a: live files -- classify each by whether THIS commit changed it:
    // - ADDED if inserted by this commit (not live before it).
    // - MODIFIED if replaced (re-added under a new DV) this commit.
    // - else EXISTING -- carried from the old root, or a window (intermediate) commit, whose own
    //   CDF already fired, so this commit proposes no change to it.
    val liveAddFiles = processedActions.liveAddFiles
    // A re-add of a file already live before this commit (carries a leaf back reference, or its key
    // is in the pre-commit live set; not a replace) is a metadata-only refresh: it stays EXISTING
    // and its old leaf slot is MDV-masked (ProcessedActions asserts the re-add invariants).
    def trackingForLiveAdd(add: AddFile): Tracking = {
      if (processedActions.replacedPaths.contains(add.path)) {
        AMTWriteHelper.modifiedTrackingForDataEntry()
      } else if (add.backReference.isDefined ||
          processedActions.preCommitLiveKeys.contains(
            add.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity))) {
        AMTWriteHelper.existingTrackingForDataEntry()
      } else {
        AMTWriteHelper.addedTrackingForDataEntry()
      }
    }
    val liveEntries =
      liveAddFiles.map(add => DataEntry.fromAddFile(add, trackingForLiveAdd(add), tableRoot))
    // 3.b: root remove entries (for CDF) -- this commit's net-removed no-backref files, built from
    // the matching AddFile (old root + window) so CDF gets full stats.
    val removeEntries = buildRootRemoveEntries(
      processedActions.cdfNoBackrefRemoves, liveAddFiles, processedActions.rootAndWindowAdds,
      processedActions.commitAddedPaths)

    // The version the tree describes: an inline commit describes itself; a deferred OPTIMIZE
    // CHECKPOINT (no user actions) describes the last committed version (attemptVersion - 1).
    val contentTreeVersion =
      if (actionsToCommit.isEmpty) attemptVersion - 1 else attemptVersion
    val firstRowIdForNewLeaves = AMTWriteHelper.firstRowIdAfter(
      processedActions.domainMetadatas.collectFirst {
        case RowTrackingMetadataDomain(domain) => domain.rowIdHighWaterMark
      })
    val newLeafTracking = AMTWriteHelper.NewLeafTracking(
      contentTreeVersion = contentTreeVersion,
      snapshotId = snapshotId,
      firstRowId = firstRowIdForNewLeaves)

    // ---- Step 4: spill entries into new leaves if the root would exceed the per-leaf cap. ----
    val fixedRootCount = carriedLeafPointers.size
    val (rootLiveEntries, rootRemoveEntries, spilledLeafPointers) =
      spillIfNeeded(liveEntries, removeEntries, fixedRootCount,
        processedActions.postCommitMetadata, processedActions.postCommitProtocol,
        newLeafTracking)
    val allLeafPointers = carriedLeafPointers ++ spilledLeafPointers

    // ---- Step 5: write the new root. The post-commit metadata and protocol shape the persisted
    // manifest schema (the Iceberg partition struct and the typed per-column content stats), so
    // every manifest write needs them.
    val rootRows =
      allLeafPointers.map(_.wrap) ++
        rootLiveEntries.map(_.wrap) ++
        rootRemoveEntries.map(_.wrap)
    val writtenRoot = AMTWriteHelper.writeRoot(
      spark, fs, hadoopConf, tableRoot, metadataDir, processedActions.postCommitMetadata,
      processedActions.postCommitProtocol, rootRows,
      version = contentTreeVersion)

    // ---- Step 6: generate the Checkpoint action. ----
    // An incremental rewrite carries forward the previous tree's last-full-rewrite marker.
    val lastFullRewriteVersion =
      oldAMT.lastManifestCommitWithFullRewrite.getOrElse(contentTreeVersion)
    val contentRoot = ContentRoot(
      path = writtenRoot.contentRoot.path,
      sizeInBytes = writtenRoot.contentRoot.sizeInBytes,
      version = contentTreeVersion,
      isIncremental = true,
      lastManifestCommitWithFullRewrite = lastFullRewriteVersion,
      numLeaves = allLeafPointers.size.toLong,
      numRootEntries = rootRows.size.toLong)
    // Split the post-commit non-content state into inline entries and sidecars.
    val nonContent = AMTWriteHelper.writeNonContentSidecarsIfNeeded(
      spark = spark,
      deltaLog = deltaLog,
      postCommitProtocol = processedActions.postCommitProtocol,
      contentRootVersion = contentTreeVersion,
      contentRootVersionSetTxns = processedActions.transactions,
      contentRootVersionDomainMetadata = processedActions.domainMetadatas,
      reusePlan = reusePlan)
    val checkpoint = Checkpoint(
      version = contentTreeVersion,
      contentRoot = contentRoot,
      protocol = processedActions.postCommitProtocol,
      metaData = processedActions.postCommitMetadata,
      domainMetadata = nonContent.inlineDomainMetadata,
      txns = nonContent.inlineTxns,
      sidecars = nonContent.sidecars)
    val numOldLeavesUpdated = carriedLeafPointers.count(p =>
      leafPositions.newMDVPositionsByLeaf.getOrElse(p.location, Set.empty[Int]).nonEmpty)
    // Per-status breakdown over every leaf pointer in the new tree (carried + newly spilled).
    val leavesByStatus = allLeafPointers.groupBy(_.tracking.status).map {
      case (status, ps) => status -> ps.size
    }
    val numStaleDeletedLeavesDropped =
      oldAMT.allLeafs.count(_.tracking.status == Tracking.Status.Deleted)
    def positionCount(byLeaf: Map[String, Set[Int]]): Int = byLeaf.valuesIterator.map(_.size).sum
    // Per-status breakdown over the new tree's root-resident DATA entries (live + remove entries).
    val rootEntriesByStatus = (rootLiveEntries ++ rootRemoveEntries)
      .groupBy(_.tracking.status).map { case (status, es) => status -> es.size }
    val incrementalWriteMetrics = IncrementalAMTWriteMetrics(
      numIntermediateCommits = intermediateLogCommits.size,
      numOldLeavesUpdated = numOldLeavesUpdated,
      numOldLeavesUntouched = carriedLeafPointers.size - numOldLeavesUpdated,
      numNewLeaves = spilledLeafPointers.size,
      numRootEntriesAddedStatus = rootEntriesByStatus.getOrElse(Tracking.Status.Added, 0),
      numRootEntriesExistingStatus = rootEntriesByStatus.getOrElse(Tracking.Status.Existing, 0),
      numRootEntriesModifiedStatus = rootEntriesByStatus.getOrElse(Tracking.Status.Modified, 0),
      numRootEntriesReplacedStatus = rootEntriesByStatus.getOrElse(Tracking.Status.Replaced, 0),
      numRootEntriesDeletedStatus = rootEntriesByStatus.getOrElse(Tracking.Status.Deleted, 0),
      numLeafMdvBitsAdded = positionCount(leafPositions.newMDVPositionsByLeaf),
      numLeafDeleteCDFBitsAdded = positionCount(leafPositions.deleteCDFPositionByLeaf),
      numLeafReplaceCDFBitsAdded = positionCount(leafPositions.replaceCDFPositionByLeaf),
      numLeavesAddedStatus = leavesByStatus.getOrElse(Tracking.Status.Added, 0),
      numLeavesExistingStatus = leavesByStatus.getOrElse(Tracking.Status.Existing, 0),
      numLeavesModifiedStatus = leavesByStatus.getOrElse(Tracking.Status.Modified, 0),
      numLeavesDeletedStatus = leavesByStatus.getOrElse(Tracking.Status.Deleted, 0),
      numStaleDeletedLeavesDropped = numStaleDeletedLeavesDropped)
    val numRootLiveDataEntries = Tracking.Status.liveEntryStatuses.toSeq
      .map(status => rootEntriesByStatus.getOrElse(status, 0)).sum.toLong
    val numRootTombstoneDataEntries = Tracking.Status.tombstoneEntryStatuses.toSeq
      .map(status => rootEntriesByStatus.getOrElse(status, 0)).sum.toLong
    val metric = SingleAMTWriteMetrics(
      trigger = trigger,
      // This writer only ever produces an incremental tree.
      incremental = true,
      materializeDurationMs = NANOSECONDS.toMillis(System.nanoTime() - startNanos),
      contentRoot = checkpoint.contentRoot,
      numRootLiveDataEntries = numRootLiveDataEntries,
      numRootTombstoneDataEntries = numRootTombstoneDataEntries,
      leaves = allLeafPointers,
      numSetTransactions = nonContent.numSetTransactions,
      numDomainMetadata = nonContent.numDomainMetadata,
      incrementalWriteMetrics = Some(incrementalWriteMetrics))
      .withNonContentSidecarMetrics(nonContent)
      .withOldSidecarsWithoutCountTag(oldAMT.nonContentSidecars)
    AMTWriteResult(
      contentRootVersion = contentTreeVersion,
      checkpoint = checkpoint,
      rootInfo = new AMTRootInfo(allLeafPointers, writtenRoot.cachedRows),
      includeActionsInCommitJson = true,
      amtWriteMetrics = metric)
  }

  /**
   * Carries the previous tree's leaf pointers forward. Three differently-scoped decisions apply
   * per pointer:
   *   - a pointer the previous AMT already marked DELETED is dropped, not carried forward: it was
   *     kept only to emit that commit's CDF, and re-emitting it here would produce wrong CDF;
   *   - `manifest_info.dv` (MDV, masking) accumulates ALL leaf positions removed since the old AMT
   *     (`mdvRemoves` = window + commit), so the reader hides every entry deleted since the last
   *     full tree; and
   *   - `tracking.{deleted_positions / replaced_positions}` (CDF) is RESET to just THIS commit's
   *     removed positions -- a window remove already emitted its CDF in its own commit, and the
   *     old pointer's stale positions must not carry forward, so this is cleared on every pointer
   *     and re-set only for leaves this commit touched.
   * Leaf parquet files are never re-read or rewritten.
   *
   * Returns the carried-forward pointers and an [[MDVAndCDFPositions]] that has been set per-leaf.
   */
  private def carryForwardLeaves(
      oldLeaves: Seq[DataManifestEntry],
      oldAMTVersion: Long,
      mdvSupersededBackrefs: Seq[BackReference],
      cdfDeletedBackrefs: Seq[BackReference],
      cdfReplacedBackrefs: Seq[BackReference],
      snapshotId: Long)
      : (Seq[DataManifestEntry], MDVAndCDFPositions) = {
    // A (leaf, position) can be superseded multiple times, e.g. a leaf file removed, re-added and
    // removed again. We use a Set to dedupe the positions so the count matches the number of bits
    // gained by the MDV or CDF bitmap.
    def positionsByLeaf(backrefs: Seq[BackReference]): Map[String, Set[Int]] =
      backrefs.map(br => br.manifest -> br.pos)
        .groupBy(_._1).map { case (leaf, pairs) => leaf -> pairs.map(_._2).toSet }
    val newMDVPositionsByLeaf = positionsByLeaf(mdvSupersededBackrefs)
    val deletedPositionsByLeaf = positionsByLeaf(cdfDeletedBackrefs)
    val replacedPositionsByLeaf = positionsByLeaf(cdfReplacedBackrefs)
    val carriedLeaves = oldLeaves.filter(_.tracking.status != Tracking.Status.Deleted)
    // Leaves from other engines can hold both live files and tombstones. Log how often they
    // reach this writer.
    val numMixedLeaves = carriedLeaves.count { leaf =>
      leaf.manifest_info.liveFilesCount > 0 && leaf.manifest_info.tombstoneFilesCount > 0
    }
    if (numMixedLeaves > 0) {
      recordDeltaEvent(
        deltaLog,
        opType = AMTUsageLogs.INCREMENTAL_WRITE_MIXED_LEAVES_CARRIED,
        data = Map(
          "oldAMTVersion" -> oldAMTVersion,
          "numMixedLeaves" -> numMixedLeaves,
          "numCarriedLeaves" -> carriedLeaves.size))
    }
    // This writer masks positions only in the live leaves of the base tree. A back reference to
    // any other leaf manifest masks nothing, so its file stays live in this tree and every later
    // tree.
    val leavesNotInBaseTree = newMDVPositionsByLeaf.keySet -- carriedLeaves.map(_.location)
    if (leavesNotInBaseTree.nonEmpty) {
      AMTUtils.failWithLogging(
        opTypeSuffix = AMTUsageLogs.ALERT_BACK_REFERENCE_NOT_IN_BASE_TREE,
        message = s"Back references name ${leavesNotInBaseTree.size} leaf manifests that are " +
          s"not live leaves of the base tree with contentRootVersion $oldAMTVersion of table " +
          s"$tableRoot: ${leavesNotInBaseTree.toSeq.sorted.take(10).mkString(", ")}",
        deltaLog = deltaLog,
        data = Map(
          "oldAMTVersion" -> oldAMTVersion,
          "numLeavesNotInBaseTree" -> leavesNotInBaseTree.size))
    }
    val pointers = carriedLeaves.map { pointer =>
      val newMdvPositions =
        newMDVPositionsByLeaf.getOrElse(pointer.location, Set.empty[Int]).toSeq
      val deletedPositions =
        deletedPositionsByLeaf.getOrElse(pointer.location, Set.empty[Int]).toSeq
      val replacedPositions =
        replacedPositionsByLeaf.getOrElse(pointer.location, Set.empty[Int]).toSeq
      carryForwardOneLeaf(
        pointer, newMdvPositions, deletedPositions, replacedPositions, snapshotId)
    }
    (pointers,
      MDVAndCDFPositions(newMDVPositionsByLeaf, deletedPositionsByLeaf, replacedPositionsByLeaf))
  }

  // Visible for testing.
  private[amt] def carryForwardOneLeaf(
      pointer: DataManifestEntry,
      newMdvPositions: Seq[Int],
      deletedPositions: Seq[Int],
      replacedPositions: Seq[Int],
      snapshotId: Long): DataManifestEntry = {
    // The file counts in manifest_info describe the leaf when it was initially created. They are
    // not updated when the leaf is carried forward; only its manifest deletion vector can grow.
    // This writer creates each leaf with only live files or only tombstones, but the V4 spec
    // allows a leaf to hold both, and other engines write such leaves (e.g. Iceberg after a
    // delete + insert).
    val liveFileCount = pointer.manifest_info.liveFilesCount
    val tombstoneFileCount = pointer.manifest_info.tombstoneFilesCount
    AMTUtils.invariantCheckWithLogging(
      checkInvariant = newMdvPositions.isEmpty || liveFileCount > 0,
      opTypeSuffix = AMTUsageLogs.ALERT_MDV_WITHOUT_LIVE_FILES,
      message = s"Leaf ${pointer.location} holds no live file but gained new MDV positions.",
      deltaLog = deltaLog,
      data = Map(
        "leafLocation" -> pointer.location,
        "liveFileCount" -> liveFileCount,
        "tombstoneFileCount" -> tombstoneFileCount,
        "newMdvPositionCount" -> newMdvPositions.size))
    val (tracking, manifestInfo) =
      if (liveFileCount == 0) {
        // A carried leaf with no live file -- a tombstone-only leaf born ADDED last commit --
        // decays to DELETED so the next AMT drops it.
        AMTWriteHelper.deletedTrackingForCarriedLeaf(pointer, snapshotId)
      } else {
        // The leaf holds live files, and maybe tombstones from another engine. Its MDV masks only
        // live files, so the MDV cardinality counts the masked live files.
        val mdvCardinality = pointer.manifest_info.dvCardinality
        AMTUtils.invariantCheckWithLogging(
          checkInvariant = mdvCardinality <= liveFileCount,
          opTypeSuffix = AMTUsageLogs.ALERT_MDV_EXCEEDS_LIVE_FILES,
          message = s"Leaf ${pointer.location} has an MDV that masks $mdvCardinality entries " +
            s"but holds only $liveFileCount live files.",
          deltaLog = deltaLog,
          data = Map(
            "leafLocation" -> pointer.location,
            "liveFileCount" -> liveFileCount,
            "tombstoneFileCount" -> tombstoneFileCount,
            "mdvCardinality" -> mdvCardinality))
        // Mark the leaf as DELETED if any of below is true:
        // a) this commit masks its last live files (with newMdvPositions) OR
        // b) an earlier commit masked every live file but left the leaf live. This writer does
        //    not do that, but other engines can.
        if (newMdvPositions.nonEmpty) {
          // The MDV grew this commit: MODIFIED, or DELETED once every live entry is masked.
          AMTWriteHelper.modifiedOrDeletedTrackingForLeaf(
            pointer, newMdvPositions, deletedPositions, replacedPositions, snapshotId)
        } else if (mdvCardinality == liveFileCount) {
          AMTWriteHelper.deletedTrackingForCarriedLeaf(pointer, snapshotId)
        } else {
          // Untouched leaf (no new MDVs) that still holds live files: carry it forward EXISTING.
          AMTWriteHelper.existingTrackingForLeaf(pointer)
        }
      }
    pointer.copy(manifest_info = manifestInfo, tracking = tracking)
  }

  /**
   * Builds root-resident entries for THIS commit's net-removed no-backref files, so Change Data
   * Feed can recover them. (Window actions already emitted their CDF in their own commits, so they
   * are not passed here.)
   *   - Each entry is built from the removed file's `AddFile` (found among root + window adds) --
   *     NOT from the sparse `RemoveFile` -- so it carries full stats / DV.
   *   - A `RemoveFile` for a file ALSO re-added this commit under a new DV yields a REPLACED
   *     `DataEntry` (its prior state).
   *   - A `RemoveFile` with no matching re-add for the same path (no DV change -- the full
   *     `(path, dv)` pair is removed) yields a DELETED `DataEntry`.
   */
  private def buildRootRemoveEntries(
      withoutBackrefRemoves: Seq[RemoveFile],
      liveAdds: Seq[AddFile],
      rootAndWindowAdds: Seq[AddFile],
      commitAddedPaths: Set[String]): Seq[DataEntry] = {
    if (withoutBackrefRemoves.isEmpty) return Seq.empty
    val liveKeys: Set[UniqueFileActionTuple] =
      liveAdds.iterator
        .map(_.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity))
        .toSet
    // AddFile lookup from root + window: the removed file's add predates this commit (a replace
    // re-adds the same path under a new DV -- a distinct key -- so this still finds the prior add).
    val addByKey: Map[UniqueFileActionTuple, AddFile] =
      rootAndWindowAdds
        .map(a => a.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity) -> a)
        .toMap
    withoutBackrefRemoves.map { r =>
      val removeKey = r.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity)
      // Two invariants a no-backref remove must satisfy (it targets a root-resident or
      // window-added file, never a leaf); violating either means a corrupt tree:
      //   - it is net-removed, so its (path, dv) is absent from the live set (a still-live key
      //     means a malformed add + remove of the same key in one commit); and
      //   - its originating add is present among root + window adds.
      AMTUtils.invariantCheckWithLogging(
        checkInvariant = !liveKeys.contains(removeKey),
        opTypeSuffix = AMTUsageLogs.ALERT_NO_BACKREF_REMOVE_STILL_LIVE,
        message =
          s"Net-removed no-backref file ${r.path} (key $removeKey) is still in the live set; " +
            "a file cannot be both removed and live in the same commit.",
        deltaLog = deltaLog,
        data = Map("filePath" -> r.path, "removeKey" -> removeKey.toString))
      AMTUtils.invariantCheckWithLogging(
        checkInvariant = addByKey.contains(removeKey),
        opTypeSuffix = AMTUsageLogs.ALERT_NO_BACKREF_REMOVE_MISSING_ADD,
        message = s"No originating AddFile for net-removed no-backref file ${r.path} (key " +
          s"$removeKey); cannot build its CDF root entry.",
        deltaLog = deltaLog,
        data = Map("filePath" -> r.path, "removeKey" -> removeKey.toString))
      val priorAddFile = addByKey(removeKey)
      val tracking =
        if (commitAddedPaths.contains(r.path)) AMTWriteHelper.replacedTrackingForDataEntry()
        else AMTWriteHelper.removedTrackingForDataEntry()
      // scalastyle:off removeFile // This calls a DataEntry factory, not a RemoveFile constructor.
      DataEntry.fromRemoveFile(priorAddFile, r, tracking, tableRoot)
      // scalastyle:on removeFile
    }
  }

  /**
   * If the root would exceed `entriesPerLeaf` (carried pointers + live entries + remove entries),
   * moves whole `entriesPerLeaf`-sized batches into new leaves until the root's row count fits --
   * live entries first, then remove (DELETED / REPLACED) entries. Each spill adds one leaf pointer
   * to the fixed root count. Returns the live entries and remove entries that remain root-resident,
   * plus the pointers for any new leaves.
   */
  private def spillIfNeeded(
      liveEntries: Seq[DataEntry],
      removeEntries: Seq[DataEntry],
      fixedRootCount: Int,
      metadata: Metadata,
      protocol: Protocol,
      newLeafTracking: AMTWriteHelper.NewLeafTracking)
      : (Seq[DataEntry], Seq[DataEntry], Seq[DataManifestEntry]) = {
    val spilled = ArrayBuffer.empty[DataManifestEntry]
    var remainingLive = liveEntries
    var remainingRemoves = removeEntries
    def rootRowCount: Int =
      fixedRootCount + spilled.size + remainingLive.size + remainingRemoves.size
    while (rootRowCount > entriesPerLeaf && remainingLive.nonEmpty) {
      val (batch, rest) = remainingLive.splitAt(entriesPerLeaf)
      spilled += AMTWriteHelper.writeLeaf(
        spark, fs, hadoopConf, tableRoot, metadataDir, metadata, protocol, batch,
        newLeafTracking)
      remainingLive = rest
    }
    while (rootRowCount > entriesPerLeaf && remainingRemoves.nonEmpty) {
      val (batch, rest) = remainingRemoves.splitAt(entriesPerLeaf)
      spilled += AMTWriteHelper.writeLeaf(
        spark, fs, hadoopConf, tableRoot, metadataDir, metadata, protocol, batch,
        newLeafTracking)
      remainingRemoves = rest
    }
    (remainingLive, remainingRemoves, spilled.toSeq)
  }

  // Asserts the intermediate commit files cover EXACTLY [oldAMTVersion+1, attemptVersion) -- no
  // holes and no versions outside the window (a minor-compacted delta covers its whole
  // [startV, endV] range).
  private def assertWindowCoversRange(
      intermediateLogCommits: Seq[FileStatus],
      oldAMTVersion: Long,
      attemptVersion: Long): Unit = {
    val covered = intermediateLogCommits.flatMap { f =>
      f.getPath match {
        case FileNames.CompactedDeltaFile(_, startV, endV) => startV to endV
        case _ => Seq(FileNames.deltaVersion(f))
      }
    }.toSet
    val expected = ((oldAMTVersion + 1) until attemptVersion).toSet
    assert(covered == expected,
      s"intermediateLogCommits must cover exactly [${oldAMTVersion + 1}, $attemptVersion); " +
        s"missing ${(expected -- covered).toList.sorted}, " +
        s"unexpected ${(covered -- expected).toList.sorted}.")
  }

  /**
   * Fails if a key of one non-content sidecarType (a [[SidecarType]] value) appears more than
   * once in `keys`, the inline entries and the sidecar entries of the old checkpoint.
   */
  private def assertNoDuplicateKeys(
      sidecarType: String,
      oldAMTVersion: Long,
      keys: Seq[String]): Unit = {
    val duplicates = keys.groupBy(identity).collect { case (k, vs) if vs.size > 1 => k }
      .toSeq.sorted
    AMTUtils.invariantCheckWithLogging(
      checkInvariant = duplicates.isEmpty,
      opTypeSuffix = AMTUsageLogs.ALERT_NON_CONTENT_SIDECAR_DUPLICATE_KEY,
      message = s"The AMT checkpoint at version $oldAMTVersion carries ${duplicates.size} " +
        s"duplicated $sidecarType keys across its inline entries and non-content sidecars: " +
        s"${duplicates.take(10).mkString(", ")}.",
      deltaLog = deltaLog,
      data = Map(
        "sidecarType" -> sidecarType,
        "numDuplicates" -> duplicates.size,
        "duplicates" -> duplicates.take(10)))
  }
}

private class ProcessedActions(
    oldAMTVersion: Long,
    oldRootAdds: Seq[AddFile],
    nonContentFromOldCheckpoint: Seq[Action],
    windowCommits: Seq[RangedSingleCommit],
    windowCommitActions: Seq[Seq[Action]],
    attemptVersion: Long,
    actionsToCommit: Seq[Action],
    tableRoot: Path,
    useDeletionVectorObjectIdentity: Boolean,
    minSetTransactionRetentionTimestamp: Option[Long]) {
  // The txn retention uses InMemoryLogReplay's predicate, which also drops a txn with no
  // lastUpdated. That matches the default snapshot state reconstruction (Snapshot
  // stateReconstruction), whose txns readers see and a full rewrite writes. The SQL-based state
  // reconstruction on the stats / data-skipping path (SnapshotEdge sqlStateReconstruction) keeps
  // such txns, but it uses only the AddFiles; that pre-existing difference is not changed here.
  private val replay = new InMemoryLogReplay(
    minFileRetentionTimestamp = None,
    minSetTransactionRetentionTimestamp = minSetTransactionRetentionTimestamp,
    tableRoot = tableRoot,
    useDeletionVectorObjectIdentity = useDeletionVectorObjectIdentity)
  private val rootAndWindowAddsBuf = ArrayBuffer.empty[AddFile]
  private val mdvSupersededBuf = ArrayBuffer.empty[BackReference]
  // This commit's own file actions, split out for CDF and re-add classification.
  private val commitAddsBuf = ArrayBuffer.empty[AddFile]
  private val commitRemovesBuf = ArrayBuffer.empty[RemoveFile]

  // Log replay of part-1/2/3.
  replay.append(oldAMTVersion, oldRootAdds.iterator ++ nonContentFromOldCheckpoint.iterator)
  windowCommits.zip(windowCommitActions).foreach { case (commit, actions) =>
    replay.append(commit.startVersion, commit.endVersion, actions.iterator)
  }
  // Keys of files live in the {old root + window}'s replay BEFORE this commit's actions; a
  // live add already here (or carrying a leaf back reference) is EXISTING, not ADDED.
  val preCommitLiveKeys: Set[UniqueFileActionTuple] =
    replay.allFiles.iterator
      .map(_.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity))
      .toSet
  replay.append(attemptVersion, actionsToCommit.iterator)

  // One more pass over part-1/2/3 to initialize the auxiliary buffers above.
  rootAndWindowAddsBuf ++= oldRootAdds
  windowCommits.zip(windowCommitActions).foreach { case (commit, actions) =>
    actions.foreach {
      case a: AddFile =>
        rootAndWindowAddsBuf += a
        a.backReference.foreach(mdvSupersededBuf += _)
      case r: RemoveFile => r.backReference.foreach(mdvSupersededBuf += _)
      case _ =>
    }
  }
  actionsToCommit.foreach {
    case a: AddFile =>
      commitAddsBuf += a
      a.backReference.foreach(mdvSupersededBuf += _)
    case r: RemoveFile =>
      commitRemovesBuf += r
      r.backReference.foreach(mdvSupersededBuf += _)
    case _ =>
  }

  /** The net-live files held directly in the new root. */
  val liveAddFiles: Seq[AddFile] = replay.allFiles
  /** Post-commit non-content metadata. */
  val postCommitProtocol: Protocol = replay.getProtocol.getOrElse(
    throw new IllegalStateException("Replay produced no protocol for the incremental AMT."))
  val postCommitMetadata: Metadata = replay.getMetadata.getOrElse(
    throw new IllegalStateException("Replay produced no metadata for the incremental AMT."))
  val domainMetadatas: Seq[DomainMetadata] = replay.getDomainMetadatas.toSeq
  val transactions: Seq[SetTransaction] = replay.getTransactions.toSeq

  /**
   * AddFiles resident in the old root + window: used to generate the tombstone DataEntries for the
   * RemoveFile actions in actionsToCommit (Part-3). The prior AddFile entries carry richer
   * information than the RemoveFile, so use them to construct the tombstone.
   */
  val rootAndWindowAdds: Seq[AddFile] = rootAndWindowAddsBuf.toSeq

  /**
   * Leaf positions superseded since the old AMT (window + commit), by a RemoveFile (deleted) or a
   * back-referenced AddFile (re-added -- the fresh copy lands in the root, so its original leaf
   * slot is stale). Masking both keeps a stale slot from surfacing.
   */
  val mdvSupersededBackrefs: Seq[BackReference] = mdvSupersededBuf.toSeq

  /** Paths this commit adds; a removed path also present here is a same-commit replace. */
  val commitAddedPaths: Set[String] = commitAddsBuf.iterator.map(_.path).toSet
  val replacedPaths: Set[String] =
    commitRemovesBuf.iterator.map(_.path).toSet.intersect(commitAddedPaths)

  /**
   * The commit's dataChange flag: the first FileAction's (Delta enforces one value per commit),
   * defaulting to true when the commit carries no file actions.
   */
  val dataChange: Boolean =
    actionsToCommit.collectFirst { case f: FileAction => f.dataChange }.getOrElse(true)

  // CDF is driven ONLY by this commit's removes; a backref remove is REPLACED when its path is
  // re-added here (under a new DV), else DELETED; a no-backref remove drives a root entry likewise.
  private def reAddedHere(r: RemoveFile): Boolean = commitAddedPaths.contains(r.path)
  val cdfReplacedBackrefs: Seq[BackReference] =
    commitRemovesBuf.iterator.filter(r => r.backReference.isDefined && reAddedHere(r))
      .map(_.backReference.get).toSeq
  val cdfDeletedBackrefs: Seq[BackReference] =
    commitRemovesBuf.iterator.filter(r => r.backReference.isDefined && !reAddedHere(r))
      .map(_.backReference.get).toSeq
  val cdfNoBackrefRemoves: Seq[RemoveFile] =
    commitRemovesBuf.iterator.filter(_.backReference.isEmpty).toSeq

  // ---- Commit-shape invariants, checked once at construction. ----
  // True if `add` re-commits a file already live before this commit (its key is in the pre-commit
  // live set, or it carries a back reference to an existing leaf slot) and is not a replace (a
  // replace changes the DV, a distinct key). Such a re-add is only valid with dataChange=false.
  private def isReCommittedLiveAdd(add: AddFile): Boolean = {
    val preCommitLiveKeysContainAddFile = preCommitLiveKeys.contains(
      add.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity))
    !replacedPaths.contains(add.path) &&
      (add.backReference.isDefined || preCommitLiveKeysContainAddFile)
  }
  val reCommittedLiveAdd: Option[AddFile] = commitAddsBuf.find(isReCommittedLiveAdd)
  if (dataChange) {
    // (1) A data-changing commit must not re-add a file already live before it: a same-key re-add
    // must carry dataChange=false.
    reCommittedLiveAdd.foreach { add =>
      AMTUtils.invariantCheckWithLogging(
        checkInvariant = false,
        opTypeSuffix = AMTUsageLogs.ALERT_DATA_CHANGE_READD,
        message = s"Re-adding already-live file ${add.path} with dataChange=true is not allowed; " +
          "a same-key re-add must use dataChange=false.",
        data = Map("filePath" -> add.path, "dataChange" -> dataChange))
    }
  } else if (commitRemovesBuf.nonEmpty) {
    // (2) A dataChange=false commit that also removes files is a compaction (OPTIMIZE/REORG):
    // Its adds are freshly written files, so none may re-add a file already live before it.
    reCommittedLiveAdd.foreach { add =>
      AMTUtils.invariantCheckWithLogging(
        checkInvariant = false,
        opTypeSuffix = AMTUsageLogs.ALERT_COMPACTION_READD,
        message = "A dataChange=false commit with removes must not re-add an already-live file, " +
          s"but ${add.path} is re-added.",
        data = Map(
          "filePath" -> add.path,
          "dataChange" -> dataChange,
          "removeCount" -> commitRemovesBuf.size))
    }
  } else {
    // (3) A dataChange=false commit with no removes is a metadata refresh (e.g. stats/tags
    // update):
    // every add must re-commit a file already live before it, under the same (path, dv) key.
    commitAddsBuf.find(a => !isReCommittedLiveAdd(a)).foreach { add =>
      AMTUtils.invariantCheckWithLogging(
        checkInvariant = false,
        opTypeSuffix = AMTUsageLogs.ALERT_METADATA_REFRESH_DATA_CHANGE_FALSE_ADDS_NEW_FILE,
        message = "A dataChange=false commit with no removes must re-add only already-live " +
          s"files, but ${add.path} is a new file.",
        data = Map(
          "filePath" -> add.path,
          "dataChange" -> dataChange,
          "removeCount" -> commitRemovesBuf.size))
    }
  }
}

private case class MDVAndCDFPositions(
    newMDVPositionsByLeaf: Map[String, Set[Int]],
    deleteCDFPositionByLeaf: Map[String, Set[Int]],
    replaceCDFPositionByLeaf: Map[String, Set[Int]])
