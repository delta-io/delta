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

package org.apache.spark.sql.delta.sources

import java.io.FileNotFoundException

import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.actions.DomainMetadata
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.DeltaErrors

import org.apache.spark.internal.MDC
import org.apache.spark.sql.DataFrame
import org.apache.spark.util.Utils

/**
 * Helper functions for CDC-specific handling for DeltaSource.
 */
trait DeltaSourceCDCSupport { self: DeltaSource =>

  /////////////////////////
  // Nested helper class //
  /////////////////////////

  /**
   * This class represents an iterator of Change metadata(AddFile, RemoveFile, AddCDCFile)
   * for a particular version.
   * @param fileActionsItr - Iterator of IndexedFiles for a particular commit.
   * @param isInitialSnapshot - Indicates whether the commit version is the initial snapshot or not.
   * @param isInlineManifestCommit - Whether the commit is an inline AMT manifest commit.
   */
  class IndexedChangeFileSeq(
      fileActionsItr: Iterator[IndexedFile],
      isInitialSnapshot: Boolean,
      isInlineManifestCommit: Boolean = false) {

    private def moreThanFrom(
        indexedFile: IndexedFile, fromVersion: Long, fromIndex: Long): Boolean = {
      // we need to filter out files so that we get only files after the startingOffset
      indexedFile.version > fromVersion || indexedFile.index > fromIndex
    }

    private def lessThanEnd(
        indexedFile: IndexedFile,
        endOffset: Option[DeltaSourceOffset]): Boolean = {
      // we need to filter out files so that they are within the end offsets.
      if (endOffset.isEmpty) {
        true
      } else {
        indexedFile.version < endOffset.get.reservoirVersion ||
          (indexedFile.version <= endOffset.get.reservoirVersion &&
            indexedFile.index <= endOffset.get.index)
      }
    }

    private def noMatchesRegex(indexedFile: IndexedFile): Boolean = {
      if (hasNoFileActionAndStartOrEndIndex(indexedFile)) return true

      excludeRegex.forall(_.findFirstIn(indexedFile.getFileAction.path).isEmpty)
    }

    private def hasFileAction(indexedFile: IndexedFile): Boolean = {
      indexedFile.getFileAction != null
    }

    private def hasNoFileActionAndStartOrEndIndex(indexedFile: IndexedFile): Boolean = {
      !indexedFile.hasFileAction &&
        (indexedFile.index == DeltaSourceOffset.BASE_INDEX ||
          indexedFile.index == DeltaSourceOffset.END_INDEX)
    }

    private def hasAddsOrRemoves(indexedFile: IndexedFile): Boolean = {
      indexedFile.add != null || indexedFile.remove != null
    }

    private def isSchemaChangeIndexedFile(indexedFile: IndexedFile): Boolean = {
      indexedFile.index == DeltaSourceOffset.METADATA_CHANGE_INDEX ||
        indexedFile.index == DeltaSourceOffset.POST_METADATA_CHANGE_INDEX
    }

    private def isValidIndexedFile(
        indexedFile: IndexedFile,
        fromVersion: Long,
        fromIndex: Long,
        endOffset: Option[DeltaSourceOffset]): Boolean = {
      !indexedFile.shouldSkip &&
        (hasFileAction(indexedFile) ||
          hasNoFileActionAndStartOrEndIndex(indexedFile) ||
          isSchemaChangeIndexedFile(indexedFile)) &&
        moreThanFrom(indexedFile, fromVersion, fromIndex) &&
        lessThanEnd(indexedFile, endOffset) && noMatchesRegex(indexedFile) &&
        lessThanEnd(indexedFile, lastOffsetForTriggerAvailableNow)
    }

    /**
     * Returns the IndexedFiles for particular commit version after rate-limiting and filtering
     * out based on version boundaries.
     */
    def filterFiles(
        fromVersion: Long,
        fromIndex: Long,
        limits: Option[DeltaSource.AdmissionLimits],
        endOffset: Option[DeltaSourceOffset] = None): Iterator[IndexedFile] = {

      if (limits.isEmpty) {
        return fileActionsItr.filter(isValidIndexedFile(_, fromVersion, fromIndex, endOffset))
      }
      val admissionControl = limits.get
      if (isInitialSnapshot) {
        // NOTE: the initial snapshot can be huge hence we do not do a toSeq here.
        fileActionsItr
          .filter(isValidIndexedFile(_, fromVersion, fromIndex, endOffset))
          .takeWhile { admissionControl.admit(_) }
      } else {
        // Change data for a commit can be either recorded by a Seq[AddCDCFiles] or
        // a Seq[AddFile]/ Seq[RemoveFile]
        val fileActions = fileActionsItr.toSeq

        // If there exists a stopping iterator for this version, we should return right-away
        fileActions.find(isSchemaChangeIndexedFile) match {
          case Some(schemaChangeBarrier) =>
            return Seq(schemaChangeBarrier).toIterator
          case _ =>
        }

        val cdcFiles = fileActions.filter(_.cdc != null) // get only cdc commits.
        if (cdcFiles.nonEmpty) {
          // CDC of commit is represented by AddCDCFile
          val filteredFiles = cdcFiles
            .filter(isValidIndexedFile(_, fromVersion, fromIndex, endOffset))
          // For CDC commits we either admit the entire commit or nothing at all.
          // This is to avoid returning `update_preimage` and `update_postimage` in separate
          // batches.
          if (admissionControl.admit(filteredFiles)) {
            // Emit the BEGIN/END index markers with the CDC files (as the AddFile/RemoveFile
            // branch does) so buildOffsetFromIndexedFile rolls the offset to (version + 1,
            // BASE_INDEX); an AddCDCFile window-top would otherwise park and stall the stream.
            fileActions
              .filter(f => f.cdc != null || hasNoFileActionAndStartOrEndIndex(f))
              .filter(isValidIndexedFile(_, fromVersion, fromIndex, endOffset))
              .toIterator
          } else {
            Iterator()
          }
        } else {
          // CDC is recorded as AddFile or RemoveFile
          // We allow entries with no file actions and index as [[DeltaSourceOffset.BASE_INDEX]]
          // that are used primarily to update latest offset when no other
          // file action based entries are present.
          val filteredFiles = fileActions
            .filter { indexedFile =>
              hasAddsOrRemoves(indexedFile) || hasNoFileActionAndStartOrEndIndex(indexedFile)
            }
            .filter(isValidIndexedFile(_, fromVersion, fromIndex, endOffset))
          val hasDeletionVectors = fileActions.filter(_.hasFileAction).map(_.getFileAction).exists {
            case add: AddFile => add.deletionVector != null
            case remove: RemoveFile => remove.deletionVector != null
            case _ => false
          }
          val hasAddsAndRemoves =
            filteredFiles.exists(_.add != null) && filteredFiles.exists(_.remove != null)
          val admitMixedCommitAtomically = hasAddsAndRemoves && spark.sessionState.conf.getConf(
            DeltaSQLConf.STREAMING_CDF_ADMIT_MIXED_COMMITS_ATOMICALLY)
          if (hasDeletionVectors || isInlineManifestCommit || admitMixedCommitAtomically) {
            // We cannot split up add/remove pairs with Deletion Vectors, because we will get the
            // wrong result. Same goes for an inline AMT manifest commit, as CDF actions may not
            // in the same order before and after single commit read enablement.
            // We also cannot split a commit with both adds and removes (for example, INSERT
            // OVERWRITE): a sink that applies the batches in order would see the inserts and the
            // deletes in separate batches and could end with wrong data.
            // So in this case we behave as above with CDC files and either admit all or none.
            if (admissionControl.admit(filteredFiles)) {
              if (admitMixedCommitAtomically && !hasDeletionVectors && !isInlineManifestCommit &&
                  (admissionControl.filesToTake < 0 || admissionControl.bytesToTake < 0)) {
                val dataFiles = filteredFiles.filter(_.hasFileAction)
                logInfo(log"Admitted the CDF commit at " +
                  log"version=${MDC(DeltaLogKeys.VERSION, dataFiles.head.version)}, which has " +
                  log"both adds and removes, as one unit past the rate limit: " +
                  log"numFiles=${MDC(DeltaLogKeys.NUM_FILES, dataFiles.size.toLong)}, " +
                  log"numBytes=${MDC(DeltaLogKeys.NUM_BYTES, dataFiles.map(_.getFileSize).sum)}")
              }
              filteredFiles.toIterator
            } else {
              Iterator()
            }
          } else {
            filteredFiles.takeWhile { admissionControl.admit(_) }.toIterator
          }
        }
      }
    }
  }

  ///////////////////////////////
  // Util methods for children //
  ///////////////////////////////

  /**
   * Get the changes from startVersion, startIndex to the end for CDC case. We need to call
   * CDCReader to get the CDC DataFrame.
   *
   * @param startVersion - calculated starting version
   * @param startIndex - calculated starting index
   * @param isInitialSnapshot - whether the stream has to return the initial snapshot or not
   * @param endOffset - Offset that signifies the end of the stream.
   * @return the DataFrame containing the file changes (AddFile, RemoveFile, AddCDCFile)
   */
  protected def getCDCFileChangesAndCreateDataFrame(
      startVersion: Long,
      startIndex: Long,
      isInitialSnapshot: Boolean,
      endOffset: DeltaSourceOffset): DataFrame = {
    val changes = getFileChangesForCDC(
      startVersion, startIndex, isInitialSnapshot, limits = None, Some(endOffset))

    // Versions before startVersion have already been processed, so we treat
    // startVersion - 1 as already "seen".
    var maxVersionSeen = startVersion - 1
    // The last commit version we expect the iterator to cover.
    // If endOffset.index < 0, we don't need to read any file from
    // endOffset.reservoirVersion, so the last version we must see is one before it.
    // Similarly if start >= end (no data to read from that version), subtract 1.
    val lastExpectedVersion = if (endOffset.index >= 0 &&
      (startVersion < endOffset.reservoirVersion || startIndex < endOffset.index)) {
      endOffset.reservoirVersion
    } else {
      endOffset.reservoirVersion - 1
    }
    // iterator will be materialized during CDCReader.changesToDF
    val groupedFileAndCommitInfoActions =
      changes.map { case (v, indexFiles, commitInfoOpt) =>
        maxVersionSeen = v
        (v, indexFiles.filter(_.hasFileAction).map(_.getFileAction).toSeq ++ commitInfoOpt)
      }

    val (result, duration) = Utils.timeTakenMs {
      // CDCReader calls getSnapshotAt directly instead of using DeltaSource's wrapper, which can
      // result in FileNotFoundExceptions from the Delta log. We wrap these to present a clearer
      // error message.
      try {
        CDCReader
          .changesToDF(
            readSnapshotDescriptor,
            startVersion,
            endOffset.reservoirVersion,
            groupedFileAndCommitInfoActions,
            spark,
            catalogTableOpt,
            isStreaming = true)
          .fileChangeDf
      } catch {
        case e: FileNotFoundException =>
          throw DeltaErrors.logFileNotFoundExceptionForStreamingSource(e)
      }
    }
    if (spark.sessionState.conf.getConf(DeltaSQLConf.STREAMING_TRAILING_COMMIT_VALIDATION) &&
        maxVersionSeen < lastExpectedVersion) {
      recordTrailingCommitMissingEvent(
        startVersion, startIndex, isInitialSnapshot, endOffset,
        lastExpectedVersion, maxVersionSeen, isStreamingCDC = true)
      throw DeltaErrors.streamingTrailingCommitMissing(
        lastExpectedVersion, maxVersionSeen)
    }
    logInfo(log"Getting CDC dataFrame for delta_log_path=" +
      log"${MDC(DeltaLogKeys.PATH, snapshotAtSourceInit.logPath)} with " +
      log"startVersion=${MDC(DeltaLogKeys.START_VERSION, startVersion)}, " +
      log"startIndex=${MDC(DeltaLogKeys.START_INDEX, startIndex)}, " +
      log"isInitialSnapshot=${MDC(DeltaLogKeys.IS_INIT_SNAPSHOT, isInitialSnapshot)}, " +
      log"endOffset=${MDC(DeltaLogKeys.END_OFFSET, endOffset)} took timeMs=" +
      log"${MDC(DeltaLogKeys.DURATION, duration)} ms")
    result
  }

  /**
   * Get the changes starting from (fromVersion, fromIndex). fromVersion is included.
   * It returns an iterator of (log_version, fileActions, Optional[CommitInfo]). The commit info
   * is needed later on so that the InCommitTimestamp of the log files can be determined.
   *
   * If verifyMetadataAction = true, we will break the stream when we detect any read-incompatible
   * metadata changes.
   */
  protected def getFileChangesForCDC(
      fromVersion: Long,
      fromIndex: Long,
      isInitialSnapshot: Boolean,
      limits: Option[DeltaSource.AdmissionLimits],
      endOffset: Option[DeltaSourceOffset],
      verifyMetadataAction: Boolean = true
  ): Iterator[(Long, Iterator[IndexedFile], Option[CommitInfo])] = {

    /** Returns matching files that were added on or after startVersion among delta logs. */
    def filterAndIndexDeltaLogs(
        startVersion: Long): Iterator[(Long, IndexedChangeFileSeq, Option[CommitInfo])] = {
      // TODO: handle the case when failOnDataLoss = false and we are missing change log files
      //    in that case, we need to recompute the start snapshot and evolve the schema if needed
      require(options.failOnDataLoss || !trackingMetadataChange,
        "Using schema from schema tracking log cannot tolerate missing commit files.")
      deltaLog.getChanges(
          startVersion,
          catalogTableOpt,
          options.failOnDataLoss,
          skipNoDataChangeFileActions = true)
          .map { case (version, actions) =>
        // skipIndexedFile must be applied after creating IndexedFile so that
        // IndexedFile.index is consistent across all versions.
        val (fileActions, skipIndexedFile, metadataOpt, protocolOpt, commitInfoOpt) =
          filterCDCActions(
            actions, version, fromVersion, endOffset.map(_.reservoirVersion),
            verifyMetadataAction && !trackingMetadataChange)
        val itr = addBeginAndEndIndexOffsetsForVersion(version,
          getMetadataOrProtocolChangeIndexedFileIterator(metadataOpt, protocolOpt, version) ++
            fileActions.zipWithIndex.map {
              case (action: AddFile, index) =>
                IndexedFile(
                  version,
                  index.toLong,
                  action,
                  shouldSkip = skipIndexedFile)
              case (cdcFile: AddCDCFile, index) =>
                IndexedFile(
                  version,
                  index.toLong,
                  add = null,
                  cdc = cdcFile,
                  shouldSkip = skipIndexedFile)
              case (remove: RemoveFile, index) =>
                IndexedFile(
                  version,
                  index.toLong,
                  add = null,
                  remove = remove,
                  shouldSkip = skipIndexedFile)
            })
        val isInlineManifestCommit = actions.exists {
          case checkpoint: Checkpoint => checkpoint.contentRoot.version == version
          case _ => false
        }
        (version,
          new IndexedChangeFileSeq(itr, isInitialSnapshot = false, isInlineManifestCommit),
          commitInfoOpt)
      }
    }

    /** Verifies that provided version is <= endOffset version, if defined. */
    def versionLessThanEndOffset(version: Long, endOffset: Option[DeltaSourceOffset]): Boolean = {
      endOffset match {
        case Some(eo) =>
          version <= eo.reservoirVersion
        case None =>
          true
      }
    }

    val (result, duration) = Utils.timeTakenMs {
      val iter: Iterator[(Long, IndexedChangeFileSeq, Option[CommitInfo])] =
        if (isInitialSnapshot) {
          // If we are reading change data from the start of the table we need to
          // get the latest snapshot of the table as well.
          val (unprocessedSnapshot, snapshotInCommitTimestampOpt) = getSnapshotAt(fromVersion)
          val snapshot: Iterator[IndexedFile] = unprocessedSnapshot.map { m =>
            // When we get the snapshot the dataChange is false for the AddFile actions
            // We need to set it to true for it to be considered by the CDCReader.
            if (m.add != null) {
              m.copy(add = m.add.copy(dataChange = true))
            } else {
              m
            }
          }
          // This is a hack so that we can easily access the ICT later on.
          // This `CommitInfo` action is not useful for anything else and should be filtered
          // out later on.
          val ictOnlyCommitInfo = Some(CommitInfo.empty(Some(-1))
            .copy(inCommitTimestamp = snapshotInCommitTimestampOpt))
          val snapshotItr: Iterator[(Long, IndexedChangeFileSeq, Option[CommitInfo])] = Iterator((
            fromVersion,
            new IndexedChangeFileSeq(snapshot, isInitialSnapshot = true),
            ictOnlyCommitInfo
          ))

          snapshotItr ++ filterAndIndexDeltaLogs(fromVersion + 1)
        } else {
          filterAndIndexDeltaLogs(fromVersion)
        }

      // In this case, filterFiles will consume the available capacity. We use takeWhile
      // to stop the iteration when we reach the limit or if endOffset is specified and the
      // endVersion is reached which will save us from reading unnecessary log files.
      iter.takeWhile { case (version, _, _) =>
        limits.forall(_.hasCapacity) && versionLessThanEndOffset(version, endOffset)
      }.map { case (version, indexItr, ci) =>
        (version, indexItr.filterFiles(fromVersion, fromIndex, limits, endOffset), ci)
      }
    }

    logInfo(log"Getting CDC file changes for delta_log_path=" +
      log"${MDC(DeltaLogKeys.PATH, snapshotAtSourceInit.logPath)} with " +
      log"fromVersion=${MDC(DeltaLogKeys.START_VERSION, fromVersion)}, fromIndex=" +
      log"${MDC(DeltaLogKeys.START_INDEX, fromIndex)}, " +
      log"isInitialSnapshot=${MDC(DeltaLogKeys.IS_INIT_SNAPSHOT, isInitialSnapshot)} took timeMs=" +
      log"${MDC(DeltaLogKeys.DURATION, duration)} ms")
    result
  }

  /////////////////////
  // Private methods //
  /////////////////////

  /**
   * Filter out non CDC actions and only return CDC ones. This will either be AddCDCFiles
   * or AddFile and RemoveFiles
   *
   * If verifyMetadataAction = true, we will break the stream when we detect any read-incompatible
   * metadata changes.
   */
  private def filterCDCActions(
      actions: Seq[Action],
      version: Long,
      batchStartVersion: Long,
      batchEndVersionOpt: Option[Long] = None,
      verifyMetadataAction: Boolean = true
  ): (Seq[FileAction], Boolean, Option[Metadata], Option[Protocol], Option[CommitInfo]) = {
    var shouldSkipIndexedFile = false
    var metadataAction: Option[Metadata] = None
    var protocolAction: Option[Protocol] = None
    var commitInfoAction: Option[CommitInfo] = None
    def checkAndCacheMetadata(m: Metadata): Unit = {
      if (verifyMetadataAction) {
        checkReadIncompatibleSchemaChanges(m, version, batchStartVersion, batchEndVersionOpt)
      }
      assert(metadataAction.isEmpty,
        "Should not encounter two metadata actions in the same commit")
      metadataAction = Some(m)
    }

    if (actions.exists(_.isInstanceOf[AddCDCFile])) {
      (actions.filter {
        case _: AddCDCFile => true
        case commitInfo: CommitInfo =>
          commitInfoAction = Some(commitInfo)
          false
        case m: Metadata =>
          checkAndCacheMetadata(m)
          false
        case p: Protocol =>
          protocolAction = Some(p)
          false
        case _ => false
      }.asInstanceOf[Seq[FileAction]],
        shouldSkipIndexedFile,
        metadataAction,
        protocolAction,
        commitInfoAction)
    } else {
      val changesDataFunc =
        CommitInfo.fileActionChangesData(actions.collectFirst { case ci: CommitInfo => ci })
      (actions.filter {
        case a: AddFile =>
          changesDataFunc(a)
        case r: RemoveFile =>
          changesDataFunc(r)
        case m: Metadata =>
          checkAndCacheMetadata(m)
          false
        case protocol: Protocol =>
          deltaLog.protocolRead(protocol)
          assert(protocolAction.isEmpty,
            "Should not encounter two protocol actions in the same commit")
          protocolAction = Some(protocol)
          false
        case commitInfo: CommitInfo =>
          shouldSkipIndexedFile = CDCReader.shouldSkipFileActionsInCommit(commitInfo)
          commitInfoAction = Some(commitInfo)
          false
        case _: AddCDCFile | _: SetTransaction | _: DomainMetadata | _: Checkpoint =>
          false
        case null => // Some crazy future feature. Ignore
          false
      }.asInstanceOf[Seq[FileAction]],
        shouldSkipIndexedFile,
        metadataAction,
        protocolAction,
        commitInfoAction)
    }
  }
}
