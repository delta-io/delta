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

package org.apache.spark.sql.delta.v2.read

import java.sql.Timestamp

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.delta.{DeltaErrors, DeltaHistoryManager, DeltaOptions, DeltaSingleCommit, Snapshot, SnapshotDescriptor, VersionNotFoundException}
import org.apache.spark.sql.delta.actions.{Action, Protocol}
import org.apache.spark.sql.delta.files.DeltaSourceSnapshot
import org.apache.spark.sql.delta.sources.{DeltaSource, DeltaSourceOffset, DeltaStreamingBackend, IndexedFile}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.storage.ClosableIterator
import org.apache.spark.sql.delta.storage.ClosableIterator._
import org.apache.spark.sql.delta.v2.exception.{VersionNotFoundException => V2VersionNotFoundException}
import org.apache.spark.sql.delta.v2.interop.DeltaV2QueryContext
import org.apache.spark.sql.delta.v2.interop.DeltaV2Snapshot
import org.apache.spark.sql.delta.v2.read.DeltaV2MicroBatchStreamUtils.wrapIteratorWithCommitIteratorClose
import org.apache.spark.sql.delta.v2.tablemanager.DeltaV2TableManager
import org.apache.spark.sql.delta.v2.utils.StreamingHelper
import io.delta.kernel.exceptions.UnsupportedTableFeatureException

import org.apache.spark.sql.SparkSession

/**
 * The [[DeltaStreamingBackend]] backend that reads the table through Kernel. `checkVersionExists`,
 * `getSnapshotToValidateProtocol` and `protocolRead` throw the same Delta errors as
 * [[org.apache.spark.sql.delta.sources.DeltaLogStreamingBackend]]. Each method that loads
 * a snapshot fails with V1's `InvalidProtocolVersionException` when Kernel does not support the
 * table's protocol version. With `failOnDataLoss` enabled, commit iterators report missing
 * versions with V1's `DELTA_MISSING_FILES_UNEXPECTED_VERSION` error when a later commit reveals
 * the gap. Other failures can surface as Kernel errors.
 *
 * @param tableManager provides snapshot, history, and commit access for the source table.
 * @param queryContext request-scoped inputs for every snapshot load. The stream reuses it across
 *                     triggers.
 * @param snapshotVersionAtSourceInit table snapshot version captured at source initialization.
 */
private[read] class DeltaV2StreamingBackend(
    tableManager: DeltaV2TableManager,
    queryContext: DeltaV2QueryContext,
    snapshotVersionAtSourceInit: Long,
    spark: SparkSession,
    options: DeltaOptions)
  extends DeltaStreamingBackend {

  @volatile private var latestSnapshot: Snapshot = _
  private val initialSnapshotMaxFiles: Int =
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_STREAMING_INITIAL_SNAPSHOT_MAX_FILES)

  override def update(): Snapshot = {
    latestSnapshot = withV1ProtocolError(tableManager.loadLatestSnapshot(queryContext))
    latestSnapshot
  }

  // Loads the latest snapshot if no refreshing call has run yet.
  override def unsafeVolatileSnapshot: Snapshot =
    Option(latestSnapshot).getOrElse(update())

  override def unsafeVolatileTableId: String = unsafeVolatileSnapshot.metadata.id

  override def getSnapshotAt(version: Long): Snapshot =
    withV1ProtocolError(tableManager.loadSnapshotAt(version, queryContext))

  /**
   * Runs a snapshot load. A protocol version that Kernel does not support fails with V1's
   * `InvalidProtocolVersionException`, so each streaming call that loads a snapshot fails like V1.
   */
  private def withV1ProtocolError[T](load: => T): T =
    try load catch {
      case e: Exception => throw StreamingHelper.toInvalidProtocolVersionError(e).orElse(e)
    }

  override def getSnapshotFiles(snapshot: Snapshot): DeltaSourceSnapshot = {
    // The V2 snapshot collects its files on the driver, so the stream bounds their number. The
    // V2 snapshot managers always return a DeltaV2Snapshot, so any other type is a bug.
    snapshot match {
      case v2Snapshot: DeltaV2Snapshot => v2Snapshot.failIfMoreFilesThan(initialSnapshotMaxFiles)
      case other =>
        throw new IllegalStateException(
          s"Expected a DeltaV2Snapshot for the initial snapshot, got ${other.getClass.getName}")
    }
    // The V2 source pushes no filters down into its initial snapshot read.
    new DeltaSourceSnapshot(spark, snapshot, Seq.empty)
  }

  override def checkVersionExists(
      version: Long,
      mustBeRecreatable: Boolean,
      allowOutOfRange: Boolean): Unit = {
    try {
      withV1ProtocolError(tableManager.checkVersionExists(
        version, mustBeRecreatable, allowOutOfRange, queryContext))
    } catch {
      case e: V2VersionNotFoundException =>
        throw VersionNotFoundException(e.getUserVersion, e.getEarliest, e.getLatest)
    }
  }

  override def getActiveCommitAtTime(
      timestamp: Timestamp,
      canReturnLastCommit: Boolean,
      mustBeRecreatable: Boolean,
      canReturnEarliestCommit: Boolean): DeltaHistoryManager.Commit = {
    val commit = withV1ProtocolError(tableManager.getActiveCommitAtTime(
      timestamp.getTime,
      canReturnLastCommit,
      mustBeRecreatable,
      canReturnEarliestCommit,
      queryContext))
    // Refresh after the lookup, so the latest snapshot is at least as new as the commit.
    // TODO(#5999): optimize duplicate loadLatestSnapshot calls
    update()
    DeltaHistoryManager.Commit(commit.getVersion, commit.getTimestamp)
  }

  override def getSnapshotToValidateProtocol(version: Long): Snapshot = {
    try {
      getSnapshotAt(version)
    } catch {
      case e: UnsupportedTableFeatureException =>
        throw DeltaErrors.unsupportedReaderTableFeaturesInTableException(
          e.getTablePath, e.getUnsupportedFeatures.asScala)
    }
  }

  // The same client check as `DeltaLog.protocolRead`, which also uses the active session.
  override def protocolRead(protocol: Protocol, readSnapshot: SnapshotDescriptor): Unit =
    Protocol.protocolRead(
      SparkSession.active, protocol, readSnapshot.dataPath.toString, readSnapshot)

  override def getSingleCommitIterator(
      startVersion: Long,
      failOnDataLoss: Boolean,
      endOffset: Option[DeltaSourceOffset]): ClosableIterator[DeltaSingleCommit] = {
    var endVersionOpt = endOffset.map(_.reservoirVersion)
    if (endVersionOpt.isDefined) {
      // Cap endVersion to the latest available version. The Kernel's getTableChanges requires
      // endVersion to be an actual existing version or empty.
      val latestVersion: Long = snapshotVersionAtSourceInit
      if (endVersionOpt.get > latestVersion) {
        // This could happen because:
        // 1. data could be added after the source's initial snapshot was captured.
        // 2. buildOffsetFromIndexedFile bumps the version up by one when we hit the END_INDEX.
        // TODO(#5318): consider caching the latest version to avoid loading a new snapshot.
        // TODO(#5318): kernel should ideally relax this constraint.
        endVersionOpt = Some(update().version)
      }

      // After capping, check if startVersion is beyond the endVersion.
      // This can happen when all files in the batch come from the initial snapshot
      // (e.g., offset was bumped to next version due to END_INDEX, but no new commits exist).
      if (startVersion > endVersionOpt.get) {
        return new ClosableWrapper[DeltaSingleCommit](Iterator.empty).toClosable
      }
    } else {
      // When endOffset is empty (offset discovery), check if startVersion exceeds the current
      // latest version. The snapshot version captured at source initialization may be outdated.
      val currentLatestVersion: Long = update().version
      if (startVersion > currentLatestVersion) {
        return new ClosableWrapper[DeltaSingleCommit](Iterator.empty).toClosable
      }
    }

    tableManager.getSingleCommitIterator(
      startVersion, endVersionOpt, queryContext, failOnDataLoss)
  }

  override def getCommitActionsForCDC(
      startVersion: Long,
      failOnDataLoss: Boolean): ClosableIterator[(Long, Seq[Action])] =
    throw new UnsupportedOperationException("V2 CDC reads use getSingleCommitIterator.")

  override def collectActions(
      startVersion: Long,
      endVersionOpt: Option[Long]): ClosableIterator[(Long, Action)] = {
    val commits = tableManager.getSingleCommitIterator(
      startVersion, endVersionOpt, queryContext, options.failOnDataLoss)
    val actions = commits.flatMapWithClose { commit =>
      DeltaSource.createRewindableActionIterator(spark, commit)
        .withClose(_.map((commit.version, _)))
    }
    wrapIteratorWithCommitIteratorClose(actions, commits)
  }

  // The Kernel commits hold open resources, so closing the files also closes them.
  override def closeCommitsWithFiles(
      files: ClosableIterator[IndexedFile],
      commits: ClosableIterator[DeltaSingleCommit]): ClosableIterator[IndexedFile] =
    DeltaV2MicroBatchStreamUtils.wrapIteratorWithCommitIteratorClose(files, commits)
}
