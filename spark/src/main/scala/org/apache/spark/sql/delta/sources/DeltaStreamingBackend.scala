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

package org.apache.spark.sql.delta.sources

import java.sql.Timestamp

import org.apache.spark.sql.delta.{DeltaHistoryManager, DeltaSingleCommit, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.actions.{Action, Protocol}
import org.apache.spark.sql.delta.files.DeltaSourceSnapshot
import org.apache.spark.sql.delta.storage.ClosableIterator


/**
 * The Delta log operations that the Delta streaming sources use to discover offsets. Source logic
 * that reads the table through this interface runs on either backend: [[DeltaLogStreamingBackend]]
 * (V1, `DeltaLog`) or `DeltaV2StreamingBackend` (V2, Kernel). Snapshots are always V1
 * [[Snapshot]]s.
 */
trait DeltaStreamingBackend {

  /**
   * Refreshes the table state and returns the latest snapshot. Both backends validate it against
   * the log, even when `spark.databricks.delta.stalenessLimit` is set.
   */
  def update(): Snapshot

  /**
   * The latest snapshot that the last refreshing call loaded ([[update]] or
   * [[getActiveCommitAtTime]]). Does not refresh the table state after the first refreshing call.
   * Before it, a backend can load the latest snapshot.
   */
  def unsafeVolatileSnapshot: Snapshot

  /** The table id of [[unsafeVolatileSnapshot]]. */
  def unsafeVolatileTableId: String

  /** Returns the snapshot at `version`. */
  def getSnapshotAt(version: Long): Snapshot

  /**
   * Returns the files of `snapshot` that the source reads as its initial snapshot, leaving out
   * files that the source's filters exclude. Throws if the backend cannot read `snapshot` as an
   * initial snapshot. The caller closes the result.
   */
  def getSnapshotFiles(snapshot: Snapshot): DeltaSourceSnapshot

  /**
   * Throws a version-not-found error if `version` is not in the available history.
   *
   * @param mustBeRecreatable if true, the snapshot at `version` must be recreatable.
   * @param allowOutOfRange if true, versions after the latest version do not cause an error.
   */
  def checkVersionExists(
      version: Long,
      mustBeRecreatable: Boolean,
      allowOutOfRange: Boolean): Unit

  /**
   * Returns the commit that was active at `timestamp`. Also refreshes the table state, so
   * [[unsafeVolatileSnapshot]] is at least as new as the returned commit.
   */
  def getActiveCommitAtTime(
      timestamp: Timestamp,
      canReturnLastCommit: Boolean,
      mustBeRecreatable: Boolean,
      canReturnEarliestCommit: Boolean): DeltaHistoryManager.Commit

  /**
   * Returns the snapshot at `version`, to validate its protocol. Throws a
   * [[org.apache.spark.sql.delta.DeltaUnsupportedTableFeatureException]] if this client
   * cannot read a table feature at `version`.
   */
  def getSnapshotToValidateProtocol(version: Long): Snapshot

  /**
   * Throws if this client cannot read a table with `protocol`, from a Protocol action in a commit
   * that the source reads. `readSnapshot` is the snapshot that the source reads with.
   */
  def protocolRead(protocol: Protocol, readSnapshot: SnapshotDescriptor): Unit

  // TODO: Remove endOffset once Kernel checks missing versions during iteration.
  // Without an end bound, Kernel may validate through the latest version and fail on
  // gaps beyond the batch's end offset before iteration begins.
  /**
   * Returns the commits from `startVersion` to the latest version, in version order.
   *
   * @param failOnDataLoss if true, throws if a commit in the range is missing.
   * @param endOffset optional batch end offset temporarily used to bound Kernel reads while Kernel
   *                  checks missing versions eagerly; ignored by DeltaLog.
   */
  def getSingleCommitIterator(
      startVersion: Long,
      failOnDataLoss: Boolean,
      endOffset: Option[DeltaSourceOffset] = None): ClosableIterator[DeltaSingleCommit]

  /**
   * Returns commits in version order with the actions used to assign CDC file indexes.
   * The caller applies the end offset and closes the iterator when it stops reading.
   */
  def getCommitActionsForCDC(
      startVersion: Long,
      failOnDataLoss: Boolean): ClosableIterator[(Long, Seq[Action])]

  /**
   * Collect all actions between start and end version, both inclusive
   */
  def collectActions(
      startVersion: Long,
      endVersionOpt: Option[Long]): ClosableIterator[(Long, Action)]

  /**
   * Returns `files`, the files read from `commits`, made to also close `commits` when it is
   * closed if this backend's commits hold resources. Called once per scan.
   */
  def closeCommitsWithFiles(
      files: ClosableIterator[IndexedFile],
      commits: ClosableIterator[DeltaSingleCommit]): ClosableIterator[IndexedFile]
}
