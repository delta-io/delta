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

package org.apache.spark.sql.delta.actions

import java.net.URI

import org.apache.spark.sql.delta.actions.FileAction.UniqueFileActionTuple
import org.apache.hadoop.fs.Path

import org.apache.spark.SparkException

/**
 * Replays a history of actions, resolving them to produce the current state
 * of the table. The protocol for resolution is as follows:
 *  - The most recent [[AddFile]] and accompanying metadata for any `(path, dv id)` tuple wins.
 *  - [[RemoveFile]] deletes a corresponding [[AddFile]] and is retained as a
 *    tombstone until `minFileRetentionTimestamp` has passed. If `minFileRetentionTimestamp` is
 *    None, all [[RemoveFile]] actions are retained.
 *    A [[RemoveFile]] "corresponds" to the [[AddFile]] that matches both the parquet file URI
 *    *and* the deletion vector id (if any).
 *  - The most recent version for any `appId` in a [[SetTransaction]] wins.
 *  - The most recent [[DomainMetadata]] for any `domain` wins. A `removed = true` action is a
 *    tombstone: it is excluded from the output by default (snapshot/checkpoint semantics), but
 *    retained when `retainDomainMetadataTombstones` is set, so that an incremental log compaction
 *    can suppress an earlier `add` that precedes the compacted window.
 *  - The most recent [[Metadata]] wins.
 *  - The most recent [[Protocol]] version wins.
 *  - For each `(path, dv id)` tuple, this class should always output only one [[FileAction]]
 *    (either [[AddFile]] or [[RemoveFile]])
 *
 * This class is not thread safe.
 *
 * @param retainFirstBackreference Whether to retain the first non-empty back reference for each
 *                                 UniqueFileActionTuple or let the last action win.
 *
 */
class InMemoryLogReplay(
    minFileRetentionTimestamp: Option[Long],
    minSetTransactionRetentionTimestamp: Option[Long],
    tableRoot: Path,
    useDeletionVectorObjectIdentity: Boolean,
    retainFirstBackreference: Boolean = false,
    retainDomainMetadataTombstones: Boolean = false) extends LogReplay {

  private val replay = new InMemoryLogReplayState(
    minFileRetentionTimestamp,
    minSetTransactionRetentionTimestamp,
    tableRoot,
    useDeletionVectorObjectIdentity,
    retainFirstBackreference = retainFirstBackreference,
    retainDomainMetadataTombstones = retainDomainMetadataTombstones)


  override def append(version: Long, actions: Iterator[Action]): Unit =
    replay.append(version, actions)

  /**
   * Appends actions representing the inclusive commit range `[startVersion, endVersion]`.
   * This provides clear semantics when replaying compacted deltas.
   */
  def append(startVersion: Long, endVersion: Long, actions: Iterator[Action]): Unit =
    replay.append(startVersion, endVersion, actions)

  private def requireAddFile(file: AddFileLike): AddFile = file match {
    case add: AddFile => add
    case _ => throw SparkException.internalError("Expected AddFile in classic log replay.")
  }

  private def getLiveFiles: Iterator[AddFile] = {
    if (retainFirstBackreference) {
      replay.liveFilesByKey.iterator.map { case (uniquePath, file) =>
        val add = requireAddFile(file)
        replay.getFirstBackReference(uniquePath)
          .map(preservedBackReference => add.copy(backReference = Some(preservedBackReference)))
          .getOrElse(add)
      }
    } else {
      replay.liveFilesByKey.valuesIterator.map(requireAddFile)
    }
  }

  private[delta] def getTransactions: Iterable[SetTransaction] = replay.getTransactions
  private[delta] def getDomainMetadatas: Iterable[DomainMetadata] = replay.getDomainMetadatas

  /** The last action for this replay key, including its original path spelling. */
  private[delta] def getFileAction(file: FileAction): Option[FileAction] = {
    val key = file.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity)
    replay.liveFilesByKey.get(key).map(requireAddFile).orElse(replay.getTombstone(key))
  }

  /** Whether two distinct file keys would become indistinguishable after path normalization. */
  private[delta] def hasPathConflicts(canonicalize: URI => URI): Boolean =
    replay.hasPathConflicts(canonicalize)

  /**
   * Returns the most recent [[Protocol]] seen during replay, or None if no Protocol action was
   * seen during the replay.
   */
  private[delta] def getProtocol: Option[Protocol] = replay.getProtocol
  /**
   * Returns the most recent [[Metadata]] seen during replay, or None if no Metadata action was
   * seen during the replay.
   */
  private[delta] def getMetadata: Option[Metadata] = replay.getMetadata

  /** Returns the current state of the Table as an iterator of actions. */
  override def checkpoint: Iterator[Action] = {
    val fileActions = (getLiveFiles ++ replay.getTombstones).toSeq.sortBy(_.path)

    getProtocol.toIterator ++
    getMetadata.toIterator ++
    getDomainMetadatas ++
    getTransactions ++
    fileActions.toIterator
  }

  /** Returns all [[AddFile]] actions after the Log Replay */
  private[delta] def allFiles: Seq[AddFile] =
    replay.liveFilesByKey.valuesIterator.map(requireAddFile).toSeq
}

/**
 * Replays log actions over `AddFile` and native AMT root entries through `AddFileLike`.
 * Classic replay supplies `AddFile`; AMT replay also supplies native root rows.
 * `initialFiles` holds live root entries with no leaf backreferences.
 */
private[delta] class InMemoryLogReplayState(
    minFileRetentionTimestamp: Option[Long],
    minSetTransactionRetentionTimestamp: Option[Long],
    tableRoot: Path,
    useDeletionVectorObjectIdentity: Boolean,
    retainFirstBackreference: Boolean = false,
    initialFiles: Iterator[AddFileLike] = Iterator.empty,
    retainDomainMetadataTombstones: Boolean = false) {

  private var currentProtocolVersion: Protocol = null
  private var currentVersion: Long = -1
  private var currentMetaData: Metadata = null
  private val transactions = new scala.collection.mutable.HashMap[String, SetTransaction]()
  private val domainMetadatas = collection.mutable.Map.empty[String, DomainMetadata]
  private val activeFiles =
    new scala.collection.mutable.HashMap[UniqueFileActionTuple, AddFileLike]()
  initialFiles.foreach { file =>
    val key = file.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity)
    activeFiles(key) = file
  }
  // Only the last removal per key survives, whether or not the add was in this replay.
  private val tombstones =
    new scala.collection.mutable.HashMap[UniqueFileActionTuple, RemoveFile]()
  // The first seen non-empty AMT BackReference for each unique file action.
  private lazy val firstBackReferences =
    new scala.collection.mutable.HashMap[UniqueFileActionTuple, BackReference]()

  def append(version: Long, actions: Iterator[Action]): Unit =
    append(version, version, actions)

  /**
   * Appends actions representing the inclusive commit range `[startVersion, endVersion]`.
   * This provides clear semantics when replaying compacted deltas.
   */
  def append(startVersion: Long, endVersion: Long, actions: Iterator[Action]): Unit = {
    val rangeStr = s"[$startVersion, $endVersion]"
    require(startVersion <= endVersion, s"Attempted to replay invalid version range $rangeStr")
    assert(currentVersion == -1 || startVersion == currentVersion + 1,
      s"Attempted to replay version range $rangeStr, but state is at $currentVersion")
    currentVersion = endVersion

    actions.foreach {
      case a: SetTransaction =>
        transactions(a.appId) = a
      case a: DomainMetadata if a.removed && !retainDomainMetadataTombstones =>
        domainMetadatas.remove(a.domain)
      case a: DomainMetadata =>
        domainMetadatas(a.domain) = a
      case _: CheckpointOnlyAction => // Ignore this while doing LogReplay
      case a: Metadata =>
        currentMetaData = a
      case a: Protocol =>
        currentProtocolVersion = a
      case add: AddFile =>
        val uniquePath = add.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity)
        activeFiles(uniquePath) = add.copy(dataChange = false)
        tombstones.remove(uniquePath)
        if (retainFirstBackreference) {
          add.backReference.foreach(br => firstBackReferences.getOrElseUpdate(uniquePath, br))
        }
      case remove: RemoveFile =>
        val uniquePath =
          remove.toUniqueFileActionTuple(tableRoot, useDeletionVectorObjectIdentity)
        activeFiles.remove(uniquePath)
        tombstones(uniquePath) = remove
        if (retainFirstBackreference) {
          remove.backReference.foreach(br => firstBackReferences.getOrElseUpdate(uniquePath, br))
        }
      case _: CommitInfo => // do nothing
      case _: AddCDCFile => // do nothing
      case _: Checkpoint => // AMT pointer; the manifest tree is loaded separately.
      case null => // Some crazy future feature. Ignore
    }
  }

  // Callers that retain the live set across appends must take a snapshot.
  def liveFilesByKey: collection.Map[UniqueFileActionTuple, AddFileLike] = activeFiles

  def liveFiles: Seq[AddFileLike] = activeFiles.values.toSeq

  def getFirstBackReference(key: UniqueFileActionTuple): Option[BackReference] =
    firstBackReferences.get(key)

  def getTombstone(key: UniqueFileActionTuple): Option[RemoveFile] = tombstones.get(key)

  def hasPathConflicts(canonicalize: URI => URI): Boolean = {
    // Replay retains every distinct key as either a live file or a tombstone. Reuse those
    // indexes for canonical paths, so only non-canonical spellings need extra memory.
    val aliases = new scala.collection.mutable.HashSet[UniqueFileActionTuple]()
    (activeFiles.keysIterator ++ tombstones.keysIterator).exists { key =>
      val uri = canonicalize(key.fileURI)
      uri != key.fileURI && {
        val canonical = key.copy(fileURI = uri)
        activeFiles.contains(canonical) || tombstones.contains(canonical) || !aliases.add(canonical)
      }
    }
  }

  def getTombstones: Iterable[RemoveFile] = {
    tombstones.iterator.filter { case (_, remove) =>
      minFileRetentionTimestamp.forall(remove.delTimestamp > _)
    }.map { case (uniquePath, remove) =>
      if (retainFirstBackreference) {
        remove.copy(dataChange = false, backReference = firstBackReferences.get(uniquePath))
      } else {
        remove.copy(dataChange = false)
      }
    }.toSeq
  }

  def getTransactions: Iterable[SetTransaction] = {
    minSetTransactionRetentionTimestamp match {
      case None => transactions.values
      case Some(timestamp) =>
        transactions.values.filter { txn => txn.lastUpdated.exists(_ > timestamp) }
    }
  }

  def getDomainMetadatas: Iterable[DomainMetadata] = domainMetadatas.values

  def getProtocol: Option[Protocol] = Option(currentProtocolVersion)
  def getMetadata: Option[Metadata] = Option(currentMetaData)

}
