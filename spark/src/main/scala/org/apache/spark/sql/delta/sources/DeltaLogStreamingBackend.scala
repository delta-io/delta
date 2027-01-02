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

import org.apache.spark.sql.delta.{DeltaHistoryManager, DeltaLog, DeltaOptions, DeltaSingleCommit, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.actions.{Action, Protocol}
import org.apache.spark.sql.delta.files.DeltaSourceSnapshot
import org.apache.spark.sql.delta.storage.ClosableIterator
import org.apache.spark.sql.delta.storage.ClosableIterator._

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.Expression

/**
 * The [[DeltaStreamingBackend]] backend that reads the table through a [[DeltaLog]].
 *
 * @param catalogTableOpt returns the catalog table to use for each read. A function, because a
 *                        streaming source can refresh its catalog table while it runs.
 * @param filters the filters that the source pushes down into its initial snapshot read.
 */
private[delta] class DeltaLogStreamingBackend(
    deltaLog: DeltaLog,
    catalogTableOpt: () => Option[CatalogTable],
    spark: SparkSession,
    options: DeltaOptions,
    filters: Seq[Expression]) extends DeltaStreamingBackend {

  override def update(): Snapshot = deltaLog.update(catalogTableOpt = catalogTableOpt())

  override def unsafeVolatileSnapshot: Snapshot = deltaLog.unsafeVolatileSnapshot

  override def unsafeVolatileTableId: String = deltaLog.unsafeVolatileTableId

  override def getSnapshotAt(version: Long): Snapshot =
    deltaLog.getSnapshotAt(version, catalogTableOpt = catalogTableOpt())

  override def getSnapshotFiles(snapshot: Snapshot): DeltaSourceSnapshot =
    new DeltaSourceSnapshot(spark, snapshot, filters)

  override def checkVersionExists(
      version: Long,
      mustBeRecreatable: Boolean,
      allowOutOfRange: Boolean): Unit = {
    // The streaming source has always checked the version without the catalog table. Keep that,
    // because the catalog table changes the latest version that the check compares against.
    deltaLog.history.checkVersionExists(
      version, catalogTableOpt = None, mustBeRecreatable, allowOutOfRange)
  }

  // `DeltaHistoryManager.getActiveCommitAtTime` updates the Delta log.
  override def getActiveCommitAtTime(
      timestamp: Timestamp,
      canReturnLastCommit: Boolean,
      mustBeRecreatable: Boolean,
      canReturnEarliestCommit: Boolean): DeltaHistoryManager.Commit =
    deltaLog.history.getActiveCommitAtTime(
      timestamp,
      catalogTableOpt = catalogTableOpt(),
      canReturnLastCommit = canReturnLastCommit,
      mustBeRecreatable = mustBeRecreatable,
      canReturnEarliestCommit = canReturnEarliestCommit)

  override def getSnapshotToValidateProtocol(version: Long): Snapshot = getSnapshotAt(version)

  override def protocolRead(protocol: Protocol, readSnapshot: SnapshotDescriptor): Unit =
    deltaLog.protocolRead(protocol)

  override def getSingleCommitIterator(
      startVersion: Long,
      failOnDataLoss: Boolean,
      endOffset: Option[DeltaSourceOffset]): ClosableIterator[DeltaSingleCommit] =
    deltaLog.getSingleCommitIterator(startVersion, catalogTableOpt(), failOnDataLoss).toClosable

  override def getCommitActionsForCDC(
      startVersion: Long,
      failOnDataLoss: Boolean): ClosableIterator[(Long, Seq[Action])] =
    deltaLog.getChanges(startVersion, catalogTableOpt(), failOnDataLoss,
      skipNoDataChangeFileActions = true).toClosable

  override def collectActions(
      startVersion: Long,
      endVersionOpt: Option[Long]): ClosableIterator[(Long, Action)] = {
    getSingleCommitIterator(startVersion, options.failOnDataLoss).takeWhile { commit =>
      endVersionOpt.forall(commit.version <= _)
    }.flatMapWithClose { commit =>
      DeltaSource.createRewindableActionIterator(spark, commit)
        .withClose(_.map((commit.version, _)))
    }
  }

  // A DeltaLog commit iterator holds nothing to close, so the files are returned as they are.
  override def closeCommitsWithFiles(
      files: ClosableIterator[IndexedFile],
      commits: ClosableIterator[DeltaSingleCommit]): ClosableIterator[IndexedFile] = files
}
