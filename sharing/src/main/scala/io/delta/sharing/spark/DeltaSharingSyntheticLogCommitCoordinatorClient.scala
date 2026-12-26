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


package io.delta.sharing.spark

import java.util.{Collections, Iterator => JIterator, Map => JMap, Optional}

import org.apache.spark.sql.delta.{DeltaIllegalStateException, DeltaUnsupportedOperationException}
import org.apache.spark.sql.delta.util.FileNames
import io.delta.storage.LogStore
import io.delta.storage.commit.{
  Commit,
  CommitCoordinatorClient,
  CommitResponse,
  GetCommitsResponse,
  TableDescriptor,
  TableIdentifier,
  UpdatedActions
}
import io.delta.storage.commit.actions.{AbstractMetadata, AbstractProtocol}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path


/**
 * The recipient-local commit coordinator of a synthetic Delta Sharing log that retains the
 * `catalogManaged` table feature.
 *
 * A Delta Sharing recipient rebuilds the fetched actions as a synthetic Delta log under the
 * `delta-sharing-log` scheme (see [[DeltaSharingLogFileSystem]]). Every fetched commit is already
 * a backfilled JSON file in that log, so the coordinator never has additional commits to supply.
 * It reports the highest version represented in the log: 0 for a batch snapshot, whose provider
 * version can be anything, and the highest constructed version for a stream, independently of the
 * provider's latest version and the stream's processing offset.
 *
 * The client is stateless: each [[getCommits]] call lists the descriptor's log path, so separate
 * synthetic logs, refreshes, cleanup and restart reconstruction need no other bookkeeping.
 *
 * @param hadoopConf the Hadoop configuration that resolves the `delta-sharing-log` file system.
 */
class DeltaSharingSyntheticLogCommitCoordinatorClient(hadoopConf: Configuration)
    extends CommitCoordinatorClient {

  import DeltaSharingSyntheticLogCommitCoordinatorClient._

  /**
   * Returns no commits and the highest version of a Delta JSON file in the
   * descriptor's current synthetic log listing. The request bounds apply only to the returned
   * unbackfilled commits. This coordinator never returns any, so the bounds do not affect the
   * response's latest table version.
   *
   * @throws java.io.FileNotFoundException if the synthetic log has no listing, e.g. after cleanup.
   * @throws DeltaIllegalStateException if the log is not a synthetic log, or if the listing
   *         contains no versioned Delta file.
   */
  override def getCommits(
      tableDescriptor: TableDescriptor,
      startVersion: java.lang.Long,
      endVersion: java.lang.Long): GetCommitsResponse = {
    val logPath = tableDescriptor.getLogPath
    // Only the synthetic log filesystem hands out this client. Reporting a local version for any
    // other table could hide its unbackfilled commits, so fail closed.
    if (logPath.toUri.getScheme != DeltaSharingLogFileSystem.SCHEME) {
      throw new DeltaIllegalStateException(
        errorClass = "DELTA_SHARING_SYNTHETIC_LOG_UNEXPECTED_TABLE")
    }
    // DeltaSharingLogFileSystem.listStatus exhausts the BlockManager listing itself, which
    // releases its reader lock, and throws FileNotFoundException when the listing is missing.
    val latestVersionOpt = logPath
      .getFileSystem(hadoopConf)
      .listStatus(logPath)
      .iterator
      .flatMap { status =>
        status.getPath match {
          case FileNames.DeltaFile(_, version) => Some(version)
          // Checkpoints do not advance the JSON watermark used by DeltaLog reconciliation.
          case _ => None
        }
      }
      .reduceOption(_ max _)
    val latestVersion = latestVersionOpt.getOrElse {
      throw new DeltaIllegalStateException(
        errorClass = "DELTA_SHARING_SYNTHETIC_LOG_NO_COMMIT_FILE")
    }
    new GetCommitsResponse(Collections.emptyList[Commit](), latestVersion)
  }

  override def registerTable(
      logPath: Path,
      tableIdentifier: Optional[TableIdentifier],
      currentVersion: Long,
      currentMetadata: AbstractMetadata,
      currentProtocol: AbstractProtocol): JMap[String, String] = {
    throw readOnlyError()
  }

  override def commit(
      logStore: LogStore,
      hadoopConf: Configuration,
      tableDescriptor: TableDescriptor,
      commitVersion: Long,
      actions: JIterator[String],
      updatedActions: UpdatedActions): CommitResponse = {
    throw readOnlyError()
  }

  /**
   * Synthetic logs have no unbackfilled commits, so ensureCommitFilesBackfilled skips this call.
   * This read-only coordinator rejects backfill requests.
   */
  override def backfillToVersion(
      logStore: LogStore,
      hadoopConf: Configuration,
      tableDescriptor: TableDescriptor,
      version: Long,
      lastKnownBackfilledVersion: java.lang.Long): Unit = {
    throw readOnlyError()
  }

  /**
   * Instances are interchangeable: they hold no table state, and each one reads the descriptor's
   * synthetic log through the same file system.
   */
  override def semanticEquals(other: CommitCoordinatorClient): Boolean =
    other != null && other.getClass == getClass
}

object DeltaSharingSyntheticLogCommitCoordinatorClient {

  private def readOnlyError(): Throwable =
    new DeltaUnsupportedOperationException(errorClass = "DELTA_SHARING_SYNTHETIC_LOG_READ_ONLY")
}
