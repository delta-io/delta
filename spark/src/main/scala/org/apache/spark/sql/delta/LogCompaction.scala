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

import java.nio.file.FileAlreadyExistsException

import scala.collection.mutable

import org.apache.spark.sql.delta.actions.{Action, FileAction, InMemoryLogReplay}
import org.apache.spark.sql.delta.amt.AMTUtils
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, FileNames}
import org.apache.spark.sql.delta.util.FileNames.DeltaFile
import org.apache.hadoop.conf.Configuration

import org.apache.spark.internal.MDC
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.catalog.CatalogTable

/**
 * Utilities for creating log compaction files. A log compaction file aggregates the actions
 * from a range of commit files `[startVersion, endVersion]` into a single JSON file by following
 * the same action reconciliation rules as a checkpoint, but without full state reconstruction.
 *
 * Per the Delta protocol, log compaction files:
 *  - Reside in `_delta_log` and are named `<startVersion>.<endVersion>.compacted.json`.
 *  - Contain the reconciled actions for the commit range (one action per line), without
 *    `commitInfo` actions (these are stripped during reconciliation, same as checkpoints).
 *  - Are optional: writers may produce them and readers may consume them. They do not require any
 *    protocol or table-feature upgrade; readers that do not understand them simply ignore them.
 *  - Replace the corresponding individual commit files during snapshot construction on the read
 *    path, speeding it up while keeping the checkpoint interval high.
 */
object LogCompaction extends DeltaLogging {

  /** opType under which all log compaction telemetry is recorded. */
  private[delta] val OP_TYPE = "delta.logCompaction"

  // Possible values of `LogCompactionMetrics.status`.
  private[delta] val STATUS_COMPLETED = "completed"
  private[delta] val STATUS_SKIPPED = "skipped"

  // Possible values of `LogCompactionMetrics.skipReason` (only set when status is "skipped").
  private[delta] val SKIP_REASON_TARGET_EXISTS = "targetAlreadyExists"
  private[delta] val SKIP_REASON_CONCURRENT_WRITE = "concurrentlyCreated"
  private[delta] val SKIP_REASON_WINDOW_TOO_LARGE = "windowTooLarge"
  private[delta] val SKIP_REASON_AMBIGUOUS_PATH = "ambiguousFilePath"
  private[delta] val SKIP_REASON_AMBIGUOUS_DV = "ambiguousDeletionVectorIdentity"

  /**
   * Creates a log compaction file for the table covering commits `[startVersion, endVersion]`
   * (both inclusive). The resulting file contains the reconciled actions for the range (following
   * the same rules as checkpoint creation) without `commitInfo`.
   *
   * For catalog-managed tables, backfill through `endVersion` before reading the commits.
   * A racing writer may have advanced the supplied snapshot beyond the compaction window.
   *
   * An existing compaction for the same range is skipped before replay. If writers race, they
   * reconcile the same published commits, so either complete file can be used.
   *
   * It is also a no-op if the combined size of the window's commit files exceeds
   * `deltaLog.minorCompaction.maxWindowSizeBytes`. This limits the raw input to the driver's
   * in-memory replay, not its heap usage.
   * Windows with ambiguous file paths or deletion vector identities are skipped to preserve
   * replay order.
   *
   * Each invocation emits a `delta.logCompaction.stats` telemetry event (see
   * [[LogCompactionMetrics]]) capturing the outcome (completed / skipped with a reason), duration,
   * number of commits and actions, and the resulting file size.
   *
   * @param deltaLog The [[DeltaLog]] instance for the table.
   * @param snapshot A snapshot at or after `endVersion`, used to resolve commit file paths.
   * @param startVersion The start version of the compaction range (inclusive).
   * @param endVersion The end version of the compaction range (inclusive).
   * @param catalogTableOpt Catalog metadata used to backfill catalog-managed commits.
   */
  def compact(
      deltaLog: DeltaLog,
      snapshot: Snapshot,
      startVersion: Long,
      endVersion: Long,
      catalogTableOpt: Option[CatalogTable]): Unit = {
    require(startVersion >= 0, s"startVersion ($startVersion) must be non-negative")
    require(
      endVersion > startVersion,
      s"endVersion ($endVersion) must be greater than startVersion ($startVersion)")
    require(
      endVersion <= snapshot.version,
      s"endVersion ($endVersion) must not exceed the snapshot version (${snapshot.version})")

    val hadoopConf = deltaLog.newDeltaHadoopConf()
    val compactedFilePath =
      FileNames.compactedDeltaFile(deltaLog.logPath, startVersion, endVersion)
    val fs = deltaLog.logPath.getFileSystem(hadoopConf)
    val startTimeMs = System.currentTimeMillis()

    // An existing target needs no commit lookups. Check the raw window size before backfill.
    val targetExists = fs.exists(compactedFilePath)
    val windowSizeBytes = if (targetExists) {
      0L
    } else {
      windowCommitSizeBytes(deltaLog, snapshot, startVersion, endVersion)
    }
    lazy val maxWindowSizeBytes =
      SparkSession.active.conf.get(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_MAX_WINDOW_SIZE)
    var numActions = 0L
    val skipReason: Option[String] = if (targetExists) {
      Some(SKIP_REASON_TARGET_EXISTS)
    } else if (maxWindowSizeBytes > 0 && windowSizeBytes > maxWindowSizeBytes) {
      logInfo(
        log"Skipping log compaction for versions " +
        log"[${MDC(DeltaLogKeys.START_VERSION, startVersion)}, " +
        log"${MDC(DeltaLogKeys.END_VERSION, endVersion)}]; window size " +
        log"${MDC(DeltaLogKeys.NUM_BYTES, windowSizeBytes)} exceeds the configured maximum " +
        log"${MDC(DeltaLogKeys.MAX_SIZE, maxWindowSizeBytes)}")
      Some(SKIP_REASON_WINDOW_TOO_LARGE)
    } else {
      snapshot.ensureCommitFilesBackfilledThrough(endVersion, catalogTableOpt)
      replayWindow(deltaLog, snapshot, startVersion, endVersion, hadoopConf) match {
        case Left(reason) => Some(reason)
        case Right(actions) =>
          val jsonActions = actions.map { action =>
            numActions += 1
            action.json
          }
          // Like V2 JSON checkpoints, write directly only where partial writes are hidden.
          // This keeps compactions out of S3DynamoDBLogStore's commit recovery, which only
          // repairs the latest entry. A compaction sorts before the commits it covers.
          val overwrite = !deltaLog.store.isPartialWriteVisible(compactedFilePath, hadoopConf)
          try {
            deltaLog.store.write(compactedFilePath, jsonActions, overwrite, hadoopConf)
            None
          } catch {
            // Another writer may have published the same range after our existence check.
            case _: FileAlreadyExistsException => Some(SKIP_REASON_CONCURRENT_WRITE)
          }
      }
    }

    val completed = skipReason.isEmpty
    val alreadyCreated = targetExists || skipReason.contains(SKIP_REASON_CONCURRENT_WRITE)
    val metrics = LogCompactionMetrics(
      startVersion = startVersion,
      endVersion = endVersion,
      status = if (completed) STATUS_COMPLETED else STATUS_SKIPPED,
      durationMs = System.currentTimeMillis() - startTimeMs,
      skipReason = skipReason,
      numCommitsCompacted = if (completed) endVersion - startVersion + 1 else 0L,
      numActions = if (completed) numActions else 0L,
      compactedFileSizeBytes = if (completed) fs.getFileStatus(compactedFilePath).getLen else 0L,
      windowSizeBytes = if (alreadyCreated) 0L else windowSizeBytes)
    recordDeltaEvent(deltaLog, opType = s"$OP_TYPE.stats", data = metrics)

    if (completed) {
      logInfo(
        log"Created log compaction file " +
        log"${MDC(DeltaLogKeys.PATH, compactedFilePath)} " +
        log"for versions [${MDC(DeltaLogKeys.START_VERSION, startVersion)}, " +
        log"${MDC(DeltaLogKeys.END_VERSION, endVersion)}]")
    } else if (alreadyCreated) {
      logInfo(
        log"Skipping log compaction; file already exists " +
        log"${MDC(DeltaLogKeys.PATH, compactedFilePath)}")
    }
  }

  /** Returns a skip reason if the window cannot be replayed unambiguously. */
  private def replayWindow(
      deltaLog: DeltaLog,
      snapshot: Snapshot,
      startVersion: Long,
      endVersion: Long,
      hadoopConf: Configuration): Either[String, Iterator[Action]] = {
    val supportsAMT = AMTUtils.amtSupported(snapshot.protocol, isPreviewCompatible = true)
    val logReplay = new InMemoryLogReplay(
      minFileRetentionTimestamp = None,
      minSetTransactionRetentionTimestamp = None,
      tableRoot = deltaLog.dataPath,
      // Persist protocol identities, not the writer session's choice of DV comparison.
      useDeletionVectorObjectIdentity = supportsAMT,
      // Existing AMT leaf references still matter after AMT writes have been turned off.
      retainFirstBackreference = supportsAMT,
      // A compaction file incrementally replaces its commit range, so (unlike a checkpoint) it
      // must retain `removed = true` DomainMetadata tombstones to suppress earlier adds.
      retainDomainMetadataTombstones = true)

    val canonicalPath = new DeltaLog.CanonicalPathFunction(() => hadoopConf)
    val descriptorIds = mutable.HashMap.empty[FileAction.UniqueFileActionTuple, String]

    // URI equality can merge distinct Spark partition keys (e.g. %2B and %2b). Compare the
    // strings before append replaces the previous action and loses its spelling.
    def differentSparkPath(file: FileAction): Boolean =
      logReplay.getFileAction(file).exists { previous =>
        previous.path != file.path && canonicalPath(previous.path) != canonicalPath(file.path)
      }

    def conflictReason(action: Action): Option[String] = action match {
      case f: FileAction if FileAction.isAddOrRemove(f) && differentSparkPath(f) =>
        Some(SKIP_REASON_AMBIGUOUS_PATH)
      // Non-AMT readers can compare descriptors or physical DV objects.
      case f: FileAction if !supportsAMT && f.deletionVector != null && f.deletionVector.isOnDisk =>
        val key = f.toUniqueFileActionTuple(deltaLog.dataPath, useObjectIdentity = true)
          .copy(fileURI = canonicalPath.canonicalize(f.pathAsUri))
        val id = f.deletionVector.legacyUniqueId
        Option.when(descriptorIds.getOrElseUpdate(key, id) != id)(SKIP_REASON_AMBIGUOUS_DV)
      case _ => None
    }

    var conflict = Option.empty[String]
    val versions = (startVersion to endVersion).iterator
    while (versions.hasNext && conflict.isEmpty) {
      val version = versions.next()
      // Backfill guarantees the published path exists; the snapshot may still point at staging.
      val file = FileNames.unsafeDeltaFile(deltaLog.logPath, version)
      deltaLog.store.readAsIterator(file, hadoopConf).processAndClose { lines =>
        val compatible = lines.map(Action.fromJson).takeWhile { action =>
          conflict = conflictReason(action)
          conflict.isEmpty
        }
        logReplay.append(version, compatible)
      }
    }

    conflict match {
      case Some(reason) => Left(reason)
      // Conversely, distinct URIs can normalize to the same Spark key. Kernel needs the
      // original URIs, but keeping both actions in one file loses their commit order in Spark.
      case None if logReplay.hasPathConflicts(canonicalPath.canonicalize) =>
        Left(SKIP_REASON_AMBIGUOUS_PATH)
      case None => Right(logReplay.checkpoint)
    }
  }

  /**
   * Returns the combined size, in bytes, of the commit files for versions
   * `[startVersion, endVersion]`. Reuses the snapshot's listed non-compacted files where possible.
   * Missing entries (for example, before the snapshot's checkpoint) are statted individually:
   * compacted file sizes cannot bound the raw commits that the writer actually replays.
   */
  private def windowCommitSizeBytes(
      deltaLog: DeltaLog,
      snapshot: Snapshot,
      startVersion: Long,
      endVersion: Long): Long = {
    val segment = snapshot.logSegment
    val commitFiles = segment.deltaAtCheckpointVersionOpt.iterator ++
      segment.nonCompactedDeltasOpt.getOrElse(segment.deltas).iterator
    val knownSizes = commitFiles.collect {
      case DeltaFile(fileStatus, version) if version >= startVersion && version <= endVersion =>
        version -> fileStatus.getLen
    }.toMap
    lazy val hadoopConf = deltaLog.newDeltaHadoopConf()
    lazy val fileProvider = DeltaCommitFileProvider(snapshot)
    (startVersion to endVersion).iterator.map { version =>
      knownSizes.getOrElse(version, {
        val file = fileProvider.deltaFile(version)
        file.getFileSystem(hadoopConf).getFileStatus(file).getLen
      })
    }.sum
  }
}

/**
 * Telemetry for a single [[LogCompaction.compact]] invocation, emitted as the JSON blob of the
 * `delta.logCompaction.stats` event.
 *
 * @param startVersion The (inclusive) start version of the compaction range.
 * @param endVersion The (inclusive) end version of the compaction range.
 * @param status `completed` if a file was written, `skipped` otherwise (see `skipReason`).
 * @param durationMs Wall-clock time spent in `compact`, in milliseconds.
 * @param skipReason When `status == skipped`, why it was skipped (see `SKIP_REASON_*`).
 * @param numCommitsCompacted Number of commit files reconciled into the compaction file.
 * @param numActions Number of actions written to the compaction file.
 * @param compactedFileSizeBytes Size of the written compaction file, in bytes.
 * @param windowSizeBytes Combined size of the window's commit files, in bytes (the value the
 *                        driver-memory guard checks).
 */
case class LogCompactionMetrics(
    startVersion: Long,
    endVersion: Long,
    status: String,
    durationMs: Long,
    skipReason: Option[String] = None,
    numCommitsCompacted: Long = 0L,
    numActions: Long = 0L,
    compactedFileSizeBytes: Long = 0L,
    windowSizeBytes: Long = 0L)
