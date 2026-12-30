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
   * For catalog-managed tables, recent commits may still be staged. Backfill them before
   * reading the published commits so the compaction only covers published versions.
   *
   * This is a no-op if a compaction file for the exact `[startVersion, endVersion]` range already
   * exists (idempotent): the common case is short-circuited by an existence check that avoids
   * redundant reconciliation, and the write itself uses `overwrite = false` so a concurrent writer
   * that produced the same (deterministic) file cannot be clobbered.
   *
   * It is also a no-op if the combined size of the window's commit files exceeds
   * `deltaLog.minorCompaction.maxWindowSizeBytes`: reconciliation happens in a single in-memory log
   * replay on the driver, so this bounds the driver memory a single compaction can consume.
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
      catalogTableOpt: Option[CatalogTable] = None): Unit = {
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
    def elapsedMs: Long = System.currentTimeMillis() - startTimeMs

    // Idempotency fast path: skip the (potentially expensive) reconciliation and write if the
    // compaction file for this exact range already exists, e.g. because a concurrent writer
    // already produced it. This avoids recomputing the file in the common case; the write below
    // additionally closes the residual race window atomically via overwrite = false.
    if (fs.exists(compactedFilePath)) {
      logInfo(
        log"Skipping log compaction; file already exists " +
        log"${MDC(DeltaLogKeys.PATH, compactedFilePath)}")
      recordCompactionStats(deltaLog, LogCompactionMetrics(
        startVersion = startVersion,
        endVersion = endVersion,
        status = STATUS_SKIPPED,
        durationMs = elapsedMs,
        skipReason = Some(SKIP_REASON_TARGET_EXISTS)))
      return
    }

    // Driver-memory guard: the reconciliation below replays the whole window in a single
    // in-memory log replay on the driver (unlike checkpointing and snapshot construction, which
    // reconcile distributedly). A window containing very large commits could therefore pressure
    // driver memory, so skip compaction when the combined size of the window's commit files
    // exceeds the configured threshold. The commits remain available as individual delta files and
    // are subsumed by the next checkpoint; readers transparently fall back to them.
    val windowSizeBytes = windowCommitSizeBytes(deltaLog, snapshot, startVersion, endVersion)
    val maxWindowSizeBytes =
      SparkSession.active.conf.get(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_MAX_WINDOW_SIZE)
    if (maxWindowSizeBytes > 0 && windowSizeBytes > maxWindowSizeBytes) {
      logInfo(
        log"Skipping log compaction for versions " +
        log"[${MDC(DeltaLogKeys.START_VERSION, startVersion)}, " +
        log"${MDC(DeltaLogKeys.END_VERSION, endVersion)}]; window size " +
        log"${MDC(DeltaLogKeys.NUM_BYTES, windowSizeBytes)} exceeds the configured maximum " +
        log"${MDC(DeltaLogKeys.MAX_SIZE, maxWindowSizeBytes)}")
      recordCompactionStats(deltaLog, LogCompactionMetrics(
        startVersion = startVersion,
        endVersion = endVersion,
        status = STATUS_SKIPPED,
        durationMs = elapsedMs,
        skipReason = Some(SKIP_REASON_WINDOW_TOO_LARGE),
        windowSizeBytes = windowSizeBytes))
      return
    }

    snapshot.ensureCommitFilesBackfilled(catalogTableOpt)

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

    // Non-AMT readers can compare descriptors or physical DV objects. Check for conflicting
    // encodings using Spark's canonical path, but never rewrite the action itself.
    val canonicalPath = new DeltaLog.CanonicalPathFunction(() => hadoopConf)
    val descriptorIds = mutable.HashMap.empty[FileAction.UniqueFileActionTuple, String]
    def consistentDVIdentity(action: Action): Boolean = action match {
      case f: FileAction if !supportsAMT && f.deletionVector != null && f.deletionVector.isOnDisk =>
        val key = f.toUniqueFileActionTuple(deltaLog.dataPath, useObjectIdentity = true)
          .copy(fileURI = canonicalPath.canonicalize(f.pathAsUri))
        val id = f.deletionVector.legacyUniqueId
        descriptorIds.getOrElseUpdate(key, id) == id
      case _ => true
    }

    val ambiguousDV = (startVersion to endVersion).exists { version =>
      // Backfill guarantees the published path exists; the snapshot may still point at staging.
      val file = FileNames.unsafeDeltaFile(deltaLog.logPath, version)
      deltaLog.store.readAsIterator(file, hadoopConf).processAndClose { lines =>
        val (compatible, conflicting) = lines.map(Action.fromJson).span(consistentDVIdentity)
        logReplay.append(version, compatible)
        conflicting.hasNext
      }
    }

    // Kernel matches the original URIs against actions outside the window. If two keys
    // normalize to the same Spark key, collapsing them can lose a removal in Kernel, while
    // keeping both loses their commit order in Spark.
    val skipReason = if (ambiguousDV) {
      Some(SKIP_REASON_AMBIGUOUS_DV)
    } else if (logReplay.hasPathConflicts(canonicalPath.canonicalize)) {
      Some(SKIP_REASON_AMBIGUOUS_PATH)
    } else {
      None
    }
    if (skipReason.nonEmpty) {
      recordCompactionStats(deltaLog, LogCompactionMetrics(
        startVersion = startVersion,
        endVersion = endVersion,
        status = STATUS_SKIPPED,
        durationMs = elapsedMs,
        skipReason = skipReason,
        windowSizeBytes = windowSizeBytes))
      return
    }

    // Count the reconciled actions as a side effect while the store consumes the iterator below.
    var numActions = 0L
    val actionsToWrite = logReplay.checkpoint.map { action =>
      numActions += 1
      action.json
    }

    // Write with overwrite = false so that, in the residual race where another writer produced the
    // same compaction file between the existence check above and this write, we don't clobber it.
    // The reconciled content for a given [startVersion, endVersion] range is deterministic, so an
    // already-present file is equivalent; a FileAlreadyExistsException is therefore treated as a
    // successful no-op rather than an error.
    try {
      deltaLog.store.write(
        path = compactedFilePath,
        actions = actionsToWrite,
        overwrite = false,
        hadoopConf = hadoopConf)
    } catch {
      case _: FileAlreadyExistsException =>
        logInfo(
          log"Skipping log compaction; file already exists " +
          log"${MDC(DeltaLogKeys.PATH, compactedFilePath)}")
        recordCompactionStats(deltaLog, LogCompactionMetrics(
          startVersion = startVersion,
          endVersion = endVersion,
          status = STATUS_SKIPPED,
          durationMs = elapsedMs,
          skipReason = Some(SKIP_REASON_CONCURRENT_WRITE)))
        return
    }

    recordCompactionStats(deltaLog, LogCompactionMetrics(
      startVersion = startVersion,
      endVersion = endVersion,
      status = STATUS_COMPLETED,
      durationMs = elapsedMs,
      numCommitsCompacted = endVersion - startVersion + 1,
      numActions = numActions,
      compactedFileSizeBytes = fs.getFileStatus(compactedFilePath).getLen,
      windowSizeBytes = windowSizeBytes))

    logInfo(
      log"Created log compaction file " +
      log"${MDC(DeltaLogKeys.PATH, compactedFilePath)} " +
      log"for versions [${MDC(DeltaLogKeys.START_VERSION, startVersion)}, " +
      log"${MDC(DeltaLogKeys.END_VERSION, endVersion)}]")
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

  /** Emits a single log compaction telemetry event. */
  private def recordCompactionStats(deltaLog: DeltaLog, metrics: LogCompactionMetrics): Unit =
    recordDeltaEvent(deltaLog, opType = s"$OP_TYPE.stats", data = metrics)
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
