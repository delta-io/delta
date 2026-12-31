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

import java.io.FileNotFoundException
import java.util.UUID
import java.util.concurrent.{Future, TimeUnit}

import scala.collection.mutable
import scala.concurrent.duration.Duration
import scala.math.Ordering.Implicits._
import scala.util.Try
import scala.util.control.NonFatal

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.sql.delta.AMTCheckpoint.{AMTCheckpointProviderUpdateMetrics, AMTReconciliationResult}
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.actions.{Action, Checkpoint, CheckpointMetadata, CommitInfo, LastManifestCommit, Metadata, SidecarFile, SingleAction}
import org.apache.spark.sql.delta.amt.{AMTCheckpointProvider, AMTCheckpointProviderBase, AMTDowngrade, AMTTriggerMode, AMTUsageLogs, AMTUtils, AMTWriteResult, AMTWriterManager, DataManifestEntry, UninitializedAMTCheckpointProvider}
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.storage.LogStore
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, DeltaFileOperations, DeltaLogGroupingIterator, FileNames}
import org.apache.spark.sql.delta.util.{Utils => DeltaUtils}
import org.apache.spark.sql.delta.util.FileNames._
import org.apache.spark.sql.delta.util.JsonUtils
import org.apache.spark.sql.util.ScalaExtensions._
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FileSystem, Path}
import org.apache.hadoop.mapred.{JobConf, TaskAttemptContextImpl, TaskAttemptID}
import org.apache.hadoop.mapreduce.{Job, TaskType}
import org.apache.parquet.hadoop.{ParquetFileWriter, ParquetOutputFormat}

import org.apache.spark.TaskContext
import org.apache.spark.internal.MDC
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.{Column, DataFrame, Dataset, Row, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Cast, ElementAt, Literal}
import org.apache.spark.sql.delta.expressions.DecodeNestedZ85EncodedVariant
import org.apache.spark.sql.delta.schema.SchemaUtils
import org.apache.spark.sql.delta.shims.VariantShreddingShims
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.datasources.{OutputWriter, OutputWriterFactory}
import org.apache.spark.sql.execution.datasources.FileFormat
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.functions.{coalesce, col, struct, when}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.{LongAccumulator, SerializableConfiguration, ThreadUtils, Utils}

/**
 * A class to help with comparing checkpoints with each other, where we may have had concurrent
 * writers that checkpoint with different number of parts.
 * The `numParts` field will be present only for multipart checkpoints (represented by
 * Format.WITH_PARTS).
 * The `fileName` field is present only for V2 Checkpoints (represented by Format.V2)
 * These additional fields are used as a tie breaker when comparing multiple checkpoint
 * instance of same Format for the same `version`.
 */
case class CheckpointInstance(
    version: Long,
    format: CheckpointInstance.Format,
    fileName: Option[String] = None,
    numParts: Option[Int] = None,
    manifestCommitVersion: Option[Long] = None) extends Ordered[CheckpointInstance] {

  import CheckpointInstance.Format

  // Assert that numParts are present when checkpoint format is Format.WITH_PARTS or Format.AMT.
  // For other formats, numParts must be None.
  require(Set(Format.WITH_PARTS, Format.AMT).contains(format) == numParts.isDefined,
    s"numParts ($numParts) must be present for checkpoint formats " +
      s"${Format.WITH_PARTS.name} and ${Format.AMT.name}")
  // Assert that filePath is present only when checkpoint format is Format.V2.
  // For other formats, filePath must be None.
  require((format == Format.V2) == fileName.isDefined,
    s"fileName ($fileName) must be present for checkpoint format ${Format.V2.name}")
  // Assert that lastManifestCommit is present only when checkpoint format is Format.AMT.
  // For other formats, lastManifestCommit must be None.
  require((format == CheckpointInstance.Format.AMT) == manifestCommitVersion.isDefined,
    s"manifestCommitVersion ($manifestCommitVersion) must only be present for checkpoint format" +
      s"${Format.AMT.name}")

  /**
   * Returns a [[CheckpointProvider]] which can tell the files corresponding to this
   * checkpoint.
   * The `lastCheckpointInfoHint` might be passed to [[CheckpointProvider]] so that underlying
   * [[CheckpointProvider]] provides more precise info.
   */
  def getCheckpointProvider(
      deltaLog: DeltaLog,
      filesForCheckpointConstruction: Seq[FileStatus],
      lastCheckpointInfoHint: Option[LastCheckpointInfo] = None)
    : UninitializedCheckpointProvider = {
    val logPath = deltaLog.logPath
    val lastCheckpointInfo = lastCheckpointInfoHint.filter(cm => CheckpointInstance(cm) == this)
    val cpFiles = filterFiles(deltaLog, filesForCheckpointConstruction)
    format match {
      case CheckpointInstance.Format.AMT =>
        val lastAMTCheckpointInfo = lastCheckpointInfo.flatMap(_.amtCheckpoint).getOrElse {
          throw new IllegalStateException(
            s"AMT checkpoint instance at version $version requires a LastCheckpointInfo with " +
              s"an amtCheckpoint, but none was provided.")
        }
        val checkpointAction = lastAMTCheckpointInfo.checkpoint.getOrElse {
          // When we omit the checkpoint action to prevent _last_checkpoint file from being too
          // large, we need a fallback mechanism. For now, we expect it to be always present.
          throw new IllegalStateException("AMT checkpoint action is expected to be always present.")
        }
        new UninitializedAMTCheckpointProvider(
          deltaLog, checkpointAction, lastAMTCheckpointInfo.manifestCommitVersion)
      // Treat single file checkpoints also as V2 Checkpoints because we don't know if it is
      // actually a V2 checkpoint until we read it.
      case CheckpointInstance.Format.V2 | CheckpointInstance.Format.SINGLE =>
        assert(cpFiles.size == 1)
        val fileStatus = cpFiles.head
        if (format == CheckpointInstance.Format.V2) {
          val hadoopConf = deltaLog.newDeltaHadoopConf()
          UninitializedV2CheckpointProvider(
            version,
            fileStatus,
            logPath,
            hadoopConf,
            deltaLog.options,
            deltaLog.store,
            lastCheckpointInfo)
        } else {
          UninitializedV1OrV2ParquetCheckpointProvider(
            version, fileStatus, logPath, lastCheckpointInfo)
        }
      case CheckpointInstance.Format.WITH_PARTS =>
        PreloadedCheckpointProvider(cpFiles, lastCheckpointInfo)
      case CheckpointInstance.Format.AMT =>
        throw DeltaErrors.assertionFailedError(
          s"checkpoint format ${CheckpointInstance.Format.AMT.name} is not readable yet")
      case CheckpointInstance.Format.SENTINEL =>
        throw DeltaErrors.assertionFailedError(
          s"invalid checkpoint format ${CheckpointInstance.Format.SENTINEL}")
    }
  }

  def filterFiles(deltaLog: DeltaLog,
                  filesForCheckpointConstruction: Seq[FileStatus]) : Seq[FileStatus] = {
    val logPath = deltaLog.logPath
    format match {
      // An AMT checkpoint has no standalone checkpoint file to select from the listing; the
      // manifest tree is reached through the inline Checkpoint action instead.
      case CheckpointInstance.Format.AMT => Seq.empty
      // Treat Single File checkpoints also as V2 Checkpoints because we don't know if it is
      // actually a V2 checkpoint until we read it.
      case format if format.usesSidecars =>
        val checkpointFileName = format match {
          case CheckpointInstance.Format.V2 => fileName.get
          case CheckpointInstance.Format.SINGLE => checkpointFileSingular(logPath, version).getName
          case other =>
            throw new IllegalStateException(s"Unknown checkpoint format $other supporting sidecars")
        }
        val fileStatus = filesForCheckpointConstruction
          .find(_.getPath.getName == checkpointFileName)
          .getOrElse {
            throw new IllegalStateException("Failed in getting the file information for:\n" +
              fileName.get + "\namong\n" +
              filesForCheckpointConstruction.map(_.getPath.getName).mkString(" -", "\n -", ""))
          }
        Seq(fileStatus)
      case CheckpointInstance.Format.WITH_PARTS | CheckpointInstance.Format.SINGLE =>
        val filePaths = if (format == CheckpointInstance.Format.WITH_PARTS) {
          checkpointFileWithParts(logPath, version, numParts.get).toSet
        } else {
          Set(checkpointFileSingular(logPath, version))
        }
        val newCheckpointFileArray =
          filesForCheckpointConstruction.filter(f => filePaths.contains(f.getPath))
        assert(newCheckpointFileArray.length == filePaths.size,
          "Failed in getting the file information for:\n" +
            filePaths.mkString(" -", "\n -", "") + "\namong\n" +
            filesForCheckpointConstruction.map(_.getPath).mkString(" -", "\n -", ""))
        newCheckpointFileArray
      case CheckpointInstance.Format.SENTINEL =>
        throw DeltaErrors.assertionFailedError(
          s"invalid checkpoint format ${CheckpointInstance.Format.SENTINEL}")
    }
  }

  /**
   * Comparison rules:
   * 1. A [[CheckpointInstance]] with higher version is greater than the one with lower version.
   * 2. For [[CheckpointInstance]]s with same version, a Multi-part checkpoint is greater than a
   *    Single part checkpoint.
   * 3. For Multi-part [[CheckpointInstance]]s corresponding to same version, the one with more
   *    parts is greater than the one with less parts.
   * 4. For V2 Checkpoints corresponding to same version, we use the fileName as tie breaker.
   */
  override def compare(other: CheckpointInstance): Int = {
      (version, format, numParts, fileName) compare
        (other.version, other.format, other.numParts, other.fileName)
  }
}

object CheckpointInstance {
  sealed abstract class Format(val ordinal: Int, val name: String) extends Ordered[Format] {
    override def compare(other: Format): Int = ordinal compare other.ordinal
    def usesSidecars: Boolean = this.isInstanceOf[FormatUsesSidecars]
  }
  trait FormatUsesSidecars

  object Format {
    def unapply(name: String): Option[Format] = name match {
      case SINGLE.name => Some(SINGLE)
      case WITH_PARTS.name => Some(WITH_PARTS)
      case V2.name => Some(V2)
      case AMT.name => Some(AMT)
      case _ => None
    }

    /** single-file checkpoint format */
    object SINGLE extends Format(0, "SINGLE") with FormatUsesSidecars
    /** multi-file checkpoint format */
    object WITH_PARTS extends Format(1, "WITH_PARTS")
    /** V2 Checkpoint format */
    object V2 extends Format(2, "V2") with FormatUsesSidecars
    /** AMT checkpoint format. */
    object AMT extends Format(3, "AMT")
    /** Sentinel, for internal use only */
    object SENTINEL extends Format(Int.MaxValue, "SENTINEL")
  }

  def apply(path: Path): CheckpointInstance = {
    // Three formats to worry about:
    // * <version>.checkpoint.parquet
    // * <version>.checkpoint.<i>.<n>.parquet
    // * <version>.checkpoint.<u>.parquet where u is a unique string
    path.getName.split("\\.") match {
      case Array(v, "checkpoint", uniqueStr, format) if Seq("json", "parquet").contains(format) =>
        CheckpointInstance(
          version = v.toLong,
          format = Format.V2,
          numParts = None,
          fileName = Some(path.getName))
      case Array(v, "checkpoint", "parquet") =>
        CheckpointInstance(v.toLong, Format.SINGLE, numParts = None)
      case Array(v, "checkpoint", _, n, "parquet") =>
        CheckpointInstance(v.toLong, Format.WITH_PARTS, numParts = Some(n.toInt))
      case _ =>
        throw DeltaErrors.assertionFailedError(s"Unrecognized checkpoint path format: $path")
    }
  }

  def apply(version: Long): CheckpointInstance = {
    CheckpointInstance(version, Format.SINGLE, numParts = None)
  }

  def apply(metadata: LastCheckpointInfo): CheckpointInstance = {
    CheckpointInstance(
      version = metadata.version,
      format = metadata.getFormatEnum(),
      fileName = metadata.v2Checkpoint.map(_.path),
      numParts = metadata.parts,
      manifestCommitVersion = metadata.amtCheckpoint.map(_.manifestCommitVersion))
  }

  def apply(amtCheckpointProvider: AMTCheckpointProviderBase): CheckpointInstance = {
    CheckpointInstance(
      version = amtCheckpointProvider.version,
      format = Format.AMT,
      fileName = None,
      numParts = Some(Math.toIntExact(amtCheckpointProvider.numLeaves)),
      manifestCommitVersion = Some(amtCheckpointProvider.manifestCommitVersion))
  }

  val MaxValue: CheckpointInstance = sentinelValue(versionOpt = None)

  def sentinelValue(versionOpt: Option[Long]): CheckpointInstance = {
    val version = versionOpt.getOrElse(Long.MaxValue)
    CheckpointInstance(version, Format.SENTINEL, numParts = None)
  }
}

trait Checkpoints extends DeltaLogging {
  self: DeltaLog =>

  def logPath: Path
  def dataPath: Path
  protected def store: LogStore

  /** Used to clean up stale log files. */
  protected def doLogCleanup(
    snapshotToCleanup: Snapshot,
    catalogTableOpt: Option[CatalogTable]): Unit

  /** Returns the checkpoint interval for this log. Not transactional. */
  def checkpointInterval(metadata: Metadata): Int =
    DeltaConfigs.CHECKPOINT_INTERVAL.fromMetaData(metadata)

  /** The path to the file that holds metadata about the most recent checkpoint. */
  val LAST_CHECKPOINT = new Path(logPath, Checkpoints.LAST_CHECKPOINT_FILE_NAME)

  /**
   * Catch non-fatal exceptions related to checkpointing, since the checkpoint is written
   * after the commit has completed. From the perspective of the user, the commit has
   * completed successfully. However, throw if this is in a testing environment -
   * that way any breaking changes can be caught in unit tests.
   */
  protected def withCheckpointExceptionHandling(
      deltaLog: DeltaLog, opType: String)(thunk: => Unit): Unit = {
    try {
      thunk
    } catch {
      case NonFatal(e) =>
        recordDeltaEvent(
          deltaLog,
          opType,
          data = Map("exception" -> e.getMessage(), "stackTrace" -> e.getStackTrace())
        )
        logWarning(log"Error when writing checkpoint-related files", e)
        val throwError = DeltaUtils.isTesting ||
          spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_CHECKPOINT_THROW_EXCEPTION_WHEN_FAILED)
        if (throwError) throw e
    }
  }

  /**
   * Creates a checkpoint using the default snapshot.
   *
   * WARNING: This API is being deprecated, and will be removed in future versions.
   * Please use the checkpoint(Snapshot) function below to write checkpoints to the delta log.
   */
  @deprecated("This method is deprecated and will be removed in future versions.", "12.0")
  def checkpoint(): Unit = checkpoint(unsafeVolatileSnapshot)

  /**
   * Creates a checkpoint using snapshotToCheckpoint. By default it uses the current log version.
   * Note that this function captures and logs all exceptions, since the checkpoint shouldn't fail
   * the overall commit operation.
   */
  def checkpoint(
      snapshotToCheckpoint: Snapshot,
      catalogTableOpt: Option[CatalogTable] = None,
      amtTriggerModeOpt: Option[AMTTriggerMode] = None): Unit =
    recordDeltaOperation(this, "delta.checkpoint") {
    withCheckpointExceptionHandling(snapshotToCheckpoint.deltaLog, "delta.checkpoint.sync.error") {
      if (snapshotToCheckpoint.version < 0) {
        throw DeltaErrors.checkpointNonExistTable(dataPath)
      }
      checkpointAndCleanUpDeltaLog(
        snapshotToCheckpoint,
        catalogTableOpt = catalogTableOpt,
        amtTriggerModeOpt = amtTriggerModeOpt)
    }
  }

  /**
   * Creates a checkpoint at given version. Does not invoke metadata cleanup as part of it.
   * @param version - version at which we want to create a checkpoint.
   */
  def createCheckpointAtVersion(version: Long): Unit =
    recordDeltaOperation(this, "delta.createCheckpointAtVersion") {
      val snapshot = getSnapshotAt(version)
      withCheckpointExceptionHandling(this, "delta.checkpoint.sync.error") {
        if (snapshot.version < 0) {
          throw DeltaErrors.checkpointNonExistTable(dataPath)
        }
        writeCheckpointFiles(snapshot)
      }
    }

  def checkpointAndCleanUpDeltaLog(
      snapshotToCheckpoint: Snapshot,
      catalogTableOpt: Option[CatalogTable],
      amtTriggerModeOpt: Option[AMTTriggerMode] = None): Unit = {
    if (AMTUtils.amtEnabled(snapshotToCheckpoint, isPreviewCompatible = true)) {
      // Note: This also takes care of writing the last checkpoint file via optimistic transaction
      AMTWriterManager.emitAMTCheckpoint(snapshotToCheckpoint, catalogTableOpt, amtTriggerModeOpt)
      return
    }
    val lastCheckpointInfo = writeCheckpointFiles(snapshotToCheckpoint, catalogTableOpt)
    writeLastCheckpointFile(
      snapshotToCheckpoint.deltaLog, lastCheckpointInfo, LastCheckpointInfo.checksumEnabled(spark))
    doLogCleanup(snapshotToCheckpoint, catalogTableOpt)
  }

  /** Builds the LastCheckpointInfo for AMT and writes it to `_last_checkpoint` file. */
  def writeLastCheckpointFileForAMT(
      manifestCommitVersion: Long,
      writeResult: AMTWriteResult): Unit = {
    val lastCheckpointInfo = Checkpoints.buildLastCheckpointInfoForAMT(
      manifestCommitVersion,
      writeResult.contentRootVersion,
      writeResult.checkpoint,
      writeResult.leaves)
    writeLastCheckpointFile(this, lastCheckpointInfo, LastCheckpointInfo.checksumEnabled(spark))
  }

  /**
   * Resolves the AMT checkpoint instances from the last checkpoint info and old checkpoint
   * provider.
   */
  protected def resolveAMTCheckpointInstances(
      lastCheckpointInfo: Option[LastCheckpointInfo],
      oldCheckpointProviderOpt: Option[UninitializedCheckpointProvider])
    : Seq[CheckpointInstance] = {
    val instanceFromLastCheckpointInfo = lastCheckpointInfo
      .filter(_.amtCheckpoint.isDefined)
      .map(CheckpointInstance.apply)
    val instanceFromOldCheckpointProvider = oldCheckpointProviderOpt.collect {
      case amt: AMTCheckpointProviderBase => CheckpointInstance.apply(amt)
    }
    // If the hint and the old provider describe the same AMT checkpoint, they'll both be discarded
    // in `getLatestCompleteCheckpointFromList`. Dedup so a single instance survives. Prioritize the
    // old checkpoint provider instance for better semantics, as we will reuse the old checkpoint
    // provider in `getLogSegmentForVersion` if the version matches.
    instanceFromLastCheckpointInfo
      .filterNot(info => instanceFromOldCheckpointProvider.exists(_.version == info.version))
      .toSeq ++ instanceFromOldCheckpointProvider
  }

  /** Whether reading the last commit's CommitInfo is needed. */
  protected def shouldReadLastCommitInfoAsync(
      checksumOpt: Option[VersionChecksum],
      shouldReconcileAMTCheckpointProvider: Boolean): Boolean = {
    // If the checksum is available, we don't need to fall back to CommitInfo.
    if (checksumOpt.isDefined) {
      return false
    }
    shouldReconcileAMTCheckpointProvider &&
      spark.conf.get(DeltaSQLConf.AMT_SNAPSHOT_DISCOVERY_ASYNC_COMMIT_INFO_READ_ENABLED)
  }

  /** Starts an async read of the last commit's CommitInfo if needed. */
  protected def maybeReadLastCommitInfoAsync(
      logSegment: LogSegment,
      checksumOpt: Option[VersionChecksum] = None,
      shouldReconcileAMTCheckpointProvider: Boolean): Option[Future[Option[CommitInfo]]] = {
    val shouldKickOffAsyncCommitInfoRead = shouldReadLastCommitInfoAsync(
      checksumOpt,
      shouldReconcileAMTCheckpointProvider)
    Option.when(shouldKickOffAsyncCommitInfoRead) {
      SnapshotManagement.checkpointThreadPool.submit(spark) {
        val (lastCommitInfoOpt, durationMs) = Utils.timeTakenMs {
          readLastCommitInfo(
            deltaCommitFileProvider = DeltaCommitFileProvider(logSegment.logPath, logSegment),
            version = logSegment.version)
        }
        recordDeltaEvent(
          this,
          opType = AMTUsageLogs.SNAPSHOT_DISCOVERY_READ_LAST_COMMIT_INFO_ASYNC,
          data = Map(
            "durationMs" -> durationMs,
            "version" -> logSegment.version)
        )
        lastCommitInfoOpt
      }
    }
  }

  /**
   * Reconciles the AMT checkpoint provider (if any) of the log segment against the last manifest
   * commit reference, updating/trimming the segment as needed and throwing on inconsistency.
   *
   * @param initSegment initial log segment; may contain some initial checkpoint provider.
   * @param lastChecksumOpt optional checksum at the log segment's version.
   * @param lastCommitInfoFuture future of the CommitInfo from the last commit in the log segment.
   *
   * @return updated log segment with reconciled AMT checkpoint provider and trimmed deltas, and the
   *         reconcile event data, if any I/O is blocked on.
   */
  protected def reconcileAMTCheckpointProvider(
      initSegment: LogSegment,
      lastChecksumOpt: Option[VersionChecksum],
      lastCommitInfoFutureOpt: Option[Future[Option[CommitInfo]]])
    : (LogSegment, Option[Map[String, Any]]) = {
    val startTimeNs = System.nanoTime()
    // Set only when reconciliation blocks on the CommitInfo read to find the reference.
    var commitInfoWaitDurationMsOpt: Option[Long] = None
    val lastManifestCommitOpt = (lastChecksumOpt, lastCommitInfoFutureOpt) match {
      case (Some(checksum), _) =>
        lastCommitInfoFutureOpt.foreach { lastCommitInfoFuture =>
          if (DeltaUtils.isTesting) {
            // In testing, we always complete the async read to avoid flaky file operation counts.
            ThreadUtils.awaitResult(lastCommitInfoFuture, Duration.Inf)
          } else {
            // In prod, the async CommitInfo read is no longer needed and we can cancel it.
            // We trust the CRC and the CommitInfo have the same lastManifestCommit.
            lastCommitInfoFuture.cancel(false)
          }
        }
        checksum.lastManifestCommit

      case (None, Some(lastCommitInfoFuture)) =>
        // No CRC is available, so fall back to the reference from the last commit's CommitInfo.
        // Block on the read that was started in parallel with the CRC read.
        val (lastCommitInfoOpt, waitDurationMs) = Utils.timeTakenMs {
          ThreadUtils.awaitResult(
            lastCommitInfoFuture,
            Duration.Inf
          )
        }
        commitInfoWaitDurationMsOpt = Some(waitDurationMs)
        lastCommitInfoOpt.flatMap(_.lastManifestCommit)

      case (None, None) =>
        // Without either a CRC or a CommitInfo, we cannot differentiate between:
        //  1. There is no lastManifestCommit at all;
        //  2. There is a lastManifestCommit, but we chose not to read it (flag disabled).
        // We return None in both cases, but note that case-2 could lead to an existing AMT
        // checkpoint provider not discovered, and cause missing file actions.
        None
    }

    val eventData: Map[String, Any] = Map(
      "initialLogSegmentVersion" -> initSegment.version,
      "initialCheckpointVersion" -> initSegment.checkpointProvider.version,
      "initialCheckpointProviderType" -> initSegment.checkpointProvider.getClass.getSimpleName,
      "hasLastManifestCommit" -> lastManifestCommitOpt.isDefined,
      "lastManifestCommitVersion" -> lastManifestCommitOpt.map(_.version),
      "lastManifestCommitContentRootVersion" -> lastManifestCommitOpt.map(_.contentRootVersion))

    import AMTReconciliationResult._
    val (finalSegment, result) = (initSegment.checkpointProvider, lastManifestCommitOpt) match {
      case (amtCheckpointProvider: AMTCheckpointProviderBase, lastManifestCommitOpt) if
          amtCheckpointProvider.manifestCommitVersion > initSegment.version =>
        // Exemption: the initial AMT checkpoint provider is introduced by a later manifest commit,
        // undiscoverable at the target version.
        //
        // This could happen during `deltaLog.createSnapshotAtInit()` when we haven't initialized
        // the table's commit-coordinator before we come up with an initial snapshot. In this case,
        // if a manifest commit at version M describing content root version R is unbackfilled, it
        // won't show up in the initial listing, so the initial log segment version will be M - 1
        // (we explicitly backfill all previous files before writing any manifest commit). But if
        // _last_checkpoint has already been updated with this AMT at version R, the initial log
        // segment creation will still adopt this hint as the listing floor. We will end up with an
        // initial AMT describing version R, whose publishing manifest commit is not reflected in
        // the initial snapshot’s lastManifestCommit.
        //
        // AMT guarantees that content root versions are non-decreasing across manifest commits.
        // Since manifest commit M describes version R, no earlier manifest commit can describe a
        // content root greater than R. Inline manifest commits describe their own versions, so none
        // of them could exist in (R, X], where X is the snapshot version and R <= X < M. Therefore,
        // keeping the initial AMT will not miss any file actions.
        assert(amtCheckpointProvider.version <= initSegment.version)
        lastManifestCommitOpt.foreach { lastManifestCommit =>
          // This AMT checkpoint provider is introduced by a later manifest commit, so it must be
          // no less than the content root version described by the current lastManifestCommit.
          assert(amtCheckpointProvider.version >= lastManifestCommit.contentRootVersion)
        }
        (initSegment, KeepAMTProviderFromLaterManifest)

      case (amtCheckpointProvider: AMTCheckpointProviderBase, Some(lastManifestCommit)) =>
        if (amtCheckpointProvider.lastManifestCommit == lastManifestCommit) {
          // Happy-path: the provider is the tree that the last manifest commit wrote.
          (initSegment, KeepCurrentAMTProvider)
        } else if (amtCheckpointProvider.version <= lastManifestCommit.contentRootVersion) {
          // The initial AMT checkpoint provider is stale, which could happen during:
          //  - `deltaLog.createSnapshotAtInit()` when _last_checkpoint is stale;
          //  - `deltaLog.update()` when a manifest commit has landed after last cached snapshot.
          //  - a full rewrite of an inline tree's version: the same content version with new
          //    leaves.
          //
          // We must NOT use the stale AMT checkpoint provider, because:
          //  - A newer content root version is discoverable at the target version, meaning that at
          //    least one newer manifest commit has landed.
          //  - If that newer manifest commit is an inline one, having it in the trailing deltas
          //    would lead to missing file actions.
          val updatedSegment = readManifestCommitAndUpdateAMTCheckpointProvider(
            initSegment, lastManifestCommit)
          (updatedSegment, UpdateStaleAMTProvider)
        } else {
          // amtCheckpointProvider.version > lastManifestCommit.contentRootVersion
          // This can only happen in the exemption case above.
          AMTUtils.failWithLogging(
            opTypeSuffix = AMTUsageLogs.CHECKPOINT_AHEAD_OF_LAST_MANIFEST_COMMIT_CONTENT_ROOT,
            message = s"AMT checkpoint mismatch for table $logPath: " +
              s"the AMT checkpoint provider is at version ${amtCheckpointProvider.version}, " +
              s"but the lastManifestCommit describes a smaller content root version " +
              s"${lastManifestCommit.contentRootVersion}.",
            deltaLog = this,
            data = eventData ++ Map(
              "checkpointManifestCommitVersion" -> amtCheckpointProvider.manifestCommitVersion)
          )
        }

      case (amtCheckpointProvider: AMTCheckpointProviderBase, None) =>
        AMTUtils.failWithLogging(
          opTypeSuffix = AMTUsageLogs.MISSING_LAST_MANIFEST_COMMIT,
          message = s"An AMT checkpoint provider at version ${amtCheckpointProvider.version} was " +
            s"discovered for table $logPath, but no lastManifestCommit is available from either " +
            s"the CRC or the latest commit's CommitInfo to verify it.",
          deltaLog = this,
          data = eventData ++ Map(
            "checkpointManifestCommitVersion" -> amtCheckpointProvider.manifestCommitVersion)
        )

      case (otherCheckpointProvider, Some(lastManifestCommit)) =>
        // Treat the lastManifestCommit as the source of truth for the AMT checkpoint provider,
        // even when the initial log segment has a non-AMT or empty checkpoint provider.
        if (otherCheckpointProvider.version <= lastManifestCommit.contentRootVersion) {
          // We have all the deltas needed after the accurate content root version, so we update.
          val updatedSegment = readManifestCommitAndUpdateAMTCheckpointProvider(
            initSegment, lastManifestCommit)
          (updatedSegment, ReplaceNonAMTProvider)
        } else {
          // Only a downgrade writes a checkpoint newer than the last tree: it keeps
          // lastManifestCommit until the drop commit. The newer checkpoint is the starting point.
          (initSegment, KeepNewerNonAMTProvider)
        }

      // A non-AMT / empty provider with no lastManifestCommit: nothing to reconcile.
      case _ => (initSegment, NoReconciliationNeeded)
    }

    val reconcileEventDataOpt =
      Option.when(commitInfoWaitDurationMsOpt.isDefined || result.readsManifestCommit) {
        eventData ++ Map(
          "totalDurationMs" -> TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNs),
          "isChecksumAvailable" -> lastChecksumOpt.isDefined,
          "commitInfoWaitDurationMs" -> commitInfoWaitDurationMsOpt,
          "reconciliationResult" -> result.name)
      }
    (finalSegment, reconcileEventDataOpt)
  }

  /** Reads the [[CommitInfo]] from the commit file of the given version. */
  protected def readLastCommitInfo(
      deltaCommitFileProvider: DeltaCommitFileProvider,
      version: Long): Option[CommitInfo] = {
    val commitFile = deltaCommitFileProvider.deltaFile(version)
    DeltaHistoryManager.getCommitInfoOpt(store, commitFile, newDeltaHadoopConf())
  }

  /**
   * Computes the lastCheckpointInfo and lastCheckpointProvider hints for AMT, if any.
   *
   * @return (Some(lastCheckpointInfo), Some(amtCheckpointProvider)) if there is some manifest
   *         commit before or at the target version; (None, None) otherwise.
   */
  protected def computeLastCheckpointHintsForAMT(
      version: Long,
      upperBoundSnapshot: Snapshot): (Option[LastCheckpointInfo], Option[CheckpointProvider]) = {
    val deltaCommitFileProvider = DeltaCommitFileProvider(upperBoundSnapshot)
    readLastCommitInfo(deltaCommitFileProvider, version)
      .flatMap(_.lastManifestCommit)
      .map { lastManifestCommit =>
        val LastManifestCommit(manifestCommitVersion, contentRootVersion) = lastManifestCommit
        val checkpoint = readCheckpointActionFromCommit(
          deltaCommitFileProvider.deltaFile(manifestCommitVersion), lastManifestCommit)
        val amtCheckpointProvider = AMTCheckpointProvider.fromCheckpoint(
          spark, this, checkpoint, manifestCommitVersion)
        val lastCheckpointInfo = Checkpoints.buildLastCheckpointInfoForAMT(
          manifestCommitVersion, contentRootVersion, checkpoint, amtCheckpointProvider.leaves)
        Some(lastCheckpointInfo) -> Some(amtCheckpointProvider)
      }
      .getOrElse {
        None -> None
      }
  }

  /**
   * Reads the Checkpoint action from the manifest commit and builds the AMT checkpoint provider.
   * Returns the updated log segment with the new AMT checkpoint provider and trimmed deltas.
   *
   * One synchronous I/O reads the manifest commit. Creating the uninitialized provider starts the
   * content-root read asynchronously.
   */
  private def readManifestCommitAndUpdateAMTCheckpointProvider(
      logSegment: LogSegment,
      lastManifestCommit: LastManifestCommit): LogSegment = {
    recordDeltaOperation(this, "delta.v4amt.readManifestCommitAndUpdateAMTCheckpointProvider") {
      val LastManifestCommit(manifestCommitVersion, contentRootVersion) = lastManifestCommit
      // The initial log segment must have all the deltas after the content root version.
      require(logSegment.checkpointProvider.version <= contentRootVersion)
      val startTimeNs = System.nanoTime()
      val (checkpoint, manifestCommitReadDurationMs) = Utils.timeTakenMs {
        val commitFileProvider = DeltaCommitFileProvider(logPath, logSegment)
        readCheckpointActionFromCommit(
          commitFileProvider.deltaFile(manifestCommitVersion), lastManifestCommit)
      }
      val newCheckpointProvider =
        new UninitializedAMTCheckpointProvider(this, checkpoint, manifestCommitVersion)
      val trimmedSegment = trimLogSegmentToAMTCheckpoint(logSegment, newCheckpointProvider)
      val updateMetrics = AMTCheckpointProviderUpdateMetrics(
        totalDurationMs = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startTimeNs),
        manifestCommitReadDurationMs = manifestCommitReadDurationMs,
        initialCheckpointProviderVersion = logSegment.checkpointProvider.version,
        initialCheckpointProviderType = logSegment.checkpointProvider.getClass.getSimpleName,
        newCheckpointProviderVersion = newCheckpointProvider.version,
        manifestCommitVersion = manifestCommitVersion,
        contentRootVersion = contentRootVersion,
        contentRootSizeInBytes = checkpoint.contentRoot.sizeInBytes,
        // Do not wait for the asynchronous root read just to emit this event. ContentRoot.tags
        // normally provides numLeaves; -1 means that information is absent from the tags.
        numLeaves = checkpoint.contentRoot.numLeaves.getOrElse(-1L))
      recordDeltaEvent(
        this,
        opType = AMTUsageLogs.SNAPSHOT_DISCOVERY_UPDATE_CHECKPOINT_PROVIDER,
        data = updateMetrics.toEventData)
      trimmedSegment
    }
  }

  /**
   * Trims the log segment to install the new checkpoint provider. Pads the gap with non-compacted
   * deltas if the new checkpoint provider sits in the middle of a compacted delta.
   */
  private[delta] def trimLogSegmentToAMTCheckpoint(
      logSegment: LogSegment,
      newCheckpointProvider: AMTCheckpointProviderBase): LogSegment = {
    require(newCheckpointProvider.version >= logSegment.checkpointProvider.version)
    if (newCheckpointProvider.version == logSegment.checkpointProvider.version) {
      // An inline AMT and an immediate rewrite can describe the same version with different trees.
      // Use the new checkpoint provider with the latest tree. Other fields don't need trimming.
      return logSegment.copy(checkpointProvider = newCheckpointProvider)
    }

    val eventData: Map[String, Any] = Map(
      "initialLogSegmentVersion" -> logSegment.version,
      "initialCheckpointVersion" -> logSegment.checkpointProvider.version,
      "newCheckpointVersion" -> newCheckpointProvider.version,
      "newCheckpointManifestCommitVersion" -> newCheckpointProvider.manifestCommitVersion)
    val nonCompactedDeltas = logSegment.nonCompactedDeltasOpt.getOrElse {
      AMTUtils.failWithLogging(
        opTypeSuffix = AMTUsageLogs.TRIMMING_MISSING_NON_COMPACTED_DELTAS,
        message = s"nonCompactedDeltas are absent in an AMT log segment: $logSegment",
        deltaLog = this,
        data = eventData)
    }
    val deltasAndCompactedDeltas = (logSegment.deltas ++ nonCompactedDeltas)
      .distinct.sortBy(f => f.getPath.getName)
    val deltasAfterCheckpoint = nonCompactedDeltas
      .filter(deltaVersion(_) > newCheckpointProvider.version).toArray
    val trimmedDeltasAndCompactedDeltas = useCompactedDeltasForLogSegment(
      deltasAndCompactedDeltas = deltasAndCompactedDeltas,
      deltasAfterCheckpoint = deltasAfterCheckpoint,
      latestCommitVersion = logSegment.version,
      checkpointVersionToUse = newCheckpointProvider.version)
    val deltaAtCheckpointVersionOpt = nonCompactedDeltas
      .find(deltaVersion(_) == newCheckpointProvider.version)
    if (deltaAtCheckpointVersionOpt.isEmpty) {
      throw new IllegalStateException(
        s"The trimmed AMT log segment has no delta at the new checkpoint version " +
          s"${newCheckpointProvider.version}. Old log segment: ${logSegment.toString}")
    }
    logSegment.copy(
      deltas = trimmedDeltasAndCompactedDeltas,
      nonCompactedDeltasOpt = Some(deltasAfterCheckpoint),
      deltaAtCheckpointVersionOpt = deltaAtCheckpointVersionOpt,
      checkpointProvider = newCheckpointProvider)
  }

  /**
   * Reads the [[actions.Checkpoint]] action from `commitFile`, the manifest commit. The caller
   * must pass the correct path of the manifest commit: the backfilled file, or the unbackfilled
   * file if the commit is not backfilled yet.
   */
  protected def readCheckpointActionFromCommit(
      commitFile: Path,
      lastManifestCommit: LastManifestCommit): Checkpoint = {
    val LastManifestCommit(manifestCommitVersion, contentRootVersion) = lastManifestCommit
    val actions = store.readAsIterator(commitFile, newDeltaHadoopConf())
    val checkpoint = try {
      actions
        .map(Action.fromJson)
        .collectFirst { case cp: Checkpoint => cp }
        .getOrElse {
          AMTUtils.failWithLogging(
            opTypeSuffix = AMTUsageLogs.MISSING_CHECKPOINT_ACTION,
            message = "The lastManifestCommit names manifest commit version " +
              s"$manifestCommitVersion as the source of content root version " +
              s"$contentRootVersion, but that commit carries no Checkpoint action.",
            deltaLog = this,
            data = Map(
              "commitFilePath" -> commitFile.toString,
              "manifestCommitVersion" -> manifestCommitVersion,
              "contentRootVersion" -> contentRootVersion)
          )
        }
    } finally {
      actions.close()
    }
    // It reads an inline (non-standalone) Checkpoint from a manifest commit,
    // so both Checkpoint.version and ContentRoot.version must match the CRC pointer.
    assert(checkpoint.version == contentRootVersion)
    assert(checkpoint.contentRoot.version == contentRootVersion)
    checkpoint
  }

  protected[delta] def writeLastCheckpointFile(
      deltaLog: DeltaLog,
      lastCheckpointInfo: LastCheckpointInfo,
      addChecksum: Boolean): Unit = {
    withCheckpointExceptionHandling(deltaLog, "delta.lastCheckpoint.write.error") {
      val suppressOptionalFields = spark.sessionState.conf.getConf(
        DeltaSQLConf.SUPPRESS_OPTIONAL_LAST_CHECKPOINT_FIELDS)
      val lastCheckpointInfoToWrite = lastCheckpointInfo
      val json = LastCheckpointInfo.serializeToJson(
        spark,
        lastCheckpointInfoToWrite,
        addChecksum,
        suppressOptionalFields)
      store.write(LAST_CHECKPOINT, Iterator(json), overwrite = true, newDeltaHadoopConf())
    }
  }

  protected[delta] def writeCheckpointFiles(
      snapshotToCheckpoint: Snapshot,
      catalogTableOpt: Option[CatalogTable] = None): LastCheckpointInfo = {
    assertNonAMTCheckpointAllowed(snapshotToCheckpoint)
    Checkpoints.writeCheckpoint(spark, this, snapshotToCheckpoint, catalogTableOpt)
  }

  /**
   * Throws if `snapshot` belongs to an AMT table. An AMT table keeps its checkpoint in the
   * manifest tree and must never get a classic or V2 checkpoint: one newer than the AMT content
   * root makes snapshot discovery reject the table.
   */
  protected def assertNonAMTCheckpointAllowed(snapshot: Snapshot): Unit = {
    if (AMTUtils.amtEnabled(snapshot, isPreviewCompatible = true)) {
      throw new IllegalStateException(
        s"Cannot write a non-AMT checkpoint at version ${snapshot.version} for AMT table " +
          s"$logPath.")
    }
  }

  /** Returns information about the most recent checkpoint. */
  private[delta] def readLastCheckpointFile(): Option[LastCheckpointInfo] = {
    loadMetadataFromFile(0)
  }

  /**
   * Reads the checkpoint metadata from the `_last_checkpoint` file. This method doesn't handle any
   * exceptions that can be thrown, for example IOExceptions thrown when reading the data such as
   * FileNotFoundExceptions which is expected for a new Delta table or JSON deserialization errors.
   */
  protected def unsafeLoadMetadataFromFile(): LastCheckpointInfo = {
    val lastCheckpointInfoJson = store.read(LAST_CHECKPOINT, newDeltaHadoopConf())
    val validate = LastCheckpointInfo.checksumEnabled(spark)
    LastCheckpointInfo.deserializeFromJson(lastCheckpointInfoJson.head, validate)
  }

  /** Loads the checkpoint metadata from the _last_checkpoint file. */
  protected def loadMetadataFromFile(tries: Int): Option[LastCheckpointInfo] =
    recordDeltaOperation(self, "delta.deltaLog.loadMetadataFromFile") {
      try {
        Some(unsafeLoadMetadataFromFile())
      } catch {
        case _: FileNotFoundException =>
          None
        case NonFatal(e) if tries < 3 =>
          logWarning(log"Failed to parse ${MDC(DeltaLogKeys.PATH, LAST_CHECKPOINT)}. " +
            log"This may happen if there was an error during read operation, " +
            log"or a file appears to be partial. Sleeping and trying again.", e)
          Thread.sleep(1000)
          loadMetadataFromFile(tries + 1)
        case NonFatal(e) =>
          recordDeltaEvent(
            self,
            "delta.lastCheckpoint.read.corruptedJson",
            data = Map("exception" -> Utils.exceptionString(e))
          )

          logWarning(log"${MDC(DeltaLogKeys.PATH, LAST_CHECKPOINT)} is corrupted. " +
            log"Will search the checkpoint files directly", e)
          // Hit a partial file. This could happen on Azure as overwriting _last_checkpoint file is
          // not atomic. We will try to list all files to find the latest checkpoint and restore
          // LastCheckpointInfo from it.
          val verifiedCheckpoint = findLastCompleteCheckpointBefore(checkpointInstance = None)
          verifiedCheckpoint.map(manuallyLoadCheckpoint)
      }
    }

  /** Loads the given checkpoint manually to come up with the [[LastCheckpointInfo]] */
  protected def manuallyLoadCheckpoint(cv: CheckpointInstance): LastCheckpointInfo = {
    LastCheckpointInfo(
      version = cv.version,
      size = -1,
      parts = cv.numParts,
      sizeInBytes = None,
      numOfAddFiles = None,
      checkpointSchema = None
    )
  }

  /**
   * Finds the first verified, complete checkpoint before the given version.
   * Note that the returned checkpoint will always be < `version`.
   * @param version The checkpoint version to compare against
   */
  private[delta] def findLastCompleteCheckpointBefore(version: Long): Option[CheckpointInstance] = {
    val upperBound = CheckpointInstance(version, CheckpointInstance.Format.SINGLE, numParts = None)
    findLastCompleteCheckpointBefore(Some(upperBound))
  }

  /**
   * Finds the first verified, complete checkpoint before the given [[CheckpointInstance]].
   * If `checkpointInstance` is passed as None, then we return the last complete checkpoint in the
   * deltalog directory.
   * @param checkpointInstance The checkpoint instance to compare against
   */
  private[delta] def findLastCompleteCheckpointBefore(
      checkpointInstance: Option[CheckpointInstance] = None): Option[CheckpointInstance] = {
    val eventData = mutable.Map[String, String]()
    val startTimeMs = System.currentTimeMillis()
    def sendUsageLog(): Unit = {
      eventData("totalTimeTakenMs") = (System.currentTimeMillis() - startTimeMs).toString
      recordDeltaEvent(
        self, opType = "delta.findLastCompleteCheckpointBefore", data = eventData.toMap)
    }
    try {
      val resultOpt = findLastCompleteCheckpointBeforeInternal(eventData, checkpointInstance)
      eventData("resultantCheckpointVersion") = resultOpt.map(_.version).getOrElse(-1L).toString
      sendUsageLog()
      resultOpt
    } catch {
      case e@(NonFatal(_) | _: InterruptedException | _: java.io.InterruptedIOException |
              _: java.nio.channels.ClosedByInterruptException) =>
        eventData("exception") = Utils.exceptionString(e)
        sendUsageLog()
        throw e
    }
  }

  private def findLastCompleteCheckpointBeforeInternal(
      eventData: mutable.Map[String, String],
      checkpointInstance: Option[CheckpointInstance]): Option[CheckpointInstance] = {
    val upperBoundCv =
      checkpointInstance
        // If someone passes the upperBound as 0 or sentinel value, we should not do backward
        // listing. Instead we should list the entire directory from 0 and return the latest
        // available checkpoint.
        .filterNot(cv => cv.version < 0 || cv.version == CheckpointInstance.MaxValue.version)
        .getOrElse {
          logInfo(
            log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, truncatedUnsafeVolatileTableId)}] Try to " +
            log"find Delta last complete checkpoint")
          eventData("listingFromZero") = true.toString
          return findLastCompleteCheckpoint()
        }
    eventData("efficientBackwardListingEnabled") = true.toString
    eventData("upperBoundVersion") = upperBoundCv.version.toString
    eventData("upperBoundCheckpointType") = upperBoundCv.format.name
    var iterations: Long = 0L
    var numFilesScanned: Long = 0L
    logInfo(log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, truncatedUnsafeVolatileTableId)}] " +
      log"Try to find Delta last complete checkpoint before version " +
      log"${MDC(DeltaLogKeys.VERSION, upperBoundCv.version)}")
    var listingEndVersion = upperBoundCv.version

    // Do a backward listing from the upperBoundCv version. We list in chunks of 1000 versions.
    // ...........................................................................................
    //                                                                        |
    //                                                               upper bound cv's version
    //                                          [ iter-1 looks in this window ]
    //                          [ iter-2 window ]
    //         [ iter-3 window  ]
    //              |
    //        latest checkpoint
    val stopAtNonDeltaFiles =
      spark.conf.get(DeltaSQLConf.DELTA_FIND_LAST_CHECKPOINT_STOP_AT_NON_DELTA_FILES_ENABLED)
    while (listingEndVersion >= 0) {
      iterations += 1
      eventData("iterations") = iterations.toString
      val listingStartVersion = math.max(0, listingEndVersion - 1000)
      val checkpoints = store
        .listFrom(listingPrefix(logPath, listingStartVersion), newDeltaHadoopConf())
        .map { file => numFilesScanned += 1 ; file }
        .collect {
          // Also collect delta, checksum and compacted delta files from the listing result so
          // that the next takeWhile ends the listing at the first file after `listingEndVersion`.
          // Without checksum and compacted delta files, a range that holds only those files (left
          // behind when a cleanup deleted their .json) is listed to its end in every window.
          case DeltaFile(file, version) => (file, FileType.DELTA, version)
          case CheckpointFile(file, version) => (file, FileType.CHECKPOINT, version)
          case ChecksumFile(file, version) if stopAtNonDeltaFiles =>
            (file, FileType.CHECKSUM, version)
          // The listing orders compacted delta files by their start version.
          case CompactedDeltaFile(file, startVersion, _) if stopAtNonDeltaFiles =>
            (file, FileType.COMPACTED_DELTA, startVersion)
        }
        .takeWhile { case (_, _, currentFileVersion) => currentFileVersion <= listingEndVersion }
        // Checkpoint files of 0 size are invalid but Spark will ignore them silently when
        // reading such files, hence we drop them so that we never pick up such checkpoints.
        .collect { case (file, FileType.CHECKPOINT, _) if file.getLen > 0 =>
          CheckpointInstance(file.getPath)
        }
        // We still need to filter on `upperBoundCv` to eliminate checkpoint files which are
        // same version as `upperBoundCv` but have higher [[CheckpointInstance.Format]]. e.g.
        // upperBoundCv is a V2_Checkpoint and we have a Single part checkpoint and a v2
        // checkpoint at the same version. In such a scenario, we should not consider the
        // v2 checkpoint as it is nor lower than the upperBoundCv.
        .filter(_ < upperBoundCv)
        .toArray
      val lastCheckpoint =
        getLatestCompleteCheckpointFromList(checkpoints, Some(upperBoundCv.version))
      eventData("numFilesScanned") = numFilesScanned.toString
      if (lastCheckpoint.isDefined) {
        logInfo(
          log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, truncatedUnsafeVolatileTableId)}] Delta " +
          log"checkpoint is found at version " +
          log"${MDC(DeltaLogKeys.VERSION, lastCheckpoint.get.version)}")
        return lastCheckpoint
      }
      listingEndVersion = listingEndVersion - 1000
    }
    logInfo(
      log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, truncatedUnsafeVolatileTableId)}] No checkpoint " +
      log"found for Delta table before version ${MDC(DeltaLogKeys.VERSION, upperBoundCv.version)}")
    None
  }

  /** Returns whether a checkpoint exists at `version`. */
  def checkpointExistsAtVersion(version: Long): Boolean = {
    val upperBoundVersion = Some(CheckpointInstance(version = version + 1))
    val lastVerifiedCheckpoint = findLastCompleteCheckpointBefore(upperBoundVersion)
    lastVerifiedCheckpoint.exists(_.version == version)
  }

  /** Returns the last complete checkpoint in the delta log directory (if any) */
  private def findLastCompleteCheckpoint(): Option[CheckpointInstance] = {
    val hadoopConf = newDeltaHadoopConf()
    val listingResult = store
      .listFrom(listingPrefix(logPath, 0L), hadoopConf)
      // Checkpoint files of 0 size are invalid but Spark will ignore them silently when
      // reading such files, hence we drop them so that we never pick up such checkpoints.
      .collect { case CheckpointFile(file, _) if file.getLen != 0 => file }
    new DeltaLogGroupingIterator(listingResult)
      .flatMap { case (_, files) =>
        getLatestCompleteCheckpointFromList(files.map(f => CheckpointInstance(f.getPath)).toArray)
      }.foldLeft(Option.empty[CheckpointInstance])((_, right) => Some(right))
    // ^The foldLeft here emulates the non-existing Iterator.tailOption method.
  }

  /**
   * Given a list of checkpoint files, pick the latest complete checkpoint instance which is not
   * later than `notLaterThan`.
   */
  protected[delta] def getLatestCompleteCheckpointFromList(
      instances: Array[CheckpointInstance],
      notLaterThanVersion: Option[Long] = None): Option[CheckpointInstance] = {
    val sentinelCv = CheckpointInstance.sentinelValue(notLaterThanVersion)
    val complete = instances.filter(_ <= sentinelCv).groupBy(identity).filter {
      case (ci, matchingCheckpointInstances) =>
       ci.format match {
         case CheckpointInstance.Format.SINGLE =>
           matchingCheckpointInstances.length == 1
         case CheckpointInstance.Format.WITH_PARTS =>
           assert(ci.numParts.nonEmpty, "Multi-Part Checkpoint must have non empty numParts")
           matchingCheckpointInstances.length == ci.numParts.get
         case CheckpointInstance.Format.V2 =>
           matchingCheckpointInstances.length == 1
         case CheckpointInstance.Format.AMT =>
           matchingCheckpointInstances.length == 1
         case CheckpointInstance.Format.SENTINEL =>
           false
       }
    }
    if (complete.isEmpty) None else Some(complete.keys.max)
  }
}

object Checkpoints
  extends DeltaLogging
  {

  /** The name of the last checkpoint file */
  val LAST_CHECKPOINT_FILE_NAME = "_last_checkpoint"

  /** RemoveFile fields intentionally omitted from classic and V2 checkpoints. */
  private[delta] val REMOVE_FILE_EXCLUDED_FROM_CHECKPOINT_FIELDS =
    Seq("tags", "stats", "snapshotId", "modifiedSnapshotId")

  /**
   * Determines the V2 checkpoint format to use for the given snapshot, if applicable.
   *
   * This method evaluates whether V2 checkpoints should be used based on the table's
   * checkpoint policy and configuration settings. It performs the following checks:
   *
   * 1. Force Classic Checkpoint Check (Edge): If the Spark configuration
   *    [[DeltaSQLConf.FORCE_CLASSIC_CHECKPOINT]] is set to true (typically due to
   *    a file action count mismatch), this method returns None to force the use
   *    of classic checkpoints.
   *
   * 2. V2 Checkpoint Policy Check: Examines the table's checkpoint policy from
   *    the snapshot metadata to determine if V2 checkpoint support is required.
   *
   * 3. Format Selection: If V2 checkpoints are enabled, determines the format
   *    for the top-level checkpoint file based on the
   *    [[DeltaSQLConf.CHECKPOINT_V2_TOP_LEVEL_FILE_FORMAT]] configuration:
   *    - JSON format (default if not specified)
   *    - PARQUET format
   *
   * @param spark The SparkSession to retrieve configuration settings
   * @param snapshot The snapshot for which to determine the checkpoint format
   * @return Some(V2Checkpoint.Format) if V2 checkpoints should be used with the
   *         specified format (JSON or PARQUET), or None if classic checkpoints
   *         should be used
   * @throws IllegalStateException if an unknown checkpoint format is specified
   *         in the configuration
   */
  def getV2CheckpointFormatOpt(
      spark: SparkSession,
      snapshot: SnapshotDescriptor): Option[V2Checkpoint.Format] = {
    val policy = DeltaConfigs.CHECKPOINT_POLICY.fromMetaData(snapshot.metadata)
    if (policy.needsV2CheckpointSupport) {
      assert(CheckpointProvider.isV2CheckpointEnabled(snapshot))
      val v2Format = spark.conf.getOption(DeltaSQLConf.CHECKPOINT_V2_TOP_LEVEL_FILE_FORMAT.key)
      // The format of the top level file in V2 checkpoints can be configured through
      // the optional config [[DeltaSQLConf.CHECKPOINT_V2_TOP_LEVEL_FILE_FORMAT]].
      // If nothing is specified, we use the json format. In the future, we may
      // write json/parquet dynamically based on heuristics.
      v2Format match {
        case Some(V2Checkpoint.Format.JSON.name) | None => Some(V2Checkpoint.Format.JSON)
        case Some(V2Checkpoint.Format.PARQUET.name) => Some(V2Checkpoint.Format.PARQUET)
        case _ => throw new IllegalStateException("unknown checkpoint format")
      }
    } else {
      None
    }
  }

  /**
   * Returns the checkpoint schema that should be written to the last checkpoint file based on
   * [[DeltaSQLConf.CHECKPOINT_SCHEMA_WRITE_THRESHOLD_LENGTH]] conf.
   */
  private[delta] def checkpointSchemaToWriteInLastCheckpointFile(
      spark: SparkSession,
      schema: StructType): Option[StructType] = {
    val checkpointSchemaSizeThreshold = spark.sessionState.conf.getConf(
      DeltaSQLConf.CHECKPOINT_SCHEMA_WRITE_THRESHOLD_LENGTH)
    Some(schema).filter(s => JsonUtils.toJson(s).length <= checkpointSchemaSizeThreshold)
  }

  private[delta] def buildLastCheckpointInfoForAMT(
      manifestCommitVersion: Long,
      contentRootVersion: Long,
      checkpoint: Checkpoint,
      leaves: Seq[DataManifestEntry]): LastCheckpointInfo = {
    val isNonPreviewAMTTable =
      AMTUtils.amtSupported(checkpoint.protocol, isPreviewCompatible = false)
    // Old readers expect Base64 binary values and discard leaves after deserialization anyway.
    // Omit Preview leaves to avoid breaking the entire _last_checkpoint read.
    val lastAMTCheckpoint = LastAMTCheckpoint(
      manifestCommitVersion = manifestCommitVersion,
      checkpoint = Some(checkpoint),
      leaves = Option.when(isNonPreviewAMTTable)(leaves))
    LastCheckpointInfo(
      version = contentRootVersion,
      // `size` (total action count) and `numOfAddFiles` are unavailable for AMT: the file actions
      // live in the manifest tree, not in memory here.
      size = -1,
      parts = Some(leaves.size),
      sizeInBytes = Some(checkpoint.contentRoot.sizeInBytes + leaves.map(_.file_size_in_bytes).sum),
      numOfAddFiles = None,
      checkpointSchema = None,
      checkpointType = Some(LastCheckpointInfo.CheckpointType.AMT),
      amtCheckpoint = Some(lastAMTCheckpoint))
  }

  /**
   * Writes out the contents of a [[Snapshot]] into a checkpoint file that
   * can be used to short-circuit future replays of the log.
   *
   * Returns the checkpoint metadata to be committed to a file. We will use the value
   * in this file as the source of truth of the last valid checkpoint.
   */
  private[delta] def writeCheckpoint(
      spark: SparkSession,
      deltaLog: DeltaLog,
      snapshot: Snapshot,
      catalogTableOpt: Option[CatalogTable]): LastCheckpointInfo =
    recordFrameProfile(
      "Delta", "Checkpoints.writeCheckpoint") {
    if (spark.conf.get(DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED)) {
      snapshot.validateChecksum(Map("context" -> "writeCheckpoint"))
    }
    // Verify allFiles in checksum during checkpoint if we are not doing so already on every
    // commit.
    val allFilesInCRCEnabled = Snapshot.allFilesInCrcWritePathEnabled(spark, snapshot)
    val shouldVerifyAllFilesInCRCEveryCommit =
      Snapshot.allFilesInCrcVerificationEnabled(spark, snapshot)
    if (allFilesInCRCEnabled && !shouldVerifyAllFilesInCRCEveryCommit) {
      snapshot.checksumOpt.foreach { checksum =>
        snapshot.validateFileListAgainstCRC(
          checksum, contextOpt = Some("triggeredFromCheckpoint"))
      }
    }

    val hadoopConf = deltaLog.newDeltaHadoopConf()

    // The writing of checkpoints doesn't go through log store, so we need to check with the
    // log store and decide whether to use rename.
    val useRename = deltaLog.store.isPartialWriteVisible(deltaLog.logPath, hadoopConf)

    val v2CheckpointFormatOpt = getV2CheckpointFormatOpt(spark, snapshot)
    val v2CheckpointEnabled = v2CheckpointFormatOpt.nonEmpty
    if (!v2CheckpointEnabled) {
      // Ensures that commit files are backfilled for Catalog-Managed (CC) tables when
      // writing Classic checkpoints.
      //
      // For CC tables with Classic checkpoint format (V2 checkpoint disabled), this method
      // ensures that commit files are *synchronously* backfilled from staged commits to the
      // _delta_log directory before writing the checkpoint. This prevents gaps in the
      // directory structure that could cause issues for readers not communicating with
      // the commit coordinator.
      //
      // Without backfilling, the directory structure might have gaps like:
      // {{{
      // _delta_log/
      //   _staged_commits/
      //     00017.$uuid.json
      //     00018.$uuid.json
      //   00015.json
      //   00016.json
      //   00018.checkpoint.parquet  // Gap: missing 00017.json
      // }}}
      snapshot.ensureCommitFilesBackfilled(catalogTableOpt)
    }

    val checkpointRowCount = spark.sparkContext.longAccumulator("checkpointRowCount")
    val numOfFiles = spark.sparkContext.longAccumulator("numOfFiles")

    val sessionConf = spark.sessionState.conf
    val checkpointPartSize =
        sessionConf.getConf(DeltaSQLConf.DELTA_CHECKPOINT_PART_SIZE)
          .orElse(if (v2CheckpointEnabled) Some(50000L) else None)

    val numParts = checkpointPartSize.map { partSize =>
      math.ceil((snapshot.numOfFiles + snapshot.numOfRemoves).toDouble / partSize).toLong.max(1L)
    }.getOrElse(1L).toInt
    val legacyMultiPartCheckpoint = !v2CheckpointEnabled && numParts > 1

    val checkpointConversion = AMTDowngrade.checkpointConversion(snapshot)
    val base = {
      val repartitioned = snapshot.stateDS
        .repartition(numParts, coalesce(col("add.path"), col("remove.path")))
        .map { action =>
          if (action.add != null) {
            numOfFiles.add(1)
          }
          checkpointConversion.map(_(action)).getOrElse(action)
        }
      // commitInfo, cdc and remove.tags are not included in both classic and V2 checkpoints.
      if (v2CheckpointEnabled) {
        // When V2 Checkpoint is enabled, the baseCheckpoint refers to the sidecar files which will
        // only have AddFile and RemoveFile actions. The other non-file actions will be written
        // separately after sidecar files are written.
        repartitioned
          .select("add", "remove")
          .withColumn(
            "remove",
            col("remove").dropFields(REMOVE_FILE_EXCLUDED_FROM_CHECKPOINT_FIELDS: _*))
          .where("add is not null or remove is not null")
      } else {
        // When V2 Checkpoint is disabled, the baseCheckpoint refers to the main classic checkpoint
        // which has all actions except "commitInfo", "cdc", "checkpointMetadata", "sidecar",
        // "checkpoint".
        repartitioned
          .drop("commitInfo", "cdc", "checkpointMetadata", "sidecar", "checkpoint")
          .withColumn(
            "remove",
            col("remove").dropFields(REMOVE_FILE_EXCLUDED_FROM_CHECKPOINT_FIELDS: _*))
      }
    }

    val chk = buildCheckpoint(base, snapshot)
    val schema = chk.schema.asNullable

    val (factory, serConf) = {
      val format = new ParquetFileFormat()
      val job = Job.getInstance(hadoopConf)
      // Right now, we don't shred variant stats in checkpoints.
      val writeOptions = VariantShreddingShims.getVariantInferShreddingSchemaOptions(false)
      (format.prepareWrite(spark, job, Map.empty ++ writeOptions, schema),
        new SerializableConfiguration(job.getConfiguration))
    }

    // Use the SparkPath in the closure as Path is not Serializable.
    val logSparkPath = SparkPath.fromPath(snapshot.path)
    val version = snapshot.version

    // This is a hack to get spark to write directly to a file.
    val qe = chk.queryExecution
    def executeFinalCheckpointFiles(): Array[SerializableFileStatus] = qe
      .executedPlan
      .execute()
      .mapPartitions { case iter =>
        val actualNumParts = Option(TaskContext.get()).map(_.numPartitions())
          .getOrElse(numParts)
        val partition = TaskContext.getPartitionId()
        val (writePath, finalPath) = Checkpoints.getCheckpointWritePath(
          serConf.value,
          logSparkPath.toPath,
          version,
          actualNumParts,
          partition,
          useRename,
          v2CheckpointEnabled)
        val status = writeSingleFileOnExecutor(
          conf = serConf.value,
          factory = factory,
          schema = schema,
          writePath = writePath,
          finalPath = finalPath,
          useRename = useRename,
          partition = partition,
          expectedNumParts = actualNumParts,
          rows = iter,
          rowsWrittenAccumulatorOpt = Some(checkpointRowCount),
          runWriteInNewThreadOnGCS = true)
        Iterator(status)
      }.collect()

    val finalCheckpointFiles = SQLExecution.withNewExecutionId(qe, Some("Delta checkpoint")) {
      executeFinalCheckpointFiles()
    }

    if (numOfFiles.value != snapshot.numOfFiles) {
      throw DeltaErrors.checkpointMismatchWithSnapshot
    }

    val parquetFilesSizeInBytes = finalCheckpointFiles.map(_.length).sum
    var overallCheckpointSizeInBytes = parquetFilesSizeInBytes
    var overallNumCheckpointActions: Long = checkpointRowCount.value
    var checkpointSchemaToWriteInLastCheckpoint: Option[StructType] =
      Checkpoints.checkpointSchemaToWriteInLastCheckpointFile(spark, schema)

    val v2Checkpoint = if (v2CheckpointEnabled) {
      // For CC tables, ensure commit files are backfilled right before publishing the
      // V2 checkpoint manifest.
      // At this moment, any existing async commit backfill operations almost certainly
      // would have completed as the full state reconstruction usually takes longer than
      // commit backfilling.
      snapshot.ensureCommitFilesBackfilled(catalogTableOpt)
      val (v2CheckpointFileStatus, nonFileActionsWriten, v2Checkpoint, checkpointSchema) =
        Checkpoints.writeTopLevelV2Checkpoint(
          v2CheckpointFormatOpt.get,
          finalCheckpointFiles,
          spark,
          schema,
          snapshot,
          deltaLog,
          overallNumCheckpointActions,
          parquetFilesSizeInBytes,
          hadoopConf,
          useRename
        )
      overallCheckpointSizeInBytes += v2CheckpointFileStatus.getLen
      overallNumCheckpointActions += nonFileActionsWriten.size
      checkpointSchemaToWriteInLastCheckpoint = checkpointSchema

      Some(v2Checkpoint)
    } else {
      None
    }

    if (!v2CheckpointEnabled && checkpointRowCount.value == 0) {
      // In case of V2 Checkpoints, zero row count is possible.
      logWarning(DeltaErrors.EmptyCheckpointErrorMessage)
    }

    // If we don't parallelize, we use None for backwards compatibility
    val checkpointParts = if (legacyMultiPartCheckpoint) Some(numParts) else None

    LastCheckpointInfo(
      version = snapshot.version,
      size = overallNumCheckpointActions,
      parts = checkpointParts,
      sizeInBytes = Some(overallCheckpointSizeInBytes),
      numOfAddFiles = Some(snapshot.numOfFiles),
      v2Checkpoint = v2Checkpoint,
      checkpointSchema = checkpointSchemaToWriteInLastCheckpoint
    )
  }

  /**
   * Generate a tuple of the file to write the checkpoint and where it may later need
   * to be copied. Should be used within a task, so that task or stage retries don't
   * create the same files.
   */
  def getCheckpointWritePath(
      conf: Configuration,
      logPath: Path,
      version: Long,
      numParts: Int,
      part: Int,
      useRename: Boolean,
      v2CheckpointEnabled: Boolean): (Path, Path) = {
    def getCheckpointWritePath(path: Path): Path = {
      if (useRename) {
        val tempPath =
          new Path(path.getParent, s".${path.getName}.${UUID.randomUUID}.tmp")
        DeltaFileOperations.registerTempFileDeletionTaskFailureListener(conf, tempPath)
        tempPath
      } else {
        path
      }
    }
    val destinationName: Path = if (v2CheckpointEnabled) {
      newV2CheckpointSidecarFile(logPath, version, numParts, part + 1)
    } else {
      if (numParts > 1) {
        assert(part < numParts, s"Asked to create part: $part of max $numParts in checkpoint.")
        checkpointFileWithParts(logPath, version, numParts)(part)
      } else {
        checkpointFileSingular(logPath, version)
      }
    }

    getCheckpointWritePath(destinationName) -> destinationName
  }

  /**
   * Writes a top-level V2 Checkpoint file which may point to multiple
   * sidecar files.
   *
   * @param v2CheckpointFormat The format in which the top-level file should be
   *                           written. Currently, json and parquet are supported.
   * @param sidecarCheckpointFiles The list of sidecar files that have already been
   *                               written. The top-level file will store this list.
   * @param spark The current spark session
   * @param sidecarSchema The schema of the sidecar parquet files.
   * @param snapshot The snapshot for which the checkpoint is being written.
   * @param deltaLog The deltaLog instance pointing to our tables deltaLog.
   * @param rowsWrittenInCheckpointJob The number of rows that were written in total
   *                                   to the sidecar files.
   * @param parquetFilesSizeInBytes The combined size of all sidecar files in bytes.
   * @param hadoopConf The hadoopConf to use for the filesystem operation.
   * @param useRename Whether we should first write to a temporary file and then
   *                  rename it to the target file name during the write.
   * @return A tuple containing
   *          1. [[FileStatus]] of the newly created top-level V2Checkpoint.
   *          2. The sequence of actions that were written to the top-level file.
   *          3. An instance of the LastCheckpointV2 containing V2-checkpoint related
   *           metadata which can later be written to LAST_CHECKPOINT
   *          4. Schema of the newly written top-level file (only for parquet files)
   */
  protected[delta] def writeTopLevelV2Checkpoint(
      v2CheckpointFormat: V2Checkpoint.Format,
      sidecarCheckpointFiles: Array[SerializableFileStatus],
      spark: SparkSession,
      sidecarSchema: StructType,
      snapshot: Snapshot,
      deltaLog: DeltaLog,
      rowsWrittenInCheckpointJob: Long,
      parquetFilesSizeInBytes: Long,
      hadoopConf: Configuration,
      useRename: Boolean) : (FileStatus, Seq[Action], LastCheckpointV2, Option[StructType]) = {
    // Write the main v2 checkpoint file.
    val sidecarFilesWritten = sidecarCheckpointFiles.map(SidecarFile(_)).toSeq
    // Filter out the sidecar schema if it is too large.
    val sidecarFileSchemaOpt =
      Checkpoints.checkpointSchemaToWriteInLastCheckpointFile(spark, sidecarSchema)
    val checkpointMetadata = CheckpointMetadata(
      version = snapshot.version,
      sidecarNumActions = rowsWrittenInCheckpointJob,
      sidecarSizeInBytes = parquetFilesSizeInBytes,
      numOfAddFiles = snapshot.numOfFiles,
      sidecarFileSchemaOpt = sidecarFileSchemaOpt
    )

    val nonFileActionsToWrite =
      (checkpointMetadata +: sidecarFilesWritten) ++ snapshot.nonFileActions
    val (v2CheckpointPath, checkpointSchemaToWriteInLastCheckpoint) =
      if (v2CheckpointFormat == V2Checkpoint.Format.JSON) {
        val v2CheckpointPath = newV2CheckpointJsonFile(deltaLog.logPath, snapshot.version)
        // We don't need a putIfAbsent for this write, so we set overwrite to true.
        // However, this can be dangerous if the cloud makes partial writes visible.
        val isPartialWriteVisible =
          deltaLog.store.isPartialWriteVisible(v2CheckpointPath, hadoopConf)
        deltaLog.store.write(
          v2CheckpointPath,
          nonFileActionsToWrite.map(_.json).toIterator,
          overwrite = !isPartialWriteVisible,
          hadoopConf = hadoopConf
        )
        (v2CheckpointPath, None)
      } else if (v2CheckpointFormat == V2Checkpoint.Format.PARQUET) {
        val sparkSession = spark
        // scalastyle:off sparkimplicits
        import sparkSession.implicits._
        // scalastyle:on sparkimplicits
        val dfToWrite = nonFileActionsToWrite.map(_.wrap).toDF()
        val v2CheckpointPath = newV2CheckpointParquetFile(deltaLog.logPath, snapshot.version)
        val schemaOfDfWritten = createCheckpointV2ParquetFile(
          spark, dfToWrite, v2CheckpointPath, hadoopConf, useRename)
        (v2CheckpointPath, Some(schemaOfDfWritten))
      } else {
        throw DeltaErrors.assertionFailedError(
          s"Unrecognized checkpoint V2 format: $v2CheckpointFormat")
      }
    // Main Checkpoint V2 File written successfully. Now create the last checkpoint v2 blob so
    // that we can persist it in _last_checkpoint file.
    val v2CheckpointFileStatus =
      v2CheckpointPath.getFileSystem(hadoopConf).getFileStatus(v2CheckpointPath)
    val unfilteredV2Checkpoint = LastCheckpointV2(
      fileStatus = v2CheckpointFileStatus,
      nonFileActions = Some((snapshot.nonFileActions :+ checkpointMetadata).map(_.wrap)),
      sidecarFiles = Some(sidecarFilesWritten)
    )
    (
      v2CheckpointFileStatus,
      nonFileActionsToWrite,
      trimLastCheckpointV2(unfilteredV2Checkpoint, spark),
      checkpointSchemaToWriteInLastCheckpoint
    )
  }

  /**
   * Helper method to create a V2 Checkpoint parquet file or the V2 Checkpoint Compat file.
   * V2 Checkpoint Compat files follow the same naming convention as classic checkpoints
   * and they are needed so that V2Checkpoint-unaware readers can read them to understand
   * that they don't have the capability to read table for which they were created.
   * This is needed in cases where commit 0 has been cleaned up and the reader needs to
   * read a checkpoint to read the [[Protocol]].
   */
  def createCheckpointV2ParquetFile(
      spark: SparkSession,
      ds: Dataset[Row],
      finalPath: Path,
      hadoopConf: Configuration,
      useRename: Boolean): StructType = {
    val df = ds.select(
      "txn", "add", "remove", "metaData", "protocol", "domainMetadata",
      "checkpointMetadata", "sidecar")
    writeAtomicCheckpointParquetFile(spark, df, finalPath, hadoopConf, useRename)
  }

  /**
   * Atomically writes the given `df` to a single parquet file at `finalPath`. Uses the
   * low-level [[ParquetOutputWriter]] machinery, so it bypasses [[DataFrameWriter]] and
   * the Delta table-root format check -- safe to call when `finalPath` lives under a
   * Delta-managed table root (e.g. the V2 checkpoint sidecar dir).
   *
   * The helper is schema-agnostic: it writes whatever columns `df` carries and never
   * inspects column names, so callers control both the on-disk schema and the file
   * basename.
   *
   * Note: when `useRename` is false and `finalPath` has already been written by a
   * concurrent (zombie) task, the existing file is reused rather than failing the write --
   * all writers of a given path are expected to produce identical content. An incomplete file,
   * which a failed attempt can leave behind, is replaced.
   *
   * @param df        DataFrame supplying the rows to write. Only its rows are used; the on-disk
   *                  schema is `outputSchema` (below).
   * @param finalPath The exact final path of the parquet file. Custom-named files are
   *                  supported -- callers control the basename.
   * @param useRename Write to a `.<finalPath>.<uuid>.tmp` first, then atomic-rename to
   *                  `finalPath`. Required for log stores where partial writes are visible
   *                  to concurrent readers.
   * @param outputSchema The exact on-disk Parquet schema: field names, types, per-field nullability
   *                  (a non-nullable field is written as Parquet `REQUIRED`), and any field-id
   *                  metadata. `df`'s rows must be positionally compatible with it. When `None`
   *                  (the default, classic-checkpoint behavior) it is `df.schema.asNullable` (fully
   *                  nullable). The AMT manifest writer passes its id-carrying schema. The resolved
   *                  schema is the value returned to the caller.
   * @param format    The Parquet file format whose `prepareWrite` configures the write. Defaults to
   *                  the standard [[ParquetFileFormat]]. The AMT manifest writer passes
   *                  `AMTParquetFileFormat`, which applies the Iceberg-V4 manifest write settings.
   * @return The schema actually written.
   */
  def writeAtomicCheckpointParquetFile(
      spark: SparkSession,
      df: DataFrame,
      finalPath: Path,
      hadoopConf: Configuration,
      useRename: Boolean,
      outputSchema: Option[StructType] = None,
      format: ParquetFileFormat = new ParquetFileFormat()): StructType =
      recordFrameProfile(
        "Checkpoints", "writeAtomicCheckpointParquetFile") {
    val schema = outputSchema.getOrElse(df.schema.asNullable)
    val job = Job.getInstance(hadoopConf)
    val factory = format.prepareWrite(spark, job, Map.empty, schema)
    val serConf = new SerializableConfiguration(job.getConfiguration)
    val finalSparkPath = SparkPath.fromPath(finalPath)

    df.repartition(1)
      .queryExecution
      .executedPlan
      .execute()
      .mapPartitions { iter =>
        val actualNumParts = Option(TaskContext.get()).map(_.numPartitions()).getOrElse(1)
        require(actualNumParts == 1, "The parquet file must be written in 1 partition.")
        val partition = TaskContext.getPartitionId()
        val finalPath = finalSparkPath.toPath
        val writePath = if (useRename) {
          val tempPath =
            new Path(finalPath.getParent, s".${finalPath.getName}.${UUID.randomUUID}.tmp")
          DeltaFileOperations.registerTempFileDeletionTaskFailureListener(serConf.value, tempPath)
          tempPath
        } else {
          finalPath
        }
        val status = writeSingleFileOnExecutor(
          conf = serConf.value,
          factory = factory,
          schema = schema,
          writePath = writePath,
          finalPath = finalPath,
          useRename = useRename,
          partition = partition,
          expectedNumParts = 1,
          rows = iter)
        Iterator(status)
      }.collect()
    schema
  }

  // scalastyle:off argcount
  /**
   * Shared executor-side kernel that writes a single parquet file atomically.
   *
   * MUST run inside a Spark task (executor).
   *
   * @param conf      The deserialized executor-side Hadoop configuration (e.g. `serConf.value`).
   * @param factory   The parquet `OutputWriterFactory` built on the driver.
   * @param schema    The on-disk schema passed to `factory.newInstance`.
   * @param writePath The temp path when `useRename`, else `finalPath`.
   * @param finalPath The final path of the parquet file.
   * @param useRename Write to a temp path first, then atomic-rename to `finalPath`.
   * @param partition The partition id (used for the task attempt id and profiling label).
   * @param expectedNumParts The expected partition count; a mismatch with the task's actual
   *                  partition count is logged as a warning.
   * @param rows      The [[InternalRow]]s to write into the file. Consumed exactly once.
   * @param rowsWrittenAccumulatorOpt Optional accumulator incremented once per written row.
   * @param runWriteInNewThreadOnGCS When the target is a GCS path, run the write (create/write/
   *                  close) in a fresh thread so it cannot be interrupted -- GCS may upload an
   *                  incomplete file when the writing thread is interrupted.
   * @return The [[SerializableFileStatus]] of the final file
   */
  private[delta] def writeSingleFileOnExecutor(
      conf: Configuration,
      factory: OutputWriterFactory,
      schema: StructType,
      writePath: Path,
      finalPath: Path,
      useRename: Boolean,
      partition: Int,
      expectedNumParts: Int,
      rows: Iterator[InternalRow],
      rowsWrittenAccumulatorOpt: Option[LongAccumulator] = None,
      runWriteInNewThreadOnGCS: Boolean = false
    ): SerializableFileStatus = {

    val fs = writePath.getFileSystem(conf)
    val attemptId = 0
    val taskAttemptContext = new TaskAttemptContextImpl(
      new JobConf(conf),
      new TaskAttemptID("", 0, TaskType.REDUCE, partition, attemptId))

    var writerOpt: Option[OutputWriter] = None

    val writeAction = () => try {
      writerOpt = Some(factory.newInstance(
        writePath.toString,
        schema,
        taskAttemptContext))

      val writer = writerOpt.get
      rows.foreach { row =>
        rowsWrittenAccumulatorOpt.foreach(_.add(1))
        writer.write(row)
      }
      // Note: `writer.close()` is not put in a `finally` clause because we don't want to
      // close it when an exception happens. Closing the file would flush the content to the
      // storage and create an incomplete file. A concurrent reader might see it and fail.
      // This would leak resources but we don't have a way to abort the storage request here.
      writer.close()
    } catch {
      case e: org.apache.hadoop.fs.FileAlreadyExistsException
          if !useRename && fs.exists(writePath) =>
        if (isCompleteParquetFile(fs, writePath)) {
          // The file has been written by a zombie task. We can just use this file rather than
          // failing the write. Still read the rows, because the metrics of the checkpoint are
          // collected while iterating over them.
          rows.foreach(_ => rowsWrittenAccumulatorOpt.foreach(_.add(1)))
        } else if (writerOpt.isEmpty) {
          // A failed attempt left an incomplete file, and no row has been read yet. Overwrite the
          // file. Deleting it first could remove a complete file that another writer has put there
          // in the meantime.
          val writer = new ParquetOutputFormat[InternalRow]()
            .getRecordWriter(taskAttemptContext, writePath, ParquetFileWriter.Mode.OVERWRITE)
          rows.foreach { row =>
            rowsWrittenAccumulatorOpt.foreach(_.add(1))
            writer.write(null, row)
          }
          writer.close(taskAttemptContext)
        } else {
          throw e
        }
      case t: Throwable =>
        throw t
    }
    if (runWriteInNewThreadOnGCS && isGCSPath(conf, writePath)) {
      // GCS may upload an incomplete file when the current thread is interrupted, hence we move
      // the write to a new thread so that the write cannot be interrupted.
      // TODO Remove this hack when the GCS Hadoop connector fixes the issue.
      DeltaFileOperations.runInNewThread("delta-gcs-checkpoint-write") {
        writeAction()
      }
    } else {
      writeAction()
    }
    if (useRename) {
      renameAndCleanupTempPartFile(writePath, finalPath, fs)
    }
    val finalPathFileStatus = try {
      fs.getFileStatus(finalPath)
    } catch {
      case _: FileNotFoundException if useRename =>
        throw DeltaErrors.failOnCheckpointRename(writePath, finalPath)
    }
    SerializableFileStatus.fromStatus(finalPathFileStatus)
  }
  // scalastyle:on argcount

  /**
   * Returns whether the file ends with the Parquet magic number, which a writer writes last. Fails
   * if the file can't be read, so that it is not mistaken for an incomplete file.
   */
  private def isCompleteParquetFile(fs: FileSystem, path: Path): Boolean = {
    val end = new Array[Byte](ParquetFileWriter.MAGIC.length)
    val length = fs.getFileStatus(path).getLen
    // A file also starts with the magic number, so it is not complete if it has nothing else.
    length > end.length && {
      Utils.tryWithResource(fs.open(path))(_.readFully(length - end.length, end))
      Seq(ParquetFileWriter.MAGIC, ParquetFileWriter.EFMAGIC).exists(_.sameElements(end))
    }
  }

  /** Bounds the size of a [[LastCheckpointV2]] by removing any oversized optional fields */
  def trimLastCheckpointV2(
      lastCheckpointV2: LastCheckpointV2,
      spark: SparkSession): LastCheckpointV2 = {
    val nonFileActionThreshold =
      spark.sessionState.conf.getConf(DeltaSQLConf.LAST_CHECKPOINT_NON_FILE_ACTIONS_THRESHOLD)
    val sidecarThreshold =
      spark.sessionState.conf.getConf(DeltaSQLConf.LAST_CHECKPOINT_SIDECARS_THRESHOLD)
    lastCheckpointV2.copy(
      sidecarFiles = lastCheckpointV2.sidecarFiles.filter(_.size <= sidecarThreshold),
      nonFileActions = lastCheckpointV2.nonFileActions.filter(_.size <= nonFileActionThreshold))
  }

  /**
   * Helper method to rename a `tempPath` checkpoint part file to `finalPath` checkpoint part file.
   * This also tries to handle any race conditions with Zombie tasks.
   */
  private[delta] def renameAndCleanupTempPartFile(
      tempPath: Path, finalPath: Path, fs: FileSystem): Unit = {
    // If rename fails because the final path already exists, it's ok -- some zombie
    // task probably got there first.
    // We rely on the fact that all checkpoint writers write the same content to any given
    // checkpoint part file. So it shouldn't matter which writer wins the race.
    val renameSuccessful = try {
      // Note that the fs.exists check here is redundant as fs.rename should fail if destination
      // file already exists as per File System spec. But the LocalFS doesn't follow this and it
      // overrides the final path even if it already exists. So we use exists here to handle that
      // case.
      // TODO: Remove isTesting and fs.exists check after fixing LocalFS
      if (DeltaUtils.isTesting && fs.exists(finalPath)) {
        false
      } else {
        fs.rename(tempPath, finalPath)
      }
    } catch {
      case _: org.apache.hadoop.fs.FileAlreadyExistsException => false
    }
    if (!renameSuccessful) {
      try {
        fs.delete(tempPath, false)
      } catch { case NonFatal(e) =>
        logWarning(log"Error while deleting the temporary checkpoint part file " +
          log"${MDC(DeltaLogKeys.PATH, tempPath)}", e)
      }
    }
  }

  // scalastyle:off line.size.limit
  /**
   * All GCS paths can only have the scheme of "gs". Note: the scheme checking is case insensitive.
   * See:
   * - https://github.com/databricks/hadoop-connectors/blob/master/gcs/src/main/java/com/google/cloud/hadoop/fs/gcs/GoogleHadoopFileSystemBase.java#L493
   * - https://github.com/GoogleCloudDataproc/hadoop-connectors/blob/v2.2.3/gcsio/src/main/java/com/google/cloud/hadoop/gcsio/GoogleCloudStorageFileSystem.java#L88
   */
  // scalastyle:on line.size.limit
  private[delta] def isGCSPath(hadoopConf: Configuration, path: Path): Boolean = {
    val scheme = path.toUri.getScheme
    if (scheme != null) {
      scheme.equalsIgnoreCase("gs")
    } else {
      // When the schema is not available in the path, we check the file system scheme resolved from
      // the path.
      path.getFileSystem(hadoopConf).getScheme.equalsIgnoreCase("gs")
    }
  }

  /**
   * Modify the contents of the add column based on the table properties
   */
  private[delta] def buildCheckpoint(state: DataFrame, snapshot: Snapshot): DataFrame = {
    val additionalCols = new mutable.ArrayBuffer[Column]()
    val sessionConf = state.sparkSession.sessionState.conf
    if (Checkpoints.shouldWriteStatsAsJson(snapshot)) {
      additionalCols += col("add.stats").as("stats")
    }
    // We provide fine grained control using the session conf for now, until users explicitly
    // opt in our out of the struct conf.
    val includeStructColumns = shouldWriteStatsAsStruct(sessionConf, snapshot)
    if (includeStructColumns) {
      val partitionValues = Checkpoints.extractPartitionValues(
        snapshot.metadata.partitionSchema, "add.partitionValues")
      additionalCols ++= partitionValues
      additionalCols ++= Checkpoints.extractStats(snapshot.statsSchema, "add.stats")
    }
    // amtPassthrough, backReference, and snapshot IDs are dropped on purpose here: V1/V2
    // checkpoints are incompatible with AMT, so these extras do not belong in the `add` struct.
    val withAdd = state.withColumn("add",
      when(col("add").isNotNull, struct(Seq(
        col("add.path"),
        col("add.partitionValues"),
        col("add.size"),
        col("add.modificationTime"),
        col("add.dataChange"), // actually not really useful here
        col("add.tags"),
        col("add.deletionVector"),
        col("add.baseRowId"),
        col("add.defaultRowCommitVersion"),
        col("add.clusteringProvider")) ++
        additionalCols: _*
      ))
    )
    if (sessionConf.getConf(DeltaSQLConf.CHECKPOINT_DROP_BACK_REFERENCE_ENABLED)) {
      dropStructField(withAdd, "remove", "backReference")
    } else {
      withAdd
    }
  }

  /**
   * Returns `df` with `field` removed from the top-level struct column `column`.
   */
  private def dropStructField(df: DataFrame, column: String, field: String): DataFrame = {
    val structType = df.schema(column).dataType.asInstanceOf[StructType]
    if (!structType.fieldNames.contains(field)) {
      df
    } else {
      val keptCols = structType.fieldNames.iterator
        .filterNot(_ == field)
        .map(name => col(s"$column.$name"))
        .toSeq
      df.withColumn(column, when(col(column).isNotNull, struct(keptCols: _*)))
    }
  }

  def shouldWriteStatsAsStruct(conf: SQLConf, snapshot: SnapshotDescriptor): Boolean = {
    DeltaConfigs.CHECKPOINT_WRITE_STATS_AS_STRUCT.fromMetaData(snapshot.metadata) &&
      !conf.getConf(DeltaSQLConf.STATS_AS_STRUCT_IN_CHECKPOINT_FORCE_DISABLED).getOrElse(false)
  }

  def shouldWriteStatsAsJson(snapshot: SnapshotDescriptor): Boolean = {
    DeltaConfigs.CHECKPOINT_WRITE_STATS_AS_JSON.fromMetaData(snapshot.metadata)
  }

  val STRUCT_PARTITIONS_COL_NAME = "partitionValues_parsed"
  val STRUCT_STATS_COL_NAME = "stats_parsed"

  /**
   * Creates a nested struct column of partition values that extract the partition values
   * from the original MapType.
   */
  def extractPartitionValues(partitionSchema: StructType, partitionValuesColName: String):
      Option[Column] = {
    val partitionValues = partitionSchema.map { field =>
      val physicalName = DeltaColumnMapping.getPhysicalName(field)
      val attribute = UnresolvedAttribute.quotedString(partitionValuesColName)
      Column(Cast(
        ElementAt(
          attribute,
          Literal(physicalName),
          failOnError = false),
        field.dataType,
        ansiEnabled = false)
      ).as(physicalName)
    }
    if (partitionValues.isEmpty) {
      None
    } else Some(struct(partitionValues: _*).as(STRUCT_PARTITIONS_COL_NAME))
  }
  // This method can be overridden in tests to create a checkpoint with parsed stats.
  def includeStatsParsedInCheckpoint(): Boolean = true

  /** Parse the stats from JSON and keep as a struct field when available. */
  def extractStats(statsSchema: StructType, statsColName: String): Option[Column] = {
    import org.apache.spark.sql.functions.from_json
    Option.when(includeStatsParsedInCheckpoint() && statsSchema.nonEmpty) {
      val parsedStats = from_json(col(statsColName), statsSchema,
        DeltaFileProviderUtils.jsonStatsParseOption)
      // If schema contains variant types, decode Z85-encoded strings to actual Variant values.
      // In JSON stats, variant values are stored as Z85-encoded strings. from_json creates
      // Variant objects containing those strings. DecodeNestedZ85EncodedVariant decodes them
      // to proper binary Variant representation.
      val decodedStats = if (SchemaUtils.checkForVariantTypeColumnsRecursively(statsSchema)) {
        Column(DecodeNestedZ85EncodedVariant(parsedStats.expr))
      } else {
        parsedStats
      }
      decodedStats.as(Checkpoints.STRUCT_STATS_COL_NAME)
    }
  }
}

object V2Checkpoint {
  /** Format for V2 Checkpoints */
  sealed abstract class Format(val name: String) {
    def fileFormat: FileFormat
  }

  def toFormat(fileName: String): Format = fileName match {
    case _ if fileName.endsWith(Format.JSON.name) => Format.JSON
    case _ if fileName.endsWith(Format.PARQUET.name) => Format.PARQUET
    case _ => throw new IllegalStateException(s"Unknown v2 checkpoint file format: ${fileName}")
  }

  object Format {
    /** json v2 checkpoint */
    object JSON extends Format("json") {
      override def fileFormat: FileFormat = DeltaLogFileIndex.CHECKPOINT_FILE_FORMAT_JSON
    }

    /** parquet v2 checkpoint */
    object PARQUET extends Format("parquet") {
      override def fileFormat: FileFormat = DeltaLogFileIndex.CHECKPOINT_FILE_FORMAT_PARQUET
    }

    /** All valid formats for the top level file of v2 checkpoints. */
    val ALL: Set[Format] = Set(Format.JSON, Format.PARQUET)

    /** The string representations of all the valid formats. */
    val ALL_AS_STRINGS: Set[String] = ALL.map(_.name)
  }
}

/** Metrics and outcomes for AMT checkpoint reconciliation. */
object AMTCheckpoint {
  /**
   * How reconciliation resolved the initial checkpoint provider, logged under a stable name.
   *
   * @param readsManifestCommit whether this outcome reads the manifest commit to replace the
   *                            initial checkpoint provider.
   */
  sealed abstract class AMTReconciliationResult(val name: String, val readsManifestCommit: Boolean)

  object AMTReconciliationResult {
    /** A later manifest commit introduced the initial AMT provider; keep it. */
    case object KeepAMTProviderFromLaterManifest
      extends AMTReconciliationResult(
        name = "keepAMTProviderFromLaterManifest", readsManifestCommit = false)
    /** The initial AMT provider is the tree that the last manifest commit wrote. */
    case object KeepCurrentAMTProvider
      extends AMTReconciliationResult(name = "keepCurrentAMTProvider", readsManifestCommit = false)
    /** The initial AMT provider is stale; replace it with the last manifest commit's tree. */
    case object UpdateStaleAMTProvider
      extends AMTReconciliationResult(name = "updateStaleAMTProvider", readsManifestCommit = true)
    /** Replace a non-AMT or empty provider with the last manifest commit's tree. */
    case object ReplaceNonAMTProvider
      extends AMTReconciliationResult(name = "replaceNonAMTProvider", readsManifestCommit = true)
    /** After a downgrade, keep the non-AMT checkpoint that is newer than the last tree. */
    case object KeepNewerNonAMTProvider
      extends AMTReconciliationResult(name = "keepNewerNonAMTProvider", readsManifestCommit = false)
    /** No AMT provider and no lastManifestCommit. */
    case object NoReconciliationNeeded
      extends AMTReconciliationResult(name = "noReconciliationNeeded", readsManifestCommit = false)
  }

  /**
   * Metrics for reading the manifest commit and updating the checkpoint provider of the log
   * segment.
   */
  case class AMTCheckpointProviderUpdateMetrics(
    totalDurationMs: Long,
    manifestCommitReadDurationMs: Long,
    initialCheckpointProviderVersion: Long,
    initialCheckpointProviderType: String,
    newCheckpointProviderVersion: Long,
    manifestCommitVersion: Long,
    contentRootVersion: Long,
    contentRootSizeInBytes: Long,
    numLeaves: Long) {

    def toEventData: Map[String, Any] = Map(
      "totalDurationMs" -> totalDurationMs,
      "manifestCommitReadDurationMs" -> manifestCommitReadDurationMs,
      "initialCheckpointProviderVersion" -> initialCheckpointProviderVersion,
      "initialCheckpointProviderType" -> initialCheckpointProviderType,
      "newCheckpointProviderVersion" -> newCheckpointProviderVersion,
      "manifestCommitVersion" -> manifestCommitVersion,
      "contentRootVersion" -> contentRootVersion,
      "contentRootSizeInBytes" -> contentRootSizeInBytes,
      "numLeaves" -> numLeaves)
  }
}

object CheckpointPolicy {

  sealed abstract class Policy(val name: String) {
    override def toString: String = name
    def needsV2CheckpointSupport: Boolean = true
  }

  /**
   * Write classic single file/multi-part checkpoints when this policy is enabled.
   * Note that [[V2CheckpointTableFeature]] is not required for this checkpoint policy.
   */
  case object Classic extends Policy("classic") {
    override def needsV2CheckpointSupport: Boolean = false
  }

  /**
   * Write V2 checkpoints when this policy is enabled.
   * This needs [[V2CheckpointTableFeature]] to be enabled on the table.
   */
  case object V2 extends Policy("v2")

  /** ALl checkpoint policies */
  val ALL: Seq[Policy] = Seq(Classic, V2)

  /** Converts a `name` String into a [[Policy]] */
  def fromName(name: String): Policy = ALL.find(_.name == name).getOrElse {
    throw new IllegalArgumentException(s"Invalid policy $name")
  }
}
