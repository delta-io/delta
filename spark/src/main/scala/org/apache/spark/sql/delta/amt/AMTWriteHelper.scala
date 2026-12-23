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

import java.io.{InterruptedIOException, IOException}
import java.net.SocketTimeoutException
import java.util.UUID
import java.util.concurrent.TimeUnit.NANOSECONDS

import scala.concurrent.duration.Duration
import scala.util.{Failure, Try}
import scala.util.control.NonFatal

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.sql.delta.{Checkpoints, DataFrameUtils, DeltaLog, RowId, Snapshot}
import org.apache.spark.sql.delta.actions.{AddFile, Checkpoint, ContentRoot, DomainMetadata, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.delta.deletionvectors.ManifestBitmap
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.{DeltaEncoder, FileNames}
import org.apache.spark.sql.delta.util.threads.DeltaThreadPool
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}
import org.apache.hadoop.mapred.{JobConf, TaskAttemptContextImpl, TaskAttemptID}
import org.apache.hadoop.mapreduce.{Job, TaskType}

import org.apache.spark.{SparkException, TaskContext}
import org.apache.spark.internal.{MDC, MessageWithContext}
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.{DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.encoders.encoderFor
import org.apache.spark.sql.catalyst.expressions.UnsafeProjection
import org.apache.spark.sql.catalyst.plans.logical.LocalRelation
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.execution.datasources.OutputWriter
import org.apache.spark.sql.functions.{col, hash, struct}
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.SerializableConfiguration

private[amt] case class AMTEntryTrackingInput(
    location: String,
    record_count: Long,
    tracking: Tracking)

/** Helpers for emitting an inline AMT checkpoint during a commit. */
object AMTWriteHelper extends DeltaLogging {

  private val entryTrackingInputEncoder = new DeltaEncoder[AMTEntryTrackingInput]

  private[amt] case class WrittenAMTParquet(
      cachedRows: Option[AMTRows],
      sizeInBytes: Option[Long])

  private[amt] case class WrittenRoot(
      contentRoot: ContentRoot,
      cachedRootRows: Option[AMTRows])

  /**
   * Writes a new AMT from scratch representing the readSnapshot content metadata. Unlike the
   * driver-side incremental path, the live file set is clustered and flushed into leaves by
   * executors (a distributed rewrite). Always a full (non-incremental) rewrite: the "last full
   * rewrite" marker is reset to the version the tree describes.
   */
  def writeFullMaterialization(
      spark: SparkSession,
      readSnapshot: Snapshot,
      commitVersion: Long,
      postCommitProtocol: Protocol,
      postCommitMetadata: Metadata,
      snapshotId: Long,
      trigger: String): AMTWriteResult = {
    val deltaLog = readSnapshot.deltaLog
    val startNanos = System.nanoTime()
    val hadoopConf = deltaLog.newDeltaHadoopConf()
    val entriesPerLeaf = spark.sessionState.conf.getConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF)

    // A full rewrite of the read snapshot's live files; it carries no commit actions, so the tree
    // describes the read snapshot's version.
    val contentTreeVersion = readSnapshot.version
    // We derive DataManifestEntry.first_row_id from the high watermark without incrementing the
    // watermark. This is valid because the DataEntries in each leaf already have first_row_id
    // stamped, so writing the leaf does not issue any new row IDs.
    val firstRowIdForNewLeaves =
      firstRowIdAfter(RowId.extractHighWatermark(readSnapshot))
    // A full rewrite recomputes both non-content kinds from the snapshot, whose state already
    // includes the entries of any old sidecars, and writes fresh sidecars for a spilled kind. The
    // sidecar write may overlap the tree write.
    val (clusteredWrite, nonContentWrite) = withNonContentSidecarWrite(
      spark = spark,
      deltaLog = deltaLog,
      postCommitProtocol = postCommitProtocol,
      writeVersion = contentTreeVersion,
      txns = readSnapshot.setTransactions,
      domainMetadata = readSnapshot.domainMetadata) {
      writeClusteredManifestTree(
        spark = spark,
        deltaLog = deltaLog,
        readSnapshot = readSnapshot,
        hadoopConf = hadoopConf,
        metadata = postCommitMetadata,
        protocol = postCommitProtocol,
        entriesPerLeaf = entriesPerLeaf,
        contentTreeVersion = contentTreeVersion,
        snapshotId = snapshotId,
        firstRowIdForNewLeaves = firstRowIdForNewLeaves)
    }
    // Taken after the sidecar write returned, as the incremental writer does, so that it covers
    // the tree write and the sidecar write (or the wait for it) for both write kinds.
    val materializeDurationMs = NANOSECONDS.toMillis(System.nanoTime() - startNanos)
    buildResult(
      contentTreeVersion = contentTreeVersion,
      clusteredWrite = clusteredWrite,
      postCommitProtocol = postCommitProtocol,
      postCommitMetadata = postCommitMetadata,
      nonContentWrite = nonContentWrite,
      trigger = trigger,
      materializeDurationMs = materializeDurationMs)
  }

  /**
   * Assembles the inline Checkpoint action and write result shared by both materialization
   * paths. `contentTreeVersion` is the table version the tree describes and is stamped on the
   * checkpoint action and write result.
   */
  private def buildResult(
      contentTreeVersion: Long,
      clusteredWrite: AMTClusteredWriteResult,
      postCommitProtocol: Protocol,
      postCommitMetadata: Metadata,
      nonContentWrite: TimedNonContentWrite,
      trigger: String,
      materializeDurationMs: Long): AMTWriteResult = {
    val contentRoot = clusteredWrite.contentRoot
    val nonContentWriteResult = nonContentWrite.nonContent
    val checkpoint = Checkpoint(
      version = contentTreeVersion,
      contentRoot = contentRoot,
      protocol = postCommitProtocol,
      metaData = postCommitMetadata,
      domainMetadata = nonContentWriteResult.inlineDomainMetadata,
      txns = nonContentWriteResult.inlineTxns,
      sidecars = nonContentWriteResult.sidecars)
    val singleMetric = SingleAMTWriteMetrics(
      trigger = trigger,
      incremental = false,
      materializeDurationMs = materializeDurationMs,
      contentRoot = contentRoot,
      numRootLiveDataEntries = clusteredWrite.numRootLiveDataEntries,
      numRootTombstoneDataEntries = clusteredWrite.numRootTombstoneDataEntries,
      leaves = clusteredWrite.rootInfo.leaves,
      numSetTransactions = nonContentWriteResult.numSetTransactions,
      numDomainMetadata = nonContentWriteResult.numDomainMetadata,
      incrementalWriteMetrics = None)
      .withNonContentSidecarMetrics(nonContentWriteResult, nonContentWrite.writeDurationMs)
    AMTWriteResult(
      contentRootVersion = contentTreeVersion,
      checkpoint = checkpoint,
      rootInfo = clusteredWrite.rootInfo,
      includeActionsInCommitJson = true,
      amtWriteMetrics = singleMetric)
  }

  /**
   * Splits the non-content state of a manifest commit at `contentRootVersion` into the entries that
   * stay inline and the non-content sidecars that carry the rest, for both the full and the
   * incremental AMT writer. [[AMTNonContentSidecarWriter]] owns the whole write policy, including
   * that only tables with [[AdaptiveMetadataTableFeature]] write non-content sidecars.
   *
   * @param postCommitProtocol               the protocol of the table at `contentRootVersion`.
   * @param contentRootVersionSetTxns        every live set transaction at `contentRootVersion`.
   * @param contentRootVersionDomainMetadata every live domain at `contentRootVersion`.
   */
  private[amt] def writeNonContentSidecarsIfNeeded(
      spark: SparkSession,
      deltaLog: DeltaLog,
      postCommitProtocol: Protocol,
      contentRootVersion: Long,
      contentRootVersionSetTxns: Seq[SetTransaction],
      contentRootVersionDomainMetadata: Seq[DomainMetadata],
      reusePlan: AMTNonContentSidecarReusePlan = AMTNonContentSidecarReusePlan.none)
      : AMTNonContentWriteResult = {
    AMTNonContentSidecarWriter.writeSidecarsIfNeeded(
      spark = spark,
      deltaLog = deltaLog,
      protocol = postCommitProtocol,
      writeVersion = contentRootVersion,
      txns = contentRootVersionSetTxns,
      domainMetadata = contentRootVersionDomainMetadata,
      reusePlan = reusePlan)
  }

  private[amt] case class TimedNonContentWrite(
      nonContent: AMTNonContentWriteResult, writeDurationMs: Long)

  /**
   * The threads that read and write the non-content sidecars of AMT manifest commits: they write
   * the new sidecars while the committing threads write the content manifest trees (see
   * [[withNonContentSidecarWrite]]), and incremental writes read the old sidecars on them while
   * the committing threads read the old AMT roots (see `IncrementalAMTWriter`). A commit uses at
   * most one of them at a time (its sidecar read ends before its sidecar write starts); when all
   * are busy, a commit reads or writes its sidecars on the committing thread.
   */
  private[amt] lazy val nonContentSidecarPool = {
    DeltaThreadPool("delta-amt-sidecar", 8)
  }

  /**
   * Runs `writeContentTree`, which writes the content manifest tree of a manifest commit at
   * `writeVersion`, and the non-content sidecar write of that commit (see
   * [[writeNonContentSidecarsIfNeeded]]), and returns both results.
   *
   * Based on the Spark confs, both writes are done in parallel. A commit that writes no new
   * sidecar (every kind stays inline or is reused), or that finds every thread of the sidecar
   * pool busy, does both on the committing thread (see [[runWithNonContentSidecarTask]]). A failed
   * content tree write cancels the sidecar write and waits for it to end before it fails the
   * commit. An interrupted content tree write fails the commit at once and cancels a running
   * sidecar write.
   */
  private[amt] def withNonContentSidecarWrite[T](
      spark: SparkSession,
      deltaLog: DeltaLog,
      postCommitProtocol: Protocol,
      writeVersion: Long,
      txns: Seq[SetTransaction],
      domainMetadata: Seq[DomainMetadata],
      reusePlan: AMTNonContentSidecarReusePlan = AMTNonContentSidecarReusePlan.none)(
      writeContentTree: => T): (T, TimedNonContentWrite) = {
    def writeNonContent(): TimedNonContentWrite = {
      val startNanos = System.nanoTime()
      val nonContent = writeNonContentSidecarsIfNeeded(
        spark = spark,
        deltaLog = deltaLog,
        postCommitProtocol = postCommitProtocol,
        contentRootVersion = writeVersion,
        contentRootVersionSetTxns = txns,
        contentRootVersionDomainMetadata = domainMetadata,
        reusePlan = reusePlan)
      TimedNonContentWrite(nonContent, NANOSECONDS.toMillis(System.nanoTime() - startNanos))
    }
    def writeTree(): T = {
      writeContentTree
    }
    val conf = spark.sessionState.conf
    // Without a new sidecar to write, the non-content write runs no Spark job, so it does not
    // need a pool thread.
    val writeNonContentMetadataInParallel =
      conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_PARALLEL_WRITE_ENABLED) &&
      AMTNonContentSidecarWriter.writesAnySidecar(
        spark, postCommitProtocol, txns, domainMetadata, reusePlan) &&
      hasFreeNonContentSidecarThread(
        deltaLog,
        poolFullOpType = AMTUsageLogs.NON_CONTENT_SIDECAR_WRITE_POOL_FULL,
        version = writeVersion,
        sidecarTaskVerb = log"written")
    runWithNonContentSidecarTask(
      spark,
      inParallel = writeNonContentMetadataInParallel)(
      sidecarTask = writeNonContent())(
      committingThreadTask = writeTree())
  }

  /**
   * Runs `sidecarTask`, a read or write of the non-content sidecars of an AMT manifest commit, and
   * `committingThreadTask`, the content tree work of the same commit, and returns both results.
   */
  private[amt] def runWithNonContentSidecarTask[T, S](
      spark: SparkSession,
      inParallel: Boolean)(
      sidecarTask: => S)(
      committingThreadTask: => T): (T, S) = {
    if (inParallel) {
      // The future returns a non-fatal failure or an interruption in a Try instead of throwing
      // it: a failed NonFateSharingFuture runs its function again on the waiting thread (or
      // rethrows a fatal error there), and a failed sidecar task must fail the commit with its
      // own error instead of being run a second time.
      val cancellableSidecarTask = new CancellableSidecarTask(sidecarTask)
      // The pool forwards the Spark local properties of the committing thread, so the Spark jobs
      // of the sidecar task run in the job group of the committing thread, and cancelling that
      // job group (as a query cancellation does) also ends them.
      val pendingSidecarTask = spark.withActive {
        nonContentSidecarPool.submitNonFateSharing { _ => cancellableSidecarTask.run() }
      }
      // An interrupted wait cancels the sidecar task before it throws the interruption, so that
      // the sidecar task does not keep running after the commit ended. Only an interrupt of the
      // committing thread itself ends the wait with an InterruptedException: an interruption of
      // the sidecar task is returned in its Try (see CancellableSidecarTask.run).
      def awaitSidecarTask(): Try[S] = try {
        pendingSidecarTask.get(Duration.Inf)
      } catch {
        case interruption: InterruptedException =>
          cancellableSidecarTask.cancel()
          throw interruption
      }
      val committingThreadResult = try committingThreadTask catch {
        case interruption: InterruptedException =>
          // Fails fast: the interruption is thrown at once, and the sidecar task is cancelled so
          // that it does not keep running after the commit ended.
          cancellableSidecarTask.cancel()
          throw interruption
        case NonFatal(committingThreadError) =>
          // The commit fails anyway, so the sidecar task is cancelled. The committing thread
          // still waits for it to end, so that it does not keep running Spark jobs and holding
          // the credential scope it captured after the commit ended; its failure (its own error,
          // or the interruption of the cancel) is kept as suppressed by the committing thread's
          // error.
          cancellableSidecarTask.cancel()
          try {
            awaitSidecarTask().failed.foreach(committingThreadError.addSuppressed)
          } catch {
            // As in SnapshotManagementEdge.checkVersionFreshness, an interrupt of the committing
            // thread during the wait is not thrown on its own: it is kept with the committing
            // thread's error, which is thrown, and the interrupt status of the committing thread,
            // which the InterruptedException cleared, is restored.
            case waitError: InterruptedException =>
              committingThreadError.addSuppressed(waitError)
              Thread.currentThread().interrupt()
            case NonFatal(waitError) =>
              committingThreadError.addSuppressed(waitError)
          }
          throw committingThreadError
      }
      (committingThreadResult, awaitSidecarTask().get)
    } else {
      val committingThreadResult = committingThreadTask
      (committingThreadResult, sidecarTask)
    }
  }

  /**
   * The sidecar task of [[runWithNonContentSidecarTask]], which the committing thread can cancel.
   * A task cancelled before it starts does not run `body` and returns a failure; a task cancelled
   * while it runs has its thread interrupted, and returns the interruption of `body` as a failure
   * instead of throwing it, so that a wait for the task throws an InterruptedException only when
   * the waiting thread itself is interrupted. A cancelled task still runs on its pool thread
   * (instead of being removed from the pool queue), so the per-task cleanup of the pool runs.
   */
  private[amt] class CancellableSidecarTask[S](body: => S) {
    private var cancelled = false
    private var runningThread: Option[Thread] = None

    /** Runs `body` on the calling thread unless the task was cancelled before. */
    def run(): Try[S] = {
      val started = synchronized {
        if (!cancelled) runningThread = Some(Thread.currentThread())
        !cancelled
      }
      if (!started) {
        Failure(new InterruptedException(
          "The non-content sidecar task was cancelled before it started."))
      } else {
        // Try does not catch an InterruptedException, which is not non-fatal.
        try {
          try Try(body) catch {
            case interruption: InterruptedException => Failure(interruption)
          }
        } finally {
          val wasCancelled = synchronized {
            runningThread = None
            cancelled
          }
          // Clears an interrupt of cancel(), so that it does not reach the next task of the pool
          // thread; no cancel() can interrupt this thread after `runningThread` was cleared.
          if (wasCancelled) Thread.interrupted()
        }
      }
    }

    /** Cancels the task: it does not start if it has not started yet, else it is interrupted. */
    def cancel(): Unit = synchronized {
      cancelled = true
      runningThread.foreach(_.interrupt())
    }
  }
  /**
   * Whether [[nonContentSidecarPool]] has a free thread for a non-content sidecar read or write of
   * AMT version `version` of `deltaLog`. When it does not, the task would wait in the queue behind
   * other commits, so it runs on the committing thread instead, as other Delta thread pool users
   * do when their pool is full: this logs that the sidecars are `sidecarTaskVerb` (`read` or
   * `written`) on the committing thread and records a `poolFullOpType` event.
   */
  private[amt] def hasFreeNonContentSidecarThread(
      deltaLog: DeltaLog,
      poolFullOpType: String,
      version: Long,
      sidecarTaskVerb: MessageWithContext): Boolean = {
    val pool = nonContentSidecarPool
    val hasFreeThread = pool.getActiveCount < pool.getMaximumPoolSize
    if (!hasFreeThread) {
      logInfo(log"The sidecar thread pool is full, so the non-content sidecars of AMT version " +
        log"${MDC(DeltaLogKeys.VERSION, version)} of ${MDC(DeltaLogKeys.PATH, deltaLog.logPath)} " +
        log"are " + sidecarTaskVerb + log" on the committing thread.")
      recordDeltaEvent(deltaLog, opType = poolFullOpType, data = Map("version" -> version))
    }
    hasFreeThread
  }

  // The ContentRoot of the AMT tree `snapshot` is already backed by, if any. Used to carry forward
  // the "last full rewrite" marker across an incremental rewrite and to decide the next trigger.
  def previousAMTContentRoot(snapshot: Snapshot): Option[ContentRoot] =
    snapshot.checkpointProvider match {
      case amt: AMTCheckpointProviderBase => Some(amt.checkpointAction.contentRoot)
      case _ => None
    }

  /**
   * The outcome of [[writeClusteredManifestTree]].
   *
   * @param contentRoot            the written root manifest pointer.
   * @param rootInfo               the root's leaf pointers and any cached rows retained while
   *                               writing it
   * @param numRootLiveDataEntries live DATA files resident in the root manifest itself: the
   *                               promoted manifest's live file count when promoted, else 0 (a
   *                               multi-leaf root holds only pointers, no DATA entries).
   * @param numRootTombstoneDataEntries tombstone DATA files resident in the root manifest itself;
   *                               always 0 for a full rewrite (freshly materialized, no
   *                               tombstones).
   */
  private case class AMTClusteredWriteResult(
      contentRoot: ContentRoot,
      rootInfo: AMTRootInfo,
      numRootLiveDataEntries: Long,
      numRootTombstoneDataEntries: Long)

  /**
   * Writes a clustered AMT manifest tree for a full checkpoint of `readSnapshot`'s live files.
   * Live files are clustered and flushed into manifests -- one per Spark partition, written by
   * executors. A snapshot small enough to produce a single manifest needs no tree: that manifest is
   * promoted to the root and no leaf pointers are returned. Otherwise a root listing one pointer
   * per leaf is written.
   */
  private def writeClusteredManifestTree(
      spark: SparkSession,
      deltaLog: DeltaLog,
      readSnapshot: Snapshot,
      hadoopConf: Configuration,
      metadata: Metadata,
      protocol: Protocol,
      entriesPerLeaf: Int,
      contentTreeVersion: Long,
      snapshotId: Long,
      firstRowIdForNewLeaves: Long): AMTClusteredWriteResult = {
    require(entriesPerLeaf > 0, "entriesPerLeaf must be positive.")
    val tableRoot = deltaLog.dataPath
    val fs = tableRoot.getFileSystem(hadoopConf)
    val metadataDir = FileNames.amtMetadataDirPath(tableRoot)

    val numFiles = readSnapshot.numOfFiles
    val desiredNumLeaves =
      math.max(1, math.ceil(numFiles.toDouble / entriesPerLeaf).toInt)
    val newLeafTracking = NewLeafTracking(
      contentTreeVersion = contentTreeVersion,
      snapshotId = snapshotId,
      firstRowId = firstRowIdForNewLeaves)
    val addFilesDf =
      readSnapshot.allFiles.toDF().repartition(desiredNumLeaves, col("path"))

    val leafEntries = writeLeavesDistributed(
      spark = spark,
      hadoopConf = hadoopConf,
      tableRoot = tableRoot,
      metadataDir = metadataDir,
      addFilesDf = addFilesDf,
      metadata = metadata,
      protocol = protocol,
      desiredNumLeaves = desiredNumLeaves,
      newLeafTracking = newLeafTracking,
      isFirstTree = readSnapshot.lastManifestCommitOpt.isEmpty)
    leafEntries match {
      case Seq(onlyLeaf) =>
        assert(onlyLeaf.manifest_info.tombstoneFilesCount == 0,
          "A full AMT rewrite must not write tombstones, got " +
            s"${onlyLeaf.manifest_info.tombstoneFilesCount}.")
        // If there is only one leaf, promote it to the root.
        val contentRoot = ContentRoot(
          path = onlyLeaf.location,
          sizeInBytes = onlyLeaf.file_size_in_bytes,
          version = contentTreeVersion,
          isIncremental = false,
          lastManifestCommitWithFullRewrite = contentTreeVersion,
          numLeaves = 0L,
          numRootEntries = onlyLeaf.record_count)
        AMTClusteredWriteResult(
          contentRoot,
          rootInfo = new AMTRootInfo(leaves = Seq.empty, cachedRootRows = None),
          numRootLiveDataEntries = onlyLeaf.manifest_info.liveFilesCount.toLong,
          numRootTombstoneDataEntries = onlyLeaf.manifest_info.tombstoneFilesCount.toLong)
      case _ =>
        // The root lists one pointer per leaf and holds no DATA entries of its own.
        val writtenRoot = writeRoot(
          spark = spark,
          fs = fs,
          hadoopConf = hadoopConf,
          tableRoot = tableRoot,
          metadata = metadata,
          protocol = protocol,
          rows = leafEntries.map(_.wrap),
          version = contentTreeVersion)
        val contentRoot = ContentRoot(
          path = writtenRoot.contentRoot.path,
          sizeInBytes = writtenRoot.contentRoot.sizeInBytes,
          version = contentTreeVersion,
          isIncremental = false,
          lastManifestCommitWithFullRewrite = contentTreeVersion,
          numLeaves = leafEntries.size.toLong,
          numRootEntries = leafEntries.size.toLong)
        AMTClusteredWriteResult(
          contentRoot,
          rootInfo = new AMTRootInfo(leafEntries, writtenRoot.cachedRootRows),
          numRootLiveDataEntries = 0L,
          numRootTombstoneDataEntries = 0L)
    }
  }


  private def writeLeavesDistributed(
      spark: SparkSession,
      hadoopConf: Configuration,
      tableRoot: Path,
      metadataDir: Path,
      addFilesDf: DataFrame,
      metadata: Metadata,
      protocol: Protocol,
      desiredNumLeaves: Int,
      newLeafTracking: NewLeafTracking,
      isFirstTree: Boolean): Seq[DataManifestEntry] = {
    import org.apache.spark.sql.delta.implicits._
    val addFilesDs = addFilesDf.as[AddFile]

    // Capture values so the closures do not reach back into the object / non-serializable Path.
    // The rewritten files already exist in the table, so their leaf entries are EXISTING.
    val dataEntryTracking = existingTrackingForDataEntry()
    val tableRootSparkPath = SparkPath.fromPath(tableRoot)
    val metadataDirSparkPath = SparkPath.fromPath(metadataDir)
    val tableRootPath = tableRootSparkPath.toPath
    // Files from before an upgrade have no snapshot IDs, so the first tree gives them its own.
    // Every file committed after that has snapshot IDs, and later trees copy them as they are.
    val treeSnapshotId = newLeafTracking.snapshotId
    val amtDs = addFilesDs.mapPartitions { iter =>
      iter.map { add =>
        require(add.baseRowId.isDefined,
          s"Cannot write AMT leaf entry without a materialized baseRowId: ${add.path}.")
        val withSnapshotIds =
          if (isFirstTree) AMTSnapshotId.assignIfMissing(add, treeSnapshotId) else add
        DataEntry.fromAddFile(withSnapshotIds, dataEntryTracking, tableRootPath).wrap
      }
    }
    val amtWithPartition = AMTPartitionValues.forWrite(amtDs.toDF(), metadata.partitionSchema)
    val amtDf = AMTContentStats.forWrite(amtWithPartition, metadata, protocol)
    val schema = AMTSingleAction.persistedSchema(metadata, protocol)
    val recordCountIdx = amtDf.schema.fieldIndex("record_count")
    val trackingIdx = amtDf.schema.fieldIndex("tracking")
    val trackingSchema = amtDf.schema("tracking").dataType.asInstanceOf[StructType]
    val sequenceNumberIdx = trackingSchema.fieldIndex("sequence_number")
    val (factory, serConf) = {
      val format = new AMTParquetFileFormat()
      val job = Job.getInstance(hadoopConf)
      val f = format.prepareWrite(spark, job, Map.empty, schema)
      (f, new SerializableConfiguration(job.getConfiguration))
    }

    val qe = amtDf.queryExecution
    SQLExecution.withNewExecutionId(qe, Some("AMT leaf checkpoint")) {
      qe.executedPlan.execute().mapPartitions { iter =>
        // Skip empty partitions (so the root never points at an empty leaf for a non-empty table).
        if (!iter.hasNext) {
          Iterator.empty
        } else {
          val conf = serConf.value
          val leafFile = FileNames.newAMTLeafManifestFile(metadataDirSparkPath.toPath)

          var entryCount = 0
          var entryRows = 0L
          var minSequenceNumber = Long.MaxValue
          val countingRows = iter.map { row =>
            entryCount += 1
            entryRows += row.getLong(recordCountIdx)
            val tracking = row.getStruct(trackingIdx, trackingSchema.length)
            require(!tracking.isNullAt(sequenceNumberIdx),
              "Cannot write an EXISTING AMT leaf entry without a materialized " +
                "tracking.sequence_number.")
            minSequenceNumber = Math.min(
              minSequenceNumber, tracking.getLong(sequenceNumberIdx))
            row
          }
          val status = Checkpoints.writeSingleFileOnExecutor(
            conf = conf,
            factory = factory,
            schema = schema,
            writePath = leafFile,
            finalPath = leafFile,
            useRename = false,
            partition = TaskContext.getPartitionId(),
            expectedNumParts = desiredNumLeaves,
            rows = countingRows
          )
          // The root pointer to this leaf is newly ADDED, even though the leaf's own DATA entries
          // are EXISTING (the referenced data files already lived in the table), so manifest_info
          // counts every entry and its rows as EXISTING.
          val (tracking, manifestInfo) = addedTrackingForLeaf(
            addedFileAndRowCount = emptyFileRowCount,
            existingFileAndRowCount = FileRowCount(entryCount, entryRows),
            deletedFileAndRowCount = emptyFileRowCount,
            replacedFileAndRowCount = emptyFileRowCount,
            modifiedFileAndRowCount = emptyFileRowCount,
            minSequenceNumber = minSequenceNumber,
            newLeafTracking = newLeafTracking)
          Iterator.single(DataManifestEntry(
            location = AMTUtils.relativizeLocation(
              tableRootSparkPath.toPath.toString, leafFile.toString),
            file_format = AMTSingleAction.FileFormatParquet,
            tracking = tracking,
            record_count = entryCount,
            file_size_in_bytes = status.length,
            manifest_info = manifestInfo))
        }
      }.collect().toSeq
    }
  }

  // Initializes a tracking envelope for a freshly written entry with the given status.
  private def initializeTracking(status: Int): Tracking = Tracking(
    status = status,
    snapshot_id = None,
    modified_snapshot_id = None,
    sequence_number = None,
    file_sequence_number = None,
    first_row_id = None,
    deleted_positions = None,
    replaced_positions = None)

  /** Tracking helpers for [[DataEntry]] */
  private[amt] def addedTrackingForDataEntry() = initializeTracking(Tracking.Status.Added)
  private[amt] def existingTrackingForDataEntry() = initializeTracking(Tracking.Status.Existing)
  private[amt] def modifiedTrackingForDataEntry() = initializeTracking(Tracking.Status.Modified)
  private[amt] def removedTrackingForDataEntry() = initializeTracking(Tracking.Status.Deleted)
  private[amt] def replacedTrackingForDataEntry() = initializeTracking(Tracking.Status.Replaced)

  /** Paired file and row tallies for a leaf's entries in one tracking-status group. */
  private[amt] case class FileRowCount(fileCount: Int, rowCount: Long)
  private[amt] val emptyFileRowCount = FileRowCount(0, 0L)

  /** Values assigned to the root pointer for a newly written leaf. */
  private[amt] case class NewLeafTracking(
      contentTreeVersion: Long,
      snapshotId: Long,
      firstRowId: Long)

  /**
   * Returns Delta's next unassigned row ID, which is the snapshot-level starting value for
   * assigning `first_row_id` to new data manifests. AMT currently materializes `first_row_id` on
   * every data entry, so no rows inherit from the manifest and all new leaves may use this same
   * starting value without advancing Delta's high watermark.
   */
  private[amt] def firstRowIdAfter(highWaterMark: Option[Long]): Long =
    Math.addExact(highWaterMark.getOrElse(RowId.MISSING_HIGH_WATER_MARK), 1L)

  /**
   * Tallies a new leaf's typed and encoded entries without decoding partition values or content
   * statistics, then builds its `(Tracking, ManifestInfo)`. Each entry contributes one
   * file and its physical `record_count` rows to its status group (ADDED, EXISTING, DELETED,
   * REPLACED, or MODIFIED). It also computes the minimum effective data sequence number over live
   * entries (ADDED, EXISTING, and MODIFIED), starting from the content tree version. A missing
   * sequence number or a leaf with no live entries therefore uses the current snapshot sequence.
   */
  private[amt] def addedTrackingForLeaf(
      newLeafTracking: NewLeafTracking,
      entries: Seq[DataEntry],
      encodedEntries: Option[AMTRows] = None): (Tracking, ManifestInfo) = {
    var addedFiles, existingFiles, deletedFiles, replacedFiles, modifiedFiles = 0
    var addedRows, existingRows, deletedRows, replacedRows, modifiedRows = 0L
    var minSequenceNumber = newLeafTracking.contentTreeVersion
    def accumulateLeafTracking(location: String, rows: Long, tracking: Tracking): Unit = {
      if (tracking.first_row_id.isEmpty) {
        throw SparkException.internalError(
          s"Cannot write AMT leaf entry without a materialized first_row_id: $location.")
      }
      if (Tracking.Status.liveEntryStatuses.contains(tracking.status)) {
        tracking.sequence_number.foreach { currentEntrySequenceNumber =>
          minSequenceNumber = Math.min(minSequenceNumber, currentEntrySequenceNumber)
        }
      }
      tracking.status match {
        case Tracking.Status.Added =>
          addedFiles += 1
          addedRows += rows
        case Tracking.Status.Existing =>
          existingFiles += 1
          existingRows += rows
        case Tracking.Status.Deleted =>
          deletedFiles += 1
          deletedRows += rows
        case Tracking.Status.Replaced =>
          replacedFiles += 1
          replacedRows += rows
        case Tracking.Status.Modified =>
          modifiedFiles += 1
          modifiedRows += rows
        case other =>
          AMTUtils.invariantCheckWithLogging(
            checkInvariant = false,
            opTypeSuffix = AMTUsageLogs.ALERT_UNEXPECTED_LEAF_TRACKING_STATUS,
            message = s"Unexpected leaf entry tracking status: $other.",
            data = Map("unknownStatus" -> other))
      }
    }
    encodedEntries.foreach { encoded =>
      val deserialize = encoderFor(entryTrackingInputEncoder.get)
        .resolveAndBind(toAttributes(encoded.schema)).createDeserializer()
      encoded.rows.foreach { row =>
        val entry = deserialize(row)
        accumulateLeafTracking(entry.location, entry.record_count, entry.tracking)
      }
    }
    entries.foreach { entry =>
      accumulateLeafTracking(entry.location, entry.record_count, entry.tracking)
    }
    addedTrackingForLeaf(
      addedFileAndRowCount = FileRowCount(addedFiles, addedRows),
      existingFileAndRowCount = FileRowCount(existingFiles, existingRows),
      deletedFileAndRowCount = FileRowCount(deletedFiles, deletedRows),
      replacedFileAndRowCount = FileRowCount(replacedFiles, replacedRows),
      modifiedFileAndRowCount = FileRowCount(modifiedFiles, modifiedRows),
      minSequenceNumber = minSequenceNumber,
      newLeafTracking = newLeafTracking)
  }

  /** Tracking + ManifestInfo for a freshly written leaf from its per-status file and row counts. */
  private[amt] def addedTrackingForLeaf(
      addedFileAndRowCount: FileRowCount,
      existingFileAndRowCount: FileRowCount,
      deletedFileAndRowCount: FileRowCount,
      replacedFileAndRowCount: FileRowCount,
      modifiedFileAndRowCount: FileRowCount,
      minSequenceNumber: Long,
      newLeafTracking: NewLeafTracking): (Tracking, ManifestInfo) = {
    val tracking = initializeTracking(Tracking.Status.Added).copy(
      snapshot_id = Some(newLeafTracking.snapshotId),
      sequence_number = Some(newLeafTracking.contentTreeVersion),
      file_sequence_number = Some(newLeafTracking.contentTreeVersion),
      first_row_id = Some(newLeafTracking.firstRowId))
    val manifestInfo = emptyManifestInfo.copy(
      added_files_count = addedFileAndRowCount.fileCount,
      existing_files_count = existingFileAndRowCount.fileCount,
      deleted_files_count = deletedFileAndRowCount.fileCount,
      replaced_files_count = replacedFileAndRowCount.fileCount,
      modified_files_count = modifiedFileAndRowCount.fileCount,
      added_rows_count = addedFileAndRowCount.rowCount,
      existing_rows_count = existingFileAndRowCount.rowCount,
      deleted_rows_count = deletedFileAndRowCount.rowCount,
      replaced_rows_count = replacedFileAndRowCount.rowCount,
      modified_rows_count = modifiedFileAndRowCount.rowCount,
      min_sequence_number = minSequenceNumber)
    (tracking, manifestInfo)
  }

  /**
   * Tracking + ManifestInfo for a carried leaf that holds no live file (its live entries are all
   * MDV-masked, or it only ever held tombstones): it decays to DELETED with its manifest_info kept
   * and per-commit CDF positions cleared, so the next AMT drops it.
   */
  private[amt] def deletedTrackingForCarriedLeaf(
      oldEntry: DataManifestEntry,
      snapshotId: Long): (Tracking, ManifestInfo) = {
    val newTracking = oldEntry.tracking.copy(
      status = Tracking.Status.Deleted,
      snapshot_id = Some(snapshotId),
      // Clear the per-commit CDF positions: the leaf is being dropped, not changed this commit, so
      // it must not contribute any deleted/replaced rows to this commit's Change Data Feed.
      deleted_positions = None,
      replaced_positions = None)
    (newTracking, oldEntry.manifest_info)
  }

  /**
   * Tracking + ManifestInfo for a leaf carried unchanged into this tree: re-emitted EXISTING with
   * its MDV kept and per-commit CDF positions cleared.
   */
  private[amt] def existingTrackingForLeaf(
      oldEntry: DataManifestEntry): (Tracking, ManifestInfo) = {
    val newTracking = oldEntry.tracking.copy(
      status = Tracking.Status.Existing,
      deleted_positions = None,
      replaced_positions = None)
    // manifest_info file/row counts are immutable (they describe the leaf as written), and its MDV
    // is unchanged here (no new masking), so carry manifest_info forward untouched.
    (newTracking, oldEntry.manifest_info)
  }

  /**
   * Tracking + ManifestInfo for a carried leaf whose MDV grew this commit: MODIFIED, with
   * `mdvPositions` accumulated into the cumulative MDV, and this commit's `deletedPositions` /
   * `replacedPositions` recorded for CDF. If all the MDV bits are set, the leaf decays to DELETED.
   */
  private[amt] def modifiedOrDeletedTrackingForLeaf(
      oldEntry: DataManifestEntry,
      mdvPositions: Seq[Int],
      deletedPositions: Seq[Int],
      replacedPositions: Seq[Int],
      snapshotId: Long): (Tracking, ManifestInfo) = {
    val mutableMdv = oldEntry.manifest_info.dv
      .map(AMTUtils.deserializeMdv).getOrElse(ManifestBitmap.fromPositions(Seq.empty))
      .toMutable
    val oldMdvCardinality = oldEntry.manifest_info.dvCardinality
    mdvPositions.foreach(mutableMdv.add)
    val cumulativeMdv = mutableMdv.toManifestBitmap
    val cumulativeMdvCardinality = cumulativeMdv.cardinality
    def bitmapOf(positions: Seq[Int]): Option[Array[Byte]] = {
      if (positions.isEmpty) None
      else Some(AMTUtils.serializeMdv(ManifestBitmap.fromPositions(positions)))
    }
    // Every masked / CDF position indexes an entry within this leaf, so no count can exceed the
    // leaf's entry count; a larger value signals a corrupt bitmap or a double-counted position.
    def assertWithinLeaf(count: Long, label: String): Unit =
      assert(count <= oldEntry.record_count,
        s"leaf ${oldEntry.location}: $label $count exceeds record_count ${oldEntry.record_count}.")
    assertWithinLeaf(cumulativeMdvCardinality, "MDV cardinality")
    assertWithinLeaf(deletedPositions.size.toLong, "deleted_positions")
    assertWithinLeaf(replacedPositions.size.toLong, "replaced_positions")
    assert(cumulativeMdvCardinality > oldMdvCardinality,
      s"leaf ${oldEntry.location}: the cumulative MDV must grow beyond " +
        s"$oldMdvCardinality, got $cumulativeMdvCardinality.")
    // A leaf whose every live entry is masked by the cumulative MDV holds no live file, so it
    // decays to DELETED rather than MODIFIED.
    val activeFiles =
      oldEntry.manifest_info.liveFilesCount.toLong - cumulativeMdvCardinality
    assert(activeFiles >= 0,
      s"leaf ${oldEntry.location}: cumulative MDV cardinality $cumulativeMdvCardinality exceeds " +
        s"live file count ${oldEntry.manifest_info.liveFilesCount}.")
    val status = if (activeFiles == 0) Tracking.Status.Deleted else Tracking.Status.Modified
    val newTracking = oldEntry.tracking.copy(
      status = status,
      snapshot_id =
        if (status == Tracking.Status.Deleted) Some(snapshotId)
        else oldEntry.tracking.snapshot_id,
      // The transaction materializing this manifest DV change owns modified_snapshot_id.
      modified_snapshot_id = Some(snapshotId),
      deleted_positions = bitmapOf(deletedPositions),
      replaced_positions = bitmapOf(replacedPositions))
    // manifest_info file/row counts are immutable; only the MDV (`dv`) grows to mask the newly
    // superseded positions. Live count is record_count - dvCardinality, and this commit's CDF
    // positions live on the tracking, not in the counts.
    val manifestInfo = withUpdatedMdv(oldEntry.manifest_info, cumulativeMdv)
    (newTracking, manifestInfo)
  }

  /**
   * Writes a single leaf parquet file (DATA entries) and returns the DataManifestEntry
   * corresponding to it.
   */
  private[amt] def writeLeaf(
      spark: SparkSession,
      fs: FileSystem,
      hadoopConf: Configuration,
      tableRoot: Path,
      metadataDir: Path,
      metadata: Metadata,
      protocol: Protocol,
      newLeafTracking: NewLeafTracking,
      entries: Seq[DataEntry],
      encodedEntries: Option[AMTRows] = None): DataManifestEntry = {
    // Validate row IDs and summarize statuses before creating the leaf file.
    val (tracking, manifestInfo) =
      addedTrackingForLeaf(newLeafTracking, entries, encodedEntries)
    val leafFile = FileNames.newAMTLeafManifestFile(metadataDir)
    val written = writeAMTParquet(
      spark, hadoopConf, leafFile, metadata, protocol, entries.map(_.wrap),
      encodedRows = encodedEntries.map { encoded =>
        DataFrameUtils.ofRows(spark, LocalRelation(toAttributes(encoded.schema), encoded.rows))
      })
    val fileSize = written.sizeInBytes.getOrElse(fs.getFileStatus(leafFile).getLen)
    // A freshly written leaf is always ADDED -- even one holding only tombstones, whose
    // manifest_info still counts the DELETED / REPLACED entries and their rows.
    DataManifestEntry(
      location = AMTUtils.relativizeLocation(tableRoot.toString, leafFile.toString),
      file_format = AMTSingleAction.FileFormatParquet,
      tracking = tracking,
      // Number of content entries the referenced leaf manifest holds.
      record_count = manifestInfo.totalFilesCount,
      file_size_in_bytes = fileSize,
      manifest_info = manifestInfo)
  }

  /**
   * Writes the root parquet file from a pre-built row set. The rows may be `DATA_MANIFEST` leaf
   * pointers, root-resident `DATA` entries, or both. Below the cache threshold, caches all
   * persisted root rows for the post-commit provider.
   */
  private[amt] def writeRoot(
      spark: SparkSession,
      fs: FileSystem,
      hadoopConf: Configuration,
      tableRoot: Path,
      metadata: Metadata,
      protocol: Protocol,
      rows: Seq[AMTSingleAction],
      version: Long,
      encodedRows: Option[DataFrame] = None,
      numEncodedRows: Int = 0): WrittenRoot = {
    val rootFile = FileNames.newAMTRootManifestFile(FileNames.amtMetadataDirPath(tableRoot))
    val written = writeAMTParquet(
      spark, hadoopConf, rootFile, metadata, protocol, rows,
      encodedRows = encodedRows,
      cacheRows = AMTUtils.shouldCacheRootRows(spark, rows.size.toLong + numEncodedRows))
    val fileSize = written.sizeInBytes.getOrElse(fs.getFileStatus(rootFile).getLen)
    WrittenRoot(
      contentRoot = ContentRoot(
        path = AMTUtils.relativizeLocation(tableRoot.toString, rootFile.toString),
        sizeInBytes = fileSize,
        version = version),
      cachedRootRows = written.cachedRows)
  }

  // Returns a copy of a carried-forward leaf's ManifestInfo with `mdv` recorded as its Manifest
  // Deletion Vector.
  private[amt] def withUpdatedMdv(base: ManifestInfo, mdv: ManifestBitmap): ManifestInfo = {
    if (mdv.isEmpty) {
      base.copy(dv = None)
    } else {
      base.copy(dv = Some(AMTUtils.serializeMdv(mdv)))
    }
  }

  private def emptyManifestInfo: ManifestInfo =
    ManifestInfo(
      format_version = AMTSingleAction.FormatVersionV4,
      added_files_count = 0,
      existing_files_count = 0,
      deleted_files_count = 0,
      replaced_files_count = 0,
      modified_files_count = 0,
      added_rows_count = 0L,
      existing_rows_count = 0L,
      deleted_rows_count = 0L,
      replaced_rows_count = 0L,
      modified_rows_count = 0L,
      // Placeholder overridden before a newly written manifest is emitted.
      min_sequence_number = 0L,
      dv = None)

  /**
   * Writes a sequence of AMTSingleActions to a Parquet file. The driver evaluates the persisted
   * rows and writes them itself, or writes them in a single-task Spark job when
   * `spark.databricks.delta.amt.writeManifestsOnDriver.enabled` is false.
   */
  private[amt] def writeAMTParquet(
      spark: SparkSession,
      hadoopConf: Configuration,
      finalPath: Path,
      metadata: Metadata,
      protocol: Protocol,
      rows: Seq[AMTSingleAction],
      encodedRows: Option[DataFrame] = None,
      cacheRows: Boolean = false): WrittenAMTParquet = {
    import org.apache.spark.sql.delta.implicits._
    val withPartition = AMTPartitionValues.forWrite(
      spark.createDataset(rows).toDF(), metadata.partitionSchema)
    val encoded = AMTContentStats.forWrite(withPartition, metadata, protocol)
    val df = encodedRows.map(encoded.unionByName(_)).getOrElse(encoded)
    val persistedSchema = AMTSingleAction.persistedSchema(metadata, protocol)
    val onDriver = spark.sessionState.conf.getConf(DeltaSQLConf.AMT_WRITE_MANIFESTS_ON_DRIVER)
    // A driver write and the root cache need the persisted rows on the driver.
    val localOpt =
      if (onDriver || cacheRows) persistedLocalRelation(df, copyRows = cacheRows) else None
    val fileSize = localOpt match {
      case Some(local) if onDriver =>
        writeParquetOnDriver(
          spark, hadoopConf, finalPath, persistedSchema, () => local.data.iterator)
      case _ =>
        Checkpoints.writeAtomicCheckpointParquetFile(
          spark = spark,
          df = localOpt.map(DataFrameUtils.ofRows(spark, _)).getOrElse(df),
          finalPath = finalPath,
          hadoopConf = hadoopConf,
          useRename = false,
          outputSchema = Some(persistedSchema),
          format = new AMTParquetFileFormat)
        None
    }
    WrittenAMTParquet(
      cachedRows = if (cacheRows) {
        localOpt.map(local => AMTRows(local.data, persistedSchema))
      } else {
        None
      },
      sizeInBytes = fileSize)
  }

  /**
   * The persisted rows of `df`, evaluated on the driver, or None if its plan does not fold to a
   * `LocalRelation`. With `copyRows`, each row is an `UnsafeRow` copy, which the root cache keeps.
   */
  private def persistedLocalRelation(df: DataFrame, copyRows: Boolean): Option[LocalRelation] = {
    val converted = AMTUtils.convertToLocalRelationFully(df.queryExecution.analyzed)
    deltaAssert(
      converted.isInstanceOf[LocalRelation],
      name = "amtManifestRowsMustFoldToLocalRelation",
      msg = s"AMT manifest rows did not fold to a LocalRelation:\n${converted.treeString}")
    converted match {
      case local: LocalRelation if copyRows =>
        val toUnsafe = UnsafeProjection.create(local.schema)
        Some(LocalRelation(local.output, local.data.map(row => toUnsafe(row).copy())))
      case local: LocalRelation => Some(local)
      case _ => None
    }
  }

  /** How many times a driver manifest write is attempted when it fails with an I/O error. */
  private val MAX_DRIVER_WRITE_ATTEMPTS = 3

  /**
   * Whether `e` is an interrupt, which ends a driver manifest write. A `SocketTimeoutException` is
   * an `InterruptedIOException`, but not an interrupt.
   */
  private def isInterrupt(e: Throwable): Boolean = e match {
    case _: SocketTimeoutException => false
    case _: InterruptedIOException | _: InterruptedException => true
    case _ => false
  }

  /**
   * Writes the rows to `path` with the Parquet writer of `AMTParquetFileFormat`. An I/O error is
   * retried with a new writer and the rows from the start. `path` is unique and no commit refers to
   * it yet, so a failed attempt closes and deletes its file. Returns the size of the written file
   * if this method looked it up.
   */
  private def writeParquetOnDriver(
      spark: SparkSession,
      hadoopConf: Configuration,
      path: Path,
      schema: StructType,
      rows: () => Iterator[InternalRow]): Option[Long] = {
    val job = Job.getInstance(hadoopConf)
    val factory = new AMTParquetFileFormat().prepareWrite(spark, job, Map.empty, schema)
    val jobTrackerId = s"amt-${UUID.randomUUID()}"
    var attempt = 0
    var firstFailure: Option[IOException] = None
    var written = false
    while (!written) {
      val attemptId = new TaskAttemptID(jobTrackerId, 0, TaskType.REDUCE, 0, attempt)
      val conf = new JobConf(job.getConfiguration)
      conf.set("mapreduce.job.id", attemptId.getJobID.toString)
      conf.set("mapreduce.task.id", attemptId.getTaskID.toString)
      conf.set("mapreduce.task.attempt.id", attemptId.toString)
      conf.setBoolean("mapreduce.task.ismap", false)
      conf.setInt("mapreduce.task.partition", 0)
      val context = new TaskAttemptContextImpl(conf, attemptId)
      var writerOpt: Option[OutputWriter] = None
      try {
        // Every storage call, including getting the file system, is inside the attempt.
        val writer = factory.newInstance(path.toString, schema, context)
        writerOpt = Some(writer)
        rows().foreach(writer.write)
        writer.close()
        written = true
      } catch {
        case t: Throwable =>
          def cleanUp(step: => Unit): Unit = try step catch {
            case e: Throwable => if (e ne t) t.addSuppressed(e)
          }
          // Parquet's memory manager holds a writer and its buffers until the writer closes. A
          // writer that Parquet aborted uploads nothing on close; any other uploads a partial file,
          // which the delete removes.
          writerOpt.foreach(writer => cleanUp(writer.close()))
          cleanUp(path.getFileSystem(hadoopConf).delete(path, false))
          // Hadoop clears the thread's interrupt flag when it throws an `InterruptedIOException`,
          // so the cleanup's failures are checked for an interrupt too.
          val interrupted = Thread.currentThread().isInterrupted ||
            (t +: t.getSuppressed.toSeq).exists(isInterrupt)
          t match {
            case e: IOException if !interrupted =>
              // A failed delete can make later creates fail with a different I/O error.
              val originalFailure = firstFailure.getOrElse(e)
              if (originalFailure ne e) originalFailure.addSuppressed(e)
              firstFailure = Some(originalFailure)
              if (attempt + 1 >= MAX_DRIVER_WRITE_ATTEMPTS) throw originalFailure
              logWarning(log"Retrying the write of AMT manifest ${MDC(DeltaLogKeys.PATH, path)} " +
                log"after attempt ${MDC(DeltaLogKeys.ATTEMPT, attempt)} failed.", t)
              attempt += 1
            case _ => throw t
          }
      }
    }
    None
  }
}
