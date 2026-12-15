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

package org.apache.spark.sql.delta.amt

import java.util.UUID

import org.apache.spark.sql.delta.{Checkpoints, DeltaLog}
import org.apache.spark.sql.delta.actions.{Action, DomainMetadata, Protocol, SetTransaction, SidecarFile, SidecarType, SingleAction}
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.FileNames
import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.Job

import org.apache.spark.SparkException
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.functions.col
import org.apache.spark.util.SerializableConfiguration

/**
 * The non-content part of an AMT checkpoint as
 * [[AMTNonContentSidecarWriter.writeSidecarsIfNeeded]] returns it: the entries that stay inline
 * and the typed sidecars that carry the rest.
 *
 * @param inlineTxns                  the set transactions carried on the checkpoint action.
 * @param inlineDomainMetadata        the domain metadata carried on the checkpoint action.
 * @param sidecars                    the non-content sidecars the checkpoint references.
 * @param metrics                     the entries the sidecars carry and the sidecars written and
 *                                    reused by this write.
 */
case class AMTNonContentWriteResult(
    inlineTxns: Seq[SetTransaction],
    inlineDomainMetadata: Seq[DomainMetadata],
    sidecars: Seq[SidecarFile],
    metrics: AMTNonContentSidecarMetrics) {

  /** All set transactions of the checkpoint, inline plus sidecar. */
  def numSetTransactions: Long = inlineTxns.size + metrics.numTxnsInSidecars

  /** All domain metadata entries of the checkpoint, inline plus sidecar. */
  def numDomainMetadata: Long = inlineDomainMetadata.size + metrics.numDomainMetadataInSidecars

  /** The set transactions carried inline on the checkpoint action. */
  def numInlineSetTransactions: Long = inlineTxns.size

  /** The txn sidecars the checkpoint references, written plus reused. */
  def numSetTransactionSidecars: Int =
    AMTNonContentSidecars.sidecarsOfType(sidecars, SidecarType.Type.Txn).size

  /**
   * The inline domains that always stay inline, as
   * [[AMTNonContentSidecars.isAlwaysInlineDomain]] defines them.
   */
  def numAlwaysInlineDomainMetadata: Long =
    inlineDomainMetadata.count(dm => AMTNonContentSidecars.isAlwaysInlineDomain(dm.domain))

  /** The inline domains that are not always inline, that is spillable ones kept inline. */
  def numInlineOtherDomainMetadata: Long =
    inlineDomainMetadata.size - numAlwaysInlineDomainMetadata

  /** The domain metadata sidecars the checkpoint references, written plus reused. */
  def numDomainMetadataSidecars: Int =
    AMTNonContentSidecars.sidecarsOfType(sidecars, SidecarType.Type.DomainMetadata).size
}

/**
 * The non-content sidecars of one AMT checkpoint write, as reported in [[SingleAMTWriteMetrics]].
 *
 * @param numTxnsInSidecars                the set transactions the txn sidecars carry, from their
 *                                         count tags.
 * @param numDomainMetadataInSidecars      the domain metadata entries the domain metadata
 *                                         sidecars carry, from their count tags.
 * @param numTxnSidecarsWritten            the txn sidecars this write created.
 * @param numTxnSidecarsReused             the old checkpoint's txn sidecars this write
 *                                         references again unread.
 * @param numDomainMetadataSidecarsWritten the domain metadata sidecars this write created.
 * @param numDomainMetadataSidecarsReused  the old checkpoint's domain metadata sidecars this
 *                                         write references again unread.
 * @param nonContentSidecarSizeInBytes     the total size of the non-content sidecars the new
 *                                         checkpoint references, written plus reused.
 */
case class AMTNonContentSidecarMetrics(
    numTxnsInSidecars: Long,
    numDomainMetadataInSidecars: Long,
    numTxnSidecarsWritten: Int,
    numTxnSidecarsReused: Int,
    numDomainMetadataSidecarsWritten: Int,
    numDomainMetadataSidecarsReused: Int,
    nonContentSidecarSizeInBytes: Long)

object AMTNonContentSidecarMetrics {
  /** No non-content sidecar written or referenced. */
  val none: AMTNonContentSidecarMetrics = AMTNonContentSidecarMetrics(0L, 0L, 0, 0, 0, 0, 0L)
}

object AMTNonContentWriteResult {
  /** Keeps every set transaction and every domain inline, with no sidecars. */
  def allInline(
      txns: Seq[SetTransaction],
      domainMetadata: Seq[DomainMetadata]): AMTNonContentWriteResult =
    AMTNonContentWriteResult(
      inlineTxns = txns,
      inlineDomainMetadata = domainMetadata,
      sidecars = Seq.empty,
      metrics = AMTNonContentSidecarMetrics.none)
}

/**
 * A plan describing whether to reuse old non-content metadata sidecars or not, as decided by
 * [[AMTNonContentSidecarWriter.planReuse]]. None for a kind means that the kind is recomputed
 * from its full set and written afresh.
 *
 * @param reusedTxnSidecars            the old checkpoint's txn sidecars to reference again.
 * @param reusedDomainMetadataSidecars the old checkpoint's domain metadata sidecars to reference
 *                                     again.
 */
case class AMTNonContentSidecarReusePlan(
    reusedTxnSidecars: Option[Seq[SidecarFile]],
    reusedDomainMetadataSidecars: Option[Seq[SidecarFile]])

object AMTNonContentSidecarReusePlan {
  /** Recomputes both kinds. */
  val none: AMTNonContentSidecarReusePlan =
    AMTNonContentSidecarReusePlan(reusedTxnSidecars = None, reusedDomainMetadataSidecars = None)
}

/**
 * Writes the non-content sidecars of an AMT checkpoint (see [[AMTNonContentSidecars]]).
 *
 * Write policy, decided per kind on every manifest commit from the live set (no stored state),
 * when [[DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED]] is on:
 *  - txn: more than [[DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD]] live set transactions
 *    move every set transaction into sidecars; otherwise all stay inline.
 *  - domain metadata: the always-inline domains (see
 *    [[AMTNonContentSidecars.isAlwaysInlineDomain]]) always stay inline but count towards
 *    [[DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_DOMAIN_METADATA_THRESHOLD]]. While all live domains,
 *    always-inline plus spillable, are at most the threshold, all stay inline; above it, every
 *    spillable domain moves into sidecars. With a threshold of 100, 90 always-inline domains
 *    leave room for 10 spillable ones inline, and 100 or more leave room for none.
 *  - each sidecar holds at most [[DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR]]
 *    entries, sorted by key, and records its entry count in the
 *    [[AMTNonContentSidecars.NUM_ENTRIES_TAG]] tag. A sidecar holds only the action column of its
 *    type, and is named `<type>-v<writeVersion>-<uuid>.parquet` by the task attempt that writes
 *    it.
 *
 * A spilled kind is written afresh on every manifest commit, with one exception: an incremental
 * write reuses the old checkpoint's sidecars of a kind that did not change (see [[planReuse]]).
 * Full rewrites never reuse sidecars. Sidecars that no checkpoint references anymore stay on
 * storage as orphans, and so do the files of failed, retried or speculative write task attempts.
 */
object AMTNonContentSidecarWriter extends DeltaLogging {
  import AMTNonContentSidecars._

  /** Whether this session writes non-content sidecars. */
  private def writeEnabled(spark: SparkSession): Boolean =
    spark.sessionState.conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED)

  /** The per-kind thresholds and the per-sidecar cap of the session's sidecar write confs. */
  private case class SidecarLimits(
      txnThreshold: Int,
      domainMetadataThreshold: Int,
      maxEntriesPerSidecar: Int)

  private def sidecarLimits(spark: SparkSession): SidecarLimits = {
    val conf = spark.sessionState.conf
    SidecarLimits(
      txnThreshold = conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD),
      domainMetadataThreshold =
        conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_DOMAIN_METADATA_THRESHOLD),
      maxEntriesPerSidecar =
        conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR))
  }

  /**
   * Decides whether to reuse old non-content metadata sidecars or not. `newActions` are the
   * actions of the window commits plus this commit.
   * `txn` sidecars are reused only when:
   *  - the sidecar write switch is on;
   *  - no [[SetTransaction]] appears in `newActions`;
   *  - the old checkpoint has txn sidecars and no set transaction inline;
   *  - every old txn sidecar has a count tag, the counts add up to more than the current txn
   *    threshold, and no count is above the current per-sidecar cap.
   * `domainMetadata` sidecars are reused only when:
   *  - the sidecar write switch is on;
   *  - no [[DomainMetadata]] of a spillable domain, removals included, appears in `newActions`
   *    (always-inline domains do not count);
   *  - the old checkpoint has domain metadata sidecars and no spillable domain inline;
   *  - every old domain metadata sidecar has a count tag, the counts add up to more than the
   *    current domain metadata threshold, and no count is above the current per-sidecar cap.
   * A kind that is not reused is recomputed: its old sidecars are read and it is written afresh.
   *
   * A reused txn kind keeps any txn that expired since the old checkpoint; readers drop expired
   * txns when they read them, and the next rewrite of the kind prunes them.
   */
  def planReuse(
      spark: SparkSession,
      oldAMT: BaseAMTActionsResult,
      newActions: Iterator[Action]): AMTNonContentSidecarReusePlan = {
    if (!writeEnabled(spark)) return AMTNonContentSidecarReusePlan.none
    var txnChanged = false
    var domainMetadataChanged = false
    newActions.foreach {
      case _: SetTransaction => txnChanged = true
      case dm: DomainMetadata if isSpillable(dm) => domainMetadataChanged = true
      case _ =>
    }
    val limits = sidecarLimits(spark)
    def reusable(
        sidecarType: String,
        changed: Boolean,
        nothingInline: Boolean,
        threshold: Int): Option[Seq[SidecarFile]] = {
      val oldSidecars = sidecarsOfType(oldAMT.nonContentSidecars, sidecarType)
      val oldSidecarCounts = oldSidecars.map(numEntries)
      val reuse = !changed && nothingInline && oldSidecars.nonEmpty &&
        oldSidecarCounts.forall(_.isDefined) && oldSidecarCounts.flatten.sum > threshold &&
        oldSidecarCounts.flatten.forall(_ <= limits.maxEntriesPerSidecar)
      if (reuse) Some(oldSidecars) else None
    }
    AMTNonContentSidecarReusePlan(
      reusedTxnSidecars = reusable(
        SidecarType.Type.Txn,
        changed = txnChanged,
        nothingInline = oldAMT.inlineSetTransactions.isEmpty,
        threshold = limits.txnThreshold),
      reusedDomainMetadataSidecars = reusable(
        SidecarType.Type.DomainMetadata,
        changed = domainMetadataChanged,
        nothingInline = !oldAMT.inlineDomainMetadatas.exists(isSpillable),
        threshold = limits.domainMetadataThreshold))
  }

  /** Whether the txn kind spills: every txn moves into sidecars above the threshold. */
  private def spillsTxns(txns: Seq[SetTransaction], txnThreshold: Int): Boolean =
    txns.size > txnThreshold

  /**
   * Whether the domain metadata kind spills: the spillable domains move into sidecars when all
   * domains together, always-inline ones included, are above the threshold.
   */
  private def spillsDomainMetadata(
      domainMetadata: Seq[DomainMetadata], domainMetadataThreshold: Int): Boolean =
    domainMetadata.exists(isSpillable) && domainMetadata.size > domainMetadataThreshold

  /**
   * Whether a table with `protocol` may write non-content sidecars. PrPr tables
   * (adaptiveMetadata-preview) may not, as older releases have no read support for them.
   */
  private def protocolAllowsSidecars(protocol: Protocol): Boolean =
    AMTUtils.amtSupported(protocol, isPreviewCompatible = false)

  /**
   * Whether [[writeSidecarsIfNeeded]] with the same arguments writes any new sidecar. It does
   * not for a table without the adaptiveMetadata-dev feature, when the sidecar write switch is
   * off, or when every kind stays inline or is reused.
   */
  def writesAnySidecar(
      spark: SparkSession,
      protocol: Protocol,
      txns: Seq[SetTransaction],
      domainMetadata: Seq[DomainMetadata],
      reusePlan: AMTNonContentSidecarReusePlan): Boolean = {
    protocolAllowsSidecars(protocol) && writeEnabled(spark) && {
      val limits = sidecarLimits(spark)
      (reusePlan.reusedTxnSidecars.isEmpty && spillsTxns(txns, limits.txnThreshold)) ||
        (reusePlan.reusedDomainMetadataSidecars.isEmpty &&
          spillsDomainMetadata(domainMetadata, limits.domainMetadataThreshold))
    }
  }

  /**
   * Splits the full post-checkpoint non-content sets into inline entries and sidecars.
   *
   * @param protocol       the protocol of the table at `writeVersion`.
   * @param writeVersion   the version of the checkpoint being written, recorded in the names of
   *                       the new sidecars.
   * @param txns           all live set transactions at the checkpoint version. Empty when the
   *                       txn sidecars are reused.
   * @param domainMetadata all live domains at the checkpoint version. Only the always-inline
   *                       domains when the domain metadata sidecars are reused.
   * @param reusePlan      the kinds whose old sidecars are referenced again unread.
   */
  def writeSidecarsIfNeeded(
      spark: SparkSession,
      deltaLog: DeltaLog,
      protocol: Protocol,
      writeVersion: Long,
      txns: Seq[SetTransaction],
      domainMetadata: Seq[DomainMetadata],
      reusePlan: AMTNonContentSidecarReusePlan = AMTNonContentSidecarReusePlan.none)
      : AMTNonContentWriteResult = {
    // Non-content sidecars are not written for PrPr tables (adaptiveMetadata-preview), as older
    // releases have no read support for them.
    if (!protocolAllowsSidecars(protocol)) {
      // A reused kind is not read, so its entries are not in txns or domainMetadata: keeping them
      // inline would drop them.
      if (reusePlan != AMTNonContentSidecarReusePlan.none) {
        throw SparkException.internalError("Non-content sidecars can be reused only on tables " +
          "with the adaptiveMetadata-dev feature.")
      }
      return AMTNonContentWriteResult.allInline(txns, domainMetadata)
    }
    if (!writeEnabled(spark)) {
      if (reusePlan != AMTNonContentSidecarReusePlan.none) {
        throw SparkException.internalError(
          "Non-content sidecars can be reused only when the sidecar write switch is on.")
      }
      return AMTNonContentWriteResult.allInline(txns, domainMetadata)
    }
    val SidecarLimits(txnThreshold, dmThreshold, maxEntriesPerSidecar) = sidecarLimits(spark)

    // Txn kind: a reused kind keeps its old sidecars; otherwise every txn spills once the count
    // is strictly above the threshold.
    val (inlineTxns, txnSidecars) = reusePlan.reusedTxnSidecars match {
      case Some(reused) =>
        if (txns.nonEmpty) {
          throw SparkException.internalError(
            "A reused txn kind must not carry set transactions inline.")
        }
        (txns, reused)
      case None if spillsTxns(txns, txnThreshold) =>
        val writtenSidecar = writeSidecars(spark, deltaLog, SidecarType.Type.Txn, writeVersion,
          txns.sortBy(_.appId).map(_.wrap).grouped(maxEntriesPerSidecar).toSeq)
        (Seq.empty[SetTransaction], writtenSidecar)
      case None => (txns, Seq.empty[SidecarFile])
    }

    // Domain metadata kind: a reused kind keeps its old sidecars. Otherwise the always-inline
    // domains count towards the threshold but never spill, so the spillable domains stay inline
    // only while all domains together fit within the threshold, and else every spillable domain
    // spills.
    val (inlineDms, dmSidecars) = reusePlan.reusedDomainMetadataSidecars match {
      case Some(reused) =>
        // planReuse requires that no spillable domain is inline and that none changed, so only
        // always-inline domains can be here.
        if (domainMetadata.exists(isSpillable)) {
          throw SparkException.internalError(
            "A reused domain metadata kind must not carry spillable domains inline.")
        }
        (domainMetadata, reused)
      case None =>
        val (spillable, alwaysInline) = domainMetadata.partition(isSpillable)
        if (spillsDomainMetadata(domainMetadata, dmThreshold)) {
          val writtenSidecar = writeSidecars(spark, deltaLog, SidecarType.Type.DomainMetadata,
            writeVersion,
            spillable.sortBy(_.domain).map(_.wrap).grouped(maxEntriesPerSidecar).toSeq)
          (alwaysInline, writtenSidecar)
        } else {
          (domainMetadata, Seq.empty[SidecarFile])
        }
    }

    // Every referenced sidecar carries its count tag: written ones by this writer, reused ones
    // because planReuse requires it.
    def entriesIn(sidecars: Seq[SidecarFile]): Long = sidecars.flatMap(numEntries).sum
    // A kind either references its old sidecars alone or writes all of its sidecars afresh.
    val numTxnSidecarsReused = reusePlan.reusedTxnSidecars.map(_.size).getOrElse(0)
    val numDmSidecarsReused = reusePlan.reusedDomainMetadataSidecars.map(_.size).getOrElse(0)
    val sidecars = txnSidecars ++ dmSidecars
    AMTNonContentWriteResult(
      inlineTxns = inlineTxns,
      inlineDomainMetadata = inlineDms,
      sidecars = sidecars,
      metrics = AMTNonContentSidecarMetrics(
        numTxnsInSidecars = entriesIn(txnSidecars),
        numDomainMetadataInSidecars = entriesIn(dmSidecars),
        numTxnSidecarsWritten = txnSidecars.size - numTxnSidecarsReused,
        numTxnSidecarsReused = numTxnSidecarsReused,
        numDomainMetadataSidecarsWritten = dmSidecars.size - numDmSidecarsReused,
        numDomainMetadataSidecarsReused = numDmSidecarsReused,
        nonContentSidecarSizeInBytes = sidecars.map(_.sizeInBytes).sum))
  }

  /**
   * Writes one sidecar of `sidecarType` per chunk in a single Spark job, one partition per chunk,
   * and returns their typed references built from the file statuses the job returns.
   */
  private def writeSidecars(
      spark: SparkSession,
      deltaLog: DeltaLog,
      sidecarType: String,
      writeVersion: Long,
      chunks: Seq[Seq[SingleAction]]): Seq[SidecarFile] = {
    if (chunks.isEmpty) return Seq.empty
    import org.apache.spark.sql.delta.implicits._
    val hadoopConf = deltaLog.newDeltaHadoopConf()
    val column = singleActionColumnName(sidecarType)
    // Only the column of the sidecar type is written; readers project the full log schema and
    // see the other action columns as null.
    val toRows = (chunk: Seq[SingleAction]) =>
      spark.createDataset(chunk).toDF().select(col(column))
    val schema = toRows(chunks.head.take(1)).schema.asNullable
    // The chunks are already on the driver; convert them to rows locally (a local relation is
    // collected without a job) so that the single write job gets exactly one chunk per task.
    val rowChunks: Seq[Seq[InternalRow]] = chunks.map { chunk =>
      toRows(chunk).queryExecution.executedPlan.executeCollect().map(_.copy()).toSeq
    }
    val job = Job.getInstance(hadoopConf)
    val factory = new ParquetFileFormat().prepareWrite(spark, job, Map.empty, schema)
    val serConf = new SerializableConfiguration(job.getConfiguration)
    val sidecarDir = SparkPath.fromPath(FileNames.sidecarDirPath(deltaLog.logPath))
    val numChunks = rowChunks.size
    val written = spark.sparkContext
      .parallelize(rowChunks, numChunks)
      .mapPartitionsWithIndex { (partition, iter) =>
        iter.map { rows =>
          // Each task attempt picks its own file name, so a failed, retried or speculative
          // attempt never shares a path with the attempt whose file this job returns. That
          // makes a direct write safe: only a completed file is ever referenced, and the files
          // of other attempts are unreferenced orphans.
          val fileName = s"$sidecarType-v$writeVersion-${UUID.randomUUID()}.parquet"
          val finalPath = new Path(sidecarDir.toPath, fileName)
          val status = Checkpoints.writeSingleFileOnExecutor(
            conf = serConf.value,
            factory = factory,
            schema = schema,
            writePath = finalPath,
            finalPath = finalPath,
            useRename = false,
            partition = partition,
            expectedNumParts = numChunks,
            rows = rows.iterator,
            runWriteInNewThreadOnGCS = true)
          (status, rows.size)
        }
      }
      .collect()
      .toSeq
    written.map { case (status, numRows) =>
      SidecarFile(
        path = status.getHadoopPath.getName,
        sizeInBytes = status.length,
        modificationTime = status.modificationTime,
        tags = Map(NUM_ENTRIES_TAG -> numRows.toString),
        `type` = Some(sidecarType))
    }
  }
}
