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
import org.apache.spark.sql.delta.actions.{DomainMetadata, SetTransaction, SidecarFile, SidecarType, SingleAction}
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.FileNames
import org.apache.hadoop.fs.Path
import org.apache.hadoop.mapreduce.Job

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
 * @param numTxnsInSidecars           the set transactions the txn sidecars carry, from their
 *                                    count tags.
 * @param numDomainMetadataInSidecars the domain metadata entries the domain metadata sidecars
 *                                    carry, from their count tags.
 */
case class AMTNonContentWriteResult(
    inlineTxns: Seq[SetTransaction],
    inlineDomainMetadata: Seq[DomainMetadata],
    sidecars: Seq[SidecarFile],
    numTxnsInSidecars: Long,
    numDomainMetadataInSidecars: Long) {

  /** All set transactions of the checkpoint, inline plus sidecar. */
  def numSetTransactions: Long = inlineTxns.size + numTxnsInSidecars

  /** All domain metadata entries of the checkpoint, inline plus sidecar. */
  def numDomainMetadata: Long = inlineDomainMetadata.size + numDomainMetadataInSidecars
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
 * A spilled kind is written afresh on every manifest commit. The sidecars a later checkpoint no
 * longer references stay on storage as orphans, and so do the files of failed, retried or
 * speculative write task attempts.
 */
object AMTNonContentSidecarWriter extends DeltaLogging {
  import AMTNonContentSidecars._

  /** Whether this session writes non-content sidecars. */
  private def writeEnabled(spark: SparkSession): Boolean =
    spark.sessionState.conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_ENABLED)

  /**
   * Writes a new set of sidecars for each non-content kind that is over its threshold, and splits
   * the full post-checkpoint non-content sets into inline entries and those sidecars. With the
   * write switch off, nothing is written and everything stays inline.
   *
   * @param writeVersion   the version of the checkpoint being written, recorded in the names of
   *                       the new sidecars.
   * @param txns           every live set transaction at the checkpoint version.
   * @param domainMetadata every live domain at the checkpoint version.
   */
  def writeSidecarsIfNeeded(
      spark: SparkSession,
      deltaLog: DeltaLog,
      writeVersion: Long,
      txns: Seq[SetTransaction],
      domainMetadata: Seq[DomainMetadata]): AMTNonContentWriteResult = {
    if (!writeEnabled(spark)) {
      return AMTNonContentWriteResult(txns, domainMetadata, Seq.empty, 0L, 0L)
    }
    val conf = spark.sessionState.conf
    val txnThreshold = conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD)
    val dmThreshold =
      conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_DOMAIN_METADATA_THRESHOLD)
    val maxEntriesPerSidecar =
      conf.getConf(DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR)

    // Txn kind: every txn spills once the count is strictly above the threshold.
    val (inlineTxns, txnSidecars) = if (txns.size > txnThreshold) {
      val writtenSidecar = writeSidecars(spark, deltaLog, SidecarType.Type.Txn, writeVersion,
        txns.sortBy(_.appId).map(_.wrap).grouped(maxEntriesPerSidecar).toSeq)
      (Seq.empty[SetTransaction], writtenSidecar)
    } else {
      (txns, Seq.empty[SidecarFile])
    }

    // Domain metadata kind: the always-inline domains count towards the threshold but never
    // spill, so the spillable domains stay inline only while all domains together fit within the
    // threshold. Otherwise every spillable domain spills.
    val (spillable, alwaysInline) = domainMetadata.partition(isSpillable)
    val spillDms = spillable.nonEmpty && alwaysInline.size + spillable.size > dmThreshold
    val (inlineDms, dmSidecars) = if (spillDms) {
      val writtenSidecar = writeSidecars(spark, deltaLog, SidecarType.Type.DomainMetadata,
        writeVersion, spillable.sortBy(_.domain).map(_.wrap).grouped(maxEntriesPerSidecar).toSeq)
      (alwaysInline, writtenSidecar)
    } else {
      (domainMetadata, Seq.empty[SidecarFile])
    }

    // Every sidecar written here carries its count tag.
    def entriesIn(sidecars: Seq[SidecarFile]): Long = sidecars.flatMap(numEntries).sum
    AMTNonContentWriteResult(
      inlineTxns = inlineTxns,
      inlineDomainMetadata = inlineDms,
      sidecars = txnSidecars ++ dmSidecars,
      numTxnsInSidecars = entriesIn(txnSidecars),
      numDomainMetadataInSidecars = entriesIn(dmSidecars))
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
