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

package org.apache.spark.sql.delta.files

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.mapreduce.TaskAttemptContext

import org.apache.spark.internal.io.FileCommitProtocol
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.delta.DeltaConfigs
import org.apache.spark.sql.delta.files.DeltaFileFormatWriter.PartitionedTaskAttemptContextImpl
import org.apache.spark.sql.delta.shims.VariantShreddingShims
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.execution.datasources.{BaseDynamicPartitionDataWriter, DynamicPartitionDataConcurrentWriter, DynamicPartitionDataSingleWriter, EmptyDirectoryDataWriter, FileFormatDataWriter, FileFormatWriter, SingleDirectoryDataWriter, WriteJobDescription}
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.TimestampType

trait VariantStatsReleaseCurrentWriter { self: FileFormatDataWriter =>
  protected def deltaHadoopConf: Configuration

  override protected def releaseCurrentWriter(): Unit = {
    if (currentWriter != null) {
      try {
        currentWriter.close()
        val conf = SQLConf.get
        val enableVariantShredding =
          deltaHadoopConf.getBoolean(DeltaConfigs.ENABLE_VARIANT_SHREDDING.key, false)
        val writeShreddingEnabled =
          conf.getConfString("spark.sql.variant.writeShredding.enabled", "true").toBoolean
        val parseFooterForVariantStats =
          conf.getConf(DeltaSQLConf.PARSE_FOOTER_FOR_VARIANT_DATA_SKIPPING_STATS)
        if (enableVariantShredding && writeShreddingEnabled && parseFooterForVariantStats) {
          VariantShreddingShims.extractAndInjectVariantStats(
            currentWriter,
            statsTrackers,
            parquetRebaseModeInRead = conf.getConf(SQLConf.PARQUET_REBASE_MODE_IN_READ).toString,
            hadoopConf = deltaHadoopConf)
        }
        statsTrackers.foreach(_.closeFile(currentWriter.path()))
      } finally {
        currentWriter = null
      }
    }
  }
}

/**
 * Passes the timestamp partition values of each new file to [[DelayedCommitProtocol]] through the
 * task context, because the commit protocol API only carries the partition directory name.
 */
trait TimestampPartitionValuesInTaskContext extends BaseDynamicPartitionDataWriter {
  protected def writeJobDescription: WriteJobDescription
  protected def deltaTaskAttemptContext: TaskAttemptContext

  override protected def renewCurrentWriter(
      partitionValues: Option[InternalRow],
      bucketId: Option[Int],
      closeCurrentWriter: Boolean): Unit = {
    deltaTaskAttemptContext match {
      case context: PartitionedTaskAttemptContextImpl =>
        context.timestampPartitionValues = partitionValues.map { row =>
          writeJobDescription.partitionColumns.zipWithIndex.collect {
            case (column, i) if column.dataType == TimestampType && !row.isNullAt(i) =>
              column.name -> row.getLong(i)
          }.toMap
        }.getOrElse(Map.empty)
      case _ =>
    }
    super.renewCurrentWriter(partitionValues, bucketId, closeCurrentWriter)
  }
}

class DeltaEmptyDirectoryDataWriter(
    description: WriteJobDescription,
    taskAttemptContext: TaskAttemptContext,
    committer: FileCommitProtocol,
    customMetrics: Map[String, SQLMetric] = Map.empty)
  extends EmptyDirectoryDataWriter(description, taskAttemptContext, committer, customMetrics)
  with VariantStatsReleaseCurrentWriter {
  override protected val deltaHadoopConf: Configuration = taskAttemptContext.getConfiguration
}

class DeltaSingleDirectoryDataWriter(
    description: WriteJobDescription,
    taskAttemptContext: TaskAttemptContext,
    committer: FileCommitProtocol,
    customMetrics: Map[String, SQLMetric] = Map.empty)
  extends SingleDirectoryDataWriter(description, taskAttemptContext, committer, customMetrics)
  with VariantStatsReleaseCurrentWriter {
  override protected val deltaHadoopConf: Configuration = taskAttemptContext.getConfiguration
}

class DeltaDynamicPartitionDataSingleWriter(
    description: WriteJobDescription,
    taskAttemptContext: TaskAttemptContext,
    committer: FileCommitProtocol,
    customMetrics: Map[String, SQLMetric] = Map.empty)
  extends DynamicPartitionDataSingleWriter(
    description, taskAttemptContext, committer, customMetrics)
  with VariantStatsReleaseCurrentWriter
  with TimestampPartitionValuesInTaskContext {
  override protected val deltaHadoopConf: Configuration = taskAttemptContext.getConfiguration
  override protected def writeJobDescription: WriteJobDescription = description
  override protected def deltaTaskAttemptContext: TaskAttemptContext = taskAttemptContext
}

class DeltaDynamicPartitionDataConcurrentWriter(
    description: WriteJobDescription,
    taskAttemptContext: TaskAttemptContext,
    committer: FileCommitProtocol,
    concurrentOutputWriterSpec: FileFormatWriter.ConcurrentOutputWriterSpec,
    customMetrics: Map[String, SQLMetric] = Map.empty)
  extends DynamicPartitionDataConcurrentWriter(
    description, taskAttemptContext, committer, concurrentOutputWriterSpec, customMetrics)
  with VariantStatsReleaseCurrentWriter
  with TimestampPartitionValuesInTaskContext {
  override protected val deltaHadoopConf: Configuration = taskAttemptContext.getConfiguration
  override protected def writeJobDescription: WriteJobDescription = description
  override protected def deltaTaskAttemptContext: TaskAttemptContext = taskAttemptContext
}
