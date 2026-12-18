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

package org.apache.spark.sql.delta.v2.interop

import scala.collection.JavaConverters._
import scala.jdk.OptionConverters._

import io.delta.kernel.engine.Engine
import io.delta.kernel.internal.{SnapshotImpl => KernelSnapshot}
import org.apache.spark.sql.delta.v2.kernel.KernelContext

import org.apache.spark.sql.delta.{CheckpointProvider, DeltaColumnMappingMode, DeltaErrors, DeltaLog, DeltaLogFileIndex, Snapshot, VersionChecksum}
import org.apache.spark.sql.delta.actions.{AddFile, DomainMetadata, Metadata, Protocol, RemoveFile, SingleAction}
import org.apache.spark.sql.delta.coordinatedcommits.TableCommitCoordinatorClient
import org.apache.spark.sql.delta.stats.{DeltaStatsColumnSpec, FileSizeHistogram, StatisticsCollection}
import org.apache.spark.sql.delta.v2.kernel.KernelActionUtils
import org.apache.spark.sql.delta.RowId
import org.apache.spark.sql.delta.util.JsonUtils

import com.databricks.spark.util.TagDefinition
import org.apache.hadoop.fs.Path
import org.apache.spark.sql.{DataFrame, Dataset}
import org.apache.spark.sql.catalyst.catalog.CatalogTable

/**
 * A [[Snapshot]] backed by a Delta Kernel snapshot, for the v2 Connector. It extends the V1
 * [[Snapshot]] so the existing data-skipping read path (`filesForScan`) works unchanged, reading
 * metadata / protocol / allFiles from Kernel.
 *
 * `logSegment` and `deltaLog` are both `null` -- this snapshot has no V1 log state -- so every
 * member the construction or scan path would dereference them through is overridden below. V1 state
 * reconstruction (`stateDF` etc.) is not wired to Kernel yet and throws.
 */
class DeltaV2Snapshot(
    // Typed as the internal SnapshotImpl (aliased KernelSnapshot), not the public Kernel
    // `Snapshot` interface: the decoded data path is only exposed on SnapshotImpl in the
    // OSS-published Kernel. The public io.delta.kernel.Snapshot has no `getDataPath`, and its
    // `getPath` is URL-encoded, which breaks Hadoop `Path` for table roots containing spaces.
    private val kernelSnapshot: KernelSnapshot,
    private[v2] val kernelContext: KernelContext)
    extends Snapshot(
      // toString keeps this compiling across Kernel versions: getDataPath returns String in the
      // currently pinned Kernel and io.delta.kernel.internal.fs.Path in newer Kernels.
      path = new Path(kernelSnapshot.getDataPath.toString),
      version = kernelSnapshot.getVersion,
      // A DeltaV2Snapshot must not depend on the V1 LogSegment or DeltaLog. Both are null; the
      // construction-path members that would otherwise dereference them are overridden below, so
      // the nulls are never dereferenced on the scan path.
      logSegment = null,
      deltaLog = null,
      checksumOpt = None) {
  require(kernelContext != null, "kernelContext must not be null")
  // V1 runs this check in Snapshot.init() when it loads each snapshot. Kernel checks only that it
  // supports the protocol's features, not that the protocol lists every feature that the metadata
  // makes active. It runs here rather than in init(), because init() runs inside the super
  // constructor, before `kernelSnapshot` is assigned.
  DeltaLog.assertTableFeaturesMatchMetadata(spark, protocol, metadata)


  private[this] var resolvedCatalogTableOpt: Option[CatalogTable] = None

  def this(
      kernelSnapshot: KernelSnapshot,
      kernelContext: KernelContext,
      catalogTableOpt: Option[CatalogTable]) = {
    this(kernelSnapshot, kernelContext)
    resolvedCatalogTableOpt = catalogTableOpt
  }

  private def kernelEngine: Engine = kernelContext.getDefaultEngine()

  // --- logSegment/deltaLog = null guardrail: construction-path overrides ----------------------
  // These are the members dereferenced while the super `Snapshot` constructor runs (init() and the
  // "Created snapshot" logInfo at the end of the Snapshot body), plus the eager
  // tableCommitCoordinatorClientOpt base val. They must have real, V1-storage-free implementations
  // so a DeltaV2Snapshot can be constructed.

  // Opt out of the base Snapshot invariant that requires a non-null logSegment/deltaLog: a
  // DeltaV2Snapshot has neither (see class doc).
  override protected def allowNullLogSegmentAndDeltaLog: Boolean = true

  // Kernel validated protocol + feature support when it loaded the snapshot, and the constructor
  // runs the feature-match check, so the V1 init() (which derefs the null deltaLog) is skipped.
  override protected def init(): Unit = ()

  // A DeltaV2Snapshot has no V1 commit coordinator. Override the compute hook (not the `val`, whose
  // base initializer still runs during super construction) so the lookup that derefs the null
  // deltaLog / unimplemented metadata is skipped.
  override protected def computeTableCommitCoordinatorClientOpt
      : Option[TableCommitCoordinatorClient] = None

  // The base toString references `metadata` and is evaluated eagerly by the "Created snapshot"
  // logInfo during super construction; keep it to the wired-up members only.
  override def toString: String = s"DeltaV2Snapshot(path=$path, version=$version)"

  // The Delta table id (V1 sources the same value via deltaLog.unsafeVolatileTableId). The eager
  // "Created snapshot" logInfo reads tableId during super construction, before the `kernelSnapshot`
  // field is assigned; report an empty id then, the real id afterwards.
  override protected def tableId: String = if (kernelSnapshot == null) "" else metadata.id

  // V1 seeds this from `logSegment.lastBackfilledVersionInSegment`, but it is only read on the
  // commit / coordinated-commit paths (backfill hints, table-feature downgrade), never on the
  // read path a DeltaV2Snapshot exercises. Report the uninitialized sentinel rather than reaching
  // into a LogSegment we do not have.
  override protected def initialLastKnownBackfilledVersion: Long = -1L

  // The table's data path, already known from Kernel (passed as `path`). Not edge-guarded: it
  // overrides the base Snapshot.dataPath (`deltaLog.dataPath`), which exists in OSS too and would
  // dereference the null deltaLog.
  override def dataPath: Path = path

  // The Delta log directory path, sourced from Kernel (parallels `dataPath`). Overrides the base
  // SnapshotDescriptor.logPath
  override def logPath: Path = new Path(kernelSnapshot.getLogPath.toString)

  // This snapshot has no DeltaLog from which to derive usage-log tags, so emit none.
  override def getCommonTags: Map[TagDefinition, String] = Map.empty

  // The catalog table this snapshot was resolved from, if the connector supplied one.
  def catalogTable: Option[CatalogTable] = Option(resolvedCatalogTableOpt).flatten
  // --- SnapshotDescriptor / state surface ----------------------------------------------------

  override lazy val metadata: Metadata =
    KernelActionUtils.metadataFromKernel(kernelSnapshot.getMetadata)

  override lazy val protocol: Protocol =
    KernelActionUtils.protocolFromKernel(kernelSnapshot.getProtocol)

  override def getRowTrackingHighWaterMark(): Option[Long] = {
    kernelSnapshot.getDomainMetadata("delta.rowTracking").toScala.map { configuration =>
      JsonUtils.fromJson[RowId.RowTrackingMetadataDomain](configuration).rowIdHighWaterMark
    }
  }

  override def columnMappingMode: DeltaColumnMappingMode = metadata.columnMappingMode

  override def numOfFiles: Long = numOfFilesIfKnown.getOrElse(allFiles.count())

  override protected[delta] def numOfFilesIfKnown: Option[Long] = {
    None
  }

  /**
   * Table size in bytes from CRC when present; None otherwise.
   */
  override protected[delta] def sizeInBytesIfKnown: Option[Long] = {
    kernelSnapshot.getCurrentCrcInfo.toScala.map(_.getTableSizeBytes)
  }

  // No V1 commit-file index; not used by the Kernel scan path.
  override protected[delta] lazy val deltaFileIndexOpt: Option[DeltaLogFileIndex] = unimplemented

  // No V1 checkpoint provider; not used by the Kernel scan path.
  override lazy val checkpointProvider: CheckpointProvider = unimplemented

  /**
   * No V1 commit-file index or checkpoint provider, so these V1 commit-file/checkpoint sizes are
   * not applicable. -1 is the "did not collect this stat" sentinel.
   */
  override def deltaFileSizeInBytes(): Long = -1L
  override def checkpointSizeInBytes(): Long = -1L

  // V1 reads these from logSegment; report zero.
  override def numDeltaFiles: Long = 0L
  override def totalDeltaFilesByteSize: Long = 0L

  // Commit timestamp of this snapshot's version, sourced from Kernel: the ICT when in-commit
  // timestamps are enabled, otherwise the commit file's modification time -- the same semantics as
  // the V1 `getInCommitTimestampOpt.getOrElse(logSegment.lastCommitFileModificationTimestamp)`,
  // which a DeltaV2Snapshot cannot use directly because it has no V1 LogSegment.
  override def timestamp: Long = kernelSnapshot.getTimestamp(kernelEngine)

  def getLatestTransactionVersion(
      appId: String): java.util.OptionalLong = {
    val result = kernelSnapshot
      .getLatestTransactionVersion(kernelEngine, appId)
    if (result.isPresent) {
      java.util.OptionalLong.of(result.get)
    } else {
      java.util.OptionalLong.empty()
    }
  }

  // --- Files surfaced via Kernel scan ---------------------------------------------------------

  override lazy val allFiles: Dataset[AddFile] =
    KernelSnapshotUtils.buildAllFiles(kernelSnapshot, spark, kernelEngine)

  /**
   * Fails with DELTA_STREAMING_INITIAL_SNAPSHOT_TOO_LARGE when this snapshot has more than
   * `maxFiles` files. A V2 stream calls it before it reads its initial snapshot, because
   * [[allFiles]] collects every file on the driver.
   */
  private[v2] def failIfMoreFilesThan(maxFiles: Int): Unit =
    KernelSnapshotUtils.failIfMoreFilesThan(kernelSnapshot, kernelEngine, maxFiles)

  // --- StatisticsCollection ------------------------------------------------------------------

  override lazy val statsColumnSpec: DeltaStatsColumnSpec =
    StatisticsCollection.configuredDeltaStatsColumnSpec(metadata)

  /**
   * Table size in bytes, served from the Kernel CRC when known. Returns the -1 "did not collect
   * this stat" sentinel.
   */
  override lazy val sizeInBytes: Long = sizeInBytesIfKnown.getOrElse(-1L)

  /**
   * File-size histogram, served from the Kernel CRC when known and gated by
   * [[fileSizeHistogramEnabled]]. Returns None when the config is disabled or the CRC has no
   * histogram.
   */
  override lazy val fileSizeHistogram: Option[FileSizeHistogram] =
    if (fileSizeHistogramEnabled) {
      kernelSnapshot.getCurrentCrcInfo.toScala
        .flatMap(_.getFileSizeHistogram.toScala)
        .map { bins =>
          val result = bins.captureFileSizeHistogramResult()
          FileSizeHistogram(
            sortedBinBoundaries = result.getSortedBinBoundaries.toIndexedSeq,
            fileCounts = result.getFileCounts,
            totalBytes = result.getTotalBytes)
        }
    } else {
      None
    }

  override lazy val domainMetadata: Seq[DomainMetadata] =
    kernelSnapshot.getActiveDomainMetadataMap.asScala.map { case (domain, kernelDomainMetadata) =>
      DomainMetadata(domain, kernelDomainMetadata.getConfiguration, kernelDomainMetadata.isRemoved)
    }.toSeq

  // Kernel serves domain metadata without V1 state reconstruction, so it is always known.
  override protected[delta] def domainMetadatasIfKnown: Option[Seq[DomainMetadata]] =
    Some(domainMetadata)

  // --- ValidateChecksum: Kernel has no V1 checksum to validate; no-op ------------------------
  override def validateChecksum(contextInfo: Map[String, String]): Boolean = true

  // --- V1 state-reconstruction paths: not yet used --------------------------------------------
  // The DeltaV2 read path sources its files from Kernel (`allFiles`), not from V1 log-replay state
  // reconstruction, so these members are not exercised by the data-skipping path today. They throw
  // (rather than return empty V1 state) so that an unmigrated caller which does reach one fails
  // loudly instead of silently reading wrong data.
  override def stateDF: DataFrame = unimplemented
  override def stateDS: Dataset[SingleAction] = unimplemented
  override def tombstones: Dataset[RemoveFile] = unimplemented
  override def computeChecksum: VersionChecksum = unimplemented

  private def unimplemented: Nothing =
    throw new UnsupportedOperationException(
      "DeltaV2 unsupported operation: this member is not yet supported on a Kernel-backed " +
        "DeltaV2Snapshot")
}

object DeltaV2Snapshot {

  /**
   * Compares table identity and version, without implying identical log segments or cached state.
   */
  private[v2] def sameTableVersion(left: Snapshot, right: Snapshot): Boolean =
    left.dataPath.toString == right.dataPath.toString &&
      left.version == right.version &&
      left.metadata.id == right.metadata.id

  /**
   * Returns the Kernel snapshot wrapped by a Kernel-backed V1 snapshot facade.
   *
   * Temporary: this accessor exists for code paths that still consume Kernel's SnapshotImpl
   * directly and will be removed once those consumers are migrated to DSv1-level APIs.
   */
  def getKernelSnapshot(snapshot: Snapshot): KernelSnapshot = {
    if (snapshot == null) {
      throw DeltaErrors.deltaV2InvalidSnapshot("snapshot is null")
    }
    snapshot match {
      case deltaV2Snapshot: DeltaV2Snapshot => deltaV2Snapshot.kernelSnapshot
      case other =>
        throw DeltaErrors.deltaV2InvalidSnapshot(
          s"Expected a DeltaV2Snapshot, but found ${other.getClass.getName}")
    }
  }

}
