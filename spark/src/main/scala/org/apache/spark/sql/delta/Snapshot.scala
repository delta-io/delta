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

// scalastyle:off import.ordering.noEmptyLine
import java.util.{Locale, TimeZone}

import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.util.Try

import com.databricks.spark.util.TagDefinition
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.actions.Action.logSchema
import org.apache.spark.sql.delta.amt.{AMTCheckpointProvider, AMTCheckpointProviderBase, AMTUsageLogs, AMTUtils}
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.coordinatedcommits.{CatalogManagedTableUtils, CommitCoordinatorClient, CommitCoordinatorProvider, CoordinatedCommitsUsageLogs, CoordinatedCommitsUtils, TableCommitCoordinatorClient}
import org.apache.spark.sql.delta.expressions.EncodeNestedVariantAsZ85String
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.{DeltaLogging, DeltaLoggingProvider}
import org.apache.spark.sql.delta.schema.SchemaUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.DataSkippingReader
import org.apache.spark.sql.delta.stats.DataSkippingReaderConf
import org.apache.spark.sql.delta.stats.DeletedRecordCountsHistogram
import org.apache.spark.sql.delta.stats.DeltaStatsColumnSpec
import org.apache.spark.sql.delta.stats.StatisticsCollection
import org.apache.spark.sql.delta.util.{Utils => DeltaUtils}
import org.apache.spark.sql.delta.util.DeltaCommitFileProvider
import org.apache.spark.sql.delta.util.FileNames
import org.apache.spark.sql.delta.util.StateCache
import org.apache.spark.sql.util.ScalaExtensions._
import io.delta.storage.commit.CommitCoordinatorClient
import org.apache.hadoop.fs.{FileStatus, Path}
import org.apache.parquet.format.converter.ParquetMetadataConverter.NO_FILTER
import org.apache.parquet.hadoop.Footer
import org.apache.parquet.hadoop.ParquetFileReader

import org.apache.spark.internal.{MDC, MessageWithContext}
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.execution.datasources.parquet.{ParquetFileFormat, ParquetToSparkSchemaConverter}
import org.apache.spark.sql.functions._
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.Utils

/**
 * A description of a Delta [[Snapshot]], including basic information such its [[DeltaLog]]
 * metadata, protocol, and version.
 */
trait SnapshotDescriptor extends DeltaLoggingProvider {
  def deltaLog: DeltaLog
  def version: Long
  def metadata: Metadata
  def protocol: Protocol

  def schema: StructType = metadata.schema

  def dataPath: Path =
    throw new UnsupportedOperationException("dataPath is not implemented for this descriptor")
  def logPath: Path
  def numDeltaFiles: Long =
    throw new UnsupportedOperationException("numDeltaFiles is not implemented for this descriptor")
  def totalDeltaFilesByteSize: Long =
    throw new UnsupportedOperationException(
      "totalDeltaFilesByteSize is not implemented for this descriptor")

  protected[delta] def numOfFilesIfKnown: Option[Long]
  protected[delta] def sizeInBytesIfKnown: Option[Long]

  /** Whether the table has [[CatalogManagedTableFeature]] enabled */
  def isCatalogManaged: Boolean = {
    version >= 0 &&
      protocol.readerAndWriterFeatureNames.contains(CatalogManagedTableFeature.name)
  }

  // The old name, kept until its callers use the new one.
  def isCatalogOwned: Boolean = isCatalogManaged

  /**
   * Recording tags for this snapshot, anchored to the snapshot's own `metadata.id` (as opposed to
   * the latest volatile metadata id that a bare [[DeltaLog]] would report).
   */
  override def getCommonTags: Map[TagDefinition, String] =
    deltaLog.getCommonTags(Try(metadata.id).getOrElse(null))
}

/**
 * An immutable snapshot of the state of the log at some delta version. Internally
 * this class manages the replay of actions stored in checkpoint or delta files.
 *
 * After resolving any new actions, it caches the result and collects the
 * following basic information to the driver:
 *  - Protocol Version
 *  - Metadata
 *  - Transaction state
 *
 * @param inCommitTimestampOpt The in-commit-timestamp of the latest commit in milliseconds. Can
 *                  be set to None if
 *                   1. The timestamp has not been read yet - generally the case for cold tables.
 *                   2. Or the table has not been initialized, i.e. `version = -1`.
 *                   3. Or the table does not have [[InCommitTimestampTableFeature]] enabled.
 *
 */
class Snapshot(
    val path: Path,
    override val version: Long,
    val logSegment: LogSegment,
    override val deltaLog: DeltaLog,
    val checksumOpt: Option[VersionChecksum]
  )
  extends SnapshotDescriptor
  with SnapshotStateManager
  with StateCache
  with StatisticsCollection
  with DataSkippingReader
  with ValidateChecksum
  with DeltaLogging {

  import Snapshot._
  import DeltaLogFileIndex.COMMIT_VERSION_COLUMN
  // For implicits which re-use Encoder:
  import org.apache.spark.sql.delta.implicits._

  /**
   * Whether this snapshot is allowed to be constructed without a V1 [[LogSegment]] and [[DeltaLog]]
   * (i.e. both `logSegment` and `deltaLog` are null). Defaults to false, so every V1 snapshot is
   * required to be backed by real V1 storage. Only the Kernel-backed [[v2.interop.DeltaV2Snapshot]]
   * overrides this to true, since the v2 path has no V1 LogSegment/DeltaLog.
   */
  protected def allowNullLogSegmentAndDeltaLog: Boolean = false

  // Invariant: a V1 Snapshot must always be constructed with a non-null logSegment and deltaLog.
  // Only the Kernel-backed DeltaV2Snapshot legitimately has neither and opts out above. This guards
  // against accidentally constructing a V1 snapshot with null storage (e.g. when v2 is disabled),
  // which would otherwise surface as a confusing NPE deep in a scan rather than at construction.
  require(
    allowNullLogSegmentAndDeltaLog || (logSegment != null && deltaLog != null),
    "A V1 Snapshot must be constructed with a non-null logSegment and deltaLog.")

  override def dataPath: Path = deltaLog.dataPath
  override def logPath: Path = deltaLog.logPath

  protected def spark = SparkSession.active

  /** Snapshot to scan by the DeltaScanGenerator for metadata query optimizations */
  override val snapshotToScan: Snapshot = this

  override def columnMappingMode: DeltaColumnMappingMode = metadata.columnMappingMode

  /**
   * Returns the catalog-qualified table name when available, falling back to the table's metadata
   * name and finally to its path. Intended for use in user-facing error messages.
   */
  def tableNameOrPath(catalogTable: Option[CatalogTable]): String = {
    // `metadata.name` might be null, so we wrap it with an Option.
    Option(catalogTable.map(_.qualifiedName).getOrElse(metadata.name))
      .getOrElse(s"delta.`$dataPath`")
  }

  /**
   * Returns the timestamp of the latest commit of this snapshot.
   * For an uninitialized snapshot, this returns -1.
   *
   * When InCommitTimestampTableFeature is enabled, the timestamp
   * is retrieved from the CommitInfo of the latest commit which
   * can result in an IO operation.
   */
  def timestamp: Long =
    getInCommitTimestampOpt.getOrElse(logSegment.lastCommitFileModificationTimestamp)

  /**
   * The [[CommitInfo]] of this snapshot's version. Marked `lazy` to avoid I/O unless needed.
   */
  private lazy val commitInfoForVersionOpt: Option[CommitInfo] =
    DeltaHistoryManager.getCommitInfoOpt(
      deltaLog.store,
      DeltaCommitFileProvider(this).deltaFile(version),
      deltaLog.newDeltaHadoopConf())

  /**
   * Accesses and extracts from [[commitInfoForVersionOpt]] with telemetry.
   */
  private def readFromCommitInfoWithLogging[T](
      opType: String, callSite: String)(extract: Option[CommitInfo] => T): T = {
    val startTime = System.currentTimeMillis()
    var exception = Option.empty[Throwable]
    try {
      extract(commitInfoForVersionOpt)
    } catch {
      case e: Throwable =>
        exception = Some(e)
        throw e
    } finally {
      recordDeltaEvent(
        deltaLog,
        opType,
        data = Map(
          "version" -> version,
          "callSite" -> callSite,
          "checkpointVersion" -> logSegment.checkpointProvider.version,
          "durationMs" -> (System.currentTimeMillis() - startTime),
          "exceptionMessage" -> exception.map(_.getMessage).getOrElse(""),
          "exceptionStackTrace" ->
            exception.map(_.getStackTrace.mkString("\n")).getOrElse(""),
          "isCRCPresent" -> checksumOpt.isDefined
        )
      )
    }
  }

  /**
   * Returns the inCommitTimestamp if ICT is enabled, otherwise returns None.
   * This potentially triggers an I/O operation to read the inCommitTimestamp.
   * This is a lazy val, so repeated calls will not trigger multiple IO operations.
   */
  protected[delta] lazy val getInCommitTimestampOpt: Option[Long] =
    Option.when(DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.fromMetaData(metadata)) {
      _reconstructedProtocolMetadataICTAndLMC.bestEffortInCommitTimestamp.getOrElse {
        readFromCommitInfoWithLogging(
            opType = "delta.inCommitTimestamp.read",
            callSite = "Snapshot.getInCommitTimestampOpt") { commitInfoOpt =>
          CommitInfo.getRequiredInCommitTimestamp(commitInfoOpt, version.toString)
        }
      }
    }

  /** Returns the lastManifestCommit reliably for this snapshot's version. */
  lazy val lastManifestCommitOpt: Option[LastManifestCommit] =
    Option.when(AMTUtils.amtSupported(protocol, isPreviewCompatible = true)) {
      _reconstructedProtocolMetadataICTAndLMC.bestEffortLastManifestCommit.orElse {
        // Only fallback to direct CommitInfo read if there are no trailing deltas.
        // This avoids unnecessary I/O when there isn't any AMT checkpoint yet.
        Option.when(logSegment.deltas.isEmpty) {
          readFromCommitInfoWithLogging(
              opType = AMTUsageLogs.LAST_MANIFEST_COMMIT_READ_FROM_COMMIT_INFO,
              callSite = "Snapshot.lastManifestCommitOpt") { commitInfoOpt =>
            commitInfoOpt.getOrElse {
              throw DeltaErrors.missingCommitInfo(
                AdaptiveMetadataTableFeatureBase.supportedBy(protocol)
                  .getOrElse(AdaptiveMetadataPreviewTableFeature).name,
                version.toString)
            }.lastManifestCommit
          }
        }.flatten
      }
    }.flatten


  private[delta] lazy val nonFileActions: Seq[Action] = {
    Seq(protocol, metadata) ++
      setTransactions ++
      domainMetadata
  }

  @volatile private[delta] var stateReconstructionTriggered = false

  /**
   * The last known backfilled version of this snapshot. This can be larger than the last
   * backfilled file in the snapshot's LogSegment so is separately tracked in this mutable
   * variable. The reason why this is needed is as follows:
   *
   * In general, we update a snapshot's LogSegment after a commit by appending the latest
   * commit file. This can be an unbackfilled commit. The next time we call update(), we
   * check, if we can reuse the post commit snapshot or if we need to create a new snapshot.
   * The update performs a listing and creates a new LogSegment and the criteria for
   * keeping or replacing the old snapshot is whether the old snapshot's LogSegment is equal
   * to the LogSegment created by the update() call (see getSnapshotForLogSegment).
   *
   * If an unbackfilled commit has been backfilled before update() is called, the new LogSegment
   * would contain the backfilled version of this commit and so the old and new LogSegments are
   * determined to be different and the snapshot is swapped. However, the snapshots are in fact
   * identical and so swapping the snapshot is not necessary and wold only lead to a loss of the
   * cached state of the old snapshot.
   *
   * To prevent this, we don't swap the snapshot in this case (see
   * LogSegment.lastMatchingBackfilledCommitIsEqual). This means that we'll continue to use
   * the old LogSegment, which contains the unbackfilled commit(s). To correctly keep track of
   * the fact that all commits in the LogSegment have indeed been backfilled, we keep the
   * last known backfilled version of the snapshot in this variable and update it each time
   * during LogSegment comparison. This allows callers to figure out whether this snapshot
   * indeed contains any unbackfilled commits or the LogSegment is just based on an older
   * version.
   */
  // The initial last-known backfilled version comes from this snapshot's LogSegment. `protected`
  // so a subclass without a V1 LogSegment (e.g. DeltaV2Snapshot) can override it with a sentinel
  // rather than dereferencing a null `logSegment`.
  protected def initialLastKnownBackfilledVersion: Long =
    logSegment.lastBackfilledVersionInSegment

  @volatile private var lastKnownBackfilledVersion: Long = initialLastKnownBackfilledVersion

  def getLastKnownBackfilledVersion: Long = lastKnownBackfilledVersion

  def updateLastKnownBackfilledVersion(newVersion: Long): Unit = {
    if (newVersion > this.version) {
      throw new IllegalStateException("Can't update the last known backfilled version " +
        "to a version greater than the snapshot's version.")
    }
    lastKnownBackfilledVersion = math.max(lastKnownBackfilledVersion, newVersion)
  }

  /**
   * Helper method to determine, whether this snapshot contains "actual" unbackfilled
   * commits. See [[Snapshot.lastKnownBackfilledVersion]] for more details on why a
   * LogSegment may contain unbackfilled commits, even though these files have already
   * been backfilled.
   */
  private[delta] def allCommitsBackfilled: Boolean = {
    // This should never happen, but we check anyway to be defensive.
    if (lastKnownBackfilledVersion > this.version) {
      throw new IllegalStateException("`lastKnownBackfilledVersion` should never be greater " +
        "than the snapshot's version.")
    }
    lastKnownBackfilledVersion == this.version
  }

  /**
   * Use [[stateReconstruction]] to create a representation of the actions in this table.
   * Cache the resultant output.
   */
  private lazy val cachedState =
    recordFrameProfile("Delta", "snapshot.cachedState") {
    stateReconstructionTriggered = true
    cacheDS(stateReconstruction, s"Delta Table State #$version - $redactedPath")
  }

  /**
   * Given the list of files from `LogSegment`, create respective file indices to help create
   * a DataFrame and short-circuit the many file existence and partition schema inference checks
   * that exist in DataSource.resolveRelation().
   */
  protected[delta] lazy val deltaFileIndexOpt: Option[DeltaLogFileIndex] = {
    assertLogFilesBelongToTable(path, logSegment.deltas)
    DeltaLogFileIndex(DeltaLogFileIndex.COMMIT_FILE_FORMAT, logSegment.deltas)
  }

  /**
   * Protocol, Metadata, In-Commit Timestamp, and Last Manifest Commit retrieved through
   * `protocolMetadataICTAndLMCReconstruction` which skips a full state reconstruction.
   *
   * `protocol` and `metadata` are always populated (reconstruction fails if either is missing).
   * ICT and LMC are best-effort because they come from the snapshot version's `commitInfo`, and
   * checkpoints don't have `commitInfo`, so if the snapshot sits exactly on a checkpoint (without
   * trailing deltas) without a CRC, they cannot be populated via reconstruction. A `commitInfo`
   * read at the snapshot version is needed as a fallback.
   *
   * @param bestEffortInCommitTimestamp None means it is either genuinely absent from CommitInfo,
   *                                    or cannot be computed by the P&M query.
   * @param bestEffortLastManifestCommit Same as above.
   */
  case class ReconstructedProtocolMetadataICTAndLMC(
      protocol: Protocol,
      metadata: Metadata,
      bestEffortInCommitTimestamp: Option[Long],
      bestEffortLastManifestCommit: Option[LastManifestCommit])

  /**
   * Generate the protocol and metadata for this snapshot. This is usually cheaper than a
   * full state reconstruction, but still only compute it when necessary.
   */
  private lazy val _reconstructedProtocolMetadataICTAndLMC
    : ReconstructedProtocolMetadataICTAndLMC = {
    // Should be small. At most 'checkpointInterval' rows, unless new commits are coming
    // in before a checkpoint can be written
    var protocol: Protocol = null
    var metadata: Metadata = null
    var inCommitTimestamp: Option[Long] = None
    var lastManifestCommit: Option[LastManifestCommit] = None
    protocolMetadataICTAndLMCReconstruction().foreach { row =>
      // There will be three rows from reconstruction: one for the protocol, one for the metadata,
      // and one for both the ICT and LMC.
      if (row.protocol != null) { protocol = row.protocol }
      else if (row.metadata != null) { metadata = row.metadata }
      else {
        if (row.bestEffortInCommitTimestamp.isDefined) {
          inCommitTimestamp = row.bestEffortInCommitTimestamp
        }
        if (row.bestEffortLastManifestCommit.isDefined) {
          lastManifestCommit = row.bestEffortLastManifestCommit
        }
      }
    }

    if (protocol == null) {
      recordDeltaEvent(
        deltaLog,
        opType = "delta.assertions.missingAction",
        data = Map(
          "version" -> version.toString, "action" -> "Protocol", "source" -> "Snapshot"))
      throw DeltaErrors.actionNotFoundException("protocol", version)
    }

    if (metadata == null) {
      recordDeltaEvent(
        deltaLog,
        opType = "delta.assertions.missingAction",
        data = Map(
          "version" -> version.toString, "action" -> "Metadata", "source" -> "Snapshot"))
      throw DeltaErrors.actionNotFoundException("metadata", version)
    }

    ReconstructedProtocolMetadataICTAndLMC(
      protocol, metadata, inCommitTimestamp, lastManifestCommit)
  }

  /**
   * [[CommitCoordinatorClient]] for the given delta table as of this snapshot.
   * - This should not be None when a coordinator has been configured for this table. However, if
   *   the configured coordinator implementation has not been registered, this will be None. In such
   *   cases, the user will see potentially stale reads for the table. For strict enforcement of
   *   coordinated commits, the user can set the configuration
   *   [[DeltaSQLConf.COORDINATED_COMMITS_IGNORE_MISSING_COORDINATOR_IMPLEMENTATION]] to false.
   * - This must be None when coordinated commits is disabled.
   */
  // `protected` so a subclass without a V1 deltaLog (e.g. DeltaV2Snapshot) can override this to
  // skip the coordinator lookup, which dereferences `deltaLog`, `metadata`, and `protocol`. The
  // backing `val` initializer runs during the superclass constructor (Scala does not skip an
  // overridden `val`'s superclass initializer), so the hook is a `def` to dispatch to the subclass
  // override at construction time.
  protected def computeTableCommitCoordinatorClientOpt: Option[TableCommitCoordinatorClient] = {
    val failIfImplUnavailable =
      !spark.conf.get(DeltaSQLConf.COORDINATED_COMMITS_IGNORE_MISSING_COORDINATOR_IMPLEMENTATION)
    CoordinatedCommitsUtils.getTableCommitCoordinator(
      spark,
      deltaLog,
      this,
      failIfImplUnavailable
    )
  }
  val tableCommitCoordinatorClientOpt: Option[TableCommitCoordinatorClient] =
    computeTableCommitCoordinatorClientOpt

  /**
   * Returns the [[TableCommitCoordinatorClient]] that should be used for any type of mutation
   * operation on the table. This includes, data writes, backfills etc.
   * This method will throw an error if the configured coordinator could not be instantiated.
   * @return [[TableCommitCoordinatorClient]] if the table is configured for coordinated commits,
   *         None if the table is not configured for coordinated commits.
   */
  def getTableCommitCoordinatorForWrites: Option[TableCommitCoordinatorClient] = {
    val coordinatorOpt = tableCommitCoordinatorClientOpt
      val coordinatorName =
        DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.fromMetaData(metadata)
      if (coordinatorName.isDefined && coordinatorOpt.isEmpty) {
        recordDeltaEvent(
          deltaLog,
          CoordinatedCommitsUsageLogs.COMMIT_COORDINATOR_MISSING_IMPLEMENTATION_WRITE,
          data = Map(
            "commitCoordinatorName" -> coordinatorName.get,
            "registeredCommitCoordinators" ->
              CommitCoordinatorProvider.getRegisteredCoordinatorNames.mkString(", "),
            "readVersion" -> version.toString
          )
        )
        throw DeltaErrors.unsupportedWritesWithMissingCoordinators(coordinatorName.get)
      }
      coordinatorOpt
  }

  /** Number of columns to collect stats on for data skipping */
  override lazy val statsColumnSpec: DeltaStatsColumnSpec =
    StatisticsCollection.configuredDeltaStatsColumnSpec(metadata)

  /** Performs validations during initialization */
  protected def init(): Unit = {
    deltaLog.protocolRead(protocol)
    deltaLog.assertTableFeaturesMatchMetadata(protocol, metadata)
    SchemaUtils.recordUndefinedTypes(deltaLog, metadata.schema)
    AMTUtils.runInvariantsSafely(
        checkName = "Snapshot.assertAMTInvariantsAtInit",
        deltaLog = Some(deltaLog),
        logPath = logPath) {
      assertAMTInvariantsAtInit()
    }
  }

  /**
   * Checks AMT invariants at snapshot initialization, logging in production and throwing in tests.
   */
  private def assertAMTInvariantsAtInit(): Unit = {
    def toStrLMC(lastManifestCommit: LastManifestCommit): String = {
      s"LastManifestCommit[version=${lastManifestCommit.version}, " +
        s"contentRootVersion=${lastManifestCommit.contentRootVersion}]"
    }
    def toStrCP(amtCheckpointProvider: AMTCheckpointProviderBase): String = {
      s"AMTCheckpointProvider[version=${amtCheckpointProvider.version}]"
    }

    val eventData: Map[String, Any] = Map(
      "version" -> version,
      "logSegmentVersion" -> logSegment.version,
      "checkpointVersion" -> logSegment.checkpointProvider.version,
      "checkpointProviderType" -> logSegment.checkpointProvider.getClass.getSimpleName)

    val amtCheckpointProviderOpt = logSegment.checkpointProvider match {
      case amtCheckpointProvider: AMTCheckpointProviderBase =>
        deltaAssert(
          check = amtCheckpointProvider.version <= version,
          name = AMTUsageLogs.CHECKPOINT_EXCEEDS_SNAPSHOT_VERSION,
          msg = s"${toStrCP(amtCheckpointProvider)} exceeds snapshot version $version.",
          deltaLog = deltaLog,
          data = eventData,
          path = Some(logPath))
        Some(amtCheckpointProvider)
      case _ => None
    }

    if (!AMTUtils.amtSupported(protocol, isPreviewCompatible = true)) {
      deltaAssert(
        check = amtCheckpointProviderOpt.isEmpty,
        name = AMTUsageLogs.AMT_CHECKPOINT_PROVIDER_WITH_FEATURE_DISABLED,
        msg = s"AMTCheckpointProvider[version=${logSegment.checkpointProvider.version}] " +
          "is present but AMT is disabled.",
        deltaLog = deltaLog,
        data = eventData,
        path = Some(logPath))
      return
    }

    deltaAssert(
      check = logSegment.nonCompactedDeltasOpt.isDefined,
      name = AMTUsageLogs.SNAPSHOT_INVARIANT_MISSING_NON_COMPACTED_DELTAS,
      msg = s"An AMT-enabled snapshot must define nonCompactedDeltasOpt, got None.\n" +
        s"${logSegment}",
      deltaLog = deltaLog,
      data = eventData,
      path = Some(logPath))

    deltaAssert(
      check = amtCheckpointProviderOpt.isEmpty || logSegment.deltaAtCheckpointVersionOpt.isDefined,
      name = AMTUsageLogs.MISSING_DELTA_AT_CHECKPOINT_VERSION,
      msg = s"An AMT-enabled snapshot must define deltaAtCheckpointVersionOpt, got None.\n" +
        s"${logSegment}",
      deltaLog = deltaLog,
      data = eventData,
      path = Some(logPath))

    (amtCheckpointProviderOpt, lastManifestCommitOpt) match {
      // Normally, the AMT checkpoint provider's version matches the lastManifestCommit exactly.
      // However, during time travel it may instead describe something newer, i.e. a later manifest
      // commit not yet discoverable at the target version, carried forward from lastCheckpointInfo.
      // Thus, we only report a violation when the AMT checkpoint provider is stale.
      // For example, if a table has the following latest state:
      //   DeltaLog[commits v0~9, manifest-commit v10 (content root @v5), commits v11~20]
      // Then `deltaLog.getSnapshotAt(version = 8)` could construct a LogSegment with:
      //   LogSegment[AMTCheckpointProvider(version = 5), deltas = commits v6~8]
      case (Some(amtCp), Some(lmc)) =>
        deltaAssert(
          check = lmc.contentRootVersion <= amtCp.version,
          name = AMTUsageLogs.STALE_CHECKPOINT_PROVIDER,
          msg = s"LastManifestCommit.contentRootVersion ${lmc.contentRootVersion} exceeds " +
            s"AMTCheckpointProvider.version ${amtCp.version}.",
          deltaLog = deltaLog,
          data = eventData ++ Map(
            "hasLastManifestCommit" -> true,
            "lastManifestCommitVersion" -> lmc.version,
            "lastManifestCommitContentRootVersion" -> lmc.contentRootVersion),
          path = Some(logPath)
        )
      // When that undiscoverable manifest commit is the first manifest commit, lastManifestCommit
      // does not exist, so this is not a violation.
      case (Some(amtCp), None) => ()
      // A downgrade writes classic or V2 checkpoints after the pre-downgrade commit, while each
      // commit still carries lastManifestCommit until the drop commit.
      case (None, Some(lmc))
          if AMTUtils.amtState(metadata, protocol) == AMTUtils.Downgrading &&
            logSegment.checkpointProvider.version > lmc.contentRootVersion => ()
      // But when the lastManifestCommit is present but the AMT checkpoint provider is missing,
      // that's a mismatch.
      case (None, Some(lmc)) =>
        deltaAssert(
          check = false,
          name = AMTUsageLogs.MISSING_CHECKPOINT_PROVIDER,
          msg = s"${toStrLMC(lmc)} is present but AMTCheckpointProvider is missing.",
          deltaLog = deltaLog,
          data = eventData ++ Map(
            "hasLastManifestCommit" -> true,
            "lastManifestCommitVersion" -> lmc.version,
            "lastManifestCommitContentRootVersion" -> lmc.contentRootVersion),
          path = Some(logPath)
        )
      case (None, None) => ()
    }
  }

  /** The current set of actions in this [[Snapshot]] as plain Rows */
  def stateDF: DataFrame = recordFrameProfile("Delta", "stateDF") {
    cachedState.getDF
  }

  /** The current set of actions in this [[Snapshot]] as a typed Dataset. */
  def stateDS: Dataset[SingleAction] =
    recordFrameProfile("Delta", "stateDS") {
    cachedState.getDS
  }

  private[delta] def allFilesViaStateReconstruction: Dataset[AddFile] = {
    stateDS.where("add IS NOT NULL").select(col("add").as[AddFile])
  }

  // Here we need to bypass the ACL checks for SELECT anonymous function permissions.
  /** All of the files present in this [[Snapshot]]. */
  def allFiles: Dataset[AddFile] = allFilesViaStateReconstruction

  /** All unexpired tombstones. */
  def tombstones: Dataset[RemoveFile] = {
    // Temporary workarround for SPARK-51356.
    stateDS.where("remove IS NOT NULL").map(_.remove)
  }

  def deltaFileSizeInBytes(): Long = deltaFileIndexOpt.map(_.sizeInBytes).getOrElse(0L)

  def checkpointSizeInBytes(): Long = checkpointProvider.effectiveCheckpointSizeInBytes()

  override def metadata: Metadata = _reconstructedProtocolMetadataICTAndLMC.metadata

  override def protocol: Protocol = _reconstructedProtocolMetadataICTAndLMC.protocol

  /** The row tracking high watermark assigned in this snapshot. */
  def getRowTrackingHighWaterMark(): Option[Long] =
    RowId.RowTrackingMetadataDomain.fromSnapshot(this).map(_.rowIdHighWaterMark)

  /**
   * Tries to retrieve the protocol, metadata, and in-commit-timestamp (if needed) from the
   * checksum file. If the checksum file is not present or if the protocol or metadata is missing
   * this will return None.
   */
  protected def getProtocolMetadataICTAndLMCFromCrc(checksumOpt: Option[VersionChecksum])
    : Option[Array[ReconstructedProtocolMetadataICTAndLMC]] = {
      if (!spark.sessionState.conf.getConf(
          DeltaSQLConf.USE_PROTOCOL_AND_METADATA_FROM_CHECKSUM_ENABLED)) {
        return None
      }
      checksumOpt.map { c =>
        (c.protocol, c.metadata, c.inCommitTimestampOpt, c.lastManifestCommit)
      }.flatMap {
        case (p: Protocol, m: Metadata, ict: Option[Long], lmc: Option[LastManifestCommit]) =>
          // Emit ICT and LMC on the SAME row to match the reconstruction logic.
          Some(Array(
            (p, null, None, None),
            (null, m, None, None),
            (null, null, ict, lmc)
          ).map(ReconstructedProtocolMetadataICTAndLMC.tupled))

        case (p, m, _, _) if p != null || m != null =>
          // One was missing from the .crc file... warn and fall back to an optimized query
          val protocolStr = Option(p).map(_.toString).getOrElse("null")
          val metadataStr = Option(m).map(_.toString).getOrElse("null")
          recordDeltaEvent(
            deltaLog,
            opType = "delta.assertions.missingEitherProtocolOrMetadataFromChecksum",
            data = Map(
              "version" -> version.toString, "protocol" -> protocolStr, "source" -> metadataStr))
          logWarning(log"Either protocol or metadata is null from checksum; " +
            log"version:${MDC(DeltaLogKeys.VERSION, version)} " +
            log"protocol:${MDC(DeltaLogKeys.PROTOCOL, protocolStr)} " +
            log"metadata:${MDC(DeltaLogKeys.DELTA_METADATA, metadataStr)}")
          None

        case _ => None // both missing... fall back to an optimized query
      }
  }

  /**
   * Pulls the protocol and metadata of the table from the files that are used to compute the
   * Snapshot directly--without triggering a full state reconstruction. This is important, because
   * state reconstruction depends on protocol and metadata for correctness.
   * If the current table version does not have a checkpoint, this function will also return the
   * in-commit-timestamp of the latest commit if available.
   *
   * Also this method should only access methods defined in [[UninitializedCheckpointProvider]]
   * which are not present in [[CheckpointProvider]], because [[Snapshot.checkpointProvider]]'s
   * initialization depends on [[Snapshot.protocolMetadataICTAndLMCReconstruction()]]
   * and so if [[Snapshot.protocolMetadataICTAndLMCReconstruction()]] starts depending on
   * [[Snapshot.checkpointProvider]] then there will be cyclic dependency.
   */
  protected def protocolMetadataICTAndLMCReconstruction():
      Array[ReconstructedProtocolMetadataICTAndLMC] = {
    import implicits._

    getProtocolMetadataICTAndLMCFromCrc(checksumOpt).foreach { protocolMetadataICTAndLMCFromCrc =>
      return protocolMetadataICTAndLMCFromCrc
    }

    val schemaToUse = Snapshot.pAndMQuerySchema
    val checkpointOpt = checkpointProvider.loadProtocolMetadataActions(spark, deltaLog)
    (checkpointOpt ++ deltaFileIndexOpt.map(deltaLog.loadIndex(_, schemaToUse)).toSeq)
      .reduceOption(_.union(_)).getOrElse(emptyDF)
      .select(
        "protocol",
        "metaData",
        "commitInfo.inCommitTimestamp",
        "commitInfo.lastManifestCommit",
        COMMIT_VERSION_COLUMN
      )
      .where("protocol.minReaderVersion is not null or metaData.id is not null " +
        s"or (commitInfo.inCommitTimestamp is not null and version = $version) " +
        s"or (commitInfo.lastManifestCommit is not null and version = $version)")
      .as[(Protocol, Metadata, Option[Long], Option[LastManifestCommit], Long)]
      .collect()
      .sortBy(_._5)
      .map {
        case (p, m, ict, lmc, _) => ReconstructedProtocolMetadataICTAndLMC(p, m, ict, lmc)
      }
  }

  // Reconstruct the state by applying deltas in order to the checkpoint.
  // We partition by path as it is likely the bulk of the data is add/remove.
  // Non-path based actions will be collocated to a single partition.
  protected def stateReconstruction: Dataset[SingleAction] = {
    recordFrameProfile("Delta", "snapshot.stateReconstruction") {
      // for serializability
      val localMinFileRetentionTimestamp = minFileRetentionTimestamp
      val localMinSetTransactionRetentionTimestamp = minSetTransactionRetentionTimestamp
      val localTableRoot = deltaLog.dataPath.toString
      val localUseDeletionVectorObjectIdentity =
        FileAction.useDeletionVectorObjectIdentity(metadata, protocol, spark)

      val canonicalPath = deltaLog.getCanonicalPathUdf()

      // Canonicalize the paths so we can repartition the actions correctly, but only rewrite the
      // add/remove actions themselves after partitioning and sorting are complete. Otherwise, the
      // optimizer can generate a really bad plan that re-evaluates _EVERY_ field of the rewritten
      // struct(...)  projection every time we touch _ANY_ field of the rewritten struct.
      //
      // NOTE: We sort by [[COMMIT_VERSION_COLUMN]] (provided by [[loadActions]]), to ensure that
      // actions are presented to InMemoryLogReplay in the ascending version order it expects.
      val ADD_PATH_CANONICAL_COL_NAME = "add_path_canonical"
      val REMOVE_PATH_CANONICAL_COL_NAME = "remove_path_canonical"
      loadActions
        .withColumn(ADD_PATH_CANONICAL_COL_NAME, when(
          col("add.path").isNotNull, canonicalPath(col("add.path"))))
        .withColumn(REMOVE_PATH_CANONICAL_COL_NAME, when(
          col("remove.path").isNotNull, canonicalPath(col("remove.path"))))
        .repartition(
          getNumPartitions,
          coalesce(col(ADD_PATH_CANONICAL_COL_NAME), col(REMOVE_PATH_CANONICAL_COL_NAME)))
        .sortWithinPartitions(COMMIT_VERSION_COLUMN)
        .withColumn("add", when(
          col("add.path").isNotNull,
          struct(
            col(ADD_PATH_CANONICAL_COL_NAME).as("path"),
            col("add.partitionValues"),
            col("add.size"),
            col("add.modificationTime"),
            col("add.dataChange"),
            col(ADD_STATS_TO_USE_COL_NAME).as("stats"),
            col("add.tags"),
            col("add.deletionVector"),
            col("add.baseRowId"),
            col("add.defaultRowCommitVersion"),
            col("add.clusteringProvider"),
            col("add.backReference"),
            col("add.amtPassthrough"),
            col("add.snapshotId"),
            col("add.modifiedSnapshotId")
          )))
        .withColumn("remove", when(
          col("remove.path").isNotNull,
          col("remove").withField("path", col(REMOVE_PATH_CANONICAL_COL_NAME))))
        .as[SingleAction]
        .mapPartitions { iter =>
          val state: LogReplay =
            new InMemoryLogReplay(
              Some(localMinFileRetentionTimestamp),
              localMinSetTransactionRetentionTimestamp,
              tableRoot = new Path(localTableRoot),
              useDeletionVectorObjectIdentity = localUseDeletionVectorObjectIdentity)
          state.append(0, iter.map(_.unwrap))
          state.checkpoint.map(_.wrap)
        }
    }
  }

  /**
   * Loads the file indices into a DataFrame that can be used for LogReplay.
   *
   * In addition to the usual nested columns provided by the SingleAction schema, it should provide
   * two additional columns to simplify the log replay process: [[COMMIT_VERSION_COLUMN]] (which,
   * when sorted in ascending order, will order older actions before newer ones, as required by
   * [[InMemoryLogReplay]]); and [[ADD_STATS_TO_USE_COL_NAME]] (to handle certain combinations of
   * config settings for delta.checkpoint.writeStatsAsJson and delta.checkpoint.writeStatsAsStruct).
   * When we see a V2 checkpoint without the old stats column, but the stats_parsed column, we
   * json encode the stats_parsed column back as "stats" again. This is a temporary correctness
   * hack.
   */
  protected def loadActions: DataFrame = {
    // The checkpoint contributes its actions as a single DataFrame, already carrying
    // COMMIT_VERSION_COLUMN and ADD_STATS_TO_USE_COL_NAME and internally normalizing add.stats /
    // add.stats_parsed. The physical checkpoint layout stays behind
    // `loadActionsForStateReconstruction`. Meanwhile, JSON deltas always map add.stats to
    // add_stats_to_use.
    val logSchemaToUse = Action.logSchema
    val jsonStatsCol = col("add.stats")
    val deltas = deltaFileIndexOpt.map(deltaLog.loadIndex(_, logSchemaToUse))
      .map(_.withColumn(ADD_STATS_TO_USE_COL_NAME, jsonStatsCol))

    val checkpointDataframe = checkpointProvider.loadActionsForStateReconstruction(spark, deltaLog)
    (checkpointDataframe.toSeq ++ deltas).reduceOption(_.union(_)).getOrElse(emptyDF)
  }

  /**
   * Tombstones before the [[minFileRetentionTimestamp]] timestamp will be dropped from the
   * checkpoint.
   */
  private[delta] def minFileRetentionTimestamp: Long = {
    deltaLog.clock.getTimeMillis() - DeltaLog.tombstoneRetentionMillis(metadata)
  }

  /**
   * [[SetTransaction]]s before [[minSetTransactionRetentionTimestamp]] will be considered expired
   * and dropped from the snapshot.
   */
  private[delta] def minSetTransactionRetentionTimestamp: Option[Long] = {
    DeltaLog.minSetTransactionRetentionTimestamp(metadata, deltaLog.clock)
  }

  private[delta] def getNumPartitions: Int = {
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_SNAPSHOT_PARTITIONS)
      .getOrElse(Snapshot.defaultNumSnapshotPartitions)
  }

  /**
   * Computes all the information that is needed by the checksum for the current snapshot.
   * May kick off state reconstruction if needed by any of the underlying fields.
   * Note that it's safe to set txnId to none, since the snapshot doesn't always have a txn
   * attached. E.g. if a snapshot is created by reading a checkpoint, then no txnId is present.
   */
  def computeChecksum: VersionChecksum = VersionChecksum(
    txnId = None,
    inCommitTimestampOpt = getInCommitTimestampOpt,
    metadata = metadata,
    protocol = protocol,
    allFiles = checksumOpt.flatMap(_.allFiles),
    tableSizeBytes = checksumOpt.map(_.tableSizeBytes).getOrElse(sizeInBytes),
    numFiles = checksumOpt.map(_.numFiles).getOrElse(numOfFiles),
    numMetadata = checksumOpt.map(_.numMetadata).getOrElse(numOfMetadata),
    numProtocol = checksumOpt.map(_.numProtocol).getOrElse(numOfProtocol),
    // Only return setTransactions and domainMetadata if they are either already present
    // in the checksum or if they have already been computed in the current snapshot.
    setTransactions = checksumOpt.flatMap(_.setTransactions)
      .orElse {
        Option.when(_computedStateTriggered &&
            // Only extract it from the current snapshot if set transaction
            // writes are enabled.
            spark.conf.get(DeltaSQLConf.DELTA_WRITE_SET_TRANSACTIONS_IN_CRC)) {
          setTransactions
        }
      },
    domainMetadata = checksumOpt.flatMap(_.domainMetadata)
      .orElse(Option.when(_computedStateTriggered)(domainMetadata)),
    numDeletedRecordsOpt = checksumOpt.flatMap(_.numDeletedRecordsOpt)
      .orElse(Option.when(_computedStateTriggered)(numDeletedRecordsOpt).flatten)
      .filter(_ => deletionVectorsReadableAndMetricsEnabled),
    numDeletionVectorsOpt = checksumOpt.flatMap(_.numDeletionVectorsOpt)
      .orElse(Option.when(_computedStateTriggered)(numDeletionVectorsOpt).flatten)
      .filter(_ => deletionVectorsReadableAndMetricsEnabled),
    deletedRecordCountsHistogramOpt = checksumOpt.flatMap(_.deletedRecordCountsHistogramOpt)
      .orElse(Option.when(_computedStateTriggered)(deletedRecordCountsHistogramOpt).flatten)
      .filter(_ => deletionVectorsReadableAndHistogramEnabled),
    fileSizeHistogram = Option.when(fileSizeHistogramEnabled) {
      checksumOpt.flatMap(_.fileSizeHistogram)
        .orElse(Option.when(_computedStateTriggered)(fileSizeHistogram).flatten)
    }.flatten,
    lastManifestCommit = lastManifestCommitOpt
  )

  /** Returns the data schema of the table, used for reading stats */
  def tableSchema: StructType = metadata.dataSchema

  def outputTableStatsSchema: StructType = metadata.dataSchema

  def outputAttributeSchema: StructType = metadata.dataSchema

  def outputUsesPhysicalNames: Boolean = false

  /** Returns the schema of the columns written out to file (overridden in write path) */
  def dataSchema: StructType = metadata.dataSchema

  /** Return the set of properties of the table. */
  def getProperties: mutable.Map[String, String] = {
    Snapshot.getProperties(metadata, protocol)
  }

  /** The [[CheckpointProvider]] for the underlying checkpoint */
  lazy val checkpointProvider: CheckpointProvider = logSegment.checkpointProvider match {
    case cp: CheckpointProvider => cp
    case uninitializedProvider: UninitializedCheckpointProvider =>
      CheckpointProvider(spark, this, checksumOpt, uninitializedProvider)
    case o => throw new IllegalStateException(s"Unknown checkpoint provider: ${o.getClass.getName}")
  }

  def redactedPath: String =
    Utils.redact(spark.sessionState.conf.stringRedactionPattern, path.toUri.toString)

  /** Ensures that commit files are backfilled up to the current version in the snapshot. */
  def ensureCommitFilesBackfilled(catalogTableOpt: Option[CatalogTable]): Unit = {
    val tableCommitCoordinatorClientOpt = if (isCatalogManaged) {
      CatalogManagedTableUtils.populateTableCommitCoordinatorFromCatalog(
        spark, catalogTableOpt, this)
    } else {
      getTableCommitCoordinatorForWrites
    }
    val tableCommitCoordinatorClient = tableCommitCoordinatorClientOpt.getOrElse {
      return
    }
    CoordinatedCommitsUtils.ensureCommitFilesBackfilled(
      version,
      deltaLog,
      tableCommitCoordinatorClient,
      DeltaCommitFileProvider(this),
      catalogTableOpt)
  }


  protected def emptyDF: DataFrame =
    spark.createDataFrame(spark.sparkContext.emptyRDD[Row], logSchema)

  // The "Created snapshot" logInfo at the end of this constructor runs eagerly and reads the table
  // id from the V1 `deltaLog`, which the constructor invariant guarantees is non-null for every V1
  // snapshot. The Kernel-backed DeltaV2Snapshot has no V1 `deltaLog` and overrides this to report
  // an empty id.
  protected def tableId: String = deltaLog.unsafeVolatileTableId

  // These logging methods must NOT read `this.metadata`: they are invoked *during* P&M
  // reconstruction (e.g. the usage log on the incremental-checksum path) and during snapshot
  // construction, where reading `metadata` re-enters the `_reconstructedProtocolMetadataICTAndLMC`
  // lazy val on the same thread and overflows the stack. Use the DeltaLog's cached id instead.
  def logInfo(msg: MessageWithContext): Unit = {
    super.logInfo(log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, tableId)}] " + msg)
  }

  def logWarning(msg: MessageWithContext): Unit = {
    super.logWarning(log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, tableId)}] " + msg)
  }

  def logWarning(msg: MessageWithContext, throwable: Throwable): Unit = {
    super.logWarning(log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, tableId)}] " + msg, throwable)
  }

  def logError(msg: MessageWithContext): Unit = {
    super.logError(log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, tableId)}] " + msg)
  }

  def logError(msg: MessageWithContext, throwable: Throwable): Unit = {
    super.logError(log"[tableId=${MDC(DeltaLogKeys.TABLE_ID, tableId)}] " + msg, throwable)
  }

  override def toString: String =
    s"${getClass.getSimpleName}(path=$path, version=$version, metadata=$metadata, " +
      s"logSegment=$logSegment, checksumOpt=$checksumOpt)"

  logInfo(log"Created snapshot ${MDC(DeltaLogKeys.SNAPSHOT, this)}")
  init()
}

object Snapshot extends DeltaLogging {

  // Used by [[loadActions]] and [[stateReconstruction]]
  val ADD_STATS_TO_USE_COL_NAME = "add_stats_to_use"

  /**
   * Schema for the protocol/metadata/in-commit-timestamp query fast path. Shared between
   * [[CheckpointProvider.loadProtocolMetadataActions]] (checkpoint side) and its callers'
   * delta-side reads so the two DataFrames can be unioned.
   */
  val pAndMQuerySchema: StructType = Action.logSchema(Set("protocol", "metaData", "commitInfo"))

  /**
   * Fails with an internal error if a key appears more than once in `keys`. `keys` are the appIds
   * of the setTransactions or the domains of the domainMetadata (`kind`) at `version` of
   * `deltaLog`, taken from the result of [[Snapshot.setTransactions]] or
   * [[Snapshot.domainMetadata]] or from a checksum about to be written for that version. Such a
   * result is ambiguous: a caller could read either entry of a duplicated key. The check runs on
   * the driver over the result only, so it reads nothing, and it is skipped, without building
   * `keys`, when [[DeltaSQLConf.DELTA_SNAPSHOT_REJECT_DUPLICATE_TXN_AND_DOMAIN_KEYS]] is off.
   *
   * The error and its assertion event carry only the number of duplicated keys, never the keys:
   * txn appIds and user domain names are set by the customer.
   *
   * @return true when the check ran and passed, false when it was skipped because the conf is
   *         off (the caller then must not remember the result as checked).
   */
  private[delta] def assertNoDuplicateKeys(
      spark: SparkSession,
      deltaLog: DeltaLog,
      version: Long,
      kind: String,
      keys: => Seq[String]): Boolean = {
    if (!spark.sessionState.conf.getConf(
        DeltaSQLConf.DELTA_SNAPSHOT_REJECT_DUPLICATE_TXN_AND_DOMAIN_KEYS)) {
      return false
    }
    // Build the key list only when the check is on.
    val keyList = keys
    if (keyList.toSet.size != keyList.size) {
      val numDuplicates =
        keyList.groupBy(identity).count { case (_, entries) => entries.size > 1 }
      val message = s"The snapshot at version $version has $numDuplicates duplicated keys in " +
        s"its $kind."
      deltaAssertAndThrow(
        check = false,
        name = "snapshot.duplicateTxnOrDomainKeys",
        msg = message,
        throwable = new DeltaIllegalStateException(
          errorClass = "INTERNAL_ERROR",
          messageParameters = Array(message)),
        deltaLog = deltaLog,
        data = Map(
          "version" -> version,
          "kind" -> kind,
          "numDuplicates" -> numDuplicates))
    }
    true
  }

  private val defaultNumSnapshotPartitions: Int = 50

  /** Verifies that a set of delta or checkpoint files to be read actually belongs to this table. */
  private def assertLogFilesBelongToTable(logBasePath: Path, files: Seq[FileStatus]): Unit = {
    val logPath = new Path(logBasePath.toUri)
    val commitDirPath = FileNames.commitDirPath(logPath)
    files.map(_.getPath).foreach { filePath =>
      val commitParent = new Path(filePath.toUri).getParent
      if (commitParent != logPath && commitParent != commitDirPath) {
        // scalastyle:off throwerror
        throw new AssertionError(s"File ($filePath) doesn't belong in the " +
          s"transaction log at $logBasePath.")
        // scalastyle:on throwerror
      }
    }
  }

  /** Whether to write allFiles in [[VersionChecksum.allFiles]] */
  private[delta] def allFilesInCrcWritePathEnabled(
      spark: SparkSession,
      snapshot: Snapshot): Boolean = {
    // disable if config is off.
    if (!spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_ENABLED)) return false

    // Also disable if all stats (structs/json) are disabled in checkpoints.
    // When checkpoint stats are disabled (both in terms of structs/json), then the
    // snapshot.allFiles from state reconstruction may/may not have stats (files coming from
    // checkpoint won't have stats and files coming from deltas will have stats).
    // But CRC.allFiles will have stats as VersionChecksum.allFiles is created
    // incrementally using each commit. To prevent this inconsistency, we disable the feature when
    // both json/struct stats are disabled for checkpoint.
    if (!Checkpoints.shouldWriteStatsAsJson(snapshot) &&
      !Checkpoints.shouldWriteStatsAsStruct(spark.sessionState.conf, snapshot)) {
      return false
    }

    // Disable if table is configured to collect stats on more than the default number of columns
    // to avoid bloating the .crc file.
    val numIndexedColsThreshold = spark.sessionState.conf
      .getConf(DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_THRESHOLD_INDEXED_COLS)
      .getOrElse(DataSkippingReaderConf.DATA_SKIPPING_NUM_INDEXED_COLS_DEFAULT_VALUE)
    val configuredNumIndexCols =
      DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.fromMetaData(snapshot.metadata)
    if (configuredNumIndexCols > numIndexedColsThreshold) return false

    true
  }

  /**
   * If true, force a verification of [[VersionChecksum.allFiles]] irrespective of the value of
   * DELTA_ALL_FILES_IN_CRC_VERIFICATION_MODE_ENABLED flag (if they're written).
   */
  private[delta] def allFilesInCrcVerificationForceEnabled(
      spark: SparkSession): Boolean = {
    val forceVerificationForNonUTCEnabled = spark.sessionState.conf.getConf(
      DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_FORCE_VERIFICATION_MODE_FOR_NON_UTC_ENABLED)
    if (!forceVerificationForNonUTCEnabled) return false

    // This is necessary because timestamps for older dates (pre-1883) are not correctly serialized
    // in non-UTC timezones due to unusual historical offsets (e.g. -07:52:58 for LA).
    // These serialization discrepancies can lead to spurious CRC verification failures.
    // By forcing verification of all files in non-UTC environments, we can continue to detect and
    // work towards fixing this issues.
    // Note: Display Name for UTC is Etc/UTC, so we check for UTC substring in the timezone.
    val sparkSessionTimeZone = spark.sessionState.conf.sessionLocalTimeZone
    val defaultJVMTimeZone = TimeZone.getDefault.getID
    val systemTimeZone = System.getProperty("user.timezone", "Etc/UTC")

    val isNonUtcTimeZone = List(sparkSessionTimeZone, defaultJVMTimeZone, systemTimeZone)
      .exists(!_.toLowerCase(Locale.ROOT).contains("utc"))

    isNonUtcTimeZone
  }

  /**
   * If true, do verification of [[VersionChecksum.allFiles]] computed by incremental commit CRC
   * by doing state-reconstruction.
   */
  private[delta] def allFilesInCrcVerificationEnabled(
      spark: SparkSession,
      snapshot: Snapshot): Boolean = {
    val verificationConfEnabled = spark.sessionState.conf.getConf(
      DeltaSQLConf.DELTA_ALL_FILES_IN_CRC_VERIFICATION_MODE_ENABLED)
    val shouldVerify = verificationConfEnabled || allFilesInCrcVerificationForceEnabled(spark)
    allFilesInCrcWritePathEnabled(spark, snapshot) && shouldVerify
  }

  /**
   * Don't include [[AddFile]]s in CRC if this commit is modifying the schema of table in some
   * way. This is to make sure we don't carry any DROPPED column from previous CRC to this CRC
   * forever and can start fresh from next commit.
   * If the oldSnapshot itself is missing, we don't incrementally compute the checksum.
   */
  private[delta] def shouldIncludeAddFilesInCrc(
      spark: SparkSession,
      snapshot: Snapshot,
      metadata: Metadata,
      effectiveLatestAMTCheckpointAtCommitVersion: Option[Checkpoint] = None): Boolean = {
    // An AMT table may carry AddFiles in the incremental CRC only when the manifest tree that will
    // back the resulting snapshot is ROOT-ONLY (no leaf manifests). This is because the incremental
    // AddFile-generation logic cannot handle back references (yet): it writes allFiles into the CRC
    // without them. Only leaf-resident files carry a back reference, so a root-only tree yields a
    // back-reference-free list that matches state reconstruction.
    // The tree is checked even when the read snapshot is not AMT because the commit that upgrades
    // the table to AMT can land a leaf bearing tree.
    if ((AMTUtils.amtSupported(snapshot.protocol, isPreviewCompatible = true) ||
        effectiveLatestAMTCheckpointAtCommitVersion.isDefined) &&
        !AMTUtils.isRootOnlyCheckpoint(effectiveLatestAMTCheckpointAtCommitVersion)) {
      return false
    }
    allFilesInCrcWritePathEnabled(spark, snapshot) &&
      (snapshot.version == -1 || snapshot.metadata.schema == metadata.schema)
  }

  /**
   * Return the set of properties for a given metadata and protocol.
   */
  def getProperties(metadata: Metadata, protocol: Protocol): mutable.Map[String, String] = {
    val base = new mutable.LinkedHashMap[String, String]()
    metadata.configuration.foreach { case (k, v) =>
      if (k != "path") {
        base.put(k, v)
      }
    }
    base.put(Protocol.MIN_READER_VERSION_PROP, protocol.minReaderVersion.toString)
    base.put(Protocol.MIN_WRITER_VERSION_PROP, protocol.minWriterVersion.toString)
    if (protocol.supportsReaderFeatures || protocol.supportsWriterFeatures) {
      val features = protocol.readerAndWriterFeatureNames.map(name =>
        s"${TableFeatureProtocolUtils.FEATURE_PROP_PREFIX}$name" ->
          TableFeatureProtocolUtils.FEATURE_PROP_SUPPORTED)
      base ++ features.toSeq.sorted
    } else {
      base
    }
  }

  /**
   * Gets the schema of a single parquet file by reading its footer. Code here is copied from
   * ParquetFileFormat.
   */
  private[delta] def getParquetFileSchemaAndRowCount(
      spark: SparkSession,
      deltaLog: DeltaLog,
      file: FileStatus): (StructType, Long) = {
    val conf = deltaLog.newDeltaHadoopConf()
    // Converter used to convert Parquet `MessageType` to Spark SQL `StructType`
    val converter = new ParquetToSparkSchemaConverter(spark.sessionState.conf)

    val parquetMetadata = {
      ParquetFileReader.readFooter(conf, file.getPath)
    }
    val rowCount = parquetMetadata.getBlocks.asScala.map(_.getRowCount).sum

    val footer = new Footer(file.getPath(), parquetMetadata)
    (ParquetFileFormat.readSchemaFromFooter(footer, converter), rowCount)
  }
}

/**
 * A dummy snapshot with only metadata and protocol specified. It is used for a targeted table
 * version that does not exist yet before commiting a change. This can be used to create a
 * DataFrame, or to derive the stats schema from an existing Parquet table when converting it to
 * Delta or cloning it to a Delta table prior to the actual snapshot being available after a commit.
 *
 * Note that the snapshot state reconstruction contains only the protocol and metadata - it does not
 * include add/remove actions, appids, or metadata domains, even if the actual table currently has
 * or will have them in the future.
 *
 * @param logPath the path to transaction log
 * @param deltaLog the delta log object
 * @param metadata the metadata of the table
 * @param protocolOpt the protocol version of the table (optional). If not specified, a default
 *                    protocol will be computed based on the metadata. This must be explicitly
 *                    specified when replacing an existing Delta table, otherwise using the metadata
 *                    to compute the protocol might result in a protocol downgrade for the table.
 */
class DummySnapshot(
    override val logPath: Path,
    override val deltaLog: DeltaLog,
    override val metadata: Metadata,
    domainMetadataOpt: Option[Seq[DomainMetadata]] = None,
    protocolOpt: Option[Protocol] = None)
  extends Snapshot(
    path = logPath,
    version = -1,
    logSegment = LogSegment.empty(logPath),
    deltaLog = deltaLog,
    checksumOpt = None
  ) {

  def this(logPath: Path, deltaLog: DeltaLog) = this(
    logPath,
    deltaLog,
    Metadata(
      configuration = DeltaConfigs.mergeGlobalConfigs(
        sqlConfs = SparkSession.active.sessionState.conf,
        tableConf = Map.empty,
        ignoreProtocolConfsOpt = Some(
          DeltaConfigs.ignoreProtocolDefaultsIsSet(
            sqlConfs = SparkSession.active.sessionState.conf,
            tableConf = deltaLog.allOptions))),
      createdTime = Some(System.currentTimeMillis())))

  override def stateDS: Dataset[SingleAction] = emptyDF.as[SingleAction]
  override def stateDF: DataFrame = emptyDF
  override def protocol: Protocol =
    protocolOpt.getOrElse(Protocol.forNewTable(spark, Some(metadata)))

  override def domainMetadata: Seq[DomainMetadata] = domainMetadataOpt.getOrElse(Seq.empty)
  override protected lazy val computedState: SnapshotState = initialState(metadata, protocol)
  // The base DV accessors gate on DV readability of this snapshot's protocol, but a dummy snapshot
  // seeds the incremental checksum of the first commit, which may enable DVs. Serve the
  // already-computed initial state directly so that checksum starts from zeroed DV metrics instead
  // of None, which would force a state reconstruction on the next commit.
  override def numDeletedRecordsOpt: Option[Long] = computedState.numDeletedRecordsOpt
  override def numDeletionVectorsOpt: Option[Long] = computedState.numDeletionVectorsOpt
  override def deletedRecordCountsHistogramOpt: Option[DeletedRecordCountsHistogram] =
    computedState.deletedRecordCountsHistogramOpt
  override protected[delta] lazy val getInCommitTimestampOpt: Option[Long] = None
  /* A dummy snapshot never has a manifest commit. */
  override lazy val lastManifestCommitOpt: Option[LastManifestCommit] = None
  _computedStateTriggered = true

  // The [[InitialSnapshot]] is not backed by any external commit-coordinator.
  override val tableCommitCoordinatorClientOpt: Option[TableCommitCoordinatorClient] = None

  // Commit 0 cannot be performed through a commit coordinator.
  override def getTableCommitCoordinatorForWrites: Option[TableCommitCoordinatorClient] = None

  override def timestamp: Long = -1L
}
