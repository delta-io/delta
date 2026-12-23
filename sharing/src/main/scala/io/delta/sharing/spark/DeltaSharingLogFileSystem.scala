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

package io.delta.sharing.spark

import java.io.{ByteArrayInputStream, FileNotFoundException}
import java.net.{URI, URLDecoder, URLEncoder}
import java.nio.charset.StandardCharsets

import scala.collection.JavaConverters._
import scala.collection.mutable.{ArrayBuffer, Builder}
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import org.apache.spark.sql.delta.Checkpoints
import org.apache.spark.sql.delta.actions.{Action, Metadata, Protocol}
import org.apache.spark.sql.delta.actions.{AddCDCFile, AddFile, DeletionVectorDescriptor, RemoveFile, SingleAction}
import org.apache.spark.sql.delta.coordinatedcommits.DeltaSharingSyntheticLogCommitCoordinatorProvider
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.util.FileNames
import com.google.common.hash.Hashing
import io.delta.sharing.client.util.JsonUtils
import io.delta.sharing.spark.DeltaSharingUtils.{DeltaSharingTableMetadata, FAKE_CHECKPOINT_BYTE_ARRAY}
import io.delta.storage.commit.CommitCoordinatorClient
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs._
import org.apache.hadoop.fs.permission.FsPermission
import org.apache.hadoop.util.Progressable

import org.apache.spark.SparkEnv
import org.apache.spark.delta.sharing.CachedTableManager
import org.apache.spark.internal.{Logging, LogKeys, MDC}
import org.apache.spark.storage.BlockId

/** Read-only file system for delta sharing log.
 * This is a faked file system to serve data under path delta-sharing-log:/. The delta log will be
 * prepared by DeltaSharingDataSource and its related classes, put in blockManager, and then serve
 * to DeltaLog with a path pointing to this file system.
 * In executor, when it tries to read data from the delta log, this file system class will return
 * the data fetched from the block manager.
 */
private[sharing] class DeltaSharingLogFileSystem
    extends FileSystem
    with Logging
    with DeltaSharingSyntheticLogCommitCoordinatorProvider {
  import DeltaSharingLogFileSystem._

  override def readOnlyCommitCoordinator(
      hadoopConf: Configuration): Option[CommitCoordinatorClient] =
    Some(new DeltaSharingSyntheticLogCommitCoordinatorClient(hadoopConf))

  override def getScheme: String = SCHEME

  override def getUri(): URI = URI.create(s"$SCHEME:///")

  override def open(f: Path, bufferSize: Int): FSDataInputStream = {
    if (FileNames.isCheckpointFile(f)) {
      new FSDataInputStream(
        new SeekableByteArrayInputStream(DeltaSharingUtils.FAKE_CHECKPOINT_BYTE_ARRAY)
      )
    } else if (FileNames.isDeltaFile(f)) {
      val iterator =
        SparkEnv.get.blockManager.get[String](getDeltaSharingLogBlockId(f.toString)) match {
          case Some(block) => block.data.asInstanceOf[Iterator[String]]
          case _ => throw new FileNotFoundException(s"Failed to open delta log file: $f.")
        }
      // Explicitly call hasNext to allow the reader lock on the block to be released.
      val arrayBuilder = Array.newBuilder[Byte]
      while (iterator.hasNext) {
        val actionJsonStr = iterator.next()
        arrayBuilder ++= actionJsonStr.getBytes(StandardCharsets.UTF_8)
      }
      // We still have to load the full content of a delta log file in memory to serve them.
      // This still exposes the risk of OOM.
      new FSDataInputStream(new SeekableByteArrayInputStream(arrayBuilder.result()))
    } else {
      val content = getBlockAndReleaseLockHelper[String](f, None, "open")
      new FSDataInputStream(new SeekableByteArrayInputStream(
        content.getBytes(StandardCharsets.UTF_8)
      ))
    }
  }

  override def exists(f: Path): Boolean = {
    // The reason of using the variable exists is to allow us to explicitly release the reader lock
    // on the blockId.
    val blockId = getDeltaSharingLogBlockId(f.toString)
    val exists = SparkEnv.get.blockManager.get(blockId).isDefined
    if (exists) {
      releaseLockHelper(blockId)
    }
    exists
  }

  // Delta sharing log file system serves checkpoint file with a CONSTANT value so we construct the
  // FileStatus when the function is being called.
  // For other files, they will be constructed and put into block manager when constructing the
  // delta log based on the rpc response from the server.
  override def getFileStatus(f: Path): FileStatus = {
    val status = if (FileNames.isCheckpointFile(f)) {
      DeltaSharingLogFileStatus(
        path = f.toString,
        size = FAKE_CHECKPOINT_BYTE_ARRAY.size,
        modificationTime = 0L
      )
    } else {
      getBlockAndReleaseLockHelper[DeltaSharingLogFileStatus](f, Some("_status"), "getFileStatus")
    }

    new FileStatus(
      /* length */ status.size,
      /* isdir */ false,
      /* block_replication */ 0,
      /* blocksize */ 1,
      /* modification_time */ status.modificationTime,
      /* path */ new Path(status.path)
    )
  }

  /**
   * @param f: a Path pointing to a delta log directory of a delta sharing table, example:
   *            delta-sharing-log:/customized-delta-sharing-table/_delta_log
   *            The iterator contains a list of tuple(json_file_path, json_file_size) which are
   *            pre-prepared and set in the block manager by DeltaSharingDataSource and its related
   *            classes.
   * @return the list of json files under the /_delta_log directory, if prepared.
   */
  override def listStatus(f: Path): Array[FileStatus] = {
    val iterator =
      SparkEnv.get.blockManager
        .get[DeltaSharingLogFileStatus](getDeltaSharingLogBlockId(f.toString)) match {
        case Some(block) => block.data.asInstanceOf[Iterator[DeltaSharingLogFileStatus]]
        case _ => throw new FileNotFoundException(s"Failed to listStatus for path: $f.")
      }

    // Explicitly call hasNext to allow the reader lock on the block to be released.
    val arrayBuilder = Array.newBuilder[FileStatus]
    while (iterator.hasNext) {
      val fileStatus = iterator.next()
      arrayBuilder += new FileStatus(
        /* length */ fileStatus.size,
        /* isdir */ false,
        /* block_replication */ 0,
        /* blocksize */ 1,
        /* modification_time */ fileStatus.modificationTime,
        /* path */ new Path(fileStatus.path)
      )
    }
    arrayBuilder.result()
  }

  override def create(
      f: Path,
      permission: FsPermission,
      overwrite: Boolean,
      bufferSize: Int,
      replication: Short,
      blockSize: Long,
      progress: Progressable): FSDataOutputStream = {
    throw new UnsupportedOperationException(s"create: $f")
  }

  override def append(f: Path, bufferSize: Int, progress: Progressable): FSDataOutputStream = {
    throw new UnsupportedOperationException(s"append: $f")
  }

  override def rename(src: Path, dst: Path): Boolean = {
    throw new UnsupportedOperationException(s"rename: src:$src, dst:$dst")
  }

  override def delete(f: Path, recursive: Boolean): Boolean = {
    throw new UnsupportedOperationException(s"delete: $f")
  }
  override def listStatusIterator(f: Path): RemoteIterator[FileStatus] = {
    throw new UnsupportedOperationException(s"listStatusIterator: $f")
  }

  override def setWorkingDirectory(newDir: Path): Unit =
    throw new UnsupportedOperationException(s"setWorkingDirectory: $newDir")

  override def getWorkingDirectory: Path = new Path(getUri)

  override def mkdirs(f: Path, permission: FsPermission): Boolean = {
    throw new UnsupportedOperationException(s"mkdirs: $f")
  }

  override def close(): Unit = {
    super.close()
  }

  private def getBlockAndReleaseLockHelper[T: ClassTag](
      f: Path, suffix: Option[String], caller: String): T = {
    val blockId = getDeltaSharingLogBlockId(suffix.foldLeft(f.toString)(_ + _))
    val result = SparkEnv.get.blockManager.getSingle[T](blockId).getOrElse {
      throw new FileNotFoundException(s"Failed to $caller for $f.")
    }
    releaseLockHelper(blockId)

    result
  }

  private def releaseLockHelper(blockId: BlockId): Unit = {
    try {
      SparkEnv.get.blockManager.releaseLock(blockId)
    } catch {
      // releaseLock may fail when the lock is not hold by this thread, we are not exactly sure
      // when it fails or not, but no need to fail the entire delta sharing query.
      case e: Throwable => logWarning(s"Error while releasing lock for blockId:$blockId: $e.")
    }
  }
}

/**
 * A case class including the metadata for the constructed delta log based on the delta sharing
 * rpc response.
 * @param idToUrl stores the id to url mapping, used to register to CachedTableManager
 * @param minUrlExpirationTimestamp used to indicate when to refresh urls in CachedTableManager
 * @param numFileActionsInMinVersionOpt This is needed because DeltaSource is not advancing the
 *                                      offset to the next version automatically when scanning
 *                                      through a snapshot, so DeltaSharingSource needs to count the
 *                                      number of files in the min version and advance the offset to
 *                                      the next version when the offset is at the last index of the
 *                                      version.
 * @param minVersion  minVersion of all the files returned from server
 * @param maxVersion  maxVersion of all the files returned from server
 */
case class ConstructedDeltaLogMetadata(
    idToUrl: Map[String, String],
    minUrlExpirationTimestamp: Option[Long],
    numFileActionsInMinVersionOpt: Option[Int],
    minVersion: Long,
    maxVersion: Long)

/** Public constants for DeltaSharingLogFileSystem accessible visible outside the package */
object DeltaSharingLogFileSystemConstants {
  /** The URI scheme used for delta-sharing fake delta-logs. */
  final val SCHEME = "delta-sharing-log"
}

private[sharing] object DeltaSharingLogFileSystem extends Logging {

  val SCHEME = DeltaSharingLogFileSystemConstants.SCHEME

  private val LEGACY_BLOCK_ID_PREFIX = "test_"

  // It starts with test_ to match the prefix of TestBlockId.
  // In the meantime, we'll investigate in an option to add a general purposed BlockId subclass
  // and use it in delta sharing.
  val DELTA_SHARING_LOG_BLOCK_ID_PREFIX = "test_delta-sharing-log:"

  private val DELTA_LOG_MARKER = "/_delta_log"

  private def hashPath(path: String): String = {
    Hashing.sha256().hashString(path, StandardCharsets.UTF_8).toString
  }

  private def deltaLogScope(path: String): String = {
    val markerIndex = path.indexOf(s"$DELTA_LOG_MARKER/")
    if (markerIndex < 0) path else path.substring(0, markerIndex + DELTA_LOG_MARKER.length)
  }

  private def blockIdPrefix(deltaLogPath: String): String = {
    s"$DELTA_SHARING_LOG_BLOCK_ID_PREFIX${hashPath(deltaLogPath)}_"
  }

  def getDeltaSharingLogBlockId(path: String): BlockId = {
    // DiskBlockManager uses the block name as a local filename. A log URI contains slashes,
    // so it cannot be used directly when the block is written to disk.
    val scope = deltaLogScope(path)
    val relativePath = path.stripPrefix(scope)
    val suffix = if (relativePath.isEmpty) {
      "listing"
    } else {
      relativePath.stripPrefix("/")
    }
    BlockId(blockIdPrefix(scope) + suffix)
  }

  /**
   * Encode `tablePath` to a `Path` in the following format:
   *
   * ```
   * delta-sharing-log:///<url encoded table path>
   * ```
   *
   * This format can be decoded by `DeltaSharingLogFileSystem.decode`.
   * It will be used to:
   * 1) construct a DeltaLog class which points to a delta sharing table.
   * 2) construct a block id to look for commit files of the delta sharing table.
   */
  def encode(tablePath: String): Path = {
    val encodedTablePath = URLEncoder.encode(tablePath, "UTF-8")
    new Path(s"$SCHEME:///$encodedTablePath")
  }

  def decode(path: Path): String = {
    val encodedTablePath = path.toString
      .stripPrefix(s"$SCHEME:///")
      .stripPrefix(s"$SCHEME:/")
    URLDecoder.decode(encodedTablePath, "UTF-8")
  }

  // Convert a deletion vector path to a delta sharing path.
  // Only paths needs to be converted since it's pre-signed url. Inline DV should be handled
  // in place. And UUID should throw error since it should be converted to pre-signed url when
  // returned from the server.
  private def getDeltaSharingDeletionVectorDescriptor(
      fileAction: model.DeltaSharingFileAction,
      customTablePath: String): DeletionVectorDescriptor = {
    if (fileAction.getDeletionVectorOpt.isEmpty) {
      null
    } else {
      val deletionVector = fileAction.getDeletionVectorOpt.get
      deletionVector.storageType match {
        case DeletionVectorDescriptor.PATH_DV_MARKER =>
          deletionVector.copy(
            pathOrInlineDv = fileAction.getDeletionVectorDeltaSharingPath(customTablePath)
          )
        case DeletionVectorDescriptor.INLINE_DV_MARKER => deletionVector
        case storageType =>
          throw new IllegalStateException(
            s"Unexpected DV storage type:" +
            s"$storageType in the delta sharing response for ${fileAction.json}."
          )
      }
    }
  }

  /**
   * Convert DeltaSharingFileAction with delta sharing file path and serialize as json to store in
   * the delta log.
   *
   * @param fileAction               The DeltaSharingFileAction to convert.
   * @param customTablePath The table path used to construct action.path field.
   * @return json serialization of delta action.
   */
  private def getActionWithDeltaSharingPath(
      fileAction: model.DeltaSharingFileAction,
      customTablePath: String): String = {
    val deltaSharingPath = fileAction.getDeltaSharingPath(customTablePath)
    val newSingleAction = fileAction.deltaSingleAction.unwrap match {
      case add: AddFile =>
        add.copy(
          path = deltaSharingPath,
          deletionVector = getDeltaSharingDeletionVectorDescriptor(fileAction, customTablePath)
        )
      case cdc: AddCDCFile =>
        assert(
          cdc.deletionVector == null,
          "deletionVector not null in the AddCDCFile from delta" +
          s" sharing response: ${cdc.json}"
        )
        cdc.copy(path = deltaSharingPath)
      case remove: RemoveFile =>
        remove.copy(
          path = deltaSharingPath,
          deletionVector = getDeltaSharingDeletionVectorDescriptor(fileAction, customTablePath)
        )
      case action =>
        throw new IllegalStateException(
          s"unexpected action in delta sharing " +
          s"response: ${action.json}"
        )
    }
    newSingleAction.json
  }

  // Sort by id to keep a stable order of the files within a version in the delta log.
  private def deltaSharingFileActionIncreaseOrderFunc(
      f1: model.DeltaSharingFileAction,
      f2: model.DeltaSharingFileAction): Boolean = {
    f1.id < f2.id
  }

  /**
   * Cleanup the delta log upon explicit stop of a query on a delta sharing table.
   *
   * @param deltaLogPath deltaLogPath is constructed per query with credential scope id as prefix
   *                     and a uuid as suffix, which is very unique to the query and won't interfere
   *                     with other queries.
   */
  def tryToCleanUpDeltaLog(deltaLogPath: String): Unit = {
    val legacyPrefix = LEGACY_BLOCK_ID_PREFIX + deltaLogPath
    val flatPrefix = blockIdPrefix(deltaLogPath)
    def shouldCleanUp(blockId: BlockId): Boolean = {
      // deltaLogPath is constructed per query with credential scope id as prefix and a uuid as
      // suffix, which is very unique to the query and won't interfere with other queries.
      blockId.name.startsWith(legacyPrefix) || blockId.name.startsWith(flatPrefix)
    }

    val blockManager = SparkEnv.get.blockManager
    val matchingBlockIds = blockManager.getMatchingBlockIds(shouldCleanUp(_))
    logInfo(
      s"Trying to clean up ${matchingBlockIds.size} blocks for $deltaLogPath."
    )

    val problematicBlockIds = Seq.newBuilder[BlockId]
    matchingBlockIds.foreach { b =>
      try {
        blockManager.removeBlock(b)
      } catch {
        case _: Throwable => problematicBlockIds += b
      }
    }

    val problematicBlockIdsSeq = problematicBlockIds.result().toSeq
    if (problematicBlockIdsSeq.size > 0) {
      logWarning(
        s"Done cleaning up ${matchingBlockIds.size} blocks for $deltaLogPath, but " +
        s"failed to remove: ${problematicBlockIdsSeq}."
      )
    } else {
      logInfo(
        s"Done cleaning up ${matchingBlockIds.size} blocks for $deltaLogPath."
      )
    }
  }

  private def prepareCheckpointFile(
    deltaLogPath: String,
    checkpointVersion: Long,
    fileSizeTsSeq: Builder[DeltaSharingLogFileStatus, Seq[DeltaSharingLogFileStatus]]): Unit = {
    // 1) store the checkpoint byte array in BlockManager for future read.
    val checkpointParquetFileName =
      FileNames.checkpointFileSingular(new Path(deltaLogPath), checkpointVersion).toString
    fileSizeTsSeq += DeltaSharingLogFileStatus(
      path = checkpointParquetFileName,
      size = FAKE_CHECKPOINT_BYTE_ARRAY.size,
      modificationTime = 0L
    )

    // 2) Prepare the content for _last_checkpoint
    val lastCheckpointContent =
      s"""{"version":${checkpointVersion},"size":${FAKE_CHECKPOINT_BYTE_ARRAY.size}}"""
    val lastCheckpointPath = new Path(deltaLogPath, "_last_checkpoint").toString
    fileSizeTsSeq += DeltaSharingLogFileStatus(
      path = lastCheckpointPath,
      size = lastCheckpointContent.length,
      modificationTime = 0L
    )
    DeltaSharingUtils.overrideSingleBlock[String](
      blockId = getDeltaSharingLogBlockId(lastCheckpointPath),
      value = lastCheckpointContent
    )
  }

  /** Returns the latest protocol and metadata lines in files, or None if either is missing. */
  private def compactProtocolAndMetadata(
      files: Seq[DeltaSharingLogFileStatus]): Option[String] = {
    var protocol: Option[String] = None
    var metadata: Option[String] = None
    // Synthetic log construction writes state actions before file actions in each version.
    // Search backward and stop parsing each file when its file actions begin.
    files.reverseIterator.takeWhile(_ => protocol.isEmpty || metadata.isEmpty).foreach { file =>
      val blockId = getDeltaSharingLogBlockId(file.path)
      val iterator = SparkEnv.get.blockManager.get[String](blockId).getOrElse {
        throw new FileNotFoundException(s"Failed to compact delta log file: ${file.path}.")
      }.data.asInstanceOf[Iterator[String]]
      var inspectingStatePrefix = true
      var fileProtocol: Option[String] = None
      var fileMetadata: Option[String] = None
      try {
        while (iterator.hasNext && inspectingStatePrefix) {
          val lines = iterator.next().split("\n").iterator.filter(_.nonEmpty)
          while (lines.hasNext && inspectingStatePrefix) {
            val line = lines.next()
            Action.fromJson(line) match {
              case _: Protocol => fileProtocol = Some(line)
              case _: Metadata => fileMetadata = Some(line)
              case _ => inspectingStatePrefix = false
            }
          }
        }
      } finally {
        // Release the read lock without deserializing the rest of the block. A fully read
        // iterator has already released it.
        if (iterator.hasNext) SparkEnv.get.blockManager.releaseLock(blockId)
      }
      if (protocol.isEmpty) protocol = fileProtocol
      if (metadata.isEmpty) metadata = fileMetadata
    }
    for (p <- protocol; m <- metadata) yield p + "\n" + m + "\n"
  }

  private def updateListingDeltaLog(deltaLogPath: String, checkpointVersion: Long): Unit = {
    val fileSizeTsSeq = Seq.newBuilder[DeltaSharingLogFileStatus]
    prepareCheckpointFile(deltaLogPath, checkpointVersion, fileSizeTsSeq)

    val iterator = SparkEnv.get.blockManager
      .get[DeltaSharingLogFileStatus](getDeltaSharingLogBlockId(deltaLogPath)) match {
      case Some(block) => block.data.asInstanceOf[Iterator[DeltaSharingLogFileStatus]]
      case _ => throw new FileNotFoundException(s"Failed to list files for path: $deltaLogPath.")
    }
    // Explicitly materialize iterator to allow the reader lock on the block to be released.
    val files = iterator.flatMap { deltaSharingLogFileStatus =>
      val filePath = new Path(deltaSharingLogFileStatus.path)
      filePath match {
        case FileNames.CheckpointFile(_, version) if version > checkpointVersion =>
          Some(deltaSharingLogFileStatus)
        case FileNames.DeltaFile(_, version) if version > checkpointVersion =>
          Some(deltaSharingLogFileStatus)
        case _ => None
      }
    }.toIndexedSeq

    DeltaSharingUtils.overrideIteratorBlock[DeltaSharingLogFileStatus](
      getDeltaSharingLogBlockId(deltaLogPath),
      (fileSizeTsSeq.result() ++ files).toIterator
    )
  }

  // Separate from this object so the cleanup without preserved state keeps its logging unchanged.
  private object CleanupUsageLogger extends DeltaLogging {
    def recordMissingProtocolAndMetadata(maxVersion: Long, boundaryVersion: Long): Unit =
      recordDeltaEvent(
        null,
        "delta.sharing.streaming.logCleanup.missingProtocolAndMetadata",
        data = Map("maxVersion" -> maxVersion, "boundaryVersion" -> boundaryVersion))
  }

  /**
   * The preserving counterpart of updateListingDeltaLog. It rewrites the newest listed JSON at or
   * before maxVersion to hold only the latest protocol and metadata, and lists it after an empty
   * checkpoint one version earlier. Keeping a JSON lets the synthetic coordinator report a version.
   * Returns the blocks cleanup must keep, or None to skip this round. This drops the boundary's
   * file actions, so it relies on the caller cleaning up only versions the stream has finished
   * reading, on the same thread as its reads.
   */
  private def updateListingPreservingProtocolAndMetadata(
      deltaLogPath: String,
      maxVersion: Long): Option[Set[BlockId]] = {
    val iterator = SparkEnv.get.blockManager
      .get[DeltaSharingLogFileStatus](getDeltaSharingLogBlockId(deltaLogPath)) match {
      case Some(block) => block.data.asInstanceOf[Iterator[DeltaSharingLogFileStatus]]
      case _ => throw new FileNotFoundException(s"Failed to list files for path: $deltaLogPath.")
    }
    // Materialize the iterator to release the listing's reader lock before replacing it.
    val jsonFiles = iterator.flatMap { file =>
      new Path(file.path) match {
        case FileNames.DeltaFile(_, version) => Some(version -> file)
        case _ => None
      }
    }.toIndexedSeq.sortBy(_._1)

    val (boundaryVersion, boundary) = jsonFiles.filter(_._1 <= maxVersion).lastOption match {
      case Some(versionAndFile) => versionAndFile
      case None =>
        // A refetch rebuilt the log after maxVersion, seeding its first JSON with protocol and
        // metadata. The blocks at or before maxVersion are no longer listed, so remove them.
        return Some(Set.empty)
    }
    val content = compactProtocolAndMetadata(jsonFiles.collect {
      case (version, file) if version <= boundaryVersion => file
    }) match {
      case Some(state) => state
      case None =>
        logWarning(log"Skipping clean up previous blocks for " +
          log"${MDC(LogKeys.PATH, deltaLogPath)} because it has no protocol and metadata at " +
          log"or before version ${MDC(LogKeys.VERSION_NUM, boundaryVersion)}.")
        CleanupUsageLogger.recordMissingProtocolAndMetadata(maxVersion, boundaryVersion)
        return None
    }

    val boundaryBlockId = getDeltaSharingLogBlockId(boundary.path)
    DeltaSharingUtils.overrideIteratorBlock[String](boundaryBlockId, Iterator(content))
    val fileSizeTsSeq = Seq.newBuilder[DeltaSharingLogFileStatus]
    // Place an empty checkpoint before the boundary so Delta can skip old JSON files while
    // still replaying the boundary's protocol and metadata.
    if (boundaryVersion > 0) {
      prepareCheckpointFile(deltaLogPath, boundaryVersion - 1, fileSizeTsSeq)
    } else {
      SparkEnv.get.blockManager.removeBlock(getDeltaSharingLogBlockId(
        new Path(deltaLogPath, Checkpoints.LAST_CHECKPOINT_FILE_NAME).toString))
    }
    val compactedBoundary =
      boundary.copy(size = content.getBytes(StandardCharsets.UTF_8).length)
    val laterFiles = jsonFiles.collect { case (version, file) if version > boundaryVersion => file }
    DeltaSharingUtils.overrideIteratorBlock[DeltaSharingLogFileStatus](
      getDeltaSharingLogBlockId(deltaLogPath),
      (fileSizeTsSeq.result() ++ (compactedBoundary +: laterFiles)).toIterator
    )
    Some(Set(boundaryBlockId))
  }

  /**
   * @param deltaLogPath The delta log directory to clean up. It is constructed per query with
   *                     credential scope id as prefix and a uuid as suffix, which is very unique
   *                     to the query and won't interfere with other queries.
   * @param maxVersion maxVersion to clean up, inclusive, except for the boundary JSON when
   *                   preserveProtocolAndMetadata is true.
   * @param preserveProtocolAndMetadata Whether to preserve protocol and metadata in the first
   *                                    retained JSON, after an empty checkpoint.
   */
  def tryToCleanUpPreviousBlocks(
      deltaLogPath: String,
      maxVersion: Long,
      preserveProtocolAndMetadata: Boolean): Unit = {
    if (maxVersion < 0) {
      logInfo(
        s"Skipping clean up previous blocks for $deltaLogPath because maxVersion(" +
        s"$maxVersion) < 0."
      )
      return
    }

    val legacyPrefix = LEGACY_BLOCK_ID_PREFIX + deltaLogPath
    val flatPrefix = blockIdPrefix(deltaLogPath)
    def shouldCleanUp(blockId: BlockId): Boolean = {
      if (blockId.name.startsWith(legacyPrefix)) {
        FileNames.getFileVersionOpt(new Path(blockId.name.stripPrefix(LEGACY_BLOCK_ID_PREFIX)))
          .exists(_ <= maxVersion)
      } else if (blockId.name.startsWith(flatPrefix)) {
        val relativePath = blockId.name.stripPrefix(flatPrefix)
        FileNames.getFileVersionOpt(new Path(deltaLogPath, relativePath)).exists(_ <= maxVersion)
      } else {
        false
      }
    }

    val blockManager = SparkEnv.get.blockManager
    var keptBlockIds = Set.empty[BlockId]
    // 1) try to update the listing of the delta log files:
    //   - add a new checkpoint at maxVersion.
    //   - update the _last_checkpoint file.
    //   - update the result of listStatus for deltaLogPath.
    // With preserveProtocolAndMetadata, keep the compacted boundary JSON instead, or skip.
    try {
      if (preserveProtocolAndMetadata) {
        updateListingPreservingProtocolAndMetadata(deltaLogPath, maxVersion) match {
          case Some(kept) => keptBlockIds = kept
          case None => return
        }
      } else {
        updateListingDeltaLog(deltaLogPath, maxVersion)
      }
    } catch {
      case NonFatal(e) =>
        logWarning(
          s"Stopped cleaning up the delta log for [$deltaLogPath], because updating the " +
            s"listStatus of deltaLog() failed due to [${e.toString}]."
        )
        return
    }

    // 2) try to clean up the delta log (.json) file for each version that has been read.
    val matchingBlockIds = blockManager.getMatchingBlockIds(
      if (preserveProtocolAndMetadata) id => !keptBlockIds.contains(id) && shouldCleanUp(id)
      else shouldCleanUp(_))
    logInfo(
      s"Trying to clean up ${matchingBlockIds.size} previous blocks for $deltaLogPath " +
      s"before version: $maxVersion."
    )

    val problematicBlockIds = Seq.newBuilder[BlockId]
    matchingBlockIds.foreach { b =>
      try {
        blockManager.removeBlock(b)
      } catch {
        case _: Throwable => problematicBlockIds += b
      }
    }

    val problematicBlockIdsSeq = problematicBlockIds.result().toSeq
    if (problematicBlockIdsSeq.size > 0) {
      logWarning(
        s"Done cleaning up ${matchingBlockIds.size} previous blocks for $deltaLogPath " +
        s"before version: $maxVersion, but failed to remove: ${problematicBlockIdsSeq}."
      )
    } else {
      logInfo(
        s"Done cleaning up ${matchingBlockIds.size} previous blocks for $deltaLogPath " +
        s"before version: $maxVersion."
      )
    }
  }

  /**
   * Construct local delta log based on delta log actions returned from delta sharing server.
   *
   * @param lines           a list of delta actions, to be processed and put in the local delta log,
   *                        each action contains a version field to indicate the version of log to
   *                        put it in.
   * @param customTablePath query customized table path, used to construct action.path field for
   *                        DeltaSharingFileSystem
   * @param startingVersionOpt If set, used to construct the delta file (.json log file) from the
   *                           given startingVersion. This is needed by DeltaSharingSource to
   *                           construct the delta log for the rpc no matter if there are files in
   *                           that version or not, so DeltaSource can read delta actions from the
   *                           starting version (instead from checkpoint).
   * @param endingVersionOpt If set, used to construct the delta file (.json log file) until the
   *                         given endingVersion. This is needed by DeltaSharingSource to construct
   *                         the delta log for the rpc no matter if there are files in that version
   *                         or not.
   *                         NOTE: DeltaSource will not advance the offset if there are no files in
   *                         a version of the delta log, but we still create the delta log file for
   *                         that version to avoid missing delta log (json) files.
   * @return ConstructedDeltaLogMetadata, which contains 3 fields:
   *          - idToUrl: mapping from file id to pre-signed url
   *          - minUrlExpirationTimestamp timestamp indicating the when to refresh pre-signed urls.
   *            Both are used to register to CachedTableManager.
   *          - maxVersion: the max version returned in the http response, used by
   *            DeltaSharingSource to quickly understand the progress of rpcs from the server.
   */
  def constructLocalDeltaLogAcrossVersions(
      lines: Seq[String],
      customTablePath: String,
      startingVersionOpt: Option[Long],
      endingVersionOpt: Option[Long]): ConstructedDeltaLogMetadata = {
    val startTime = System.currentTimeMillis()
    assert(
      startingVersionOpt.isDefined == endingVersionOpt.isDefined,
      s"startingVersionOpt($startingVersionOpt) and endingVersionOpt($endingVersionOpt) should be" +
      " both defined or not."
    )
    if (startingVersionOpt.isDefined) {
      assert(
        startingVersionOpt.get <= endingVersionOpt.get,
        s"startingVersionOpt($startingVersionOpt) must be smaller than " +
        s"endingVersionOpt($endingVersionOpt)."
      )
    }
    var minVersion = Long.MaxValue
    var maxVersion = 0L
    var minUrlExpirationTimestamp: Option[Long] = None
    val idToUrl = scala.collection.mutable.Map[String, String]()
    val versionToDeltaSharingFileActions =
      scala.collection.mutable.Map[Long, ArrayBuffer[model.DeltaSharingFileAction]]()
    val versionToMetadata = scala.collection.mutable.Map[Long, model.DeltaSharingMetadata]()
    val versionToProtocol = scala.collection.mutable.Map[Long, model.DeltaSharingProtocol]()
    val versionToJsonLogBuilderMap = scala.collection.mutable.Map[Long, ArrayBuffer[String]]()
    val versionToJsonLogSize = scala.collection.mutable.Map[Long, Long]().withDefaultValue(0L)
    var numFileActionsInMinVersion = 0
    val versionToTimestampMap = scala.collection.mutable.Map[Long, Long]()
    var startingMetadataLineOpt: Option[String] = None
    var startingProtocolLineOpt: Option[String] = None

    lines.foreach { line =>
      val action = JsonUtils.fromJson[model.DeltaSharingSingleAction](line).unwrap
      action match {
        case fileAction: model.DeltaSharingFileAction =>
          minVersion = minVersion.min(fileAction.version)
          maxVersion = maxVersion.max(fileAction.version)
          // Store file actions in an array to sort them based on id later.
          versionToDeltaSharingFileActions.getOrElseUpdate(
            fileAction.version,
            ArrayBuffer[model.DeltaSharingFileAction]()
          ) += fileAction
        case metadata: model.DeltaSharingMetadata =>
          if (metadata.version != null) {
            // This is to handle the cdf and streaming query result.
            minVersion = minVersion.min(metadata.version)
            maxVersion = maxVersion.max(metadata.version)
            versionToMetadata(metadata.version) = metadata
            if (metadata.version == minVersion) {
              startingMetadataLineOpt = Some(metadata.deltaMetadata.json + "\n")
            }
          } else {
            // This is to handle the snapshot query result from DeltaSharingSource.
            startingMetadataLineOpt = Some(metadata.deltaMetadata.json + "\n")
          }
        case protocol: model.DeltaSharingProtocol =>
          if (protocol.version != null) {
            // This is to handle the cdf and streaming query result when the client opts in to
            // historical protocols: the server streams a Protocol for each protocol change inside
            // the version range, each carrying the version it was committed at. Mirror the
            // versioned metadata handling above: the head protocol (at minVersion) seeds
            // minVersion.json, and later protocol changes are written to their own version.json.
            minVersion = minVersion.min(protocol.version)
            maxVersion = maxVersion.max(protocol.version)
            versionToProtocol(protocol.version) = protocol
            if (protocol.version == minVersion) {
              startingProtocolLineOpt = Some(protocol.deltaProtocol.json + "\n")
            }
          } else {
            // This is to handle the snapshot query result, or the response of a server that
            // doesn't emit historical protocols: a single head protocol with no version.
            startingProtocolLineOpt = Some(protocol.deltaProtocol.json + "\n")
          }
        case _ => // do nothing, ignore the line.
      }
    }

    if (startingVersionOpt.isDefined) {
      minVersion = minVersion.min(startingVersionOpt.get)
    } else if (minVersion == Long.MaxValue) {
      // This means there are no files returned from server for this cdf request.
      // A 0.json file will be prepared with metadata and protocol only.
      minVersion = 0
    }
    if (endingVersionOpt.isDefined) {
      maxVersion = maxVersion.max(endingVersionOpt.get)
    }
    // Store the starting protocol and metadata in the minVersion.json.
    val protocolAndMetadataStr = startingMetadataLineOpt.getOrElse("") + startingProtocolLineOpt
        .getOrElse("")
    versionToJsonLogBuilderMap.getOrElseUpdate(
      minVersion,
      ArrayBuffer[String]()
    ) += protocolAndMetadataStr
    versionToJsonLogSize(minVersion) += protocolAndMetadataStr.getBytes(
      StandardCharsets.UTF_8
    ).length
    numFileActionsInMinVersion = versionToDeltaSharingFileActions
      .getOrElseUpdate(minVersion, ArrayBuffer[model.DeltaSharingFileAction]())
      .size

    // Write metadata to the delta log json file.
    versionToMetadata.foreach {
      case (version, metadata) =>
        if (version != minVersion) {
          val metadataStr = metadata.deltaMetadata.json + "\n"
          versionToJsonLogBuilderMap.getOrElseUpdate(
            version,
            ArrayBuffer[String]()
          ) += metadataStr
          versionToJsonLogSize(version) += metadataStr.getBytes(StandardCharsets.UTF_8).length
        }
    }
    // Write historical protocols to the delta log json file. The head protocol at minVersion is
    // already seeded into minVersion.json above (via startingProtocolLineOpt), so only later
    // protocol changes are written here, mirroring the historical metadata handling.
    versionToProtocol.foreach {
      case (version, protocol) =>
        if (version != minVersion) {
          val protocolStr = protocol.deltaProtocol.json + "\n"
          versionToJsonLogBuilderMap.getOrElseUpdate(
            version,
            ArrayBuffer[String]()
          ) += protocolStr
          versionToJsonLogSize(version) += protocolStr.getBytes(StandardCharsets.UTF_8).length
        }
    }
    // Write file actions to the delta log json file. Cleanup compaction reads a version's protocol
    // and metadata only before its first file action, so they must be written first.
    var previousIdOpt: Option[String] = None
    versionToDeltaSharingFileActions.foreach {
      case (version, actions) =>
        previousIdOpt = None
        actions.toSeq.sortWith(deltaSharingFileActionIncreaseOrderFunc).foreach { fileAction =>
          assert(
            // Using > instead of >= because there can be a removeFile and addFile pointing to the
            // same parquet file which result in the same file id, since id is a hash of file path.
            // This is ok because eventually it can read data out of the correct parquet file.
            !previousIdOpt.exists(_ > fileAction.id),
            s"fileActions must be in increasing order by id: ${previousIdOpt} is not smaller than" +
            s" ${fileAction.id}, in version:$version."
          )
          previousIdOpt = Some(fileAction.id)

          // 1. build it to url mapping
          idToUrl(fileAction.id) = fileAction.path
          if (DeltaSharingUtils.requiresIdToUrlForDV(fileAction.getDeletionVectorOpt)) {
            idToUrl(fileAction.deletionVectorFileId) =
              fileAction.getDeletionVectorOpt.get.pathOrInlineDv
          }

          // 2. prepare json log content.
          versionToTimestampMap.getOrElseUpdate(version, fileAction.timestamp)
          val actionJsonStr = getActionWithDeltaSharingPath(fileAction, customTablePath) + "\n"
          versionToJsonLogBuilderMap.getOrElseUpdate(
            version,
            ArrayBuffer[String]()
          ) += actionJsonStr
          versionToJsonLogSize(version) += actionJsonStr.getBytes(StandardCharsets.UTF_8).length

          // 3. process expiration timestamp
          if (fileAction.expirationTimestamp != null) {
            minUrlExpirationTimestamp = minUrlExpirationTimestamp
              .filter(_ < fileAction.expirationTimestamp)
              .orElse(Some(fileAction.expirationTimestamp))
          }
        }
    }

    val encodedTablePath = DeltaSharingLogFileSystem.encode(customTablePath)
    val deltaLogPath = s"${encodedTablePath.toString}/_delta_log"
    val fileSizeTsSeq = Seq.newBuilder[DeltaSharingLogFileStatus]

    if (minVersion > 0) {
      // If the minVersion is not 0 in the response, then prepare checkpoint at minVersion - 1:
      // need to prepare two files: 1) (minVersion-1).checkpoint.parquet 2) _last_checkpoint
      prepareCheckpointFile(
        deltaLogPath, checkpointVersion = minVersion - 1, fileSizeTsSeq = fileSizeTsSeq)
    }

    for (version <- minVersion to maxVersion) {
      val jsonFilePath = FileNames.unsafeDeltaFile(new Path(deltaLogPath), version).toString
      DeltaSharingUtils.overrideIteratorBlock[String](
        getDeltaSharingLogBlockId(jsonFilePath),
        versionToJsonLogBuilderMap.getOrElse(version, Seq.empty).toIterator
      )
      fileSizeTsSeq += DeltaSharingLogFileStatus(
        path = jsonFilePath,
        size = versionToJsonLogSize.getOrElse(version, 0),
        modificationTime = versionToTimestampMap.get(version).getOrElse(0L)
      )
    }

    DeltaSharingUtils.overrideIteratorBlock[DeltaSharingLogFileStatus](
      getDeltaSharingLogBlockId(deltaLogPath),
      fileSizeTsSeq.result().toIterator
    )
    logInfo(
      s"It takes ${(System.currentTimeMillis() - startTime) / 1000.0}s to construct delta log" +
      s"for $customTablePath from $minVersion to $maxVersion, with ${idToUrl.toMap.size} urls."
    )
    ConstructedDeltaLogMetadata(
      idToUrl = idToUrl.toMap,
      minUrlExpirationTimestamp = minUrlExpirationTimestamp,
      numFileActionsInMinVersionOpt = Some(numFileActionsInMinVersion),
      minVersion = minVersion,
      maxVersion = maxVersion
    )
  }

  /** Set the modificationTime to zero, this is to align with the time returned from
   * DeltaSharingFileSystem.getFileStatus
   */
  private def setModificationTimestampToZero(deltaSingleAction: SingleAction): SingleAction = {
    deltaSingleAction.unwrap match {
      case a: AddFile => a.copy(modificationTime = 0).wrap
      case _ => deltaSingleAction
    }
  }

  /**
   * Construct local delta log at version zero based on lines returned from delta sharing server,
   * to support latest snapshot or time travel queries. Storing both protocol/metadata and
   * the actual data actions in version 0 will simplify both the log construction and log reply.
   *
   * @param lines           a list of delta actions, to be processed and put in the local delta log,
   *                        each action contains a version field to indicate the version of log to
   *                        put it in.
   * @param customTablePath query customized table path, used to construct action.path field for
   *                        DeltaSharingFileSystem
   * @return ConstructedDeltaLogMetadata, which contains 3 fields:
   *          - idToUrl: mapping from file id to pre-signed url
   *          - minUrlExpirationTimestamp timestamp indicating the when to refresh pre-signed urls.
   *            Both are used to register to CachedTableManager.
   *          - maxVersion: to be 0.
   */
  def constructLocalDeltaLogAtVersionZero(
      lines: Seq[String],
      customTablePath: String): ConstructedDeltaLogMetadata = {
    val startTime = System.currentTimeMillis()
    val jsonLogSeq = Seq.newBuilder[String]
    var jsonLogSize = 0
    var minUrlExpirationTimestamp: Option[Long] = None
    val fileActionsSeq = ArrayBuffer[model.DeltaSharingFileAction]()
    val idToUrl = scala.collection.mutable.Map[String, String]()
    lines.foreach { line =>
      val action = JsonUtils.fromJson[model.DeltaSharingSingleAction](line).unwrap
      action match {
        case fileAction: model.DeltaSharingFileAction =>
          // Store file actions in an array to sort them based on id later.
          fileActionsSeq += fileAction.copy(
            deltaSingleAction = setModificationTimestampToZero(fileAction.deltaSingleAction)
          )
        case protocol: model.DeltaSharingProtocol =>
          val protocolJsonStr = protocol.deltaProtocol.json + "\n"
          jsonLogSize += protocolJsonStr.getBytes(StandardCharsets.UTF_8).length
          jsonLogSeq += protocolJsonStr
        case metadata: model.DeltaSharingMetadata =>
          val metadataJsonStr = metadata.deltaMetadata.json + "\n"
          jsonLogSize += metadataJsonStr.getBytes(StandardCharsets.UTF_8).length
          jsonLogSeq += metadataJsonStr
        case _ =>
          throw new IllegalStateException(
            s"unknown action in the delta sharing " +
            s"response: $line"
          )
      }
    }
    var previousIdOpt: Option[String] = None
    fileActionsSeq.toSeq.sortWith(deltaSharingFileActionIncreaseOrderFunc).foreach { fileAction =>
      assert(
        // Using > instead of >= because there can be a removeFile and addFile pointing to the same
        // parquet file which result in the same file id, since id is a hash of file path.
        // This is ok because eventually it can read data out of the correct parquet file.
        !previousIdOpt.exists(_ > fileAction.id),
        s"fileActions must be in increasing order by id: ${previousIdOpt} is not smaller than" +
        s" ${fileAction.id}."
      )
      previousIdOpt = Some(fileAction.id)

      // 1. build id to url mapping
      idToUrl(fileAction.id) = fileAction.path
      if (DeltaSharingUtils.requiresIdToUrlForDV(fileAction.getDeletionVectorOpt)) {
        idToUrl(fileAction.deletionVectorFileId) =
          fileAction.getDeletionVectorOpt.get.pathOrInlineDv
      }

      // 2. prepare json log content.
      val actionJsonStr = getActionWithDeltaSharingPath(fileAction, customTablePath) + "\n"
      jsonLogSize += actionJsonStr.getBytes(StandardCharsets.UTF_8).length
      jsonLogSeq += actionJsonStr

      // 3. process expiration timestamp
      if (fileAction.expirationTimestamp != null) {
        minUrlExpirationTimestamp =
          if (minUrlExpirationTimestamp.isDefined &&
            minUrlExpirationTimestamp.get < fileAction.expirationTimestamp) {
            minUrlExpirationTimestamp
          } else {
            Some(fileAction.expirationTimestamp)
          }
      }
    }

    val (deltaLogPath, jsonFilePath) = snapshotDeltaLogPathsAtVersionZero(customTablePath)
    DeltaSharingUtils.overrideIteratorBlock[String](
      getDeltaSharingLogBlockId(jsonFilePath),
      jsonLogSeq.result().toIterator
    )

    val fileStatusSeq = Seq(
      DeltaSharingLogFileStatus(path = jsonFilePath, size = jsonLogSize, modificationTime = 0L)
    )
    DeltaSharingUtils.overrideIteratorBlock[DeltaSharingLogFileStatus](
      getDeltaSharingLogBlockId(deltaLogPath),
      fileStatusSeq.toIterator
    )
    logInfo(
      s"It takes ${(System.currentTimeMillis() - startTime) / 1000.0}s to construct delta" +
      s" log for $customTablePath with ${jsonLogSize} bytes for ${idToUrl.toMap.size} urls."
    )
    ConstructedDeltaLogMetadata(
      idToUrl = idToUrl.toMap,
      minUrlExpirationTimestamp = minUrlExpirationTimestamp,
      numFileActionsInMinVersionOpt = None,
      minVersion = 0,
      maxVersion = 0
    )
  }

  /** Paths of the `_delta_log` listing and `0.json` blocks written for `customTablePath`. */
  private def snapshotDeltaLogPathsAtVersionZero(customTablePath: String): (String, String) = {
    val encodedTablePath = DeltaSharingLogFileSystem.encode(customTablePath)
    val deltaLogPath = s"${encodedTablePath.toString}/_delta_log"
    val jsonFilePath = FileNames.unsafeDeltaFile(new Path(deltaLogPath), 0).toString
    (deltaLogPath, jsonFilePath)
  }

  /**
   * Whether the snapshot log for `customTablePath` can be reused: its urls are in
   * [[CachedTableManager]] and its blocks in the BlockManager. False on any error.
   */
  def isSnapshotDeltaLogReusable(customTablePath: String): Boolean = {
    try {
      // Throws if the urls are not cached.
      CachedTableManager.INSTANCE.getQueryStateSize(customTablePath)
      val (deltaLogPath, jsonFilePath) = snapshotDeltaLogPathsAtVersionZero(customTablePath)
      val blockManager = SparkEnv.get.blockManager
      // getStatus takes no read lock and doesn't deserialize the block.
      Seq(deltaLogPath, jsonFilePath).forall { path =>
        blockManager.getStatus(getDeltaSharingLogBlockId(path)).isDefined
      }
    } catch {
      case _: IllegalStateException => false // The urls are not cached.
      case NonFatal(e) =>
        logWarning(log"Failed to check whether a snapshot delta log is reusable", e)
        false
    }
  }

  // Create a delta log directory with protocol and metadata at version 0.
  // Used by DeltaSharingSource to initialize a DeltaLog class, which is then used to initialize
  // a DeltaSource class, also the metadata id will be used for schemaTrackingLocation.
  // There are no data files in the delta log because the DeltaSource class is initialized before
  // any rpcs to the delta sharing server, so no data files are available yet.
  def constructDeltaLogWithMetadataAtVersionZero(
      customTablePath: String,
      deltaSharingTableMetadata: DeltaSharingTableMetadata): Unit = {
    val encodedTablePath = DeltaSharingLogFileSystem.encode(customTablePath)
    val deltaLogPath = s"${encodedTablePath.toString}/_delta_log"

    // Always use 0.json for snapshot queries.
    val jsonLogStr = deltaSharingTableMetadata.protocol.deltaProtocol.json + "\n" +
      deltaSharingTableMetadata.metadata.deltaMetadata.json + "\n"

    val jsonFilePath = FileNames.unsafeDeltaFile(new Path(deltaLogPath), 0).toString
    DeltaSharingUtils.overrideIteratorBlock[String](
      getDeltaSharingLogBlockId(jsonFilePath),
      Seq(jsonLogStr).toIterator
    )

    val fileStatusSeq = Seq(
      DeltaSharingLogFileStatus(
        path = jsonFilePath,
        size = jsonLogStr.getBytes(StandardCharsets.UTF_8).length,
        modificationTime = 0L
      )
    )
    DeltaSharingUtils.overrideIteratorBlock[DeltaSharingLogFileStatus](
      getDeltaSharingLogBlockId(deltaLogPath),
      fileStatusSeq.toIterator
    )
  }
}

/**
 * A ByteArrayInputStream that implements interfaces required by FSDataInputStream, which is the
 * return type of DeltaSharingLogFileSystem.open. It will convert the string content as array of
 * bytes and allow caller to read data out of it.
 * The string content are list of json serializations of delta actions in a json delta log file.
 */
private[sharing] class SeekableByteArrayInputStream(bytes: Array[Byte])
    extends ByteArrayInputStream(bytes)
    with Seekable
    with PositionedReadable {
  assert(available == bytes.length)

  override def seek(pos: Long): Unit = {
    if (mark != 0) {
      throw new IllegalStateException("Cannot seek if mark is set")
    }
    reset()
    skip(pos)
  }

  override def seekToNewSource(pos: Long): Boolean = {
    false // there aren't multiple sources available
  }

  override def getPos(): Long = {
    bytes.length - available
  }

  override def read(buffer: Array[Byte], offset: Int, length: Int): Int = {
    super.read(buffer, offset, length)
  }

  override def read(pos: Long, buffer: Array[Byte], offset: Int, length: Int): Int = {
    if (pos >= bytes.length) {
      return -1
    }
    val readSize = math.min(length, bytes.length - pos).toInt
    System.arraycopy(bytes, pos.toInt, buffer, offset, readSize)
    readSize
  }

  override def readFully(pos: Long, buffer: Array[Byte], offset: Int, length: Int): Unit = {
    System.arraycopy(bytes, pos.toInt, buffer, offset, length)
  }

  override def readFully(pos: Long, buffer: Array[Byte]): Unit = {
    System.arraycopy(bytes, pos.toInt, buffer, 0, buffer.length)
  }
}

case class DeltaSharingLogFileStatus(path: String, size: Long, modificationTime: Long)
