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

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8

import scala.collection.JavaConverters._
import scala.collection.mutable.ArrayBuffer

import com.databricks.spark.util.Log4jUsageLogger
import org.apache.spark.sql.delta.{CatalogManagedTableFeature, DeltaConfigs, DeltaLog, Snapshot}
import org.apache.spark.sql.delta.actions.{
  Action,
  AddCDCFile,
  AddFile,
  DeletionVectorDescriptor,
  Metadata,
  Protocol,
  RemoveFile
}
import org.apache.spark.sql.delta.coordinatedcommits.{
  CoordinatedCommitsUsageLogs,
  DeltaSharingSyntheticLogCommitCoordinatorProvider
}
import org.apache.spark.sql.delta.deletionvectors.{
  RoaringBitmapArray,
  RoaringBitmapArrayFormat
}
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}
import com.google.common.hash.Hashing
import io.delta.sharing.client.model.{
  AddCDCFile => ClientAddCDCFile,
  AddFile => ClientAddFile,
  AddFileForCDF => ClientAddFileForCDF,
  Metadata => ClientMetadata,
  Protocol => ClientProtocol,
  RemoveFile => ClientRemoveFile
}
import io.delta.sharing.spark.model.{
  DeltaSharingFileAction,
  DeltaSharingMetadata,
  DeltaSharingProtocol
}
import org.apache.commons.io.FileUtils
import org.apache.hadoop.fs.{FileSystem, Path}

import org.apache.spark.SparkConf
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.test.SharedSparkSession

trait DeltaSharingDataSourceDeltaTestUtils extends SharedSparkSession {

  override def beforeAll(): Unit = {
    super.beforeAll()
    // close DeltaSharingFileSystem to avoid impact from other unit tests.
    FileSystem.closeAll()
  }

  override protected def sparkConf: SparkConf = {
    super.sparkConf
      .set(DeltaSharingSyntheticLogCommitCoordinatorProvider.ENABLED_CONF_KEY, "false")
      .set("spark.delta.sharing.preSignedUrl.expirationMs", "30000")
      .set("spark.delta.sharing.driver.refreshCheckIntervalMs", "3000")
      .set("spark.delta.sharing.driver.refreshThresholdMs", "10000")
      .set("spark.delta.sharing.driver.accessThresholdToExpireMs", "300000")
  }

  private var serveCatalogManaged = false
  // The version at which the provider adds (true) or removes (false) catalogManaged.
  private var providerCatalogManagedChange: Option[(Long, Boolean)] = None

  private def servesCatalogManagedAt(version: Long): Boolean =
    providerCatalogManagedChange.fold(serveCatalogManaged) {
      case (changeVersion, added) => (version >= changeVersion) == added
    }

  private def servedProtocol(protocol: Protocol, version: Long): Protocol =
    if (servesCatalogManagedAt(version)) retainCatalogManaged(protocol) else protocol

  private def servedMetadata(metadata: Metadata, version: Long): Metadata =
    if (servesCatalogManagedAt(version)) {
      metadata.copy(configuration =
        metadata.configuration - DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key)
    } else metadata

  /** Builds responses as a server retaining catalogManaged while omitting active ICT. */
  protected def withServedCatalogManagedProtocol[T](f: => T): T = {
    val previous = serveCatalogManaged
    serveCatalogManaged = true
    try f finally serveCatalogManaged = previous
  }

  /** Builds responses as if the provider added or removed catalogManaged at changeVersion. */
  protected def withProviderCatalogManagedChange[T](changeVersion: Long, added: Boolean)(
      f: => T): T = {
    val previous = providerCatalogManagedChange
    providerCatalogManagedChange = Some((changeVersion, added))
    try f finally providerCatalogManagedChange = previous
  }

  // The provider's change commits a Protocol at changeVersion, which the local table lacks.
  private def injectsProtocolAt(version: Long, versionActions: Seq[Action]): Boolean =
    providerCatalogManagedChange.exists(_._1 == version) &&
      !versionActions.exists(_.isInstanceOf[Protocol])

  private var preparingRetainedResponses = false

  // Keys the retained responses apart, so the test client can pick a variant per request.
  private def responseBlockTable(sharedTable: String): String =
    if (preparingRetainedResponses) {
      TestClientForDeltaFormatSharing.retainedResponseTable(sharedTable)
    } else sharedTable

  /** Serves sharedTable as a catalogManaged provider table, retained or stripped per request. */
  protected def withCatalogManagedProviderTable[T](sharedTable: String)(f: => T): T = {
    val tables = TestClientForDeltaFormatSharing.catalogManagedProviderTables
    tables.add(sharedTable)
    try f finally tables.remove(sharedTable)
  }

  /** Prepares both the stripped and the retained responses of a catalogManaged provider table. */
  protected def prepareCatalogManagedProviderResponses(prepare: => Unit): Unit = {
    prepare
    withServedCatalogManagedProtocol {
      preparingRetainedResponses = true
      try prepare finally preparingRetainedResponses = false
    }
  }

  /** Sets whether the server retains catalogManaged for clients that advertise it. */
  protected def withServerRetainingCatalogManaged[T](retain: Boolean)(f: => T): T = {
    val previous = TestClientForDeltaFormatSharing.serverRetainsCatalogManaged
    TestClientForDeltaFormatSharing.serverRetainsCatalogManaged = retain
    try f finally TestClientForDeltaFormatSharing.serverRetainsCatalogManaged = previous
  }

  protected def retainCatalogManaged(protocol: Protocol): Protocol =
    protocol.merge(Protocol(3, 7).withFeature(CatalogManagedTableFeature))

  protected case class GetCommitsObservation(commitsSize: Long, latestTableVersion: Long)

  protected def trackGetCommitsResponses(body: => Unit): Seq[GetCommitsObservation] = {
    val events = {
      Log4jUsageLogger.track(body)
    }
    events.filter(_.tags.get("opType")
      .contains(CoordinatedCommitsUsageLogs.COMMIT_COORDINATOR_CLIENT_GET_COMMITS)).map { event =>
      val data = JsonUtils.fromJson[Map[String, Any]](event.blob)
      def asLong(key: String): Long = data(key).asInstanceOf[Number].longValue()
      GetCommitsObservation(asLong("responseCommitsSize"), asLong("responseLatestTableVersion"))
    }.toSeq
  }

  private[spark] def removePartitionPrefix(filePath: String): String = {
    filePath.split("/").last
  }

  private def getResponseDVAndId(
      sharedTable: String,
      deletionVector: DeletionVectorDescriptor): (DeletionVectorDescriptor, String) = {
    if (deletionVector != null) {
      if (deletionVector.storageType == DeletionVectorDescriptor.INLINE_DV_MARKER) {
        val responseId =
          Hashing.sha256().hashString(deletionVector.legacyUniqueId, UTF_8).toString
        (deletionVector, responseId)
      } else {
        val dvPath = deletionVector.absolutePath(new Path("not-used"))
        (
          deletionVector.copy(
            pathOrInlineDv = TestDeltaSharingFileSystem.encode(sharedTable,
              SparkPath.fromPathString(dvPath.getName).urlEncoded),
            storageType = DeletionVectorDescriptor.PATH_DV_MARKER
          ),
          Hashing.sha256().hashString(deletionVector.legacyUniqueId, UTF_8).toString
        )
      }
    } else {
      (null, null)
    }
  }

  private def isDataFile(filePath: String): Boolean = {
    filePath.endsWith(".parquet") || filePath.endsWith(".bin")
  }

  // Convert from delta AddFile to DeltaSharingFileAction to serialize to json.
  private def getDeltaSharingFileActionForAddFile(
      addFile: AddFile,
      sharedTable: String,
      version: Long,
      timestamp: Long): DeltaSharingFileAction = {
    val parquetFile = removePartitionPrefix(addFile.path)

    val (responseDV, dvFileId) = getResponseDVAndId(sharedTable, addFile.deletionVector)

    DeltaSharingFileAction(
      id = Hashing.sha256().hashString(parquetFile, UTF_8).toString,
      version = version,
      timestamp = timestamp,
      deletionVectorFileId = dvFileId,
      deltaSingleAction = addFile
        .copy(
          path = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile),
          deletionVector = responseDV
        )
        .wrap
    )
  }

  // Convert from delta RemoveFile to DeltaSharingFileAction to serialize to json.
  // scalastyle:off removeFile
  private def getDeltaSharingFileActionForRemoveFile(
      removeFile: RemoveFile,
      sharedTable: String,
      version: Long,
      timestamp: Long): DeltaSharingFileAction = {
    val parquetFile = removePartitionPrefix(removeFile.path)

    val (responseDV, dvFileId) = getResponseDVAndId(sharedTable, removeFile.deletionVector)

    DeltaSharingFileAction(
      id = Hashing.sha256().hashString(parquetFile, UTF_8).toString,
      version = version,
      timestamp = timestamp,
      deletionVectorFileId = dvFileId,
      deltaSingleAction = removeFile
        .copy(
          path = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile),
          deletionVector = responseDV
        )
        .wrap
    )
    // scalastyle:on removeFile
  }

  // Reset the result for client.GetTableVersion for the sharedTable based on the latest table
  // version of the deltaTable, use BlockManager to store the result.
  private[spark] def prepareMockedClientGetTableVersion(
      deltaTable: String,
      sharedTable: String,
      inputVersion: Option[Long] = None): Unit = {
    DeltaSharingUtils.overrideSingleBlock[Long](
      blockId = TestClientForDeltaFormatSharing.getBlockId(sharedTable, "getTableVersion"),
      value = inputVersion.getOrElse(getSnapshotToUse(deltaTable, None).version)
    )
  }

  def getTimeStampForVersion(deltaTable: String, version: Long): Long = {
    val snapshotToUse = getSnapshotToUse(deltaTable, None)
    FileUtils
      .listFiles(new File(snapshotToUse.logPath.toUri()), null, true)
      .asScala
      .foreach { f =>
        if (FileNames.isDeltaFile(new Path(f.getName))) {
          if (FileNames.getFileVersion(new Path(f.getName)) == version) {
            return f.lastModified
          }
        }
      }
    0
  }

  // Prepare the result(Protocol and Metadata) for client.GetMetadata for the sharedTable based on
  // the latest table info of the deltaTable, store them in BlockManager.
  private[spark] def prepareMockedClientMetadata(
      deltaTable: String,
      sharedTable: String,
      versionAsOf: Option[Long] = None,
      timestampAsOf: Option[String] = None): Unit = {
    val snapshotToUse = getSnapshotToUse(deltaTable, versionAsOf)
    val dsProtocol =
      DeltaSharingProtocol(servedProtocol(snapshotToUse.protocol, snapshotToUse.version))
    val dsMetadata: DeltaSharingMetadata = DeltaSharingMetadata(
      deltaMetadata = servedMetadata(snapshotToUse.metadata, snapshotToUse.version)
    )

    // Put the metadata in blockManager for DeltaSharingClient to return for getMetadata. The block
    // is keyed by versionAsOf/timestampAsOf so callers can mock the getMetadata pinned to a
    // specific boundary (e.g. the end of a CDF range).
    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(responseBlockTable(sharedTable),
        "getMetadata", versionAsOf = versionAsOf, timestampAsOf = timestampAsOf),
      values = Seq(dsProtocol.json, dsMetadata.json).toIterator
    )
  }

  private def updateAddFileWithInlineDV(
      addFile: AddFile,
      inlineDvFormat: RoaringBitmapArrayFormat.Value,
      bitmap: RoaringBitmapArray): AddFile = {
    val dv = DeletionVectorDescriptor.inlineInLog(
      bitmap.serializeAsByteArray(inlineDvFormat),
      bitmap.cardinality
    )
    addFile
      .removeRows(
        deletionVector = dv,
        updateStats = true
      )
      ._1
  }

  private def updateDvPathToCount(
      addFile: AddFile,
      pathToCount: scala.collection.mutable.Map[String, Int]): Unit = {
    if (addFile.deletionVector != null &&
      addFile.deletionVector.storageType != DeletionVectorDescriptor.INLINE_DV_MARKER) {
      val dvPath = addFile.deletionVector.pathOrInlineDv
      pathToCount.put(dvPath, pathToCount.getOrElse(dvPath, 0) + 1)
    }
  }

  // Sort by id in decreasing order.
  private def deltaSharingFileActionDecreaseOrderFunc(
      f1: model.DeltaSharingFileAction,
      f2: model.DeltaSharingFileAction): Boolean = {
    f1.id > f2.id
  }

  // Sort by id in increasing order.
  private def deltaSharingFileActionIncreaseOrderFunc(
      f1: model.DeltaSharingFileAction,
      f2: model.DeltaSharingFileAction): Boolean = {
    f1.id < f2.id
  }

  private def getSnapshotToUse(deltaTable: String, versionAsOf: Option[Long]): Snapshot = {
    val deltaLog = DeltaLog.forTable(spark, new TableIdentifier(deltaTable))
    if (versionAsOf.isDefined) {
      deltaLog.getSnapshotAt(versionAsOf.get)
    } else {
      deltaLog.update()
    }
  }

  // This function does 2 jobs:
  // 1. Prepare the result for functions of delta sharing rest client, i.e., (Protocol, Metadata)
  // for getMetadata, (Protocol, Metadata, and list of lines from delta actions) for getFiles, use
  // BlockManager to store the data to make them available across different classes. All the lines
  // are for responseFormat=parquet.
  // 2. Put the parquet file in blockManager for DeltaSharingFileSystem to load bytes out of it.
  private[spark] def prepareMockedClientAndFileSystemResultForParquet(
      deltaTable: String,
      sharedTable: String,
      versionAsOf: Option[Long] = None,
      limitHint: Option[Long] = None): Unit = {
    val lines = Seq.newBuilder[String]
    var totalSize = 0L
    val clientAddFilesArrayBuffer = ArrayBuffer[ClientAddFile]()

    // To prepare faked delta sharing responses with needed files for DeltaSharingClient.
    val snapshotToUse = getSnapshotToUse(deltaTable, versionAsOf)

    snapshotToUse.allFiles.collect().foreach { addFile =>
      val parquetFile = removePartitionPrefix(addFile.path)
      val clientAddFile = ClientAddFile(
        url = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile),
        id = Hashing.md5().hashString(parquetFile, UTF_8).toString,
        partitionValues = addFile.partitionValues,
        size = addFile.size,
        stats = null,
        version = snapshotToUse.version,
        timestamp = snapshotToUse.timestamp
      )
      totalSize = totalSize + addFile.size
      clientAddFilesArrayBuffer += clientAddFile
    }

    // Scan through the parquet files of the local delta table, and prepare the data of parquet file
    // reading in DeltaSharingFileSystem.
    val files =
      FileUtils.listFiles(new File(snapshotToUse.deltaLog.dataPath.toUri()), null, true).asScala
    files.foreach { f =>
      val filePath = f.getCanonicalPath
      val fileName = SparkPath.fromPathString(f.getName).urlEncoded
      if (isDataFile(filePath)) {
        // Put the parquet file in blockManager for DeltaSharingFileSystem to load bytes out of it.
        DeltaSharingUtils.overrideIteratorBlock[Byte](
          blockId = TestDeltaSharingFileSystem.getBlockId(sharedTable, fileName),
          values = FileUtils.readFileToByteArray(f).toIterator
        )
      }
    }

    val clientProtocol = ClientProtocol(minReaderVersion = 1)
    // This is specifically to set the size of the metadata.
    val deltaMetadata = snapshotToUse.metadata
    val clientMetadata = ClientMetadata(
      id = deltaMetadata.id,
      name = deltaMetadata.name,
      description = deltaMetadata.description,
      schemaString = deltaMetadata.schemaString,
      configuration = deltaMetadata.configuration,
      partitionColumns = deltaMetadata.partitionColumns,
      size = totalSize
    )
    lines += JsonUtils.toJson(clientProtocol.wrap)
    lines += JsonUtils.toJson(clientMetadata.wrap)
    clientAddFilesArrayBuffer.toSeq.foreach { clientAddFile =>
      lines += JsonUtils.toJson(clientAddFile.wrap)
    }

    // Put the metadata in blockManager for DeltaSharingClient to return metadata when being asked.
    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(
        sharedTableName = sharedTable,
        queryType = "getMetadata",
        versionAsOf = versionAsOf
      ),
      values = Seq(
        JsonUtils.toJson(clientProtocol.wrap),
        JsonUtils.toJson(clientMetadata.wrap)
      ).toIterator
    )

    // Put the delta log (list of actions) in blockManager for DeltaSharingClient to return as the
    // http response when getFiles is called.
    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(
        sharedTableName = sharedTable,
        queryType = "getFiles",
        versionAsOf = versionAsOf,
        limit = limitHint
      ),
      values = lines.result().toIterator
    )
  }

  // This function does 2 jobs:
  // 1. Prepare the result for functions of delta sharing rest client, i.e., (Protocol, Metadata)
  // for getMetadata, (Protocol, Metadata, and list of lines from delta actions) for getFiles, use
  // BlockManager to store the data to make them available across different classes.
  // 2. Put the parquet file in blockManager for DeltaSharingFileSystem to load bytes out of it.
  private[spark] def prepareMockedClientAndFileSystemResult(
      deltaTable: String,
      sharedTable: String,
      versionAsOf: Option[Long] = None,
      timestampAsOf: Option[String] = None,
      inlineDvFormat: Option[RoaringBitmapArrayFormat.Value] = None,
      assertMultipleDvsInOneFile: Boolean = false,
      reverseFileOrder: Boolean = false,
      limitHint: Option[Long] = None,
      snapshotVersion: Option[Long] = None): Unit = {
    val lines = Seq.newBuilder[String]
    var totalSize = 0L

    // To prepare faked delta sharing responses with needed files for DeltaSharingClient. The block
    // is keyed by versionAsOf/timestampAsOf, but the snapshot whose data it serves can be pinned
    // independently via snapshotVersion -- so a timestampAsOf-keyed block can serve an older
    // version's snapshot (the server returns that version's files/metadata at the timestamp),
    // which versionAsOf alone cannot express since getSnapshotToUse maps a timestamp to latest.
    val snapshotToUse = getSnapshotToUse(deltaTable, snapshotVersion.orElse(versionAsOf))
    val fileActionsArrayBuffer = ArrayBuffer[model.DeltaSharingFileAction]()
    val dvPathToCount = scala.collection.mutable.Map[String, Int]()
    var numRecords = 0L
    snapshotToUse.allFiles.collect().foreach { addFile =>
      if (assertMultipleDvsInOneFile) {
        updateDvPathToCount(addFile, dvPathToCount)
      }

      val updatedAdd = if (inlineDvFormat.isDefined) {
        // Remove row 0 and 2 in the AddFile.
        updateAddFileWithInlineDV(addFile, inlineDvFormat.get, RoaringBitmapArray(0L, 2L))
      } else {
        addFile
      }

      if (limitHint.isEmpty || limitHint.map(_ > numRecords).getOrElse(true)) {
        val dsAddFile = getDeltaSharingFileActionForAddFile(
          updatedAdd,
          sharedTable,
          snapshotToUse.version,
          snapshotToUse.timestamp
        )
        numRecords += addFile.numLogicalRecords.getOrElse(0L)
        totalSize = totalSize + addFile.size
        fileActionsArrayBuffer += dsAddFile
      }
    }
    val fileActionSeq = if (reverseFileOrder) {
      fileActionsArrayBuffer.toSeq.sortWith(deltaSharingFileActionDecreaseOrderFunc)
    } else {
      fileActionsArrayBuffer.toSeq.sortWith(deltaSharingFileActionIncreaseOrderFunc)
    }
    var previousIdOpt: Option[String] = None
    fileActionSeq.foreach { fileAction =>
      if (reverseFileOrder) {
        assert(
          // Using < instead of <= because there can be a removeFile and addFile pointing to the
          // same parquet file which result in the same file id, since id is a hash of file path.
          // This is ok because eventually it can read data out of the correct parquet file.
          !previousIdOpt.exists(_ < fileAction.id),
          s"fileActions must be in decreasing order by id: ${previousIdOpt} is not smaller than" +
          s" ${fileAction.id}."
        )
        previousIdOpt = Some(fileAction.id)
      }
      lines += fileAction.json
    }
    if (assertMultipleDvsInOneFile) {
      assert(dvPathToCount.max._2 > 1)
    }

    // Scan through the parquet files of the local delta table, and prepare the data of parquet file
    // reading in DeltaSharingFileSystem.
    val files =
      FileUtils.listFiles(new File(snapshotToUse.deltaLog.dataPath.toUri()), null, true).asScala
    files.foreach { f =>
      val filePath = f.getCanonicalPath
      val fileName = SparkPath.fromPathString(f.getName).urlEncoded
      if (isDataFile(filePath)) {
        // Put the parquet file in blockManager for DeltaSharingFileSystem to load bytes out of it.
        DeltaSharingUtils.overrideIteratorBlock[Byte](
          blockId = TestDeltaSharingFileSystem.getBlockId(sharedTable, fileName),
          values = FileUtils.readFileToByteArray(f).toIterator
        )
      }
    }

    // This is specifically to set the size of the metadata.
    val dsMetadata = DeltaSharingMetadata(
      deltaMetadata = servedMetadata(snapshotToUse.metadata, snapshotToUse.version),
      size = totalSize
    )
    val dsProtocol = DeltaSharingProtocol(
      deltaProtocol = servedProtocol(snapshotToUse.protocol, snapshotToUse.version))
    // Put the metadata in blockManager for DeltaSharingClient to return metadata when being asked.
    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(
        sharedTableName = responseBlockTable(sharedTable),
        queryType = "getMetadata",
        versionAsOf = versionAsOf,
        timestampAsOf = timestampAsOf
      ),
      values = Seq(dsProtocol.json, dsMetadata.json).toIterator
    )

    lines += dsProtocol.json
    lines += dsMetadata.json
    // Put the delta log (list of actions) in blockManager for DeltaSharingClient to return as the
    // http response when getFiles is called.
    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(
        sharedTableName = responseBlockTable(sharedTable),
        queryType = "getFiles",
        versionAsOf = versionAsOf,
        timestampAsOf = timestampAsOf,
        limit = limitHint
      ),
      values = lines.result().toIterator
    )
  }

  private[spark] def prepareMockedClientAndFileSystemResultForStreaming(
      deltaTable: String,
      sharedTable: String,
      startingVersion: Long,
      endingVersion: Long,
      assertDVExists: Boolean = false): Unit = {
    val actionLines = Seq.newBuilder[String]

    var maxVersion = -1L
    var totalSize = 0L

    val deltaLog = DeltaLog.forTable(spark, new TableIdentifier(deltaTable))
    val startingSnapshot = deltaLog.getSnapshotAt(startingVersion)
    // The head protocol is stamped with startingVersion, matching the head metadata, mirroring how
    // the server stamps the head Protocol for historical-protocol responses.
    actionLines += DeltaSharingProtocol(
      deltaProtocol = servedProtocol(startingSnapshot.protocol, startingVersion),
      version = startingVersion
    ).json
    actionLines += DeltaSharingMetadata(
      deltaMetadata = servedMetadata(startingSnapshot.metadata, startingVersion),
      version = startingVersion
    ).json

    val logFiles =
      FileUtils.listFiles(new File(deltaLog.logPath.toUri()), null, true).asScala
    var dvExists = false
    logFiles.foreach { f =>
      if (FileNames.isDeltaFile(new Path(f.getName))) {
        val version = FileNames.getFileVersion(new Path(f.getName))
        if (version >= startingVersion && version <= endingVersion) {
          // protocol/metadata are processed from startingSnapshot, only process versions greater
          // than startingVersion for real actions and possible metadata/protocol changes.
          maxVersion = maxVersion.max(version)
          val timestamp = f.lastModified

          val versionActions = FileUtils.readLines(f).asScala.toSeq.map(Action.fromJson)
          if (version > startingVersion && injectsProtocolAt(version, versionActions)) {
            actionLines += DeltaSharingProtocol(
              deltaProtocol = servedProtocol(deltaLog.getSnapshotAt(version).protocol, version),
              version = version
            ).json
          }
          versionActions.foreach { action =>
            action match {
              case p: Protocol if version > startingVersion =>
                // A protocol change committed inside the range (e.g. enabling deletionVectors)
                // is streamed as its own versioned Protocol, mirroring historical metadata.
                actionLines += DeltaSharingProtocol(
                  deltaProtocol = servedProtocol(p, version),
                  version = version
                ).json
              case m: Metadata =>
                actionLines += DeltaSharingMetadata(
                  deltaMetadata = servedMetadata(m, version),
                  version = version
                ).json
              case addFile: AddFile if addFile.dataChange =>
                // Convert from delta AddFile to DeltaSharingAddFile to serialize to json.
                val dsAddFile =
                  getDeltaSharingFileActionForAddFile(addFile, sharedTable, version, timestamp)
                dvExists = dvExists || (dsAddFile.deletionVectorFileId != null)
                totalSize = totalSize + addFile.size
                actionLines += dsAddFile.json
              case removeFile: RemoveFile if removeFile.dataChange =>
                // scalastyle:off removeFile
                val dsRemoveFile = getDeltaSharingFileActionForRemoveFile(
                  removeFile,
                  sharedTable,
                  version,
                  timestamp
                )
                // scalastyle:on removeFile
                dvExists = dvExists || (dsRemoveFile.deletionVectorFileId != null)
                totalSize = totalSize + removeFile.size.getOrElse(0L)
                actionLines += dsRemoveFile.json
              case _ => // ignore all other actions such as CommitInfo.
            }
          }
        }
      }
    }
    val dataFiles =
      FileUtils.listFiles(new File(deltaLog.dataPath.toUri()), null, true).asScala
    dataFiles.foreach { f =>
      val fileName = SparkPath.fromPathString(f.getName).urlEncoded
      if (isDataFile(f.getCanonicalPath)) {
        DeltaSharingUtils.overrideIteratorBlock[Byte](
          blockId = TestDeltaSharingFileSystem.getBlockId(sharedTable, fileName),
          values = FileUtils.readFileToByteArray(f).toIterator
        )
      }
    }

    if (assertDVExists) {
      assert(dvExists, "There should be DV in the files returned from server.")
    }

    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(
        responseBlockTable(sharedTable),
        s"getFiles_${startingVersion}_$endingVersion"
      ),
      values = actionLines.result().toIterator
    )
  }

  // Convert a delta Metadata to the parquet-wire client Metadata used in parquet-format responses.
  private def getClientMetadataForParquet(
      deltaMetadata: Metadata,
      size: java.lang.Long = null): ClientMetadata = {
    ClientMetadata(
      id = deltaMetadata.id,
      name = deltaMetadata.name,
      description = deltaMetadata.description,
      schemaString = deltaMetadata.schemaString,
      configuration = deltaMetadata.configuration,
      partitionColumns = deltaMetadata.partitionColumns,
      size = size
    )
  }

  private[spark] def prepareMockedClientAndFileSystemResultForCdf(
      deltaTable: String,
      sharedTable: String,
      startingVersion: Long,
      startingTimestamp: Option[String] = None,
      inlineDvFormat: Option[RoaringBitmapArrayFormat.Value] = None,
      assertMultipleDvsInOneFile: Boolean = false,
      endingVersion: Option[Long] = None,
      responseFormat: String = DeltaSharingOptions.RESPONSE_FORMAT_DELTA): Unit = {
    val parquetFormat = responseFormat == DeltaSharingOptions.RESPONSE_FORMAT_PARQUET
    // File action lines (plus any mid-range metadata changes), in commit order. The protocol and
    // metadata header is prepended after the walk because the parquet metadata carries the
    // accumulated table size, which is only known once all file actions are seen.
    val actionLines = Seq.newBuilder[String]

    var maxVersion = -1L
    var totalSize = 0L

    val deltaLog = DeltaLog.forTable(spark, new TableIdentifier(deltaTable))
    val startingSnapshot = deltaLog.getSnapshotAt(startingVersion)

    val dvPathToCount = scala.collection.mutable.Map[String, Int]()
    val files =
      FileUtils.listFiles(new File(deltaLog.logPath.toUri()), null, true).asScala
    files.foreach { f =>
      if (FileNames.isDeltaFile(new Path(f.getName))) {
        val version = FileNames.getFileVersion(new Path(f.getName))
        if (version >= startingVersion && endingVersion.forall(version <= _)) {
          // protocol/metadata are processed from startingSnapshot, only process versions greater
          // than startingVersion for real actions and possible metadata changes. When endingVersion
          // is set, skip versions past it so the mocked response is bounded like a server that
          // honors the endingVersion/endingTimestamp request bound.
          maxVersion = maxVersion.max(version)
          val timestamp = f.lastModified
          val versionActions = FileUtils.readLines(f).asScala.toSeq.map(Action.fromJson)
          // A commit that produced CDC files (_change_data) is authoritative for CDF via those
          // files; delta's CDF reader then ignores the data-rewrite add/remove of that commit (e.g.
          // a partition-changing UPDATE rewrites files AND writes update_pre/postimage CDC). The
          // delta-format response carries everything and lets the delta reader sort it out, but the
          // parquet CDF reader has no such logic, so for parquet we skip those add/remove files to
          // avoid double-counting them as insert/delete.
          val versionHasCdc = versionActions.exists(_.isInstanceOf[AddCDCFile])
          if (version > startingVersion && !parquetFormat &&
              injectsProtocolAt(version, versionActions)) {
            actionLines += DeltaSharingProtocol(
              deltaProtocol = servedProtocol(deltaLog.getSnapshotAt(version).protocol, version),
              version = version
            ).json
          }
          versionActions.foreach { action =>
            action match {
              case p: Protocol if version > startingVersion && !parquetFormat =>
                // A protocol change committed inside the range (e.g. enabling deletionVectors) is
                // streamed as its own versioned Protocol for delta-format responses, mirroring
                // historical metadata. Parquet responses never emit historical protocols.
                actionLines += DeltaSharingProtocol(
                  deltaProtocol = servedProtocol(p, version),
                  version = version
                ).json
              case m: Metadata =>
                if (parquetFormat) {
                  actionLines += JsonUtils.toJson(getClientMetadataForParquet(m).wrap)
                } else {
                  actionLines += DeltaSharingMetadata(
                    deltaMetadata = servedMetadata(m, version),
                    version = version
                  ).json
                }
              case addFile: AddFile if addFile.dataChange =>
                if (assertMultipleDvsInOneFile) {
                  updateDvPathToCount(addFile, dvPathToCount)
                }
                val updatedAdd = if (inlineDvFormat.isDefined) {
                  // Remove row 0 and 1 in the AddFile.
                  updateAddFileWithInlineDV(addFile, inlineDvFormat.get, RoaringBitmapArray(0L, 1L))
                } else {
                  addFile
                }
                totalSize = totalSize + updatedAdd.size
                if (parquetFormat) {
                  // Skip data-rewrite adds when the commit's change is captured by CDC files.
                  if (!versionHasCdc) {
                    val parquetFile = removePartitionPrefix(updatedAdd.path)
                    actionLines += JsonUtils.toJson(
                      ClientAddFileForCDF(
                        url = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile),
                        id = Hashing.md5().hashString(parquetFile, UTF_8).toString,
                        partitionValues = updatedAdd.partitionValues,
                        size = updatedAdd.size,
                        version = version,
                        timestamp = timestamp
                      ).wrap
                    )
                  }
                } else {
                  val dsAddFile =
                    getDeltaSharingFileActionForAddFile(updatedAdd, sharedTable, version, timestamp)
                  actionLines += dsAddFile.json
                }
              case removeFile: RemoveFile if removeFile.dataChange =>
                // scalastyle:off removeFile
                totalSize = totalSize + removeFile.size.getOrElse(0L)
                if (parquetFormat) {
                  // Skip data-rewrite removes when the commit's change is captured by CDC files.
                  if (!versionHasCdc) {
                    val parquetFile = removePartitionPrefix(removeFile.path)
                    actionLines += JsonUtils.toJson(
                      ClientRemoveFile(
                        url = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile),
                        id = Hashing.md5().hashString(parquetFile, UTF_8).toString,
                        partitionValues =
                          Option(removeFile.partitionValues).getOrElse(Map.empty[String, String]),
                        size = removeFile.size.getOrElse(0L),
                        version = version,
                        timestamp = timestamp
                      ).wrap
                    )
                  }
                } else {
                  val dsRemoveFile = getDeltaSharingFileActionForRemoveFile(
                    removeFile,
                    sharedTable,
                    version,
                    timestamp
                  )
                  actionLines += dsRemoveFile.json
                }
                // scalastyle:on removeFile
              case cdcFile: AddCDCFile =>
                val parquetFile = removePartitionPrefix(cdcFile.path)
                totalSize = totalSize + cdcFile.size
                if (parquetFormat) {
                  actionLines += JsonUtils.toJson(
                    ClientAddCDCFile(
                      url = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile),
                      id = Hashing.md5().hashString(parquetFile, UTF_8).toString,
                      partitionValues = cdcFile.partitionValues,
                      size = cdcFile.size,
                      version = version,
                      timestamp = timestamp
                    ).wrap
                  )
                } else {
                  // Convert from delta AddCDCFile to DeltaSharingFileAction to serialize to json.
                  val dsCDCFile = DeltaSharingFileAction(
                    id = Hashing.sha256().hashString(parquetFile, UTF_8).toString,
                    version = version,
                    timestamp = timestamp,
                    deltaSingleAction = cdcFile
                      .copy(
                        path = TestDeltaSharingFileSystem.encode(sharedTable, parquetFile)
                      )
                      .wrap
                  )
                  actionLines += dsCDCFile.json
                }
              case _ => // ignore other lines
            }
          }
        }
      }
    }
    val dataFiles =
      FileUtils.listFiles(new File(deltaLog.dataPath.toUri()), null, true).asScala
    dataFiles.foreach { f =>
      val filePath = f.getCanonicalPath
      val fileName = SparkPath.fromPathString(f.getName).urlEncoded
      if (isDataFile(filePath)) {
        DeltaSharingUtils.overrideIteratorBlock[Byte](
          blockId = TestDeltaSharingFileSystem.getBlockId(sharedTable, fileName),
          values = FileUtils.readFileToByteArray(f).toIterator
        )
      }
    }

    if (assertMultipleDvsInOneFile) {
      assert(dvPathToCount.max._2 > 1)
    }

    // Prepend the protocol/metadata header. For parquet the metadata carries the table size, which
    // is only known after walking the file actions above; for delta it mirrors the prior behavior.
    val headerLines = if (parquetFormat) {
      Seq(
        JsonUtils.toJson(ClientProtocol(minReaderVersion = 1).wrap),
        JsonUtils.toJson(getClientMetadataForParquet(startingSnapshot.metadata, totalSize).wrap)
      )
    } else {
      Seq(
        // The head protocol is stamped with startingVersion, matching the head metadata, mirroring
        // how the server stamps the head Protocol for historical-protocol responses.
        DeltaSharingProtocol(
          deltaProtocol = servedProtocol(startingSnapshot.protocol, startingVersion),
          version = startingVersion
        ).json,
        DeltaSharingMetadata(
          deltaMetadata = servedMetadata(startingSnapshot.metadata, startingVersion),
          version = startingVersion
        ).json
      )
    }
    val resultLines = headerLines ++ actionLines.result()

    DeltaSharingUtils.overrideIteratorBlock[String](
      blockId = TestClientForDeltaFormatSharing.getBlockId(
        responseBlockTable(sharedTable), s"getCDFFiles_$startingVersion"),
      values = resultLines.toIterator
    )
    if (startingTimestamp.isDefined) {
      DeltaSharingUtils.overrideIteratorBlock[String](
        blockId = TestClientForDeltaFormatSharing.getBlockId(
          responseBlockTable(sharedTable),
          s"getCDFFiles_${startingTimestamp.get}"
        ),
        values = resultLines.toIterator
      )
    }
  }

  protected def getDeltaSharingClassesSQLConf: Map[String, String] = {
    Map(
      "fs.delta-sharing.impl" -> classOf[TestDeltaSharingFileSystem].getName,
      "spark.delta.sharing.client.class" ->
      classOf[TestClientForDeltaFormatSharing].getName,
      "spark.delta.sharing.profile.provider.class" ->
      "io.delta.sharing.client.DeltaSharingFileProfileProvider"
    )
  }

  /** Assert the response format recorded by the test client for the given table. */
  protected def assertRequestedFormat(tableName: String, expectedFormat: Seq[String]): Unit = {
    assert(
      expectedFormat ==
        TestClientForDeltaFormatSharing.requestedFormat.filter(_._1.contains(tableName)).map(_._2))
  }
}
