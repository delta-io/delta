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

import java.util.concurrent.ConcurrentHashMap

import scala.collection.mutable.ArrayBuffer

import org.apache.spark.sql.delta._
import org.apache.spark.sql.delta.util.JsonUtils
import io.delta.sharing.client.{
  DeltaSharingClient,
  DeltaSharingProfileProvider,
  DeltaSharingRestClient
}
import io.delta.sharing.client.model.{
  AddCDCFile => ClientAddCDCFile,
  AddFile => ClientAddFile,
  AddFileForCDF => ClientAddFileForCDF,
  DeltaTableFiles,
  DeltaTableMetadata,
  Metadata => ClientMetadata,
  RemoveFile => ClientRemoveFile,
  SingleAction,
  Table,
  TemporaryCredentials
}
import io.delta.sharing.spark.model.{
  DeltaSharingProtocol,
  DeltaSharingSingleAction
}

import org.apache.spark.SparkEnv
import org.apache.spark.storage.BlockId

/**
 * A mocked delta sharing client for DeltaFormatSharing.
 * The test suite need to prepare the mocked delta sharing rpc response and store them in
 * BlockManager. Then this client will just load the response of return upon rpc call.
 */
private[spark] class TestClientForDeltaFormatSharing(
    profileProvider: DeltaSharingProfileProvider,
    timeoutInSeconds: Int = 120,
    numRetries: Int = 3,
    maxRetryDuration: Long = Long.MaxValue,
    retrySleepInterval: Long = 1000,
    sslTrustAll: Boolean = false,
    forStreaming: Boolean = false,
    responseFormat: String = DeltaSharingRestClient.RESPONSE_FORMAT_DELTA,
    readerFeatures: String = "",
    queryTablePaginationEnabled: Boolean = false,
    maxFilesPerReq: Int = 100000,
    endStreamActionEnabled: Boolean = false,
    enableAsyncQuery: Boolean = false,
    asyncQueryPollIntervalMillis: Long = 10000L,
    asyncQueryMaxDuration: Long = 600000L,
    tokenExchangeMaxRetries: Int = 5,
    tokenExchangeMaxRetryDurationInSeconds: Int = 60,
    tokenRenewalThresholdInSeconds: Int = 600,
    callerOrg: String = "",
    skipFileIdHashVerification: Boolean = false)
    extends DeltaSharingClient {

  private val supportedReaderFeatures: Seq[String] = Seq(
    DeletionVectorsTableFeature,
    ColumnMappingTableFeature,
    TimestampNTZTableFeature,
    TypeWideningPreviewTableFeature,
    TypeWideningTableFeature,
    GeoSpatialTableFeature,
    VariantTypePreviewTableFeature,
    VariantTypeTableFeature,
    VariantShreddingPreviewTableFeature,
    VariantShreddingTableFeature
  ).map(_.name)

  assert(
    responseFormat == DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET ||
      supportedReaderFeatures.forall(readerFeatures.split(",").contains),
    s"${supportedReaderFeatures.diff(readerFeatures.split(",")).mkString(", ")} " +
      s"should be supported in all types of queries."
  )

  import TestClientForDeltaFormatSharing._

  TestClientForDeltaFormatSharing.lastCallerOrg = callerOrg

  override def listAllTables(): Seq[Table] = throw new UnsupportedOperationException("not needed")

  // As the server does, retain catalogManaged only for a delta-format client that advertises it.
  private def responseTable(table: Table): String = {
    val retained = catalogManagedProviderTables.contains(table.name) &&
      serverRetainsCatalogManaged &&
      readerFeatures.split(",").contains(CatalogManagedTableFeature.name) &&
      responseFormat.split(",").contains(DeltaSharingRestClient.RESPONSE_FORMAT_DELTA)
    if (retained) retainedResponseTable(table.name) else table.name
  }

  override def getMetadata(
      table: Table,
      versionAsOf: Option[Long] = None,
      timestampAsOf: Option[String] = None): DeltaTableMetadata = {
    val iterator = SparkEnv.get.blockManager
      .get[String](getBlockId(responseTable(table), "getMetadata", versionAsOf, timestampAsOf))
      .map(_.data.asInstanceOf[Iterator[String]])
      .getOrElse {
        throw new IllegalStateException(
          s"getMetadata is missing for: ${table.name}, versionAsOf:$versionAsOf, " +
          s"timestampAsOf:$timestampAsOf. This shouldn't happen in the unit test."
        )
      }
    // iterator.toSeq doesn't trigger CompletionIterator in BlockManager which releases the reader
    // lock on the underlying block. iterator hasNext does trigger it.
    val linesBuilder = Seq.newBuilder[String]
    while (iterator.hasNext) {
      linesBuilder += iterator.next()
    }
    if ((table.name.contains("shared_parquet_table") ||
        isParquetPinnedVersion(table, versionAsOf)) &&
      responseFormat.contains(DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET)) {
      val lines = linesBuilder.result()
      val protocol = JsonUtils.fromJson[SingleAction](lines(0)).protocol
      val metadata = JsonUtils.fromJson[SingleAction](lines(1)).metaData
      DeltaTableMetadata(
        version = versionAsOf.getOrElse(getTableVersion(table)),
        protocol = protocol,
        metadata = metadata,
        respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
      )
    } else {
      DeltaTableMetadata(
        version = versionAsOf.getOrElse(getTableVersion(table)),
        lines = linesBuilder.result(),
        respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_DELTA
      )
    }
  }

  override def getTableVersion(table: Table, startingTimestamp: Option[String] = None): Long = {
    val versionOpt = SparkEnv.get.blockManager.getSingle[Long](
      getBlockId(table.name, "getTableVersion")
    )
    val version = versionOpt.getOrElse {
      throw new IllegalStateException(
        s"getTableVersion is missing for: ${table.name}. This shouldn't happen in the unit test."
      )
    }
    SparkEnv.get.blockManager.releaseLock(getBlockId(table.name, "getTableVersion"))
    version
  }

  override def getFiles(
      table: Table,
      predicates: Seq[String],
      limit: Option[Long],
      versionAsOf: Option[Long],
      timestampAsOf: Option[String],
      jsonPredicateHints: Option[String],
      refreshToken: Option[String],
      fileIdHash: Option[String]
  ): DeltaTableFiles = {
    val tableFullName = s"${table.share}.${table.schema}.${table.name}"
    limit.foreach(lim => TestClientForDeltaFormatSharing.limits.put(tableFullName, lim))
    TestClientForDeltaFormatSharing.requestedFormat.put(tableFullName, responseFormat)
    TestClientForDeltaFormatSharing.fileIdHashHistory.synchronized {
      TestClientForDeltaFormatSharing.fileIdHashHistory +=
        ((table.name, "getFiles_snapshot", fileIdHash))
    }
    jsonPredicateHints.foreach(p =>
      TestClientForDeltaFormatSharing.jsonPredicateHints.put(tableFullName, p))

    val iterator = SparkEnv.get.blockManager
      .get[String](getBlockId(
        responseTable(table),
        "getFiles",
        versionAsOf = versionAsOf,
        timestampAsOf = timestampAsOf,
        limit = limit)
      )
      .map(_.data.asInstanceOf[Iterator[String]])
      .getOrElse {
        throw new IllegalStateException(
          s"getFiles is missing for: ${table.name} versionAsOf:$versionAsOf, " +
          s"timestampAsOf:$timestampAsOf, limit: $limit. This shouldn't happen in the unit test."
        )
      }
    // iterator.toSeq doesn't trigger CompletionIterator in BlockManager which releases the reader
    // lock on the underlying block. iterator hasNext does trigger it.
    val linesBuilder = Seq.newBuilder[String]
    while (iterator.hasNext) {
      linesBuilder += iterator.next()
    }
    if ((table.name.contains("shared_parquet_table") ||
        isParquetPinnedVersion(table, versionAsOf)) &&
      responseFormat.contains(DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET)) {
      val lines = linesBuilder.result()
      val protocol = JsonUtils.fromJson[SingleAction](lines(0)).protocol
      val metadata = JsonUtils.fromJson[SingleAction](lines(1)).metaData
      val files = ArrayBuffer[ClientAddFile]()
      lines.drop(2).foreach { line =>
        val action = JsonUtils.fromJson[SingleAction](line)
        if (action.file != null) {
          files.append(action.file)
        } else {
          throw new IllegalStateException(s"Unexpected Line:${line}")
        }
      }
      DeltaTableFiles(
        versionAsOf.getOrElse(getTableVersion(table)),
        protocol,
        metadata,
        files.toSeq,
        respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
      )
    } else {
      DeltaTableFiles(
        version = versionAsOf.getOrElse(getTableVersion(table)),
        lines = linesBuilder.result(),
        respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_DELTA
      )
    }
  }

  override def getFiles(
      table: Table,
      startingVersion: Long,
      endingVersion: Option[Long],
      fileIdHash: Option[String],
      includeHistoricalProtocol: Boolean = false
  ): DeltaTableFiles = {
    assert(
      endingVersion.isDefined,
      "endingVersion is not defined. This shouldn't happen in unit test."
    )
    assert(
      startingVersion <= endingVersion.get,
      s"startingVersion($startingVersion) is greater than " +
        s"endingVersion(${endingVersion.get}). This shouldn't happen in unit test."
    )
    val tableFullName = s"${table.share}.${table.schema}.${table.name}"
    TestClientForDeltaFormatSharing.requestedFormat.put(tableFullName, responseFormat)
    TestClientForDeltaFormatSharing.fileIdHashHistory.synchronized {
      TestClientForDeltaFormatSharing.fileIdHashHistory +=
        ((table.name, s"getFiles_streaming_${startingVersion}_${endingVersion.get}", fileIdHash))
    }
    val iterator = SparkEnv.get.blockManager
      .get[String](getBlockId(
        responseTable(table), s"getFiles_${startingVersion}_${endingVersion.get}"))
      .map(_.data.asInstanceOf[Iterator[String]])
      .getOrElse {
        throw new IllegalStateException(
          s"getFiles is missing for: ${table.name} with [${startingVersion}, " +
          s"${endingVersion.get}]. This shouldn't happen in the unit test."
        )
      }
    // iterator.toSeq doesn't trigger CompletionIterator in BlockManager which releases the reader
    // lock on the underlying block. iterator hasNext does trigger it.
    val linesBuilder = Seq.newBuilder[String]
    while (iterator.hasNext) {
      linesBuilder += iterator.next()
    }
    DeltaTableFiles(
      version = getTableVersion(table),
      lines = TestClientForDeltaFormatSharing.maybeDropHistoricalProtocols(
        linesBuilder.result(), includeHistoricalProtocol),
      respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_DELTA
    )
  }

  override def getCDFFiles(
      table: Table,
      cdfOptions: Map[String, String],
      includeHistoricalMetadata: Boolean,
      fileIdHash: Option[String],
      includeHistoricalProtocol: Boolean = false
  ): DeltaTableFiles = {
    val suffix = cdfOptions
      .get(DeltaSharingOptions.CDF_START_VERSION)
      .getOrElse(
        cdfOptions.get(DeltaSharingOptions.CDF_START_TIMESTAMP).get
      )
    val iterator = SparkEnv.get.blockManager
      .get[String](
        getBlockId(
          responseTable(table),
          s"getCDFFiles_$suffix"
        )
      )
      .map(
        _.data.asInstanceOf[Iterator[String]]
      )
      .getOrElse {
        throw new IllegalStateException(
          s"getCDFFiles is missing for: ${table.name}. This shouldn't happen in the unit test."
        )
      }
    // iterator.toSeq doesn't trigger CompletionIterator in BlockManager which releases the reader
    // lock on the underlying block. iterator hasNext does trigger it.
    val linesBuilder = Seq.newBuilder[String]
    while (iterator.hasNext) {
      linesBuilder += iterator.next()
    }
    if (table.name.contains("shared_parquet_table") &&
      responseFormat.contains(DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET)) {
      val lines = linesBuilder.result()
      val protocol = JsonUtils.fromJson[SingleAction](lines(0)).protocol
      val metadata = JsonUtils.fromJson[SingleAction](lines(1)).metaData
      val addFiles = ArrayBuffer[ClientAddFileForCDF]()
      val cdfFiles = ArrayBuffer[ClientAddCDCFile]()
      val removeFiles = ArrayBuffer[ClientRemoveFile]()
      val additionalMetadatas = ArrayBuffer[ClientMetadata]()
      lines.drop(2).foreach { line =>
        JsonUtils.fromJson[SingleAction](line).unwrap match {
          case c: ClientAddCDCFile => cdfFiles.append(c)
          case a: ClientAddFileForCDF => addFiles.append(a)
          case r: ClientRemoveFile => removeFiles.append(r)
          case m: ClientMetadata => additionalMetadatas.append(m)
          case _ => throw new IllegalStateException(s"Unexpected Line:${line}")
        }
      }
      DeltaTableFiles(
        version = getTableVersion(table),
        protocol = protocol,
        metadata = metadata,
        addFiles = addFiles.toSeq,
        cdfFiles = cdfFiles.toSeq,
        removeFiles = removeFiles.toSeq,
        additionalMetadatas = additionalMetadatas.toSeq,
        respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_PARQUET
      )
    } else {
      DeltaTableFiles(
        version = getTableVersion(table),
        lines = TestClientForDeltaFormatSharing.maybeDropHistoricalProtocols(
          linesBuilder.result(), includeHistoricalProtocol),
        respondedFormat = DeltaSharingRestClient.RESPONSE_FORMAT_DELTA
      )
    }
  }

  override def generateTemporaryTableCredential(
      table: Table,
      location: Option[String]): TemporaryCredentials = {
    throw new UnsupportedOperationException("generateTemporaryTableCredential is not implemented")
  }

  override def getForStreaming(): Boolean = forStreaming

  override def getProfileProvider: DeltaSharingProfileProvider = profileProvider
}

object TestClientForDeltaFormatSharing {
  // Mirrors the server flag databricks.delta.sharing.retainCatalogManagedProtocol.
  @volatile var serverRetainsCatalogManaged = true
  // Shared tables prepared with responses both with and without catalogManaged.
  val catalogManagedProviderTables = ConcurrentHashMap.newKeySet[String]()

  def retainedResponseTable(sharedTable: String): String = s"${sharedTable}_retainedCatalogManaged"

  // Mimics a delta-sharing server's handling of includeHistoricalProtocol on a delta-format
  // response. When the client opts in, the server streams a Protocol for each protocol change in
  // the range (the mocked lines already contain them). When the client does NOT opt in (or the
  // server doesn't support it), only the head protocol is returned: this drops every historical
  // Protocol line except the one at the smallest protocol version, so tests can exercise the
  // legacy stale-head-protocol behavior.
  private[spark] def maybeDropHistoricalProtocols(
      lines: Seq[String],
      includeHistoricalProtocol: Boolean): Seq[String] = {
    if (includeHistoricalProtocol) {
      return lines
    }
    val protocolVersions = lines.flatMap { line =>
      JsonUtils.fromJson[DeltaSharingSingleAction](line).unwrap match {
        case p: DeltaSharingProtocol if p.version != null => Some(p.version.longValue())
        case _ => None
      }
    }
    if (protocolVersions.isEmpty) {
      return lines
    }
    val headProtocolVersion = protocolVersions.min
    lines.filter { line =>
      JsonUtils.fromJson[DeltaSharingSingleAction](line).unwrap match {
        // Keep the head protocol and any unversioned protocol; drop later protocol changes.
        case p: DeltaSharingProtocol =>
          p.version == null || p.version.longValue() == headProtocolVersion
        case _ => true
      }
    }
  }

  def getBlockId(
      sharedTableName: String,
      queryType: String,
      versionAsOf: Option[Long] = None,
      timestampAsOf: Option[String] = None,
      limit: Option[Long] = None): BlockId = {
    assert(!(versionAsOf.isDefined && timestampAsOf.isDefined))
    val suffix = if (versionAsOf.isDefined) {
      s"_v${versionAsOf.get}"
    } else if (timestampAsOf.isDefined) {
      s"_t${timestampAsOf.get}"
    } else {
      ""
    }
    val limitSuffix = limit.map{ l => s"_l${l}"}.getOrElse("")
    BlockId(
      s"${DeltaSharingUtils.DELTA_SHARING_BLOCK_ID_PREFIX}" +
      s"_${sharedTableName}_$queryType$suffix$limitSuffix"
    )
  }

  val limits = scala.collection.mutable.Map[String, Long]()
  val requestedFormat = scala.collection.mutable.Map[String, String]()
  val jsonPredicateHints = scala.collection.mutable.Map[String, String]()
  @volatile var lastCallerOrg: String = ""

  // Tables (by name) whose format is parquet only AT a specific versionAsOf, delta otherwise.
  // Lets a test model a share that is delta at latest but parquet at a pinned version -- which the
  // name-based parquet detection cannot express on its own. Empty by default (no effect).
  val parquetOnlyAtVersion = scala.collection.mutable.Map[String, Long]()

  def clearParquetOnlyAtVersion(): Unit = parquetOnlyAtVersion.clear()

  /** True if `table` responds parquet for this `versionAsOf`, per [[parquetOnlyAtVersion]]. */
  private def isParquetPinnedVersion(table: Table, versionAsOf: Option[Long]): Boolean =
    (parquetOnlyAtVersion.get(table.name), versionAsOf) match {
      case (Some(pinned), Some(requested)) => pinned == requested
      case _ => false
    }

  // Captures (tableName, queryType, fileIdHash) for each getFiles call.
  val fileIdHashHistory = scala.collection.mutable.ArrayBuffer[(String, String, Option[String])]()

  def clearFileIdHashHistory(): Unit = fileIdHashHistory.synchronized {
    fileIdHashHistory.clear()
  }

  def getFileIdHashHistory: Seq[(String, String, Option[String])] = fileIdHashHistory.synchronized {
    fileIdHashHistory.toSeq
  }
}
