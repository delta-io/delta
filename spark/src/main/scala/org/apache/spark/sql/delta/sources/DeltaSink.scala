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

package org.apache.spark.sql.delta.sources

import java.util.concurrent.ConcurrentHashMap

import org.apache.spark.sql.delta._
import org.apache.spark.sql.delta.Relocated._
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.DeltaOperations.StreamingUpdate
import org.apache.spark.sql.delta.actions.{FileAction, Metadata, Protocol, SetTransaction}
import org.apache.spark.sql.delta.catalog.DeltaV2TableMarker
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.schema.{ImplicitMetadataOperation, SchemaMergingUtils, SchemaUtils}
import org.apache.spark.sql.delta.shims.ObjectTypeShims
import org.apache.spark.sql.delta.sources.DeltaSQLConf.AllowAutomaticWideningMode
import org.apache.spark.sql.delta.util.{Utils => DeltaUtils}
import org.apache.hadoop.fs.Path

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.internal.MDC
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Alias, Expression}
import org.apache.spark.sql.catalyst.types.DataTypeUtils
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, QuotingUtils}
import org.apache.spark.sql.connector.catalog.Table
import org.apache.spark.sql.execution.{QueryExecution, SQLExecution}
import org.apache.spark.sql.execution.datasources.v2.{DataSourceV2Relation, StreamingDataSourceV2ScanRelation}
import org.apache.spark.sql.execution.metric.{SQLMetric, SQLMetrics}
import org.apache.spark.sql.execution.metric.SQLMetrics.createMetric
import org.apache.spark.sql.execution.streaming.Sink
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.{ArrayType, DataType, MapType, StructType}
import org.apache.spark.util.Utils

/**
 * A streaming sink that writes data into a Delta Table.
 */
case class DeltaSink(
    sqlContext: SQLContext,
    path: Path,
    partitionColumns: Seq[String],
    outputMode: OutputMode,
    options: DeltaOptions,
    catalogTable: Option[CatalogTable] = None)
  extends Sink
    with ImplicitMetadataOperation
    with UpdateExpressionsSupport
    with DeltaLogging {

  private lazy val deltaLog = DeltaUtils.getDeltaLogFromTableOrPath(
    sqlContext.sparkSession, catalogTable, path)

  private val sqlConf = sqlContext.sparkSession.sessionState.conf

  // This have to be lazy because queryId is a thread local property that is not available
  // when the Sink object is created.
  lazy val queryId = sqlContext.sparkContext.getLocalProperty(StreamExecution.QUERY_ID_KEY)

  override protected val canOverwriteSchema: Boolean =
    outputMode == OutputMode.Complete() && options.canOverwriteSchema

  override protected val canMergeSchema: Boolean = options.canMergeSchema

  case class PendingTxn(batchId: Long,
                        optimisticTransaction: OptimisticTransaction,
                        streamingUpdate: StreamingUpdate,
                        newFiles: Seq[FileAction],
                        deletedFiles: Seq[FileAction]) {
    def commit(): Unit = {
      val sc = sqlContext.sparkContext
      val metrics = Map[String, SQLMetric](
        "numAddedFiles" -> createMetric(sc, "number of files added"),
        "numRemovedFiles" -> createMetric(sc, "number of files removed")
      )
      metrics("numRemovedFiles").set(deletedFiles.size)
      metrics("numAddedFiles").set(newFiles.size)
      optimisticTransaction.registerSQLMetrics(sqlContext.sparkSession, metrics)
      val setTxn = SetTransaction(appId = queryId, version = batchId,
        lastUpdated = Some(deltaLog.clock.getTimeMillis())) :: Nil
      val (_, durationMs) = Utils.timeTakenMs {
        optimisticTransaction
          .commit(actions = setTxn ++ newFiles ++ deletedFiles
            , op = streamingUpdate)
      }
      logInfo(
        log"Committed transaction, batchId=${MDC(DeltaLogKeys.BATCH_ID, batchId)}, " +
        log"duration=${MDC(DeltaLogKeys.DURATION, durationMs)} ms, " +
        log"added ${MDC(DeltaLogKeys.NUM_FILES, newFiles.size.toLong)} files, " +
        log"removed ${MDC(DeltaLogKeys.NUM_FILES2, deletedFiles.size.toLong)} files.")
      val executionId = sc.getLocalProperty(SQLExecution.EXECUTION_ID_KEY)
      SQLMetrics.postDriverMetricUpdates(sc, executionId, metrics.values.toSeq)
    }
  }

  override def addBatch(batchId: Long, data: DataFrame): Unit = {
    addBatchWithStatusImpl(batchId, data)
  }


  private def isV2TableOfLog(table: Table, sinkLog: DeltaLog): Boolean = table match {
    case v2Table: DeltaV2TableMarker =>
      v2Table.compositeId == sinkLog.compositeId
    case _ => false
  }

  private def addBatchWithStatusImpl(batchId: Long, data: DataFrame): Boolean = {
    val txn = deltaLog.startTransaction(catalogTable)
    assert(queryId != null)

    // Reject streaming writes if the query output schema contains void (NullType), or if the
    // target table has a generated void column. Stored (non-generated) void columns are allowed.
    if (SchemaUtils.nullTypeExistsRecursively(data.schema) ||
      GeneratedColumn.hasGeneratedNullTypeColumn(
        txn.protocol, txn.snapshot.schema)) {
      throw DeltaErrors.streamWriteNullTypeException
    }

    IdentityColumn.blockExplicitIdentityColumnInsert(
      txn.snapshot.schema,
      data.queryExecution.analyzed)

    // If the batch reads the same Delta table as this sink is going to write to, then this
    // write has dependencies. Then make sure that this commit set hasDependencies to true
    // by injecting a read on the whole table. This needs to be done explicitly because
    // MicroBatchExecution has already enforced all the data skipping (by forcing the generation
    // of the executed plan) even before the transaction was started.
    val selfScan = data.queryExecution.analyzed.collectFirst {
      case DeltaTable(index) if index.deltaLog.isSameLogAs(txn.deltaLog) => true
      case r: DataSourceV2Relation
          if isV2TableOfLog(r.table, txn.deltaLog) => true
      case r: StreamingDataSourceV2ScanRelation
          if isV2TableOfLog(r.relation.table, txn.deltaLog) => true
    }.nonEmpty
    if (selfScan) {
      txn.readWholeTable()
    }

    val writeSchema = getWriteSchema(txn.protocol, txn.metadata, data.schema)
    // Streaming sinks can't blindly overwrite schema. See Schema Management design doc for details
    updateMetadata(data.sparkSession, txn, writeSchema, partitionColumns, Map.empty,
      outputMode == OutputMode.Complete(), rearrangeOnly = false)

    val currentVersion = txn.txnVersion(queryId)
    if (currentVersion >= batchId) {
      logInfo(log"Skipping already complete epoch ${MDC(DeltaLogKeys.BATCH_ID, batchId)}, " +
        log"in query ${MDC(DeltaLogKeys.QUERY_ID, queryId)}")
      return false
    }

    val deletedFiles = outputMode match {
      case o if o == OutputMode.Complete() =>
        DeltaLog.assertRemovable(txn.snapshot)
        txn.filterFiles().map(_.remove)
      case _ => Nil
    }
    val (newFiles, writeFilesTimeMs) = Utils.timeTakenMs{
      txn.writeFiles(castDataIfNeeded(data, writeSchema), Some(options))
    }
    val totalSize = newFiles.map(_.getFileSize).sum
    val totalLogicalRecords = newFiles.map(_.numLogicalRecords.getOrElse(0L)).sum
    logInfo(
      log"Wrote ${MDC(DeltaLogKeys.NUM_FILES, newFiles.size.toLong)} files, " +
        log"with total size ${MDC(DeltaLogKeys.NUM_BYTES, totalSize)}, " +
      log"${MDC(DeltaLogKeys.NUM_RECORDS, totalLogicalRecords)} logical records, " +
      log"duration=${MDC(DeltaLogKeys.DURATION, writeFilesTimeMs)} ms.")

    val info = DeltaOperations.StreamingUpdate(outputMode, queryId, batchId, options.userMetadata
                                               )
    val pendingTxn = PendingTxn(batchId, txn, info, newFiles, deletedFiles)
    pendingTxn.commit()
    return true
  }

  /**
   * Returns the schema to use to write data to this delta table. The write schema includes new
   * columns to add with schema evolution and reconciles types to match the table types when
   * possible or apply type widening if enabled.
   */
  private def getWriteSchema(
      protocol: Protocol, metadata: Metadata, dataSchema: StructType): StructType = {
    if (canOverwriteSchema) return dataSchema

    val typeWideningMode = if (canMergeSchema && TypeWidening.isEnabled(protocol, metadata)) {
        TypeWideningMode.TypeEvolution(
          uniformIcebergCompatibleOnly = UniversalFormat.icebergEnabled(metadata),
          allowAutomaticWidening = AllowAutomaticWideningMode.fromConf(sqlConf))
      } else {
        TypeWideningMode.NoTypeWidening
      }
    SchemaMergingUtils.mergeSchemas(
      ObjectTypeShims.decode(metadata.schema),
      dataSchema,
      allowImplicitConversions = true,
      typeWideningMode = typeWideningMode
    )
  }

  /** Casts columns in the given dataframe to match the target schema. */
  private def castDataIfNeeded(data: DataFrame, targetSchema: StructType): DataFrame = {
    // We should respect 'spark.sql.caseSensitive' here but writing to a Delta sink is currently
    // case insensitive so we align with that.
    val targetTypes =
      CaseInsensitiveMap[DataType](targetSchema.map(field => field.name -> field.dataType).toMap)

    val needCast =
      if (sqlConf.getConf(DeltaSQLConf.DELTA_STREAMING_SINK_IMPLICIT_CAST_FOR_TYPE_MISMATCH_ONLY)) {
        def hasTypeMismatch(from: DataType, to: DataType): Boolean = (from, to) match {
          case (from: StructType, to: StructType) =>
            val otherFields = SchemaMergingUtils.toFieldMap(to.fields, caseSensitive = false)
            from.exists { field =>
              otherFields.get(field.name) match {
                case Some(other) => hasTypeMismatch(field.dataType, other.dataType)
                // Ignore extra fields.
                case None => false
              }
            }
          case (from: MapType, to: MapType) =>
            hasTypeMismatch(from.keyType, to.keyType) ||
              hasTypeMismatch(from.valueType, to.valueType)
          case (from: ArrayType, to: ArrayType) =>
            hasTypeMismatch(from.elementType, to.elementType)
          case (from, to) => from != to
        }

        hasTypeMismatch(data.schema, targetSchema)
      } else {
        // This will also return true if there are missing/extra nested fields or if nested fields
        // are in a different order than in the table schema. We don't actually need implicit
        // casting in these cases since Parquet will automatically fill missing fields with nulls
        // and resolves fields by name.
        data.schema.exists { field =>
          !DataTypeUtils.equalsIgnoreCaseAndNullability(field.dataType, targetTypes(field.name))
        }
      }

    if (!needCast) return data

    def exprForColumn(df: DataFrame, columnName: String): Expression =
      if (sqlConf.getConf(DeltaSQLConf.DELTA_STREAMING_SINK_IMPLICIT_CAST_ESCAPE_COLUMN_NAMES)) {
        df.col(QuotingUtils.quoteIdentifier(columnName)).expr
      } else {
        df.col(columnName).expr
      }

    val castColumns = data.columns.map { columnName =>
      val castExpr = castIfNeeded(
        fromExpression = exprForColumn(data, columnName),
        dataType = targetTypes(columnName),
        castingBehavior = CastByName(allowMissingStructField = true),
        columnName = columnName
      )
      Column(Alias(castExpr, columnName)())
    }

    data.queryExecution match {
      case i: IncrementalExecution =>
        DeltaStreamUtils.selectFromStreamingDataFrame(i, data, castColumns: _*)
      case _: QueryExecution =>
        data.select(castColumns: _*)
    }
  }

  override def toString(): String = s"DeltaSink[$path]"
}
