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

package org.apache.spark.sql.delta.commands.cdc

import java.sql.Timestamp

import scala.collection.mutable.ListBuffer
import scala.util.control.NonFatal

import org.apache.spark.sql.delta._
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.commands.cdc.CDCReader.{cdcReadSchema, DeltaCDFRelation}
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.schema.{SchemaMergingUtils, SchemaUtils}
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaLogStreamingBackend, DeltaSource, DeltaSQLConf}

import org.apache.spark.internal.MDC
import org.apache.spark.rdd.RDD
import org.apache.spark.sql.{Column, DataFrame, Row, SparkSession, SQLContext}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{And, Attribute, Expression, Literal}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.{BaseRelation, CatalystScan, Filter}
import org.apache.spark.sql.types.{LongType, StringType, StructType, TimestampType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

/**
 * Represents a Delta log version, and how the version is determined.
 * @param version the determined version.
 * @param timestamp the commit timestamp of the determined version. Will be filled when the
 *                  version is determined by timestamp.
 */
case class ResolvedCDFVersion(version: Long, timestamp: Option[Timestamp]) {
  /** Whether this version is resolved by timestamp. */
  def resolvedByTimestamp: Boolean = timestamp.isDefined
}

// A snapshot coupled with a schema mode that user specified
case class SnapshotWithSchemaMode(snapshot: Snapshot, schemaMode: DeltaBatchCDFSchemaMode)

/**
 * The metadata that the files of each version of a batch CDF read were written with. A file that a
 * version adds, and its change data files, are written with the metadata of that version. A file
 * that a version removes was written with the metadata of the version before it: an operation that
 * changes the partition columns removes or re-adds every file, as `partitionValues` holds a value
 * for each partition column.
 *
 * @param changes the metadata in effect from each version on, by increasing version.
 */
case class CdfWrittenPartitioning(changes: Seq[(Long, Metadata)]) {
  require(changes.nonEmpty)

  private def metadataAt(version: Long): Metadata =
    changes.takeWhile(_._1 <= version).lastOption.getOrElse(changes.head)._2

  /** The metadata that the files a version adds, and its change data files, were written with. */
  def ofAddedFiles(version: Long): Metadata = metadataAt(version)

  /** The metadata that the files a version removes were written with. */
  def ofRemovedFiles(version: Long): Metadata = metadataAt(version - 1)
}

/** A table schema paired with the version it describes. */
case class SchemaWithVersion(version: Long, schema: StructType)

/**
 * A special BaseRelation wrapper for CDF reads.
 */
abstract class DeltaCDFRelationBase(
    snapshotWithSchemaMode: SnapshotWithSchemaMode,
    sqlContext: SQLContext,
    catalogTableOpt: Option[CatalogTable],
    startingSchemaWithVersion: Option[SchemaWithVersion],
    endingVersion: Option[Long]) extends BaseRelation with CatalystScan {

  protected val deltaLog: DeltaLog = snapshotWithSchemaMode.snapshot.deltaLog
  val startingVersion: Option[Long] = startingSchemaWithVersion.map(_.version)

  protected lazy val latestVersionOfTableDuringAnalysis: Long =
    deltaLog.update(catalogTableOpt = catalogTableOpt).version

  /**
   * There may be a slight divergence here in terms of what schema is in the latest data vs what
   * schema we have captured during analysis, but this is an inherent limitation of Spark.
   *
   * However, if there are schema changes between analysis and execution, since we froze this
   * schema, our schema incompatibility checks will kick in during the scan so we will always
   * be safe - Although it is a notable caveat that user should be aware of because the CDC query
   * may break.
   */
  protected lazy val endingVersionForBatchSchema: Long = endingVersion.map { v =>
    // As defined in the method doc, if ending version is greater than the latest version, we will
    // just use the latest version to find the schema.
    latestVersionOfTableDuringAnalysis min v
  }.getOrElse {
    // Or if endingVersion is not specified, we just use the latest schema.
    latestVersionOfTableDuringAnalysis
  }

  // The final snapshot whose schema is going to be used as this CDF relation's schema
  protected val snapshotForBatchSchema: Snapshot = snapshotWithSchemaMode.schemaMode match {
    case BatchCDFSchemaEndVersion =>
      // Fetch the ending version and its schema
      deltaLog.getSnapshotAt(endingVersionForBatchSchema, catalogTableOpt = catalogTableOpt)
    case _ =>
      // Apply the default, either latest generated by DeltaTableV2 or specified by Time-travel
      // options.
      snapshotWithSchemaMode.snapshot
  }


  /**
   * Keeps null filters from folding away a CDF scan before scan-time schema validation.
   * Only the relation schema is relaxed; the selected snapshot remains intact for validation.
   * Endpoint comparison does not detect intermediate nullability reversals.
   *
   * @param readSchema selected CDF schema before internal metadata cleanup
   * @param start schema and version resolved for the requested start
   */
  private def relaxNullabilityIfNeeded(
      readSchema: StructType,
      start: SchemaWithVersion): StructType = {
    // Equal versions have no schema transition. Also guard against an older selected schema
    // defensively: nullability tightening must be compared in version order.
    if (start.version >= snapshotForBatchSchema.version ||
        SchemaUtils.filterRecursively(readSchema, checkComplexTypes = true)(!_.nullable).isEmpty) {
      return readSchema
    }

    val startingPhysicalFields = DeltaColumnMapping.getPhysicalNameFieldMap(start.schema)
    val physicalPaths = DeltaColumnMapping.getLogicalNameToPhysicalNameMap(readSchema)
    SchemaMergingUtils.transformColumns(readSchema) { (path, field, _) =>
      val fieldPath = path :+ field.name
      // Physical paths preserve field identity across renames and column mapping upgrades.
      val startingField = startingPhysicalFields.get(physicalPaths(fieldPath))
      field.copy(nullable = field.nullable || startingField.exists(_.nullable))
    }
  }

  override val schema: StructType = {
    var readSchema =
      cdcReadSchema(snapshotForBatchSchema.metadata.schema)
    readSchema = startingSchemaWithVersion match {
      case Some(start) if sqlContext.sparkSession.sessionState.conf.getConf(
          DeltaSQLConf.DELTA_CDF_RELAX_TIGHTENED_NULLABILITY_ENABLED) =>
        relaxNullabilityIfNeeded(readSchema, start)
      case _ => readSchema
    }
    readSchema = DeltaTableUtils.removeInternalWriterMetadata(sqlContext.sparkSession, readSchema)
    readSchema = DeltaTableUtils.removeInternalDeltaMetadata(sqlContext.sparkSession, readSchema)
    readSchema
  }

  override def unhandledFilters(filters: Array[Filter]): Array[Filter] = Array.empty

  protected def constructRDD(
      df: DataFrame,
      requiredColumns: Seq[Attribute],
      filters: Seq[Expression]): RDD[Row] = {
    // Rewrite the attributes in the required columns and
    // pushed down filters to match the output of the internal DataFrame.
    val outputMap = df.queryExecution.analyzed.output.map(a => a.name -> a).toMap
    val projections =
      requiredColumns.map(a => Column(outputMap(a.name)))
    lazy val skipNondeterministicFilters =
      sqlContext.sparkSession.sessionState.conf.getConf(
        DeltaSQLConf.DELTA_CDF_SKIP_NONDETERMINISTIC_FILTER_PUSHDOWN)
    val filter = Column(
      filters
        // Spark evaluates nondeterministic predicates in a filter above the CDF scan.
        .filter(predicate => predicate.deterministic || !skipNondeterministicFilters)
        .map(_.transform { case a: Attribute => outputMap(a.name) })
        .reduceOption(And)
        .getOrElse(Literal.TrueLiteral)
    )

    df.filter(filter).select(projections: _*).rdd
  }
}

/**
 * Base trait for CDC readers that contains common functionality
 * shared across different CDC reader implementations.
 */
trait CDCReaderBase extends DeltaLogging {
  /**
   * Given timestamp or version, this method returns the corresponding version for that timestamp
   * or the version itself, as well as how the return version is obtained: by `version` or
   * `timestamp`.
   */
  private def getVersionForCDC(
      spark: SparkSession,
      deltaLog: DeltaLog,
      catalogTableOpt: Option[CatalogTable],
      conf: SQLConf,
      options: CaseInsensitiveStringMap,
      versionKey: String,
      timestampKey: String): Option[ResolvedCDFVersion] = {
    if (options.containsKey(versionKey)) {
      val version = options.get(versionKey)
      try {
        Some(ResolvedCDFVersion(version.toLong, timestamp = None))
      } catch {
        case _: NumberFormatException => throw DeltaErrors.versionInvalid(version)
      }
    } else if (options.containsKey(timestampKey)) {
      val ts = options.get(timestampKey)
      val spec = DeltaTimeTravelSpec(Some(Literal(ts)), None, Some("cdcReader"))
      val timestamp = spec.getTimestamp(spark.sessionState.conf)
      val allowOutOfRange = conf.getConf(DeltaSQLConf.DELTA_CDF_ALLOW_OUT_OF_RANGE_TIMESTAMP)
      val resolvedVersion = if (timestampKey == DeltaDataSource.CDC_START_TIMESTAMP_KEY) {
        // For the starting timestamp we need to find a version after the provided timestamp
        // we can use the same semantics as streaming.
        DeltaSource.getStartingVersionFromTimestamp(
          spark,
          new DeltaLogStreamingBackend(
            deltaLog, () => catalogTableOpt, spark,
            new DeltaOptions(Map.empty[String, String], conf)),
          deltaLog.unsafeVolatileSnapshot,
          timestamp,
          allowOutOfRange)
      } else {
        // For ending timestamp the version should be before the provided timestamp.
        DeltaTableUtils.resolveTimeTravelVersion(
          conf, deltaLog, catalogTableOpt, spec, allowOutOfRange)._1
      }
      Some(ResolvedCDFVersion(resolvedVersion, Some(timestamp)))
    } else {
      None
    }
  }

  /**
   * Get the batch cdf schema mode for a table, considering whether it has column mapping enabled
   * or not.
   */
  def getBatchSchemaModeForTable(
      spark: SparkSession,
      columnMappingEnabled: Boolean): DeltaBatchCDFSchemaMode = {
    if (columnMappingEnabled) {
      // Tables with column-mapping enabled can specify which schema version to use with this
      // config.
      DeltaBatchCDFSchemaMode(spark.sessionState.conf.getConf(
        DeltaSQLConf.DELTA_CDF_DEFAULT_SCHEMA_MODE_FOR_COLUMN_MAPPING_TABLE))
    } else {
      // Non column-mapping table uses the current default, which is typically `legacy` - usually
      // the latest schema is used, but it can depend on time-travel arguments as well.
      BatchCDFSchemaLegacy
    }
  }

  /**
   * Get a Relation that represents change data between two snapshots of the table.
   *
   * @param spark Spark session
   * @param snapshotToUse Snapshot to use to provide read schema and version
   * @param isTimeTravelQuery Whether this CDC scan is used in conjunction with time-travel args
   * @param conf SQL conf
   * @param options CDC specific options
   */
  def getCDCRelation(
      spark: SparkSession,
      snapshotToUse: Snapshot,
      catalogTableOpt: Option[CatalogTable],
      isTimeTravelQuery: Boolean,
      conf: SQLConf,
      options: CaseInsensitiveStringMap): BaseRelation = {
    val startingVersion = getVersionForCDC(
      spark,
      snapshotToUse.deltaLog,
      catalogTableOpt,
      conf,
      options,
      DeltaDataSource.CDC_START_VERSION_KEY,
      DeltaDataSource.CDC_START_TIMESTAMP_KEY).getOrElse {
      throw DeltaErrors.noStartVersionForCDC()
    }

    val endingVersionOpt = getVersionForCDC(
      spark,
      snapshotToUse.deltaLog,
      catalogTableOpt,
      conf,
      options,
      DeltaDataSource.CDC_END_VERSION_KEY,
      DeltaDataSource.CDC_END_TIMESTAMP_KEY
    )

    verifyStartingVersion(spark, snapshotToUse, catalogTableOpt, conf, startingVersion) match {
      case Some(toReturn) =>
        return toReturn
      case None =>
    }

    verifyEndingVersion(
      spark, snapshotToUse, catalogTableOpt, startingVersion, endingVersionOpt) match {
      case Some(toReturn) =>
        return toReturn
      case None =>
    }

    logInfo(
      log"startingVersion: ${MDC(DeltaLogKeys.START_VERSION, startingVersion.version)}, " +
        log"endingVersion: ${MDC(DeltaLogKeys.END_VERSION, endingVersionOpt.map(_.version))}")

    val startingSnapshot = snapshotToUse.deltaLog.getSnapshotAt(
      startingVersion.version,
      catalogTableOpt = catalogTableOpt,
      enforceTimeTravelWithinDeletedFileRetention = true)
    val columnMappingEnabledAtStartingVersion =
      startingSnapshot.metadata.columnMappingMode != NoMapping

    val columnMappingEnabledAtEndVersion = endingVersionOpt.exists { endingVersion =>
      // End version could be after the snapshot to use version, in which case it might not exist.
      if (endingVersion.version > snapshotToUse.version) {
        false
      } else {
        val endingSnapshot = snapshotToUse.deltaLog.getSnapshotAt(endingVersion.version,
          catalogTableOpt = catalogTableOpt)
        endingSnapshot.metadata.columnMappingMode != NoMapping &&
          endingVersion.version <= snapshotToUse.version
      }
    }

    val columnMappingEnabledAtSnapshotToUseVersion =
      snapshotToUse.metadata.columnMappingMode != NoMapping

    // Special handling for tables with column mapping mode enabled in any of the versions.
    val columnMappingEnabled = columnMappingEnabledAtSnapshotToUseVersion ||
      columnMappingEnabledAtEndVersion || columnMappingEnabledAtStartingVersion
    val schemaMode = getBatchSchemaModeForTable(spark, columnMappingEnabled = columnMappingEnabled)

    // Non-legacy schema mode options cannot be used with time-travel because the schema to use
    // will be confusing.
    if (isTimeTravelQuery && schemaMode != BatchCDFSchemaLegacy) {
      throw DeltaErrors.illegalDeltaOptionSchemaModeWithTimeTravel(
        DeltaSQLConf.DELTA_CDF_DEFAULT_SCHEMA_MODE_FOR_COLUMN_MAPPING_TABLE.key,
        schemaMode.name)
    }

    getConstructedCDCRelation(
      SnapshotWithSchemaMode(snapshotToUse, schemaMode),
      spark.sqlContext,
      catalogTableOpt,
      // Capture only the version and schema, without retaining the historical Snapshot.
      Some(SchemaWithVersion(startingSnapshot.version,
        startingSnapshot.metadata.schema)),
      endingVersionOpt.map(_.version)
    )
  }

  private def verifyStartingVersion(
      spark: SparkSession,
      snapshotToUse: Snapshot,
      catalogTableOpt: Option[CatalogTable],
      conf: SQLConf,
      startingVersion: ResolvedCDFVersion): Option[BaseRelation] = {
    // add a version check here that is cheap instead of after trying to list a large version
    // that doesn't exist
    if (startingVersion.version > snapshotToUse.version) {
      val allowOutOfRange = conf.getConf(DeltaSQLConf.DELTA_CDF_ALLOW_OUT_OF_RANGE_TIMESTAMP)
      if (allowOutOfRange) {
        return Some(emptyCDFRelation(spark, snapshotToUse, catalogTableOpt, BatchCDFSchemaLegacy))
      }
      throw DeltaErrors.startVersionAfterLatestVersion(
        startingVersion.version, snapshotToUse.version)
    }
    None
  }

  private def verifyEndingVersion(
      spark: SparkSession,
      snapshotToUse: Snapshot,
      catalogTableOpt: Option[CatalogTable],
      startingVersion: ResolvedCDFVersion,
      endingVersionOpt: Option[ResolvedCDFVersion]): Option[BaseRelation] = {
    // Given two timestamps, there is a case when both of them lay closely between two versions:
    // version:          4                                                 5
    //          ---------|-------------------------------------------------|--------
    //                           ^ start timestamp        ^ end timestamp
    // In this case the starting version will be 5 and ending version will be 4. We must not
    // throw `endBeforeStartVersionInCDC` but return empty result.
    endingVersionOpt.foreach { endingVersion =>
      if (startingVersion.resolvedByTimestamp && endingVersion.resolvedByTimestamp) {
        // The next `if` is true when end is less than start but no commit is in between.
        // We need to capture such a case and throw early.
        if (startingVersion.timestamp.get.after(endingVersion.timestamp.get)) {
          throw DeltaErrors.endBeforeStartVersionInCDC(
            startingVersion.version,
            endingVersion.version)
        }
        if (endingVersion.version == startingVersion.version - 1) {
          return Some(emptyCDFRelation(spark, snapshotToUse, catalogTableOpt, BatchCDFSchemaLegacy))
        }
      }
      if (endingVersionOpt.exists(_.version < startingVersion.version)) {
        throw DeltaErrors.endBeforeStartVersionInCDC(
          startingVersion.version,
          endingVersionOpt.get.version)
      }
    }
    None
  }

  private def emptyCDFRelation(
      spark: SparkSession,
      snapshot: Snapshot,
      catalogTableOpt: Option[CatalogTable],
      schemaMode: DeltaBatchCDFSchemaMode) = {
    new DeltaCDFRelation(
      SnapshotWithSchemaMode(snapshot, schemaMode),
      spark.sqlContext,
      catalogTableOpt,
      startingSchemaWithVersion = None,
      endingVersion = None) {
      override def buildScan(requiredColumns: Seq[Attribute], filters: Seq[Expression]): RDD[Row] =
        sqlContext.sparkSession.sparkContext.emptyRDD[Row]
    }
  }

  /**
   * Append CDC metadata columns to the provided schema.
   */
  def cdcReadSchema(deltaSchema: StructType): StructType = {
    deltaSchema
      .add(CDCReader.CDC_TYPE_COLUMN_NAME, StringType)
      .add(CDCReader.CDC_COMMIT_VERSION, LongType)
      .add(CDCReader.CDC_COMMIT_TIMESTAMP, TimestampType)
  }

  /**
   * Check metadata (which may contain schema change)'s read compatibility with read schema.
   */
  protected def checkBatchCdfReadSchemaIncompatibility(
      readSchemaSnapshot: SnapshotDescriptor,
      start: Long,
      end: Long,
      shouldCheckSchemaToBlockBatchRead: Boolean,
      metadata: Metadata,
      metadataVer: Long,
      isSchemaChange: Boolean,
      blockOnIncompatibleSchema: Boolean = true,
      blockOnIncompatiblePartitionSchema: Boolean = true): Unit = {
    // We do not check for any incompatibility if the global "I don't care" flag is turned on
    if (shouldCheckSchemaToBlockBatchRead) {
      // Column mapping incompatibilities
      val compatible = {
        // For column mapping schema change, the order matters because we don't want to treat
        // an ADD COLUMN as an inverse DROP COLUMN.
        if (metadataVer <= readSchemaSnapshot.version) {
          DeltaColumnMapping.hasNoColumnMappingSchemaChanges(
            newMetadata = readSchemaSnapshot.metadata, oldMetadata = metadata)
        } else {
          DeltaColumnMapping.hasNoColumnMappingSchemaChanges(
            newMetadata = metadata, oldMetadata = readSchemaSnapshot.metadata)
        }
      } && {
        // Other standard read incompatibilities
        if (metadataVer <= readSchemaSnapshot.version) {
          // If the metadata is before the read schema version, make sure:
          // a) metadata schema is a part of the read schema, i.e. only ADD COLUMN can evolve
          //    metadata schema into read schema
          // b) data type for common fields remain the same
          // c) metadata schema should not contain field that is nullable=true but the read schema
          //    is nullable=false.
          // d) read schema should not contain a field that is nullable=false and that the
          //    metadata schema lacks: data written with the metadata schema has no value for it.
          SchemaUtils.isReadCompatible(
            existingSchema = metadata.schema,
            readSchema = readSchemaSnapshot.schema,
            forbidTightenNullability = true,
            forbidAddedNotNullFields = true)
        } else {
          // If the metadata is POST the read schema version, which can happen due to time-travel
          // or simply a divergence between analyzed version and the actual latest
          // version during scan, we will make sure the other way around:
          // a) the metadata must be a super set of the read schema, i.e. only ADD COLUMN can
          //    evolve read schema into metadata schema
          // b) data type for common fields remain the same
          // c) read schema should not contain field that is nullable=false but the metadata
          //    schema has nullable=true.
          SchemaUtils.isReadCompatible(
            existingSchema = readSchemaSnapshot.schema,
            readSchema = metadata.schema,
            forbidTightenNullability = false)
        }
      }

      val newPartitionColumns = readSchemaSnapshot.metadata.partitionColumns
      val oldPartitionColumns = metadata.partitionColumns
      val hasPartitionSchemaChange = !SchemaUtils.isPartitionCompatible(
        newPartitionColumns = newPartitionColumns,
        oldPartitionColumns = oldPartitionColumns)
      val partitionSchemaChangeCheckEnabled = SQLConf.get.getConf(
        DeltaSQLConf.DELTA_CDF_BLOCK_READS_ACROSS_PARTITION_SCHEMA_CHANGES)
      // Files are read with the partition columns they were written with, so a partition schema
      // change alone does not produce wrong values and does not need to block the read.
      val readFilesWithWrittenPartitioning = SQLConf.get.getConf(
        DeltaSQLConf.DELTA_CDF_READ_FILES_WITH_WRITTEN_PARTITIONING)
      val blockOnPartitionSchemaChange = blockOnIncompatiblePartitionSchema &&
        partitionSchemaChangeCheckEnabled && !readFilesWithWrittenPartitioning

      if (!compatible || hasPartitionSchemaChange) {
        recordDeltaEvent(
          readSchemaSnapshot.deltaLog,
          "delta.changeDataFeed.schemaIncompatibility",
          data = Map(
            "startVersion" -> start,
            "endVersion" -> end,
            "readVersion" -> readSchemaSnapshot.version,
            "incompatibleVersion" -> metadataVer,
            "isStartVersionCheck" -> !isSchemaChange,
            "isSchemaCompatible" -> compatible,
            "hasPartitionSchemaChange" -> hasPartitionSchemaChange,
            "partitionSchemaCheckEnabled" -> partitionSchemaChangeCheckEnabled,
            "readFilesWithWrittenPartitioning" -> readFilesWithWrittenPartitioning,
            "partitionSchemaBlockEnabled" -> blockOnPartitionSchemaChange,
            "schemaCheckEnabled" -> blockOnIncompatibleSchema))
      }
      if ((!compatible && blockOnIncompatibleSchema) ||
          (hasPartitionSchemaChange && blockOnPartitionSchemaChange)) {
        throw DeltaErrors.blockBatchCdfReadWithIncompatibleSchemaChange(
          start, end,
          // The consistent read schema
          readSchemaSnapshot.metadata.schema, readSchemaSnapshot.version,
          // The conflicting schema or schema change version
          metadataVer,
          isSchemaChange || hasPartitionSchemaChange
        )
      }
    }
  }

  /**
   * Tracks the partition schema changes of a batch CDF read: whether one happens on a non-empty
   * table, and the versions whose metadata changes the physical partition columns.
   *
   * @param startSnapshotHasData whether the start snapshot has files. Only evaluated when
   *                             [[blockStartVersionPartitionSchemaCheck]] needs it.
   */
  protected class CdfPartitionSchemaTracker(
      startVersion: Long,
      startMetadata: Metadata,
      startSnapshotHasData: => Boolean) {
    private val startPartitionColumns = startMetadata.partitionColumns
    private lazy val startHasData = startSnapshotHasData
    private var hasSeenDataInRange = false
    private var hasSeenPartitionSchemaChange = false
    private var hadDataInRangeBeforeFirstPartitionSchemaChange = false
    // The start version and every version whose metadata changes the physical partition columns,
    // with the metadata in effect from that version on.
    private val partitionColumnsChanges = ListBuffer(startVersion -> startMetadata)

    def processMetadata(version: Long, metadata: Metadata): Unit = {
      if (!hasSeenPartitionSchemaChange && !SchemaUtils.isPartitionCompatible(
          newPartitionColumns = metadata.partitionColumns,
          oldPartitionColumns = startPartitionColumns)) {
        hasSeenPartitionSchemaChange = true
        hadDataInRangeBeforeFirstPartitionSchemaChange = hasSeenDataInRange
      }
      val previousMetadata = partitionColumnsChanges.last._2
      if (metadata.physicalPartitionColumns != previousMetadata.physicalPartitionColumns) {
        partitionColumnsChanges += version -> metadata
      }
    }

    def processActions(actions: Seq[Action]): Unit = {
      val commitInfo = actions.collectFirst { case ci: CommitInfo => ci }
      val changesData = CommitInfo.fileActionChangesData(commitInfo)
      hasSeenDataInRange ||= actions.exists {
        case _: AddCDCFile => true
        case add: AddFile => changesData(add)
        case remove: RemoveFile => changesData(remove)
        case _ => false
      }
    }

    def blockStartVersionPartitionSchemaCheck: Boolean = {
      if (hasSeenPartitionSchemaChange) {
        hadDataInRangeBeforeFirstPartitionSchemaChange || startHasData
      } else {
        hasSeenDataInRange || startHasData
      }
    }

    /**
     * Returns the metadata that the files of each version were written with, or None if they were
     * all written with the physical partition columns of `readMetadata`.
     *
     * @param metadataBeforeStart the metadata of the version before the start version, if the start
     *                            version removes files and has a metadata action.
     */
    def writtenPartitioning(
        readMetadata: Metadata,
        metadataBeforeStart: Option[Metadata]): Option[CdfWrittenPartitioning] = {
      val changes = metadataBeforeStart.map(m => (startVersion - 1) -> m).toSeq ++
        partitionColumnsChanges
      if (changes.forall(_._2.physicalPartitionColumns == readMetadata.physicalPartitionColumns)) {
        None
      } else {
        Some(CdfWrittenPartitioning(changes))
      }
    }
  }

  private def isPreviousVersionSchemaCompatible(
      readSchemaSnapshot: SnapshotDescriptor,
      metadata: Metadata,
      metadataVer: Long): Boolean = {
    // Compare schemas in version order so adding a column remains read-compatible.
    val metadataAtOrBeforeReadVersion = metadataVer <= readSchemaSnapshot.version
    val compatibleColumnMapping = if (metadataAtOrBeforeReadVersion) {
      DeltaColumnMapping.hasNoColumnMappingSchemaChanges(
        newMetadata = readSchemaSnapshot.metadata, oldMetadata = metadata)
    } else {
      DeltaColumnMapping.hasNoColumnMappingSchemaChanges(
        newMetadata = metadata, oldMetadata = readSchemaSnapshot.metadata)
    }
    compatibleColumnMapping && {
      if (metadataAtOrBeforeReadVersion) {
        SchemaUtils.isReadCompatible(
          existingSchema = metadata.schema,
          readSchema = readSchemaSnapshot.schema,
          forbidTightenNullability = true,
          forbidAddedNotNullFields = true)
      } else {
        SchemaUtils.isReadCompatible(
          existingSchema = readSchemaSnapshot.schema,
          readSchema = metadata.schema,
          forbidTightenNullability = false)
      }
    }
  }

  private def checkPreviousVersionSchemaIncompatibility(
      readSchemaSnapshot: SnapshotDescriptor,
      start: Long,
      end: Long,
      previousMetadata: Metadata,
      previousVersion: Long,
      schemaCheckEnabled: Boolean): Boolean = {
    // Compare column identities for rows removed by the starting commit.
    val previousMode = previousMetadata.columnMappingMode
    val readMode = readSchemaSnapshot.metadata.columnMappingMode
    val compatibleColumnIdentities = if (previousMode != NoMapping && readMode != NoMapping &&
        previousMode != readMode) {
      false
    } else if (previousMode == IdMapping && readMode == IdMapping) {
      // Independent tables can reuse physical names with different IDs after replacement.
      val readFields = DeltaColumnMapping.getPhysicalNameFieldMap(readSchemaSnapshot.schema)
      DeltaColumnMapping.getPhysicalNameFieldMap(previousMetadata.schema)
        .forall { case (path, field) =>
          readFields.get(path).forall { readField =>
            DeltaColumnMapping.getColumnId(field) == DeltaColumnMapping.getColumnId(readField)
          }
        }
    } else {
      true
    }
    val schemaIncompatible = !compatibleColumnIdentities ||
      !isPreviousVersionSchemaCompatible(readSchemaSnapshot, previousMetadata, previousVersion)
    if (schemaIncompatible) {
      recordDeltaEvent(
        readSchemaSnapshot.deltaLog,
        "delta.changeDataFeed.schemaIncompatibility",
        data = Map(
          "startVersion" -> start,
          "endVersion" -> end,
          "readVersion" -> readSchemaSnapshot.version,
          "incompatibleVersion" -> previousVersion,
          "isStartVersionCheck" -> true,
          "isPriorVersionCheck" -> true,
          "isSchemaCompatible" -> false,
          "schemaCheckEnabled" -> schemaCheckEnabled,
          "readSchema" -> readSchemaSnapshot.schema.json,
          "incompatibleSchema" -> previousMetadata.schema.json,
          "readColumnMappingMode" -> readMode.name,
          "incompatibleColumnMappingMode" -> previousMode.name))
    }
    schemaIncompatible
  }

  /**
   * Returns the metadata of the version before the starting commit, which the files that the
   * starting commit removes were written with. Returns None if the starting commit is the first
   * version or if the version before it cannot be loaded.
   */
  protected def loadMetadataBeforeStartVersion(
      readSchemaSnapshot: SnapshotDescriptor,
      start: Long,
      end: Long,
      catalogTableOpt: Option[CatalogTable]): Option[Metadata] = {
    if (start == 0) {
      return None
    }
    try {
      Some(readSchemaSnapshot.deltaLog
        .getSnapshotAt(start - 1, catalogTableOpt = catalogTableOpt).metadata)
    } catch {
      case NonFatal(error) =>
        // Unavailable history must not block the read.
        recordStartVersionSchemaCheckError(readSchemaSnapshot, start, end, error)
        None
    }
  }

  private def recordStartVersionSchemaCheckError(
      readSchemaSnapshot: SnapshotDescriptor,
      start: Long,
      end: Long,
      error: Throwable): Unit = {
    recordDeltaEvent(
      readSchemaSnapshot.deltaLog,
      "delta.changeDataFeed.startVersionSchemaCheckError",
      data = Map(
        "startVersion" -> start,
        "endVersion" -> end,
        "readVersion" -> readSchemaSnapshot.version,
        "incompatibleVersion" -> (start - 1),
        "schemaCheckEnabled" -> SQLConf.get.getConf(
          DeltaSQLConf.DELTA_CDF_START_VERSION_SCHEMA_CHECK_ENABLED),
        "errorClass" -> error.getClass.getName,
        "errorMessage" -> error.getMessage))
  }

  /**
   * Validate the old data schema when the starting commit changes metadata and removes files.
   * Callers must check that those removed files are selected for the CDF scan.
   *
   * @param previousMetadata the metadata of the version before the starting commit, from
   *                         [[loadMetadataBeforeStartVersion]]. None skips the check.
   */
  protected def checkStartVersionRemovedFilesSchema(
      readSchemaSnapshot: SnapshotDescriptor,
      start: Long,
      end: Long,
      checkSchemaToBlockRead: Boolean,
      previousMetadata: Option[Metadata],
      operation: Option[String]): Unit = {
    if (start > 0 && checkSchemaToBlockRead) {
      val previousVersion = start - 1
      val schemaCheckEnabled = SQLConf.get.getConf(
        DeltaSQLConf.DELTA_CDF_START_VERSION_SCHEMA_CHECK_ENABLED)
      val schemaIncompatible = try {
        previousMetadata.exists { metadata =>
          checkPreviousVersionSchemaIncompatibility(
            readSchemaSnapshot, start, end, metadata, previousVersion, schemaCheckEnabled)
        }
      } catch {
        case NonFatal(error) =>
          // Unexpected validation failures must not block the read.
          recordStartVersionSchemaCheckError(readSchemaSnapshot, start, end, error)
          return
      }
      if (schemaIncompatible && schemaCheckEnabled) {
        throw DeltaErrors.blockBatchCdfReadWithIncompatibleStartingCommitSchema(
          start, previousVersion, operation)
      }
    }
  }

  def shouldCheckSchemaToBlockBatchRead(
      spark: SparkSession,
      deltaLog: DeltaLog,
      isStreaming: Boolean): Boolean = {
    // Check schema read-compatibility
    val allowUnsafeBatchReadOnIncompatibleSchemaChanges =
      spark.sessionState.conf.getConf(
        DeltaSQLConf.DELTA_CDF_UNSAFE_BATCH_READ_ON_INCOMPATIBLE_SCHEMA_CHANGES)

    if (allowUnsafeBatchReadOnIncompatibleSchemaChanges) {
      recordDeltaEvent(deltaLog, "delta.unsafe.cdf.readOnColumnMappingSchemaChanges")
    }

    !isStreaming && !allowUnsafeBatchReadOnIncompatibleSchemaChanges
  }

  def getConstructedCDCRelation(
      snapshotWithSchemaMode: SnapshotWithSchemaMode,
      sqlContext: SQLContext,
      catalogTableOpt: Option[CatalogTable],
      startingSchemaWithVersion: Option[SchemaWithVersion],
      endingVersion: Option[Long]): BaseRelation

  /**
   * Builds a map from commit versions to associated commit timestamps where the timestamp
   * is the modification time of the commit file. Note that this function will not return
   * InCommitTimestamps, it is up to the consumer of this function to decide whether the
   * file modification time is the correct commit timestamp or whether they need to read the ICT.
   *
   * @param start  start commit version
   * @param end  end commit version (inclusive)
   */
  def getNonICTTimestampsByVersion(
      deltaLog: DeltaLog,
      start: Long,
      end: Long): Map[Long, Timestamp] = {
    // Correct timestamp values are only available through DeltaHistoryManager.getCommits(). Commit
    // info timestamps are wrong, and file modification times are wrong because they need to be
    // monotonized first. This just performs a list (we don't read the contents of the files in
    // getCommits()) so the performance overhead is minimal.
    val monotonizationStart =
      math.max(start - DeltaHistoryManager.POTENTIALLY_UNMONOTONIZED_TIMESTAMPS, 0)
    val commits = DeltaHistoryManager.getCommitsWithNonIctTimestamps(
      deltaLog.store,
      deltaLog.logPath,
      monotonizationStart,
      Some(end + 1),
      deltaLog.newDeltaHadoopConf())

    // Note that the timestamps come from filesystem modification timestamps, so they're
    // milliseconds since epoch and we don't need to deal with timezones.
    commits.map(f => (f.version -> new Timestamp(f.timestamp))).toMap
  }

  /**
   * Represents the changes between some start and end version of a Delta table
   * @param fileChangeDf contains all of the file changes (AddFile, RemoveFile, AddCDCFile)
   * @param numFiles the number of AddFile + RemoveFile + AddCDCFiles that are in the df
   * @param numBytes the total size of the AddFile + RemoveFile + AddCDCFiles that are in the df
   */
  case class CDCVersionDiffInfo(fileChangeDf: DataFrame, numFiles: Long, numBytes: Long)
}
