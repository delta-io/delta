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

package org.apache.spark.sql.delta.files

// scalastyle:off import.ordering.noEmptyLine
import java.net.URI
import java.util.Objects

import scala.collection.mutable
import org.apache.spark.sql.delta.RowIndexFilterType
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaErrors, DeltaLog, DeltaParquetFileFormat, Snapshot, SnapshotDescriptor}
import org.apache.spark.sql.delta.DefaultRowCommitVersion
import org.apache.spark.sql.delta.RowId
import org.apache.spark.sql.delta.actions.{AddFile, Metadata, Protocol}
import org.apache.spark.sql.delta.implicits._
import org.apache.spark.sql.delta.schema.SchemaUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.hadoop.fs.FileStatus
import org.apache.hadoop.fs.Path

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.{InternalRow, TableIdentifier}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Cast, Expression, GenericInternalRow, Literal}
import org.apache.spark.sql.execution.datasources._
import org.apache.spark.sql.types.StructType

/**
 * Similar to [[FileListingResult]], but maintains the partitions as [[AddFile]].
 */
case class DeltaFileListingResult(
    partitions: Seq[(InternalRow, Seq[AddFile])],
    addFiles: Seq[AddFile],
    sortTime: Long = 0L)

/**
 * A [[FileIndex]] that generates the list of files managed by the Tahoe protocol.
 */
abstract class TahoeFileIndex(
    val spark: SparkSession,
    override val deltaLog: DeltaLog,
    val path: Path)
  extends FileIndex
  with SupportsRowIndexFilters
  with SnapshotDescriptor {


  override def rootPaths: Seq[Path] = path :: Nil

  /**
   * Returns all matching/valid files by the given `partitionFilters` and `dataFilters`.
   * Implementations may avoid evaluating data filters when doing so would be expensive, but
   * *must* evaluate the partition filters; wrong results will be produced if AddFile entries
   * which don't match the partition filters are returned.
   */
  def matchingFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Seq[AddFile]

  /**
   * Utility method to convert a sequence of partition values (represented as a Map) and AddFiles
   * to a sequence of (partitionValuesRow, files) tuples. The partitionValuesRow is a
   * [[InternalRow]] representing the partition values. The files are represented as a
   * sequence of [[AddFile]].
   */
  private def convertPartitionsToInternalRow(
      partitions: Seq[(Map[String, String], Seq[AddFile])]): Seq[(InternalRow, Seq[AddFile])] = {
    partitions.map { case (partitionValues, addFiles) =>
        (getPartitionValuesRow(partitionValues), addFiles)
    }
  }

  /**
   * Returns (i) tuples of partition directories to their respective AddFile actions and
   * (ii) a collection of matched AddFiles. The matched AddFiles are those that meet the criteria
   * set by the partition and data filters. Essentially, this is a collection of all the files
   * associated with the identified partitions.
   */
  private[delta] def listPartitionsAsAddFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): (Seq[(InternalRow, Seq[AddFile])], Seq[AddFile]) = {
    val matchedFiles = matchingFiles(partitionFilters, dataFilters)
    val partitionValuesToFiles = matchedFiles.groupBy(_.partitionValues)
    (convertPartitionsToInternalRow(partitionValuesToFiles.toSeq), matchedFiles)
  }

  override def listFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Seq[PartitionDirectory] = {
    val partitionValuesToFiles = listAddFiles(partitionFilters, dataFilters)
    makePartitionDirectories(convertPartitionsToInternalRow(partitionValuesToFiles.toSeq))
  }


  private def listAddFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Map[Map[String, String], Seq[AddFile]] = {
    matchingFiles(partitionFilters, dataFilters).groupBy(_.partitionValues)
  }

  /**
   * Generates a FileStatusWithMetadata using data extracted from a given AddFile.
   */
  def fileStatusWithMetadataFromAddFile(addFile: AddFile): FileStatusWithMetadata = {
    val fs = new FileStatus(
      /* length */ addFile.size,
      /* isDir */ false,
      /* blockReplication */ 0,
      /* blockSize */ 1,
      /* modificationTime */ addFile.modificationTime,
      /* path */ absolutePath(addFile.path))
    val metadata = mutable.Map.empty[String, Any]
    addFile.baseRowId.foreach(baseRowId => metadata.put(RowId.BASE_ROW_ID, baseRowId))
    addFile.defaultRowCommitVersion.foreach(defaultRowCommitVersion =>
      metadata.put(DefaultRowCommitVersion.METADATA_STRUCT_FIELD_NAME, defaultRowCommitVersion))

    if (addFile.deletionVector != null) {
      metadata.put(DeltaParquetFileFormat.FILE_ROW_INDEX_FILTER_ID_ENCODED,
        addFile.deletionVector.serializeToBase64())

      // Set the filter type to IF_CONTAINED by default to let [[DeltaParquetFileFormat]] filter
      // out rows unless a filter type was explicitly provided in rowIndexFilters. This can happen
      // e.g. when reading CDC data to keep deleted rows instead of filtering them out.
      val filterType = rowIndexFilters.getOrElse(Map.empty)
        .getOrElse(addFile.path, RowIndexFilterType.IF_CONTAINED)
      metadata.put(DeltaParquetFileFormat.FILE_ROW_INDEX_FILTER_TYPE, filterType)
    }
    FileStatusWithMetadata(fs, metadata.toMap)
  }

  private[delta] def makePartitionDirectories(
      partitionValuesToFiles: Seq[(InternalRow, Seq[AddFile])]): Seq[PartitionDirectory] = {
    val timeZone = spark.sessionState.conf.sessionLocalTimeZone
    partitionValuesToFiles.map {
      case (partitionValues, files) =>
        val fileStatuses = files.map(f => fileStatusWithMetadataFromAddFile(f)).toArray
        PartitionDirectory(partitionValues, fileStatuses)
    }
  }

  protected def getPartitionValuesRow(partitionValues: Map[String, String]): GenericInternalRow = {
    val timeZone = spark.sessionState.conf.sessionLocalTimeZone
    val partitionRowValues = partitionSchema.map { p =>
      val colName = DeltaColumnMapping.getPhysicalName(p)
      val partValue = Literal(partitionValues.get(colName).orNull)
      Cast(partValue, p.dataType, Option(timeZone), ansiEnabled = false).eval()
    }.toArray
    new GenericInternalRow(partitionRowValues)
  }

  override def partitionSchema: StructType = metadata.partitionSchema

  def absolutePath(child: String): Path = {
    // scalastyle:off pathfromuri
    val p = new Path(new URI(child))
    // scalastyle:on pathfromuri
    if (p.isAbsolute) {
      p
    } else {
      new Path(path, p)
    }
  }

  override def toString: String = {
    // the rightmost 100 characters of the path
    val truncatedPath = truncateRight(path.toString, len = 100)
    s"Delta[version=$version, $truncatedPath]"
  }

  /**
   * Gets the rightmost {@code len} characters of a String.
   *
   * @return the trimmed and formatted string.
   */
  private def truncateRight(input: String, len: Int): String = {
    if (input.length > len) {
      "... " + input.takeRight(len)
    } else {
      input
    }
  }

  /**
   * Returns the path of the base directory of the given file path (i.e. its parent directory with
   * all the partition directories stripped off).
   */
  def getBasePath(filePath: Path): Option[Path] = Some(path)

}

/** A [[TahoeFileIndex]] that works with a specific [[SnapshotDescriptor]]. */
abstract class TahoeFileIndexWithSnapshotDescriptor(
    spark: SparkSession,
    deltaLog: DeltaLog,
    path: Path,
    snapshot: SnapshotDescriptor) extends TahoeFileIndex(spark, deltaLog, path) {

  override def version: Long = snapshot.version
  override def metadata: Metadata = snapshot.metadata
  override def protocol: Protocol = snapshot.protocol
  override def dataPath: Path = snapshot.dataPath
  override def logPath: Path = snapshot.logPath


  protected[delta] def numOfFilesIfKnown: Option[Long] = snapshot.numOfFilesIfKnown
  protected[delta] def sizeInBytesIfKnown: Option[Long] = snapshot.sizeInBytesIfKnown
}

/**
 * A lightweight [[SnapshotDescriptor]] implementation that points to an actual [[Snapshot]].
 *
 * @param snapshot the [[Snapshot]] this pointer points to
 */
class ShallowSnapshotDescriptor(
    snapshot: Snapshot,
    catalogTableOpt: Option[CatalogTable]) extends SnapshotDescriptor {
  override val deltaLog: DeltaLog = snapshot.deltaLog
  override val version: Long = snapshot.version
  override val metadata: Metadata = snapshot.metadata
  override val protocol: Protocol = snapshot.protocol
  override val dataPath: Path = snapshot.dataPath
  override val logPath: Path = snapshot.logPath
  // Avoid eager state reconstruction
  override protected[delta] def numOfFilesIfKnown: Option[Long] =
    deltaLog.getSnapshotAt(version, catalogTableOpt = catalogTableOpt).numOfFilesIfKnown
  override protected[delta] def sizeInBytesIfKnown: Option[Long] =
    deltaLog.getSnapshotAt(version, catalogTableOpt = catalogTableOpt).sizeInBytesIfKnown
}

/**
 * Keeps [[TahoeLogFileIndex]] source-compatible with Spark versions where [[FileIndex]] does not
 * yet define `isTimeTravel`.
 */
private[delta] trait TimeTravelFileIndexBridge {
  def isTimeTravel: Boolean
}

/**
 * A [[TahoeFileIndex]] that generates the list of files from DeltaLog with given partition filters.
 *
 * NOTE: This is NOT a [[TahoeFileIndexWithSnapshotDescriptor]] because we only use
 * [[snapshotAtAnalysis]] for actual data skipping if this is a time travel query, or if the index
 * was pinned to a snapshot (see [[pinSnapshot]]).
 */
case class TahoeLogFileIndex(
    override val spark: SparkSession,
    override val deltaLog: DeltaLog,
    override val path: Path,
    snapshotAtAnalysis: SnapshotDescriptor,
    catalogTableOpt: Option[CatalogTable],
    partitionFilters: Seq[Expression],
    isTimeTravelQuery: Boolean)
  extends TahoeFileIndex(spark, deltaLog, path)
  with TimeTravelFileIndexBridge {

  def this(
    spark: SparkSession,
    deltaLog: DeltaLog,
    path: Path,
    snapshotAtAnalysis: Snapshot,
    catalogTableOpt: Option[CatalogTable],
    partitionFilters: Seq[Expression] = Nil,
    isTimeTravelQuery: Boolean = false
  ) = this (
    spark,
    deltaLog,
    path,
    if (isTimeTravelQuery) snapshotAtAnalysis
    else new ShallowSnapshotDescriptor(snapshotAtAnalysis, catalogTableOpt),
    catalogTableOpt,
    partitionFilters,
    isTimeTravelQuery)

  require(!isTimeTravelQuery || snapshotAtAnalysis.isInstanceOf[Snapshot])


  // WARNING: Stability of this method is _NOT_ guaranteed!
  override def version: Long = {
    if (isTimeTravelQuery) snapshotAtAnalysis.version else deltaLog.unsafeVolatileSnapshot.version
  }

  // WARNING: These methods intentionally use [[snapshotAtAnalysis]]: the snapshot at analysis time,
  // which may differ from the one returned by [[getSnapshot]] that we will eventually scan, or the
  // snapshot that this index was pinned to (see [[pinSnapshot]]).
  override def metadata: Metadata = snapshotAtAnalysis.metadata
  override def protocol: Protocol = snapshotAtAnalysis.protocol
  override def dataPath: Path = deltaLog.dataPath
  override def logPath: Path = deltaLog.logPath

  private def checkSchemaOnRead: Boolean = {
    spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_SCHEMA_ON_READ_CHECK_ENABLED)
  }

  private def includeTableIdInComparisons: Boolean =
    spark.conf.get(DeltaSQLConf.DELTA_INCLUDE_TABLE_ID_IN_FILE_INDEX_COMPARISON)

  protected def getSnapshotToScan: Snapshot = {
    if (isTimeTravelQuery) {
      snapshotAtAnalysis.asInstanceOf[Snapshot]
    } else {
      deltaLog.update(stalenessAcceptable = true, catalogTableOpt = catalogTableOpt)
    }
  }

  /** Provides the version that's being used as part of the scan if this is a time travel query. */
  def versionToUse: Option[Long] = if (isTimeTravelQuery) Some(snapshotAtAnalysis.version) else None

  override def isTimeTravel: Boolean = isTimeTravelQuery

  def getSnapshot: Snapshot = {
    val snapshotToScan = getSnapshotToScan
    checkReadCompatible(snapshotToScan)

    // disallow reading table with empty schema, which we support creating now
    if (snapshotToScan.schema.isEmpty) {
      // print the catalog identifier or delta.`/path/to/table`
      var message = TableIdentifier(deltaLog.dataPath.toString, Some("delta")).quotedString
      throw DeltaErrors.readTableWithoutSchemaException(message)
    }

    snapshotToScan
  }

  /**
   * Throws if the given snapshot, which must not be older than [[snapshotAtAnalysis]], can't be
   * read with the schema and partition columns at analysis.
   */
  private def checkReadCompatible(snapshot: Snapshot): Unit = {
    // Always check read compatibility with column mapping tables
    if (checkSchemaOnRead) {
      // Ensure that the schema hasn't changed in an incompatible manner since analysis time:
      // 1. Check logical schema and partition column incompatibility
      // 2. Check column mapping read compatibility. The above check is not sufficient
      //    when the schema's logical names are not changing but the underlying physical name has
      //    changed. In this case, the data files cannot be read using the old schema any more.
      val snapshotSchema = snapshot.metadata.schema
      if (!SchemaUtils.isReadCompatible(
            snapshotAtAnalysis.schema,
            snapshotSchema,
            newPartitionColumns = snapshot.metadata.partitionColumns,
            oldPartitionColumns = snapshotAtAnalysis.metadata.partitionColumns) ||
          !DeltaColumnMapping.hasNoColumnMappingSchemaChanges(
            snapshot.metadata, snapshotAtAnalysis.metadata)) {
        throw DeltaErrors.schemaChangedSinceAnalysis(snapshotAtAnalysis.schema, snapshotSchema)
      }
    }
  }

  /**
   * Returns a copy of this index pinned to the given snapshot of its table, e.g. one returned by
   * [[getSnapshot]]. Like a time travel index, the copy lists files from that snapshot every time.
   * Throws if the snapshot can't be read with the schema and partition columns at analysis.
   */
  def pinSnapshot(snapshot: Snapshot): TahoeLogFileIndex = {
    // Within a transaction, the snapshot can be older than the one at analysis, if the plan was
    // analyzed after a later commit: the transaction scans its own snapshot of its table, and the
    // first snapshot it read of other tables. The check assumes a snapshot that isn't older (e.g.
    // it would reject a column added since), so skip it then, as the transaction does when
    // statistics skipping is enabled. Besides, the transaction fails to commit if the schema of
    // its table changed since it started.
    if (snapshot.version >= snapshotAtAnalysis.version) checkReadCompatible(snapshot)
    copy(snapshotAtAnalysis = snapshot, isTimeTravelQuery = true)
  }

  override def matchingFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Seq[AddFile] = {
    getSnapshot.filesForScan(this.partitionFilters ++ partitionFilters ++ dataFilters).files
  }

  override def inputFiles: Array[String] = {
    getSnapshot
      .filesForScan(partitionFilters).files
      .map(f => absolutePath(f.path).toString)
      .toArray
  }

  override def refresh(): Unit = {}
  override def sizeInBytes: Long = deltaLog.unsafeVolatileSnapshot.sizeInBytes

  override def equals(that: Any): Boolean = that match {
    case t: TahoeLogFileIndex =>
      t.path == path &&
        (if (includeTableIdInComparisons) {
          t.deltaLog.isSameLogAs(deltaLog)
        } else {
          t.deltaLog.dataPath == deltaLog.dataPath
        }) &&
        t.versionToUse == versionToUse && t.partitionFilters == partitionFilters
    case _ => false
  }

  override def hashCode: scala.Int = {
    if (includeTableIdInComparisons) {
      Objects.hashCode(path, deltaLog.compositeId, versionToUse, partitionFilters)
    } else {
      Objects.hashCode(path, deltaLog.dataPath, versionToUse, partitionFilters)
    }
  }

  protected[delta] def numOfFilesIfKnown: Option[Long] =
    deltaLog.unsafeVolatileSnapshot.numOfFilesIfKnown

  protected[delta] def sizeInBytesIfKnown: Option[Long] =
    deltaLog.unsafeVolatileSnapshot.sizeInBytesIfKnown
}

object TahoeLogFileIndex {
  def apply(
      spark: SparkSession,
      deltaLog: DeltaLog,
      catalogTableOpt: Option[CatalogTable]): TahoeLogFileIndex =
    new TahoeLogFileIndex(
      spark, deltaLog, deltaLog.dataPath, deltaLog.unsafeVolatileSnapshot, catalogTableOpt)

  def apply(
    spark: SparkSession,
    deltaLog: DeltaLog,
    path: Path,
    snapshotAtAnalysis: Snapshot,
    catalogTableOpt: Option[CatalogTable],
    partitionFilters: Seq[Expression] = Nil,
    isTimeTravelQuery: Boolean = false): TahoeLogFileIndex
  = new TahoeLogFileIndex(
    spark, deltaLog, path, snapshotAtAnalysis, catalogTableOpt, partitionFilters, isTimeTravelQuery)
}

/**
 * A [[TahoeFileIndex]] that generates the list of files from a given list of files
 * that are within a version range of DeltaLog.
 */
class TahoeBatchFileIndex(
    spark: SparkSession,
    val actionType: String,
    val addFiles: Seq[AddFile],
    deltaLog: DeltaLog,
    path: Path,
    val snapshot: SnapshotDescriptor,
    val partitionFiltersGenerated: Boolean = false)
  extends TahoeFileIndexWithSnapshotDescriptor(spark, deltaLog, path, snapshot) {

  override def matchingFiles(
      partitionFilters: Seq[Expression],
      dataFilters: Seq[Expression]): Seq[AddFile] = {
    DeltaLog.filterFileList(partitionSchema, addFiles.toDF(spark), partitionFilters)
      .as[AddFile]
      .collect()
  }

  override def inputFiles: Array[String] = {
    addFiles.map(a => absolutePath(a.path).toString).toArray
  }

  override def refresh(): Unit = {}
  override lazy val sizeInBytes: Long = addFiles.map(_.size).sum
}

trait SupportsRowIndexFilters {
  /**
   * If we know a-priori which exact rows we want to read (e.g., from a previous scan)
   * find the per-file filter here, which must be passed down to the appropriate reader.
   *
   * @return a mapping from file names to the row index filter for that file.
   */
  def rowIndexFilters: Option[Map[String, RowIndexFilterType]] = None
}

