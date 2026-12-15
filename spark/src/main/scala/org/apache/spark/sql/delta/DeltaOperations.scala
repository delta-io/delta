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
import scala.collection.mutable

import org.apache.spark.sql.delta.DeltaOperationMetrics.MetricsTransformer
import org.apache.spark.sql.delta.actions.{Metadata, Protocol}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.JsonUtils

import org.apache.spark.sql.{SaveMode, SparkSession}
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical.DeltaMergeIntoClause
import org.apache.spark.sql.execution.metric.SQLMetric
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.streaming.OutputMode
import org.apache.spark.sql.types.{StructField, StructType}

/**
 * Exhaustive list of operations that can be performed on a Delta table. These operations are
 * tracked as the first line in delta logs, and power `DESCRIBE HISTORY` for Delta tables.
 */
object DeltaOperations {
  /** A parameter key that a Delta operation can record in its commit history. */
  case class OperationParameterKey(
      name: String
  ) {
    /** Lets parameter maps read `Key -> value` and still produce a `(String, Any)` entry. */
    def ->(value: Any): (String, Any) = name -> value
  }

  /** The parameter keys that the operations named `operationNames` can record. */
  sealed abstract class OperationParameterKeys(val operationNames: String*) {
    private val declared = mutable.ArrayBuffer.empty[OperationParameterKey]

    protected def declare(
        name: String
    ): OperationParameterKey = {
      val key = OperationParameterKey(
        name
      )
      declared += key
      key
    }

    /** Declares a key whose values describe the table's structure, never its data. */
    protected def safe(name: String): OperationParameterKey = declare(
      name
    )

    /** Declares a key whose values can contain table data, such as a predicate. */
    protected def redacted(name: String): OperationParameterKey = declare(
      name
    )

    /** Declares a key that is shared with other operations. */
    protected def reuse(key: OperationParameterKey): OperationParameterKey = {
      declared += key
      key
    }

    final lazy val keys: Map[String, OperationParameterKey] =
      declared.map(k => k.name -> k).toMap
  }

  /** Parameter keys that several operations record. */
  object SharedKeys extends OperationParameterKeys() {
    val Predicate = redacted("predicate")
    val PartitionBy = safe("partitionBy")
    val ClusterByColumns = safe(CLUSTERING_PARAMETER_KEY)
    val IsDynamicPartitionOverwrite = safe("isDynamicPartitionOverwrite")
    val CanOverwriteSchema = safe("canOverwriteSchema")
    val CanMergeSchema = safe("canMergeSchema")
    val IsManaged = safe("isManaged")
    val Description = redacted("description")
    val Properties = redacted("properties")
    val Columns = redacted("columns")
    val BatchId = safe("batchId")
  }

  /**
   * An operation that can be performed on a Delta table.
   * @param name The name of the operation.
   */
  sealed abstract class Operation(val name: String) {
    def parameters: Map[String, Any]

    lazy val jsonEncodedValues: Map[String, String] =
      parameters.mapValues(JsonUtils.toJson(_)).toMap

    val operationMetrics: Set[String] = Set()

    def transformMetrics(metrics: Map[String, SQLMetric]): Map[String, String] = {
      metrics.filterKeys( s =>
        operationMetrics.contains(s)
      ).mapValues(_.value.toString).toMap
    }

    val userMetadata: Option[String] = None

    /** Whether this operation changes data */
    def changesData: Boolean = false

    /**
     * Manually transform the deletion vector metrics, because they are not part of
     * `operationMetrics` and are filtered out by the super.transformMetrics() call.
     */
    def transformDeletionVectorMetrics(
        allMetrics: Map[String, SQLMetric],
        dvMetrics: Map[String, MetricsTransformer] = DeltaOperationMetrics.DELETION_VECTORS)
    : Map[String, String] = {
      dvMetrics.flatMap { case (metric, transformer) =>
        transformer.transformToString(metric, allMetrics)
      }
    }

    /**
     * A transaction that commits AddFile actions with deletionVector should have column stats that
     * are not tight bounds. An exception to this is ComputeStats operation, which recomputes stats
     * on these files, and the new stats are tight bounds. Some other operations that merely take an
     * existing AddFile action and commit a copy of it, not changing the deletionVector or stats,
     * can then also recommit AddFile with deletionVector and tight bound stats that were recomputed
     * before.
     *
     * An operation for which this can happen, and there is no way that it could be committing
     * new deletion vectors, should set this to false to bypass this check.
     * All other operations should set this to true, so that this is validated during commit.
     *
     * This is abstract to force the implementers of all operations to think about this setting.
     * All operations should add a comment justifying this setting.
     * Any operation that sets this to false should add a test in TightBoundsSuite.
     */
    def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean

    /**
     * Whether the transaction is updating metadata of existing files.
     *
     * The Delta protocol allows committing AddFile actions for files that already exist on the
     * latest version of the table, without committing corresponding RemoveFile actions. This is
     * used to update the metadata of existing files, e.g. to recompute statistics or add tags.
     *
     * Such operations need special handling during conflict checking, especially against
     * no-data-change transactions, because the read/delete conflict can be resolved with
     * read-file-remapping and because there is no RemoveFile action to trigger a delete/delete
     * conflict. In case you are adding such operation, make sure to include a test for conflicts
     * with business *and* no-data-change transactions, e.g. optimize.
     */
    def isInPlaceFileMetadataUpdate: Option[Boolean]

    /**
     * Whether we expect logical data changes from this operation.
     * Validated during commit, gated by `DELTA_COMMIT_VALIDATE_EXPECTED_DATA_CHANGE_MODE`.
     */
    def expectedFileDataChange: Option[Boolean]


    /**
     * Whether this operation is allowed to change the set and order of partition columns.
     * Operations creating tables may always change the partitioning, so it's considered supported
     * implicitly and checked in OptimisticTransaction. It is ignored what is returned here for
     * operations that create a new table. Operations can return false in that case. Operations
     * that replace tables or insert may return true depending on their mode and parameters.
     * Most other operations should return false.
     */
    def canChangePartitionColumns: Boolean
  }

  abstract class OperationWithPredicates(name: String, val predicates: Seq[Expression])
      extends Operation(name) {
    private val predicateString = JsonUtils.toJson(predicatesToString(predicates))
    override def parameters: Map[String, Any] = Map(SharedKeys.Predicate -> predicateString)
  }

  /** Recorded during batch inserts. Predicates can be provided for overwrites. */
  val OP_WRITE = "WRITE"
  object WriteKeys extends OperationParameterKeys(OP_WRITE) {
    val Mode = safe("mode")
    val PartitionBy = reuse(SharedKeys.PartitionBy)
    val Predicate = reuse(SharedKeys.Predicate)
    val IsDynamicPartitionOverwrite = reuse(SharedKeys.IsDynamicPartitionOverwrite)
    val CanOverwriteSchema = reuse(SharedKeys.CanOverwriteSchema)
    val CanMergeSchema = reuse(SharedKeys.CanMergeSchema)
    val ReplaceOnCond = redacted("replaceOnCond")
    val ReplaceUsingCols = safe("replaceUsingCols")
  }

  case class Write(
      mode: SaveMode,
      partitionBy: Option[Seq[String]] = None,
      predicate: Option[String] = None,
      override val userMetadata: Option[String] = None,
      isDynamicPartitionOverwrite: Option[Boolean] = None,
      canOverwriteSchema: Option[Boolean] = None,
      canMergeSchema: Option[Boolean] = None,
      replaceOnCond: Option[String] = None,
      replaceUsingCols: Option[String] = None
  ) extends Operation(OP_WRITE) {
    import WriteKeys._
    override val parameters: Map[String, Any] = Map(Mode -> mode.name()
    ) ++
      partitionBy.map(PartitionBy -> JsonUtils.toJson(_)) ++
      // Only log these fields when explicitly set to avoid noise in DESCRIBE HISTORY when users do
      // not set them. This means we don't distinguish between explicitly disabled (false) and unset
      // (defaults to disabled), but that's fine as the distinction is not particularly interesting.
      predicate.map(Predicate -> _) ++
      isDynamicPartitionOverwrite.map(IsDynamicPartitionOverwrite -> _) ++
      canOverwriteSchema.map(CanOverwriteSchema -> _) ++
      canMergeSchema.map(CanMergeSchema -> _) ++
      replaceOnCond.map(ReplaceOnCond -> _) ++
      replaceUsingCols.map(v => ReplaceUsingCols -> s"($v)")

    val replaceWhereMetricsEnabled = SparkSession.active.conf.get(
      DeltaSQLConf.REPLACEWHERE_METRICS_ENABLED)

    val insertOverwriteRemoveMetricsEnabled = SparkSession.active.conf.get(
      DeltaSQLConf.OVERWRITE_REMOVE_METRICS_ENABLED)

    override def transformMetrics(metrics: Map[String, SQLMetric]): Map[String, String] = {
      // Need special handling for replaceWhere as it is implemented as a Write + Delete.
      // We have special handling for replaceOn and replaceUsing as well.
      if (shouldCollectInsertReplaceMetrics) {
        var strMetrics = super.transformMetrics(metrics)
        // find the case where deletedRows are not captured
        if (strMetrics.get("numDeletedRows").exists(_ == "0") &&
          strMetrics.get("numRemovedFiles").exists(_ != "0")) {
          // identify when row level metrics are unavailable. This will happen when the entire
          // table or partition are deleted.
          strMetrics -= "numDeletedRows"
          strMetrics -= "numCopiedRows"
          strMetrics -= "numAddedFiles"
        }

        // in the case when stats are not collected we need to remove all row based metrics
        // If the DF provided to replaceWhere is an empty DataFrame and we don't have stats
        // we won't return row level metrics.
        if (strMetrics.get("numOutputRows").exists(_ == "0") &&
            strMetrics.get("numFiles").exists(_ != 0)) {
          strMetrics -= "numDeletedRows"
          strMetrics -= "numOutputRows"
          strMetrics -= "numCopiedRows"
        }

        strMetrics
      } else {
        super.transformMetrics(metrics)
      }
    }

    override val operationMetrics: Set[String] =
      if (!shouldCollectInsertReplaceMetrics) {
        // Remove metrics are included to replaceWhere metrics
        // so they need to be added only when replaceWhere metrics are not presented
        val overwriteMetrics =
          if (mode == SaveMode.Overwrite && insertOverwriteRemoveMetricsEnabled) {
            DeltaOperationMetrics.OVERWRITE_REMOVES
          } else {
            Set.empty
          }
        DeltaOperationMetrics.WRITE ++ overwriteMetrics
      } else {
        // Need special handling for replaceWhere as rows/files are deleted as well.
        // We have special handling for replaceOn and replaceUsing as well.
        DeltaOperationMetrics.WRITE_REPLACE_WHERE
      }

    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    // DVs can be introduced by the replaceWhere operation.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    // The dataChange write option allows WRITE to be used for data-rearrangement operations.
    override def expectedFileDataChange: Option[Boolean] = None

    def shouldCollectInsertReplaceMetrics: Boolean =
      (predicate.nonEmpty && replaceWhereMetricsEnabled) ||
        replaceOnCond.nonEmpty ||
        replaceUsingCols.nonEmpty

    override def canChangePartitionColumns: Boolean = {
      // We don't have to return true if it is a new table, only on overwrite.
      mode == SaveMode.Overwrite && canOverwriteSchema.getOrElse(false)
    }
  }

  case class RemoveColumnMapping(
      override val userMetadata: Option[String] = None) extends Operation("REMOVE COLUMN MAPPING") {
    override def parameters: Map[String, Any] = Map()

    override val operationMetrics: Set[String] = DeltaOperationMetrics.REMOVE_COLUMN_MAPPING

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object StreamingUpdateKeys extends OperationParameterKeys("STREAMING UPDATE") {
    val QueryOutputMode = safe("outputMode")
    val QueryId = safe("queryId")
    val EpochId = safe("epochId")
  }

  /** Recorded during streaming inserts. */
  case class StreamingUpdate(
      outputMode: OutputMode,
      queryId: String,
      epochId: Long,
      override val userMetadata: Option[String] = None
  ) extends Operation("STREAMING UPDATE") {
    import StreamingUpdateKeys._
    override val parameters: Map[String, Any] =
      Map(QueryOutputMode -> outputMode.toString, QueryId -> queryId, EpochId -> epochId.toString
      )
    override val operationMetrics: Set[String] = DeltaOperationMetrics.STREAMING_UPDATE
    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }
  /** Recorded while deleting certain partitions. */
  val OP_DELETE = "DELETE"
  object DeleteKeys extends OperationParameterKeys(OP_DELETE) {
    val Predicate = reuse(SharedKeys.Predicate)
  }

  case class Delete(predicate: Seq[Expression])
      extends OperationWithPredicates(OP_DELETE, predicate) {
    override val operationMetrics: Set[String] = DeltaOperationMetrics.DELETE

    override def transformMetrics(metrics: Map[String, SQLMetric]): Map[String, String] = {
      var strMetrics = super.transformMetrics(metrics)
      // find the case where deletedRows are not captured
      if (strMetrics("numDeletedRows") == "0" && strMetrics("numRemovedFiles") != "0") {
        // identify when row level metrics are unavailable. This will happen when the entire
        // table or partition are deleted.
        strMetrics -= "numDeletedRows"
        strMetrics -= "numCopiedRows"
        strMetrics -= "numAddedFiles"
      }

      val dvMetrics = transformDeletionVectorMetrics(metrics)
      strMetrics ++ dvMetrics
    }
    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }
  /** Recorded when truncating the table. */
  case class Truncate() extends Operation("TRUNCATE") {
    override val parameters: Map[String, Any] = Map.empty
    override val operationMetrics: Set[String] = DeltaOperationMetrics.TRUNCATE
    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  object ConvertKeys extends OperationParameterKeys("CONVERT") {
    val NumFiles = safe("numFiles")
    val PartitionedBy = safe("partitionedBy")
    val CollectStats = safe("collectStats")
    val CatalogTableName = redacted("catalogTable")
    val SourceFormat = safe("sourceFormat")
  }

  /** Recorded when converting a table into a Delta table. */
  case class Convert(
      numFiles: Long,
      partitionBy: Seq[String],
      collectStats: Boolean,
      catalogTable: Option[String],
      sourceFormat: Option[String]) extends Operation("CONVERT") {
    import ConvertKeys._
    override val parameters: Map[String, Any] = Map(
      NumFiles -> numFiles,
      PartitionedBy -> JsonUtils.toJson(partitionBy),
      CollectStats -> collectStats) ++
        catalogTable.map(CatalogTableName -> _) ++
        sourceFormat.map(SourceFormat -> _)
    override val operationMetrics: Set[String] = DeltaOperationMetrics.CONVERT
    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions with DVs and non-tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  /** Represents the predicates and action type (insert, update, delete) for a Merge clause */
  case class MergePredicate(
      predicate: Option[String],
      actionType: String)

  object MergePredicate {
    def apply(mergeClause: DeltaMergeIntoClause): MergePredicate = {
      MergePredicate(
        predicate = mergeClause.condition.map(_.simpleString(SQLConf.get.maxToStringFields)),
        mergeClause.clauseType.toLowerCase())
    }
  }

  /**
   * Recorded when a merge operation is committed to the table.
   *
   * `updatePredicate`, `deletePredicate`, and `insertPredicate` are DEPRECATED.
   * Only use `predicate`, `matchedPredicates`, `notMatchedPredicates` and
   * `notMatchedBySourcePredicates` to record the merge.
   */
  val OP_MERGE = "MERGE"
  object MergeKeys extends OperationParameterKeys(OP_MERGE) {
    val Predicate = reuse(SharedKeys.Predicate)
    val UpdatePredicate = redacted("updatePredicate")
    val DeletePredicate = redacted("deletePredicate")
    val InsertPredicate = redacted("insertPredicate")
    val MatchedPredicates = redacted("matchedPredicates")
    val NotMatchedPredicates = redacted("notMatchedPredicates")
    val NotMatchedBySourcePredicates = redacted("notMatchedBySourcePredicates")
  }

  case class Merge(
      predicate: Option[Expression],
      updatePredicate: Option[String],
      deletePredicate: Option[String],
      insertPredicate: Option[String],
      matchedPredicates: Seq[MergePredicate],
      notMatchedPredicates: Seq[MergePredicate],
      notMatchedBySourcePredicates: Seq[MergePredicate]
  )
    extends OperationWithPredicates(OP_MERGE, predicate.toSeq) {

    import MergeKeys._
    override val parameters: Map[String, Any] = {
      super.parameters ++
        updatePredicate.map(UpdatePredicate -> _).toMap ++
        deletePredicate.map(DeletePredicate -> _).toMap ++
        insertPredicate.map(InsertPredicate -> _).toMap +
        (MatchedPredicates -> JsonUtils.toJson(matchedPredicates)) +
        (NotMatchedPredicates -> JsonUtils.toJson(notMatchedPredicates)) +
        (NotMatchedBySourcePredicates -> JsonUtils.toJson(notMatchedBySourcePredicates))
    }
    override val operationMetrics: Set[String] = DeltaOperationMetrics.MERGE

    override def transformMetrics(metrics: Map[String, SQLMetric]): Map[String, String] = {

      var strMetrics = super.transformMetrics(metrics)

      strMetrics += "numSourceRows" -> metrics("operationNumSourceRows").value.toString

      // We have to recalculate "numOutputRows" to avoid counting CDC rows
      if (metrics.contains("numTargetRowsInserted") &&
          metrics.contains("numTargetRowsUpdated") &&
          metrics.contains("numTargetRowsCopied")) {
        val actualNumOutputRows = metrics("numTargetRowsInserted").value +
          metrics("numTargetRowsUpdated").value +
          metrics("numTargetRowsCopied").value
        strMetrics += "numOutputRows" -> actualNumOutputRows.toString
      }

      val dvMetrics = transformDeletionVectorMetrics(
        metrics, dvMetrics = DeltaOperationMetrics.MERGE_DELETION_VECTORS)
      strMetrics ++= dvMetrics

      strMetrics
    }

    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions with DVs and non-tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  object Merge {
    /** constructor to provide default values for deprecated fields */
    def apply(
        predicate: Option[Expression],
        matchedPredicates: Seq[MergePredicate],
        notMatchedPredicates: Seq[MergePredicate],
        notMatchedBySourcePredicates: Seq[MergePredicate]
    ): Merge = Merge(
          predicate,
          updatePredicate = None,
          deletePredicate = None,
          insertPredicate = None,
          matchedPredicates,
          notMatchedPredicates,
          notMatchedBySourcePredicates
    )
  }

  /** Recorded when an update operation is committed to the table. */
  val OP_UPDATE = "UPDATE"
  object UpdateKeys extends OperationParameterKeys(OP_UPDATE) {
    val Predicate = reuse(SharedKeys.Predicate)
  }

  case class Update(predicate: Option[Expression])
      extends OperationWithPredicates(OP_UPDATE, predicate.toSeq) {
    override val operationMetrics: Set[String] = DeltaOperationMetrics.UPDATE

    override def changesData: Boolean = true

    override def transformMetrics(metrics: Map[String, SQLMetric]): Map[String, String] = {
      val dvMetrics = transformDeletionVectorMetrics(metrics)
      super.transformMetrics(metrics) ++ dvMetrics
    }

    // This operation shouldn't be introducing AddFile actions with DVs and non-tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }
  object CreateTableKeys extends OperationParameterKeys("CREATE TABLE", "CREATE TABLE AS SELECT") {
    val IsManaged = reuse(SharedKeys.IsManaged)
    val Description = reuse(SharedKeys.Description)
    val PartitionBy = reuse(SharedKeys.PartitionBy)
    val ClusterByColumns = reuse(SharedKeys.ClusterByColumns)
    val Properties = reuse(SharedKeys.Properties)
  }

  /** Recorded when the table is created. */
  case class CreateTable(
      metadata: Metadata,
      isManaged: Boolean,
      asSelect: Boolean = false,
      clusterBy: Option[Seq[String]] = None
  ) extends Operation("CREATE TABLE" + s"${if (asSelect) " AS SELECT" else ""}") {
    import CreateTableKeys._
    override val parameters: Map[String, Any] = Map(
      IsManaged -> isManaged.toString,
      Description -> Option(metadata.description),
      PartitionBy -> JsonUtils.toJson(metadata.partitionColumns),
      ClusterByColumns -> JsonUtils.toJson(clusterBy.getOrElse(Seq.empty)),
      Properties -> JsonUtils.toJson(metadata.configuration)
    )
    override val operationMetrics: Set[String] = if (!asSelect) {
      Set()
    } else {
      DeltaOperationMetrics.WRITE
    }
    override def changesData: Boolean = asSelect

    // This operation shouldn't be introducing AddFile actions with DVs and non-tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = true
  }
  object ReplaceTableKeys extends OperationParameterKeys(
      "REPLACE TABLE",
      "REPLACE TABLE AS SELECT",
      "CREATE OR REPLACE TABLE",
      "CREATE OR REPLACE TABLE AS SELECT") {
    val IsManaged = reuse(SharedKeys.IsManaged)
    val Description = reuse(SharedKeys.Description)
    val PartitionBy = reuse(SharedKeys.PartitionBy)
    val ClusterByColumns = reuse(SharedKeys.ClusterByColumns)
    val Properties = reuse(SharedKeys.Properties)
    val Predicate = reuse(SharedKeys.Predicate)
    val IsDynamicPartitionOverwrite = reuse(SharedKeys.IsDynamicPartitionOverwrite)
    val CanOverwriteSchema = reuse(SharedKeys.CanOverwriteSchema)
    val CanMergeSchema = reuse(SharedKeys.CanMergeSchema)
    val IsV1SaveAsTableOverwrite = safe("isV1SaveAsTableOverwrite")
  }

  /** Recorded when the table is replaced. */
  case class ReplaceTable(
      metadata: Metadata,
      isManaged: Boolean,
      orCreate: Boolean,
      asSelect: Boolean = false,
      override val userMetadata: Option[String] = None,
      clusterBy: Option[Seq[String]] = None,
      predicate: Option[String] = None,
      isDynamicPartitionOverwrite: Option[Boolean] = None,
      canOverwriteSchema: Option[Boolean] = None,
      canMergeSchema: Option[Boolean] = None,
      isV1SaveAsTableOverwrite: Option[Boolean] = None
  ) extends Operation(s"${if (orCreate) "CREATE OR " else ""}REPLACE TABLE" +
      s"${if (asSelect) " AS SELECT" else ""}") {
    import ReplaceTableKeys._
    override val parameters: Map[String, Any] = Map(
      IsManaged -> isManaged.toString,
      Description -> Option(metadata.description),
      PartitionBy -> JsonUtils.toJson(metadata.partitionColumns),
      ClusterByColumns -> JsonUtils.toJson(clusterBy.getOrElse(Seq.empty)),
      Properties -> JsonUtils.toJson(metadata.configuration)
  ) ++
    // Only log these fields when explicitly set to avoid noise in DESCRIBE HISTORY when users do
    // not set them. This means we don't distinguish between explicitly disabled (false) and unset
    // (defaults to disabled), but that's fine as the distinction is not particularly interesting.
    predicate.map(Predicate -> _) ++
    isDynamicPartitionOverwrite.map(IsDynamicPartitionOverwrite -> _) ++
    canOverwriteSchema.map(CanOverwriteSchema -> _) ++
    canMergeSchema.map(CanMergeSchema -> _) ++
    isV1SaveAsTableOverwrite.map(IsV1SaveAsTableOverwrite -> _)

    private val insertOverwriteRemoveMetricsEnabled = SparkSession.active.conf.get(
      DeltaSQLConf.OVERWRITE_REMOVE_METRICS_ENABLED)

    override val operationMetrics: Set[String] = if (!asSelect) {
      Set()
    } else {
      val overwriteMetrics =
        if (insertOverwriteRemoveMetricsEnabled) DeltaOperationMetrics.OVERWRITE_REMOVES
        else Set.empty
      DeltaOperationMetrics.WRITE ++ overwriteMetrics
    }
    override def changesData: Boolean = true

    // This operation shouldn't be introducing AddFile actions with DVs and non-tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    // We allow ReplaceTable operations to change partition columns when they are
    // 1) creating/replacing a new table, 2) not invoked via saveAsTable or 3) invoked via
    // saveAsTable but with schema overwrite.
    override def canChangePartitionColumns: Boolean = !isV1SaveAsTableOverwrite.getOrElse(false) ||
      (isV1SaveAsTableOverwrite.getOrElse(false) && canOverwriteSchema.getOrElse(false))
  }
  /** Recorded when the table properties are set. */
  val OP_SET_TBLPROPERTIES = "SET TBLPROPERTIES"
  object SetTablePropertiesKeys extends OperationParameterKeys(OP_SET_TBLPROPERTIES) {
    val Properties = reuse(SharedKeys.Properties)
  }

  case class SetTableProperties(
      properties: Map[String, String]) extends Operation(OP_SET_TBLPROPERTIES) {
    override val parameters: Map[String, Any] =
      Map(SetTablePropertiesKeys.Properties -> JsonUtils.toJson(properties))

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    // Note: This operation may trigger additional actions and additional commits. For example
    // RowTrackingBackfill. These are separate transactions, and this check is performed separately.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }
  object UnsetTablePropertiesKeys extends OperationParameterKeys("UNSET TBLPROPERTIES") {
    val Properties = reuse(SharedKeys.Properties)
    val IfExists = safe("ifExists")
  }

  /** Recorded when the table properties are unset. */
  case class UnsetTableProperties(
      propKeys: Seq[String],
      ifExists: Boolean) extends Operation("UNSET TBLPROPERTIES") {
    import UnsetTablePropertiesKeys._
    override val parameters: Map[String, Any] = Map(
      Properties -> JsonUtils.toJson(propKeys),
      IfExists -> ifExists)

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }
  /** Recorded when dropping a table feature. */
  val OP_DROP_FEATURE = "DROP FEATURE"
  object DropTableFeatureKeys extends OperationParameterKeys(OP_DROP_FEATURE) {
    val FeatureName = safe("featureName")
    val TruncateHistory = safe("truncateHistory")
  }

  case class DropTableFeature(
      featureName: String,
      truncateHistory: Boolean) extends Operation(OP_DROP_FEATURE) {
    import DropTableFeatureKeys._
    override val parameters: Map[String, Any] = Map(
      FeatureName -> featureName,
      TruncateHistory -> truncateHistory)

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    // Note: this operation may trigger additional actions and additional commits. These would be
    // separate transactions, and this check is performed separately.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(true)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  /**
   * Recorded when dropping deletion vectors. Deletion Vector tombstones directly reference
   * deletion vector files within the retention period. This is to protect them from deletion
   * against oblivious writers when vacuuming.
   */
  object AddDeletionVectorsTombstones extends Operation("Deletion Vector Tombstones") {
    override val parameters: Map[String, Any] = Map.empty

    // This operation should only introduce RemoveFile actions.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object AddColumnsKeys extends OperationParameterKeys("ADD COLUMNS") {
    val Columns = reuse(SharedKeys.Columns)
  }

  /** Recorded when columns are added. */
  case class AddColumns(
      colsToAdd: Seq[QualifiedColTypeWithPositionForLog]) extends Operation("ADD COLUMNS") {

    override val parameters: Map[String, Any] = Map(
      AddColumnsKeys.Columns -> JsonUtils.toJson(colsToAdd.map {
        case QualifiedColTypeWithPositionForLog(columnPath, column, colPosition) =>
          Map(
            "column" -> structFieldToMap(columnPath, column)
          ) ++ colPosition.map("position" -> _.toString)
      }))

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  /** Recorded when columns are dropped. */
  val OP_DROP_COLUMN = "DROP COLUMNS"
  object DropColumnsKeys extends OperationParameterKeys(OP_DROP_COLUMN) {
    val Columns = reuse(SharedKeys.Columns)
  }

  case class DropColumns(
    colsToDrop: Seq[Seq[String]]) extends Operation(OP_DROP_COLUMN) {

    override val parameters: Map[String, Any] = Map(
      DropColumnsKeys.Columns -> JsonUtils.toJson(colsToDrop.map(UnresolvedAttribute(_).name)))

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  /** Recorded when column is renamed */
  val OP_RENAME_COLUMN = "RENAME COLUMN"
  object RenameColumnKeys extends OperationParameterKeys(OP_RENAME_COLUMN) {
    val OldColumnPath = safe("oldColumnPath")
    val NewColumnPath = safe("newColumnPath")
  }

  case class RenameColumn(oldColumnPath: Seq[String], newColumnPath: Seq[String])
    extends Operation(OP_RENAME_COLUMN) {
    import RenameColumnKeys._
    override val parameters: Map[String, Any] = Map(
      OldColumnPath -> UnresolvedAttribute(oldColumnPath).name,
      NewColumnPath -> UnresolvedAttribute(newColumnPath).name
    )

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = true
  }

  object ChangeColumnKeys extends OperationParameterKeys("CHANGE COLUMN") {
    val Column = redacted("column")
    val Position = safe("position")
  }

  /** Recorded when columns are changed. */
  case class ChangeColumn(
      columnPath: Seq[String],
      columnName: String,
      newColumn: StructField,
      colPosition: Option[String]) extends Operation("CHANGE COLUMN") {

    import ChangeColumnKeys._
    override val parameters: Map[String, Any] = Map(
      Column -> JsonUtils.toJson(structFieldToMap(columnPath, newColumn))
    ) ++ colPosition.map(Position -> _)

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  object ChangeColumnsKeys extends OperationParameterKeys("CHANGE COLUMNS") {
    val Columns = reuse(SharedKeys.Columns)
  }

  /** Recorded when columns are changed in bulk. */
  case class ChangeColumns(columns: Seq[ChangeColumn]) extends Operation("CHANGE COLUMNS") {

    override val parameters: Map[String, Any] = Map(
      ChangeColumnsKeys.Columns -> JsonUtils.toJson(
        columns.map(col =>
          structFieldToMap(col.columnPath, col.newColumn) ++ col.colPosition.map("position" -> _))
      )
    )

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  object ReplaceColumnsKeys extends OperationParameterKeys("REPLACE COLUMNS") {
    val Columns = reuse(SharedKeys.Columns)
  }

  /** Recorded when columns are replaced. */
  case class ReplaceColumns(
      columns: Seq[StructField]) extends Operation("REPLACE COLUMNS") {

    override val parameters: Map[String, Any] = Map(
      ReplaceColumnsKeys.Columns -> JsonUtils.toJson(columns.map(structFieldToMap(Seq.empty, _))))

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = false
  }

  object UpgradeProtocolKeys extends OperationParameterKeys("UPGRADE PROTOCOL") {
    val NewProtocol = safe("newProtocol")
  }

  case class UpgradeProtocol(newProtocol: Protocol) extends Operation("UPGRADE PROTOCOL") {
    override val parameters: Map[String, Any] =
      Map(UpgradeProtocolKeys.NewProtocol -> JsonUtils.toJson(Map(
      "minReaderVersion" -> newProtocol.minReaderVersion,
      "minWriterVersion" -> newProtocol.minWriterVersion,
      "readerFeatures" -> newProtocol.readerFeatures,
      "writerFeatures" -> newProtocol.writerFeatures
    )))

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object ManualUpdate extends Operation("Manual Update") {
    override val parameters: Map[String, Any] = Map.empty

    // Unsafe manual update disables checks.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    // Manual update operations can commit arbitrary actions. In case this field is needed consider
    // adding a new Delta operation. For test-only code use TestOperation.
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = None

    override def expectedFileDataChange: Option[Boolean] = None

    override def canChangePartitionColumns: Boolean = true
  }

  /** A commit without any actions. Could be used to force creation of new checkpoints. */
  object EmptyCommit extends Operation("Empty Commit") {
    override val parameters: Map[String, Any] = Map.empty

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object UpdateColumnMetadataKeys extends OperationParameterKeys() {
    val Columns = reuse(SharedKeys.Columns)
  }

  case class UpdateColumnMetadata(
      operationName: String,
      columns: Seq[(Seq[String], StructField)])
    extends Operation(operationName) {
    override val parameters: Map[String, Any] = {
      Map(UpdateColumnMetadataKeys.Columns -> JsonUtils.toJson(columns.map {
        case (path, field) => structFieldToMap(path, field)
      }))
    }

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object UpdateSchemaKeys extends OperationParameterKeys("UPDATE SCHEMA") {
    val OldSchema = redacted("oldSchema")
    val NewSchema = redacted("newSchema")
  }

  case class UpdateSchema(oldSchema: StructType, newSchema: StructType)
      extends Operation("UPDATE SCHEMA") {
    import UpdateSchemaKeys._
    override val parameters: Map[String, Any] = Map(
      OldSchema -> JsonUtils.toJson(oldSchema),
      NewSchema -> JsonUtils.toJson(newSchema))

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object AddConstraintKeys extends OperationParameterKeys("ADD CONSTRAINT") {
    val ConstraintName = redacted("name")
    val Expr = redacted("expr")
  }

  case class AddConstraint(
      constraintName: String, expr: String) extends Operation("ADD CONSTRAINT") {
    import AddConstraintKeys._
    override val parameters: Map[String, Any] = Map(ConstraintName -> constraintName, Expr -> expr)

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object DropConstraintKeys extends OperationParameterKeys("DROP CONSTRAINT") {
    val ConstraintName = redacted("name")
    val Expr = redacted("expr")
    val Existed = safe("existed")
  }

  case class DropConstraint(
      constraintName: String, expr: Option[String]) extends Operation("DROP CONSTRAINT") {
    import DropConstraintKeys._
    override val parameters: Map[String, Any] = {
      expr.map { e =>
        Map(ConstraintName -> constraintName, Expr -> e, Existed -> "true")
      }.getOrElse {
        Map(ConstraintName -> constraintName, Existed -> "false")
      }
    }

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object ComputeStatsKeys extends OperationParameterKeys("COMPUTE STATS") {
    val Predicate = reuse(SharedKeys.Predicate)
  }

  /** Recorded when recomputing stats on the table. */
  case class ComputeStats(predicate: Seq[Expression])
      extends OperationWithPredicates("COMPUTE STATS", predicate) {

    // ComputeStats operation commits AddFiles with recomputed stats which are always tight bounds,
    // even when DVs are present. This check should be disabled.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    // ComputeStats operation only updates statistics of existing files.
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(true)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  /** Recorded when restoring a Delta table to an older version. */
  val OP_RESTORE = "RESTORE"
  object RestoreKeys extends OperationParameterKeys(OP_RESTORE) {
    val Version = safe("version")
    val Timestamp = safe("timestamp")
  }

  case class Restore(
      version: Option[Long],
      timestamp: Option[String]) extends Operation(OP_RESTORE) {
    import RestoreKeys._
    override val parameters: Map[String, Any] = Map(
      Version -> version,
      Timestamp -> timestamp)
    override def changesData: Boolean = true

    override val operationMetrics: Set[String] = DeltaOperationMetrics.RESTORE

    // Restore operation commits AddFiles with files, DVs and stats from the version it restores to.
    // It can happen that tight bound stats were recomputed before by ComputeStats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    // The restore operation could perform in-place file metadata updates. However, the difference
    // between the current and the restored state is computed using only the (path, DV) pairs as
    // identifiers, meaning that metadata differences are ignored.
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    // RESTORE can deliberately stamp file actions with either value via RESTORE_DATA_CHANGE.
    override def expectedFileDataChange: Option[Boolean] = None

    override def canChangePartitionColumns: Boolean = false
  }

  sealed abstract class OptimizeOrReorg(override val name: String, predicates: Seq[Expression])
    extends OperationWithPredicates(name, predicates)

  /** operation name for ROW TRACKING BACKFILL command */
  val ROW_TRACKING_BACKFILL_OPERATION_NAME = "ROW TRACKING BACKFILL"
  val ROW_TRACKING_UNBACKFILL_OPERATION_NAME = "ROW TRACKING UNBACKFILL"

  /** parameter key to indicate whether it's an Auto Compaction */
  val AUTO_COMPACTION_PARAMETER_KEY = "auto"

  /** operation name for REORG command */
  val REORG_OPERATION_NAME = "REORG"
  /** operation name for OPTIMIZE command */
  val OPTIMIZE_OPERATION_NAME = "OPTIMIZE"
  /** parameter key to indicate which columns to z-order by */
  val ZORDER_PARAMETER_KEY = "zOrderBy"
  /** parameter key to indicate clustering columns */
  val CLUSTERING_PARAMETER_KEY = "clusterBy"
  /** parameter key to indicate the operation for `OPTIMIZE tbl FULL` */
  val CLUSTERING_IS_FULL_KEY = "isFull"

  object OptimizeKeys extends OperationParameterKeys(OPTIMIZE_OPERATION_NAME) {
    val Predicate = reuse(SharedKeys.Predicate)
    val ZOrderBy = safe(ZORDER_PARAMETER_KEY)
    val ClusterByColumns = reuse(SharedKeys.ClusterByColumns)
    val Auto = safe(AUTO_COMPACTION_PARAMETER_KEY)
    val IsFull = safe(CLUSTERING_IS_FULL_KEY)
  }

  /** Recorded when optimizing the table. */
  case class Optimize(
      predicate: Seq[Expression],
      zOrderBy: Seq[String] = Seq.empty,
      auto: Boolean = false,
      clusterBy: Option[Seq[String]] = None,
      isFull: Boolean = false
  ) extends OptimizeOrReorg(OPTIMIZE_OPERATION_NAME, predicate) {
    import OptimizeKeys._
    override val parameters: Map[String, Any] = super.parameters ++ Map(
      // When clustering columns are specified, set the zOrderBy key to empty.
      ZOrderBy -> JsonUtils.toJson(if (clusterBy.isEmpty) zOrderBy else Seq.empty),
      ClusterByColumns -> JsonUtils.toJson(clusterBy.getOrElse(Seq.empty)),
      Auto -> auto
    )
    // `isFull` is not relevant for non-clustering tables, so skip it.
    .++(clusterBy.filter(_.nonEmpty).map(_ => IsFull -> isFull))

    override val operationMetrics: Set[String] = DeltaOperationMetrics.OPTIMIZE

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object OptimizeCheckpointKeys extends OperationParameterKeys("OPTIMIZE CHECKPOINT") {
    val Incremental = safe("incremental")
    val TriggerName = safe("triggerName")
  }

  /**
   * Recorded for manifest commits made just for AMT maintenance.
   */
  case class OptimizeCheckpoint(incremental: Boolean, triggerName: String)
    extends Operation("OPTIMIZE CHECKPOINT") {
    override val parameters: Map[String, Any] =
      Map(OptimizeCheckpointKeys.Incremental -> incremental,
        OptimizeCheckpointKeys.TriggerName -> triggerName)

    // This operation only rewrites the manifest tree; it commits no new AddFile actions.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  /** Recorded when cloning a Delta table into a new location. */
  val OP_CLONE = "CLONE"
  object CloneKeys extends OperationParameterKeys(OP_CLONE) {
    val Source = redacted("source")
    val SourceVersion = safe("sourceVersion")
  }

  case class Clone(
      source: String,
      sourceVersion: Long
  ) extends Operation(OP_CLONE) {
    import CloneKeys._
    override val parameters: Map[String, Any] = Map(
      Source -> source,
      SourceVersion -> sourceVersion
    )
    override def changesData: Boolean = true
    override val operationMetrics: Set[String] = DeltaOperationMetrics.CLONE

    // Clone operation commits AddFiles with files, DVs and stats copied over from the source table.
    // It can happen that tight bound stats were recomputed before by ComputeStats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(true)

    override def canChangePartitionColumns: Boolean = true
  }

  object VacuumStartKeys extends OperationParameterKeys(VacuumStart.OPERATION_NAME) {
    val RetentionCheckEnabled = safe("retentionCheckEnabled")
    val SpecifiedRetentionMillis = safe("specifiedRetentionMillis")
    val DefaultRetentionMillis = safe("defaultRetentionMillis")
  }

  /**
   * @param retentionCheckEnabled - whether retention check was enabled for this run of vacuum.
   * @param specifiedRetentionMillis - specified retention interval
   * @param defaultRetentionMillis - default retention period for the table
   */
  case class VacuumStart(
      retentionCheckEnabled: Boolean,
      specifiedRetentionMillis: Option[Long],
      defaultRetentionMillis: Long) extends Operation(VacuumStart.OPERATION_NAME) {
    import VacuumStartKeys._
    override val parameters: Map[String, Any] = Map(
      RetentionCheckEnabled -> retentionCheckEnabled,
      DefaultRetentionMillis -> defaultRetentionMillis
    ) ++ specifiedRetentionMillis.map(SpecifiedRetentionMillis -> _)

    override val operationMetrics: Set[String] = DeltaOperationMetrics.VACUUM_START

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object VacuumStart {
    val OPERATION_NAME = "VACUUM START"
  }

  object VacuumEndKeys extends OperationParameterKeys(VacuumEnd.OPERATION_NAME) {
    val Status = safe("status")
  }

  /**
   * @param status - whether the vacuum operation was successful; either "COMPLETED" or "FAILED"
   */
  case class VacuumEnd(status: String) extends Operation(VacuumEnd.OPERATION_NAME) {
    override val parameters: Map[String, Any] = Map(
      VacuumEndKeys.Status -> status
    )

    override val operationMetrics: Set[String] = DeltaOperationMetrics.VACUUM_END

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object VacuumEnd {
    val OPERATION_NAME = "VACUUM END"
  }

  object ReorgKeys extends OperationParameterKeys(REORG_OPERATION_NAME) {
    val Predicate = reuse(SharedKeys.Predicate)
    val ApplyPurge = safe("applyPurge")
  }

  /** Recorded when running REORG on the table. */
  case class Reorg(
      predicate: Seq[Expression],
      applyPurge: Boolean = true) extends OptimizeOrReorg(REORG_OPERATION_NAME, predicate) {
    import ReorgKeys._
    override val parameters: Map[String, Any] = super.parameters ++ Map(
      ApplyPurge -> applyPurge
    )

    override val operationMetrics: Set[String] = DeltaOperationMetrics.OPTIMIZE

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object ClusterByKeys extends OperationParameterKeys("CLUSTER BY") {
    val OldClusteringColumns = safe("oldClusteringColumns")
    val NewClusteringColumns = safe("newClusteringColumns")
  }

  /** Recorded when clustering columns are changed on clustered tables. */
  case class ClusterBy(
      oldClusteringColumns: String,
      newClusteringColumns: String) extends Operation("CLUSTER BY") {
    import ClusterByKeys._
    override val parameters: Map[String, Any] = Map(
      OldClusteringColumns -> oldClusteringColumns,
      NewClusteringColumns -> newClusteringColumns)

    // This operation shouldn't be introducing AddFile actions at all. This check should be trivial.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object RowTrackingBackfillKeys
      extends OperationParameterKeys(ROW_TRACKING_BACKFILL_OPERATION_NAME) {
    val BatchId = reuse(SharedKeys.BatchId)
  }

  /** Recorded when we backfill a Delta table's existing AddFiles with row tracking data. */
  case class RowTrackingBackfill(
      batchId: Int = 0) extends Operation(ROW_TRACKING_BACKFILL_OPERATION_NAME) {
    override val parameters: Map[String, Any] = Map(
      RowTrackingBackfillKeys.BatchId -> JsonUtils.toJson(batchId)
    )

    // RowTrackingBackfill operation commits AddFiles with files, DVs and stats copied over.
    // It can happen that tight bound stats were recomputed before by ComputeStats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    // RowTrackingBackfill only updates tags of existing files.
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(true)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  object RowTrackingUnBackfillKeys
      extends OperationParameterKeys(ROW_TRACKING_UNBACKFILL_OPERATION_NAME) {
    val BatchId = reuse(SharedKeys.BatchId)
  }

  /**
   * Recorded when we unbackfill a Delta table's existing row tracking data from AddFiles.
   * This operation is used when dropping the row tracking feature.
   */
  case class RowTrackingUnBackfill(
      batchId: Int = 0) extends Operation(ROW_TRACKING_UNBACKFILL_OPERATION_NAME) {
    override val parameters: Map[String, Any] = Map(
      RowTrackingUnBackfillKeys.BatchId -> JsonUtils.toJson(batchId)
    )

    // RowTrackingUnBackfill operation commits AddFiles with files, DVs and stats copied over.
    // It can happen that tight bound stats were recomputed before by ComputeStats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = false

    // RowTrackingUnBackfill only updates metadata of existing files.
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(true)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  private def structFieldToMap(colPath: Seq[String], field: StructField): Map[String, Any] = {
    Map(
      "name" -> UnresolvedAttribute(colPath :+ field.name).name,
      "type" -> field.dataType.typeName,
      "nullable" -> field.nullable,
      "metadata" -> JsonUtils.mapper.readValue[Map[String, Any]](field.metadata.json)
    )
  }

  object DomainMetadataCleanupKeys extends OperationParameterKeys("DOMAIN METADATA CLEANUP") {
    val DomainMetadataRemovedCount = safe("domainMetadataRemovedCount")
  }

  /**
   * Recorded when cleaning up domain metadata. This process takes place when dropping
   * the domainMetadata feature.
   */
  case class DomainMetadataCleanup(domainMetadataRemovedCount: Int)
      extends Operation("DOMAIN METADATA CLEANUP") {
    override val parameters: Map[String, Any] = Map(
      DomainMetadataCleanupKeys.DomainMetadataRemovedCount -> domainMetadataRemovedCount)

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    // Only removes domain metadata.
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }

  /**
   * Qualified column type with position. We define a copy of the type here to avoid depending on
   * the parser output classes in our logging.
   */
  case class QualifiedColTypeWithPositionForLog(
     columnPath: Seq[String],
     column: StructField,
     colPosition: Option[String])

  /** Dummy operation only for testing with arbitrary operation names */
  case class TestOperation(
    operationName: String = "TEST",
    override val isInPlaceFileMetadataUpdate: Option[Boolean] = None
  ) extends Operation(operationName) {
    override val parameters: Map[String, Any] = Map.empty
    override def expectedFileDataChange: Option[Boolean] = None

    // Perform the check for testing.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override def canChangePartitionColumns: Boolean = false
  }

  /**
   * Helper method to convert a sequence of command predicates in the form of an
   * [[Expression]]s to a sequence of Strings so be stored in the commit info.
   */
  def predicatesToString(predicates: Seq[Expression]): Seq[String] = {
    val maxToStringFields = SQLConf.get.maxToStringFields
    predicates.map(_.simpleString(maxToStringFields))
  }

  /** Recorded when the table properties are set. */
  private val OP_UPGRADE_UNIFORM_BY_REORG = "REORG TABLE UPGRADE UNIFORM"

  object UpgradeUniformPropertiesKeys extends OperationParameterKeys(OP_UPGRADE_UNIFORM_BY_REORG) {
    val Properties = reuse(SharedKeys.Properties)
  }

  /**
   * recorded when upgrading a table set uniform properties by REORG TABLE ... UPGRADE UNIFORM
   */
  case class UpgradeUniformProperties(properties: Map[String, String]) extends Operation(
      OP_UPGRADE_UNIFORM_BY_REORG) {
    override val parameters: Map[String, Any] =
      Map(UpgradeUniformPropertiesKeys.Properties -> JsonUtils.toJson(properties))

    // This operation shouldn't be introducing AddFile actions with DVs and tight bounds stats.
    override def checkAddFileWithDeletionVectorStatsAreNotTightBounds: Boolean = true

    override val isInPlaceFileMetadataUpdate: Option[Boolean] = Some(false)

    override def expectedFileDataChange: Option[Boolean] = Some(false)

    override def canChangePartitionColumns: Boolean = false
  }
}

private[delta] object DeltaOperationMetrics {
  val WRITE = Set(
    "numFiles", // number of files written
    "numOutputBytes", // size in bytes of the written contents
    "numOutputRows" // number of rows written
  )

  val OVERWRITE_REMOVES = Set(
    "numRemovedFiles",
    "numRemovedBytes"
  )

  val REMOVE_COLUMN_MAPPING: Set[String] = Set(
    "numRewrittenFiles",
    "numOutputBytes",
    "numRemovedBytes",
    "numCopiedRows",
    "numDeletionVectorsRemoved"
  )

  val STREAMING_UPDATE = Set(
    "numAddedFiles", // number of files added
    "numRemovedFiles", // number of files removed
    "numOutputRows", // number of rows written
    "numOutputBytes" // number of output writes
  )

  val DELETE = Set(
    "numAddedFiles", // number of files added
    "numRemovedFiles", // number of files removed
    "numDeletionVectorsAdded", // number of deletion vectors added
    "numDeletionVectorsRemoved", // number of deletion vectors removed
    "numDeletionVectorsUpdated", // number of deletion vectors updated
    "numAddedChangeFiles", // number of CDC files
    "numDeletedRows", // number of rows removed
    "numCopiedRows", // number of rows copied in the process of deleting files
    "executionTimeMs", // time taken to execute the entire operation
    "scanTimeMs", // time taken to scan the files for matches
    "rewriteTimeMs", // time taken to rewrite the matched files
    "numRemovedBytes", // number of bytes removed
    "numAddedBytes" // number of bytes added
  )

  val WRITE_REPLACE_WHERE = Set(
    "numFiles", // number of files written
    "numOutputBytes", // size in bytes of the written
    "numOutputRows", // number of rows written
    "numRemovedFiles", // number of files removed
    "numAddedChangeFiles", // number of CDC files
    "numDeletedRows", // number of rows removed
    "numCopiedRows", // number of rows copied in the process of deleting files
    "numRemovedBytes" // number of bytes removed
  )

  val WRITE_REPLACE_WHERE_PARTITIONS = Set(
    "numFiles", // number of files written
    "numOutputBytes", // size in bytes of the written contents
    "numOutputRows", // number of rows written
    "numAddedChangeFiles", // number of CDC files
    "numRemovedFiles", // number of files removed
    // Records below only exist when DELTA_DML_METRICS_FROM_METADATA is enabled
    "numCopiedRows", // number of rows copied
    "numDeletedRows", // number of rows deleted
    "numRemovedBytes" // number of bytes removed
  )

  /**
   * Deleting the entire table or partition will record row level metrics when
   * DELTA_DML_METRICS_FROM_METADATA is enabled
   * * DELETE_PARTITIONS is used only in test to verify specific delete cases.
   */
  val DELETE_PARTITIONS = Set(
    "numRemovedFiles", // number of files removed
    "numAddedChangeFiles", // number of CDC files generated - generally 0 in this case
    "numDeletionVectorsAdded", // number of deletion vectors added
    "numDeletionVectorsRemoved", // number of deletion vectors removed
    "numDeletionVectorsUpdated", // number of deletion vectors updated
    "executionTimeMs", // time taken to execute the entire operation
    "scanTimeMs", // time taken to scan the files for matches
    "rewriteTimeMs", // time taken to rewrite the matched files
    // Records below only exist when DELTA_DML_METRICS_FROM_METADATA is enabled
    "numCopiedRows", // number of rows copied
    "numDeletedRows", // number of rows deleted
    "numAddedFiles", // number of files added
    "numRemovedBytes", // number of bytes removed
    "numAddedBytes" // number of bytes added
  )


  trait MetricsTransformer {
    /**
     * Produce the output metric `metricName`, given all available metrics.
     *
     * If one or more input metrics are missing, the output metrics may be skipped by
     * returning `None`.
     */
    def transform(
        metricName: String,
        allMetrics: Map[String, SQLMetric]): Option[(String, Long)]

    def transformToString(
        metricName: String,
        allMetrics: Map[String, SQLMetric]): Option[(String, String)] = {
      this.transform(metricName, allMetrics).map { case (name, metric) =>
        name -> metric.toString
      }
    }
  }

  /** Pass metric on unaltered. */
  final object PassMetric extends MetricsTransformer {
    override def transform(
        metricName: String,
        allMetrics: Map[String, SQLMetric]): Option[(String, Long)] =
      allMetrics.get(metricName).map(metric => metricName -> metric.value)
  }

  /**
   * Produce a new metric by summing up the values of `inputMetrics`.
   *
   * Treats missing metrics at 0.
   */
  final case class SumMetrics(inputMetrics: String*)
    extends MetricsTransformer {

    override def transform(
        metricName: String,
        allMetrics: Map[String, SQLMetric]): Option[(String, Long)] = {
      var atLeastOneMetricExists = false
      val total = inputMetrics.map { name =>
        val metricValueOpt = allMetrics.get(name)
        atLeastOneMetricExists |= metricValueOpt.isDefined
        metricValueOpt.map(_.value).getOrElse(0L)
      }.sum
      if (atLeastOneMetricExists) {
        Some(metricName -> total)
      } else {
        None
      }
    }
  }

  val DELETION_VECTORS: Map[String, MetricsTransformer] = Map(
    // Adding "numDeletionVectorsUpdated" here makes the values line up with how
    // "numFilesAdded"/"numFilesRemoved" behave.
    "numDeletionVectorsAdded" -> SumMetrics("numDeletionVectorsAdded", "numDeletionVectorsUpdated"),
    "numDeletionVectorsRemoved" ->
      SumMetrics("numDeletionVectorsRemoved", "numDeletionVectorsUpdated")
  )

  // The same as [[DELETION_VECTORS]] but with the "Target" prefix that is used by MERGE.
  val MERGE_DELETION_VECTORS = Map(
    // Adding "numDeletionVectorsUpdated" here makes the values line up with how
    // "numFilesAdded"/"numFilesRemoved" behave.
    "numTargetDeletionVectorsAdded" ->
      SumMetrics("numTargetDeletionVectorsAdded", "numTargetDeletionVectorsUpdated"),
    "numTargetDeletionVectorsRemoved" ->
      SumMetrics("numTargetDeletionVectorsRemoved", "numTargetDeletionVectorsUpdated")
  )

  val TRUNCATE = Set(
    "numRemovedFiles", // number of files removed
    "executionTimeMs" // time taken to execute the entire operation
  )

  val CONVERT = Set(
    "numConvertedFiles" // number of parquet files that have been converted.
  )

  val MERGE = Set(
    "numSourceRows", // number of rows in the source dataframe
    "numTargetRowsInserted", // number of rows inserted into the target table.
    "numTargetRowsUpdated", // number of rows updated in the target table.
    "numTargetRowsMatchedUpdated", // number of rows updated by a matched clause.
    // number of rows updated by a not matched by source clause.
    "numTargetRowsNotMatchedBySourceUpdated",
    "numTargetRowsDeleted", // number of rows deleted in the target table.
    "numTargetRowsMatchedDeleted", // number of rows deleted by a matched clause.
    // number of rows deleted by a not matched by source clause.
    "numTargetRowsNotMatchedBySourceDeleted",
    "numTargetRowsCopied", // number of target rows copied
    "numTargetBytesAdded", // number of target bytes added
    "numTargetBytesRemoved", // number of target bytes removed
    "numOutputRows", // total number of rows written out
    "numTargetFilesAdded", // num files added to the sink(target)
    "numTargetFilesRemoved", // number of files removed from the sink(target)
    "numTargetChangeFilesAdded", // number of CDC files
    "executionTimeMs",  // time taken to execute the entire operation
    "materializeSourceTimeMs", // time taken to materialize source (or determine it's not needed)
    "scanTimeMs", // time taken to scan the files for matches
    "rewriteTimeMs", // time taken to rewrite the matched files
    "numTargetDeletionVectorsAdded", // number of deletion vectors added
    "numTargetDeletionVectorsRemoved", // number of deletion vectors removed
    "numTargetDeletionVectorsUpdated" // number of deletion vectors updated
  )

  val UPDATE = Set(
    "numAddedFiles", // number of files added
    "numRemovedFiles", // number of files removed
    "numAddedChangeFiles", // number of CDC files
    "numDeletionVectorsAdded", // number of deletion vectors added
    "numDeletionVectorsRemoved", // number of deletion vectors removed
    "numDeletionVectorsUpdated", // number of deletion vectors updated
    "numUpdatedRows", // number of rows updated
    "numCopiedRows", // number of rows just copied over in the process of updating files.
    "executionTimeMs",  // time taken to execute the entire operation
    "scanTimeMs", // time taken to scan the files for matches
    "rewriteTimeMs", // time taken to rewrite the matched files
    "numRemovedBytes", // number of bytes removed
    "numAddedBytes" // number of bytes added
  )

  val OPTIMIZE = Set(
    "numAddedFiles", // number of data files added
    "numRemovedFiles", // number of data files removed
    "numAddedBytes", // number of data bytes added by optimize
    "numRemovedBytes", // number of data bytes removed by optimize
    "minFileSize", // the size of the smallest file
    "p25FileSize", // the size of the 25th percentile file
    "p50FileSize", // the median file size
    "p75FileSize", // the 75th percentile of the file sizes
    "maxFileSize", // the size of the largest file
    "numDeletionVectorsRemoved" // number of deletion vectors removed by optimize
  )

  val RESTORE = Set(
    "tableSizeAfterRestore", // table size in bytes after restore
    "numOfFilesAfterRestore", // number of files in the table after restore
    "numRemovedFiles", // number of files removed by the restore operation
    "numRestoredFiles", // number of files that were added as a result of the restore
    "removedFilesSize", // size in bytes of files removed by the restore
    "restoredFilesSize" // size in bytes of files added by the restore
  )

  val CLONE = Set(
    "sourceTableSize", // size in bytes of source table at version
    "sourceNumOfFiles", // number of files in source table at version
    "numRemovedFiles", // number of files removed from target table if delta table was replaced
    "numCopiedFiles", // number of files that were cloned - 0 for shallow tables
    "removedFilesSize", // size in bytes of files removed from an existing Delta table if one exists
    "copiedFilesSize" // size of files copied - 0 for shallow tables
  )

  val VACUUM_START = Set(
    "numFilesToDelete", // number of files that will be deleted by vacuum
    "sizeOfDataToDelete" // total size in bytes of files that will be deleted by vacuum
  )

  val VACUUM_END = Set(
    "numDeletedFiles", // number of files deleted by vacuum
    "numVacuumedDirectories" // number of directories vacuumed
  )

}
