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

import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.planning.ScanOperation
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, Project}
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.trees.TreePattern.PLAN_EXPRESSION
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy}
import org.apache.spark.sql.execution.datasources.{FileFormat, HadoopFsRelation, LogicalRelation, LogicalRelationWithTable}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.types.StructType

/**
 * This rule adds a Project on top of Delta tables that support the Row tracking table feature to
 * provide a default generated Row ID and row commit version for rows that don't have them
 * materialized in the data file.
 */
object GenerateRowIDs extends Rule[LogicalPlan] {

  /**
   * Matcher for a scan on a Delta table that has Row tracking enabled.
   */
  private object DeltaScanWithRowTrackingEnabled {
    def unapply(plan: LogicalPlan): Option[(LogicalRelation, DeltaParquetFileFormat)] = plan match {
      case scan @ LogicalRelationWithTable(relation: HadoopFsRelation, _) =>
        relation.fileFormat match {
          case format: DeltaParquetFileFormat
            if RowTracking.isEnabled(format.protocol, format.metadata) => Some((scan, format))
          case _ => None
        }
      case _ => None
    }
  }

  /**
   * Checks whether the scan outputs `_metadata.row_id` or `_metadata.row_commit_version`.
   * Allows skipping scans that do not reference row tracking metadata fields.
   */
  private def usesRowTrackingFields(scan: LogicalRelation): Boolean = {
    scan.output.exists {
      case MetadataAttributeWithLogicalName(a, FileFormat.METADATA_NAME) =>
        a.dataType.asInstanceOf[StructType].fieldNames.exists {
          case RowId.ROW_ID | RowCommitVersion.METADATA_STRUCT_FIELD_NAME => true
          case _ => false
        }
      case _ => false
    }
  }

  /**
   * Returns true if `scan` is a resolved row-tracking-enabled Delta scan that references row
   * tracking metadata fields and has not yet been wrapped by [[GenerateRowIDs]].
   */
  private[delta] def shouldRewriteScan(scan: LogicalRelation): Boolean = scan match {
    case DeltaScanWithRowTrackingEnabled(_, fileFormat) =>
      shouldRewriteScan(scan, fileFormat)
    case _ => false
  }

  private def shouldRewriteScan(
      scan: LogicalRelation,
      fileFormat: DeltaParquetFileFormat): Boolean = {
    scan.resolved &&
      usesRowTrackingFields(scan) &&
      !fileFormat.isGenerateRowIDsApplied
  }

  override def apply(plan: LogicalPlan): LogicalPlan = plan.transformUp {
    case DeltaScanWithRowTrackingEnabled(
            scan @ LogicalRelationWithTable(baseRelation: HadoopFsRelation, _), fileFormat)
        if shouldRewriteScan(scan, fileFormat) =>
      // While Row IDs and commit versions are non-nullable, we'll use the Row ID & commit
      // version attributes to read the materialized values from now on, which can be null. We make
      // the materialized Row ID & commit version attributes nullable in the scan here, and mark
      // the file format explicitly so this rule is not re-applied to an already-wrapped scan even
      // when `nullableRowTrackingGeneratedFields` was already set before optimization.
      val newFileFormat = fileFormat.copy(
        nullableRowTrackingGeneratedFields = true,
        isGenerateRowIDsApplied = true)
      val newBaseRelation = baseRelation.copy(fileFormat = newFileFormat)(baseRelation.sparkSession)

      // Update the scan's `_metadata` output with any required fields that may have been pruned
      // earlier in optimization, and wrap the scan with a Project generating default values.
      // Give the scan `_metadata` a fresh ExprId and preserve `originalMetadata.exprId` on the
      // Project alias so the rewritten subtree keeps identical output attributes (required by
      // Spark's Optimizer / OptimizeSubqueries after PullupCorrelatedPredicates).
      val (scanOutput, projectList) = scan.output.map {
        case MetadataAttributeWithLogicalName(originalMetadata, FileFormat.METADATA_NAME) =>
          val newScanMetadata =
            metadataWithRequiredRowTrackingColumns(originalMetadata, newFileFormat).newInstance()
          val projectedMetadata =
            metadataWithRowTrackingColumnsProjection(originalMetadata, newScanMetadata)
          (newScanMetadata, projectedMetadata)
        case other => (other, other)
      }.unzip

      val newScan = scan.copy(relation = newBaseRelation, output = scanOutput)
      newScan.copyTagsFrom(scan)
      Project(projectList = projectList, child = newScan)
    case o =>
      o.transformExpressionsWithPruning(_.containsPattern(PLAN_EXPRESSION)) {
        // Recurse into subquery plans. Because rewriting a scan preserves its output ExprId,
        // parent references and pulled-up subquery join conditions remain valid without remapping.
        // Get around type erasure by explicitly checking the plan type and removing warning.
        case planExpression: PlanExpression[LogicalPlan @unchecked]
          if planExpression.plan.isInstanceOf[LogicalPlan] =>
            planExpression.withNewPlan(apply(planExpression.plan))
      }
  }

  /**
   * Builds the scan `_metadata` attribute including any hidden row tracking fields required by
   * the default-value expressions even if unused-field pruning already removed them:
   * - `_metadata.row_id` requires `_metadata.base_row_id` and `_metadata.row_index`.
   * - `_metadata.row_commit_version` requires `_metadata.default_row_commit_version`.
   */
  private def metadataWithRequiredRowTrackingColumns(
      originalMetadata: AttributeReference,
      fileFormat: DeltaParquetFileFormat): AttributeReference = {
    def originalMetadataContains(fieldName: String): Boolean =
      originalMetadata.dataType.asInstanceOf[StructType].exists(_.name == fieldName)

    val newMetadataType = fileFormat.createFileMetadataCol().dataType.asInstanceOf[StructType]
    val requiredNames = newMetadataType.fieldNames.filter {
      case RowId.BASE_ROW_ID if originalMetadataContains(RowId.ROW_ID) => true
      case ParquetFileFormat.ROW_INDEX if originalMetadataContains(RowId.ROW_ID) => true
      case DefaultRowCommitVersion.METADATA_STRUCT_FIELD_NAME
          if originalMetadataContains(RowCommitVersion.METADATA_STRUCT_FIELD_NAME) => true
      case other => originalMetadataContains(other)
    }
    val metadataFields = newMetadataType.filter(f => requiredNames.contains(f.name))
    originalMetadata.withDataType(StructType(metadataFields))
  }

  /**
   * Expression that reads the Row IDs from the materialized Row ID column if the value is
   * present and returns the default generated Row ID using the file's base Row ID and current row
   * index if not:
   *    coalesce(_metadata.row_id, _metadata.base_row_id + _metadata.row_index).
   */
  private def rowIdExpr(metadata: AttributeReference): Expression = {
    Coalesce(Seq(
      getField(metadata, RowId.ROW_ID),
      Add(
        getField(metadata, RowId.BASE_ROW_ID),
        getField(metadata, ParquetFileFormat.ROW_INDEX))))
  }

  /**
   * Expression that reads the Row commit versions from the materialized Row commit version column
   * if the value is present and returns the default Row commit version from the file if not:
   *    coalesce(_metadata.row_commit_Version, _metadata.default_row_commit_version).
   */
  private def rowCommitVersionExpr(metadata: AttributeReference): Expression = {
    Coalesce(Seq(
      getField(metadata, RowCommitVersion.METADATA_STRUCT_FIELD_NAME),
      getField(metadata, DefaultRowCommitVersion.METADATA_STRUCT_FIELD_NAME)))
  }

  /**
   * Extract a field from the metadata column.
   */
  private def getField(metadata: AttributeReference, name: String): GetStructField = {
    ExtractValue(metadata, Literal(name), conf.resolver) match {
      case field: GetStructField => field
      case _ =>
        throw new IllegalStateException(s"The metadata column '${metadata.name}' is not a struct.")
    }
  }

  /**
   * Create a new metadata struct where the Row ID and row commit version values are populated using
   * the materialized values if present, or the default Row ID / row commit version values if not.
   */
  private def metadataWithRowTrackingColumnsProjection(
      originalMetadata: AttributeReference,
      scanMetadata: AttributeReference): NamedExpression = {
    val metadataFields = originalMetadata.dataType.asInstanceOf[StructType].map {
      case field if field.name == RowId.ROW_ID =>
        field -> rowIdExpr(scanMetadata)
      case field if field.name == RowCommitVersion.METADATA_STRUCT_FIELD_NAME =>
        field -> rowCommitVersionExpr(scanMetadata)
      case field =>
        field -> getField(scanMetadata, field.name)
    }.flatMap { case (oldField, newExpr) =>
      // Propagate the type metadata from the old fields to the new fields.
      val newField = Alias(newExpr, oldField.name)(explicitMetadata = Some(oldField.metadata))
      Seq(Literal(oldField.name), newField)
    }
    Alias(CreateNamedStruct(metadataFields), originalMetadata.name)(
      exprId = originalMetadata.exprId,
      qualifier = originalMetadata.qualifier,
      explicitMetadata = Some(originalMetadata.metadata))
  }
}

/**
 * Planner strategy fallback for [[GenerateRowIDs]].
 *
 * Spark's `spark.sql.optimizer.excludedRules` filters every batch in `Optimizer.defaultBatches`,
 * including rules registered via `SparkSessionExtensions.injectOptimizerRule`, and
 * `Optimizer.nonExcludableRules` is not extensible from `SparkSessionExtensions`. Because
 * [[GenerateRowIDs]] is required for correctness on row-tracked tables (for example, `OPTIMIZE`
 * materializing default row IDs), this strategy ensures that unwrapped scans referencing row
 * tracking fields still have [[GenerateRowIDs]] applied before [[PreprocessTableWithDVsStrategy]]
 * and [[org.apache.spark.sql.execution.datasources.FileSourceStrategy]] plan them. As with
 * [[PreprocessTableWithDVsStrategy]], planner strategies registered ahead of Delta's (such as
 * `experimental.extraStrategies` or earlier extensions) run first.
 *
 * When [[GenerateRowIDs]] already ran during optimization, `isGenerateRowIDsApplied` is `true`
 * and this strategy returns `Nil` without modifying the plan.
 */
object GenerateRowIDsStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case ScanOperation(_, _, _, scan @ LogicalRelationWithTable(_: HadoopFsRelation, _))
        if GenerateRowIDs.shouldRewriteScan(scan) =>
      planLater(GenerateRowIDs(plan)) :: Nil
    case _ => Nil
  }
}
