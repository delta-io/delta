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

import java.util.Locale

import scala.collection.mutable

import org.apache.spark.sql.delta.schema.SchemaMergingUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.sources.DeltaSQLConf.AllowAutomaticWideningMode

import org.apache.spark.sql.AnalysisException
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{AtomicType, StructField, StructType}

/**
 * Implements logic to resolve conditions and actions in MERGE clauses and handles schema evolution.
 */
object ResolveDeltaMergeInto {
  type ResolveExpressionsFn = (Seq[Expression], Seq[LogicalPlan]) => Seq[Expression]

  def throwIfNotResolved(
      expr: Expression,
      plans: Seq[LogicalPlan],
      mergeClauseTypeStr: String): Unit = {
    for (a <- expr.flatMap(_.references).filterNot(_.resolved)) {
      // Note: This will throw error only on unresolved attribute issues,
      // not other resolution errors like mismatched data types.
      val cols = plans.flatMap(_.output).map(_.sql).mkString(", ")
      throw new DeltaAnalysisException(
        errorClass = "DELTA_MERGE_UNRESOLVED_EXPRESSION",
        messageParameters = Array(a.sql, mergeClauseTypeStr, cols),
        origin = Some(a.origin))
    }
  }

  /**
   * Resolves expressions against given plans or fail using given message. It makes a best-effort
   * attempt to throw specific error messages on which part of the query has a problem.
   */
  def resolveOrFail(
      resolveExprsFn: ResolveExpressionsFn,
      exprs: Seq[Expression],
      plansToResolveExprs: Seq[LogicalPlan],
      mergeClauseTypeStr: String): Seq[Expression] = {
    val resolvedExprs = resolveExprsFn(exprs, plansToResolveExprs)
    resolvedExprs.foreach(throwIfNotResolved(_, plansToResolveExprs, mergeClauseTypeStr))
    resolvedExprs
  }

  /**
   * Convenience wrapper around `resolveOrFail()` when resolving a single expression.
   */
  def resolveSingleExprOrFail(
      resolveExprsFn: ResolveExpressionsFn,
      expr: Expression,
      plansToResolveExpr: Seq[LogicalPlan],
      mergeClauseTypeStr: String): Expression = {
    resolveOrFail(resolveExprsFn, Seq(expr), plansToResolveExpr, mergeClauseTypeStr).head
  }

  /**
   * Computes the target schema after applying schema evolution.
   *
   * When schema evolution is enabled, this method adds new columns or nested fields from the source
   * that are assigned to in merge actions. It filters the source schema to retain only referenced
   * fields, then merges this with the target schema.
   *
   * @param canEvolveSchema whether schema evolution is enabled
   * @param resolvedMatchedClauses resolved MATCHED clauses
   * @param resolvedNotMatchedClauses resolved NOT MATCHED clauses
   * @param target the target table plan
   * @param source the source data plan
   * @param conf SQL configuration
   * @return the evolved target schema (or original target schema if evolution is disabled)
   */
  private def computePostEvolutionTargetSchema(
      canEvolveSchema: Boolean,
      resolvedMatchedClauses: Seq[DeltaMergeIntoClause],
      resolvedNotMatchedClauses: Seq[DeltaMergeIntoClause],
      target: LogicalPlan,
      source: LogicalPlan,
      conf: SQLConf): StructType = {
    if (canEvolveSchema) {
      // When schema evolution is enabled, add to the target table new columns or nested fields that
      // are assigned to in merge actions and not already part of the target schema. This is done by
      // collecting all assignments from merge actions and using them to filter out the source
      // schema before merging it with the target schema. We don't consider NOT MATCHED BY SOURCE
      // clauses since these can't by definition reference source columns and thus can't introduce
      // new columns in the target schema.
      val actions = (resolvedMatchedClauses ++ resolvedNotMatchedClauses).flatMap(_.actions)
      val assignments = actions.collect { case a: DeltaMergeAction => a.targetColNameParts }
      val containsStarAction = actions.exists {
        case _: UnresolvedStar => true
        case _ => false
      }


      // Filter the source schema to retain only fields that are referenced by at least one merge
      // clause, then merge this schema with the target to give the final schema.
      def filterSchema(sourceSchema: StructType, basePath: Seq[String]): StructType =
        StructType(sourceSchema.flatMap { field =>
          val fieldPath = basePath :+ field.name

          // Helper method to check if a given field path is a prefix of another path. Delegates
          // equality to conf.resolver to correctly handle case sensitivity.
          def isPrefix(prefix: Seq[String], path: Seq[String]): Boolean =
            prefix.length <= path.length && prefix.zip(path).forall {
              case (prefixNamePart, pathNamePart) => conf.resolver(prefixNamePart, pathNamePart)
            }

          // Helper method to check if a given field path is equal to another path.
          def isEqual(path1: Seq[String], path2: Seq[String]): Boolean =
            path1.length == path2.length && isPrefix(path1, path2)


          field.dataType match {
            // Specifically assigned to in one clause: always keep, including all nested attributes
            case _ if assignments.exists(isEqual(_, fieldPath)) => Some(field)
            // If this is a struct and one of the children is being assigned to in a merge clause,
            // keep it and continue filtering children.
            case struct: StructType if assignments.exists(isPrefix(fieldPath, _)) =>
              Some(field.copy(dataType = filterSchema(struct, fieldPath)))
            // The field isn't assigned to directly or indirectly (i.e. its children) in any non-*
            // clause. Check if it should be kept with any * action.
            case struct: StructType if containsStarAction =>
              Some(field.copy(dataType = filterSchema(struct, fieldPath)))
            case _ if containsStarAction => Some(field)
            // The field and its children are not assigned to in any * or non-* action, drop it.
            case _ => None
          }
        })

      val migrationSchema = filterSchema(source.schema, Seq.empty)

      val typeWideningMode =
        target.collectFirst {
          case DeltaTable(index) if TypeWidening.isEnabled(index.protocol, index.metadata) =>
            TypeWideningMode.TypeEvolution(
              uniformIcebergCompatibleOnly = UniversalFormat.icebergEnabled(index.metadata),
              allowAutomaticWidening = AllowAutomaticWideningMode.fromConf(conf))
        }.getOrElse(TypeWideningMode.NoTypeWidening)

      // New fields are stored as nullable, so make them nullable here too. Otherwise a null value
      // can't be cast to a new field that is NOT NULL in the source. Existing target fields keep
      // their own nullability, since schema merging keeps it for them.
      val nullableMigrationSchema =
        if (newFieldsNullable(conf)) migrationSchema.asNullable else migrationSchema
      // The implicit conversions flag allows any type to be merged from source to target if Spark
      // SQL considers the source type implicitly castable to the target. Normally, mergeSchemas
      // enforces Parquet-level write compatibility, which would mean an INT source can't be merged
      // into a LONG target.
      SchemaMergingUtils.mergeSchemas(
        target.schema,
        nullableMigrationSchema,
        allowImplicitConversions = true,
        typeWideningMode = typeWideningMode
      )
    } else {
      target.schema
    }
  }

  /**
   * Resolves a merge clause by resolving its actions and condition.
   *
   * Actions are split into two groups:
   * (1) DeltaMergeActions (like `UPDATE SET x = a, y = b`): resolved with DeltaMergeActionResolver
   * (2) Star expressions (like `UPDATE SET *` or `INSERT *`): resolved with resolveStar(Except)
   *
   * @param clause the merge clause to resolve (MATCHED UPDATE, NOT MATCHED INSERT, etc.)
   * @param plansToResolveAction the logical plans to use for resolving action expressions
   * @param target the target table plan
   * @param source the source data plan
   * @param canEvolveSchema whether schema evolution is enabled
   * @param mergeActionResolver resolver for DeltaMergeAction expressions
   * @param resolveExprsFn function to resolve expressions
   * @param conf SQL configuration
   * @return the resolved clause
   */
  private def resolveClause[T <: DeltaMergeIntoClause](
      clause: T,
      plansToResolveAction: Seq[LogicalPlan],
      target: LogicalPlan,
      source: LogicalPlan,
      canEvolveSchema: Boolean,
      mergeActionResolver: DeltaMergeActionResolverBase,
      resolveExprsFn: ResolveExpressionsFn,
      conf: SQLConf): T = {

    val clauseType = clause.clauseType.toUpperCase(Locale.ROOT)
    val mergeClauseTypeStr = s"$clauseType clause"

    // We split the actions of a clause (expressions) into two mutually exclusive groups:
    // 1) DeltaMergeActions and 2) everything else (UnresolvedStar).
    // The DeltaMergeActions can be resolved already or unresolved at this point.
    // Unresolved DeltaMergeActions correspond to actions like `UPDATE SET x = a, y = b` or
    // `INSERT (x, y) VALUES (a, b)`.
    // By the end of this function, every action needs to be transformed into a resolved
    // DeltaMergeAction. We handle the DeltaMergeActions separately in [[DeltaMergeActionResolver]]
    // as we have different strategies to enable better analysis performance.
    val (deltaMergeActions, allOtherExpressions) = clause.actions.partition {
      case _: DeltaMergeAction => true
      case _ => false
    }
    assert(
      deltaMergeActions.isEmpty || allOtherExpressions.isEmpty,
      s"Cannot have DeltaMergeActions combined with other expressions in a $mergeClauseTypeStr")

    val shouldTryUnresolvedTargetExprOnSource = clause match {
      case _: DeltaMergeIntoMatchedUpdateClause |
           _: DeltaMergeIntoNotMatchedClause => canEvolveSchema
      case _ => false
    }
    val resolvedDeltaMergeActions: Seq[DeltaMergeAction] = mergeActionResolver.resolve(
      mergeClauseTypeStr,
      plansToResolveAction,
      shouldTryUnresolvedTargetExprOnSource,
      deltaMergeActions.map(_.asInstanceOf[DeltaMergeAction])
    )

    val resolvedOtherExpressions: Seq[DeltaMergeAction] = allOtherExpressions.flatMap { action =>
      action match {
        // For actions like `UPDATE SET *` or `INSERT *`
        case _: UnresolvedStar =>
          resolveStar(
            clause, target, source, canEvolveSchema, resolveExprsFn, mergeClauseTypeStr, conf)


        case _ =>
          action.failAnalysis("INTERNAL_ERROR",
            Map("message" -> s"Unexpected action expression '$action' in clause $clause"))
      }
    }

    val resolvedCondition = clause.condition.map { condExpr =>
      resolveSingleExprOrFail(
        resolveExprsFn,
        condExpr,
        plansToResolveAction,
        mergeClauseTypeStr = s"$clauseType condition")
    }
    clause.makeCopy(Array(resolvedCondition,
        resolvedDeltaMergeActions ++ resolvedOtherExpressions
    )).asInstanceOf[T]
  }

  /**
   * Whether MERGE schema evolution adds new columns and new nested fields as nullable, as they
   * are stored, instead of keeping the nullability of the source.
   */
  private def newFieldsNullable(conf: SQLConf): Boolean =
    conf.getConf(DeltaSQLConf.DELTA_MERGE_SCHEMA_EVOLUTION_NEW_FIELDS_NULLABLE)

  /**
   * Makes nullable an assignment key that was resolved against the source because the column is
   * not in the target yet. Schema evolution adds that column as nullable, so the key must be
   * nullable too. For example, `col = DEFAULT` must resolve to NULL instead of failing on the
   * NOT NULL of the source column. A DEFAULT value defined on the source column still applies,
   * as it is kept in the metadata.
   *
   * A key qualified with the source alias, such as `s.col`, also resolves against the source when
   * the target already has a column `col`. That column is not new, so the key is kept unchanged.
   */
  def relaxSourceResolvedKeyNullability(
      key: Expression,
      target: LogicalPlan,
      conf: SQLConf): Expression = {
    if (newFieldsNullable(conf)) {
      key match {
        case attr: AttributeReference
            if !target.output.exists(col => conf.resolver(col.name, attr.name)) =>
          attr.withNullability(true)
        case other => other
      }
    } else {
      key
    }
  }

  /**
   * Resolves UnresolvedStar (`*`) for `UPDATE SET *` or `INSERT *` actions.
   *
   * When schema evolution is disabled: expands `*` for all target columns
   *
   * When schema evolution is enabled:
   * - For INSERT clauses: expands `*` for all source columns
   * - For UPDATE clauses: expands `*` for all source leaf fields
   *
   * @param clause the merge clause being resolved (INSERT or UPDATE)
   * @param target the target table plan
   * @param source the source data plan
   * @param canEvolveSchema whether schema evolution is enabled
   * @param resolveExprsFn function to resolve expressions
   * @param mergeClauseTypeStr string description of the clause type for error messages
   * @param conf SQL configuration
   * @return sequence of resolved DeltaMergeActions
   */
  private def resolveStar(
      clause: DeltaMergeIntoClause,
      target: LogicalPlan,
      source: LogicalPlan,
      canEvolveSchema: Boolean,
      resolveExprsFn: ResolveExpressionsFn,
      mergeClauseTypeStr: String,
      conf: SQLConf): Seq[DeltaMergeAction] = {
    if (!canEvolveSchema) {
      // Expand `*` into seq of [ `columnName = sourceColumnBySameName` ] for every target
      // column name. The target columns do not need resolution. The right hand side
      // expression (i.e. sourceColumnBySameName) needs to be resolved only by the source plan.
      val unresolvedExprs = target.output.map { attr =>
        UnresolvedAttribute.quotedString(s"`${attr.name}`")
      }
      val resolvedExprs = resolveOrFail(
        resolveExprsFn = resolveExprsFn,
        exprs = unresolvedExprs,
        plansToResolveExprs = Seq(source),
        mergeClauseTypeStr = mergeClauseTypeStr)
      (resolvedExprs, target.output.map(_.name))
        .zipped
        .map { (resolvedExpr, targetColName) =>
          DeltaMergeAction(
            targetColNameParts = Seq(targetColName),
            expr = resolvedExpr,
            // Schema evolution is disabled, so the action expression should already be aligned
            // with the target schema.
            targetOnlyStructFieldBehavior = TargetOnlyStructFieldBehavior.TARGET_ALIGNED,
            targetColNameResolved = true)
        }
    } else {
      clause match {
        case _: DeltaMergeIntoNotMatchedInsertClause =>
          // Expand `*` into seq of [ `columnName = sourceColumnBySameName` ] for every source
          // column name. Target columns not present in the source will be filled in
          // with null later.
          source.output.map { attr =>
            DeltaMergeAction(
              targetColNameParts = Seq(attr.name),
              expr = attr,
              // INSERT sets target-only struct fields to null since there is no existing target
              // row to preserve values from.
              targetOnlyStructFieldBehavior = TargetOnlyStructFieldBehavior.NULLIFY,
              targetColNameResolved = true)
          }
        case _: DeltaMergeIntoMatchedUpdateClause =>
          // Expand `*` into seq of [ `columnName = sourceColumnBySameName` ] for every source
          // column name. Target columns not present in the source will be filled in with
          // no-op actions later.
          if (UpdateExpressionsSupport.isUpdateStarPreserveNullSourceStructsEnabled(conf)) {
            // Expand `*` into column-level actions to fix null expansion in UPDATE *, i.e. a null
            // source struct is expanded into a non-null struct with all fields set to null.
            source.output.map { attr =>
              DeltaMergeAction(
                targetColNameParts = Seq(attr.name),
                expr = attr,
                // Preserve the original value of target-only struct fields to be consistent with
                // the behavior without the null expansion fix. This avoids the breaking change that
                // causes data loss.
                targetOnlyStructFieldBehavior = TargetOnlyStructFieldBehavior.PRESERVE,
                targetColNameResolved = true)
            }
          } else {
            // Nested columns are unfolded to accommodate the case where a source struct has a
            // subset of the nested columns in the target. If a source struct (a, b) is writing
            // into a target (a, b, c), the final struct after filling in the no-op actions will
            // be (s.a, s.b, t.c).
            getLeafActionsForSchema(source.schema, Seq.empty, source, conf)
          }
      }
    }
  }

  /**
   * Returns the sequence of [[DeltaMergeActions]] corresponding to
   * [ `columnName = sourceColumnBySameName` ] for every column name in the schema. Nested
   * columns are unfolded to create an assignment for each leaf.
   *
   * @param currSchema: schema to generate DeltaMergeAction for every 'leaf'
   * @param qualifier: used to recurse to leaves; represents the qualifier of the current schema
   * @param source: source plan to resolve expressions against
   * @param conf: SQL configuration
   * @return seq of DeltaMergeActions corresponding to columnName = sourceColumnName updates
   */
  private def getLeafActionsForSchema(
      currSchema: StructType,
      qualifier: Seq[String],
      source: LogicalPlan,
      conf: SQLConf): Seq[DeltaMergeAction] = {
    currSchema.flatMap {
      case StructField(name, struct: StructType, _, _) =>
        getLeafActionsForSchema(struct, qualifier :+ name, source, conf)
      case StructField(name, _, _, _) =>
        val nameParts = qualifier :+ name
        val sourceExpr = source.resolve(nameParts, conf.resolver).getOrElse {
          // if we use getActions to expand target columns, this will fail on target columns not
          // present in the source
          throw DeltaErrors.cannotResolveSourceColumnException(nameParts)
        }
        Seq(
          DeltaMergeAction(
            targetColNameParts = nameParts,
            expr = sourceExpr,
            // Leaf-level operations are aligned with the target schema naturally.
            targetOnlyStructFieldBehavior = TargetOnlyStructFieldBehavior.TARGET_ALIGNED,
            targetColNameResolved = true))
    }
  }

  def resolveReferencesAndSchema(
      merge: DeltaMergeInto,
      conf: SQLConf)(resolveExprsFn: ResolveExpressionsFn): DeltaMergeInto = {
    val DeltaMergeInto(
      target,
      source,
      condition,
      matchedClauses,
      notMatchedClauses,
      notMatchedBySourceClauses,
      withSchemaEvolution,
      _) = merge

    val canEvolveSchema =
      withSchemaEvolution || conf.getConf(DeltaSQLConf.DELTA_SCHEMA_AUTO_MIGRATE)

    // A target with no columns cannot be merged into without schema evolution.
    // When schema evolution is on, the source schema is adopted instead, so the merge
    // succeeds and widens the target.
    if (conf.getConf(DeltaSQLConf.DELTA_MERGE_INTO_EMPTY_SCHEMA_TARGET_CHECK_ENABLED) &&
        !canEvolveSchema && target.resolved && target.output.isEmpty) {
      throw DeltaErrors.mergeIntoEmptySchemaTarget()
    }

    val mergeActionResolver =
      if (conf.getConf(DeltaSQLConf.DELTA_MERGE_ANALYSIS_BATCH_RESOLUTION)) {
        new BatchedDeltaMergeActionResolver(target, source, conf, resolveExprsFn)
      } else {
        new IndividualDeltaMergeActionResolver(target, source, conf, resolveExprsFn)
    }

    // We must do manual resolution as the expressions in different clauses of the MERGE have
    // visibility of the source, the target or both.
    val resolvedCond = resolveSingleExprOrFail(
      resolveExprsFn,
      expr = condition,
      plansToResolveExpr = Seq(target, source),
      mergeClauseTypeStr = "search condition")
    val resolvedMatchedClauses = matchedClauses.map {
      resolveClause(
        _, Seq(target, source), target, source, canEvolveSchema,
        mergeActionResolver, resolveExprsFn, conf)
    }
    val resolvedNotMatchedClauses = notMatchedClauses.map {
      resolveClause(
        _, Seq(source), target, source, canEvolveSchema,
        mergeActionResolver, resolveExprsFn, conf)
    }
    val resolvedNotMatchedBySourceClauses = notMatchedBySourceClauses.map {
      resolveClause(
        _, Seq(target), target, source, canEvolveSchema,
        mergeActionResolver, resolveExprsFn, conf)
    }

    val postEvolutionTargetSchema = computePostEvolutionTargetSchema(
      canEvolveSchema, resolvedMatchedClauses, resolvedNotMatchedClauses,
      target, source, conf)

    val resolvedMerge = DeltaMergeInto(
      target,
      source,
      resolvedCond,
      resolvedMatchedClauses,
      resolvedNotMatchedClauses,
      resolvedNotMatchedBySourceClauses,
      withSchemaEvolution = canEvolveSchema,
      finalSchema = Some(postEvolutionTargetSchema))

    // Its possible that pre-resolved expressions (e.g. `sourceDF("key") = targetDF("key")`) have
    // attribute references that are not present in the output attributes of the children (i.e.,
    // incorrect DataFrame was used in the `df("col")` form).
    if (resolvedMerge.missingInput.nonEmpty) {
      val missingAttributes = resolvedMerge.missingInput.mkString(",")
      val input = resolvedMerge.inputSet.mkString(",")
      throw new DeltaAnalysisException(
        errorClass = "DELTA_MERGE_RESOLVED_ATTRIBUTE_MISSING_FROM_INPUT",
        messageParameters = Array(missingAttributes, input,
          resolvedMerge.simpleString(SQLConf.get.maxToStringFields)),
        origin = Some(resolvedMerge.origin)
      )
    }

    resolvedMerge
  }
}
