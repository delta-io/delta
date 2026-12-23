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

package org.apache.spark.sql.delta.constraints

import scala.collection.mutable

import org.apache.spark.sql.delta.{AllowedUserProvidedExpressions, DeltaErrors}
import org.apache.spark.sql.delta.DeltaIllegalStateException
import org.apache.spark.sql.delta.constraints.Constraints.{Check, NotNull}
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.schema.SchemaUtils
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.AnalysisHelper

import org.apache.spark.rdd.RDD
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis._
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.optimizer
import org.apache.spark.sql.catalyst.optimizer.ReplaceExpressions
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, UnaryNode}
import org.apache.spark.sql.catalyst.plans.physical.Partitioning
import org.apache.spark.sql.catalyst.rules.RuleExecutor
import org.apache.spark.sql.execution.{SparkPlan, SparkStrategy, UnaryExecNode}
import org.apache.spark.sql.types.StructType

/**
 * Operator that validates that records satisfy provided constraints before they are written into
 * Delta. Each row is left unchanged after validations.
 */
case class DeltaInvariantChecker(
    child: LogicalPlan,
    deltaConstraints: Seq[CheckDeltaInvariant]) extends UnaryNode {
  assert(deltaConstraints.nonEmpty)

  override def output: Seq[Attribute] = child.output

  override protected def withNewChildInternal(newChild: LogicalPlan): DeltaInvariantChecker =
    copy(child = newChild)
}

object DeltaInvariantChecker {
  def apply(
      spark: SparkSession,
      child: LogicalPlan,
      constraints: Seq[Constraint]): DeltaInvariantChecker = {
    val invariantChecks =
      DeltaInvariantCheckerExec.buildInvariantChecks(child.output, constraints, spark)
    DeltaInvariantChecker(child, invariantChecks)
  }
}

object DeltaInvariantCheckerStrategy extends SparkStrategy {
  override def apply(plan: LogicalPlan): Seq[SparkPlan] = plan match {
    case DeltaInvariantChecker(child, constraints) =>
      DeltaInvariantCheckerExec(planLater(child), constraints) :: Nil
    case _ => Nil
  }
}

/**
 * A physical operator that validates records, before they are written into Delta. Each row
 * is left unchanged after validations.
 */
case class DeltaInvariantCheckerExec(
    child: SparkPlan,
    constraints: Seq[CheckDeltaInvariant]) extends UnaryExecNode {

  override def output: Seq[Attribute] = child.output

  override protected def doExecute(): RDD[InternalRow] = {
    if (constraints.isEmpty) return child.execute()

    // Resolve current_date()/current_time() expressions.
    // We resolve currentTime for all invariants together to make sure we use the same timestamp.
    val invariantsFakePlan = AnalysisHelper.FakeLogicalPlan(constraints, Nil)
    val newInvariantsPlan = optimizer.ComputeCurrentTime(invariantsFakePlan)
    val constraintsWithFixedTime = newInvariantsPlan.expressions.toArray

    val childOutput = child.output
    child.execute().mapPartitionsInternal { rows =>
      val assertions = UnsafeProjection.create(constraintsWithFixedTime, childOutput)
      rows.map { row =>
        assertions(row)
        row
      }
    }
  }

  override def outputOrdering: Seq[SortOrder] = child.outputOrdering

  override def outputPartitioning: Partitioning = child.outputPartitioning

  override protected def withNewChildInternal(newChild: SparkPlan): DeltaInvariantCheckerExec =
    copy(child = newChild)
}

object DeltaInvariantCheckerExec extends DeltaLogging {
  def apply(
      spark: SparkSession,
      child: SparkPlan,
      constraints: Seq[Constraint]): DeltaInvariantCheckerExec = {
    val invariantChecks =
      DeltaInvariantCheckerExec.buildInvariantChecks(child.output, constraints, spark)
    DeltaInvariantCheckerExec(child, invariantChecks)
  }

  // Specialized optimizer to run necessary rules so that the check expressions can be evaluated.
  object DeltaInvariantCheckerOptimizer extends RuleExecutor[LogicalPlan] {
    import org.apache.spark.sql.catalyst.optimizer.{ReplaceExpressions, RewriteWithExpression}

    final override protected def batches = Seq(
      Batch("Finish Analysis", Once, ReplaceExpressions),
      Batch("Rewrite With expression", Once, RewriteWithExpression)
    )
  }

  /** Build the extractor for a particular column. */
  private def buildExtractor(output: Seq[Attribute], column: Seq[String]): Option[Expression] = {
    assert(column.nonEmpty)
    val topLevelColumn = column.head
    val topLevelRefOpt = output.collectFirst {
      case a: AttributeReference if SchemaUtils.DELTA_COL_RESOLVER(a.name, topLevelColumn) => a
    }

    if (column.length == 1) {
      topLevelRefOpt
    } else {
      topLevelRefOpt.flatMap { topLevelRef =>
        try {
          val nested = column.tail.foldLeft[Expression](topLevelRef) { case (e, fieldName) =>
            e.dataType match {
              case StructType(fields) =>
                val ordinal = fields.indexWhere(f =>
                  SchemaUtils.DELTA_COL_RESOLVER(f.name, fieldName))
                if (ordinal == -1) {
                  throw DeltaErrors.notNullColumnNotFoundInStruct(
                    s"${fields.map(_.name).mkString("[", ",", "]")}")
                }
                GetStructField(e, ordinal, Some(fieldName))
              case _ =>
                // NOTE: We should also update `GeneratedColumn.validateGeneratedColumns` to enable
                // `GetMapValue` and `GetArrayStructFields` expressions when this is supported.
                throw DeltaErrors.unSupportedInvariantNonStructType
            }
          }
          Some(nested)
        } catch {
          case _: IndexOutOfBoundsException => None
        }
      }
    }
  }

  def buildInvariantChecks(
      output: Seq[Attribute],
      constraints: Seq[Constraint],
      spark: SparkSession): Seq[CheckDeltaInvariant] = {
    constraints.map(withIdentifierClausesApplied(_, spark)).map { constraint =>
      val columnExtractors = mutable.Map[String, Expression]()
      val executableExpr = constraint match {
        case n @ NotNull(column) =>
          buildExtractor(output, column).getOrElse {
            throw DeltaErrors.notNullColumnMissingException(n)
          }
        case Check(name, expr) =>
          // We need to do two stages of resolution here:
          //  * Build the extractors to evaluate attribute references against input InternalRows.
          //  * Do logical analysis to handle nested field extractions, functions, etc.

          val attributesExtracted = expr.transformUp {
            case a: UnresolvedAttribute =>
              var resolvedAsFunction = false
              val ex = buildExtractor(output, a.nameParts).getOrElse {
                val resolveParenlessFunctions = spark.sessionState.conf.getConf(
                  DeltaSQLConf.CHECK_CONSTRAINTS_RESOLVE_PARENLESS_FUNCTIONS)
                if (resolveParenlessFunctions) {
                  // Match the analyzer's fallback for a name that matches no column, but only
                  // resolve functions that CHECK constraints allow the checker to evaluate.
                  val function = LiteralFunctionResolution.resolve(a.nameParts).collect {
                    case Alias(f, _) if isAllowedInCheckConstraint(f) => f
                  }
                  resolvedAsFunction = function.isDefined
                  recordDeltaEvent(
                    null,
                    "delta.checkConstraints.resolveParenlessFunction",
                    data = Map(
                      "resolvedAsFunction" -> resolvedAsFunction))
                  function.getOrElse(Literal(null))
                } else {
                  Literal(null)
                }
              }
              // Functions are not columns to report in a constraint violation.
              if (!resolvedAsFunction) {
                columnExtractors(a.name) = ex
              }
              ex
          }

          val wrappedPlan: LogicalPlan = ExpressionLogicalPlanWrapper(attributesExtracted)
          val analyzedLogicalPlan = spark.sessionState.analyzer.execute(wrappedPlan)
          val optimizedLogicalPlan = DeltaInvariantCheckerOptimizer.execute(analyzedLogicalPlan)
          val resolvedExpr = optimizedLogicalPlan match {
            case ExpressionLogicalPlanWrapper(e) => e
            // This should never happen.
            case plan => throw new DeltaIllegalStateException(
              errorClass = "INTERNAL_ERROR",
              messageParameters = Array(
                "Applying type casting resulted in a bad plan rather than a simple expression.\n" +
               s"Plan:${plan.prettyJson}\n"))
          }
          // Cap the maximum length when logging an unresolved expression to avoid issues. This is a
          // CHECK constraint expression and should be relatively simple.
          val MAX_OUTPUT_LENGTH = 10 * 1024
          if (!resolvedExpr.resolved) {
            // If the plan is not resolved, check the plan so that a user-facing exception is
            // thrown.
            spark.sessionState.analyzer.checkAnalysis(wrappedPlan)
            deltaAssert(
              check = false,
              name = "invariant.unresolvedExpression",
              msg = s"CHECK constraint child expression was not properly resolved",
              data = Map(
                "name" -> name,
                "checkExpr" -> expr.treeString.take(MAX_OUTPUT_LENGTH),
                "attributesExtracted" -> attributesExtracted.treeString.take(MAX_OUTPUT_LENGTH),
                "analyzedLogicalPlan" -> analyzedLogicalPlan.treeString.take(MAX_OUTPUT_LENGTH),
                "optimizedLogicalPlan" -> optimizedLogicalPlan.treeString.take(MAX_OUTPUT_LENGTH),
                "resolvedExpr" -> resolvedExpr.treeString.take(MAX_OUTPUT_LENGTH)
              )
            )
          }
          resolvedExpr
      }

      CheckDeltaInvariant(executableExpr, columnExtractors.toSeq, constraint)
    }
  }

  /**
   * Replaces each IDENTIFIER clause of a CHECK constraint with the expression that it names.
   * The columns of the constraint are bound before it is analyzed, so a column named by the
   * clause would stay unbound. The clause also holds a closure of the parser, which is not
   * always serializable, and the write tasks receive the constraint to report a violation.
   */
  private def withIdentifierClausesApplied(
      constraint: Constraint,
      spark: SparkSession): Constraint = constraint match {
    case check @ Check(_, expr)
        if expr.exists(_.isInstanceOf[ExpressionWithUnresolvedIdentifier]) =>
      check.copy(expression = expr.transformUp {
        case clause: ExpressionWithUnresolvedIdentifier =>
          // The name can be any constant string expression, so it is analyzed before it is read.
          val analyzed =
            spark.sessionState.analyzer.execute(ExpressionLogicalPlanWrapper(clause.identifierExpr))
          val name = analyzed match {
            case ExpressionLogicalPlanWrapper(resolved) => resolved
            case _ => clause.identifierExpr
          }
          clause.exprBuilder(IdentifierResolution.evalIdentifierExpr(name), clause.otherExprs)
      })
    case other => other
  }

  private def isAllowedInCheckConstraint(function: Expression): Boolean =
    AllowedUserProvidedExpressions.expressions.contains(function.getClass) ||
      AllowedUserProvidedExpressions.checkConstraintExpressions.contains(function.getClass)
}
