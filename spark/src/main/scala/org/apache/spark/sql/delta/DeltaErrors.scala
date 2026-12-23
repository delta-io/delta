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
import java.io.{FileNotFoundException, IOException}
import java.nio.file.FileAlreadyExistsException
import java.util.{ConcurrentModificationException, UUID}

import scala.collection.JavaConverters._

import org.apache.spark.sql.delta.skipping.clustering.temp.{ClusterBySpec}
import org.apache.spark.sql.delta.actions.{Action, CommitInfo, Metadata, Protocol, TableFeatureProtocolUtils}
import org.apache.spark.sql.delta.commands.{AlterTableDropFeatureDeltaCommand, DeltaGenerateCommand}
import org.apache.spark.sql.delta.constraints.Constraints
import org.apache.spark.sql.delta.hooks.AutoCompactType
import org.apache.spark.sql.delta.hooks.PostCommitHook
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.redirect.NoRedirectRule
import org.apache.spark.sql.delta.redirect.RedirectSpec
import org.apache.spark.sql.delta.redirect.RedirectState
import org.apache.spark.sql.delta.schema.{DeltaInvariantViolationException, InvariantViolationException, SchemaUtils, UnsupportedDataTypeInfo}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.JsonUtils
import io.delta.exceptions
import org.apache.commons.lang3.exception.ExceptionUtils
import org.apache.hadoop.fs.{ChecksumException, Path}

import org.apache.spark.{ReadOnlySparkConf, SparkConf, SparkEnv, SparkException, SparkThrowable}
import org.apache.spark.internal.MDC
import org.apache.spark.sql.{AnalysisException, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.{Attribute, AttributeReference, Expression}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.connector.catalog.CatalogV2Implicits._
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.errors.QueryErrorsBase
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{
  BinaryType,
  BooleanType,
  ByteType,
  DataType,
  DateType,
  DecimalType,
  DoubleType,
  FloatType,
  IntegerType,
  LongType,
  ShortType,
  StringType,
  StructField,
  StructType,
  TimestampNTZType,
  TimestampType
}


/**
 * Enumerates the ways a data type change can be rejected. Each violation maps to an error
 * subclass shared by `DELTA_CANNOT_CHANGE_DATA_TYPE` and
 * `DELTA_UNSUPPORTED_ALTER_TABLE_REPLACE_COL_OP`.
 */
sealed trait DataTypeChangeViolation {
  /** Name of the error subclass that describes this violation. */
  def subClass: String

  /** Message parameters for this violation, in the order placeholders appear in the subclass. */
  def parameters: Array[String]
}

object DataTypeChangeViolation {
  case class TightenNullability(column: String) extends DataTypeChangeViolation {
    override val subClass: String = "TIGHTEN_NULLABILITY"
    override def parameters: Array[String] = Array(column)
  }

  case class AddNonNullableColumn(column: String) extends DataTypeChangeViolation {
    override val subClass: String = "ADD_NON_NULLABLE_COLUMN"
    override def parameters: Array[String] = Array(column)
  }

  case class DropColumns(columns: Seq[String]) extends DataTypeChangeViolation {
    override val subClass: String = "DROP_COLUMNS"
    override def parameters: Array[String] = Array(columns.mkString(", "))
  }

  case class ChangeDataType(column: String, fromType: DataType, toType: DataType)
    extends DataTypeChangeViolation {
    override val subClass: String = "CHANGE_DATA_TYPE"
    // Render the types with their SQL names (e.g. INT, BIGINT) rather than the internal
    // `DataType.toString` (IntegerType, LongType) for a user-facing message.
    override def parameters: Array[String] = Array(column, fromType.sql, toType.sql)
  }
}

class DeltaCannotChangeDataTypeException(val violation: DataTypeChangeViolation)
  extends DeltaAnalysisException(
    errorClass = s"DELTA_CANNOT_CHANGE_DATA_TYPE.${violation.subClass}",
    messageParameters = violation.parameters)

trait DocsPath {
  /**
   * The URL for the base path of Delta's docs. When changing this path, ensure that the new path
   * works with the error messages below.
   */
  protected def baseDocsPath(conf: ReadOnlySparkConf): String = "https://docs.delta.io/latest"

  def assertValidCallingFunction(): Unit = {
    val callingMethods = Thread.currentThread.getStackTrace
    callingMethods.foreach { method =>
      if (errorsWithDocsLinks.contains(method.getMethodName)) {
        return
      }
    }
    assert(assertion = false, "The method throwing the error which contains a doc link must be a " +
      s"part of DocsPath.errorsWithDocsLinks")
  }

  /**
   * Get the link to the docs for the given relativePath. Validates that the error generating the
   * link is added to docsLinks.
   * Please only use this function if SparkConf is directly available.
   * If needed to retrieve SparkConf from SparkSession,
   * please use more safe function [[generateDocsLinkOption]].
   *
   * @param relativePath the relative path after the base url to access.
   * @param skipValidation whether to validate that the function generating the link is
   *                       in the allowlist.
   * @return The entire URL of the documentation link
   */
  def generateDocsLink(
      conf: ReadOnlySparkConf,
      relativePath: String,
      skipValidation: Boolean = false): String = {
    require(conf != null)
    if (!skipValidation) assertValidCallingFunction()
    baseDocsPath(conf) + relativePath
  }

  /** Safe alternative to [[generateDocsLink]] that validates sparkContext before accessing it. */
  def generateDocsLinkOption(
      spark: SparkSession,
      relativePath: String,
      skipValidation: Boolean = false): Option[String] =
    Option(spark.sparkContext)
      .map(context => generateDocsLink(context.getReadOnlyConf, relativePath, skipValidation))

  /**
   * List of error function names for all errors that have URLs. When adding your error to this list
   * remember to also add it to the list of errors in DeltaErrorsSuite
   *
   * @note add your error to DeltaErrorsSuiteBase after adding it to this list so that the url can
   *       be tested
   */
  def errorsWithDocsLinks: Seq[String] = Seq(
    "createExternalTableWithoutLogException",
    "createExternalTableWithoutSchemaException",
    "createManagedTableWithoutSchemaException",
    "multipleSourceRowMatchingTargetRowInMergeException",
    "ignoreStreamingUpdatesAndDeletesWarning",
    "concurrentAppendException",
    "concurrentDeleteDeleteException",
    "concurrentDeleteReadException",
    "concurrentWriteException",
    "concurrentTransactionException",
    "metadataChangedException",
    "protocolChangedException",
    "concurrentModificationExceptionMsg",
    "incorrectLogStoreImplementationException",
    "sourceNotDeterministicInMergeException",
    "icebergClassMissing",
    "tableFeatureReadRequiresWriteException",
    "tableFeatureRequiresHigherReaderProtocolVersion",
    "tableFeatureRequiresHigherWriterProtocolVersion",
    "blockStreamingReadsWithIncompatibleNonAdditiveSchemaChanges"
  )
}

/**
 * A holder object for Delta errors.
 *
 *
 * IMPORTANT: Any time you add a test that references the docs, add to the Seq defined in
 * DeltaErrorsSuite so that the doc links that are generated can be verified to work in
 * docs.delta.io
 */
trait DeltaErrorsBase
    extends DocsPath
    with DeltaLogging
    with QueryErrorsBase {

  def baseDocsPath(spark: SparkSession): String = baseDocsPath(spark.sparkContext.getReadOnlyConf)

  val faqRelativePath: String = "/delta-intro.html#frequently-asked-questions"

  val EmptyCheckpointErrorMessage =
    s"""
       |Attempted to write an empty checkpoint without any actions. This checkpoint will not be
       |useful in recomputing the state of the table. However this might cause other checkpoints to
       |get deleted based on retention settings.
     """.stripMargin

  // scalastyle:off
  def assertionFailedError(msg: String): Throwable = new AssertionError(msg)
  // scalastyle:on

  def deltaSourceIgnoreDeleteError(
      version: Long,
      removedFile: String,
      dataPath: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_SOURCE_IGNORE_DELETE",
      messageParameters = Array(removedFile, version.toString, dataPath)
    )
  }

  def initialSnapshotTooLargeForStreaming(
      snapshotVersion: Long,
      maxFiles: Int,
      tablePath: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_STREAMING_INITIAL_SNAPSHOT_TOO_LARGE",
      messageParameters = Array(tablePath, snapshotVersion.toString, maxFiles.toString)
    )
  }

  def deltaSourceIgnoreChangesError(
      version: Long,
      changeInfo: String,
      dataPath: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_SOURCE_TABLE_IGNORE_CHANGES",
      messageParameters = Array(changeInfo, version.toString, dataPath)
    )
  }

  def unknownReadLimit(limit: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNKNOWN_READ_LIMIT",
      messageParameters = Array(limit)
    )
  }

  def unknownPrivilege(privilege: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_UNKNOWN_PRIVILEGE",
      messageParameters = Array(privilege)
    )
  }

  def columnNotFound(path: Seq[String], schema: StructType): Throwable = {
    val name = UnresolvedAttribute(path).name
    cannotResolveColumn(name, schema)
  }

  def failedMergeSchemaFile(file: String, schema: String, cause: Throwable): Throwable = {
    new DeltaSparkException(
      errorClass = "DELTA_FAILED_MERGE_SCHEMA_FILE",
      messageParameters = Array(file, schema),
      cause = cause)
  }

  def missingCommitInfo(featureName: String, commitVersion: String): DeltaIllegalStateException = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MISSING_COMMIT_INFO",
      messageParameters = Array(featureName, commitVersion))
  }

  def missingCommitTimestamp(commitVersion: String): DeltaIllegalStateException = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MISSING_COMMIT_TIMESTAMP",
      messageParameters = Array(InCommitTimestampTableFeature.name, commitVersion))
  }

  def failOnCheckpointRename(src: Path, dest: Path): DeltaIllegalStateException = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CANNOT_RENAME_PATH",
      messageParameters = Array(s"${src.toString}", s"${dest.toString}"))
  }

  def checkpointMismatchWithSnapshot : Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CHECKPOINT_SNAPSHOT_MISMATCH",
      messageParameters = Array.empty
    )
  }

  /**
   * Thrown when main table data contains columns that are reserved for CDF, such as `_change_type`.
   */
  def cdcColumnsInData(columns: Seq[String]): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "RESERVED_CDC_COLUMNS_ON_WRITE",
      messageParameters = Array(columns.mkString("[", ",", "]"), DeltaConfigs.CHANGE_DATA_FEED.key)
    )
  }

  /**
   * Thrown when main table data already contains columns that are reserved for CDF, such as
   * `_change_type`, but CDF is not yet enabled on that table.
   */
  def tableAlreadyContainsCDCColumns(columns: Seq[String]): Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_TABLE_ALREADY_CONTAINS_CDC_COLUMNS",
      messageParameters = Array(columns.mkString("[", ",", "]")))
  }

  def unexpectedCommittedDataChange(
      operation: String,
      actionType: String,
      actualDataChange: Boolean,
      expectedDataChange: Boolean): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_COMMIT_UNEXPECTED_DATA_CHANGE",
      messageParameters =
        Array(operation, actionType, actualDataChange.toString, expectedDataChange.toString))
  }

  /**
   * Thrown when a CDC query contains conflict 'starting' or 'ending' options, e.g. when both
   * starting version and starting timestamp are specified.
   *
   * @param position Specifies which option was duplicated in the read. Values are "starting" or
   *                 "ending"
   */
  def multipleCDCBoundaryException(position: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MULTIPLE_CDC_BOUNDARY",
      messageParameters = Array(position, position, position)
    )
  }

  def formatColumn(colName: String): String = s"`$colName`"

  def formatColumnList(colNames: Seq[String]): String =
    colNames.map(formatColumn).mkString("[", ", ", "]")

  def formatSchema(schema: StructType): String = schema.treeString

  def notNullColumnMissingException(constraint: Constraints.NotNull): Throwable = {
    new DeltaInvariantViolationException(
      errorClass = "DELTA_MISSING_NOT_NULL_COLUMN_VALUE",
      messageParameters = Array(s"${UnresolvedAttribute(constraint.column).name}"))
  }

  def nestedNotNullConstraint(
      parent: String, nested: DataType, nestType: String): AnalysisException = {
        new DeltaAnalysisException(
          errorClass = "DELTA_NESTED_NOT_NULL_CONSTRAINT",
          messageParameters = Array(
            s"$nestType",
            s"$parent",
            s"${DeltaSQLConf.ALLOW_UNENFORCED_NOT_NULL_CONSTRAINTS.key}",
            s"$nestType",
            s"${nested.prettyJson}"
          )
        )
  }

  def nullableParentWithNotNullNestedField : Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NOT_NULL_NESTED_FIELD",
      messageParameters = Array.empty
    )
  }

  def constraintAlreadyExists(name: String, oldExpr: String): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONSTRAINT_ALREADY_EXISTS",
      messageParameters = Array(name, oldExpr)
    )
  }

  def invalidConstraintName(name: String): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_CONSTRAINT_NAME",
      messageParameters = Array(name)
    )
  }

  def nonexistentConstraint(constraintName: String, tableName: String): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONSTRAINT_DOES_NOT_EXIST",
      messageParameters = Array(
        constraintName,
        tableName,
        DeltaSQLConf.DELTA_ASSUMES_DROP_CONSTRAINT_IF_EXISTS.key,
        "true"))
  }

  def checkConstraintNotBoolean(name: String, expr: String): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_BOOLEAN_CHECK_CONSTRAINT",
      messageParameters = Array(name, expr)
    )
  }

  def newCheckConstraintViolated(num: Long, tableName: String, expr: String): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NEW_CHECK_CONSTRAINT_VIOLATION",
      messageParameters = Array(s"$num", tableName, expr)
    )
  }

  def newNotNullViolated(
      num: Long, tableName: String, col: UnresolvedAttribute): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NEW_NOT_NULL_VIOLATION",
      messageParameters = Array(s"$num", tableName, col.name)
    )
  }

  def useAddConstraints: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADD_CONSTRAINTS",
      messageParameters = Array.empty)
  }

  def cannotDropCheckConstraintFeature(constraintNames: Seq[String]): AnalysisException = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_DROP_CHECK_CONSTRAINT_FEATURE",
      messageParameters = Array(constraintNames.map(formatColumn).mkString(", "))
    )
  }

  def cannotDropGeospatialFeature(cols: Seq[StructField]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_DROP_GEOSPATIAL_FEATURE",
      messageParameters = Array(cols.map(_.name).mkString(", ")))
  }

  def geoSpatialNotSupportedException(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_GEOSPATIAL_NOT_SUPPORTED",
      messageParameters = Array.empty
    )
  }

  def checkConstraintReferToWrongColumns(colName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_CHECK_CONSTRAINT_REFERENCES",
      messageParameters = Array(colName)
    )
  }

  def checkConstraintUDF(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UDF_IN_CHECK_CONSTRAINT",
      messageParameters = Array(expr.sql))
  }

  def checkConstraintNonDeterministicExpression(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_DETERMINISTIC_EXPRESSION_IN_CHECK_CONSTRAINT",
      messageParameters = Array(expr.sql))
  }

  def checkConstraintAggregateExpression(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_AGGREGATE_IN_CHECK_CONSTRAINT",
      messageParameters = Array(expr.sql))
  }

  def checkConstraintUnsupportedExpression(expr: Expression): Throwable = {
    val expressionSql = expr.sql
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_EXPRESSION_CHECK_CONSTRAINT",
      messageParameters = Array(expressionSql, expressionSql)
    )
  }

  def deltaRelationPathMismatch(
      relationPath: Seq[String],
      targetType: String,
      targetPath: Seq[String]
  ): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_RELATION_PATH_MISMATCH",
      messageParameters = Array(
        relationPath.mkString("."),
        targetType,
        targetPath.mkString(".")
      )
    )
  }

  def unrecognizedRedirectSpec(spec: RedirectSpec): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_TABLE_UNRECOGNIZED_REDIRECT_SPEC",
      messageParameters = Array(spec.toString)
    )
  }

  def invalidSetUnSetRedirectCommand(
      table: String,
      newProperty: String,
      existingProperty: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_TABLE_INVALID_SET_UNSET_REDIRECT",
      messageParameters = Array(table, existingProperty, newProperty)
    )
  }

  def invalidRedirectStateTransition(
      table: String,
      oldState: RedirectState,
      newState: RedirectState): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_TABLE_INVALID_REDIRECT_STATE_TRANSITION",
      messageParameters = Array(table, oldState.name, newState.name)
    )
  }

  def invalidRemoveTableRedirect(table: String, currentState: RedirectState): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_TABLE_INVALID_REMOVE_TABLE_REDIRECT",
      messageParameters = Array(table, table, currentState.name)
    )
  }

  def invalidCommitIntermediateRedirectState(state: RedirectState): Throwable = {
    new DeltaIllegalStateException (
      errorClass = "DELTA_COMMIT_INTERMEDIATE_REDIRECT_STATE",
      messageParameters = Array(state.name)
    )
  }

  def noRedirectRulesViolated(
      op: DeltaOperations.Operation,
      noRedirectRules: Set[NoRedirectRule]): Throwable = {
    new DeltaIllegalStateException (
      errorClass = "DELTA_NO_REDIRECT_RULES_VIOLATED",
      messageParameters =
        Array(op.name, noRedirectRules.map("\"" + _ + "\"").mkString("[", ",\n", "]"))
    )
  }

  def incorrectLogStoreImplementationException(
      sparkConf: SparkConf,
      cause: Throwable): Throwable = {
    new DeltaIOException(
      errorClass = "DELTA_INCORRECT_LOG_STORE_IMPLEMENTATION",
      messageParameters = Array(generateDocsLink(sparkConf, "/delta-storage.html")),
      cause = cause)
  }

  def failOnDataLossException(expectedVersion: Long, seenVersion: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MISSING_FILES_UNEXPECTED_VERSION",
      messageParameters = Array(s"$expectedVersion", s"$seenVersion",
        s"${DeltaOptions.FAIL_ON_DATA_LOSS_OPTION}")
    )
  }

  def streamingTrailingCommitMissing(
      expectedVersion: Long,
      seenVersion: Long): DeltaIllegalStateException = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_STREAMING_TRAILING_COMMIT_MISSING",
      messageParameters = Array(s"$expectedVersion", s"$seenVersion")
    )
  }

  def staticPartitionsNotSupportedException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_STATIC_PARTITIONS",
      messageParameters = Array.empty
    )
  }

  def zOrderingOnPartitionColumnException(colName: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_ZORDERING_ON_PARTITION_COLUMN",
      messageParameters = Array(colName)
    )
  }

  def zOrderingOnColumnWithNoStatsException(
      colNames: Seq[String],
      spark: SparkSession): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ZORDERING_ON_COLUMN_WITHOUT_STATS",
      messageParameters = Array(colNames.mkString("[", ", ", "]"),
        DeltaSQLConf.DELTA_OPTIMIZE_ZORDER_COL_STAT_CHECK.key)
    )
  }

  def zOrderingColumnDoesNotExistException(colName: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_ZORDERING_COLUMN_DOES_NOT_EXIST",
      messageParameters = Array(colName))
  }

  def operationNotSupportedForDataTypes(
      operation: String,
      unsupportedDataType: UnsupportedDataTypeInfo,
      moreUnsupportedDataTypes: UnsupportedDataTypeInfo*): Throwable = {
    val prettyMessage = (unsupportedDataType +: moreUnsupportedDataTypes)
      .map(dt => s"${dt.column}: ${dt.dataType}")
      .mkString("[", ", ", "]")
    new DeltaAnalysisException(
      errorClass = "DELTA_OPERATION_NOT_SUPPORTED_FOR_DATATYPES",
      messageParameters = Array(operation, prettyMessage)
    )
  }


  /**
   * Throwable used when CDC options contain no 'start'.
   */
  def noStartVersionForCDC(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NO_START_FOR_CDC_READ",
      messageParameters = Array.empty
    )
  }

  /**
   * Throwable used when CDC is not enabled according to table metadata.
   */
  def changeDataNotRecordedException(version: Long, start: Long, end: Long): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MISSING_CHANGE_DATA",
      messageParameters = Array(start.toString, end.toString, version.toString,
        DeltaConfigs.CHANGE_DATA_FEED.key))
  }

  def deletedRecordCountsHistogramDeserializationException(): Throwable = {
    new DeltaChecksumException(
      errorClass = "DELTA_DV_HISTOGRAM_DESERIALIZATON",
      messageParameters = Array.empty,
      pos = 0)
  }

  /** Throwable used when a non-constant expression is used as a version/timestamp arg in CDC. */
  def cdcNonConstantArgument(
      fnName: String, paramName: String, position: Int, expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CDC_NON_CONSTANT_ARGUMENT",
      messageParameters = Array(s"`$paramName`", position.toString, s"`$fnName`", expr.sql)
    )
  }

  /** Throwable used when a null 'start' or 'end' is provided in CDC reads. */
  def nullRangeBoundaryInCDCRead(): Throwable = {
    new DeltaIllegalArgumentException(errorClass = "DELTA_CDC_READ_NULL_RANGE_BOUNDARY")
  }

  /**
   * Read-time CDC reader rejected a reader option it doesn't honor (e.g. `computeUpdates`,
   * `deduplicationMode`, `startingBoundInclusive`, `endingBoundInclusive`). See
   * `ResolveTableChangesV2.rejectUnsupportedOptions` for the rejected set.
   */
  def changelogUnsupportedOption(option: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_CHANGELOG_UNSUPPORTED_OPTION",
      messageParameters = Array(option))
  }

  /**
   * Throwable used for invalid CDC 'start' and 'end' options, where end < start
   */
  def endBeforeStartVersionInCDC(start: Long, end: Long): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_CDC_RANGE",
      messageParameters = Array(start.toString, end.toString)
    )
  }

  /**
   * Throwable used for invalid CDC 'start' and 'latest' options, where latest < start
   */
  def startVersionAfterLatestVersion(start: Long, latest: Long): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_CDC_START_VERSION_AFTER_LATEST",
      messageParameters = Array(start.toString, latest.toString))
  }

  /**
   * Read-time CDF batch read rejected because the source table does not have row tracking enabled.
   * Row tracking is required for the V2 changelog reader to identify rows across commits.
   *
   * Returns `Nothing` so Scala callers can use this in expression position (e.g. as a `match`
   * arm) without an explicit `throw`. Java callers invoke it as a statement.
   */
  def throwChangelogRequiresRowTracking(tableName: String): Nothing = {
    throw new DeltaAnalysisException(
      errorClass = "DELTA_CHANGELOG_REQUIRES_ROW_TRACKING",
      messageParameters = Array(tableName))
  }

  /**
   * Read-time CDF batch read rejected because the user requested an unbounded changelog range.
   * Batch CHANGES queries require explicit start and end bounds.
   *
   * Returns `Nothing` so Scala callers can use this in expression position (e.g. as a `match`
   * arm) without an explicit `throw`. Java callers invoke it as a statement.
   */
  def throwChangelogUnboundedRange(): Nothing = {
    throw new DeltaAnalysisException(
      errorClass = "DELTA_CHANGELOG_UNBOUNDED_RANGE",
      messageParameters = Array.empty[String])
  }

  /**
   * Read-time CDF batch read rejected because the table resolved by the catalog is not a V2
   * [[org.apache.spark.sql.delta.v2.catalog.DeltaV2Table]]. The V2 connector is the only path that
   * implements the catalog-driven CHANGES surface. V1 Delta tables (`DeltaTableV2`) continue to
   * use the legacy CDF path that does not go through `TableCatalog.loadChangelog`. Use
   * `AUTO`/`STRICT` mode so the catalog re-resolves V1 tables to the V2 connector for CHANGES.
   *
   * Returns `Nothing` so Scala callers can use this in expression position (e.g. as a `match`
   * arm) without an explicit `throw`. Java callers invoke it as a statement.
   */
  def throwChangelogRequiresV2Table(tableName: String, actualClassName: String): Nothing = {
    throw new DeltaAnalysisException(
      errorClass = "DELTA_CHANGELOG_REQUIRES_V2_TABLE",
      messageParameters = Array(tableName, actualClassName))
  }

  /**
   * Read-time CDF batch read rejected because the table schema differs at some commit within the
   * requested range. The connector requires the schema to be stable across the read range so
   * that downstream batch CDC post-processing sees a single schema.
   */
  def throwChangelogSchemaChangeInRange(version: Long): Nothing = {
    throw new DeltaAnalysisException(
      errorClass = "DELTA_CHANGELOG_SCHEMA_CHANGE_IN_RANGE",
      messageParameters = Array(version.toString))
  }

  /**
   * Read-time CDF batch read rejected because row tracking was disabled at some commit within the
   * requested range (the `delta.enableRowTracking` table property was set to `false`).
   */
  def throwChangelogRowTrackingDisabledInRange(version: Long): Nothing = {
    throw new DeltaAnalysisException(
      errorClass = "DELTA_CHANGELOG_ROW_TRACKING_DISABLED_IN_RANGE",
      messageParameters = Array(version.toString))
  }

  /**
   * Read-time CDF batch read failed while reading the changelog (e.g. an IO error while iterating
   * commit actions or planning input partitions). A cause that already carries a Spark error class
   * is rethrown unchanged so its user-facing class is preserved. Anything else is wrapped in a
   * Delta error class rather than a bare RuntimeException. `errorSubClass` names the phase, e.g.
   * "PROCESS_COMMIT_ACTIONS".
   */
  def throwChangelogReadFailed(errorSubClass: String, cause: Throwable): Nothing = cause match {
    case _: SparkThrowable => throw cause
    case other =>
      throw new DeltaIllegalStateException(
        errorClass = "DELTA_CHANGELOG_READ_FAILED." + errorSubClass,
        cause = other)
  }

  def setTransactionVersionConflict(appId: String, version1: Long, version2: Long): Throwable = {
    new IllegalArgumentException(
      s"Two SetTransaction actions within the same transaction have the same appId ${appId} but " +
        s"different versions ${version1} and ${version2}.")
  }

  def duplicateActionCheckFailed(
      actionType: String,
      path: String,
      conflictingPath: String): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_DUPLICATE_ACTIONS_FOUND",
      messageParameters = Array(actionType, path, conflictingPath)
    )
  }

  def unexpectedChangeFilesFound(changeFiles: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_UNEXPECTED_CHANGE_FILES_FOUND",
      messageParameters = Array(changeFiles))
  }

  def addColumnAtIndexLessThanZeroException(pos: String, col: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADD_COLUMN_AT_INDEX_LESS_THAN_ZERO",
      messageParameters = Array(pos, col))
  }

  def dropColumnAtIndexLessThanZeroException(pos: Int): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_DROP_COLUMN_AT_INDEX_LESS_THAN_ZERO",
      messageParameters = Array(s"$pos")
    )
  }

  def columnNameNotFoundException(colName: String, scheme: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_NOT_FOUND",
      messageParameters = Array(colName, scheme))
  }

  def foundDuplicateColumnsException(subClass: String, duplicateCols: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = s"DELTA_DUPLICATE_COLUMNS_FOUND.$subClass",
      messageParameters = Array(duplicateCols))
  }

  def addColumnStructNotFoundException(pos: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADD_COLUMN_STRUCT_NOT_FOUND",
      messageParameters = Array(pos))
  }

  def addColumnParentNotStructException(column: StructField, other: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADD_COLUMN_PARENT_NOT_STRUCT",
      messageParameters = Array(s"${column.name}", s"$other"))
  }

  def operationNotSupportedException(
      operation: String, tableIdentifier: TableIdentifier): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_OPERATION_NOT_ALLOWED_DETAIL",
      messageParameters = Array(operation, tableIdentifier.toString))
  }

  def operationNotSupportedException(operation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_OPERATION_NOT_ALLOWED",
      messageParameters = Array(operation))
  }

  def emptyDataException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_EMPTY_DATA", messageParameters = Array.empty)
  }

  def fileNotFoundException(path: String): Throwable = {
    new DeltaFileNotFoundException(
      errorClass = "DELTA_FILE_NOT_FOUND",
      messageParameters = Array(path))
  }

  def fileOrDirectoryNotFoundException(path: String): Throwable = {
    new DeltaFileNotFoundException(
      errorClass = "DELTA_FILE_OR_DIR_NOT_FOUND",
      messageParameters = Array(path))
  }

  def excludeRegexOptionException(regexOption: String, cause: Throwable = null): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_REGEX_OPT_SYNTAX_ERROR",
      messageParameters = Array(regexOption),
      cause = cause)
  }

  def notADeltaTableException(deltaTableIdentifier: DeltaTableIdentifier): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MISSING_DELTA_TABLE",
      messageParameters = Array(s"$deltaTableIdentifier"))
  }

  def notADeltaTableException(
      operation: String, deltaTableIdentifier: DeltaTableIdentifier): Throwable = {
    notADeltaTableException(operation, deltaTableIdentifier.toString)
  }

  def notADeltaTableException(operation: String, tableName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TABLE_ONLY_OPERATION",
      messageParameters = Array(tableName, operation))
  }

  def notADeltaTableException(operation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ONLY_OPERATION",
      messageParameters = Array(operation)
    )
  }

  def notADeltaSourceException(command: String, plan: Option[LogicalPlan] = None): Throwable = {
    val planName = if (plan.isDefined) plan.toString else ""
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_SOURCE",
      messageParameters = Array(command, s"$planName")
    )
  }

  def partitionColumnCastFailed(
      columnValue: String,
      dataType: String,
      columnName: String): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_PARTITION_COLUMN_CAST_FAILED",
      messageParameters = Array(columnValue, dataType, columnName))
  }

  def schemaChangedSinceAnalysis(
      atAnalysis: StructType,
      latestSchema: StructType,
      mentionLegacyFlag: Boolean = false): Throwable = {
    val schemaDiff = SchemaUtils.reportDifferences(atAnalysis, latestSchema)
      .map(_.replace("Specified", "Latest"))
    val legacyFlagMessage = if (mentionLegacyFlag) {
      s"""
         |This check can be turned off by setting the session configuration key
         |${DeltaSQLConf.DELTA_SCHEMA_ON_READ_CHECK_ENABLED.key} to false.""".stripMargin
    } else {
      ""
    }
    new DeltaAnalysisException(
      errorClass = "DELTA_SCHEMA_CHANGE_SINCE_ANALYSIS",
      messageParameters = Array(schemaDiff.mkString("\n"), legacyFlagMessage)
    )
  }

  def cloneWithRowTrackingWithoutStats(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_CLONE_WITH_ROW_TRACKING_WITHOUT_STATS",
      messageParameters = Array.empty
    )
  }

  def incorrectArrayAccess(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INCORRECT_ARRAY_ACCESS",
      messageParameters = Array.empty)
  }
  def invalidColumnName(name: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_CHARACTERS_IN_COLUMN_NAME",
      messageParameters = Array(name))
  }
  def invalidInventorySchema(expectedSchema: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_INVENTORY_SCHEMA",
      messageParameters = Array(expectedSchema)
    )
  }
  def invalidIsolationLevelException(s: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_ISOLATION_LEVEL",
      messageParameters = Array(s))
  }

  def invalidPartitionColumn(col: String, tbl: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_PARTITION_COLUMN",
      messageParameters = Array(col, tbl))
  }

  def invalidPartitionColumn(e: AnalysisException): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_PARTITION_COLUMN_NAME",
      messageParameters = Array.empty,
      cause = Option(e))
  }

  def invalidTimestampFormat(
      ts: String,
      format: String,
      cause: Option[Throwable] = None): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_TIMESTAMP_FORMAT",
      messageParameters = Array(ts, format),
      cause = cause)
  }

  def missingTableIdentifierException(operationName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_OPERATION_MISSING_PATH",
      messageParameters = Array(operationName)
    )
  }

  def unsupportedDeepCloneException(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_UNSUPPORTED_DEEP_CLONE",
      messageParameters = Array.empty
    )
  }

  def viewInDescribeDetailException(view: TableIdentifier): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_DESCRIBE_DETAIL_VIEW",
      messageParameters = Array(s"$view")
    )
  }

  def addCommentToMapArrayException(fieldPath: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_COMMENT_MAP_ARRAY",
      messageParameters = Array(fieldPath)
    )
  }

  def alterTableChangeColumnException(
      fieldPath: String,
      oldField: StructField,
      newField: StructField): Throwable = {
    def fieldToString(field: StructField): String =
      field.dataType.sql + (if (!field.nullable) " NOT NULL" else "")

    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_ALTER_TABLE_CHANGE_COL_OP",
      messageParameters = Array(
        fieldPath,
        fieldToString(oldField),
        fieldToString(newField))
    )
  }

  def alterTableReplaceColumnsException(
      oldSchema: StructType,
      newSchema: StructType,
      violation: DataTypeChangeViolation): Throwable = {
    new DeltaAnalysisException(
      errorClass = s"DELTA_UNSUPPORTED_ALTER_TABLE_REPLACE_COL_OP.${violation.subClass}",
      messageParameters =
        Array(formatSchema(oldSchema), formatSchema(newSchema)) ++ violation.parameters
    )
  }

  def unsupportedTypeChangeInPreview(
      fieldPath: Seq[String],
      fromType: DataType,
      toType: DataType,
      feature: TypeWideningTableFeatureBase): Throwable =
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNSUPPORTED_TYPE_CHANGE_IN_PREVIEW",
      messageParameters = Array(
        SchemaUtils.prettyFieldName(fieldPath),
        fromType.sql,
        toType.sql,
        feature.name
    ))

  def unsupportedTypeChangeInSchema(
      fieldPath: Seq[String],
      fromType: DataType,
      toType: DataType)
    : Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_UNSUPPORTED_TYPE_CHANGE_IN_SCHEMA",
      messageParameters = Array(SchemaUtils.prettyFieldName(fieldPath), fromType.sql, toType.sql)
    )
  }

  def cannotWriteIntoView(table: TableIdentifier): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_WRITE_INTO_VIEW",
      messageParameters = Array(s"$table")
    )
  }

  def cannotWriteEmptySchemaTableNoColumns(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_WRITE_EMPTY_SCHEMA.TABLE_NO_COLUMNS",
      messageParameters = Array.empty)
  }

  def cannotWriteEmptySchemaTableAllVoidColumns(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_WRITE_EMPTY_SCHEMA.TABLE_ALL_VOID_COLUMNS",
      messageParameters = Array.empty)
  }

  def cannotWriteEmptySchemaStructNoFields(columnPath: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_WRITE_EMPTY_SCHEMA.STRUCT_NO_FIELDS",
      messageParameters = Array(SchemaUtils.prettyFieldName(columnPath)))
  }

  def cannotWriteEmptySchemaStructAllVoidFields(columnPath: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_WRITE_EMPTY_SCHEMA.STRUCT_ALL_VOID_FIELDS",
      messageParameters = Array(SchemaUtils.prettyFieldName(columnPath)))
  }

  def castingCauseOverflowErrorInTableWrite(
      from: DataType,
      to: DataType,
      columnName: String): ArithmeticException = {
    new DeltaArithmeticException(
      errorClass = "DELTA_CAST_OVERFLOW_IN_TABLE_WRITE",
      messageParameters = Array(
        toSQLType(from), // sourceType
        toSQLType(to), // targetType
        toSQLId(columnName) // columnName
      )
    )
  }

  def notADeltaTable(table: String): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_NOT_A_DELTA_TABLE",
      messageParameters = Array(table))
  }

  def unsupportedWriteStagedTable(tableName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_WRITES_STAGED_TABLE",
      messageParameters = Array(tableName)
    )
  }

  def notEnoughColumnsInInsert(
      table: String,
      query: Int,
      target: Int,
      nestedField: Option[String] = None): Throwable = {
    val nestedFieldStr = nestedField.map(f => s"not enough nested fields in $f")
      .getOrElse("not enough data columns")
    new DeltaAnalysisException(
      errorClass = "DELTA_INSERT_COLUMN_ARITY_MISMATCH",
      messageParameters = Array(table, nestedFieldStr, target.toString, query.toString))
  }

  def notFoundFileToBeRewritten(absolutePath: String, candidates: Iterable[String]): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_FILE_TO_OVERWRITE_NOT_FOUND",
      messageParameters = Array(absolutePath, candidates.mkString("\n")))
  }

  def cannotFindSourceVersionException(json: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CANNOT_FIND_VERSION",
      messageParameters = Array(json))
  }

  def cannotInsertIntoColumn(
      tableName: String,
      source: String,
      target: String,
      targetType: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_STRUCT_TYPE_MISMATCH",
      messageParameters = Array(source, targetType, target, tableName))
  }

  def ambiguousPartitionColumnException(
      columnName: String, colMatches: Seq[StructField]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_AMBIGUOUS_PARTITION_COLUMN",
      messageParameters = Array(formatColumn(columnName).toString,
        formatColumnList(colMatches.map(_.name)))
    )
  }

  def tableNotSupportedException(operation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TABLE_NOT_SUPPORTED_IN_OP",
      messageParameters = Array(operation)
    )
  }

  def vacuumBasePathMissingException(baseDeltaPath: Path): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_VACUUM_SPECIFIC_PARTITION",
      messageParameters = Array(s"$baseDeltaPath")
    )
  }

  def unexpectedDataChangeException(op: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_DATA_CHANGE_FALSE",
      messageParameters = Array(op)
    )
  }

  def unknownConfigurationKeyException(confKey: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNKNOWN_CONFIGURATION",
      messageParameters = Array(confKey, DeltaSQLConf.ALLOW_ARBITRARY_TABLE_PROPERTIES.key))
  }

  def cdcNotAllowedInThisVersion(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CDC_NOT_ALLOWED_IN_THIS_VERSION",
      messageParameters = Array.empty
    )
  }

  def cdcWriteNotAllowedInThisVersion(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CHANGE_TABLE_FEED_DISABLED",
      messageParameters = Array.empty
    )
  }

  def pathNotSpecifiedException: Throwable = {
    new IllegalArgumentException("'path' is not specified")
  }

  def pathNotExistsException(path: String): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_PATH_DOES_NOT_EXIST",
      messageParameters = Array(path))
  }

  def directoryNotFoundException(path: String): Throwable = {
    new FileNotFoundException(s"$path doesn't exist")
  }

  def pathAlreadyExistsException(path: Path): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_PATH_EXISTS",
      messageParameters = Array(s"$path")
    )
  }

  def truncatedTransactionLogException(
      path: Path,
      version: Long,
      metadata: Metadata): Throwable = {
    val logRetention = DeltaConfigs.LOG_RETENTION.fromMetaData(metadata)
    val checkpointRetention = DeltaConfigs.CHECKPOINT_RETENTION_DURATION.fromMetaData(metadata)
    new DeltaFileNotFoundException(
      errorClass = "DELTA_TRUNCATED_TRANSACTION_LOG",
      messageParameters = Array(
        path.toString,
        version.toString,
        DeltaConfigs.LOG_RETENTION.key,
        logRetention.toString,
        DeltaConfigs.CHECKPOINT_RETENTION_DURATION.key,
        checkpointRetention.toString)
    )
  }

  def logFileNotFoundException(
      path: Path,
      version: Option[Long],
      checkpointVersion: Long): Throwable = {
    new DeltaFileNotFoundException(
      errorClass = "DELTA_LOG_FILE_NOT_FOUND",
      messageParameters = Array(
        version.map(_.toString).getOrElse("LATEST"),
        checkpointVersion.toString,
        path.toString)
    )
  }

  def logFileNotFoundExceptionForStreamingSource(e: FileNotFoundException): Throwable = {
    new DeltaFileNotFoundException(
      errorClass = "DELTA_LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE",
      messageParameters = Array.empty
    ).initCause(e)
  }

  final val DELTA_TXN_LOG_FAILED_INTEGRITY = "DELTA_TXN_LOG_FAILED_INTEGRITY"

  def logFailedIntegrityCheck(version: Long, mismatchOption: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = DELTA_TXN_LOG_FAILED_INTEGRITY,
      messageParameters = Array(version.toString, mismatchOption)
    )
  }

  def checkpointNonExistTable(path: Path): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CHECKPOINT_NON_EXIST_TABLE",
      messageParameters = Array(s"$path"))
  }

  def multipleLoadPathsException(paths: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "MULTIPLE_LOAD_PATH",
      messageParameters = Array(paths.mkString("[", ",", "]")))
  }

  def partitionColumnNotFoundException(colName: String, schema: Seq[Attribute]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_PARTITION_COLUMN_NOT_FOUND",
      messageParameters = Array(
        s"${formatColumn(colName)}",
        s"${schema.map(_.name).mkString(", ")}"
      )
    )
  }

  def partitionPathParseException(fragment: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_PARTITION_PATH",
      messageParameters = Array(fragment))
  }

  def partitionPathInvolvesNonPartitionColumnException(
      badColumns: Seq[String], fragment: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_PARTITION_COLUMN_SPECIFIED",
      messageParameters = Array(formatColumnList(badColumns), fragment)
    )
  }

  def unsupportedPartitionColumnChange(
      operation: String,
      oldPartitionColumns: Seq[String],
      newPartitionColumns: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_PARTITION_COLUMN_CHANGE",
      messageParameters = Array(
        operation,
        oldPartitionColumns.mkString(", "),
        newPartitionColumns.mkString(", ")
      )
    )
  }

  def tagCouldNotBeParsedException(
      tagName: String,
      tags: Map[String, String],
      cause: Throwable): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_PARSABLE_TAG",
      messageParameters = Array(tagName, tags.mkString("[", ",", "]")),
      cause = Some(cause))
  }

  def nonPartitionColumnAbsentException(colsDropped: Boolean): Throwable = {
    val errorClass = if (colsDropped) {
      "DELTA_NON_PARTITION_COLUMN_ABSENT.NULL_TYPE_COLUMNS_DROPPED"
    } else {
      "DELTA_NON_PARTITION_COLUMN_ABSENT.ALL_PARTITION_COLUMNS"
    }
    new DeltaAnalysisException(
      errorClass = errorClass,
      messageParameters = Array.empty
    )
  }

  def replaceWhereMismatchException(
      replaceWhere: String,
      invariantViolation: InvariantViolationException): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_REPLACE_WHERE_MISMATCH.INVARIANT_VIOLATION",
      messageParameters = Array(replaceWhere, invariantViolation.getMessage),
      cause = Some(invariantViolation))
  }

  def replaceWhereMismatchException(replaceWhere: String, badPartitions: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_REPLACE_WHERE_MISMATCH.INVALID_PARTITIONS",
      messageParameters = Array(replaceWhere, badPartitions))
  }

  def illegalFilesFound(file: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_ILLEGAL_FILE_FOUND",
      messageParameters = Array(file))
  }

  private def illegalDeltaOption(
      subClass: String,
      name: String,
      input: String,
      subclassParameters: Map[String, String] = Map.empty,
      cause: Throwable = null): Throwable = {
    val errorClass = s"DELTA_ILLEGAL_OPTION.$subClass"
    val allParameters = Map("input" -> input, "name" -> name) ++ subclassParameters
    // Order the parameter values to match the parameter names in the (combined main and
    // subclass) message template, so callers pass parameters by name rather than by position.
    val orderedParameters =
      DeltaThrowableHelper.getParameterNames(errorClass, errorSubClass = null).map(allParameters)
    new DeltaIllegalArgumentException(
      errorClass = errorClass,
      messageParameters = orderedParameters,
      cause = cause)
  }

  def illegalDeltaOptionMustBeOneOf(
      name: String, input: String, validValues: Seq[String]): Throwable =
    illegalDeltaOption(
      "MUST_BE_ONE_OF", name, input, Map("validValues" -> validValues.mkString(", ")))

  def illegalDeltaOptionMustBeBoolean(name: String, input: String): Throwable =
    illegalDeltaOptionMustBeOneOf(name, input, Seq("'true'", "'false'"))

  def illegalDeltaOptionMustBeInteger(name: String, input: String): Throwable =
    illegalDeltaOption("MUST_BE_INTEGER", name, input)

  def illegalDeltaOptionMustBeNonNegativeNumber(name: String, input: String): Throwable =
    illegalDeltaOption("MUST_BE_NON_NEGATIVE_NUMBER", name, input)

  def illegalDeltaOptionMustBePositiveNumber(name: String, input: String): Throwable =
    illegalDeltaOption("MUST_BE_POSITIVE_NUMBER", name, input)

  def illegalDeltaOptionNoEmptyColumnNames(name: String, input: String): Throwable =
    illegalDeltaOption("NO_EMPTY_COLUMN_NAMES", name, input)

  def illegalDeltaOptionMustBeSizeConfiguration(name: String, input: String): Throwable =
    illegalDeltaOption("MUST_BE_SIZE_CONFIGURATION", name, input)

  def illegalDeltaOptionDynamicPartitionOverwriteOnly(name: String, input: String): Throwable =
    illegalDeltaOption("DYNAMIC_PARTITION_OVERWRITE_ONLY", name, input)

  def illegalDeltaOptionSchemaModeWithTimeTravel(name: String, input: String): Throwable =
    illegalDeltaOption("SCHEMA_MODE_WITH_TIME_TRAVEL", name, input)

  def illegalDeltaOptionInvalidReorgParquetFormatVersion(
      name: String, input: String, cause: Throwable): Throwable =
    illegalDeltaOption("INVALID_REORG_PARQUET_FORMAT_VERSION", name, input, cause = cause)

  def illegalDeltaOptionInvalidParquetFormatVersion(
      name: String, input: String, cause: Throwable): Throwable =
    illegalDeltaOption(
      "INVALID_PARQUET_FORMAT_VERSION", name, input,
      subclassParameters = Map("causeExceptionMessage" -> cause.getMessage), cause = cause)

  def illegalDeltaOptionUnrecognizedNamedArgument(
      name: String, input: String, functionName: String, validArguments: String): Throwable =
    illegalDeltaOption(
      "UNRECOGNIZED_NAMED_ARGUMENT", name, input,
      Map("functionName" -> functionName, "validArguments" -> validArguments))

  def illegalDeltaOptionParquetCompressionCodecConflict(
      name: String, input: String, property: String, propertyValue: String): Throwable =
    illegalDeltaOption(
      "PARQUET_COMPRESSION_CODEC_CONFLICT", name, input,
      Map("property" -> property, "propertyValue" -> propertyValue))

  def illegalDeltaOptionParquetWriterVersionConflict(
      name: String,
      input: String,
      property: String,
      propertyValue: String,
      resolvedVersion: String): Throwable =
    illegalDeltaOption(
      "PARQUET_WRITER_VERSION_CONFLICT", name, input,
      Map(
        "property" -> property,
        "propertyValue" -> propertyValue,
        "resolvedVersion" -> resolvedVersion))

  def invalidIdempotentWritesMissingWriteOptionsException(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS.MISSING_DATAFRAME_WRITE_OPTIONS",
      messageParameters = Array.empty)
  }

  def invalidIdempotentWritesMissingSessionConfsException(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_IDEMPOTENT_WRITES_OPTIONS.MISSING_SESSION_CONFS",
      messageParameters = Array.empty)
  }

  def invalidInterval(interval: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_INTERVAL",
      messageParameters = Array(interval)
      )
  }

  def invalidTableValueFunction(function: String) : Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_TABLE_VALUE_FUNCTION",
      messageParameters = Array(function)
    )
  }

  def startingVersionAndTimestampBothSetException(
      versionOptKey: String,
      timestampOptKey: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_STARTING_VERSION_AND_TIMESTAMP_BOTH_SET",
      messageParameters = Array(versionOptKey, timestampOptKey))
  }

  def unrecognizedLogFile(path: Path): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNRECOGNIZED_LOGFILE",
      messageParameters = Array(s"$path")
    )
  }

  def modifyAppendOnlyTableException(tableName: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_CANNOT_MODIFY_APPEND_ONLY",
      // `tableName` could be null here, so convert to string first.
      messageParameters = Array(s"$tableName", DeltaConfigs.IS_APPEND_ONLY.key)
    )
  }

  def missingPartFilesException(version: Long, ae: Exception): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MISSING_PART_FILES",
      messageParameters = Array(s"$version"),
      cause = ae
    )
  }

  def deltaVersionsNotContiguousException(
      spark: SparkSession,
      deltaVersions: Seq[Long],
      startVersion: Long,
      endVersion: Long,
      versionToLoad: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_VERSIONS_NOT_CONTIGUOUS",
      messageParameters = Array(
        deltaVersions.mkString(", "),
        startVersion.toString,
        endVersion.toString,
        versionToLoad.toString
      )
    )
  }

  def actionNotFoundException(action: String, version: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_STATE_RECOVER_ERROR",
      messageParameters = Array(action, version.toString))
  }


  def schemaChangedException(
      readSchema: StructType,
      dataSchema: StructType,
      retryable: Boolean,
      version: Option[Long],
      includeStartingVersionOrTimestampMessage: Boolean): Throwable = {
    def newException(errorClass: String, messageParameters: Array[String]): Throwable = {
      new DeltaIllegalStateException(errorClass, messageParameters)
    }

    if (version.isEmpty) {
      newException("DELTA_SCHEMA_CHANGED", Array(
        formatSchema(readSchema),
        formatSchema(dataSchema)
        ))
    } else if (!includeStartingVersionOrTimestampMessage) {
      newException("DELTA_SCHEMA_CHANGED_WITH_VERSION", Array(
        version.get.toString,
        formatSchema(readSchema),
        formatSchema(dataSchema)
      ))
    } else {
      newException("DELTA_SCHEMA_CHANGED_WITH_STARTING_OPTIONS", Array(
        version.get.toString,
        formatSchema(readSchema),
        formatSchema(dataSchema),
        version.get.toString
      ))
    }
  }

  def streamingPartitionSchemaMismatchOnRestart(
      tableId: String,
      analyzedPartitionSchema: StructType,
      currentPartitionSchema: StructType): RuntimeException = {
    new DeltaIllegalStateException(
      errorClass =
        "DELTA_STREAMING_RESTART_REQUIRED_WITH_NEW_DATAFRAME.PARTITION_SCHEMA_CHANGED",
      messageParameters = Array(
        tableId,
        formatSchema(analyzedPartitionSchema),
        formatColumnList(
          analyzedPartitionSchema.fields.toSeq.map(DeltaColumnMapping.getPhysicalName)),
        formatSchema(currentPartitionSchema),
        formatColumnList(
          currentPartitionSchema.fields.toSeq.map(DeltaColumnMapping.getPhysicalName))))
  }

  def streamingSchemaMismatchOnRestart(
      querySchema: StructType,
      tableSchema: StructType): RuntimeException = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_STREAMING_RESTART_REQUIRED_WITH_NEW_DATAFRAME.SCHEMA_CHANGED",
      messageParameters = Array(formatSchema(querySchema), formatSchema(tableSchema)))
  }

  def streamWriteNullTypeException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NULL_SCHEMA_IN_STREAMING_WRITE",
      messageParameters = Array.empty
    )
  }

  def schemaNotSetException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_SCHEMA_NOT_SET",
      messageParameters = Array.empty
    )
  }

  /**
   * Java-friendly factory for [[InvalidProtocolVersionException]]. The supported reader/writer
   * version sets are `private[delta]` so this must be built in Scala.
   */
  def invalidProtocolVersionError(
      tableNameOrPath: String,
      readerRequiredVersion: Int,
      writerRequiredVersion: Int): Throwable = {
    InvalidProtocolVersionException(
      tableNameOrPath,
      readerRequiredVersion,
      writerRequiredVersion,
      Action.supportedReaderVersionNumbers.toSeq,
      Action.supportedWriterVersionNumbers.toSeq)
  }

  def specifySchemaAtReadTimeException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_SCHEMA_DURING_READ",
      messageParameters = Array.empty
    )
  }

  def readSourceSchemaConflictException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_READ_SOURCE_SCHEMA_CONFLICT",
      messageParameters = Array.empty
    )
  }

  def schemaNotProvidedException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_SCHEMA_NOT_PROVIDED",
      messageParameters = Array.empty)
  }

  def outputModeNotSupportedException(dataSource: String, outputMode: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_OUTPUT_MODE",
      messageParameters = Array(dataSource, outputMode)
    )
  }

  def updateSetColumnNotFoundException(col: String, colList: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MISSING_SET_COLUMN",
      messageParameters = Array(formatColumn(col), formatColumnList(colList)))
  }

  def updateSetConflictException(cols: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONFLICT_SET_COLUMN",
      messageParameters = Array(formatColumnList(cols)))
  }

  def updateNonStructTypeFieldNotSupportedException(col: String, s: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_FIELD_UPDATE_NON_STRUCT",
      messageParameters = Array(s"${formatColumn(col)}", s"$s")
    )
  }

  def truncateTablePartitionNotSupportedException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TRUNCATE_TABLE_PARTITION_NOT_SUPPORTED", messageParameters = Array.empty
    )
  }

  def bloomFilterOnPartitionColumnNotSupportedException(name: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_PARTITION_COLUMN_IN_BLOOM_FILTER",
      messageParameters = Array(name))
  }

  def bloomFilterOnNestedColumnNotSupportedException(name: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_NESTED_COLUMN_IN_BLOOM_FILTER",
      messageParameters = Array(name))
  }

  def bloomFilterOnColumnTypeNotSupportedException(name: String, dataType: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_COLUMN_TYPE_IN_BLOOM_FILTER",
      messageParameters = Array(s"${dataType.catalogString}", name))
  }

  def bloomFilterMultipleConfForSingleColumnException(name: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MULTIPLE_CONF_FOR_SINGLE_COLUMN_IN_BLOOM_FILTER",
      messageParameters = Array(name))
  }

  def bloomFilterCreateOnNonExistingColumnsException(unknownColumns: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_CREATE_BLOOM_FILTER_NON_EXISTING_COL",
      messageParameters = Array(unknownColumns.mkString(", ")))
  }

  def bloomFilterInvalidParameterValueException(message: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_BLOOM_FILTER_INVALID_PARAMETER_VALUE",
      messageParameters = Array(message)
    )
  }

  def bloomFilterDropOnNonIndexedColumnException(name: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_DROP_BLOOM_FILTER_ON_NON_INDEXED_COLUMN",
      messageParameters = Array(name))
  }

  def bloomFilterDropOnNonExistingColumnsException(unknownColumns: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_BLOOM_FILTER_DROP_ON_NON_EXISTING_COLUMNS",
      messageParameters = Array(unknownColumns.mkString(", "))
    )
  }


  def cannotRenamePath(tempPath: String, path: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CANNOT_RENAME_PATH", messageParameters = Array(tempPath, path))
  }

  def cannotSpecifyBothFileListAndPatternString(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_FILE_LIST_AND_PATTERN_STRING_CONFLICT",
      messageParameters = Array.empty)
  }

  def cannotUpdateArrayField(table: String, field: String): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_CANNOT_UPDATE_ARRAY_FIELD",
      messageParameters = Array(table, field, field))
  }

  def cannotUpdateMapField(table: String, field: String): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_CANNOT_UPDATE_MAP_FIELD",
      messageParameters = Array(table, field, field, field))
  }

  def cannotUpdateStructField(table: String, field: String): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_CANNOT_UPDATE_STRUCT_FIELD",
      messageParameters = Array(table, field))
  }

  def cannotUpdateOtherField(tableName: String, dataType: DataType): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_CANNOT_UPDATE_OTHER_FIELD",
      messageParameters = Array(tableName, s"$dataType"))
  }

  def cannotUseDataTypeForPartitionColumnError(field: StructField): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_PARTITION_COLUMN_TYPE",
      messageParameters = Array(s"${field.name}", s"${field.dataType}")
    )
  }

  def unexpectedPartitionSchemaFromUserException(
    catalogPartitionSchema: StructType, userPartitionSchema: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNEXPECTED_PARTITION_SCHEMA_FROM_USER",
      messageParameters = Array(
        formatSchema(catalogPartitionSchema), formatSchema(userPartitionSchema))
    )
  }

  def multipleSourceRowMatchingTargetRowInMergeException(spark: SparkSession): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_MULTIPLE_SOURCE_ROW_MATCHING_TARGET_ROW_IN_MERGE",
      messageParameters = Array(generateDocsLinkOption(spark,
        "/delta-update.html#upsert-into-a-table-using-merge").getOrElse("-"))
    )
  }

  def sourceMaterializationFailedRepeatedlyInMerge: Throwable =
    new DeltaRuntimeException(errorClass = "DELTA_MERGE_MATERIALIZE_SOURCE_FAILED_REPEATEDLY")

  def sourceNotDeterministicInMergeException(spark: SparkSession): Throwable = {
    val docRefer =
      generateDocsLinkOption(spark, "/delta-update.html#operation-semantics")
        .map(link => s" Please refer to $link for more information.")
        .getOrElse("")
    new UnsupportedOperationException(
      s"Cannot perform Merge because the source dataset is not deterministic.$docRefer"
    )
  }

  def mergeConcurrentOperationCachedSourceException(): Throwable =
    new DeltaRuntimeException(errorClass = "DELTA_MERGE_SOURCE_CACHED_DURING_EXECUTION")

  def columnOfTargetTableNotFoundInMergeException(targetCol: String,
      colNames: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_NOT_FOUND_IN_MERGE",
      messageParameters = Array(targetCol, colNames)
    )
  }

  def subqueryNotSupportedException(op: String, cond: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_SUBQUERY",
      messageParameters = Array(op, cond.sql)
    )
  }

  def multiColumnInPredicateNotSupportedException(operation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_MULTI_COL_IN_PREDICATE",
      messageParameters = Array(operation)
    )
  }

  def nestedFieldNotSupported(operation: String, field: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_NESTED_FIELD_IN_OPERATION",
      messageParameters = Array(operation, field)
    )
  }

  def inSubqueryNotSupportedException(operation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_IN_SUBQUERY",
      messageParameters = Array(operation))
  }

  def convertMetastoreMetadataMismatchException(
      tableProperties: Map[String, String],
      deltaConfiguration: Map[String, String]): Throwable = {
    def prettyMap(m: Map[String, String]): String = {
      m.map(e => s"${e._1}=${e._2}").mkString("[", ", ", "]")
    }
    new DeltaAnalysisException(
      errorClass = "DELTA_CONVERT_METASTORE_METADATA_MISMATCH",
      messageParameters = Array(
        prettyMap(tableProperties),
        prettyMap(deltaConfiguration),
        DeltaSQLConf.DELTA_CONVERT_METADATA_CHECK_ENABLED.key)
    )
  }

  def createExternalTableWithoutLogException(
      path: Path, tableName: String, spark: SparkSession): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_EXTERNAL_TABLE_WITHOUT_TXN_LOG",
      messageParameters = Array(
        tableName,
        path.toString,
        new Path(path, "_delta_log").toString,
        generateDocsLinkOption(spark, "/index.html").getOrElse("-")))
  }

  def createExternalTableWithoutSchemaException(
      path: Path, tableName: String, spark: SparkSession): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_EXTERNAL_TABLE_WITHOUT_SCHEMA",
      messageParameters = Array(tableName, path.toString,
        generateDocsLinkOption(spark, "/index.html").getOrElse("-")))
  }

  def createManagedTableWithoutSchemaException(
      tableName: String, spark: SparkSession): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_MANAGED_TABLE_SYNTAX_NO_SCHEMA",
      messageParameters = Array(tableName,
        generateDocsLinkOption(spark, "/index.html").getOrElse("-"))
    )
  }

  def readTableWithoutSchemaException(identifier: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_READ_TABLE_WITHOUT_COLUMNS",
      messageParameters = Array(identifier))
  }

  def createTableWithDifferentSchemaException(
      path: Path,
      specifiedSchema: StructType,
      existingSchema: StructType,
      diffs: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_SCHEME_MISMATCH",
      messageParameters = Array(path.toString,
        specifiedSchema.treeString, existingSchema.treeString,
        diffs.map("\n".r.replaceAllIn(_, "\n  ")).mkString("- ", "\n- ", "")))
  }

  def createTableWithDifferentPartitioningException(
      path: Path,
      specifiedColumns: Seq[String],
      existingColumns: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_WITH_DIFFERENT_PARTITIONING",
      messageParameters = Array(
        path.toString,
        specifiedColumns.mkString(", "),
        existingColumns.mkString(", ")
      )
    )
  }

  def createTableWithDifferentPropertiesException(
      path: Path,
      specifiedProperties: Map[String, String],
      existingProperties: Map[String, String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_WITH_DIFFERENT_PROPERTY",
      messageParameters = Array(path.toString,
        specifiedProperties.toSeq.sorted.map { case (k, v) => s"$k=$v" }.mkString("\n"),
        existingProperties.toSeq.sorted.map { case (k, v) => s"$k=$v" }.mkString("\n"))
    )
  }

  def aggsNotSupportedException(op: String, cond: Expression): Throwable = {
    val condStr = s"(condition = ${cond.sql})"
    new DeltaAnalysisException(
      errorClass = "DELTA_AGGREGATION_NOT_SUPPORTED",
      messageParameters = Array(op, condStr)
    )
  }

  def targetTableFinalSchemaEmptyException(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TARGET_TABLE_FINAL_SCHEMA_EMPTY",
      messageParameters = Array.empty)
  }

  def nonDeterministicNotSupportedException(op: String, cond: Expression): Throwable = {
    val condStr = s"(condition = ${cond.sql})."
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_DETERMINISTIC_FUNCTION_NOT_SUPPORTED",
      messageParameters = Array(op, s"$condStr")
    )
  }

  def noHistoryFound(logPath: Path): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NO_COMMITS_FOUND",
      messageParameters = Array(logPath.toString))
  }

  def noRecreatableHistoryFound(logPath: Path): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NO_RECREATABLE_HISTORY_FOUND",
      messageParameters = Array(s"$logPath"))
  }

  def unsupportedAbsPathAddFile(str: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNSUPPORTED_ABS_PATH_ADD_FILE",
      messageParameters = Array(str)
    )
  }

  case class TimestampEarlierThanCommitRetentionException(
      userTimestamp: java.sql.Timestamp,
      commitTs: java.sql.Timestamp,
      timestampString: String) extends DeltaAnalysisException(
    errorClass = "DELTA_TIMESTAMP_EARLIER_THAN_COMMIT_RETENTION",
    messageParameters = Array(userTimestamp.toString, commitTs.toString, timestampString)
  )

  def timestampGreaterThanLatestCommit(
      userTs: java.sql.Timestamp,
      lastCommitTs: java.sql.Timestamp,
      maximumTsStr: String): Throwable = {
    TemporallyUnstableInputException(userTs, lastCommitTs, maximumTsStr)
  }

  def timestampInvalid(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TIMESTAMP_INVALID",
      messageParameters = Array(s"${expr.sql}")
    )
  }

  def versionInvalid(version: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_VERSION_INVALID",
      messageParameters = Array(s"$version")
    )
  }

  case class TemporallyUnstableInputException(
      userTs: java.sql.Timestamp,
      lastCommitTs: java.sql.Timestamp,
      maximumTsStr: String)
    extends DeltaAnalysisException(
      errorClass = "DELTA_TIMESTAMP_GREATER_THAN_COMMIT",
      messageParameters = Array(s"$userTs", s"$lastCommitTs", maximumTsStr))

  def restoreVersionNotExistException(
      userVersion: Long,
      earliest: Long,
      latest: Long): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_RESTORE_TABLE_VERSION",
      messageParameters = Array(userVersion.toString, earliest.toString, latest.toString))
  }

  def restoreTimestampGreaterThanLatestException(
      userTimestamp: String,
      latestTimestamp: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_RESTORE_TIMESTAMP_GREATER",
      messageParameters = Array(userTimestamp, latestTimestamp)
    )
  }

  def restoreTimestampBeforeEarliestException(
      userTimestamp: String,
      earliestTimestamp: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_RESTORE_TIMESTAMP_EARLIER",
      messageParameters = Array(userTimestamp, earliestTimestamp)
    )
  }

  def timeTravelNotSupportedException: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_TIME_TRAVEL_VIEWS",
      messageParameters = Array.empty
    )
  }

  def multipleTimeTravelSyntaxUsed: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_TIME_TRAVEL_MULTIPLE_FORMATS",
      messageParameters = Array.empty
    )
  }

  def timeTravelBeyondDeletedFileRetentionDurationException(
    deletedFileRetentionDurationHours: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_TIME_TRAVEL_BEYOND_DELETED_FILE_RETENTION_DURATION",
      messageParameters = Array(deletedFileRetentionDurationHours)
    )
  }

  def nonExistentDeltaTable(tableId: DeltaTableIdentifier): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TABLE_NOT_FOUND",
      messageParameters = Array(s"$tableId"))
  }

  def differentDeltaTableReadByStreamingSource(
      newTableId: String, oldTableId: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DIFFERENT_DELTA_TABLE_READ_BY_STREAMING_SOURCE",
      messageParameters = Array(newTableId, oldTableId))
  }

  def nonExistentColumnInSchema(column: String, schema: String): Throwable = {
    new DeltaAnalysisException("DELTA_COLUMN_NOT_FOUND_IN_SCHEMA",
      Array(column, schema))
  }

  def noRelationTable(tableIdent: Identifier): Throwable = {
    new DeltaNoSuchTableException(
      errorClass = "DELTA_NO_RELATION_TABLE",
      errorMessageParameters = Array(s"${tableIdent.quoted}"))
  }

  def provideOneOfInTimeTravel: Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_ONEOF_IN_TIMETRAVEL", messageParameters = Array.empty)
  }

  def emptyCalendarInterval: Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_CALENDAR_INTERVAL_EMPTY",
      messageParameters = Array.empty
    )
  }

  def unexpectedPartialScan(path: Path): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNEXPECTED_PARTIAL_SCAN",
      messageParameters = Array(s"$path")
    )
  }

  def deltaLogAlreadyExistsException(path: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_LOG_ALREADY_EXISTS",
      messageParameters = Array(path)
    )
  }

  def missingProviderForConvertException(path: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MISSING_PROVIDER_FOR_CONVERT",
      messageParameters = Array(path))
  }

  def convertNonParquetTablesException(ident: TableIdentifier, sourceName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONVERT_NON_PARQUET_TABLE",
      messageParameters = Array(sourceName, ident.toString)
    )
  }

  def unexpectedPartitionColumnFromFileNameException(
      path: String, parsedCol: String, expectedCol: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNEXPECTED_PARTITION_COLUMN_FROM_FILE_NAME",
      messageParameters = Array(
        formatColumn(expectedCol),
        formatColumn(parsedCol),
        path)
      )
  }

  def unexpectedNumPartitionColumnsFromFileNameException(
      path: String, parsedCols: Seq[String], expectedCols: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNEXPECTED_NUM_PARTITION_COLUMNS_FROM_FILE_NAME",
      messageParameters = Array(
        expectedCols.size.toString,
        formatColumnList(expectedCols),
        parsedCols.size.toString,
        formatColumnList(parsedCols),
        path)
    )
  }

  def castPartitionValueException(partitionValue: String, dataType: DataType): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_FAILED_CAST_PARTITION_VALUE",
      messageParameters = Array(partitionValue, dataType.toString))
  }

  def emptyDirectoryException(directory: String): Throwable = {
    new DeltaFileNotFoundException(
      errorClass = "DELTA_EMPTY_DIRECTORY",
      messageParameters = Array(directory)
    )
  }

  def alterTableSetLocationSchemaMismatchException(
      original: StructType, destination: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_SET_LOCATION_SCHEMA_MISMATCH",
      messageParameters = Array(formatSchema(original), formatSchema(destination),
        DeltaSQLConf.DELTA_ALTER_LOCATION_BYPASS_SCHEMA_CHECK.key))
  }

  def sparkSessionNotSetException(): Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_SPARK_SESSION_NOT_SET")
  }

  def setLocationNotSupportedOnPathIdentifiers(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_SET_LOCATION_ON_PATH_IDENTIFIER",
      messageParameters = Array.empty)
  }

  def useSetLocation(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_CHANGE_LOCATION",
      messageParameters = Array.empty
    )
  }

  def cannotSetLocationMultipleTimes(locations : Seq[String]) : Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_CANNOT_SET_LOCATION_MULTIPLE_TIMES",
      messageParameters = Array(locations.mkString(", "))
    )
  }

  def cannotReplaceMissingTableException(itableIdentifier: Identifier): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_REPLACE_MISSING_TABLE",
      messageParameters = Array(itableIdentifier.toString))
  }

  def cannotCreateLogPathException(logPath: String, cause: Throwable = null): Throwable = {
    new DeltaIOException(
      errorClass = "DELTA_CANNOT_CREATE_LOG_PATH",
      messageParameters = Array(logPath),
      cause = cause)
  }

  def cannotChangeProvider(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_CHANGE_PROVIDER",
      messageParameters = Array.empty
    )
  }

  def describeViewHistory: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_DESCRIBE_VIEW_HISTORY",
      messageParameters = Array.empty
    )
  }

  def viewNotSupported(operationName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_OPERATION_ON_VIEW_NOT_ALLOWED",
      messageParameters = Array(operationName)
    )
  }

  def postCommitHookFailedException(
      failedHook: PostCommitHook,
      failedOnCommitVersion: Long,
      extraErrorMessage: String,
      error: Throwable): Throwable = {
    var errorMessage = ""
    if (extraErrorMessage != null && extraErrorMessage.nonEmpty) {
      errorMessage += s": $extraErrorMessage"
    }
    val ex = new DeltaRuntimeException(
      errorClass = "DELTA_POST_COMMIT_HOOK_FAILED",
      messageParameters = Array(s"$failedOnCommitVersion", failedHook.name, errorMessage)
    )
    ex.initCause(error)
    ex
  }

  private def unsupportedModeException(modeName: String, supportedModes: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_MODE_NOT_SUPPORTED",
      messageParameters = Array(modeName, supportedModes))
  }

  def unsupportedColumnMappingModeException(modeName: String): Throwable = {
    val supportedColumnMappingModes =
      DeltaColumnMapping.supportedModes.map(_.name).toSeq.mkString(", ")
    unsupportedModeException(modeName, supportedColumnMappingModes)
  }

  def unsupportedGenerateModeException(modeName: String): Throwable = {
    val supportedGenerateCommandModes =
      DeltaGenerateCommand.modeNameToGenerationFunc.keys.toSeq.mkString(", ")
    unsupportedModeException(modeName, supportedGenerateCommandModes)
  }

  def illegalUsageException(option: String, operation: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_ILLEGAL_USAGE",
      messageParameters = Array(option, operation))
  }

  def foundMapTypeColumnException(key: String, value: String, schema: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_FOUND_MAP_TYPE_COLUMN",
      messageParameters = Array(key, value, dataTypeToString(schema))
    )
  }
  def columnNotInSchemaException(column: String, schema: DataType): Throwable = {
    nonExistentColumnInSchema(column, dataTypeToString(schema))
  }

  def metadataAbsentException(): Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_METADATA_ABSENT",
      messageParameters = Array.empty)
  }

  def metadataAbsentForExistingCatalogTable(tableName: String, tablePath: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_METADATA_ABSENT_EXISTING_CATALOG_TABLE",
      messageParameters = Array(tableName, tablePath, tableName))
  }

  def deltaCannotVacuumLite(): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CANNOT_VACUUM_LITE")
  }

  def vacuumRetentionPeriodNegative(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_VACUUM_RETENTION_PERIOD_NEGATIVE")
  }

  def vacuumRetentionPeriodTooShort(configuredRetentionHours: Long): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_VACUUM_RETENTION_PERIOD_TOO_SHORT",
      messageParameters = Array(configuredRetentionHours.toString))
  }

  def updateSchemaMismatchExpression(from: StructType, to: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UPDATE_SCHEMA_MISMATCH_EXPRESSION",
      messageParameters = Array(from.catalogString, to.catalogString)
    )
  }

  def extractReferencesFieldNotFound(field: String, exception: Throwable): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_EXTRACT_REFERENCES_FIELD_NOT_FOUND",
      messageParameters = Array(field),
      cause = exception)
  }

  def addFilePartitioningMismatchException(
    addFilePartitions: Seq[String],
    metadataPartitions: Seq[String]): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_INVALID_PARTITIONING_SCHEMA",
      messageParameters = Array(s"${DeltaErrors.formatColumnList(metadataPartitions)}",
        s"${DeltaErrors.formatColumnList(addFilePartitions)}",
        s"${DeltaSQLConf.DELTA_COMMIT_VALIDATION_ENABLED.key}")
    )
  }

  def concurrentModificationExceptionMsg(
      sparkConf: SparkConf,
      baseMessage: String,
      commit: Option[CommitInfo]): String = {
    baseMessage +
      commit.map(ci => s"\nConflicting commit: ${JsonUtils.toJson(ci)}").getOrElse("") +
      s"\nRefer to " +
      s"${DeltaErrors.generateDocsLink(sparkConf, "/concurrency-control.html")} " +
      "for more details."
  }

  def ignoreStreamingUpdatesAndDeletesWarning(spark: SparkSession): String = {
    val docPage =
      generateDocsLinkOption(spark, "/delta-streaming.html#ignoring-updates-and-deletes")
        .map(link => s" Refer to $link for details.")
        .getOrElse("")
    s"""WARNING: The 'ignoreFileDeletion' option is deprecated. Switch to using one of
       |'ignoreDeletes' or 'ignoreChanges'.$docPage
         """.stripMargin
  }

  def configureSparkSessionWithExtensionAndCatalog(
      originalException: Option[Throwable]): Throwable = {
    val catalogImplConfig = SQLConf.V2_SESSION_CATALOG_IMPLEMENTATION.key
    new DeltaAnalysisException(
      errorClass = "DELTA_CONFIGURE_SPARK_SESSION_WITH_EXTENSION_AND_CATALOG",
      messageParameters = Array("io.delta.sql.DeltaSparkSessionExtension",
        catalogImplConfig, "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "io.delta.sql.DeltaSparkSessionExtension",
        catalogImplConfig, "org.apache.spark.sql.delta.catalog.DeltaCatalog"),
      cause = originalException)
  }

  def deltaV2TransactionCatalogMismatch(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTAV2_TRANSACTIONS_INCONSISTENT_CONFIG.CATALOG_MISMATCH",
      messageParameters = Array.empty)
  }

  def deltaV2TransactionsRequireV2Connector(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTAV2_TRANSACTIONS_INCONSISTENT_CONFIG.REQUIRES_V2_CONNECTOR",
      messageParameters = Array.empty)
  }

  def deltaV2TransactionMixedCatalogRegistrations(
      firstTable: String,
      secondTable: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_V2_TRANSACTION_MIXED_CATALOG_REGISTRATIONS",
      messageParameters = Array(firstTable, secondTable))
  }

  def deltaV2TransactionMixedTableAccess(tablePath: Path): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_V2_TRANSACTION_MIXED_TABLE_ACCESS",
      messageParameters = Array(tablePath.toString))
  }

  /**
   * A step of the plan to read a V2 table cannot run, for example a Kernel plan node with a
   * missing field, an unknown operator or a wrong number of inputs. `step` is a fixed name, written
   * at the throw site, of the plan element that failed, such as `ValuesNode.rows`; it is the only
   * message parameter, so no internal text reaches the user. `detail` describes the failure for
   * debugging: it is logged here, with `cause`, and is not part of the returned exception, which
   * keeps `cause` as its cause. The returned exception is an [[IllegalArgumentException]], as
   * thrown at these sites before, so callers that catch that type still work.
   */
  def deltaV2InvalidReadPlan(
      step: String,
      detail: String,
      cause: Throwable): DeltaIllegalArgumentException = {
    logInvalidReadPlan(step, detail, cause)
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_V2_INTERNAL_ERROR.INVALID_READ_PLAN",
      messageParameters = Array(step),
      cause = cause)
  }

  def deltaV2InvalidReadPlan(step: String, detail: String): DeltaIllegalArgumentException =
    deltaV2InvalidReadPlan(step, detail, cause = null)

  /** Like [[deltaV2InvalidReadPlan]], for a site that threw an [[IllegalStateException]]. */
  def deltaV2InvalidReadPlanState(
      step: String,
      detail: String,
      cause: Throwable): DeltaIllegalStateException = {
    logInvalidReadPlan(step, detail, cause)
    new DeltaIllegalStateException(
      errorClass = "DELTA_V2_INTERNAL_ERROR.INVALID_READ_PLAN",
      messageParameters = Array(step),
      cause = cause)
  }

  def deltaV2InvalidReadPlanState(step: String, detail: String): DeltaIllegalStateException =
    deltaV2InvalidReadPlanState(step, detail, cause = null)

  /**
   * Like [[deltaV2InvalidReadPlan]], for a plan element that the V2 connector does not run, such
   * as an operator that this version cannot run. The returned exception is an
   * [[UnsupportedOperationException]], as thrown at these sites before.
   */
  def deltaV2UnrunnableReadPlanStep(
      step: String,
      detail: String): DeltaUnsupportedOperationException = {
    logInvalidReadPlan(step, detail, cause = null)
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_V2_INTERNAL_ERROR.INVALID_READ_PLAN",
      messageParameters = Array(step))
  }

  /**
   * The snapshot that the V2 connector loaded for a read is missing or is not a V2 snapshot.
   * Like [[deltaV2InvalidReadPlan]], the message has no internal text: `detail` is only logged.
   */
  def deltaV2InvalidSnapshot(detail: String): DeltaIllegalStateException = {
    logWarning(log"Delta V2 snapshot is not valid: ${MDC(DeltaLogKeys.ERROR, detail)}")
    new DeltaIllegalStateException(errorClass = "DELTA_V2_INTERNAL_ERROR.INVALID_SNAPSHOT")
  }

  /** Logs the detail of `DELTA_V2_INTERNAL_ERROR.INVALID_READ_PLAN`, which the message omits. */
  private def logInvalidReadPlan(step: String, detail: String, cause: Throwable): Unit = {
    logWarning(log"Delta V2 read plan step ${MDC(DeltaLogKeys.OP_NAME, step)} cannot run: " +
      log"${MDC(DeltaLogKeys.ERROR, detail)}", cause)
  }

  def duplicateColumnsOnUpdateTable(originalException: Throwable): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_DUPLICATE_COLUMNS_ON_UPDATE_TABLE",
      messageParameters = Array(originalException.getMessage),
      cause = Some(originalException))
  }

  def maxCommitRetriesExceededException(
      attemptNumber: Int,
      attemptVersion: Long,
      initAttemptVersion: Long,
      numActions: Int,
      totalCommitAttemptTime: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MAX_COMMIT_RETRIES_EXCEEDED",
      messageParameters = Array(s"$attemptNumber", s"$initAttemptVersion", s"$attemptVersion",
        s"$numActions", s"$totalCommitAttemptTime"))
  }

  def generatedColumnsReferToWrongColumns(e: AnalysisException): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_GENERATED_COLUMN_REFERENCES", Array.empty, cause = Some(e))
  }

  def generatedColumnsUpdateColumnType(current: StructField, update: StructField): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_GENERATED_COLUMN_UPDATE_TYPE_MISMATCH",
      messageParameters = Array(
        s"${current.name}",
        s"${current.dataType.sql}",
        s"${update.dataType.sql}"
      )
    )
  }

  def generatedColumnsUDF(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UDF_IN_GENERATED_COLUMN",
      messageParameters = Array(s"${expr.sql}"))
  }

  def generatedColumnsNonDeterministicExpression(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_DETERMINISTIC_EXPRESSION_IN_GENERATED_COLUMN",
      messageParameters = Array(s"${expr.sql}"))
  }

  def generatedColumnsAggregateExpression(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_AGGREGATE_IN_GENERATED_COLUMN",
      messageParameters = Array(expr.sql.toString)
    )
  }

  def generatedColumnsUnsupportedExpression(expr: Expression): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_EXPRESSION_GENERATED_COLUMN",
      messageParameters = Array(s"${expr.sql}")
    )
  }

  def generatedColumnsUnsupportedType(dt: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_DATA_TYPE_IN_GENERATED_COLUMN",
      messageParameters = Array(s"${dt.sql}")
    )
  }

  def generatedColumnsExprTypeMismatch(
      column: String,
      columnType: DataType,
      exprType: DataType): Throwable = {
    val exprTypeSql = exprType.sql
    val columnTypeSql = columnType.sql
    val (exprTypeString, columnTypeString) = if (exprTypeSql == columnTypeSql) {
      // We need to add some more information for the error message to be useful.
      (exprType.json, columnType.json)
    } else {
      (exprTypeSql, columnTypeSql)
    }
    new DeltaAnalysisException(
      errorClass = "DELTA_GENERATED_COLUMNS_EXPR_TYPE_MISMATCH",
      messageParameters = Array(column, exprTypeString, columnTypeString)
    )
  }

  def generatedColumnsDataTypeMismatch(
      columnPath: Seq[String],
      columnType: DataType,
      dataType: DataType,
      generatedColumns: Map[String, String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_GENERATED_COLUMNS_DATA_TYPE_MISMATCH",
      messageParameters = Array(
        SchemaUtils.prettyFieldName(columnPath),
        columnType.sql,
        dataType.sql,
        generatedColumns.mkString("\n"))
    )
  }

  def constraintDataTypeMismatch(
      columnPath: Seq[String],
      columnType: DataType,
      dataType: DataType,
      constraints: Map[String, String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONSTRAINT_DATA_TYPE_MISMATCH",
      messageParameters = Array(
        SchemaUtils.prettyFieldName(columnPath),
        columnType.sql,
        dataType.sql,
        constraints.mkString("\n"))
    )
  }

  def expressionsNotFoundInGeneratedColumn(column: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_EXPRESSIONS_NOT_FOUND_IN_GENERATED_COLUMN",
      messageParameters = Array(column)
    )
  }

  def cannotChangeDataType(
      violation: DataTypeChangeViolation): DeltaCannotChangeDataTypeException = {
    new DeltaCannotChangeDataTypeException(violation)
  }

  def ambiguousDataTypeChange(column: String, from: StructType, to: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_AMBIGUOUS_DATA_TYPE_CHANGE",
      messageParameters = Array(column, from.toDDL, to.toDDL)
    )
  }

  def unsupportedDataTypes(
      unsupportedDataType: UnsupportedDataTypeInfo,
      moreUnsupportedDataTypes: UnsupportedDataTypeInfo*): Throwable = {
    val prettyMessage = (unsupportedDataType +: moreUnsupportedDataTypes)
      .map(dt => s"${dt.column}: ${dt.dataType}")
      .mkString("[", ", ", "]")
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_DATA_TYPES",
      messageParameters = Array(prettyMessage, DeltaSQLConf.DELTA_SCHEMA_TYPE_CHECK.key)
    )
  }

  def tableAlreadyExists(table: CatalogTable): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TABLE_ALREADY_EXISTS",
      messageParameters = Array(s"${table.identifier.quotedString}")
    )
  }

  def tableLocationMismatch(table: CatalogTable, existingTable: CatalogTable): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_TABLE_LOCATION_MISMATCH",
      messageParameters = Array(
        s"${table.identifier.quotedString}",
        s"`${existingTable.location}`",
        s"`${table.location}`")
    )
  }

  def nonSinglePartNamespaceForCatalog(ident: String): Throwable = {
    new DeltaNoSuchTableException(
      errorClass = "DELTA_NON_SINGLE_PART_NAMESPACE_FOR_CATALOG",
      errorMessageParameters = Array(ident))
  }

  def indexLargerThanStruct(pos: Int, column: StructField, len: Int): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INDEX_LARGER_THAN_STRUCT",
      messageParameters = Array(s"$pos", s"$column", s"$len")
    )
  }

  def indexLargerOrEqualThanStruct(pos: Int, len: Int): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INDEX_LARGER_OR_EQUAL_THAN_STRUCT",
      messageParameters = Array(s"$pos", s"$len")
    )
  }

  def invalidV1TableCall(callVersion: String, tableVersion: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_INVALID_V1_TABLE_CALL",
      messageParameters = Array(callVersion, tableVersion)
    )
  }

  def cannotGenerateUpdateExpressions(): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_CANNOT_GENERATE_UPDATE_EXPRESSIONS",
      messageParameters = Array.empty
    )
  }

  def unrecognizedInvariant(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNRECOGNIZED_INVARIANT",
      messageParameters = Array.empty
    )
  }

  def unrecognizedColumnChange(otherClass: String) : Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNRECOGNIZED_COLUMN_CHANGE",
      messageParameters = Array(otherClass)
    )
  }

  def notNullColumnNotFoundInStruct(struct: String): Throwable = {
    new DeltaIndexOutOfBoundsException(
      errorClass = "DELTA_NOT_NULL_COLUMN_NOT_FOUND_IN_STRUCT",
      messageParameters = Array(struct)
    )
  }

  def unSupportedInvariantNonStructType: Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNSUPPORTED_INVARIANT_NON_STRUCT",
      messageParameters = Array.empty
    )
  }

  def cannotResolveColumn(fieldName: String, schema: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CANNOT_RESOLVE_COLUMN",
      messageParameters = Array(fieldName, schema.treeString)
    )
  }

  def unsupportedTruncateSampleTables: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_TRUNCATE_SAMPLE_TABLES",
      messageParameters = Array.empty
    )
  }

  def unrecognizedFileAction(otherAction: String, otherClass: String) : Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_UNRECOGNIZED_FILE_ACTION",
      messageParameters = Array(otherAction, otherClass)
    )
  }

  def operationOnTempViewWithGenerateColsNotSupported(op: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_OPERATION_ON_TEMP_VIEW_WITH_GENERATED_COLS_NOT_SUPPORTED",
      messageParameters = Array(op, op))
  }

  def cannotModifyTableProperty(prop: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_CANNOT_MODIFY_TABLE_PROPERTY",
      messageParameters = Array(prop))
  }

  /**
   * We have plans to support more column mapping modes, but they are not implemented yet,
   * so we error for now to be forward compatible with tables created in the future.
   */
  def unsupportedColumnMappingMode(mode: String): Throwable =
    new ColumnMappingUnsupportedException(s"The column mapping mode `$mode` is " +
      s"not supported for this Delta version. Please upgrade if you want to use this mode.")

  def missingColumnId(mode: DeltaColumnMappingMode, field: String): Throwable = {
    ColumnMappingException(s"Missing column ID in column mapping mode `${mode.name}`" +
      s" in the field: $field", mode)
  }

  def missingPhysicalName(mode: DeltaColumnMappingMode, field: String): Throwable =
    ColumnMappingException(s"Missing physical name in column mapping mode `${mode.name}`" +
      s" in the field: $field", mode)

  def duplicatedColumnId(
      mode: DeltaColumnMappingMode,
      id: Long,
      schema: StructType): Throwable = {
    ColumnMappingException(
      s"Found duplicated column id `$id` in column mapping mode `${mode.name}` \n" +
      s"schema: \n ${schema.prettyJson}", mode
    )
  }

  def duplicatedPhysicalName(
      mode: DeltaColumnMappingMode,
      physicalName: String,
      schema: StructType): Throwable = {
    ColumnMappingException(
      s"Found duplicated physical name `$physicalName` in column mapping mode `${mode.name}` \n\t" +
      s"schema: \n ${schema.prettyJson}", mode
    )
  }

  def maxColumnIdNotSet: Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_MAPPING_MAX_COLUMN_ID_NOT_SET",
      messageParameters = Array(DeltaConfigs.COLUMN_MAPPING_MAX_ID.key)
    )
  }

  def adaptiveMetadataRequiresColumnMappingIdMode(
      featureName: String, actualMode: String): Throwable = {
    val key = DeltaConfigs.COLUMN_MAPPING_MODE.key
    new DeltaAnalysisException(
      errorClass = "DELTA_ADAPTIVE_METADATA_REQUIRES_COLUMN_MAPPING_ID_MODE",
      // Template order: <feature>, <prop>, <mode>, <prop>.
      messageParameters = Array(featureName, key, actualMode, key)
    )
  }

  def adaptiveMetadataRequiresDependentFeatureEnabled(
      featureName: String, propertyKey: String, actualValue: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADAPTIVE_METADATA_REQUIRES_DEPENDENT_FEATURE_ENABLED",
      // Template order: <feature>, <prop>, <value>, <prop>.
      messageParameters = Array(featureName, propertyKey, actualValue, propertyKey)
    )
  }

  def adaptiveMetadataNotEnabled(featureName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADAPTIVE_METADATA_NOT_ENABLED",
      messageParameters = Array(featureName)
    )
  }

  def adaptiveMetadataUpgradeNotSupported(featureName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ADAPTIVE_METADATA_UPGRADE_NOT_SUPPORTED",
      messageParameters = Array(featureName)
    )
  }

  def adaptiveMetadataInlineDeletionVectorDisallowed(featureName: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_ADAPTIVE_METADATA_INLINE_DELETION_VECTOR_DISALLOWED",
      messageParameters = Array(featureName))
  }

  def maxColumnIdNotSetCorrectly(tableMax: Long, fieldMax: Long): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_MAPPING_MAX_COLUMN_ID_NOT_SET_CORRECTLY",
      messageParameters = Array(
        DeltaConfigs.COLUMN_MAPPING_MAX_ID.key, tableMax.toString, fieldMax.toString)
    )
  }

  def changeColumnMappingModeNotSupported(oldMode: String, newMode: String): Throwable = {
    new DeltaColumnMappingUnsupportedException(
      errorClass = "DELTA_UNSUPPORTED_COLUMN_MAPPING_MODE_CHANGE",
      messageParameters = Array(oldMode, newMode))
  }

  def enablingColumnMappingDisallowedWhenColumnMappingMetadataAlreadyExists(): Throwable = {
    new DeltaColumnMappingUnsupportedException(
      errorClass =
        "DELTA_ENABLING_COLUMN_MAPPING_DISALLOWED_WHEN_COLUMN_MAPPING_METADATA_ALREADY_EXISTS")
  }

  def generateManifestWithColumnMappingNotSupported: Throwable = {
    new DeltaColumnMappingUnsupportedException(
      errorClass = "DELTA_UNSUPPORTED_MANIFEST_GENERATION_WITH_COLUMN_MAPPING")
  }

  def convertToDeltaNoPartitionFound(tableName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONVERSION_NO_PARTITION_FOUND",
      messageParameters = Array(tableName)
    )
  }

  def convertToDeltaWithColumnMappingNotSupported(mode: DeltaColumnMappingMode): Throwable = {
    new DeltaColumnMappingUnsupportedException(
      errorClass = "DELTA_CONVERSION_UNSUPPORTED_COLUMN_MAPPING",
      messageParameters = Array(
        DeltaConfigs.COLUMN_MAPPING_MODE.defaultTablePropertyKey,
        mode.name))
  }

  /**
   * Returns the error class (either `mainErrorClass` or `mainErrorClass.<subClass>`) and message
   * parameters for the "enable Column Mapping" advice. When `suggestUpgrade` is false the advice is
   * omitted and the bare `mainErrorClass` is returned.
   */
  protected def withColumnMappingAdviceSubClass(
      mainErrorClass: String, suggestUpgrade: Boolean): (String, Array[String]) = {
    if (!suggestUpgrade) {
      return (mainErrorClass, Array.empty[String])
    }
    val readerVersion = ColumnMappingTableFeature.minProtocolVersion.minReaderVersion
    val writerVersion = ColumnMappingTableFeature.minProtocolVersion.minWriterVersion
    (s"$mainErrorClass.ENABLE_COLUMN_MAPPING",
      Array(readerVersion.toString, writerVersion.toString))
  }

  def columnRenameNotSupported: Throwable = {
    val (errorClass, params) =
      withColumnMappingAdviceSubClass("DELTA_UNSUPPORTED_RENAME_COLUMN", suggestUpgrade = true)
    new DeltaAnalysisException(errorClass, params)
  }

  def dropColumnNotSupported(suggestUpgrade: Boolean): Throwable = {
    val (errorClass, params) =
      withColumnMappingAdviceSubClass("DELTA_UNSUPPORTED_DROP_COLUMN", suggestUpgrade)
    new DeltaAnalysisException(errorClass, params)
  }

  def dropNestedColumnsFromNonStructTypeException(struct : DataType) : Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_DROP_NESTED_COLUMN_FROM_NON_STRUCT_TYPE",
      messageParameters = Array(s"$struct")
    )
  }

  def dropPartitionColumnNotSupported(droppingPartCols: Seq[String]): Throwable = {
    new DeltaAnalysisException("DELTA_UNSUPPORTED_DROP_PARTITION_COLUMN",
      Array(droppingPartCols.mkString(",")))
  }

  def schemaChangeDuringMappingModeChangeNotSupported(
      oldSchema: StructType,
      newSchema: StructType): Throwable =
    new DeltaColumnMappingUnsupportedException(
      errorClass = "DELTA_UNSUPPORTED_COLUMN_MAPPING_SCHEMA_CHANGE",
      messageParameters = Array(
        formatSchema(oldSchema),
        formatSchema(newSchema)))

  def foundInvalidCharsInColumnNames(invalidColumnNames: Seq[String]): Throwable =
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_CHARACTERS_IN_COLUMN_NAMES",
      messageParameters = Array(invalidColumnNames.mkString(", ")))

  def foundInvalidColumnNamesWhenRemovingColumnMapping(columnNames: Seq[String])
    : Throwable =
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_COLUMN_NAMES_WHEN_REMOVING_COLUMN_MAPPING",
      messageParameters = Array(columnNames.mkString(", ")))

  def foundViolatingConstraintsForColumnChange(
      columnName: String,
      constraints: Map[String, String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CONSTRAINT_DEPENDENT_COLUMN_CHANGE",
      messageParameters = Array(columnName, constraints.mkString("\n"))
    )
  }

  def foundViolatingGeneratedColumnsForColumnChange(
      columnName: String,
      generatedColumns: Map[String, String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_GENERATED_COLUMNS_DEPENDENT_COLUMN_CHANGE",
      messageParameters = Array(columnName, generatedColumns.mkString("\n"))
    )
  }

  def missingColumnsInInsertInto(column: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INSERT_COLUMN_MISMATCH",
      messageParameters = Array(column))
  }

  def schemaNotConsistentWithTarget(tableSchema: String, targetAttr: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_SCHEMA_NOT_CONSISTENT_WITH_TARGET",
      messageParameters = Array(tableSchema, targetAttr)
    )
  }

  def logStoreConfConflicts(classConf: Seq[(String, String)],
      schemeConf: Seq[(String, String)]): Throwable = {
    val classConfStr = classConf.map(_._1).mkString(", ")
    val schemeConfStr = schemeConf.map(_._1).mkString(", ")
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_LOGSTORE_CONF",
      messageParameters = Array(classConfStr, schemeConfStr)
    )
  }

  def inconsistentLogStoreConfs(setKeys: Seq[(String, String)]): Throwable = {
    val setKeyStr = setKeys.map(_.productIterator.mkString(" = ")).mkString(", ")
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INCONSISTENT_LOGSTORE_CONFS",
      messageParameters = Array(setKeyStr)
    )
  }

  def ambiguousPathsInCreateTableException(identifier: String, location: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_AMBIGUOUS_PATHS_IN_CREATE_TABLE",
      messageParameters = Array(identifier, location,
        DeltaSQLConf.DELTA_LEGACY_ALLOW_AMBIGUOUS_PATHS.key))
  }

  def concurrentWriteException(
      conflictingCommit: Option[CommitInfo]): io.delta.exceptions.ConcurrentWriteException = {
    new io.delta.exceptions.ConcurrentWriteException(
      Array(
        conflictingCommit.map(ci => s"\nConflicting commit: ${JsonUtils.toJson(ci)}").getOrElse(""),
        DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html"))
    )
  }

  def fullAMTWriteFailedWithConflict(
      conflictingCommitVersion: Long): FullAMTWriteFailedWithConflict =
    new FullAMTWriteFailedWithConflict(conflictingCommitVersion)

  def concurrentAMTCheckpointLandedException(
      latestManifestCommitVersion: Long,
      latestContentRootVersion: Long): ConcurrentAMTCheckpointLandedException =
    new ConcurrentAMTCheckpointLandedException(
      latestManifestCommitVersion, latestContentRootVersion)

  def metadataChangedException(
      table: String,
      conflictingCommit: Option[CommitInfo]): io.delta.exceptions.MetadataChangedException = {
    new io.delta.exceptions.MetadataChangedException(
      Array(
        table,
        conflictingCommit.map(ci => s"\nConflicting commit: ${JsonUtils.toJson(ci)}").getOrElse(""),
        DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html"))
    )
  }

  def protocolPropNotIntException(key: String, value: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_PROTOCOL_PROPERTY_NOT_INT",
      Array(key, value))
  }

  def protocolChangedException(
      conflictingCommit: Option[CommitInfo]): io.delta.exceptions.ProtocolChangedException = {
    val docLink = DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html")
    conflictingCommit match {
      case Some(ci) if ci.version.getOrElse(-1L) == 0 =>
        io.delta.exceptions.ProtocolChangedException(
          "WRITE_TO_EMPTY_DIRECTORY", Array(docLink, JsonUtils.toJson(ci)))
      case Some(ci) =>
        io.delta.exceptions.ProtocolChangedException(
          "CONFLICTING_COMMIT", Array(docLink, JsonUtils.toJson(ci)))
      case None =>
        new io.delta.exceptions.ProtocolChangedException(Array(docLink))
    }
  }

  def unsupportedReaderTableFeaturesInTableException(
    tableNameOrPath: String,
    unsupported: Iterable[String]): DeltaUnsupportedTableFeatureException = {
    new DeltaUnsupportedTableFeatureException(
      errorClass = "DELTA_UNSUPPORTED_FEATURES_FOR_READ",
      tableNameOrPath = tableNameOrPath,
      unsupported = unsupported)
  }

  def unsupportedWriterTableFeaturesInTableException(
    tableNameOrPath: String,
    unsupported: Iterable[String]): DeltaUnsupportedTableFeatureException = {
    new DeltaUnsupportedTableFeatureException(
      errorClass = "DELTA_UNSUPPORTED_FEATURES_FOR_WRITE",
      tableNameOrPath = tableNameOrPath,
      unsupported = unsupported)
  }

  def unsupportedTableFeatureConfigsException(
      configs: Iterable[String]): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_UNSUPPORTED_FEATURES_IN_CONFIG",
      messageParameters = Array(configs.mkString(", ")))
  }

  def unsupportedTableFeatureStatusException(
      feature: String,
      status: String): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_UNSUPPORTED_FEATURE_STATUS",
      messageParameters = Array(feature, status))
  }

  def tableFeatureReadRequiresWriteException(
      requiredWriterVersion: Int): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_READ_FEATURE_PROTOCOL_REQUIRES_WRITE",
      messageParameters = Array(
        requiredWriterVersion.toString,
        generateDocsLinkOption(SparkSession.active, "/index.html").getOrElse("-")))
  }

  def tableFeatureRequiresHigherReaderProtocolVersion(
      feature: String,
      currentVersion: Int,
      requiredVersion: Int): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_REQUIRES_HIGHER_READER_VERSION",
      messageParameters = Array(
        feature,
        currentVersion.toString,
        requiredVersion.toString,
        generateDocsLinkOption(SparkSession.active, "/index.html").getOrElse("-")))
  }

  def tableFeatureRequiresHigherWriterProtocolVersion(
      feature: String,
      currentVersion: Int,
      requiredVersion: Int): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_REQUIRES_HIGHER_WRITER_VERSION",
      messageParameters = Array(
        feature,
        currentVersion.toString,
        requiredVersion.toString,
        generateDocsLinkOption(SparkSession.active, "/index.html").getOrElse("-")))
  }

  def tableFeatureMismatchException(features: Iterable[String]): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURES_PROTOCOL_METADATA_MISMATCH",
      messageParameters = Array(features.mkString(", ")))
  }

  def tableFeaturesRequireManualEnablementException(
      unsupportedFeatures: Iterable[TableFeature],
      supportedFeatures: Iterable[TableFeature]): Throwable = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURES_REQUIRE_MANUAL_ENABLEMENT",
      messageParameters = Array(
        unsupportedFeatures.map(_.name).toSeq.sorted.mkString(", "),
        supportedFeatures.map(_.name).toSeq.sorted.mkString(", ")))
  }

  /**
   * Thrown when a transaction makes a table support both `feature1` and `feature2`, while Delta
   * declares these features as incompatible.
   */
  def incompatibleTableFeatures(
      tableName: String,
      feature1: String,
      feature2: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_INCOMPATIBLE_TABLE_FEATURES",
      messageParameters = Array(tableName, feature1, feature2))
  }

  case class LogRetentionConfig(key: String, value: String, truncateHistoryRetention: String)

  private def logRetentionConfig(metadata: Metadata): LogRetentionConfig = {
    val logRetention = DeltaConfigs.LOG_RETENTION
    val truncateHistoryRetention = DeltaConfigs.TABLE_FEATURE_DROP_TRUNCATE_HISTORY_LOG_RETENTION
    LogRetentionConfig(
      logRetention.key,
      logRetention.fromMetaData(metadata).toString,
      truncateHistoryRetention.fromMetaData(metadata).toString)
  }

  def dropTableFeatureHistoricalVersionsExist(
      feature: String,
      metadata: Metadata): DeltaTableFeatureException = {
    val config = logRetentionConfig(metadata)
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_HISTORICAL_VERSIONS_EXIST",
      messageParameters = Array(feature, config.key, config.value, config.truncateHistoryRetention)
    )
  }

  def dropTableFeatureWaitForRetentionPeriod(
      feature: String,
      metadata: Metadata): DeltaTableFeatureException = {
    val config = logRetentionConfig(metadata)
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_WAIT_FOR_RETENTION_PERIOD",
      messageParameters = Array(feature, config.key, config.value, config.truncateHistoryRetention)
    )
  }

  def dropCheckpointProtectionWaitForRetentionPeriod(
      metadata: Metadata): DeltaTableFeatureException = {
    val config = logRetentionConfig(metadata)
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_CHECKPOINT_PROTECTION_WAIT_FOR_RETENTION_PERIOD",
      messageParameters = Array(config.truncateHistoryRetention))
  }

  def tableFeatureDropHistoryTruncationNotAllowed(): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_HISTORY_TRUNCATION_NOT_ALLOWED",
      messageParameters = Array.empty)
  }

  def dropTableFeatureNonRemovableFeature(feature: String): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_NONREMOVABLE_FEATURE",
      messageParameters = Array(feature))
  }

  def dropTableFeatureFailedBecauseOfDependentFeatures(
      feature: String,
      dependentFeatures: Seq[String]): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_DEPENDENT_FEATURE",
      messageParameters = Array(feature, dependentFeatures.mkString(", "), feature))
  }

  def dropTableFeatureConflictRevalidationFailed(
      conflictingCommit: Option[CommitInfo] = None): DeltaTableFeatureException = {
    val concurrentCommit = DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf, "", conflictingCommit)
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_CONFLICT_REVALIDATION_FAIL",
      messageParameters = Array(concurrentCommit))
  }

  def dropTableFeatureFeatureNotSupportedByClient(
      feature: String): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_UNSUPPORTED_CLIENT_FEATURE",
      messageParameters = Array(feature))
  }

  def dropTableFeatureFeatureNotSupportedByProtocol(
      feature: String): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_FEATURE_NOT_PRESENT",
      messageParameters = Array(feature))
  }

  def dropTableFeatureFeatureIsADeltaProperty(feature: String): DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_FEATURE_IS_DELTA_PROPERTY",
      messageParameters = Array(feature))
  }

  def dropTableFeatureNotDeltaTableException(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ONLY_OPERATION",
      messageParameters = Array("ALTER TABLE DROP FEATURE")
    )
  }

  def dropTableFeatureCheckpointFailedException(featureName: String): Throwable = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_DROP_CHECKPOINT_FAILED",
      messageParameters = Array(featureName))
  }

  def canOnlyDropCheckpointProtectionWithHistoryTruncationException: DeltaTableFeatureException = {
    new DeltaTableFeatureException(
      errorClass = "DELTA_FEATURE_CAN_ONLY_DROP_CHECKPOINT_PROTECTION_WITH_HISTORY_TRUNCATION",
      messageParameters = Array.empty)
  }

  def concurrentAppendException(
      commitInfo: Option[CommitInfo],
      tableName: String,
      version: Long,
      partitionOpt: Option[String]): io.delta.exceptions.ConcurrentAppendException = {
    val operation = commitInfo.map(_.operation).getOrElse("TRANSACTION")
    val docLink = DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html")
    val subClass = if (partitionOpt.nonEmpty) {
      "WITH_PARTITION_HINT"
    } else {
      "WITHOUT_HINT"
    }
    val messageParameters = subClass match {
      case "WITH_PARTITION_HINT" =>
        Array(operation, tableName, version.toString, partitionOpt.getOrElse(""), docLink)
      case _ =>
        Array(operation, tableName, version.toString, docLink)
    }
    io.delta.exceptions.ConcurrentAppendException(subClass, messageParameters)
  }

  def concurrentDeleteReadException(
      commitInfo: Option[CommitInfo],
      tableName: String,
      version: Long,
      partitionOpt: Option[String]): io.delta.exceptions.ConcurrentDeleteReadException = {
    val operation = commitInfo.map(_.operation).getOrElse("TRANSACTION")
    val docLink = DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html")
    val subClass = if (partitionOpt.nonEmpty) {
      "WITH_PARTITION_HINT"
    } else {
      "WITHOUT_HINT"
    }
    val messageParameters = subClass match {
      case "WITH_PARTITION_HINT" =>
        Array(operation, tableName, version.toString, partitionOpt.getOrElse(""), docLink)
      case _ =>
        Array(operation, tableName, version.toString, docLink)
    }
    io.delta.exceptions.ConcurrentDeleteReadException(subClass, messageParameters)
  }

  def concurrentDeleteDeleteException(
      commitInfo: Option[CommitInfo],
      tableName: String,
      version: Long,
      partitionOpt: Option[String]): io.delta.exceptions.ConcurrentDeleteDeleteException = {
    val operation = commitInfo.map(_.operation).getOrElse("TRANSACTION")
    val docLink = DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html")
    val subClass = if (partitionOpt.nonEmpty) {
      "WITH_PARTITION_HINT"
    } else {
      "WITHOUT_HINT"
    }
    val messageParameters = subClass match {
      case "WITH_PARTITION_HINT" =>
        Array(operation, tableName, version.toString, partitionOpt.getOrElse(""), docLink)
      case _ =>
        Array(operation, tableName, version.toString, docLink)
    }
    io.delta.exceptions.ConcurrentDeleteDeleteException(subClass, messageParameters)
  }

  def concurrentTransactionException(
      conflictingCommit: Option[CommitInfo]): io.delta.exceptions.ConcurrentTransactionException = {
    new io.delta.exceptions.ConcurrentTransactionException(
      Array(
        conflictingCommit.map(ci => s"\nConflicting commit: ${JsonUtils.toJson(ci)}").getOrElse(""),
        DeltaErrors.generateDocsLink(SparkEnv.get.conf, "/concurrency-control.html"))
    )
  }

  def conflictingMetadataDomainException(
      domain: String): ConflictingMetadataDomainException = {
    new ConflictingMetadataDomainException(Array(domain))
  }

  def restoreMissedDataFilesError(missedFiles: Array[String], version: Long): Throwable =
    new IllegalArgumentException(
      s"""Not all files from version $version are available in file system.
         | Missed files (top 100 files): ${missedFiles.mkString(",")}.
         | Please use more recent version or timestamp for restoring.
         | To disable check update option ${SQLConf.IGNORE_MISSING_FILES.key}"""
        .stripMargin
    )

  def unexpectedAlias(alias : String) : Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_UNEXPECTED_ALIAS",
      messageParameters = Array(alias)
    )
  }

  def unexpectedProject(project : String) : Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_UNEXPECTED_PROJECT",
      messageParameters = Array(project)
    )
  }

  def unexpectedAttributeReference(ref: String): Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_UNEXPECTED_ATTRIBUTE_REFERENCE",
      messageParameters = Array(ref))
  }

  def unsetNonExistentProperty(key: String, table: String): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_UNSET_NON_EXISTENT_PROPERTY", Array(key, table))
  }

  def identityColumnWithGenerationExpression(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_WITH_GENERATED_EXPRESSION", Array.empty)
  }

  def identityColumnIllegalStep(): Throwable = {
    new DeltaAnalysisException(errorClass = "DELTA_IDENTITY_COLUMNS_ILLEGAL_STEP", Array.empty)
  }

  def identityColumnDataTypeNotSupported(unsupportedType: DataType): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_IDENTITY_COLUMNS_UNSUPPORTED_DATA_TYPE",
      messageParameters = Array(unsupportedType.typeName)
    )
  }

  def identityColumnAlterNonIdentityColumnError(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_ALTER_NON_IDENTITY_COLUMN",
      messageParameters = Array.empty)
  }

  def identityColumnAlterNonDeltaFormatError(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_ALTER_NON_DELTA_FORMAT",
      messageParameters = Array.empty)
  }

  def identityColumnInconsistentMetadata(
      colName: String,
      hasStart: Boolean,
      hasStep: Boolean,
      hasInsert: Boolean): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMN_INCONSISTENT_METADATA",
      messageParameters = Array(colName, s"$hasStart", s"$hasStep", s"$hasInsert")
    )
  }

  def identityColumnExplicitInsertNotSupported(colName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_EXPLICIT_INSERT_NOT_SUPPORTED",
      messageParameters = Array(colName))
  }

  def identityColumnAlterColumnNotSupported(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_ALTER_COLUMN_NOT_SUPPORTED",
      messageParameters = Array.empty)
  }

  def identityColumnReplaceColumnsNotSupported(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_REPLACE_COLUMN_NOT_SUPPORTED",
      messageParameters = Array.empty)
  }

  def identityColumnPartitionNotSupported(colName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_PARTITION_NOT_SUPPORTED",
      messageParameters = Array(colName))
  }

  def identityColumnUpdateNotSupported(colName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_IDENTITY_COLUMNS_UPDATE_NOT_SUPPORTED",
      messageParameters = Array(colName))
  }

  def activeSparkSessionNotFound(): Throwable = {
    new DeltaIllegalArgumentException(errorClass = "DELTA_ACTIVE_SPARK_SESSION_NOT_FOUND")
  }

  def sparkTaskThreadNotFound: Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_SPARK_THREAD_NOT_FOUND")
  }

  def iteratorAlreadyClosed(): Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_ITERATOR_ALREADY_CLOSED")
  }

  def activeTransactionAlreadySet(): Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_ACTIVE_TRANSACTION_ALREADY_SET")
  }

  def deltaStatsCollectionColumnNotFound(statsType: String, columnPath: String): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_STATS_COLLECTION_COLUMN_NOT_FOUND",
      messageParameters = Array(statsType, columnPath)
    )
  }

  def convertToDeltaRowTrackingEnabledWithoutStatsCollection: Throwable = {
    val statisticsCollectionPropertyKey = DeltaSQLConf.DELTA_COLLECT_STATS.key
    val rowTrackingTableFeatureDefaultKey =
      TableFeatureProtocolUtils.defaultPropertyKey(RowTrackingFeature)
    val rowTrackingDefaultPropertyKey = DeltaConfigs.ROW_TRACKING_ENABLED.defaultTablePropertyKey
    new DeltaIllegalStateException(
      errorClass = "DELTA_CONVERT_TO_DELTA_ROW_TRACKING_WITHOUT_STATS",
      messageParameters = Array(
        statisticsCollectionPropertyKey,
        rowTrackingTableFeatureDefaultKey,
        rowTrackingDefaultPropertyKey))
  }

  def rowTrackingBackfillRunningConcurrentlyWithUnbackfill(): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_ROW_TRACKING_BACKFILL_RUNNING_CONCURRENTLY_WITH_UNBACKFILL")
  }

  def rowTrackingIllegalPropertyCombination(): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_ROW_TRACKING_ILLEGAL_PROPERTY_COMBINATION",
      messageParameters = Array(
        DeltaConfigs.ROW_TRACKING_ENABLED.key,
        DeltaConfigs.ROW_TRACKING_SUSPENDED.key))
  }

  /** This is a method only used for testing Py4J exception handling. */
  def throwDeltaIllegalArgumentException(): Throwable = {
    new DeltaIllegalArgumentException(errorClass = "DELTA_UNRECOGNIZED_INVARIANT")
  }

  def invalidSourceVersion(version: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_INVALID_SOURCE_VERSION",
      messageParameters = Array(version)
    )
  }

  def invalidSourceOffsetFormat(): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_INVALID_SOURCE_OFFSET_FORMAT"
    )
  }

  def invalidCommittedVersion(attemptVersion: Long, currentVersion: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_INVALID_COMMITTED_VERSION",
      messageParameters = Array(attemptVersion.toString, currentVersion.toString)
    )
  }

  def nonPartitionColumnReference(colName: String, partitionColumns: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_NON_PARTITION_COLUMN_REFERENCE",
      messageParameters = Array(colName, partitionColumns.mkString(", "))
    )
  }

  def missingColumn(attr: Attribute, targetAttrs: Seq[Attribute]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MISSING_COLUMN",
      messageParameters = Array(attr.name, targetAttrs.map(_.name).mkString(", "))
    )
  }

  def missingPartitionColumn(col: String, schemaCatalog: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MISSING_PARTITION_COLUMN",
      messageParameters = Array(col, schemaCatalog)
    )
  }

  def noNewAttributeId(oldAttr: AttributeReference): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_NO_NEW_ATTRIBUTE_ID",
      messageParameters = Array(oldAttr.qualifiedName)
    )
  }

  def nonGeneratedColumnMissingUpdateExpression(columnName: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_NON_GENERATED_COLUMN_MISSING_UPDATE_EXPR",
      messageParameters = Array(columnName)
    )
  }

  def failedInferSchema: Throwable = {
    new DeltaRuntimeException("DELTA_FAILED_INFER_SCHEMA")
  }

  def failedReadFileFooter(file: String, e: Throwable): Throwable = {
    new DeltaIOException(
      errorClass = "DELTA_FAILED_READ_FILE_FOOTER",
      messageParameters = Array(file),
      cause = e
    )
  }

  def failedScanWithHistoricalVersion(historicalVersion: Long): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_FAILED_SCAN_WITH_HISTORICAL_VERSION",
      messageParameters = Array(historicalVersion.toString)
    )
  }

  def failedRecognizePredicate(predicate: String, cause: Throwable): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_FAILED_RECOGNIZE_PREDICATE", messageParameters = Array(predicate),
      cause = Some(cause)
    )
  }

  def failedFindAttributeInOutputColumns(newAttrName: String, targetColNames: String): Throwable =
  {
    new DeltaAnalysisException(
      errorClass = "DELTA_FAILED_FIND_ATTRIBUTE_IN_OUTPUT_COLUMNS",
      messageParameters = Array(newAttrName, targetColNames)
    )
  }

  def failedFindPartitionColumnInOutputPlan(partitionColumn: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_FAILED_FIND_PARTITION_COLUMN_IN_OUTPUT_PLAN",
      messageParameters = Array(partitionColumn))
  }

  def deltaTableFoundInExecutor(): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_TABLE_FOUND_IN_EXECUTOR",
      messageParameters = Array.empty
    )
  }

  def variantShreddingUnsupported(): Throwable = {
    new DeltaSparkException(
      errorClass = "DELTA_SHREDDING_TABLE_PROPERTY_DISABLED",
      messageParameters = Array.empty
    )
  }

  def unsupportSubqueryInPartitionPredicates(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_SUBQUERY_IN_PARTITION_PREDICATES",
      messageParameters = Array.empty
    )
  }

  def fileAlreadyExists(file: String): Throwable = {
    new DeltaFileAlreadyExistsException(
      errorClass = "DELTA_FILE_ALREADY_EXISTS",
      messageParameters = Array(file)
    )
  }

  def replaceWhereUsedWithDynamicPartitionOverwrite(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_REPLACE_WHERE_WITH_DYNAMIC_PARTITION_OVERWRITE"
    )
  }

  def overwriteSchemaUsedWithDynamicPartitionOverwrite(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_OVERWRITE_SCHEMA_WITH_DYNAMIC_PARTITION_OVERWRITE"
    )
  }

  def dynamicPartitionOverwriteIncompatibleReplaceOnOrUsingError(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_DYNAMIC_PARTITION_OVERWRITE_INCOMPATIBLE_REPLACE_ON_OR_USING"
    )
  }

  def incompatibleDataFrameOptions(
      firstDeltaOption: String,
      secondDeltaOption: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INCOMPATIBLE_DATAFRAME_OPTIONS",
      messageParameters = Array(firstDeltaOption, secondDeltaOption)
    )
  }

  def overwriteByFilterIncompatibleReplaceOnOrUsingError(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_OVERWRITE_BY_FILTER_INCOMPATIBLE_REPLACE_ON_OR_USING"
    )
  }

  def dfv2CreateReplaceIncompatibleReplaceOnOrUsingError(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_DFV2_CREATE_REPLACE_INCOMPATIBLE_REPLACE_ON_OR_USING",
      messageParameters = Array.empty)
  }

  def replaceWhereUsedInOverwrite(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_REPLACE_WHERE_IN_OVERWRITE", messageParameters = Array.empty
    )
  }

  def deltaDynamicPartitionOverwriteDisabled(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_DYNAMIC_PARTITION_OVERWRITE_DISABLED"
    )
  }

  def incorrectArrayAccessByName(
      rightName: String,
      wrongName: String,
      schema: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INCORRECT_ARRAY_ACCESS_BY_NAME",
      messageParameters = Array(
        rightName,
        wrongName,
        dataTypeToString(schema)
      )
    )
  }

  def columnPathNotNested(
      columnPath: String,
      other: DataType,
      column: Seq[String],
      schema: DataType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_PATH_NOT_NESTED",
      messageParameters = Array(
        s"$columnPath",
        s"$other",
        s"${SchemaUtils.prettyFieldName(column)}",
        dataTypeToString(schema)
      )
    )
  }

  def showPartitionInNotPartitionedTable(tableName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_TABLE",
      messageParameters = Array(tableName)
    )
  }

  def showPartitionInNotPartitionedColumn(badColumns: Set[String]): Throwable = {
    val badCols = badColumns.mkString("[", ", ", "]")
    new DeltaAnalysisException(
      errorClass = "DELTA_SHOW_PARTITION_IN_NON_PARTITIONED_COLUMN",
      messageParameters = Array(badCols)
    )
  }

  def duplicateColumnOnInsert(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_DUPLICATE_COLUMNS_ON_INSERT",
      messageParameters = Array.empty
    )
  }

  def timeTravelInvalidBeginValue(timeTravelKey: String, cause: Throwable): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_TIME_TRAVEL_INVALID_BEGIN_VALUE",
      messageParameters = Array(timeTravelKey),
      cause = cause
    )
  }

  def removeFileCDCMissingExtendedMetadata(fileName: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_REMOVE_FILE_CDC_MISSING_EXTENDED_METADATA",
      messageParameters = Array(fileName)
    )
  }

  def failRelativizePath(pathName: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_FAIL_RELATIVIZE_PATH", messageParameters = Array(
        pathName,
        DeltaSQLConf.DELTA_VACUUM_RELATIVIZE_IGNORE_ERROR.key)
    )
  }

  def invalidFormatFromSourceVersion(wrongVersion: Long, expectedVersion: Integer): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_INVALID_FORMAT_FROM_SOURCE_VERSION",
      messageParameters = Array(expectedVersion.toString, wrongVersion.toString)
    )
  }

  def createTableWithNonEmptyLocation(tableId: String, tableLocation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_WITH_NON_EMPTY_LOCATION",
      messageParameters = Array(tableId, tableLocation)
    )
  }

  def maxArraySizeExceeded(): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_MAX_ARRAY_SIZE_EXCEEDED", messageParameters = Array.empty
    )
  }

  def replaceWhereWithFilterDataChangeUnset(dataFilters: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_REPLACE_WHERE_WITH_FILTER_DATA_CHANGE_UNSET",
      messageParameters = Array(dataFilters)
    )
  }

  def blockColumnMappingAndCdcOperation(op: DeltaOperations.Operation): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_BLOCK_COLUMN_MAPPING_AND_CDC_OPERATION",
      messageParameters = Array(op.name)
    )
  }

  def missingDeltaStorageJar(e: NoClassDefFoundError): Throwable = {
    // scalastyle:off line.size.limit
    new NoClassDefFoundError(
      s"""${e.getMessage}
         |Please ensure that the delta-storage dependency is included.
         |
         |If using Python, please ensure you call `configure_spark_with_delta_pip` or use
         |`--packages io.delta:delta-spark_<scala-version>:<delta-lake-version>`.
         |See https://docs.delta.io/latest/quick-start.html#python.
         |
         |More information about this dependency and how to include it can be found here:
         |https://docs.delta.io/latest/porting.html#delta-lake-1-1-or-below-to-delta-lake-1-2-or-above.
         |""".stripMargin)
    // scalastyle:on line.size.limit
  }

  /**
   * If `isSchemaChange` is false, this means the `incompatVersion` actually refers to a data schema
   * instead of a schema change. This happens when we could not find any read-incompatible schema
   * changes within the querying range, but the read schema is still NOT compatible with the data
   * files being queried, which could happen if user falls back to `legacy` mode and read past data
   * using some diverged latest schema or time-travelled schema. In this uncommon case, we should
   * tell the user to try setting it back to endVersion, OR ask us to give them the flag to force
   * unblock.
   */
  def blockBatchCdfReadWithIncompatibleSchemaChange(
      start: Long,
      end: Long,
      readSchema: StructType,
      readVersion: Long,
      incompatVersion: Long,
      isSchemaChange: Boolean = true): Throwable = {
    new DeltaUnsupportedOperationException(
      if (isSchemaChange) {
        "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE"
      } else {
        "DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_DATA_SCHEMA"
      },
      messageParameters = Array(
        start.toString, end.toString,
        readSchema.json, readVersion.toString, incompatVersion.toString) ++ {
          if (isSchemaChange) {
            Array(start.toString, incompatVersion.toString, incompatVersion.toString, end.toString)
          } else {
            Array(DeltaSQLConf.DELTA_CDF_DEFAULT_SCHEMA_MODE_FOR_COLUMN_MAPPING_TABLE.key)
          }
        }
    )
  }

  def blockBatchCdfReadWithIncompatibleStartingCommitSchema(
      start: Long,
      incompatVersion: Long,
      operation: Option[String]): Throwable = {
    val (subClass, operationParameters) = operation.flatMap(Option(_)).filter(_.nonEmpty) match {
      case Some(operationName) => ("KNOWN_OPERATION", Array(operationName))
      case None => ("UNKNOWN_OPERATION", Array.empty[String])
    }
    new DeltaUnsupportedOperationException(
      s"DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_STARTING_COMMIT_SCHEMA.$subClass",
      messageParameters = Array(start.toString, incompatVersion.toString) ++ operationParameters)
  }

  def blockStreamingReadsWithIncompatibleNonAdditiveSchemaChanges(
      spark: SparkSession,
      readSchema: StructType,
      incompatibleSchema: StructType,
      detectedDuringStreaming: Boolean): Throwable = {
    val docLink = "/versioning.html#column-mapping"
    val enableNonAdditiveSchemaEvolution = spark.sessionState.conf.getConf(
      DeltaSQLConf.DELTA_STREAMING_ENABLE_SCHEMA_TRACKING)
    new DeltaStreamingNonAdditiveSchemaIncompatibleException(
      readSchema,
      incompatibleSchema,
      generateDocsLinkOption(spark, docLink).getOrElse("-"),
      enableNonAdditiveSchemaEvolution,
      additionalProperties = Map(
        "detectedDuringStreaming" -> detectedDuringStreaming.toString
      ))
  }

  def failedToGetSnapshotDuringColumnMappingStreamingReadCheck(cause: Throwable): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_STREAMING_CHECK_COLUMN_MAPPING_NO_SNAPSHOT",
      messageParameters = Array(DeltaSQLConf
        .DELTA_STREAMING_UNSAFE_READ_ON_INCOMPATIBLE_COLUMN_MAPPING_SCHEMA_CHANGES.key),
      cause = Some(cause))
  }

  def unsupportedDeltaTableForPathHadoopConf(unsupportedOptions: Map[String, String]): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_TABLE_FOR_PATH_UNSUPPORTED_HADOOP_CONF",
      messageParameters = Array(
        DeltaTableUtils.validDeltaTableHadoopPrefixes.mkString("[", ",", "]"),
        unsupportedOptions.mkString(","))
    )
  }

  def cloneOnRelativePath(path: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_CLONE_PATH",
      messageParameters = Array(path))
  }

  def cloneAmbiguousTarget(externalLocation: String, targetIdent: TableIdentifier): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_CLONE_AMBIGUOUS_TARGET",
      messageParameters = Array(externalLocation, s"$targetIdent")
    )
  }

  def cloneFromUnsupportedSource(name: String, format: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLONE_UNSUPPORTED_SOURCE",
      messageParameters = Array(name, format)
    )
  }

  def cloneReplaceUnsupported(tableIdentifier: TableIdentifier): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_UNSUPPORTED_CLONE_REPLACE_SAME_TABLE",
      messageParameters = Array(s"$tableIdentifier")
    )
  }

  def cloneReplaceNonEmptyTable: Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_UNSUPPORTED_NON_EMPTY_CLONE"
    )
  }

  def cloneFromIcebergSourceWithPartitionEvolution(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLONE_INCOMPATIBLE_SOURCE.ICEBERG_UNDERGONE_PARTITION_EVOLUTION",
      messageParameters = Array()
    )
  }

  def cloneFromIcebergSourceWithoutSpecs(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLONE_INCOMPATIBLE_SOURCE.ICEBERG_MISSING_PARTITION_SPECS",
      messageParameters = Array()
    )
  }

  def partitionSchemaInIcebergTables: Throwable = {
    new DeltaIllegalArgumentException(errorClass = "DELTA_PARTITION_SCHEMA_IN_ICEBERG_TABLES")
  }

  def icebergClassMissing(sparkConf: SparkConf, cause: Throwable): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MISSING_ICEBERG_CLASS",
      messageParameters = Array(
        generateDocsLink(
          sparkConf, "/delta-utility.html#convert-a-parquet-table-to-a-delta-table")),
      cause = cause)
  }

  def hudiClassMissing(sparkConf: SparkConf, cause: Throwable): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MISSING_HUDI_CLASS",
      messageParameters = Array(
        generateDocsLink(
          sparkConf, "/delta-utility.html#convert-a-parquet-table-to-a-delta-table")),
      cause = cause)
  }

  /**
   * Returns a schema-tracking error for file versions older than the latest snapshot at source
   * initialization. Otherwise, returns a restart error.
   *
   * @param version the commit version of the file that requires deletion-vector filtering.
   * @param snapshotAtSourceInitVersion the latest snapshot version at source initialization,
   *                                   not the tracked read snapshot version.
   */
  def streamingDeletionVectorsNotReadableException(
      version: Long,
      snapshotAtSourceInitVersion: Long): DeltaRuntimeException = {
    val errorClass = if (version < snapshotAtSourceInitVersion) {
      "DELTA_STREAMING_DELETION_VECTORS_REQUIRE_SCHEMA_TRACKING"
    } else {
      "DELTA_STREAMING_DELETION_VECTORS_REQUIRE_RESTART"
    }
    new DeltaRuntimeException(
      errorClass = errorClass,
      messageParameters = Array.empty)
  }

  def streamingMetadataEvolutionException(
      newSchema: StructType,
      newConfigs: Map[String, String],
      newProtocol: Protocol): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_STREAMING_METADATA_EVOLUTION",
      messageParameters = Array(
        formatSchema(newSchema),
        newConfigs.map { case (k, v) =>
          s"$k:$v"
        }.mkString(", "),
        newProtocol.simpleString
      ))
  }

  def streamingMetadataLogInitFailedIncompatibleMetadataException(
      startVersion: Long,
      endVersion: Long): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_STREAMING_SCHEMA_LOG_INIT_FAILED_INCOMPATIBLE_METADATA",
      messageParameters = Array(startVersion.toString, endVersion.toString)
    )
  }

  def failToDeserializeSchemaLog(location: String): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_STREAMING_SCHEMA_LOG_DESERIALIZE_FAILED",
      messageParameters = Array(location)
    )
  }

  def failToParseSchemaLog: Throwable = {
    new DeltaRuntimeException(errorClass = "DELTA_STREAMING_SCHEMA_LOG_PARSE_SCHEMA_FAILED")
  }

  def sourcesWithConflictingSchemaTrackingLocation(
      schemaTrackingLocatiob: String,
      tableOrPath: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_STREAMING_SCHEMA_LOCATION_CONFLICT",
      messageParameters = Array(schemaTrackingLocatiob, tableOrPath))
  }

  def incompatibleSchemaLogPartitionSchema(
      persistedPartitionSchema: StructType,
      tablePartitionSchema: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_STREAMING_SCHEMA_LOG_INCOMPATIBLE_PARTITION_SCHEMA",
      messageParameters = Array(persistedPartitionSchema.json, tablePartitionSchema.json))
  }

  def incompatibleSchemaLogDeltaTable(
      persistedTableId: String,
      tableId: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_STREAMING_SCHEMA_LOG_INCOMPATIBLE_DELTA_TABLE_ID",
      messageParameters = Array(persistedTableId, tableId))
  }

  def schemaTrackingLocationNotUnderCheckpointLocation(
      schemaTrackingLocation: String,
      checkpointLocation: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_STREAMING_SCHEMA_LOCATION_NOT_UNDER_CHECKPOINT",
      messageParameters = Array(schemaTrackingLocation, checkpointLocation))
  }

  def cannotContinueStreamingPostSchemaEvolution(
      nonAdditiveSchemaChangeOpType: String,
      previousSchemaChangeVersion: Long,
      currentSchemaChangeVersion: Long,
      checkpointHash: Int,
      readerOptionsUnblock: Seq[String],
      sqlConfsUnblock: Seq[String],
      prettyColumnChangeDetails: String): Throwable = {
    val unblockChangeOptions = readerOptionsUnblock.map { option =>
        s"""  .option("$option", "$currentSchemaChangeVersion")"""
      }.mkString("\n")
    val unblockStreamOptions = readerOptionsUnblock.map { option =>
        s"""  .option("$option", "always")"""
      }.mkString("\n")
    val unblockChangeConfs = sqlConfsUnblock.map { conf =>
        s"""  SET $conf.ckpt_$checkpointHash = $currentSchemaChangeVersion;"""
      }.mkString("\n")
    val unblockStreamConfs = sqlConfsUnblock.map { conf =>
        s"""  SET $conf.ckpt_$checkpointHash = "always";"""
      }.mkString("\n")
    val unblockAllConfs = sqlConfsUnblock.map { conf =>
        s"""  SET $conf = "always";"""
      }.mkString("\n")

    new DeltaRuntimeException(
      errorClass = "DELTA_STREAMING_CANNOT_CONTINUE_PROCESSING_POST_SCHEMA_EVOLUTION",
      messageParameters = Array(
        nonAdditiveSchemaChangeOpType,
        previousSchemaChangeVersion.toString,
        currentSchemaChangeVersion.toString,
        prettyColumnChangeDetails,
        currentSchemaChangeVersion.toString,
        unblockChangeOptions,
        unblockStreamOptions,
        unblockChangeConfs,
        unblockStreamConfs,
        unblockAllConfs
      )
    )
  }

  def cannotReconstructPathFromURI(uri: String): Throwable =
    new DeltaRuntimeException(
      errorClass = "DELTA_CANNOT_RECONSTRUCT_PATH_FROM_URI",
      messageParameters = Array(uri))

  def deletionVectorCardinalityMismatch(): Throwable = {
    new DeltaChecksumException(
      errorClass = "DELTA_DELETION_VECTOR_CARDINALITY_MISMATCH",
      messageParameters = Array.empty,
      pos = 0
    )
  }

  def deletionVectorSizeMismatch(): Throwable = {
    new DeltaChecksumException(
      errorClass = "DELTA_DELETION_VECTOR_SIZE_MISMATCH",
      messageParameters = Array.empty,
      pos = 0)
  }

  def deletionVectorInvalidRowIndex(): Throwable = {
    new DeltaChecksumException(
      errorClass = "DELTA_DELETION_VECTOR_INVALID_ROW_INDEX",
      messageParameters = Array.empty,
      pos = 0)
  }

  def deletionVectorChecksumMismatch(): Throwable = {
    new DeltaChecksumException(
      errorClass = "DELTA_DELETION_VECTOR_CHECKSUM_MISMATCH",
      messageParameters = Array.empty,
      pos = 0)
  }

  def statsRecomputeNotSupportedOnDvTables(): Throwable = {
    new DeltaCommandUnsupportedWithDeletionVectorsException(
      errorClass = "DELTA_UNSUPPORTED_STATS_RECOMPUTE_WITH_DELETION_VECTORS",
      messageParameters = Array.empty
    )
  }

  def addFileWithDVsAndTightBoundsException(): Throwable =
    new DeltaIllegalStateException(
      errorClass = "DELTA_ADDING_DELETION_VECTORS_WITH_TIGHT_BOUNDS_DISALLOWED")

  def addFileWithDVsMissingNumRecordsException: Throwable =
    new DeltaRuntimeException(errorClass = "DELTA_DELETION_VECTOR_MISSING_NUM_RECORDS")

  def generateNotSupportedWithDeletionVectors(): Throwable =
    new DeltaCommandUnsupportedWithDeletionVectorsException(
      errorClass = "DELTA_UNSUPPORTED_GENERATE_WITH_DELETION_VECTORS")

  def addingDeletionVectorsDisallowedException(): Throwable =
    new DeltaCommandUnsupportedWithDeletionVectorsException(
      errorClass = "DELTA_ADDING_DELETION_VECTORS_DISALLOWED")

  def unsupportedExpression(
    causedBy: String,
    expType: DataType,
    supportedTypes: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_UNSUPPORTED_EXPRESSION",
      messageParameters = Array(s"$expType", causedBy, supportedTypes.mkString(","))
    )
  }

  def rowIdAssignmentWithoutStats: Throwable = {
    new DeltaIllegalStateException(errorClass = "DELTA_ROW_ID_ASSIGNMENT_WITHOUT_STATS")
  }

  def addingColumnWithInternalNameFailed(colName: String): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_ADDING_COLUMN_WITH_INTERNAL_NAME_FAILED",
      messageParameters = Array(colName)
    )
  }

  def materializedRowIdMetadataMissing(tableName: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MATERIALIZED_ROW_TRACKING_COLUMN_NAME_MISSING",
      messageParameters = Array("Row ID", tableName)
    )
  }

  def materializedRowCommitVersionMetadataMissing(tableName: String): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_MATERIALIZED_ROW_TRACKING_COLUMN_NAME_MISSING",
      messageParameters = Array("Row Commit Version", tableName)
    )
  }

  def domainMetadataDuplicate(domainName: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_DUPLICATE_DOMAIN_METADATA_INTERNAL_ERROR",
      messageParameters = Array(domainName)
    )
  }

  def domainMetadataTableFeatureNotSupported(domainNames: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_DOMAIN_METADATA_NOT_SUPPORTED",
      messageParameters = Array(domainNames)
    )
  }

  def uniFormIcebergRequiresIcebergCompat(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNIVERSAL_FORMAT_VIOLATION.ICEBERG_COMPAT_REQUIRED",
      messageParameters = Array(UniversalFormat.ICEBERG_FORMAT)
    )
  }

  def uniFormHudiDeleteVectorCompat(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNIVERSAL_FORMAT_VIOLATION.HUDI_DELETE_VECTORS_NOT_SUPPORTED",
      messageParameters = Array(UniversalFormat.HUDI_FORMAT)
    )
  }

  def uniFormHudiSchemaCompat(unsupportedType: DataType): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNIVERSAL_FORMAT_VIOLATION.HUDI_UNSUPPORTED_DATA_TYPE",
      messageParameters = Array(UniversalFormat.HUDI_FORMAT, unsupportedType.toString)
    )
  }

  def icebergCompatVersionMutualExclusive(version: Int): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.VERSION_MUTUAL_EXCLUSIVE",
      messageParameters = Array(version.toString)
    )
  }

  def icebergCompatChangeVersionNeedRewrite(version: Int, newVersion: Int): Throwable = {
    val newVersionString = newVersion.toString
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.CHANGE_VERSION_NEED_REWRITE",
      messageParameters = Array(newVersionString, newVersionString, newVersionString,
        newVersionString)
    )
  }

  def icebergCompatVersionNotSupportedException(
      currVersion: Int,
      maxVersion: Int): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.COMPAT_VERSION_NOT_SUPPORTED",
      messageParameters = Array(
        currVersion.toString,
        currVersion.toString,
        maxVersion.toString
      )
    )
  }

  def icebergCompatConfigNotEnabled(
      version: Int): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.CONFIG_NOT_ENABLED",
      messageParameters = Array(version.toString, version.toString)
    )
  }

  def icebergCompatReorgAddFileTagsMissingException(
      tableVersion: Long,
      icebergCompatVersion: Int,
      addFilesCount: Long,
      addFilesWithTagsCount: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.FILES_NOT_ICEBERG_COMPAT",
      messageParameters = Array(
        icebergCompatVersion.toString,
        icebergCompatVersion.toString,
        addFilesCount.toString,
        tableVersion.toString,
        (addFilesCount - addFilesWithTagsCount).toString,
        icebergCompatVersion.toString
      )
    )
  }

  def icebergCompatDataFileRewriteFailedException(
      icebergCompatVersion: Int,
      cause: Throwable): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.REWRITE_DATA_FAILED",
      messageParameters = Array(
        icebergCompatVersion.toString,
        icebergCompatVersion.toString,
        icebergCompatVersion.toString
      ),
      cause
    )
  }

  def icebergCompatReplacePartitionedTableException(
      version: Int,
      prevPartitionCols: Seq[String],
      newPartitionCols: Seq[String]): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.REPLACE_TABLE_CHANGE_PARTITION_NAMES",
      messageParameters = Array(
        version.toString,
        version.toString,
        prevPartitionCols.mkString("(", ",", ")"),
        newPartitionCols.mkString("(", ",", ")")
      )
    )
  }

  def icebergCompatUnsupportedDataTypeException(
      version: Int, dataType: DataType, schema: StructType): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_DATA_TYPE",
      messageParameters = Array(version.toString, version.toString,
        dataType.typeName, schema.treeString)
    )
  }

  def icebergCompatUnsupportedColumnDefaultException(
      version: Int, field: StructField): Throwable = {
    // The cases match DeltaColumnDefaults.isLiteral, so each error gives only the forms that the
    // check accepts for the column type. Date and time types need one exact format, and the
    // types that isLiteral does not list accept no default.
    val columnType = toSQLType(field.dataType)
    val (subClass, typeParameter) = field.dataType match {
      case DateType => ("UNSUPPORTED_DATE_COLUMN_DEFAULT", None)
      case TimestampType => ("UNSUPPORTED_TIMESTAMP_LTZ_COLUMN_DEFAULT", None)
      case TimestampNTZType => ("UNSUPPORTED_TIMESTAMP_NTZ_COLUMN_DEFAULT", None)
      case StringType | LongType | IntegerType | ShortType | ByteType | FloatType | DoubleType |
          _: DecimalType | BooleanType | BinaryType =>
        ("UNSUPPORTED_COLUMN_DEFAULT", Some(columnType))
      case _ => ("UNSUPPORTED_COLUMN_DEFAULT_TYPE", Some(columnType))
    }
    new DeltaUnsupportedOperationException(
      errorClass = s"DELTA_ICEBERG_COMPAT_VIOLATION.$subClass",
      messageParameters = Array(version.toString,
        field.getCurrentDefaultValue().getOrElse(""),
        SchemaUtils.prettyFieldName(Seq(field.name))) ++ typeParameter
    )
  }

  def icebergCompatUnsupportedPartitionDataTypeException(
      version: Int, dataType: DataType, schema: StructType): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_PARTITION_DATA_TYPE",
      messageParameters = Array(version.toString, version.toString,
        dataType.typeName, schema.treeString)
    )
  }

  def icebergCompatMissingRequiredTableFeatureException(
      version: Int, tf: TableFeature): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.MISSING_REQUIRED_TABLE_FEATURE",
      messageParameters = Array(version.toString, version.toString, tf.name)
    )
  }

  def icebergCompatDisablingRequiredTableFeatureException(
      version: Int, tf: TableFeature): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.DISABLING_REQUIRED_TABLE_FEATURE",
      messageParameters = Array(version.toString, version.toString, tf.name, version.toString)
    )
  }

  def icebergCompatIncompatibleTableFeatureException(
      version: Int, tf: TableFeature): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.INCOMPATIBLE_TABLE_FEATURE",
      messageParameters = Array(version.toString, version.toString, tf.name)
    )
  }

  def icebergCompatDeletionVectorsShouldBeDisabledException(version: Int): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.DELETION_VECTORS_SHOULD_BE_DISABLED",
      messageParameters = Array(version.toString, version.toString)
    )
  }

  def icebergCompatDeletionVectorsNotPurgedException(version: Int): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.DELETION_VECTORS_NOT_PURGED",
      messageParameters = Array(version.toString, version.toString)
    )
  }

  def icebergCompatWrongRequiredTablePropertyException(
      version: Int,
      key: String,
      actualValue: String,
      requiredValue: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.WRONG_REQUIRED_TABLE_PROPERTY",
      messageParameters = Array(version.toString, version.toString, key, requiredValue, actualValue)
    )
  }

  def icebergCompatUnsupportedTypeWideningException(
      version: Int,
      fieldPath: Seq[String],
      oldType: DataType,
      newType: DataType): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_ICEBERG_COMPAT_VIOLATION.UNSUPPORTED_TYPE_WIDENING",
      messageParameters = Array(
        version.toString,
        version.toString,
        SchemaUtils.prettyFieldName(fieldPath),
        toSQLType(oldType),
        toSQLType(newType)
      )
    )
  }

  def universalFormatConversionFailedException(
      failedOnCommitVersion: Long,
      format: String,
      error: Throwable): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_UNIVERSAL_FORMAT_CONVERSION_FAILED.CAUSED_BY_ERROR",
      messageParameters = Array(s"$failedOnCommitVersion", format, ExceptionUtils.getMessage(error))
    ).initCause(error)
  }

  def universalFormatConversionFailedUnexpectedPartitionDataTypeException(
      failedOnCommitVersion: Long,
      format: String,
      dataType: DataType): Throwable = {
    new DeltaRuntimeException(
      errorClass = "DELTA_UNIVERSAL_FORMAT_CONVERSION_FAILED.UNEXPECTED_PARTITION_DATA_TYPE",
      messageParameters = Array(s"$failedOnCommitVersion", format, dataType.toString)
    )
  }

  def invalidAutoCompactType(value: String): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_INVALID_AUTO_COMPACT_TYPE",
      messageParameters = Array(value, AutoCompactType.ALLOWED_VALUES.mkString("(", ",", ")"))
    )
  }

  def clusterByInvalidNumColumnsException(
      numColumnsLimit: Int,
      actualNumColumns: Int): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLUSTER_BY_INVALID_NUM_COLUMNS",
      messageParameters = Array(numColumnsLimit.toString, actualNumColumns.toString)
    )
  }

  def clusteringColumnMissingStats(
      clusteringColumnWithoutStats: String,
      statsSchema: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLUSTERING_COLUMN_MISSING_STATS",
      messageParameters = Array(clusteringColumnWithoutStats, statsSchema)
    )
  }

  def invalidLightweightClusteringColumn(
      column: String, clusteringColumns: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INVALID_LIGHTWEIGHT_CLUSTERING_COLUMN",
      messageParameters = Array(
        column,
        DeltaSQLConf.DELTA_OPTIMIZE_CLUSTERING_LIGHTWEIGHT_COLUMN.key,
        clusteringColumns.mkString(", "))
    )
  }

  def clusteringColumnUnsupportedDataTypes(clusteringColumnsWithDataTypes: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLUSTERING_COLUMNS_DATATYPE_NOT_SUPPORTED",
      messageParameters = Array(clusteringColumnsWithDataTypes)
    )
  }

  def clusteringColumnsMismatchException(
      providedClusteringColumns: String,
      existingClusteringColumns: String): Throwable = {
    new DeltaAnalysisException(
      "DELTA_CLUSTERING_COLUMNS_MISMATCH",
      Array(providedClusteringColumns, existingClusteringColumns)
    )
  }

  def clusterByWithPartitionedBy(): Throwable = {
    new DeltaAnalysisException(
      "DELTA_CLUSTER_BY_WITH_PARTITIONED_BY",
      Array.empty)
  }

  def dropClusteringColumnNotSupported(droppingClusteringCols: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      "DELTA_UNSUPPORTED_DROP_CLUSTERING_COLUMN",
      Array(droppingClusteringCols.mkString(",")))
  }

  def replacingClusteredTableWithPartitionedTableNotAllowed(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLUSTERING_REPLACE_TABLE_WITH_PARTITIONED_TABLE",
      messageParameters = Array.empty)
  }

  def clusteringWithPartitionPredicatesException(predicates: Seq[String]): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_CLUSTERING_WITH_PARTITION_PREDICATE",
      messageParameters = Array(s"${predicates.mkString(" ")}"))
  }

  def clusteringWithZOrderByException(zOrderBy: Seq[UnresolvedAttribute]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CLUSTERING_WITH_ZORDER_BY",
      messageParameters = Array(s"${zOrderBy.map(_.name).mkString(", ")}"))
  }

  def optimizeFullNotSupportedException(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_OPTIMIZE_FULL_NOT_SUPPORTED",
      messageParameters = Array.empty)
  }

  def alterClusterByNotOnDeltaTableException(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ONLY_OPERATION",
      messageParameters = Array("ALTER TABLE CLUSTER BY"))
  }

  def alterClusterByNotAllowedException(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ALTER_TABLE_CLUSTER_BY_NOT_ALLOWED",
      messageParameters = Array.empty)
  }

  def alterTableSetClusteringTableFeatureException(tableFeature: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ALTER_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED",
      messageParameters = Array(tableFeature))
  }

  def createTableSetClusteringTableFeatureException(tableFeature: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_SET_CLUSTERING_TABLE_FEATURE_NOT_ALLOWED",
      messageParameters = Array(tableFeature))
  }

  def mergeAddVoidColumn(columnName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MERGE_ADD_VOID_COLUMN",
      messageParameters = Array(toSQLId(columnName))
    )
  }

  def mergeIntoEmptySchemaTarget(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_MERGE_INTO_EMPTY_SCHEMA_TARGET",
      messageParameters = Array.empty)
  }

  def columnBuilderMissingDataType(colName: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_COLUMN_MISSING_DATA_TYPE",
      messageParameters = Array(toSQLId(colName)))
  }

  def createTableMissingTableNameOrLocation(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_MISSING_TABLE_NAME_OR_LOCATION",
      messageParameters = Array.empty)
  }

  def createTableIdentifierLocationMismatch(identifier: String, location: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_IDENTIFIER_LOCATION_MISMATCH",
      messageParameters = Array(identifier, location))
  }

  def dropColumnOnSingleFieldSchema(schema: StructType): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_DROP_COLUMN_ON_SINGLE_FIELD_SCHEMA",
      messageParameters = Array(schema.treeString))
  }

  def errorFindingColumnPosition(
      columnPath: Seq[String], schema: DataType, extraErrMsg: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ERROR_FINDING_COLUMN_POSITION",
      messageParameters = Array(
        UnresolvedAttribute(columnPath).name, dataTypeToString(schema), extraErrMsg))
  }

  def alterTableClusterByOnPartitionedTableException(): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_ALTER_TABLE_CLUSTER_BY_ON_PARTITIONED_TABLE_NOT_ALLOWED",
      messageParameters = Array.empty)
  }

  def createTableWithDifferentClusteringException(
      path: Path,
      specifiedClusterBySpec: Option[ClusterBySpec],
      existingClusterBySpec: Option[ClusterBySpec]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_CREATE_TABLE_WITH_DIFFERENT_CLUSTERING",
      messageParameters = Array(
        path.toString,
        specifiedClusterBySpec
          .map(_.columnNames.map(_.toString))
          .getOrElse(Seq.empty)
          .mkString(", "),
        existingClusterBySpec
          .map(_.columnNames.map(_.toString))
          .getOrElse(Seq.empty)
          .mkString(", ")))
  }

  def unsupportedWritesWithMissingCoordinators(coordinatorName: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNSUPPORTED_WRITES_WITHOUT_COORDINATOR",
      messageParameters = Array(coordinatorName))
  }

  private def dataTypeToString(dt: DataType): String = dt match {
    case s: StructType => s.treeString
    case other => other.simpleString
  }

  def operationBlockedOnCatalogManagedTable(operation: String): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_OPERATION",
      messageParameters = Array(operation))
  }

  def checkCatalogManagedTableOperationAllowed(
      operation: String,
      snapshot: SnapshotDescriptor,
      catalogTableOpt: Option[CatalogTable]): Unit = {
    if (snapshot.isCatalogManaged) {
      val allowedOperations = catalogTableOpt
        .flatMap(_.storage.properties.get(
          CatalogManagedTableMaintenanceOperation.ALLOWED_OPERATIONS_PROPERTY))
        .map(_.split(","))
        .getOrElse(Array.empty[String])
      if (!allowedOperations.contains(operation)) {
        throw operationBlockedOnCatalogManagedTable(operation)
      }
    }
  }

  def deltaCannotCreateCatalogManagedTable(): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_UNSUPPORTED_CATALOG_MANAGED_TABLE_CREATION",
      messageParameters = Array.empty)
  }

  def numRecordsMismatch(
      operation: String,
      numAddedRecords: Long,
      numRemovedRecords: Long): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_NUM_RECORDS_MISMATCH",
      messageParameters = Array(operation, numAddedRecords.toString, numRemovedRecords.toString)
    )
  }

  def commandInvariantViolationException(
      operation: String,
      id: UUID): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_COMMAND_INVARIANT_VIOLATION",
      messageParameters = Array(operation, id.toString)
    )
  }

  def catalogManagedTablePathBasedAccessNotAllowed(path: Path): Throwable = {
    new DeltaIllegalStateException(
      errorClass = "DELTA_PATH_BASED_ACCESS_TO_CATALOG_MANAGED_TABLE_BLOCKED",
      messageParameters = Array(path.toString)
    )
  }

  def replaceTableWithCatalogManagedNotSupported(tableNameParts: Seq[String]): Throwable = {
    new DeltaUnsupportedOperationException(
      errorClass = "DELTA_REPLACE_TABLE_WITH_CATALOG_MANAGED_NOT_SUPPORTED",
      messageParameters = Array(toSQLId(tableNameParts)))
  }

  def cannotResolveSourceColumnException(columnPath: Seq[String]): Throwable = {
    new DeltaIllegalArgumentException(
      errorClass = "DELTA_CANNOT_RESOLVE_SOURCE_COLUMN",
      messageParameters = Array(s"${UnresolvedAttribute(columnPath).name}"))
  }

  def insertReplaceOnAmbiguousColumnsInCond(columnNames: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INSERT_REPLACE_ON_AMBIGUOUS_COLUMNS_IN_CONDITION",
      messageParameters = Array(columnNames.map(toSQLId).mkString(", ")))
  }

  def insertReplaceOnUnresolvedColumnsInCond(columnNames: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_INSERT_REPLACE_ON_UNRESOLVED_COLUMNS_IN_CONDITION",
      messageParameters = Array(columnNames.map(toSQLId).mkString(", ")))
  }

  def unresolvedInsertReplaceUsingColumnsError(
      colName: String, relationType: String, suggestion: String): Throwable = {
    new DeltaAnalysisException(
      errorClass = "UNRESOLVED_INSERT_REPLACE_USING_COLUMN",
      messageParameters = Array(toSQLId(colName), relationType, suggestion))
  }

  def disallowInsertReplaceUsingWithMisalignedColumns(
      misalignedReplaceUsingCols: Seq[String]): Throwable = {
    new DeltaAnalysisException(
      errorClass = "INSERT_REPLACE_USING_DISALLOW_MISALIGNED_COLUMNS",
      messageParameters = Array(misalignedReplaceUsingCols.map(toSQLId).mkString(", ")))
  }

  def replaceOnOrUsingConstraintViolationException(
      replaceExpression: String,
      invariantViolation: InvariantViolationException): Throwable = {
    new DeltaAnalysisException(
      errorClass = "DELTA_REPLACE_ON_OR_USING_TABLE_CONSTRAINT_VIOLATION",
      messageParameters =
        Array(replaceExpression, invariantViolation.getMessage),
      cause = Some(invariantViolation))
  }
}

object DeltaErrors extends DeltaErrorsBase
/** The basic class for all Tahoe commit conflict exceptions. */
abstract class DeltaConcurrentModificationException(message: String)
  extends ConcurrentModificationException(message) {

  /**
   * Type of the commit conflict.
   */
  def conflictType: String = this.getClass.getSimpleName.stripSuffix("Exception")
}

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.ConcurrentWriteException]] instead.
 */
class ConcurrentWriteException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(conflictingCommit: Option[CommitInfo]) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      s"A concurrent transaction has written new data since the current transaction " +
        s"read the table. Please try the operation again.",
      conflictingCommit))
}

/**
 * Thrown by the AMT write path when a losing full maintenance OPTIMIZE checkpoint
 * cannot be rebased and the commit fails. The caller could retry the full maintenance
 * OPTIMIZE checkpoint if needed.
 *
 * @param conflictingCommitVersion the version at which the conflicting winner committed.
 */
class FullAMTWriteFailedWithConflict(
    val conflictingCommitVersion: Long)
  extends io.delta.exceptions.DeltaConcurrentModificationException(
    s"A concurrent commit at version $conflictingCommitVersion changed content this full AMT " +
      "checkpoint describes; it must be regenerated against the updated snapshot.")

/**
 * Thrown by the AMT write path when a losing maintenance OPTIMIZE checkpoint finds that a
 * concurrent winning commit already installed a new AMT tree that makes this checkpoint redundant.
 *
 * Unlike [[io.delta.exceptions.ConcurrentWriteException]], this is never surfaced to the caller:
 * the maintenance checkpoint commit site ([[org.apache.spark.sql.delta.amt.AMTUtils]]
 * `emitAMTCheckpoint`) catches it and treats the checkpoint as a graceful no-op, because the
 * winner's tree -- committed at `manifestCommitVersion`, describing content-root version
 * `contentRootVersion` -- already provides an up-to-date AMT.
 * Since this is not user-facing, it does not use an `errorClass`.
 *
 * @param manifestCommitVersion the version at which the winner committed the superseding AMT tree.
 * @param contentRootVersion    the table version that winner's content root describes.
 */
class ConcurrentAMTCheckpointLandedException(
    val manifestCommitVersion: Long,
    val contentRootVersion: Long)
  extends io.delta.exceptions.DeltaConcurrentModificationException(
    s"A concurrent commit already installed an up-to-date AMT tree (manifest commit version " +
      s"$manifestCommitVersion, content-root version $contentRootVersion); the losing " +
      "maintenance checkpoint is redundant and was skipped.")

/**
 * Thrown when time travelling to a version that does not exist in the Delta Log.
 * @param userVersion - the version time travelling to
 * @param earliest - earliest version available in the Delta Log
 * @param latest - The latest version available in the Delta Log
 */
case class VersionNotFoundException(
    userVersion: Long,
    earliest: Long,
    latest: Long) extends DeltaAnalysisException(
  errorClass = "DELTA_VERSION_NOT_FOUND",
  messageParameters = Array(userVersion.toString, earliest.toString, latest.toString)
)

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.MetadataChangedException]] instead.
 */
class MetadataChangedException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(conflictingCommit: Option[CommitInfo]) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      "The metadata of the Delta table has been changed by a concurrent update. " +
        "Please try the operation again.",
      conflictingCommit))
}

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.ProtocolChangedException]] instead.
 */
class ProtocolChangedException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(conflictingCommit: Option[CommitInfo]) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      "The protocol version of the Delta table has been changed by a concurrent update. " +
        "Please try the operation again.",
      conflictingCommit))
}

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.ConcurrentAppendException]] instead.
 */
class ConcurrentAppendException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(
    conflictingCommit: Option[CommitInfo],
    partition: String,
    customRetryMsg: Option[String] = None) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      s"Files were added to $partition by a concurrent update. " +
        customRetryMsg.getOrElse("Please try the operation again."),
      conflictingCommit))
}

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.ConcurrentDeleteReadException]] instead.
 */
class ConcurrentDeleteReadException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(conflictingCommit: Option[CommitInfo], file: String) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      "This transaction attempted to read one or more files that were deleted" +
        s" (for example $file) by a concurrent update. Please try the operation again.",
      conflictingCommit))
}

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.ConcurrentDeleteDeleteException]] instead.
 */
class ConcurrentDeleteDeleteException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(conflictingCommit: Option[CommitInfo], file: String) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      "This transaction attempted to delete one or more files that were deleted " +
        s"(for example $file) by a concurrent update. Please try the operation again.",
      conflictingCommit))
}

/**
 * This class is kept for backward compatibility.
 * Use [[io.delta.exceptions.ConcurrentTransactionException]] instead.
 */
class ConcurrentTransactionException(message: String)
  extends io.delta.exceptions.DeltaConcurrentModificationException(message) {
  def this(conflictingCommit: Option[CommitInfo]) = this(
    DeltaErrors.concurrentModificationExceptionMsg(
      SparkEnv.get.conf,
      s"This error occurs when multiple streaming queries are using the same checkpoint to write " +
        "into this table. Did you run multiple instances of the same streaming query" +
        " at the same time?",
      conflictingCommit))
}

/**
 * Thrown when the current transaction adds a metadata domain that conflicts with a metadata domain
 * added by a concurrent transaction. Subclasses
 * [[io.delta.exceptions.ConcurrentTransactionException]] for backward compatibility, but reports
 * its own error class.
 */
class ConflictingMetadataDomainException(messageParameters: Array[String] = Array.empty)
  extends io.delta.exceptions.ConcurrentTransactionException(
    DeltaThrowableHelper.getMessage("DELTA_CONFLICTING_METADATA_DOMAIN", messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = "DELTA_CONFLICTING_METADATA_DOMAIN"
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(
      "DELTA_CONFLICTING_METADATA_DOMAIN", errorSubClass = null, messageParameters)
}

/** A helper class in building a helpful error message in case of metadata mismatches. */
class MetadataMismatchErrorBuilder {
  private var subErrors: Seq[(String, Array[String])] = Nil

  def addSchemaMismatch(original: StructType, data: StructType, id: String): Unit = {
    subErrors :+= ("SCHEMA_MISMATCH", Array(
      id,
      DeltaErrors.formatSchema(original),
      DeltaErrors.formatSchema(data)
    ))
  }

  def addPartitioningMismatch(original: Seq[String], provided: Seq[String]): Unit = {
    subErrors :+= ("PARTITIONING_MISMATCH", Array(
      DeltaErrors.formatColumnList(provided),
      DeltaErrors.formatColumnList(original)
    ))
  }

  def addOverwriteBit(): Unit = {
    subErrors :+= ("OVERWRITE_REQUIRED", Array.empty[String])
  }

  def finalizeAndThrow(conf: SQLConf): Unit = {
    throw new DeltaAnalysisExceptionWithSubErrors(
      errorClass = "DELTA_METADATA_MISMATCH",
      messageParameters = Array.empty[String],
      subErrors = subErrors
    )
  }
}

class DeltaColumnMappingUnsupportedException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty)
  extends ColumnMappingUnsupportedException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

class DeltaFileNotFoundException(
  errorClass: String,
  messageParameters: Array[String] = Array.empty)
  extends FileNotFoundException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

class DeltaFileAlreadyExistsException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty)
  extends FileAlreadyExistsException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

class DeltaIOException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty,
    cause: Throwable = null)
  extends IOException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters), cause)
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

class DeltaIllegalStateException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty,
    cause: Throwable = null)
  extends IllegalStateException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters), cause)
    with DeltaThrowable {
  override def getErrorClass: String = errorClass

  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

class DeltaIndexOutOfBoundsException(
  errorClass: String,
  messageParameters: Array[String] = Array.empty)
  extends IndexOutOfBoundsException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

/** Thrown when the protocol version of a table is greater than supported by this client. */
case class InvalidProtocolVersionException(
    tableNameOrPath: String,
    readerRequiredVersion: Int,
    writerRequiredVersion: Int,
    supportedReaderVersions: Seq[Int],
    supportedWriterVersions: Seq[Int])
  extends RuntimeException(DeltaThrowableHelper.getMessage(
    errorClass = "DELTA_INVALID_PROTOCOL_VERSION",
    messageParameters = Array(
      tableNameOrPath,
      readerRequiredVersion.toString,
      writerRequiredVersion.toString,
      io.delta.VERSION,
      supportedReaderVersions.sorted.mkString(", "),
      supportedWriterVersions.sorted.mkString(", "))))
  with DeltaThrowable {
  override def getErrorClass: String = "DELTA_INVALID_PROTOCOL_VERSION"
}

class ProtocolDowngradeException(oldProtocol: Protocol, newProtocol: Protocol)
  extends RuntimeException(DeltaThrowableHelper.getMessage(
    errorClass = "DELTA_INVALID_PROTOCOL_DOWNGRADE",
    messageParameters = Array(oldProtocol.simpleString, newProtocol.simpleString)
  )) with DeltaThrowable {
  override def getErrorClass: String = "DELTA_INVALID_PROTOCOL_DOWNGRADE"
  override def getMessageParameters: java.util.Map[String, String] = {
    DeltaThrowableHelper.getMessageParameters(
      "DELTA_INVALID_PROTOCOL_DOWNGRADE",
      errorSubClass = null,
      Array(oldProtocol.simpleString, newProtocol.simpleString))
  }
}

class DeltaTableFeatureException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty)
  extends DeltaRuntimeException(errorClass, messageParameters)

case class DeltaUnsupportedTableFeatureException(
    errorClass: String,
    tableNameOrPath: String,
    unsupported: Iterable[String])
  extends DeltaTableFeatureException(
    errorClass,
    Array(tableNameOrPath, io.delta.VERSION, unsupported.mkString(", ")))

class DeltaRuntimeException(
    errorClass: String,
    val messageParameters: Array[String] = Array.empty)
  extends RuntimeException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass

  override def getMessageParameters: java.util.Map[String, String] = {
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
  }
}

class DeltaSparkException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty,
    cause: Throwable = null)
  extends SparkException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters), cause)
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(errorClass, errorSubClass = null, messageParameters)
}

class DeltaNoSuchTableException(
    errorClass: String,
    errorMessageParameters: Array[String] = Array.empty)
  extends AnalysisException(
    DeltaThrowableHelper.getMessage(errorClass, errorMessageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
  override def getMessageParameters: java.util.Map[String, String] = {
    DeltaThrowableHelper
      .getMessageParameters(errorClass, errorSubClass = null, errorMessageParameters)
  }
}

class DeltaCommandUnsupportedWithDeletionVectorsException(
  errorClass: String,
  messageParameters: Array[String] = Array.empty)
  extends UnsupportedOperationException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters))
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
}

sealed trait DeltaTablePropertyValidationFailedSubClass {
  def tag: String
  /** Can be overridden in case subclasses need the table name as well. */
  def messageParameters(table: String): Array[String] = Array(table)
}

final object DeltaTablePropertyValidationFailedSubClass {
  final case object PersistentDeletionVectorsWithIncrementalManifestGeneration
    extends DeltaTablePropertyValidationFailedSubClass {
    override val tag = "PERSISTENT_DELETION_VECTORS_WITH_INCREMENTAL_MANIFEST_GENERATION"
  }
  final case object ExistingDeletionVectorsWithIncrementalManifestGeneration
    extends DeltaTablePropertyValidationFailedSubClass {
    override val tag = "EXISTING_DELETION_VECTORS_WITH_INCREMENTAL_MANIFEST_GENERATION"
    /** This subclass needs the table parameters in two places. */
    override def messageParameters(table: String): Array[String] = Array(table, table)
  }
  final case object PersistentDeletionVectorsInNonParquetTable
    extends DeltaTablePropertyValidationFailedSubClass {
    override val tag = "PERSISTENT_DELETION_VECTORS_IN_NON_PARQUET_TABLE"
  }
}

class DeltaTablePropertyValidationFailedException(
    table: String,
    subClass: DeltaTablePropertyValidationFailedSubClass)
  extends RuntimeException(DeltaThrowableHelper.getMessage(
    errorClass = "DELTA_VIOLATE_TABLE_PROPERTY_VALIDATION_FAILED" + "." + subClass.tag,
    messageParameters = subClass.messageParameters(table)))
    with DeltaThrowable {

  override def getMessageParameters: java.util.Map[String, String] =
    DeltaThrowableHelper.getMessageParameters(
      "DELTA_VIOLATE_TABLE_PROPERTY_VALIDATION_FAILED",
      subClass.tag,
      subClass.messageParameters(table))

  override def getErrorClass: String =
    "DELTA_VIOLATE_TABLE_PROPERTY_VALIDATION_FAILED." + subClass.tag
}

/** Errors thrown around column mapping. */
class ColumnMappingUnsupportedException(msg: String)
  extends UnsupportedOperationException(msg)
case class ColumnMappingException(msg: String, mode: DeltaColumnMappingMode)
  extends AnalysisException(msg)

class DeltaChecksumException(
    errorClass: String,
    messageParameters: Array[String] = Array.empty,
    pos: Long)
  extends ChecksumException(
    DeltaThrowableHelper.getMessage(errorClass, messageParameters), pos)
    with DeltaThrowable {
  override def getErrorClass: String = errorClass
}

/**
 * Errors thrown when an operation is not supported with non-additive schema changes
 * (rename / drop column, type change).
 *
 * To make compatible with existing behavior for those who accidentally has already used this
 * operation, user should always be able to use `escapeConfigName` to fall back at own risk.
 */
class DeltaStreamingNonAdditiveSchemaIncompatibleException(
    val readSchema: StructType,
    val incompatibleSchema: StructType,
    val docLink: String,
    val enableNonAdditiveSchemaEvolution: Boolean = false,
    val additionalProperties: Map[String, String] = Map.empty)
  extends DeltaUnsupportedOperationException(
    errorClass = if (enableNonAdditiveSchemaEvolution) {
      "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE_USE_SCHEMA_LOG"
    } else {
      "DELTA_STREAMING_INCOMPATIBLE_SCHEMA_CHANGE"
    },
    messageParameters = Array(
      docLink,
      readSchema.json,
      incompatibleSchema.json)
  )
