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

package org.apache.spark.sql.delta.perf

import org.apache.spark.internal.Logging
import org.apache.spark.sql.Column
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.analysis.UnresolvedAttribute
import org.apache.spark.sql.catalyst.expressions._
import org.apache.spark.sql.catalyst.expressions.aggregate._
import org.apache.spark.sql.catalyst.planning.PhysicalOperation
import org.apache.spark.sql.catalyst.plans.logical._
import org.apache.spark.sql.catalyst.util.{CaseInsensitiveMap, DateTimeUtils}
import org.apache.spark.sql.delta.{DataFrameUtils, DeltaColumnMapping, DeltaTable, Snapshot}
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.commands.DeletionVectorUtils.isTableDVFree
import org.apache.spark.sql.delta.files.TahoeLogFileIndex
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.DeltaScanGenerator
import org.apache.spark.sql.execution.SQLExecution
import org.apache.spark.sql.functions._
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types._

import java.sql.Date
import java.util.Locale

/** Optimize COUNT, MIN and MAX expressions on Delta tables.
 * This optimization is only applied when the following conditions are met:
 * - The MIN/MAX columns are not nested and data type is supported by the optimization (ByteType,
 * ShortType, IntegerType, LongType, FloatType, DoubleType, DateType).
 * - All AddFiles in the Delta Log must have stats on columns used in MIN/MAX expressions,
 * or the columns must be partitioned, in the latter case it uses partitionValues, a required field.
 * - Table has no deletion vectors, or query has no MIN/MAX expressions.
 * - COUNT has no DISTINCT.
 * - Query has no filters.
 * - Query has no GROUP BY.
 * Example of valid query: SELECT COUNT(*), MIN(id), MAX(partition_col) FROM MyDeltaTable
 *
 * It also optimizes DISTINCT / GROUP BY queries over partition columns only, using
 * partitionValues. See [[MetadataOptimizableDistinctPartitionAggregate]] for the conditions.
 * Example of valid query: SELECT DISTINCT partition_col FROM MyDeltaTable
 */
trait OptimizeMetadataOnlyDeltaQuery extends Logging {
  def optimizeQueryWithMetadata(plan: LogicalPlan): LogicalPlan = {
    plan.transformUpWithSubqueries {
      case agg@MetadataOptimizableAggregate(tahoeLogFileIndex) =>
        createLocalRelationPlan(agg, tahoeLogFileIndex)
      case agg@MetadataOptimizableDistinctPartitionAggregate(tahoeLogFileIndex, columnNames) =>
        createDistinctPartitionValuesPlan(agg, tahoeLogFileIndex, columnNames)
    }
  }

  protected def getDeltaScanGenerator(index: TahoeLogFileIndex): DeltaScanGenerator

  private def createLocalRelationPlan(
      plan: Aggregate,
      tahoeLogFileIndex: TahoeLogFileIndex): LogicalPlan = {

    val aggColumnsNames = Set(extractMinMaxFieldNames(plan).map(_.toLowerCase(Locale.ROOT)) : _*)
    val (rowCount, columnStats) = extractCountMinMaxFromDeltaLog(tahoeLogFileIndex, aggColumnsNames)

    def checkStatsExists(attrRef: AttributeReference): Boolean = {
      columnStats.contains(attrRef.name) &&
        // Avoid StructType, it is not supported by this optimization.
        // Sanity check only. If reference is nested column it would be GetStructType
        // instead of AttributeReference.
        attrRef.references.size == 1 && attrRef.references.head.dataType != StructType
    }

    def convertValueIfRequired(attrRef: AttributeReference, value: Any): Any = {
      if (attrRef.dataType == DateType && value != null) {
        DateTimeUtils.fromJavaDate(value.asInstanceOf[Date])
      } else {
        value
      }
    }

    val rewrittenAggregationValues = plan.aggregateExpressions.collect {
      case Alias(AggregateExpression(
      Count(Seq(Literal(1, _))), Complete, false, None, _), _) if rowCount.isDefined =>
        rowCount.get
      case Alias(tps@ToPrettyString(AggregateExpression(
      Count(Seq(Literal(1, _))), Complete, false, None, _), _), _) if rowCount.isDefined =>
        tps.copy(child = Literal(rowCount.get)).eval()
      case Alias(AggregateExpression(
      Min(minReference: AttributeReference), Complete, false, None, _), _)
        if checkStatsExists(minReference) =>
        convertValueIfRequired(minReference, columnStats(minReference.name).min)
      case Alias(tps@ToPrettyString(AggregateExpression(
      Min(minReference: AttributeReference), Complete, false, None, _), _), _)
        if checkStatsExists(minReference) =>
          val v = columnStats(minReference.name).min
          tps.copy(child = Literal(v)).eval()
      case Alias(AggregateExpression(
      Max(maxReference: AttributeReference), Complete, false, None, _), _)
        if checkStatsExists(maxReference) =>
        convertValueIfRequired(maxReference, columnStats(maxReference.name).max)
      case Alias(tps@ToPrettyString(AggregateExpression(
      Max(maxReference: AttributeReference), Complete, false, None, _), _), _)
        if checkStatsExists(maxReference) =>
          val v = columnStats(maxReference.name).max
          tps.copy(child = Literal(v)).eval()
    }

    if (plan.aggregateExpressions.size == rewrittenAggregationValues.size) {
      val r = LocalRelation(
        plan.output,
        Seq(InternalRow.fromSeq(rewrittenAggregationValues)))
      r
    } else {
      logInfo(log"Query can't be optimized using metadata because stats are missing")
      plan
    }
  }

  /**
   * Replaces an [[Aggregate]] grouping only by partition columns with a [[LocalRelation]] holding
   * the distinct partition values of the files that contain at least one row, and a [[Project]]
   * on top evaluating the aggregate output expressions.
   * Partition values are cast to the column type the same way [[TahoeLogFileIndex]] does it during
   * a scan, before grouping, so that different serializations of the same value (e.g. "1.0" and
   * "1.00" after widening a DECIMAL partition column) produce a single row.
   */
  private def createDistinctPartitionValuesPlan(
      plan: Aggregate,
      tahoeLogFileIndex: TahoeLogFileIndex,
      columnNames: Seq[String]): LogicalPlan = {
    val maxValues = SQLConf.get.getConf(
      DeltaSQLConf.DELTA_OPTIMIZE_METADATA_QUERY_DISTINCT_PARTITIONS_MAX_VALUES)
    if (maxValues == 0) {
      return plan
    }
    val snapshot = getDeltaScanGenerator(tahoeLogFileIndex).snapshotToScan
    val groupingAttributes = plan.groupingExpressions.map(_.asInstanceOf[AttributeReference])
    // Match the table column names exactly: a case-insensitive comparison can match a different
    // column, e.g. String.equalsIgnoreCase treats "i" and the dotless i (U+0131) as equal.
    val partitionColumns = groupingAttributes.zip(columnNames).map { case (attr, name) =>
      snapshot.metadata.partitionSchema.find { field =>
        field.name == name && field.dataType == attr.dataType
      }
    }
    if (partitionColumns.exists(_.isEmpty)) {
      return plan
    }

    // A file can have no rows (e.g. AddFile with numRecords = 0, or all rows deleted by a
    // deletion vector), and its partition value must not be returned in that case.
    val dvCardinality = coalesce(col("deletionVector.cardinality"), lit(0))
    val numLogicalRecords = col("stats.numRecords") - dvCardinality
    val timeZone = Option(SQLConf.get.sessionLocalTimeZone)
    val partitionValueColumns = partitionColumns.map(_.get).zipWithIndex.map { case (field, i) =>
      val partitionValue = ElementAt(
        UnresolvedAttribute.quotedString("partitionValues"),
        Literal(DeltaColumnMapping.getPhysicalName(field)),
        failOnError = false)
      Column(Cast(partitionValue, field.dataType, timeZone, ansiEnabled = false))
        .as(s"partition_$i")
    }
    val files = getDeltaScanGenerator(tahoeLogFileIndex).filesWithStatsForScan(Nil)
      .select(partitionValueColumns ++ Seq(
        col("stats.numRecords").isNull.as("missingNumRecords"),
        numLogicalRecords.as("numLogicalRecords")): _*)
    // Build the Aggregate directly instead of using groupBy().agg(), whose output drops the
    // grouping columns when spark.sql.retainGroupColumns is false.
    val keys = partitionColumns.indices.map(i => col(s"partition_$i").expr)
    val aggregate = Aggregate(
      groupingExpressions = keys,
      aggregateExpressions = keys.map(_.asInstanceOf[NamedExpression]) ++ Seq(
        count(when(col("missingNumRecords"), 1)).as("missingNumRecords"),
        max(col("numLogicalRecords")).as("maxNumLogicalRecords"))
        .map(_.expr.asInstanceOf[NamedExpression]),
      child = files.queryExecution.logical)
    // Collect InternalRows to keep values in Catalyst form. Converting through external Rows would
    // rebase DATE and TIMESTAMP values via java.sql types, shifting e.g. 1582-10-10 to 1582-10-15.
    // At most maxValues + 1 groups are collected, to bound the rows held on the driver.
    // The execution is named like Dataset.collect, so that it shows up in the SQL tab and is
    // reported to QueryExecutionListeners, which only receive executions that have a name.
    val queryExecution = DataFrameUtils.ofRows(files.sparkSession, aggregate)
      .limit(maxValues + 1)
      .queryExecution
    val partitions = SQLExecution.withNewExecutionId(queryExecution, Some("collect")) {
      queryExecution.executedPlan.executeCollect()
    }

    if (partitions.length > maxValues) {
      logInfo(log"Query can't be optimized using metadata because there are too many " +
        log"distinct partition values")
      return plan
    }

    val numKeys = keys.size
    if (partitions.exists(_.getLong(numKeys) > 0)) {
      logInfo(log"Query can't be optimized using metadata because stats are missing")
      return plan
    }

    val rows = partitions
      .filter(p => !p.isNullAt(numKeys + 1) && p.getLong(numKeys + 1) > 0)
      .map { partition =>
        InternalRow.fromSeq(groupingAttributes.zipWithIndex.map { case (attr, i) =>
          partition.get(i, attr.dataType)
        })
      }.toSeq

    Project(plan.aggregateExpressions, LocalRelation(groupingAttributes, rows))
  }

  private def extractMinMaxFieldNames(plan: Aggregate): Seq[String] = {
    plan.aggregateExpressions.collect {
      case Alias(AggregateExpression(
        Min(minReference: AttributeReference), _, _, _, _), _) =>
        minReference.name
      case Alias(AggregateExpression(
        Max(maxReference: AttributeReference), _, _, _, _), _) =>
        maxReference.name
      case Alias(ToPrettyString(AggregateExpression(
        Min(minReference: AttributeReference), _, _, _, _), _), _) =>
        minReference.name
      case Alias(ToPrettyString(AggregateExpression(
        Max(maxReference: AttributeReference), _, _, _, _), _), _) =>
        maxReference.name
    }
  }

  /**
   * Min and max values from Delta Log stats or partitionValues.
  */
  case class DeltaColumnStat(min: Any, max: Any)

  private def extractCountMinMaxFromStats(
      deltaScanGenerator: DeltaScanGenerator,
      lowerCaseColumnNames: Set[String]): (Option[Long], Map[String, DeltaColumnStat]) = {
    val snapshot = deltaScanGenerator.snapshotToScan

    // Count - account for deleted rows according to deletion vectors
    val dvCardinality = coalesce(col("deletionVector.cardinality"), lit(0))
    val numLogicalRecords = (col("stats.numRecords") - dvCardinality).as("numLogicalRecords")

    val filesWithStatsForScan = deltaScanGenerator.filesWithStatsForScan(Nil)
    // Validate all the files has stats
    val filesStatsCount = filesWithStatsForScan.select(
      sum(numLogicalRecords).as("numLogicalRecords"),
      count(when(col("stats.numRecords").isNull, 1)).as("missingNumRecords"),
      count(when(col("stats.numRecords") > 0, 1)).as("countNonEmptyFiles")).head

    // If any numRecords is null, we have incomplete stats;
    val allRecordsHasStats = filesStatsCount.getAs[Long]("missingNumRecords") == 0
    if (!allRecordsHasStats) {
      return (None, Map.empty)
    }
    // the sum agg is either null (for an empty table) or gives an accurate record count.
    val numRecords = if (filesStatsCount.isNullAt(0)) 0 else filesStatsCount.getLong(0)
    lazy val numFiles: Long = filesStatsCount.getAs[Long]("countNonEmptyFiles")

    val dataColumns = snapshot.statCollectionPhysicalSchema.filter(col =>
      lowerCaseColumnNames.contains(col.name.toLowerCase(Locale.ROOT)))

    // DELETE operations creates AddFile records with 0 rows, and no column stats.
    // We can safely ignore it since there is no data.
    lazy val files = filesWithStatsForScan.filter(col("stats.numRecords") > 0)
    lazy val statsMinMaxNullColumns = files.select(col("stats.*"))

    val minColName = "minValues"
    val maxColName = "maxValues"
    val nullColName = "nullCount"

    if (dataColumns.isEmpty
      || dataColumns.size != lowerCaseColumnNames.size
      || !isTableDVFree(snapshot) // When DV enabled we can't rely on stats values easily
      || numFiles == 0
      || !statsMinMaxNullColumns.columns.contains(minColName)
      || !statsMinMaxNullColumns.columns.contains(maxColName)
      || !statsMinMaxNullColumns.columns.contains(nullColName)) {
      return (Some(numRecords), Map.empty)
    }

    // dataColumns can contain columns without stats if dataSkippingNumIndexedCols
    // has been increased
    val columnsWithStats = files.select(
      col(s"stats.$minColName.*"),
      col(s"stats.$maxColName.*"),
      col(s"stats.$nullColName.*"))
      .columns.groupBy(identity).mapValues(_.size)
      .filter(x => x._2 == 3) // 3: minValues, maxValues, nullCount
      .map(x => x._1).toSet

    // Creates a tuple with physical name to avoid recalculating it multiple times
    val dataColumnsWithStats = dataColumns.map(x => (x, DeltaColumnMapping.getPhysicalName(x)))
      .filter(x => columnsWithStats.contains(x._2))

    val columnsToQuery = dataColumnsWithStats.flatMap { columnAndPhysicalName =>
      val dataType = columnAndPhysicalName._1.dataType
      val physicalName = columnAndPhysicalName._2

      Seq(col(s"stats.$minColName.`$physicalName`").cast(dataType).as(s"min.$physicalName"),
        col(s"stats.$maxColName.`$physicalName`").cast(dataType).as(s"max.$physicalName"),
        col(s"stats.$nullColName.`$physicalName`").as(s"null_count.$physicalName"))
    } ++ Seq(col(s"stats.numRecords").as(s"numRecords"))

    val minMaxExpr = dataColumnsWithStats.flatMap { columnAndPhysicalName =>
      val physicalName = columnAndPhysicalName._2

      // To validate if the column has stats we do two validation:
      // 1-) COUNT(null_count.columnName) should be equals to numFiles,
      // since null_count is always non-null.
      // 2-) The number of files with non-null min/max:
      // a. count(min.columnName)|count(max.columnName) +
      // the number of files where all rows are NULL:
      // b. count of (ISNULL(min.columnName) and null_count.columnName == numRecords)
      // should be equals to numFiles
      Seq(
        s"""case when $numFiles = count(`null_count.$physicalName`)
            | AND $numFiles = (count(`min.$physicalName`) + sum(case when
            |  ISNULL(`min.$physicalName`) and `null_count.$physicalName` = numRecords
            |   then 1 else 0 end))
            | AND $numFiles = (count(`max.$physicalName`) + sum(case when
            |  ISNULL(`max.$physicalName`) AND `null_count.$physicalName` = numRecords
            |   then 1 else 0 end))
            | then TRUE else FALSE end as `complete_$physicalName`""".stripMargin,
        s"min(`min.$physicalName`) as `min_$physicalName`",
        s"max(`max.$physicalName`) as `max_$physicalName`")
    }

    val statsResults = files.select(columnsToQuery: _*).selectExpr(minMaxExpr: _*).head

    (Some(numRecords), dataColumnsWithStats
      .filter(x => statsResults.getAs[Boolean](s"complete_${x._2}"))
      .map { columnAndPhysicalName =>
        val column = columnAndPhysicalName._1
        val physicalName = columnAndPhysicalName._2
        column.name ->
          DeltaColumnStat(
            statsResults.getAs(s"min_$physicalName"),
            statsResults.getAs(s"max_$physicalName"))
      }.toMap)
  }

  private def extractMinMaxFromPartitionValue(
      snapshot: Snapshot,
      lowerCaseColumnNames: Set[String]): Map[String, DeltaColumnStat] = {

    val partitionedColumns = snapshot.metadata.partitionSchema
      .filter(col => lowerCaseColumnNames.contains(col.name.toLowerCase(Locale.ROOT)))
      .map(col => (col, DeltaColumnMapping.getPhysicalName(col)))

    if (partitionedColumns.isEmpty) {
      Map.empty
    } else {
      val partitionedColumnsValues = partitionedColumns.map { partitionedColumn =>
        val physicalName = partitionedColumn._2
        col(s"partitionValues.`$physicalName`")
          .cast(partitionedColumn._1.dataType).as(physicalName)
      }

      val partitionedColumnsAgg = partitionedColumns.flatMap { partitionedColumn =>
        val physicalName = partitionedColumn._2

        Seq(min(s"`$physicalName`").as(s"min_$physicalName"),
          max(s"`$physicalName`").as(s"max_$physicalName"))
      }

      val partitionedColumnsQuery = snapshot.allFiles
        .select(partitionedColumnsValues: _*)
        .agg(partitionedColumnsAgg.head, partitionedColumnsAgg.tail: _*)
        .head()

      partitionedColumns.map { partitionedColumn =>
        val physicalName = partitionedColumn._2

        partitionedColumn._1.name ->
          DeltaColumnStat(
            partitionedColumnsQuery.getAs(s"min_$physicalName"),
            partitionedColumnsQuery.getAs(s"max_$physicalName"))
      }.toMap
    }
  }

  /**
  * Extract the Count, Min and Max values from Delta Log stats and partitionValues.
  * The first field is the rows count in the table or `None` if we cannot calculate it from stats
  * If the column is not partitioned, the values are extracted from stats when it exists.
  * If the column is partitioned, the values are extracted from partitionValues.
  */
  private def extractCountMinMaxFromDeltaLog(
      tahoeLogFileIndex: TahoeLogFileIndex,
      lowerCaseColumnNames: Set[String]):
  (Option[Long], CaseInsensitiveMap[DeltaColumnStat]) = {
    val deltaScanGen = getDeltaScanGenerator(tahoeLogFileIndex)

    val partitionedValues = extractMinMaxFromPartitionValue(
      deltaScanGen.snapshotToScan,
      lowerCaseColumnNames)

    val partitionedColNames = partitionedValues.keySet.map(_.toLowerCase(Locale.ROOT))
    val dataColumnNames = lowerCaseColumnNames -- partitionedColNames
    val (rowCount, columnStats) = extractCountMinMaxFromStats(deltaScanGen, dataColumnNames)

    (rowCount, CaseInsensitiveMap(columnStats ++ partitionedValues))
  }

  object MetadataOptimizableAggregate {

    /** Only data type that are stored in stats without any loss of precision are supported. */
    def isSupportedDataType(dataType: DataType): Boolean = {
      // DecimalType is not supported because not all the values are correctly stored
      // For example -99999999999999999999999999999999999999 in stats is -1e38
      (dataType.isInstanceOf[NumericType] && !dataType.isInstanceOf[DecimalType]) ||
      dataType.isInstanceOf[DateType]
    }

    private def getAggFunctionOptimizable(
        aggExpr: AggregateExpression): Option[DeclarativeAggregate] = {

      aggExpr match {
        case AggregateExpression(
          c@Count(Seq(Literal(1, _))), Complete, false, None, _) =>
            Some(c)
        case AggregateExpression(
          min@Min(minExpr), Complete, false, None, _) if isSupportedDataType(minExpr.dataType) =>
            Some(min)
        case AggregateExpression(
          max@Max(maxExpr), Complete, false, None, _) if isSupportedDataType(maxExpr.dataType) =>
            Some(max)
        case _ => None
      }
    }

    private def isStatsOptimizable(aggExprs: Seq[Expression]): Boolean = aggExprs.forall {
      case Alias(aggExpr: AggregateExpression, _) => getAggFunctionOptimizable(aggExpr).isDefined
      case Alias(ToPrettyString(aggExpr: AggregateExpression, _), _) =>
        getAggFunctionOptimizable(aggExpr).isDefined
      case _ => false
    }

    private def fieldsAreAttributeReference(fields: Seq[NamedExpression]): Boolean = fields.forall {
      // Fields should be AttributeReference to avoid getting the incorrect column name
      // from stats when we create the Local Relation, example
      // SELECT MAX(Column2) FROM (SELECT Column1 AS Column2 FROM TableName)
      // the AggregateExpression contains a reference to Column2, instead of Column1
      case _: AttributeReference => true
      case _ => false
    }

    def unapply(plan: Aggregate): Option[TahoeLogFileIndex] = {
      // GROUP BY is not supports. All AggregateExpression must be stats optimizable.
      if (plan.groupingExpressions.nonEmpty ||
        plan.aggregateExpressions.isEmpty ||
        !isStatsOptimizable(plan.aggregateExpressions)) {
        return None
      }
      plan.child match {
        case PhysicalOperation(fields, Nil, DeltaTable(fileIndex: TahoeLogFileIndex))
          if fileIndex.partitionFilters.isEmpty && fieldsAreAttributeReference(fields) =>
          Some(fileIndex)
        case DeltaTable(fileIndex: TahoeLogFileIndex) if fileIndex.partitionFilters.isEmpty =>
          // When all columns are selected, there are no Project/PhysicalOperation
          Some(fileIndex)
        case _ =>
          None
      }
    }
  }

  /**
   * Matches an [[Aggregate]] that can be answered using only the partitionValues of the
   * Delta Log, i.e. a DISTINCT or GROUP BY over partition columns:
   * - All grouping expressions are partition columns of the table.
   * - The output contains no aggregate functions and references only grouping columns.
   * - Query has no filters.
   * Example: SELECT DISTINCT p1, p2 FROM MyDeltaTable or SELECT p1 FROM MyDeltaTable GROUP BY p1
   */
  object MetadataOptimizableDistinctPartitionAggregate {

    /**
     * Returns the file index and, for each grouping column, the name of the table column it
     * reads. The names come from the relation output rather than the query, which can spell a
     * column with different case.
     */
    def unapply(plan: Aggregate): Option[(TahoeLogFileIndex, Seq[String])] = {
      val groupingAttributes = plan.groupingExpressions.collect {
        case attr: AttributeReference => attr
      }
      if (groupingAttributes.isEmpty ||
        groupingAttributes.size != plan.groupingExpressions.size ||
        !plan.aggregateExpressions.forall(isGroupingOnlyExpression(_, groupingAttributes))) {
        return None
      }
      val relationOpt = plan.child match {
        case PhysicalOperation(fields, Nil, relation @ DeltaTable(fileIndex: TahoeLogFileIndex))
          if fields.forall(_.isInstanceOf[AttributeReference]) => Some((relation, fileIndex))
        case relation @ DeltaTable(fileIndex: TahoeLogFileIndex) => Some((relation, fileIndex))
        case _ => None
      }
      relationOpt.flatMap { case (relation, fileIndex) =>
        val columnNames = groupingAttributes.flatMap { attr =>
          relation.output.find(_.exprId == attr.exprId).map(_.name)
        }
        val allPartitionColumns = columnNames.size == groupingAttributes.size &&
          groupingAttributes.zip(columnNames).forall { case (attr, name) =>
            fileIndex.partitionSchema.exists { field =>
              field.name == name && field.dataType == attr.dataType
            }
          }
        if (fileIndex.partitionFilters.isEmpty && allPartitionColumns) {
          Some((fileIndex, columnNames))
        } else {
          None
        }
      }
    }

    private def isGroupingOnlyExpression(
        expr: NamedExpression,
        groupingAttributes: Seq[AttributeReference]): Boolean = {
      val groupingSet = AttributeSet(groupingAttributes)
      expr.deterministic &&
        expr.find(_.isInstanceOf[AggregateExpression]).isEmpty &&
        expr.references.subsetOf(groupingSet)
    }
  }
}
