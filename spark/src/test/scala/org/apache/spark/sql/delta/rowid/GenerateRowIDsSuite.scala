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

package org.apache.spark.sql.delta.rowid

import org.apache.spark.sql.delta.{
  DataFrameUtils,
  DefaultRowCommitVersion,
  DeltaLog,
  DeltaParquetFileFormat,
  DeltaTableUtils,
  GenerateRowIDs,
  RowCommitVersion,
  RowId
}
import org.apache.spark.sql.delta.DeltaTestUtils.BOOLEAN_DOMAIN

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.expressions.{Add, Alias, AttributeReference, Coalesce, EqualTo, Expression, FileSourceMetadataAttribute, GetStructField, MetadataAttributeWithLogicalName}
import org.apache.spark.sql.catalyst.plans.logical.{Filter, Join, LogicalPlan, LogicalPlanIntegrity, Project}
import org.apache.spark.sql.execution.FileSourceScanExec
import org.apache.spark.sql.execution.adaptive.AdaptiveSparkPlanHelper
import org.apache.spark.sql.execution.columnar.InMemoryTableScanExec
import org.apache.spark.sql.execution.datasources.{FileFormat, HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.execution.datasources.parquet.ParquetFileFormat
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.StructType
import org.apache.spark.storage.StorageLevel

/**
 * This test suite checks the optimized logical plans produced after applying the [[GenerateRowIDs]]
 * rule. It ensures that the rule is correctly applied to all Delta scans in different scenarios and
 * that the optimizer is able to remove redundant expressions or nodes when possible.
 */
class GenerateRowIDsSuite extends QueryTest with RowIdTestUtils with AdaptiveSparkPlanHelper {
  protected val testTable: String = "generateRowIDsTestTable"

  override def beforeAll(): Unit = {
    super.beforeAll()
    withRowTrackingEnabled(enabled = true) {
      spark.range(start = 0, end = 20)
        .toDF("id")
        .write
        .format("delta")
        .saveAsTable(testTable)
    }
  }

  override def afterAll(): Unit = {
    sql(s"DROP TABLE IF EXISTS $testTable")
    super.afterAll()
  }

  /**
   * Test runner checking that the optimized plan for the given dataframe matches the expected plan.
   * The expected plan is defined as a partial function `check`, e.g.:
   * check = {
   *   case Project(_, LogicalRelation) => // Do additional checks
   * }
   *
   * Note: Pass `df` by name to avoid evaluating anything before test setup.
   */
  protected def testRowIdPlan(
      testName: String, df: => DataFrame, rowTrackingEnabled: Boolean = true)(
      check: PartialFunction[LogicalPlan, Unit]): Unit = {
    test(testName) {
      withRowTrackingEnabled(enabled = rowTrackingEnabled) {
        check.applyOrElse(df.queryExecution.optimizedPlan, { plan: LogicalPlan =>
          fail(s"Unexpected optimized plan: $plan")
        })
      }
    }
  }

  /**
   * Checks that the given expression corresponds to the expression used to generate Row IDs:
   *   coalesce(_metadata.row_id, _metadata.base_row_id + _metadata.row_index).
   */
  protected def checkRowIdExpr(expr: Expression): Unit = {
    expr match {
      case Coalesce(
            Seq(
              GetStructField(FileSourceMetadataAttribute(_), _, _),
              Add(
                GetStructField(FileSourceMetadataAttribute(_), _, _),
                GetStructField(FileSourceMetadataAttribute(_), _, _),
                _))) => ()
      case Alias(aliasedExpr, RowId.ROW_ID) => checkRowIdExpr(aliasedExpr)
      case _ => fail(s"Expression didn't match expected Row ID expression: $expr")
    }
  }

  /**
   * Checks that the given expression corresponds to the an expression used to generate Row commit
   * versions:
   *   coalesce(_metadata.row_commit_version, _metadata.default_row_commit_version).
   */
  protected def checkRowCommitVersionExpr(expr: Expression): Unit = expr match {
    case Coalesce(
          Seq(
            GetStructField(FileSourceMetadataAttribute(_), _, _),
            GetStructField(FileSourceMetadataAttribute(_), _, _))) => ()
    case Alias(aliasedExpr, RowCommitVersion.METADATA_STRUCT_FIELD_NAME) =>
      checkRowCommitVersionExpr(aliasedExpr)
    case _ => fail(s"Expression didn't match expected Row commit version expression: $expr")
  }

  /**
   * Checks that a metadata column is present in `output` and that it contains the given fields and
   * only these.
   */
  protected def checkMetadataFieldsPresent(
      output: Seq[AttributeReference],
      expectedFieldNames: Seq[String])
    : Unit = {
    val metadataSchema = output.collect {
      case FileSourceMetadataAttribute(
        MetadataAttributeWithLogicalName(
          AttributeReference(_, schema: StructType, _, _), _)) => schema
    }
    assert(metadataSchema.nonEmpty, s"No metadata column present in output: $output")
    assert(metadataSchema.head.fieldNames === expectedFieldNames,
      "Unexpected metadata fields present in the metadata output.")
  }

  for (rowTrackingEnabled <- BOOLEAN_DOMAIN)
  testRowIdPlan(s"Regular column selected, rowTrackingEnabled: $rowTrackingEnabled",
      sql(s"SELECT id FROM $testTable"), rowTrackingEnabled) {
    // No projection is added when no metadata column is selected.
    case lr: LogicalRelation =>
      assert(lr.output.map(_.name) === Seq("id"), "Scan list didn't match")
  }

  for (rowTrackingEnabled <- BOOLEAN_DOMAIN)
  testRowIdPlan(s"Metadata column selected, rowTrackingEnabled: $rowTrackingEnabled",
      sql(s"SELECT _metadata.file_path FROM $testTable"), rowTrackingEnabled) {
    // Selecting a metadata column adds a projection to unpack metadata fields (unrelated to Row
    // IDs). Row IDs don't introduce an extra projection.
    case Project(projectList, lr: LogicalRelation) =>
      assert(projectList.map(_.name) === Seq("file_path"), "Project list didn't match")
      assert(lr.output.map(_.name) === Seq("id", "_metadata"), "Scan list didn't match")
      checkMetadataFieldsPresent(lr.output, Seq("file_path"))
  }

  testRowIdPlan("Row ID column selected", sql(s"SELECT _metadata.row_id FROM $testTable")) {
    // Selecting Row IDs injects an expression to generate default Row IDs.
    case Project(Seq(rowIdExpr), lr: LogicalRelation) =>
      assert(rowIdExpr.name == RowId.ROW_ID)
      checkRowIdExpr(rowIdExpr)
      assert(lr.output.map(_.name) === Seq("id", "_metadata"))
      checkMetadataFieldsPresent(lr.output, Seq("row_index", "row_id", "base_row_id"))
  }

  testRowIdPlan("Filter on Row ID column",
      sql(s"SELECT * FROM $testTable WHERE _metadata.row_id = 5")) {
    // Filtering on Row IDs injects an expression to generate default Row IDs in the filter.
    case Project(projectList, Filter(EqualTo(rowIdExpr, _), lr: LogicalRelation)) =>
      assert(projectList.map(_.name) === Seq("id"), "Project list didn't match")
      checkRowIdExpr(rowIdExpr)
      assert(lr.output.map(_.name) === Seq("id", "_metadata"), "Scan list didn't match")
      checkMetadataFieldsPresent(lr.output, Seq("row_index", "row_id", "base_row_id"))
  }

  testRowIdPlan("Filter on Row ID in subquery",
      sql(s"SELECT * FROM $testTable WHERE _metadata.row_id IN (SELECT id FROM $testTable)")) {
    // Filtering on Row IDs using a subquery injects an expression to generate default Row IDs in
    // the subquery.
    case Project(
        projectList,
        Join(right: LogicalRelation, left: LogicalPlan, _, joinCond, _)) =>
      assert(projectList.map(_.name) === Seq("id"), "Project list didn't match")
      assert(right.output.map(_.name) === Seq("id", "_metadata"), "Outer scan output didn't match")
      checkMetadataFieldsPresent(right.output, Seq("row_index", "row_id", "base_row_id"))
      assert(left.output.map(_.name) === Seq("id"), "Subquery scan output didn't match")
      joinCond match {
        case Some(EqualTo(rowIdExpr, _)) =>
          checkRowIdExpr(rowIdExpr)
        case _ => fail(s"Subquery was transformed into a join with an unexpected condition.")
      }
  }

  testRowIdPlan("Row commit version column selected",
    sql(s"SELECT _metadata.row_commit_version FROM $testTable")) {
    // Selecting Row commit versions injects an expression to generate default Row commit versions.
    case Project(Seq(rowIdExpr), lr: LogicalRelation) =>
      assert(rowIdExpr.name == RowCommitVersion.METADATA_STRUCT_FIELD_NAME)
      checkRowCommitVersionExpr(rowIdExpr)
      assert(lr.output.map(_.name) === Seq("id", "_metadata"))
      checkMetadataFieldsPresent(lr.output, Seq("default_row_commit_version", "row_commit_version"))
  }

  testRowIdPlan("Filter on Row commit version column",
      sql(s"SELECT * FROM $testTable WHERE _metadata.row_commit_version = 5")) {
    // Filtering on Row commit version injects an expression to generate default Row commit version
    // in the filter.
    case Project(projectList, Filter(EqualTo(rowIdExpr, _), lr: LogicalRelation)) =>
      assert(projectList.map(_.name) === Seq("id"), "Project list didn't match")
      checkRowCommitVersionExpr(rowIdExpr)
      assert(lr.output.map(_.name) === Seq("id", "_metadata"), "Scan list didn't match")
      checkMetadataFieldsPresent(lr.output, Seq("default_row_commit_version", "row_commit_version"))
  }

  testRowIdPlan("Filter on Row commit version in subquery",
      sql(s"SELECT * FROM $testTable WHERE _metadata.row_commit_version IN (SELECT id FROM " +
        s"$testTable)")) {
    // Filtering on Row commit versions using a subquery injects an expression to generate default
    // Row commit versions in the subquery.
    case Project(
        projectList,
        Join(right: LogicalRelation, left: LogicalPlan, _, joinCond, _)) =>
      assert(projectList.map(_.name) === Seq("id"), "Project list didn't match")
      assert(right.output.map(_.name) === Seq("id", "_metadata"), "Outer scan output didn't match")
      checkMetadataFieldsPresent(right.output,
        Seq("default_row_commit_version", "row_commit_version"))
      assert(left.output.map(_.name) === Seq("id"), "Subquery scan output didn't match")
      joinCond match {
        case Some(EqualTo(rowIdExpr, _)) =>
          checkRowCommitVersionExpr(rowIdExpr)
        case _ => fail(s"Subquery was transformed into a join with an unexpected condition.")
      }
  }

  testRowIdPlan("Rename metadata column",
      sql(s"SELECT renamed_metadata FROM (SELECT _metadata AS renamed_metadata FROM $testTable)"
    )) {
    case Project(projectList, lr: LogicalRelation) =>
      assert(projectList.map(_.name) === Seq("renamed_metadata"), "Project list didn't match")
      assert(lr.output.map(_.name) === Seq("id", "_metadata"))
  }

  test("GenerateRowIDs is idempotent and preserves output ExprId") {
    val analyzed = sql(s"SELECT id, _metadata.row_id FROM $testTable").queryExecution.analyzed
    val scan = analyzed.collectFirst { case lr: LogicalRelation => lr }.get
    val wrappedScan = GenerateRowIDs.apply(scan)
    assert(wrappedScan.output.map(_.exprId) === scan.output.map(_.exprId))
    assert(GenerateRowIDs.apply(wrappedScan) === wrappedScan)

    val once = GenerateRowIDs.apply(analyzed)
    val twice = GenerateRowIDs.apply(once)
    assert(once.output.map(_.exprId) === analyzed.output.map(_.exprId))
    assert(LogicalPlanIntegrity.validateOptimizedPlan(analyzed, once, lightweight = false).isEmpty)
    assert(twice === once)
  }

  for (nullableConstantFields <- BOOLEAN_DOMAIN) {
    test("GenerateRowIDs rewrites scan when nullableRowTrackingGeneratedFields is already true " +
        s"(nullableConstantFields=$nullableConstantFields)") {
      val basePlan = spark.read.table(testTable).queryExecution.analyzed
      val preNullablePlan = DeltaTableUtils.transformFileFormat(basePlan) {
        case format =>
          format.copy(
            nullableRowTrackingConstantFields = nullableConstantFields,
            nullableRowTrackingGeneratedFields = true)
      }
      val rowIdDf = DataFrameUtils.ofRows(spark, preNullablePlan)
        .select("id", RowId.QUALIFIED_COLUMN_NAME)

      val analyzed = rowIdDf.queryExecution.analyzed
      val once = GenerateRowIDs.apply(analyzed)
      val twice = GenerateRowIDs.apply(once)

      assert(once !== analyzed)
      assert(once.output.map(_.exprId) === analyzed.output.map(_.exprId))
      assert(
        LogicalPlanIntegrity.validateOptimizedPlan(analyzed, once, lightweight = false).isEmpty)
      assert(twice === once)

      val innerScan = once.collectFirst { case lr: LogicalRelation => lr }.get
      val innerFormat =
        innerScan.relation.asInstanceOf[HadoopFsRelation].fileFormat
          .asInstanceOf[DeltaParquetFileFormat]
      assert(innerFormat.nullableRowTrackingGeneratedFields)
      assert(innerFormat.nullableRowTrackingConstantFields === nullableConstantFields)
      assert(innerFormat.isGenerateRowIDsApplied)

      // Plan copies via LogicalRelation.newInstance() preserve the marker so the rule remains
      // idempotent after relation deduplication or plan cloning.
      val copiedScan = innerScan.newInstance()
      assert(GenerateRowIDs.apply(copiedScan) === copiedScan)

      rowIdDf.queryExecution.optimizedPlan match {
        case Project(Seq(_, rowIdExpr), lr: LogicalRelation) =>
          checkRowIdExpr(rowIdExpr)
          checkMetadataFieldsPresent(lr.output, Seq("row_index", "row_id", "base_row_id"))
        case other =>
          fail(s"Unexpected optimized plan: $other")
      }
      assert(GenerateRowIDs.apply(rowIdDf.queryExecution.optimizedPlan) ===
        rowIdDf.queryExecution.optimizedPlan)

      val rowCommitVersionDf = DataFrameUtils.ofRows(spark, preNullablePlan)
        .select("id", RowCommitVersion.QUALIFIED_COLUMN_NAME)
      rowCommitVersionDf.queryExecution.optimizedPlan match {
        case Project(Seq(_, rowCommitVersionExpr), lr: LogicalRelation) =>
          checkRowCommitVersionExpr(rowCommitVersionExpr)
          checkMetadataFieldsPresent(
            lr.output, Seq("default_row_commit_version", "row_commit_version"))
        case other =>
          fail(s"Unexpected optimized plan: $other")
      }
      assert(GenerateRowIDs.apply(rowCommitVersionDf.queryExecution.optimizedPlan) ===
        rowCommitVersionDf.queryExecution.optimizedPlan)

      val singlePartitionTable = "generateRowIDsSinglePartitionTable"
      withRowTrackingEnabled(enabled = true) {
        withTable(singlePartitionTable) {
          spark.range(start = 0, end = 20, step = 1, numPartitions = 1)
            .toDF("id")
            .write
            .format("delta")
            .saveAsTable(singlePartitionTable)
          val singlePartitionPlan = DeltaTableUtils.transformFileFormat(
            spark.read.table(singlePartitionTable).queryExecution.analyzed) {
            case format =>
              format.copy(
                nullableRowTrackingConstantFields = nullableConstantFields,
                nullableRowTrackingGeneratedFields = true)
          }
          val bothDf = DataFrameUtils.ofRows(spark, singlePartitionPlan)
            .select("id", RowId.QUALIFIED_COLUMN_NAME, RowCommitVersion.QUALIFIED_COLUMN_NAME)
          assert(GenerateRowIDs.apply(bothDf.queryExecution.optimizedPlan) ===
            bothDf.queryExecution.optimizedPlan)
          checkAnswer(bothDf, (0L until 20L).map(i => Row(i, i, 0L)))
        }
      }
    }
  }

  test("GenerateRowIDs restores pruned metadata fields while preserving output schema") {
    def pruneMetadataTo(scan: LogicalRelation, keptFieldName: String): LogicalRelation = {
      val prunedOutput = scan.output.map {
        case MetadataAttributeWithLogicalName(attr, FileFormat.METADATA_NAME) =>
          val keptField = attr.dataType.asInstanceOf[StructType](keptFieldName)
          attr.withDataType(StructType(Seq(keptField)))
        case other => other
      }
      scan.copy(output = prunedOutput)
    }

    val analyzedRowId =
      sql(s"SELECT id, _metadata.row_id FROM $testTable").queryExecution.analyzed
    val originalRowIdScan = analyzedRowId.collectFirst { case lr: LogicalRelation => lr }.get
    val prunedRowIdScan = pruneMetadataTo(originalRowIdScan, RowId.ROW_ID)
    checkMetadataFieldsPresent(prunedRowIdScan.output, Seq(RowId.ROW_ID))

    GenerateRowIDs.apply(prunedRowIdScan) match {
      case p @ Project(_, newScan: LogicalRelation) =>
        val scanMetadataFields =
          newScan.schema(FileFormat.METADATA_NAME).dataType.asInstanceOf[StructType]
        assert(scanMetadataFields.fieldNames.contains(RowId.BASE_ROW_ID))
        assert(scanMetadataFields.fieldNames.contains(ParquetFileFormat.ROW_INDEX))
        assert(scanMetadataFields(RowId.ROW_ID).nullable)
        checkMetadataFieldsPresent(
          newScan.output,
          Seq(ParquetFileFormat.ROW_INDEX, RowId.ROW_ID, RowId.BASE_ROW_ID))

        assert(p.schema === prunedRowIdScan.schema)
        assert(p.output.map(_.exprId) === prunedRowIdScan.output.map(_.exprId))
        assert(
          LogicalPlanIntegrity.validateOptimizedPlan(
            prunedRowIdScan, p, lightweight = false).isEmpty)
        assert(GenerateRowIDs.apply(p) === p)
      case other =>
        fail(s"Unexpected rewritten plan for pruned row_id scan: $other")
    }

    val analyzedRcv =
      sql(s"SELECT id, _metadata.row_commit_version FROM $testTable").queryExecution.analyzed
    val originalRcvScan = analyzedRcv.collectFirst { case lr: LogicalRelation => lr }.get
    val prunedRcvScan =
      pruneMetadataTo(originalRcvScan, RowCommitVersion.METADATA_STRUCT_FIELD_NAME)
    checkMetadataFieldsPresent(
      prunedRcvScan.output, Seq(RowCommitVersion.METADATA_STRUCT_FIELD_NAME))

    GenerateRowIDs.apply(prunedRcvScan) match {
      case p @ Project(_, newScan: LogicalRelation) =>
        val scanMetadataFields =
          newScan.schema(FileFormat.METADATA_NAME).dataType.asInstanceOf[StructType]
        assert(scanMetadataFields.fieldNames.contains(
          DefaultRowCommitVersion.METADATA_STRUCT_FIELD_NAME))
        assert(scanMetadataFields(RowCommitVersion.METADATA_STRUCT_FIELD_NAME).nullable)
        checkMetadataFieldsPresent(
          newScan.output,
          Seq(
            DefaultRowCommitVersion.METADATA_STRUCT_FIELD_NAME,
            RowCommitVersion.METADATA_STRUCT_FIELD_NAME))

        assert(p.schema === prunedRcvScan.schema)
        assert(p.output.map(_.exprId) === prunedRcvScan.output.map(_.exprId))
        assert(
          LogicalPlanIntegrity.validateOptimizedPlan(
            prunedRcvScan, p, lightweight = false).isEmpty)
        assert(GenerateRowIDs.apply(p) === p)
      case other =>
        fail(s"Unexpected rewritten plan for pruned row_commit_version scan: $other")
    }
  }

  for (nestedSchemaPruning <- BOOLEAN_DOMAIN) {
    test(s"Correlated subqueries on row tracking metadata, " +
        s"nestedSchemaPruning=$nestedSchemaPruning") {
      withSQLConf(
          SQLConf.NESTED_SCHEMA_PRUNING_ENABLED.key -> nestedSchemaPruning.toString) {
        val expectedEven = (0L until 20L by 2L).map(Row(_))
        val expectedOdd = (1L until 20L by 2L).map(Row(_))
        val expectedAll = (0L until 20L).map(Row(_))

        checkAnswer(
          sql(
            s"""SELECT a.id FROM $testTable a
               |WHERE EXISTS (
               |  SELECT 1 FROM $testTable b
               |  WHERE b._metadata.row_id = a._metadata.row_id AND b.id % 2 = 0
               |)""".stripMargin),
          expectedEven)

        checkAnswer(
          sql(
            s"""SELECT a.id FROM $testTable a
               |WHERE NOT EXISTS (
               |  SELECT 1 FROM $testTable b
               |  WHERE b._metadata.row_id = a._metadata.row_id AND b.id % 2 = 0
               |)""".stripMargin),
          expectedOdd)

        checkAnswer(
          sql(
            s"""SELECT a.id FROM $testTable a
               |WHERE EXISTS (
               |  SELECT 1 FROM $testTable b
               |  WHERE b._metadata.row_commit_version = a._metadata.row_commit_version
               |    AND b.id = 0
               |)""".stripMargin),
          expectedAll)

        checkAnswer(
          sql(
            s"""SELECT a.id FROM $testTable a
               |WHERE a.id IN (
               |  SELECT b.id FROM $testTable b
               |  WHERE b._metadata.row_id = a._metadata.row_id AND b.id % 2 = 0
               |)""".stripMargin),
          expectedEven)

        checkAnswer(
          sql(
            s"""SELECT a.id FROM $testTable a
               |WHERE a.id NOT IN (
               |  SELECT b.id FROM $testTable b
               |  WHERE b._metadata.row_id = a._metadata.row_id AND b.id % 2 = 0
               |)""".stripMargin),
          expectedOdd)

        checkAnswer(
          sql(
            s"""SELECT a.id FROM $testTable a
               |WHERE EXISTS (
               |  SELECT 1 FROM $testTable b
               |  WHERE b._metadata.row_id = a._metadata.row_id
               |    AND EXISTS (
               |      SELECT 1 FROM $testTable c
               |      WHERE c._metadata.row_commit_version = b._metadata.row_commit_version
               |        AND c._metadata.row_id = b._metadata.row_id
               |        AND c.id % 2 = 0
               |    )
               |)""".stripMargin),
          expectedEven)

        for (decorrelate <- BOOLEAN_DOMAIN) {
          withSQLConf(SQLConf.DECORRELATE_INNER_QUERY_ENABLED.key -> decorrelate.toString) {
            checkAnswer(
              sql(
                s"""SELECT a.id FROM $testTable a
                   |JOIN LATERAL (
                   |  SELECT b.id FROM $testTable b
                   |  WHERE b._metadata.row_id = a._metadata.row_id AND b.id % 2 = 0
                   |) lat""".stripMargin),
              expectedEven)
          }
        }
      }
    }
  }

  // Guards chained DataFrame caches, SQL CACHE TABLE, and unpersist() against Spark 3.5-style
  // CacheManager normalization mismatches. On Spark 4.3, CacheManager builds from the
  // un-normalized plan and looks up with the normalized one, so these paths also pass without
  // moving GenerateRowIDs out of plan normalization; the Spark 4.3 regression (re-matching and
  // releasing a cached row-tracking query after a write) is covered below.
  test("Chained DataFrame caches, SQL CACHE TABLE, and unpersist with row tracking") {
    spark.catalog.clearCache()
    val cm = spark.sharedState.cacheManager
    try {
      // 1. Chained DataFrame caches + unpersist cleanup
      val df1 = spark.table(testTable).where("id >= 5").persist(StorageLevel.MEMORY_AND_DISK)
      assert(df1.count() === 15L)
      val df2 = df1.where("id >= 10").persist(StorageLevel.MEMORY_AND_DISK)
      assert(df2.count() === 10L)

      val df2CachedOpt = cm.lookupCachedData(df2)
      assert(df2CachedOpt.isDefined)
      val df2CachedPlan = df2CachedOpt.get.cachedRepresentation.cacheBuilder.cachedPlan
      assert(collect(df2CachedPlan) { case s: InMemoryTableScanExec => s }.nonEmpty)

      df2.unpersist(blocking = true)
      df1.unpersist(blocking = true)
      assert(cm.isEmpty)

      // 2. SQL CACHE TABLE over query (including row_id projection)
      val expectedRows = sql(s"SELECT id, _metadata.row_id AS rid FROM $testTable").collect()
      sql(s"CACHE TABLE q_rt_cache AS SELECT id, _metadata.row_id AS rid FROM $testTable")
      val qRead = sql("SELECT id, rid FROM q_rt_cache")
      checkAnswer(qRead, expectedRows)
      assert(collect(qRead.queryExecution.executedPlan) {
        case s: InMemoryTableScanExec => s
      }.nonEmpty)
      sql("UNCACHE TABLE q_rt_cache")
      assert(cm.isEmpty)

      // 3. SQL CACHE TABLE over temp view
      sql(s"CREATE OR REPLACE TEMP VIEW v_rt_cache AS SELECT id FROM $testTable WHERE id < 10")
      sql("CACHE TABLE v_rt_cache")
      val vRead = sql("SELECT id FROM v_rt_cache")
      checkAnswer(vRead, (0L until 10L).map(Row(_)))
      assert(collect(vRead.queryExecution.executedPlan) {
        case s: InMemoryTableScanExec => s
      }.nonEmpty)
      sql("UNCACHE TABLE v_rt_cache")
      spark.catalog.dropTempView("v_rt_cache")
      assert(cm.isEmpty)
    } finally {
      spark.catalog.clearCache()
    }
  }

  // Verifies cache reuse and generated row_id/row_commit_version values for chained caches
  // selecting row tracking metadata. Like the test above, Spark 4.3's CacheManager normalization
  // already passes this case without the fix; the write-refresh failure on Spark 4.3 is guarded
  // by the cache-after-write test below.
  test("Chained DataFrame caches with row tracking metadata") {
    spark.catalog.clearCache()
    val cm = spark.sharedState.cacheManager
    try {
      val expectedAll = sql(
        s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $testTable").collect()
      val expectedFiltered = expectedAll.filter(_.getLong(0) >= 10L)
      assert(expectedAll.length === 20)
      assert(expectedAll.map(_.getLong(1)).distinct.length === 20)
      assert(expectedAll.forall(_.getLong(2) === 0L))

      val df1 = spark.table(testTable)
        .select("id", "_metadata.row_id", "_metadata.row_commit_version")
        .persist(StorageLevel.MEMORY_AND_DISK)
      checkAnswer(df1, expectedAll)

      val df2 = df1.filter("id >= 10").persist(StorageLevel.MEMORY_AND_DISK)
      checkAnswer(df2, expectedFiltered)

      val df2CachedOpt = cm.lookupCachedData(df2)
      assert(df2CachedOpt.isDefined)
      val df2CachedPlan = df2CachedOpt.get.cachedRepresentation.cacheBuilder.cachedPlan
      assert(collect(df2CachedPlan) { case s: InMemoryTableScanExec => s }.nonEmpty)
      assert(collect(df2CachedPlan) { case s: FileSourceScanExec => s }.isEmpty)

      val df2Read = df2.select("id", "row_id", "row_commit_version")
      checkAnswer(df2Read, expectedFiltered)
      assert(collect(df2Read.queryExecution.executedPlan) {
        case s: InMemoryTableScanExec => s
      }.nonEmpty)

      df2.unpersist(blocking = true)
      df1.unpersist(blocking = true)
      assert(cm.isEmpty)
    } finally {
      spark.catalog.clearCache()
    }
  }

  // Guards the Spark 4.3 CacheManager regression: after a write, tryRebuildCacheEntry re-analyzes
  // and re-normalizes the stored cache key. Keeping GenerateRowIDs in plan normalization makes the
  // rebuilt key stop matching fresh normalized lookups and leaves an entry behind after unpersist.
  test("Cached row tracking metadata stays usable and releasable after a write") {
    val tableName = "generateRowIDsCacheAfterWriteTable"
    val cm = spark.sharedState.cacheManager
    spark.catalog.clearCache()
    withRowTrackingEnabled(enabled = true) {
      withTable(tableName) {
        spark.range(start = 0, end = 20)
          .toDF("id")
          .write
          .format("delta")
          .saveAsTable(tableName)
        def query: DataFrame = spark.table(tableName)
          .select("id", "_metadata.row_id", "_metadata.row_commit_version")
        try {
          val before = query.collect()
          val cached = query.persist(StorageLevel.MEMORY_AND_DISK)
          checkAnswer(cached, before)

          sql(s"INSERT INTO $tableName VALUES (100)")

          val after = query
          assert(collect(after.queryExecution.executedPlan) {
            case s: InMemoryTableScanExec => s
          }.nonEmpty, "the cached entry is no longer matched after the write")
          assert(collect(after.queryExecution.executedPlan) {
            case s: FileSourceScanExec => s
          }.isEmpty)
          val rows = after.collect()
          assert(rows.length === 21)
          assert(rows.map(_.getLong(1)).distinct.length === 21)
          checkAnswer(after.filter("id < 100"), before)
          assert(rows.filter(_.getLong(0) == 100L).map(_.getLong(2)) === Array(1L))

          cached.unpersist(blocking = true)
          assert(cm.isEmpty, "unpersist left the cached entry behind")
        } finally {
          spark.catalog.clearCache()
        }
      }
    }
  }

  test("Row IDs are still generated when GenerateRowIDs is excluded via " +
      "spark.sql.optimizer.excludedRules") {
    def numFiles(tableName: String): Long =
      DeltaLog.forTable(spark, TableIdentifier(tableName)).update().numOfFiles

    withRowTrackingEnabled(enabled = true) {
      val tableName = "generateRowIDsExcludedRuleTable"
      withTable(tableName) {
        spark.range(start = 0, end = 1, step = 1, numPartitions = 1)
          .toDF("id")
          .write
          .format("delta")
          .saveAsTable(tableName)
        spark.range(start = 1, end = 2, step = 1, numPartitions = 1)
          .toDF("id")
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(tableName)
        assert(numFiles(tableName) === 2L)

        val expected = Seq(Row(0L, 0L, 0L), Row(1L, 1L, 1L))
        checkAnswer(
          sql(s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $tableName"),
          expected)

        withSQLConf(
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> GenerateRowIDs.ruleName) {
          checkAnswer(
            sql(s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $tableName"),
            expected)
          checkAnswer(
            sql(s"SELECT id FROM $tableName WHERE _metadata.row_id = 1"),
            Seq(Row(1L)))
          sql(s"OPTIMIZE $tableName")
        }
        assert(numFiles(tableName) === 1L)

        checkAnswer(
          sql(s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $tableName"),
          expected)
      }

      val dvTableName = "generateRowIDsExcludedRuleDvTable"
      withTable(dvTableName) {
        sql(
          s"""CREATE TABLE $dvTableName (id BIGINT) USING delta
             |TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')""".stripMargin)
        spark.range(start = 0, end = 2, step = 1, numPartitions = 1)
          .toDF("id")
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(dvTableName)
        spark.range(start = 2, end = 4, step = 1, numPartitions = 1)
          .toDF("id")
          .write
          .format("delta")
          .mode("append")
          .saveAsTable(dvTableName)
        sql(s"DELETE FROM $dvTableName WHERE id = 1")
        assert(numFiles(dvTableName) === 2L)

        val expectedDv = Seq(Row(0L, 0L, 1L), Row(2L, 2L, 2L), Row(3L, 3L, 2L))
        checkAnswer(
          sql(s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $dvTableName"),
          expectedDv)

        withSQLConf(
            SQLConf.OPTIMIZER_EXCLUDED_RULES.key -> GenerateRowIDs.ruleName) {
          checkAnswer(
            sql(s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $dvTableName"),
            expectedDv)
          sql(s"OPTIMIZE $dvTableName")
        }
        assert(numFiles(dvTableName) === 1L)

        checkAnswer(
          sql(s"SELECT id, _metadata.row_id, _metadata.row_commit_version FROM $dvTableName"),
          expectedDv)
      }
    }
  }
}
