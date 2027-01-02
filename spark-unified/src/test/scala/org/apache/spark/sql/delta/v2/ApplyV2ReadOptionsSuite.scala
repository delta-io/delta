/*
 * Copyright (2026) The Delta Lake Project Authors.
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

package org.apache.spark.sql.delta.v2

import java.net.URI
import java.util.{HashMap => JHashMap, Locale}

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.delta.v2.kernel.KernelContext
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table
import org.apache.spark.sql.delta.v2.snapshot.PathBasedSnapshotManager
import io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorClient
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.catalog.{CatalogStorageFormat, CatalogTableType}
import org.apache.spark.sql.catalyst.streaming.StreamingRelationV2
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.delta.{DeltaLog, DeltaOptions}
import org.apache.spark.sql.delta.Relocated.StreamingRelation
import org.apache.spark.sql.delta.test.shims.StreamingRelationV2Shim
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.sources.{DeltaSourceMetadataTrackingLog, DeltaSourceUtils, DeltaSQLConf, PersistedMetadata}
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.execution.datasources.DataSource
import org.apache.spark.sql.connector.catalog.Identifier
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{StringType, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap

class ApplyV2ReadOptionsSuite extends DeltaSQLCommandTest {

  // Mirrors the rule order in DeltaSparkSessionExtension: ApplyV2Streaming runs first to produce
  // a StreamingRelationV2, then ApplyV2ReadOptions plumbs read options into the table.
  private def applyRules(plan: LogicalPlan): LogicalPlan = {
    val afterStreaming = new ApplyV2Streaming(spark).apply(plan)
    new ApplyV2ReadOptions().apply(afterStreaming)
  }

  private def assertV2(result: LogicalPlan): Unit = {
    result match {
      case StreamingRelationV2Shim(_, _, _: DeltaV2Table, _, _, _, _, v1Relation) =>
        assert(v1Relation.isEmpty)
      case other =>
        fail(s"Expected StreamingRelationV2, got $other")
    }
  }

  private def createDeltaTable(path: String): Unit = {
    spark.range(1).selectExpr("id").write.format("delta").save(path)
  }

  private def createPartitionedDeltaTable(path: String): Unit = {
    spark.range(1)
      .selectExpr("cast(id as int) as id", "'2024-01-01' as date", "'foo' as name")
      .write.format("delta").partitionBy("date").save(path)
  }

  private def createCatalogTable(locationUri: URI, ucManaged: Boolean): CatalogTable = {
    val storageProps = new JHashMap[String, String]()
    if (ucManaged) {
      storageProps.put(UCCommitCoordinatorClient.UC_TABLE_ID_KEY, "uc-table-id")
      storageProps.put("delta.feature.catalogManaged", "supported")
    }
    val identifier = TableIdentifier("tbl", Some("default"), Some("spark_catalog"))
    val storage = CatalogStorageFormat(
      locationUri = Some(locationUri),
      inputFormat = None,
      outputFormat = None,
      serde = None,
      compressed = false,
      properties = storageProps.asScala.toMap)
    CatalogTable(
      identifier = identifier,
      tableType = CatalogTableType.MANAGED,
      storage = storage,
      schema = new StructType(),
      provider = None,
      partitionColumnNames = Seq.empty,
      bucketSpec = None,
      properties = Map.empty)
  }

  private val cdcColumnNames = Set(
    CDCReader.CDC_TYPE_COLUMN_NAME,
    CDCReader.CDC_COMMIT_VERSION,
    CDCReader.CDC_COMMIT_TIMESTAMP)

  test("Case 1: StreamingRelation with readChangeFeed=true includes CDC columns") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createDeltaTable(path)
      val catalogTable = createCatalogTable(dir.toURI, ucManaged = false)
      val dataSource = DataSource(
        sparkSession = spark,
        userSpecifiedSchema = None,
        className = "delta",
        options = Map("path" -> path, DeltaOptions.CDC_READ_OPTION -> "true"),
        catalogTable = Some(catalogTable))
      val plan = StreamingRelation(dataSource)

      withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
        val result = applyRules(plan)
        assertV2(result)
        val outputNames = result.output.map(_.name).toSet
        assert(cdcColumnNames.subsetOf(outputNames),
          s"Output should contain CDC columns. Got: ${outputNames}")
      }
    }
  }

  test("Case 1: StreamingRelation without readChangeFeed excludes CDC columns") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createDeltaTable(path)
      val catalogTable = createCatalogTable(dir.toURI, ucManaged = false)
      val dataSource = DataSource(
        sparkSession = spark,
        userSpecifiedSchema = None,
        className = "delta",
        options = Map("path" -> path),
        catalogTable = Some(catalogTable))
      val plan = StreamingRelation(dataSource)

      withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
        val result = applyRules(plan)
        assertV2(result)
        val outputNames = result.output.map(_.name).toSet
        assert(cdcColumnNames.intersect(outputNames).isEmpty,
          s"Output should not contain CDC columns. Got: ${outputNames}")
      }
    }
  }

  test("Case 2: augments StreamingRelationV2 with CDC columns appended after data columns") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createPartitionedDeltaTable(path)
      val catalogTable = createCatalogTable(dir.toURI, ucManaged = false)
      val ident = Identifier.of(
        catalogTable.identifier.database.toArray,
        catalogTable.identifier.table)
      // Build the input table without the CDC option so its schema lacks CDC columns. The rule
      // should rebuild the table with the CDC option from extraOptions and append CDC columns.
      val table = new DeltaV2Table(ident, catalogTable, new JHashMap[String, String]())
      val cdcOpts = new JHashMap[String, String]()
      cdcOpts.put(DeltaOptions.CDC_READ_OPTION, "true")
      val extraOptions = new CaseInsensitiveStringMap(cdcOpts)

      val plan = StreamingRelationV2(
        source = None,
        sourceName = DeltaSourceUtils.NAME,
        table = table,
        extraOptions = extraOptions,
        output = toAttributes(table.schema()),
        catalog = None,
        identifier = Some(ident),
        v1Relation = None)

      withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
        val result = applyRules(plan)
        val outputNames = result.output.map(_.name)
        val expected = Seq(
          "id", "date", "name",
          CDCReader.CDC_TYPE_COLUMN_NAME,
          CDCReader.CDC_COMMIT_VERSION,
          CDCReader.CDC_COMMIT_TIMESTAMP)
        assert(outputNames == expected,
          s"Expected original column order + CDC, got: $outputNames")
        val dataColumns = result.output.take(plan.output.size)
        assert(dataColumns.map(_.exprId) == plan.output.map(_.exprId))
      }
    }
  }

  test("Case 2: StreamingRelationV2 without readChangeFeed is unchanged") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createDeltaTable(path)
      val catalogTable = createCatalogTable(dir.toURI, ucManaged = false)
      val ident = Identifier.of(
        catalogTable.identifier.database.toArray,
        catalogTable.identifier.table)
      val table = new DeltaV2Table(ident, catalogTable, new JHashMap[String, String]())

      val plan = StreamingRelationV2(
        source = None,
        sourceName = DeltaSourceUtils.NAME,
        table = table,
        extraOptions = CaseInsensitiveStringMap.empty,
        output = toAttributes(table.schema()),
        catalog = None,
        identifier = Some(ident),
        v1Relation = None)

      withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
        val result = applyRules(plan)
        assert(result eq plan, "Plan should be returned unchanged")
      }
    }
  }

  test("ApplyV2ReadOptions is idempotent: applying the rule twice has no effect") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createPartitionedDeltaTable(path)
      val catalogTable = createCatalogTable(dir.toURI, ucManaged = false)
      val ident = Identifier.of(
        catalogTable.identifier.database.toArray,
        catalogTable.identifier.table)
      val table = new DeltaV2Table(ident, catalogTable, new JHashMap[String, String]())
      val cdcOpts = new JHashMap[String, String]()
      cdcOpts.put(DeltaOptions.CDC_READ_OPTION, "true")
      val extraOptions = new CaseInsensitiveStringMap(cdcOpts)

      val plan = StreamingRelationV2(
        source = None,
        sourceName = DeltaSourceUtils.NAME,
        table = table,
        extraOptions = extraOptions,
        output = toAttributes(table.schema()),
        catalog = None,
        identifier = Some(ident),
        v1Relation = None)

      withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
        val rule = new ApplyV2ReadOptions()
        val once = rule.apply(plan)
        val twice = rule.apply(once)
        assert(twice eq once, "Second application should return the same plan instance")
      }
    }
  }

  // ---------------------------------------------------------------------------
  // Rebuild StreamingRelationV2 if provided schema tracking log provided
  // ---------------------------------------------------------------------------

  /** The data-schema seeded into the tracking log by [[seedSchemaLogWithExtraColumn]]. */
  private val seededFieldNames: Seq[String] = Seq("id", "extra")

  private def buildStreamingRelationV2(
      table: DeltaV2Table, extraOptions: Map[String, String]): StreamingRelationV2 = {
    StreamingRelationV2(
      source = None,
      sourceName = "delta",
      table = table,
      extraOptions = new CaseInsensitiveStringMap(extraOptions.asJava),
      output = toAttributes(table.schema),
      catalog = None,
      identifier = Some(table.getIdentifier),
      v1Relation = None)
  }

  /**
   * Pre-seed the schema-tracking log at `schemaLogPath` with a 2-column schema
   * (`id LONG, extra STRING`) that differs from the underlying snapshot's 1-column schema
   */
  private def seedSchemaLogWithExtraColumn(tablePath: String, schemaLogPath: String): Unit = {
    val deltaLog = DeltaLog.forTable(spark, tablePath)
    val snapshotManager =
      new PathBasedSnapshotManager(
        tablePath,
        new KernelContext(deltaLog.options, deltaLog.store))
    val tableId = snapshotManager.loadLatestSnapshot.metadata.getId
    val trackingLog = DeltaSourceMetadataTrackingLog.create(
      spark, schemaLogPath, tableId, tablePath, parameters = Map.empty[String, String])
    val customSchemaJson =
      """{"type":"struct","fields":[
        |{"name":"id","type":"long","nullable":true,"metadata":{}},
        |{"name":"extra","type":"string","nullable":true,"metadata":{}}]}""".stripMargin
    val emptyPartitionJson = """{"type":"struct","fields":[]}"""
    val seededEntry = PersistedMetadata(
      tableId,
      deltaCommitVersion = 0L,
      dataSchemaJson = customSchemaJson,
      partitionSchemaJson = emptyPartitionJson,
      sourceMetadataPath = tablePath + "/_delta_log/_streaming_metadata")
    trackingLog.writeNewMetadata(seededEntry, replaceCurrent = false)
  }

  /** Asserts the table's schema matches the entry written by [[seedSchemaLogWithExtraColumn]]. */
  private def assertSchemaMatchesSeededLogEntry(table: DeltaV2Table): Unit = {
    assert(table.schema.fieldNames.toSeq == seededFieldNames)
    assert(table.schema.fields(1).dataType == StringType)
  }

  /**
   * Build a catalog-backed DeltaV2Table rooted at `tableLocationUri`. Mirrors the common production
   * path through DeltaCatalog and is the default for tests that do not specifically distinguish
   * between path-based and catalog-based construction.
   */
  private def buildCatalogBasedSparkTable(
      tableLocationUri: URI, options: JHashMap[String, String]): DeltaV2Table = {
    val catalogTable = createCatalogTable(tableLocationUri, ucManaged = false)
    val identifier = Identifier.of(
      catalogTable.identifier.database.toArray, catalogTable.identifier.table)
    new DeltaV2Table(identifier, catalogTable, options)
  }

  private def applyReadOptions(plan: LogicalPlan): LogicalPlan = {
    new ApplyV2ReadOptions().apply(plan)
  }

  test("schema-tracking rebuild: path-based DeltaV2Table picks up the persisted schema") {
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val tablePath = tableDir.getCanonicalPath
        createDeltaTable(tablePath) // snapshot schema: id BIGINT
        val schemaLogPath = schemaLogDir.getCanonicalPath
        seedSchemaLogWithExtraColumn(tablePath, schemaLogPath)

        val identifier = Identifier.of(Array("default"), "tbl")
        val table = new DeltaV2Table(identifier, tablePath)
        assert(!table.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION))

        val plan = buildStreamingRelationV2(
          table, Map(DeltaOptions.SCHEMA_TRACKING_LOCATION -> schemaLogPath))
        val result = applyReadOptions(plan)
        assertV2(result)
        val rebuiltTable = result.asInstanceOf[StreamingRelationV2].table.asInstanceOf[DeltaV2Table]

        assert(rebuiltTable ne table, "rebuild should produce a new DeltaV2Table")
        assert(rebuiltTable.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION))
        assert(rebuiltTable.getOptions.get(DeltaOptions.SCHEMA_TRACKING_LOCATION) ==
          schemaLogPath)
        assert(!rebuiltTable.getCatalogTable.isPresent,
          "path branch should not have catalogTable")
        // Rebuilt schema is driven by the persisted entry, not the snapshot.
        assertSchemaMatchesSeededLogEntry(rebuiltTable)
        // And the rule's output is re-derived from that rebuilt schema.
        assert(result.output.map(_.name) == seededFieldNames)
        val originalId = plan.output.head
        assert(result.output.head.exprId == originalId.exprId)
        val replacement = toAttributes(rebuiltTable.schema)
        val appended = ApplyV2ReadOptions.preserveOutputIds(
          plan.output, replacement, spark.sessionState.conf.resolver).last
        assert(appended.exprId == replacement.last.exprId)

        val upperCasePlan = plan.copy(output = Seq(originalId.withName("ID")))
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "false") {
          val matched = applyReadOptions(upperCasePlan).output.head
          assert(matched.name == "id" && matched.exprId == originalId.exprId)
        }
        withSQLConf(SQLConf.CASE_SENSITIVE.key -> "true") {
          assert(applyReadOptions(upperCasePlan).output.head.exprId != originalId.exprId)
        }

        // The tracked schema still wins when a previously bound column has changed.
        for (oldId <- Seq(originalId.withName("old_id"), originalId.withDataType(StringType),
            originalId.withNullability(false))) {
          val rewritten = applyReadOptions(plan.copy(output = Seq(oldId)))
          assert(rewritten.schema == result.schema)
          assert(!rewritten.outputSet.contains(oldId))
        }

        val trackedExtra = replacement.last
        val twoColumnPlan = plan.copy(output = Seq(originalId, trackedExtra))
        val shortened = ApplyV2ReadOptions.preserveOutputIds(
          twoColumnPlan.output, replacement.take(1), spark.sessionState.conf.resolver)
        assert(shortened.map(_.exprId) == Seq(originalId.exprId))

        for (oldExtra <- Seq(trackedExtra.withName("old_extra"),
            trackedExtra.withDataType(originalId.dataType), trackedExtra.withNullability(false))) {
          val rewritten = applyReadOptions(plan.copy(output = Seq(originalId, oldExtra)))
          assert(rewritten.schema == result.schema)
          assert(rewritten.output.head.exprId == originalId.exprId)
          assert(!rewritten.outputSet.contains(oldExtra))
        }

        // Idempotent: re-applying the rule does not rebuild a second time.
        val reappliedResult = applyReadOptions(result).asInstanceOf[StreamingRelationV2]
        assert(reappliedResult.table eq rebuiltTable, "re-applying rule should not rebuild")
      }
    }
  }

  test("preserveOutputIds matches columns by name and keeps the replacement order") {
    val original = toAttributes(new StructType()
      .add("id", "long").add("extra", "string").add("s", "string"))
    val replacement = toAttributes(new StructType()
      .add("s", "string").add("id", "long").add("new_column", "string"))
    val matched = ApplyV2ReadOptions.preserveOutputIds(
      original, replacement, spark.sessionState.conf.resolver)
    assert(matched.map(_.name) == replacement.map(_.name))
    assert(matched.take(2).map(_.exprId) == Seq(original(2).exprId, original.head.exprId))
    assert(matched.last.exprId == replacement.last.exprId)
    assert(matched.map(_.dataType) == replacement.map(_.dataType))
  }

  test("schema-tracking rebuild gives a column a new ID when a nested field becomes nullable") {
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val path = tableDir.getCanonicalPath
        sql("SELECT named_struct('value', CAST(NULL AS STRING)) AS payload")
          .write.format("delta").save(path)
        val table = new DeltaV2Table(Identifier.of(Array("default"), "tbl"), path)
        val plan = buildStreamingRelationV2(
          table, Map(DeltaOptions.SCHEMA_TRACKING_LOCATION -> schemaLogDir.getCanonicalPath))
        val oldPayload = plan.output.head.withDataType(
          new StructType().add("value", StringType, nullable = false))
        val result = applyReadOptions(plan.copy(output = Seq(oldPayload)))
        assert(result.output.head.dataType == new StructType().add("value", StringType))
        assert(result.output.head.exprId != oldPayload.exprId)
      }
    }
  }

  test("schema-tracking rebuild: catalog-based DeltaV2Table picks up the persisted schema and " +
      "keeps its CatalogTable") {
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val tablePath = tableDir.getCanonicalPath
        createDeltaTable(tablePath)
        val schemaLogPath = schemaLogDir.getCanonicalPath
        seedSchemaLogWithExtraColumn(tablePath, schemaLogPath)

        val table = buildCatalogBasedSparkTable(tableDir.toURI, new JHashMap[String, String]())
        assert(!table.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION))
        assert(table.getCatalogTable.isPresent)

        val plan = buildStreamingRelationV2(
          table, Map(DeltaOptions.SCHEMA_TRACKING_LOCATION -> schemaLogPath))
        val result = applyReadOptions(plan)
        assertV2(result)
        val rebuiltTable = result.asInstanceOf[StreamingRelationV2].table.asInstanceOf[DeltaV2Table]

        assert(rebuiltTable.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION))
        assert(rebuiltTable.getCatalogTable.isPresent,
          "catalog branch should keep CatalogTable")
        assertSchemaMatchesSeededLogEntry(rebuiltTable)
      }
    }
  }

  test("schema-tracking rebuild: triggered by SCHEMA_TRACKING_LOCATION_ALIAS option key") {
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val tablePath = tableDir.getCanonicalPath
        createDeltaTable(tablePath)
        val schemaLogPath = schemaLogDir.getCanonicalPath
        seedSchemaLogWithExtraColumn(tablePath, schemaLogPath)

        val table = buildCatalogBasedSparkTable(tableDir.toURI, new JHashMap[String, String]())

        val plan = buildStreamingRelationV2(
          table, Map(DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS -> schemaLogPath))
        val result = applyReadOptions(plan)
        assertV2(result)
        val rebuiltTable = result.asInstanceOf[StreamingRelationV2].table.asInstanceOf[DeltaV2Table]

        assert(rebuiltTable.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS))
        assert(rebuiltTable.getOptions.get(DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS) ==
          schemaLogPath)
        assertSchemaMatchesSeededLogEntry(rebuiltTable)
      }
    }
  }

  test("schema-tracking rebuild: skipped when extraOptions has no schema-tracking option") {
    withTempDir { tableDir =>
      val tablePath = tableDir.getCanonicalPath
      createDeltaTable(tablePath)
      val table = buildCatalogBasedSparkTable(tableDir.toURI, new JHashMap[String, String]())

      val plan = buildStreamingRelationV2(table, Map.empty)
      val result = applyReadOptions(plan)
      assert(result eq plan, "no rebuild expected when schema-tracking option not present")
    }
  }

  test("schema-tracking rebuild: skipped when DeltaV2Table already carries the " +
      "schema-tracking option") {
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val tablePath = tableDir.getCanonicalPath
        createDeltaTable(tablePath)
        val schemaLogPath = schemaLogDir.getCanonicalPath
        val tableOptions = new JHashMap[String, String]()
        tableOptions.put(DeltaOptions.SCHEMA_TRACKING_LOCATION, schemaLogPath)
        val table = buildCatalogBasedSparkTable(tableDir.toURI, tableOptions)
        assert(table.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION))

        val plan = buildStreamingRelationV2(
          table, Map(DeltaOptions.SCHEMA_TRACKING_LOCATION -> schemaLogPath))
        val result = applyReadOptions(plan)
        assert(result eq plan, "no rebuild expected when table already carries the option")
      }
    }
  }

  test("shouldPropagateSchemaTrackingToTable: true iff only the read options set the location") {
    val canonical = DeltaOptions.SCHEMA_TRACKING_LOCATION
    val alias = DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS
    Seq(
      // (read option key, table option key, expected)
      // Neither side carries the option -> no propagation needed.
      (None, None, false),
      // Read side has the option, table side does not -> propagate. Both option keys are
      // recognized on the read side.
      (Some(canonical), None, true),
      (Some(alias), None, true),
      // Table side carries the option (canonical or alias) -> already propagated.
      (Some(canonical), Some(canonical), false),
      (Some(canonical), Some(alias), false),
      // Option lookups on both sides are case-insensitive.
      (Some(canonical.toUpperCase(Locale.ROOT)), None, true),
      (Some(canonical), Some(canonical.toUpperCase(Locale.ROOT)), false)
    ).foreach { case (readKey, tableKey, expected) =>
      val readOptions = new CaseInsensitiveStringMap(readKey.map(_ -> "/some/path").toMap.asJava)
      val tableOptions = tableKey.map(_ -> "/some/path").toMap.asJava
      assert(
        ApplyV2ReadOptions.shouldPropagateSchemaTrackingToTable(readOptions, tableOptions) ===
          expected,
        s"read key: $readKey, table key: $tableKey")
    }
  }

  test("schema-tracking via V1 StreamingRelation: option propagates through V1 -> V2 conversion") {
    // Counterpart to the V2 rebuild tests above: those start from StreamingRelationV2 and exercise
    // the rebuild branch. This test starts from a V1 StreamingRelation carrying the schema-tracking
    // option in dataSource.options, and verifies the V1 -> V2 conversion branch hands the option to
    // the new DeltaV2Table so its schema is driven by the persisted log entry.
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val tablePath = tableDir.getCanonicalPath
        createDeltaTable(tablePath)
        val schemaLogPath = schemaLogDir.getCanonicalPath
        seedSchemaLogWithExtraColumn(tablePath, schemaLogPath)

        val catalogTable = createCatalogTable(tableDir.toURI, ucManaged = false)
        val dataSource = DataSource(
          sparkSession = spark,
          userSpecifiedSchema = None,
          className = "delta",
          options = Map(
            "path" -> tablePath,
            DeltaOptions.SCHEMA_TRACKING_LOCATION -> schemaLogPath),
          catalogTable = Some(catalogTable))
        val plan = StreamingRelation(dataSource)

        // STRICT mode forces V1 -> V2 conversion in ApplyV2Streaming.
        withSQLConf(DeltaSQLConf.V2_ENABLE_MODE.key -> "STRICT") {
          val result = applyRules(plan)
          assertV2(result)
          val convertedTable =
            result.asInstanceOf[StreamingRelationV2].table.asInstanceOf[DeltaV2Table]
          assert(convertedTable.getOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION))
          assert(convertedTable.getOptions.get(DeltaOptions.SCHEMA_TRACKING_LOCATION) ==
            schemaLogPath)
          // Schema is driven by the seeded log entry, not the underlying snapshot.
          assertSchemaMatchesSeededLogEntry(convertedTable)
          assert(result.output.map(_.name) == seededFieldNames)
        }
      }
    }
  }

  test("CDC + schema-tracking co-occurrence: single rebuild applies both transformations") {
    withTempDir { tableDir =>
      withTempDir { schemaLogDir =>
        val tablePath = tableDir.getCanonicalPath
        createDeltaTable(tablePath)
        val schemaLogPath = schemaLogDir.getCanonicalPath
        seedSchemaLogWithExtraColumn(tablePath, schemaLogPath)

        val table = buildCatalogBasedSparkTable(tableDir.toURI, new JHashMap[String, String]())
        val plan = buildStreamingRelationV2(table, Map(
          DeltaOptions.SCHEMA_TRACKING_LOCATION -> schemaLogPath,
          DeltaOptions.CDC_READ_OPTION -> "true"))

        val result = applyReadOptions(plan)
        assertV2(result)
        val rebuilt = result.asInstanceOf[StreamingRelationV2].table.asInstanceOf[DeltaV2Table]

        // Both options land on the rebuilt table in a single pass.
        assert(rebuilt.getOptions.get(DeltaOptions.SCHEMA_TRACKING_LOCATION) == schemaLogPath)
        assert(rebuilt.getOptions.get(DeltaOptions.CDC_READ_OPTION) == "true")
        // Schema reflects both transformations: seeded log columns + appended CDC columns.
        val expected = Seq(
          "id", "extra",
          CDCReader.CDC_TYPE_COLUMN_NAME,
          CDCReader.CDC_COMMIT_VERSION,
          CDCReader.CDC_COMMIT_TIMESTAMP)
        assert(result.output.map(_.name) == expected,
          s"Expected $expected, got: ${result.output.map(_.name)}")

        // Idempotent: a second pass leaves the rebuilt table in place.
        val reapplied = applyReadOptions(result).asInstanceOf[StreamingRelationV2]
        assert(reapplied.table eq rebuilt, "re-applying rule should not rebuild")
      }
    }
  }
}
