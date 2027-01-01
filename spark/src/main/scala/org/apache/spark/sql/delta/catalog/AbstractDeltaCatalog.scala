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

package org.apache.spark.sql.delta.catalog

// scalastyle:off import.ordering.noEmptyLine
import java.sql.Timestamp
import java.util
import java.util.Locale

import scala.collection.JavaConverters._
import scala.collection.immutable.ListMap
import scala.collection.mutable

import io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorClient.UC_TABLE_ID_KEY
import io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorClient.UC_TABLE_ID_KEY_OLD
import org.apache.spark.sql.delta.shims.ObjectTypeShims
import org.apache.spark.sql.delta.skipping.clustering.ClusteredTableUtils
import org.apache.spark.sql.delta.skipping.clustering.temp.{ClusterBy, ClusterBySpec}
import org.apache.spark.sql.delta.skipping.clustering.temp.{ClusterByTransform => TempClusterByTransform}
import org.apache.spark.sql.delta.{ColumnWithDefaultExprUtils, DeltaConfigs, DeltaErrors, DeltaTableUtils}
import org.apache.spark.sql.delta.{DeltaOptions, IdentityColumn}
import org.apache.spark.sql.delta.DeltaTableIdentifier.gluePermissionError
import org.apache.spark.sql.delta.Snapshot
import org.apache.spark.sql.delta.commands._
import org.apache.spark.sql.delta.constraints.{AddConstraint, DropConstraint}
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.redirect.RedirectFeature
import org.apache.spark.sql.delta.schema.SchemaUtils
import org.apache.spark.sql.delta.serverSidePlanning.ServerSidePlannedTable
import org.apache.spark.sql.delta.sources.{DeltaDataSource, DeltaSourceUtils, DeltaSQLConf}
import org.apache.spark.sql.delta.stats.StatisticsCollection
import org.apache.spark.sql.delta.tablefeatures.DropFeature
import org.apache.spark.sql.delta.util.{Utils => DeltaUtils}
import org.apache.spark.sql.delta.util.PartitionUtils
import org.apache.hadoop.fs.Path

import org.apache.spark.SparkException
import org.apache.spark.internal.MDC
import org.apache.spark.sql.{AnalysisException, DataFrame, SparkSession}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.catalyst.analysis.{NoSuchDatabaseException, NoSuchNamespaceException, NoSuchTableException, UnresolvedAttribute, UnresolvedFieldName, UnresolvedFieldPosition}
import org.apache.spark.sql.catalyst.catalog.{BucketSpec, CatalogTable, CatalogTableType, CatalogUtils, SessionCatalog}
import org.apache.spark.sql.catalyst.plans.logical.{LogicalPlan, QualifiedColType, QualifiedColTypeShims, SyncIdentity}
import org.apache.spark.sql.catalyst.util.{GeneratedColumn => SparkGeneratedColumn, IdentityColumn => SparkIdentityColumn}
import org.apache.spark.sql.connector.catalog.{CatalogExtension, CatalogV2Util, Column, DelegatingCatalogExtension, Identifier, StagedTable, StagingTableCatalog, SupportsWrite, Table, TableCapability, TableCatalog, TableCatalogCapability, TableChange, V1Table}
import org.apache.spark.sql.connector.catalog.TableCapability._
import org.apache.spark.sql.connector.catalog.TableChange._
import org.apache.spark.sql.connector.expressions.{FieldReference, IdentityTransform, Literal, NamedReference, Transform}
import org.apache.spark.sql.connector.write.{LogicalWriteInfo, SupportsTruncate, V1Write, WriteBuilder}
import org.apache.spark.sql.execution.datasources.{DataSource, PartitioningUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.sources.InsertableRelation
import org.apache.spark.sql.types.{IntegerType, LongType, MetadataBuilder, StructField, StructType}
import org.apache.spark.sql.util.CaseInsensitiveStringMap


/**
 * V1 legacy implementation. Use [[org.apache.spark.sql.delta.catalog.DeltaCatalog]] instead.
 * See spark-unified/src/main/java/org/apache/spark/sql/delta/catalog/DeltaCatalog.java
 */
class DeltaCatalogV1 extends AbstractDeltaCatalog

/**
 * Shared type for Delta catalog implementations. It bundles the catalog interfaces a Delta catalog
 * must satisfy. This is currently implemented by the DeltaCatalog and the forwarding wrapper
 * [[DeltaV2SparkTransactionCatalog]]. It allows the wrapper to stay castable to
 * namespace/function/staging operations. It also makes sure the wrapper does not carry any
 * (unwanted) state.
 *
 * Only declare a method here if it is NOT on a Spark catalog interface. The wrapper's forwarding
 * completeness is enforced by the reflection test in `DeltaV2SparkTransactionCatalogSuite`.
 */
trait DeltaCatalogLike
  extends TableCatalog
  with CatalogExtension
  with StagingTableCatalog {

}

/**
 * Base class for Dsv2 catalog implementation, it contains all dsv1 based connector logic.
 * Introduced for compatibility purpose in the implementation of dsv2 based connector
 */
class AbstractDeltaCatalog extends DelegatingCatalogExtension
  with DeltaCatalogLike
  with SupportsPathIdentifier
  with DeltaLogging
  with AbstractDeltaCatalogShims {


  val spark = SparkSession.active

  // Captured from `initialize` so `deltaCatalogClient` can be built lazily (see its docs). Using
  // the `initialize` name directly rather than `name()`, which delegates to the (possibly unset)
  // delegate catalog.
  private var catalogName: String = _
  private var catalogOptions: CaseInsensitiveStringMap = _

  /**
   * When defined, table operations are routed through this client instead of through the
   * [[org.apache.spark.sql.connector.catalog.DelegatingCatalogExtension]] delegate that
   * `AbstractDeltaCatalog` normally relies on. This lets the catalog inject custom
   * interactions (e.g. talking to a REST endpoint, catalog-specific property handling,
   * storage-credential vending) rather than going through the Spark
   * [[org.apache.spark.sql.connector.catalog.TableCatalog]] API.
   *
   * Evaluated lazily rather than in `initialize` because the decision depends on
   * [[isUnityCatalog]], which reads the [[DelegatingCatalogExtension]] delegate. Spark's
   * `CatalogManager` calls `initialize` *before* `setDelegateCatalog` for the session catalog,
   * so the delegate isn't available yet during `initialize`; it is by the time any table
   * operation (the only reader of this client) runs.
   */
  private[catalog] lazy val deltaCatalogClient: Option[AbstractDeltaCatalogClient] =
    if (isUnityCatalog) {
      AbstractDeltaCatalogClient.fromCatalogOptionsIfEnabled(
        catalogName, catalogOptions, super.loadTable)
    } else {
      None
    }

  override def initialize(name: String, options: CaseInsensitiveStringMap): Unit = {
    super.initialize(name, options)
    catalogName = name
    catalogOptions = options
    // V2_TRANSACTIONS_ENABLED and this catalog's transactionality must agree (enabled <=>
    // transactional catalog). No-op below Spark 4.2 (see AbstractDeltaCatalogShims).
    checkTransactionalCatalogConsistency()
  }

  override def capabilities(): util.Set[TableCatalogCapability] = {
    val capabilities = new util.HashSet[TableCatalogCapability](super.capabilities())
    capabilities.add(TableCatalogCapability.SUPPORT_COLUMN_DEFAULT_VALUE)
    capabilities.add(TableCatalogCapability.SUPPORTS_CREATE_TABLE_WITH_GENERATED_COLUMNS)
    capabilities.add(TableCatalogCapability.SUPPORTS_CREATE_TABLE_WITH_IDENTITY_COLUMNS)
    ObjectTypeShims.catalogCapability.foreach(c => capabilities.add(c))
    capabilities
  }

  private lazy val isUnityCatalog: Boolean = {
    val delegateField = classOf[DelegatingCatalogExtension].getDeclaredField("delegate")
    delegateField.setAccessible(true)
    delegateField.get(this).getClass.getCanonicalName.startsWith("io.unitycatalog.")
  }

  /** Converts Spark's generated- and identity-column metadata into the keys persisted by Delta. */
  private def convertColumnMetadata(schema: StructType): StructType = {
    StructType(schema.fields.map { field =>
      if (field.metadata.contains(SparkGeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY)) {
        val expression = field.metadata.getString(
          SparkGeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY)
        field.copy(metadata = new MetadataBuilder()
          .withMetadata(field.metadata)
          .remove(SparkGeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY)
          .putString(DeltaSourceUtils.GENERATION_EXPRESSION_METADATA_KEY, expression)
          .build())
      } else if (field.metadata.contains(SparkIdentityColumn.IDENTITY_INFO_START)) {
        if (field.dataType != LongType) {
          throw DeltaErrors.identityColumnDataTypeNotSupported(field.dataType)
        }
        val step = field.metadata.getLong(SparkIdentityColumn.IDENTITY_INFO_STEP)
        if (step == 0L) {
          throw DeltaErrors.identityColumnIllegalStep()
        }
        field.copy(metadata = new MetadataBuilder()
          .withMetadata(field.metadata)
          .remove(SparkIdentityColumn.IDENTITY_INFO_START)
          .remove(SparkIdentityColumn.IDENTITY_INFO_STEP)
          .remove(SparkIdentityColumn.IDENTITY_INFO_ALLOW_EXPLICIT_INSERT)
          .putLong(
            DeltaSourceUtils.IDENTITY_INFO_START,
            field.metadata.getLong(SparkIdentityColumn.IDENTITY_INFO_START))
          .putLong(DeltaSourceUtils.IDENTITY_INFO_STEP, step)
          .putBoolean(
            DeltaSourceUtils.IDENTITY_INFO_ALLOW_EXPLICIT_INSERT,
            field.metadata.getBoolean(SparkIdentityColumn.IDENTITY_INFO_ALLOW_EXPLICIT_INSERT))
          .build())
      } else {
        field
      }
    })
  }

  /**
   * Creates a Delta table
   *
   * @param ident The identifier of the table
   * @param schema The schema of the table
   * @param partitions The partition transforms for the table
   * @param allTableProperties The table properties that configure the behavior of the table or
   *                           provide information about the table
   * @param writeOptions Options specific to the write during table creation or replacement
   * @param sourceQuery A query if this CREATE request came from a CTAS or RTAS
   * @param operation The specific table creation mode, whether this is a Create/Replace/Create or
   *                  Replace
   */
  private def createDeltaTable(
      ident: Identifier,
      inputSchema: StructType,
      partitions: Array[Transform],
      allTableProperties: util.Map[String, String],
      writeOptions: Map[String, String],
      sourceQuery: Option[DataFrame],
      operation: TableCreationModes.CreationMode
    ): Table = recordFrameProfile(
        "DeltaCatalog", "createDeltaTable") {
    var newSchema = convertColumnMetadata(ObjectTypeShims.encode(inputSchema))
    // `delta.*` properties carried forward from a catalog-managed REPLACE that this Delta version
    // does not recognize arrive tagged with [[AbstractDeltaCatalogClient.CARRY_FORWARD_PREFIX]].
    // Collect them (prefix stripped) and exclude the tagged entries from `tableProperties` -- the
    // map that becomes `tableDesc.properties` and is fed to `DeltaConfigs.validateConfigurations`.
    // This keeps the literal prefixed key from being persisted and lets the real key skip the
    // unknown-key check that would otherwise reject it. They are NOT dropped from the commit:
    // re-merged into the solidified table below, they land in the committed metadata configuration
    // like any other table property.
    val carriedForwardProps = allTableProperties.asScala.collect {
      case (k, v) if k.startsWith(AbstractDeltaCatalogClient.CARRY_FORWARD_PREFIX) =>
        k.stripPrefix(AbstractDeltaCatalogClient.CARRY_FORWARD_PREFIX) -> v
    }.toMap
    // These two keys are tableProperties in data source v2 but not in v1, so we have to filter
    // them out. Otherwise property consistency checks will fail.
    val tableProperties = allTableProperties.asScala.filterKeys {
      case k if k.startsWith(AbstractDeltaCatalogClient.CARRY_FORWARD_PREFIX) => false
      case TableCatalog.PROP_LOCATION => false
      case TableCatalog.PROP_PROVIDER => false
      case TableCatalog.PROP_COMMENT => false
      case TableCatalog.PROP_OWNER => false
      case TableCatalog.PROP_EXTERNAL => false
      // `is_managed_location` is a reserved v2 catalog property used only to signal that the
      // table location is system-generated (see `isManagedLocation` below). It is not a real
      // Delta table property, so filter it out to avoid leaking it into the table metadata.
      case TableCatalog.PROP_IS_MANAGED_LOCATION => false
      case "path" => false
      case "option.path" => false
      case _ => true
    }.toMap
    val (partitionColumns, maybeBucketSpec, maybeClusterBySpec) = convertTransforms(partitions)
    validateClusterBySpec(maybeClusterBySpec, newSchema)
    // Check partition columns are not IDENTITY columns.
    partitionColumns.foreach { colName =>
      if (ColumnWithDefaultExprUtils.isIdentityColumn(newSchema(colName))) {
        throw DeltaErrors.identityColumnPartitionNotSupported(colName)
      }
    }
    var newPartitionColumns = partitionColumns
    var newBucketSpec = maybeBucketSpec
    val conf = spark.sessionState.conf
    allTableProperties.asScala
      .get(DeltaConfigs.DATA_SKIPPING_STATS_COLUMNS.key)
      .foreach(StatisticsCollection.validateDeltaStatsColumns(newSchema, partitionColumns, _))
    val isByPath = isPathIdentifier(ident)
    if (isByPath && !conf.getConf(DeltaSQLConf.DELTA_LEGACY_ALLOW_AMBIGUOUS_PATHS)
      && allTableProperties.containsKey("location")
      // The location property can be qualified and different from the path in the identifier, so
      // we check `endsWith` here.
      && Option(allTableProperties.get("location")).exists(!_.endsWith(ident.name()))
    ) {
      throw DeltaErrors.ambiguousPathsInCreateTableException(
        ident.name(), allTableProperties.get("location"))
    }
    val location = if (isByPath) {
      Option(ident.name())
    } else {
      Option(allTableProperties.get("location"))
    }
    val id = {
      // Preserve the catalog name in the V1 identifier for Unity Catalog because this `id`
      // becomes `tableDesc.identifier` for the rest of the create/replace flow. Downstream
      // catalog-update logic reads `table.identifier.catalog`; without it, the table looks like
      // an unqualified V1 table and catalog updates route through the current/session catalog
      // instead of the delegated Unity Catalog entry.
      val base = TableIdentifier(ident.name(), ident.namespace().lastOption)
      if (isUnityCatalog) {
        base.copy(catalog = Some(name())) // `name()` here is the catalog name.
      } else {
        base
      }
    }
    var locUriOpt = location.map(CatalogUtils.stringToURI)
    val existingTableOpt = getExistingTableIfExists(id, Some(ident), operation)
    // PROP_IS_MANAGED_LOCATION indicates that the table location is not user-specified but
    // system-generated. The table should be created as managed table in this case.
    val isManagedLocation = Option(allTableProperties.get(TableCatalog.PROP_IS_MANAGED_LOCATION))
      .exists(_.equalsIgnoreCase("true"))
    // Note: Spark generates the table location for managed tables in
    // `DeltaCatalog#delegate#createTable`, so `isManagedLocation` should never be true if
    // Unity Catalog is not involved. For safety we also check `isUnityCatalog` here.
    val respectManagedLoc = isUnityCatalog || DeltaUtils.isTesting
    val tableType = if (location.isEmpty || (isManagedLocation && respectManagedLoc)) {
      CatalogTableType.MANAGED
    } else {
      CatalogTableType.EXTERNAL
    }
    val loc = locUriOpt
      .orElse(existingTableOpt.flatMap(_.storage.locationUri))
      .getOrElse(spark.sessionState.catalog.defaultTablePath(id))
    val storage = DataSource.buildStorageFormatFromOptions(writeOptions)
      .copy(locationUri = Option(loc))
    val commentOpt = Option(allTableProperties.get("comment"))


    var tableDesc = new CatalogTable(
      identifier = id,
      tableType = tableType,
      storage = storage,
      schema = newSchema,
      provider = Some(DeltaSourceUtils.ALT_NAME),
      partitionColumnNames = newPartitionColumns,
      bucketSpec = newBucketSpec,
      properties = tableProperties,
      comment = commentOpt
    )

    val withDb = {
      val solidified = verifyTableAndSolidify(
        tableDesc,
        None,
        maybeClusterBySpec
      )
      // Solidify validates `tableDesc.properties`; the carried-forward keys were held out above so
      // validation can't reject them, then merged into the solidified table here. `withDb` is what
      // `CreateDeltaTableCommand` commits, so these keys end up in the new metadata's
      // configuration.
      if (carriedForwardProps.isEmpty) solidified
      else solidified.copy(properties = solidified.properties ++ carriedForwardProps)
    }

    val writer = sourceQuery.map { df =>
      val catalogTbl = Some(tableDesc)
      // For safety, only extract the file system options here, to create deltaLog.
      val fileSystemOptions = writeOptions.filter { case (k, _) =>
        DeltaTableUtils.validDeltaTableHadoopPrefixes.exists(k.startsWith)
      }
      val deltaOptions = new DeltaOptions(
        withDb.storage.properties, spark.sessionState.conf)
      if (deltaOptions.isReplaceOnOrUsingDefined) {
        if (deltaOptions.replaceOn.isDefined && !spark.sessionState.conf.getConf(
            DeltaSQLConf.REPLACE_ON_OPTION_IN_DATAFRAME_WRITER_ENABLED)) {
          throw DeltaErrors.operationNotSupportedException("replaceOn")
        } else if (deltaOptions.replaceUsing.isDefined && !spark.sessionState.conf.getConf(
            DeltaSQLConf.REPLACE_USING_OPTION_IN_DATAFRAME_WRITER_ENABLED)) {
          throw DeltaErrors.operationNotSupportedException("replaceUsing")
        }
      }
      val writeCmd = WriteIntoDelta(
        DeltaUtils.getDeltaLogFromTableOrPath(spark, existingTableOpt,
          new Path(loc), fileSystemOptions),
        operation.mode,
        deltaOptions,
        withDb.partitionColumnNames,
        withDb.properties ++ commentOpt.map("comment" -> _),
        df,
        catalogTbl,
        schemaInCatalog = if (newSchema != inputSchema) Some(newSchema) else None)
      if (deltaOptions.isReplaceOnOrUsingDefined &&
          CreateDeltaTableLikeShims.isV1WriterSaveAsTableOverwrite(
            deltaOptions, operation.mode)) {
        DeltaInsertReplaceOnOrUsingCommand.createCmdForSaveAndSaveAsTable(
          deltaTable = DeltaTableV2(
            spark = spark,
            path = writeCmd.deltaLog.dataPath,
            catalogTable = catalogTbl),
          data = df,
          writeCmd = writeCmd,
          apiOrigin = InsertReplaceOnOrUsingAPIOrigin.DFv1SaveAsTable)
      } else {
        writeCmd
      }
    }

    CreateDeltaTableCommand(
      withDb,
      existingTableOpt,
      operation.mode,
      writer,
      operation,
      tableByPath = isByPath,
      allowCatalogManaged = isUnityCatalog && tableType == CatalogTableType.MANAGED,
      // We should invoke the Spark catalog plugin API to create the table, to
      // respect third party catalogs.
      // TODO: Spark `V2SessionCatalog` mistakenly treat tables with location as EXTERNAL table.
      //       Before this bug is fixed, we should only call the catalog plugin API to create tables
      //       if UC is enabled to replace `V2SessionCatalog`.
      createTableFunc = Option.when(isUnityCatalog) {
        (params: CreateTableFuncParams) => {
          val v1Table = params.v1Table
          val snapshot = params.snapshot
          // Route to the deltaCatalogClient only for MANAGED Delta creates when this client is
          // wired in. EXTERNAL Delta and the no-client case stay on the legacy `super.createTable`
          // path so existing behavior is preserved.
          deltaCatalogClient match {
            case Some(client) if v1Table.tableType == CatalogTableType.MANAGED =>
              client.createTable(
                ident,
                v1Table,
                snapshot.metadata,
                snapshot.domainMetadata,
                snapshot.protocol,
                snapshot.timestamp,
                params.uniformMetadata)
            case _ =>
              // The legacy setting can retain temporary filesystem credentials in storage
              // properties. Keep them out of the properties passed to the delegate catalog.
              val tableForCatalog = v1Table.copy(storage = v1Table.storage.copy(
                properties = AbstractDeltaCatalog.withoutFileSystemOptions(
                  v1Table.storage.properties)))
              val t = V1Table(tableForCatalog)
              super.createTable(ident, t.columns(), t.partitioning, t.properties)
          }
        }
      }).run(spark)

    loadTable(ident)
  }

  override def loadTable(ident: Identifier): Table = recordFrameProfile(
      "DeltaCatalog", "loadTable") {
    try {
      val table = deltaCatalogClient
        .map(_.loadTable(ident))
        .getOrElse(super.loadTable(ident))

      table match {
        case v1: V1Table if DeltaTableUtils.isDeltaTable(v1.catalogTable) =>
          // Server-side planning only applies to Delta tables. Attempt it here, inside the
          // Delta-`V1Table` branch, rather than on every loaded table: a non-Delta table or a
          // catalog-specific shape (e.g. Unity Catalog's `MetadataTable` wrapping a `ViewInfo`
          // for a metric view) must flow through the `case o => o` fallthrough unchanged so the
          // resolver can route it correctly. Capturing those in `ServerSidePlannedTable.tryCreate`
          // would short-circuit view loading.
          //
          // Gate on the cheap config flag so the SSP-off path stays the lazy `loadCatalogTable`.
          //
          // SSP is the fallback for tables with *no* vended credentials, so for the case it
          // targets -- a credential-less UC table -- we must not force a `_delta_log` read while
          // deciding to use it. Both inputs to `tryCreate` are therefore sourced from the raw
          // `V1Table`, which needs no such read:
          //   - credentials: read from the `V1Table`'s `option.fs.*` properties. (A `DeltaTableV2`
          //     both strips `fs.*` and forces `initialSnapshot` via `properties()`.)
          //   - schema: use the `V1Table` schema, which the delegate (UC) already populates.
          //     Only fall back to `DeltaTableV2.schema()` when it is empty -- an HMS Delta table,
          //     whose schema lives solely in the log, so the log is the last-resort schema source
          //     and the read is unavoidable rather than a bet on credentials being present. (This
          //     HMS case has credentials in practice, so the read succeeds; the "no `_delta_log`
          //     read" guarantee holds for the credential-less UC case, not universally.)
          if (ServerSidePlannedTable.isEnabled(spark)) {
            val deltaTable = loadCatalogTable(ident, v1.catalogTable)
            val tableSchema = if (v1.schema.nonEmpty) v1.schema else deltaTable.schema()
            ServerSidePlannedTable
              .tryCreate(spark, ident, deltaTable, isUnityCatalog,
                hasCredentials = ServerSidePlannedTable.hasCredentials(v1),
                tableSchema = tableSchema)
              .getOrElse(deltaTable)
          } else {
            loadCatalogTable(ident, v1.catalogTable)
          }
        case o => o
      }
    } catch {
      case e @ (
        _: NoSuchDatabaseException | _: NoSuchNamespaceException | _: NoSuchTableException) =>
          if (isPathIdentifier(ident)) {
            loadPathTable(ident)
          } else if (isIcebergPathIdentifier(ident)) {
            newIcebergPathTable(ident)
          } else {
            throw e
          }
      case e: AnalysisException if gluePermissionError(e) && isPathIdentifier(ident) =>
        logWarning(log"Received an access denied error from Glue. Assuming this " +
          log"identifier (${MDC(DeltaLogKeys.TABLE_NAME, ident)}) is path based.", e)
        loadPathTable(ident)
    }
  }

  override def loadTable(ident: Identifier, timestamp: Long): Table = {
    loadTableWithTimeTravel(ident, version = None, Some(timestamp))
  }

  override def loadTable(ident: Identifier, version: String): Table = {
    loadTableWithTimeTravel(ident, Some(version), timestamp = None)
  }

  /**
   * Helper method which loads a Delta table with given time travel parameters.
   * Exactly one of the timetravel parameters (version or timestamp) must be present.
   *
   * @param version The table version to load
   * @param timestamp The timestamp for the table to load, in microseconds
   */
  private def loadTableWithTimeTravel(
      ident: Identifier,
      version: Option[String],
      timestamp: Option[Long]): Table = {
    assert(version.isEmpty ^ timestamp.isEmpty,
      "Either the version or timestamp should be provided for time travel")
    val table = loadTable(ident)
    table match {
      case deltaTable: DeltaTableV2 =>
        val ttOpts = Map(DeltaDataSource.TIME_TRAVEL_SOURCE_KEY -> "SQL") ++
          (if (version.isDefined) {
            Map(DeltaDataSource.TIME_TRAVEL_VERSION_KEY -> version.get)
          } else {
            val timestampMs = timestamp.get / 1000
            Map(DeltaDataSource.TIME_TRAVEL_TIMESTAMP_KEY -> new Timestamp(timestampMs).toString)
          })

        deltaTable.withOptions(ttOpts)
      // punt this problem up to the parent
      case _ if version.isDefined => super.loadTable(ident, version.get)
      case _ if timestamp.isDefined => super.loadTable(ident, timestamp.get)
    }
  }

  // Perform checks on ClusterBySpec.
  def validateClusterBySpec(
      maybeClusterBySpec: Option[ClusterBySpec], schema: StructType): Unit = {
    maybeClusterBySpec.foreach { clusterBy =>
      // Check if the specified cluster by columns exists in the table.
      val resolver = spark.sessionState.conf.resolver
      clusterBy.columnNames.foreach { column =>
        // This is the same check as in rules.scala, to keep the behaviour consistent.
        SchemaUtils.findColumnPosition(column.fieldNames(), schema, resolver)
      }
      // Check that columns are not duplicated in the cluster by statement.
      PartitionUtils.checkColumnNameDuplication(
        clusterBy.columnNames.map(_.toString), "CLUSTER_BY", resolver)
      // Check number of clustering columns is within allowed range.
      ClusteredTableUtils.validateNumClusteringColumns(
        clusterBy.columnNames.map(_.fieldNames.toSeq))
    }
  }


  /**
   * Loads a Delta table that is registered in the catalog.
   *
   * @param ident The identifier of the table in the catalog.
   * @param catalogTable The catalog table metadata containing table properties and location.
   * @return A DeltaTableV2 instance with catalog metadata attached.
   */
  protected def loadCatalogTable(ident: Identifier, catalogTable: CatalogTable): Table = {
    DeltaTableV2(
      spark,
      new Path(catalogTable.location),
      catalogTable = Some(catalogTable),
      tableIdentifier = Some(ident.toString))
  }

  /**
   * Loads a Delta table directly from a path.
   * This is used for path-based table access where the identifier name is the table path.
   *
   * @param ident The identifier whose name contains the path to the Delta table.
   * @return A DeltaTableV2 instance loaded from the specified path.
   */
  protected def loadPathTable(ident: Identifier): Table = {
    DeltaTableV2(spark, new Path(ident.name()))
  }


  private def getProvider(properties: util.Map[String, String]): String = {
    Option(properties.get("provider"))
      .getOrElse(spark.sessionState.conf.getConf(SQLConf.DEFAULT_DATA_SOURCE_NAME))
  }

  private def createCatalogTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]
  ): Table = {
      super.createTable(ident, schema, partitions, properties)
  }

  private def columnsToStructType(columns: Array[Column]): StructType = {
    val schema = CatalogV2Util.v2ColumnsToStructType(columns)
    StructType(schema.fields.zip(columns).map { case (field, column) =>
      val metadata = new MetadataBuilder().withMetadata(field.metadata)
      Option(column.generationExpression()).foreach { expression =>
        metadata.putString(SparkGeneratedColumn.GENERATION_EXPRESSION_METADATA_KEY, expression)
      }
      Option(column.identityColumnSpec()).foreach { identity =>
        metadata
          .putLong(SparkIdentityColumn.IDENTITY_INFO_START, identity.getStart)
          .putLong(SparkIdentityColumn.IDENTITY_INFO_STEP, identity.getStep)
          .putBoolean(
            SparkIdentityColumn.IDENTITY_INFO_ALLOW_EXPLICIT_INSERT,
            identity.isAllowExplicitInsert)
      }
      field.copy(metadata = metadata.build())
    })
  }

  override def createTable(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table = {
    createTable(ident, columnsToStructType(columns), partitions, properties)
  }

  override def createTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]) : Table =
    recordFrameProfile("DeltaCatalog", "createTable") {
      if (DeltaSourceUtils.isDeltaDataSourceName(getProvider(properties))) {
        // TODO: we should extract write options from table properties for all the cases. We
        //       can remove the UC check when we have confidence.
        val isUC = isUnityCatalog || properties.containsKey("test.simulateUC")
        val (props, writeOptions) = if (isUC) {
          val effectiveProperties = maybeStageDeltaCreate(ident, properties)
          val (props, writeOptions) = getTablePropsAndWriteOptions(effectiveProperties)
          expandTableProps(props, writeOptions, spark.sessionState.conf)
          props.remove("test.simulateUC")
          translateUCTableIdProperty(props)
          (props, writeOptions)
        } else {
          (properties, Map.empty[String, String])
        }

        createDeltaTable(
          ident,
          schema,
          partitions,
          props,
          writeOptions,
          sourceQuery = None,
          TableCreationModes.Create
        )
      } else {
        createCatalogTable(ident, schema, partitions, properties
        )
      }
    }

  /**
   * Decides whether a CREATE / CTAS request is eligible to go through
   * `deltaCatalogClient` (the catalog-aware path) instead of the default delegate.
   * A request is eligible when all of the following hold:
   *
   *   - the underlying catalog is Unity Catalog;
   *   - a `deltaCatalogClient` is wired in;
   *   - the caller does not appear to be creating an external table -- that is, neither
   *     `PROP_LOCATION` nor `PROP_EXTERNAL` is set in `properties`, and the identifier
   *     is not path-based (e.g. `delta`.`/tmp/foo`).
   *
   * Any other request returns `false` and falls back to the default delegate flow.
   *
   * @param ident      identifier of the target table.
   * @param properties user-supplied properties from the CREATE / CTAS statement.
   */
  private def shouldRouteCreateThroughDeltaCatalogClient(
      ident: Identifier,
      properties: util.Map[String, String]): Boolean = {
    if (!isUnityCatalog ||
        deltaCatalogClient.isEmpty ||
        properties.containsKey(TableCatalog.PROP_LOCATION) ||
        properties.containsKey(TableCatalog.PROP_EXTERNAL)) {
      return false
    }
    !isPathIdentifier(ident)
  }

  /**
   * Decides whether a REPLACE / RTAS / CREATE OR REPLACE request is eligible to go
   * through `deltaCatalogClient`. A request is eligible when all of the following hold:
   *
   *   - the underlying catalog is Unity Catalog;
   *   - a `deltaCatalogClient` is wired in;
   *   - the identifier is not path-based (e.g. `delta`.`/tmp/foo`).
   *
   * Any other request returns `false` and falls back to the default delegate flow.
   *
   * Unlike the CREATE variant, this throws an `UnsupportedOperationException` when
   * `PROP_LOCATION` or `PROP_EXTERNAL` is set on a UC catalog with `deltaCatalogClient`
   * wired in. Only catalog-managed Delta tables (no user-supplied LOCATION) can be
   * replaced on this path; rejecting up front guarantees non-managed REPLACEs never
   * reach the staged-table flow, which would otherwise write a Delta commit before
   * Delta's post-commit catalog-update hook discovered the inconsistency (leaving the
   * Delta log and UC's metastore out of sync).
   *
   * @param ident      identifier of the target table.
   * @param properties user-supplied properties from the REPLACE / RTAS / CREATE OR REPLACE
   *                   statement.
   */
  private def shouldRouteReplaceThroughDeltaCatalogClient(
      ident: Identifier,
      properties: util.Map[String, String]): Boolean = {
    if (!isUnityCatalog || deltaCatalogClient.isEmpty) return false
    if (properties.containsKey(TableCatalog.PROP_LOCATION) ||
        properties.containsKey(TableCatalog.PROP_EXTERNAL)) {
      val qualifiedName = s"${name()}.${ident.namespace().mkString(".")}.${ident.name()}"
      throw new UnsupportedOperationException(
        s"REPLACE TABLE on $qualifiedName cannot specify '${TableCatalog.PROP_LOCATION}' or " +
          s"'${TableCatalog.PROP_EXTERNAL}': only catalog-managed Delta tables can " +
          "be replaced on this path.")
    }
    !isPathIdentifier(ident)
  }

  /**
   * Reserves a catalog-side staging entry for a fresh Delta table and returns the property
   * map that downstream code will use to write the initial commit. The returned map is the
   * caller's `properties` augmented with the catalog-assigned table id, the staged storage
   * location, and the storage credentials Delta needs to write to that location.
   *
   * When the request is not eligible for this path (see
   * [[shouldRouteCreateThroughDeltaCatalogClient]]), the input `properties` is returned
   * unchanged and the caller falls back to the legacy catalog flow.
   *
   * @param ident      identifier of the table being created.
   * @param properties user-supplied properties from the CREATE statement.
   * @return augmented properties (eligible) or the input `properties` reference unchanged
   *         (not eligible).
   */
  private def maybeStageDeltaCreate(
      ident: Identifier,
      properties: util.Map[String, String]): util.Map[String, String] = {
    if (!shouldRouteCreateThroughDeltaCatalogClient(ident, properties)) return properties
    deltaCatalogClient.get.createStagingTable(ident, properties)
  }

  /**
   * Loads the existing catalog entry for a Delta REPLACE / RTAS and returns the property
   * map that downstream code will use to write the REPLACE commit. The returned map is the
   * caller's `properties` augmented with `PROP_IS_MANAGED_LOCATION=true` (signaling that
   * the table's location is system-managed) and the storage credentials Delta needs to
   * write at that location. The map intentionally does not carry `PROP_LOCATION`, so
   * downstream Delta resolves the write location from the existing table snapshot.
   *
   * When the request is not eligible for this path (see
   * [[shouldRouteReplaceThroughDeltaCatalogClient]]), the input `properties` is returned
   * unchanged and the caller falls back to the legacy catalog flow. Throws via the
   * catalog client if the table does not exist or is not a catalog-managed Delta table
   * (`PROP_LOCATION` / `PROP_EXTERNAL` are rejected earlier at the routing gate).
   *
   * @param ident      identifier of the table being replaced.
   * @param properties user-supplied properties from the REPLACE statement.
   * @return augmented properties (eligible) or the input `properties` reference unchanged
   *         (not eligible).
   */
  private def maybeLoadForDeltaReplace(
      ident: Identifier,
      properties: util.Map[String, String]): util.Map[String, String] = {
    if (!shouldRouteReplaceThroughDeltaCatalogClient(ident, properties)) return properties
    deltaCatalogClient.get.loadTableAndBuildReplaceProps(ident, properties)
  }

  /**
   * Resolves a Delta CREATE OR REPLACE against the catalog and returns the property map
   * that downstream code will use to write the next commit. The behavior depends on what
   * the catalog reports for the target identifier:
   *
   *   - No table at that identifier: reserves a fresh staging entry with the catalog and
   *     returns the caller's `properties` augmented with its assigned LOCATION, table id,
   *     and storage credentials so Delta can write the initial commit (the CREATE branch).
   *   - Exists as a catalog-managed Delta table: returns the caller's `properties`
   *     augmented with `PROP_IS_MANAGED_LOCATION=true` and the storage credentials Delta
   *     needs to write at the existing location; `PROP_LOCATION` is intentionally not set,
   *     so downstream Delta resolves the write location from the existing table snapshot
   *     (the REPLACE branch).
   *   - Exists but fails any of the catalog-managed-Delta preconditions (tableType is not
   *     MANAGED, provider is not Delta, or the catalog-managed feature flag is absent):
   *     throws via the catalog client.
   *
   * When the request is not eligible for this path (see
   * [[shouldRouteReplaceThroughDeltaCatalogClient]]), the input `properties` is returned
   * unchanged and the caller falls back to the legacy catalog flow.
   *
   * @param ident      identifier of the target table.
   * @param properties user-supplied properties from the CREATE OR REPLACE statement.
   * @return augmented properties (eligible) or the input `properties` reference unchanged
   *         (not eligible).
   */
  private def maybeStageDeltaCreateOrReplace(
      ident: Identifier,
      properties: util.Map[String, String]): util.Map[String, String] = {
    if (!shouldRouteReplaceThroughDeltaCatalogClient(ident, properties)) return properties
    try deltaCatalogClient.get.loadTableAndBuildReplaceProps(ident, properties)
    catch {
      case _: NoSuchTableException =>
        deltaCatalogClient.get.createStagingTable(ident, properties)
    }
  }

  override def stageReplace(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    stageReplace(ident, columnsToStructType(columns), partitions, properties)
  }

  override def stageReplace(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    recordFrameProfile("DeltaCatalog", "stageReplace") {
      if (DeltaSourceUtils.isDeltaDataSourceName(getProvider(properties))) {
        new StagedDeltaTableV2(
          ident,
          schema,
          partitions,
          maybeLoadForDeltaReplace(ident, properties),
          TableCreationModes.Replace
        )
      } else {
        super.dropTable(ident)
        val table = createCatalogTable(ident, schema, partitions, properties
        )
        BestEffortStagedTable(ident, table, this)
      }
    }

  override def stageCreateOrReplace(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    stageCreateOrReplace(ident, columnsToStructType(columns), partitions, properties)
  }

  override def stageCreateOrReplace(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    recordFrameProfile("DeltaCatalog", "stageCreateOrReplace") {
      if (DeltaSourceUtils.isDeltaDataSourceName(getProvider(properties))) {
        new StagedDeltaTableV2(
          ident,
          schema,
          partitions,
          maybeStageDeltaCreateOrReplace(ident, properties),
          TableCreationModes.CreateOrReplace
        )
      } else {
        try super.dropTable(ident)
        catch {
          case _: NoSuchDatabaseException => // this is fine
          case _: NoSuchTableException => // this is fine
        }
        val table = createCatalogTable(ident, schema, partitions, properties
        )
        BestEffortStagedTable(ident, table, this)
      }
    }

  override def stageCreate(
      ident: Identifier,
      columns: Array[Column],
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable = {
    stageCreate(ident, columnsToStructType(columns), partitions, properties)
  }

  override def stageCreate(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): StagedTable =
    recordFrameProfile("DeltaCatalog", "stageCreate") {
      if (DeltaSourceUtils.isDeltaDataSourceName(getProvider(properties))) {
        new StagedDeltaTableV2(
          ident,
          schema,
          partitions,
          maybeStageDeltaCreate(ident, properties),
          TableCreationModes.Create
        )
      } else {
        val table = createCatalogTable(ident, schema, partitions, properties
        )
        BestEffortStagedTable(ident, table, this)
      }
    }

  // Copy of V2SessionCatalog.convertTransforms, which is private.
  private def convertTransforms(
      partitions: Seq[Transform]): (Seq[String], Option[BucketSpec], Option[ClusterBySpec]) = {
    val identityCols = new mutable.ArrayBuffer[String]
    var bucketSpec = Option.empty[BucketSpec]
    var clusterBySpec = Option.empty[ClusterBySpec]

    partitions.map {
      case IdentityTransform(FieldReference(Seq(col))) =>
        identityCols += col

      case BucketTransform(numBuckets, bucketCols, sortCols) =>
        bucketSpec = Some(BucketSpec(
          numBuckets, bucketCols.map(_.fieldNames.head), sortCols.map(_.fieldNames.head)))
      case TempClusterByTransform(columnNames) =>
        if (clusterBySpec.nonEmpty) {
          // Parser guarantees that it only passes down one TempClusterByTransform.
          throw SparkException.internalError("Cannot have multiple cluster by transforms.")
        }
        clusterBySpec = Some(ClusterBySpec(columnNames))

      case transform =>
        throw DeltaErrors.operationNotSupportedException(s"Partitioning by expressions")
    }
    // Parser guarantees that partition and cluster by can't both exist.
    assert(!(identityCols.toSeq.nonEmpty && clusterBySpec.nonEmpty))
    // Parser guarantees that bucketing and cluster by can't both exist.
    assert(!(bucketSpec.nonEmpty && clusterBySpec.nonEmpty))

    (identityCols.toSeq, bucketSpec, clusterBySpec)
  }

  /** Performs checks on the parameters provided for table creation for a Delta table. */
  def verifyTableAndSolidify(
      tableDesc: CatalogTable,
      query: Option[LogicalPlan],
      maybeClusterBySpec: Option[ClusterBySpec] = None): CatalogTable = {
    if (tableDesc.bucketSpec.isDefined) {
      throw DeltaErrors.operationNotSupportedException("Bucketing", tableDesc.identifier)
    }

    val schema = query.map { plan =>
      assert(tableDesc.schema.isEmpty, "Can't specify table schema in CTAS.")
      plan.schema.asNullable
    }.getOrElse(tableDesc.schema)

    PartitioningUtils.validatePartitionColumn(
      schema,
      tableDesc.partitionColumnNames,
      caseSensitive = false) // Delta is case insensitive

    var validatedConfigurations =
      DeltaConfigs.validateConfigurations(tableDesc.properties)
    ClusteredTableUtils.validateExistingTableFeatureProperties(validatedConfigurations)
    // Add needed configs for Clustered table. Note that [[PROP_CLUSTERING_COLUMNS]] can only
    // be added after [[DeltaConfigs.validateConfigurations]] to avoid non-user configurable check
    // failure.
    if (maybeClusterBySpec.nonEmpty) {
      validatedConfigurations =
        validatedConfigurations ++
          ClusteredTableUtils.getClusteringColumnsAsProperty(maybeClusterBySpec) ++
          ClusteredTableUtils.getTableFeatureProperties(validatedConfigurations)
    }

    val db = tableDesc.identifier.database.getOrElse(catalog.getCurrentDatabase)
    val tableIdentWithDB = tableDesc.identifier.copy(database = Some(db))
    tableDesc.copy(
      identifier = tableIdentWithDB,
      schema = schema,
      properties = validatedConfigurations)
  }

  /**
   * Checks if a Delta table already exists for the provided identifier.
   *
   * This first goes through the legacy V1 SessionCatalog/HMS lookup using [[TableIdentifier]].
   * For operations that target an existing Unity Catalog table, it then falls back to the
   * delegated V2 catalog plugin lookup (for example Unity Catalog) when the V1 lookup does not
   * surface the table entry.
   */
  def getExistingTableIfExists(
      table: TableIdentifier,
      identOpt: Option[Identifier],
      operation: TableCreationModes.CreationMode)
      : Option[CatalogTable] = {
    // If this is a path identifier, we cannot return an existing CatalogTable. The Create command
    // will check the file system itself
    if (isPathIdentifier(table)) return None
    val tableExists = catalog.tableExists(table)
    if (tableExists) {
      val oldTable = catalog.getTableMetadata(table)
      if (oldTable.tableType == CatalogTableType.VIEW) {
        throw DeltaErrors.cannotWriteIntoView(table)
      }
      if (!DeltaSourceUtils.isDeltaTable(oldTable.provider)) {
        throw DeltaErrors.notADeltaTable(table.table)
      }
      Some(oldTable)
    } else if (operation != TableCreationModes.Create) {
      identOpt match {
        case Some(ident) => getExistingTableFromDelegatedCatalog(ident)
        case None =>
          logDebug(log"Delegated catalog lookup skipped because no V2 identifier was provided " +
            log"for ${MDC(DeltaLogKeys.TABLE_NAME, table)} during ${MDC(DeltaLogKeys.OPERATION,
              operation.toString)}.")
          None
      }
    } else {
      None
    }
  }

  /**
   * Returns an existing Delta table by querying the delegated catalog for Unity Catalog paths
   * where the V1 SessionCatalog lookup does not surface the existing table entry.
   *
   * [[getExistingTableIfExists]] first checks the V1 catalog using a [[TableIdentifier]]. For
   * Unity Catalog, some staged create/replace paths need a delegated catalog lookup on the
   * original [[Identifier]] to recover the existing table metadata. The lookup prefers the
   * `deltaCatalogClient` (Delta API) when wired, and falls back to the V2 delegate plugin
   * otherwise.
   *
   * Spark surfaces the result as a [[V1Table]] wrapper when the catalog is exposing V1-backed
   * table metadata. In that case we unwrap the embedded [[CatalogTable]] and continue on the
   * V1 Delta path.
   */
  private def getExistingTableFromDelegatedCatalog(ident: Identifier): Option[CatalogTable] = {
    if (isUnityCatalog) {
      try {
        val table = deltaCatalogClient
          .map(_.loadTable(ident))
          .getOrElse(super.loadTable(ident))
        table match {
          case v1: V1Table if DeltaTableUtils.isDeltaTable(v1.catalogTable) =>
            Some(v1.catalogTable)
          case _ =>
            logDebug(log"Delegated catalog lookup for ${MDC(DeltaLogKeys.TABLE_NAME, ident)} " +
              log"did not return a Delta table.")
            None
        }
      } catch {
        case _: NoSuchTableException =>
          logDebug(log"Delegated catalog lookup did not find an existing table for " +
            log"${MDC(DeltaLogKeys.TABLE_NAME, ident)}.")
          None
      }
    } else {
      None
    }
  }

  private def getTablePropsAndWriteOptions(properties: util.Map[String, String])
  : (util.Map[String, String], Map[String, String]) = {
    val props = new util.HashMap[String, String]()
    // Options passed in through the SQL API will show up both with an "option." prefix and
    // without in Spark 3.1, so we need to remove those from the properties
    val optionsThroughProperties = properties.asScala.collect {
      case (k, _) if k.startsWith(TableCatalog.OPTION_PREFIX) =>
        k.stripPrefix(TableCatalog.OPTION_PREFIX)
    }.toSet
    val writeOptions = new util.HashMap[String, String]()
    properties.asScala.foreach { case (k, v) =>
      if (!k.startsWith(TableCatalog.OPTION_PREFIX) && !optionsThroughProperties.contains(k)) {
        // Add to properties
        props.put(k, v)
      } else if (optionsThroughProperties.contains(k)) {
        writeOptions.put(k, v)
      }
    }
    (props, writeOptions.asScala.toMap)
  }

  private def expandTableProps(
      props: util.Map[String, String],
      options: Map[String, String],
      conf: SQLConf): Unit = {
    if (conf.getConf(DeltaSQLConf.DELTA_LEGACY_STORE_WRITER_OPTIONS_AS_PROPS)) {
      // Legacy behavior
      options.foreach { case (k, v) => props.put(k, v) }
    } else {
      options.foreach { case (k, v) =>
        // Continue putting in Delta prefixed options to avoid breaking workloads
        if (k.toLowerCase(Locale.ROOT).startsWith("delta.")) {
          props.put(k, v)
        }
      }
    }
  }

  /**
   * Normalizes the deprecated UC table ID property key to the canonical key.
   *
   * This is temporary compatibility for callers that still send the old key during the rename
   * transition. If both keys are present, we drop the old one and keep the canonical key only.
   * TODO(issue #6296): remove once all callers stop sending the deprecated key.
   */
  private def translateUCTableIdProperty(props: util.Map[String, String]): Unit = {
    val oldTableIdProperty = Option(props.remove(UC_TABLE_ID_KEY_OLD))
    oldTableIdProperty.foreach(props.putIfAbsent(UC_TABLE_ID_KEY, _))
  }

  /**
   * A staged delta table, which creates a HiveMetaStore entry and appends data if this was a
   * CTAS/RTAS command. We have a ugly way of using this API right now, but it's the best way to
   * maintain old behavior compatibility between Databricks Runtime and OSS Delta Lake.
   */
  private class StagedDeltaTableV2(
      ident: Identifier,
      override val schema: StructType,
      val partitions: Array[Transform],
      override val properties: util.Map[String, String],
      operation: TableCreationModes.CreationMode
    ) extends StagedTable with SupportsWrite {

    private var asSelectQuery: Option[DataFrame] = None
    private var writeOptions: Map[String, String] = Map.empty

    override def partitioning(): Array[Transform] = partitions

    override def commitStagedChanges(): Unit = recordFrameProfile(
        "DeltaCatalog", "commitStagedChanges") {
      val conf = spark.sessionState.conf
      val (props, sqlWriteOptions) = getTablePropsAndWriteOptions(properties)
      val effectiveWriteOptions = AbstractDeltaCatalog.mergeStagedWriteOptions(
        writeOptions, sqlWriteOptions, isUnityCatalog)
      // For staged UC writes, keep filesystem options available for the write without
      // copying them into table properties (even for writer-supplied keys) when the legacy
      // setting is enabled.
      val optionsForTableProperties = if (isUnityCatalog) {
        AbstractDeltaCatalog.withoutFileSystemOptions(effectiveWriteOptions)
      } else {
        effectiveWriteOptions
      }
      expandTableProps(props, optionsForTableProperties, conf)
      if (isUnityCatalog) {
        // Unity Catalog callers may still send the deprecated `ucTableId` property key.
        // Normalize it here to the canonical `io.unitycatalog.tableId` key before create/replace.
        translateUCTableIdProperty(props)
      }
      createDeltaTable(
        ident,
        schema,
        partitions,
        props,
        effectiveWriteOptions,
        asSelectQuery,
        operation
      )
    }

    override def name(): String = ident.name()

    override def abortStagedChanges(): Unit = {}

    override def capabilities(): util.Set[TableCapability] = {
      Set(V1_BATCH_WRITE, TRUNCATE).asJava
    }

    override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = {
      writeOptions = info.options.asCaseSensitiveMap().asScala.toMap
      new DeltaV1WriteBuilder
    }

    /*
     * WriteBuilder for creating a Delta table.
     */
    private class DeltaV1WriteBuilder extends WriteBuilder with SupportsTruncate {
      override def truncate(): this.type = this
      override def build(): V1Write = new V1Write {
        override def toInsertableRelation(): InsertableRelation = {
          new InsertableRelation {
            override def insert(data: DataFrame, overwrite: Boolean): Unit = {
              asSelectQuery = Option(data)
            }
          }
        }
      }
    }
  }

  override def alterTable(ident: Identifier, changes: TableChange*): Table =
    recordFrameProfile("DeltaCatalog", "alterTable") {
    // We group the table changes by their type, since Delta applies each in a separate action.
    // We also must define an artificial type for SetLocation, since data source V2 considers
    // location just another property but it's special in catalog tables.
    class SetLocation {}
    val grouped = ListMap(changes.groupBy {
      case s: SetProperty if s.property() == "location" => classOf[SetLocation]
      case c => c.getClass
    }.toSeq.sortBy {
      // force SetProperty first to handle if other TableChange requires table feature enabled
      case (cls, _) if cls == classOf[SetProperty] => 0
      case _ => 1
    }: _*)
    // Determines whether this DDL SET or UNSET the table redirect property. If it is, the table
    // redirect feature should be disabled to ensure the DDL can be applied onto the source or
    // destination table properly.
    val isUpdateTableRedirectDDL = grouped.map {
      case (t, s: Seq[RemoveProperty]) if t == classOf[RemoveProperty] =>
        s.map { prop => prop.property() }.exists(RedirectFeature.isRedirectProperty)
      case (t, s: Seq[SetProperty]) if t == classOf[SetProperty] =>
        RedirectFeature.hasRedirectConfig(s.map(prop => prop.property() -> prop.value()).toMap)
      case (_, _) => false
    }.toSeq.exists(a => a)
    RedirectFeature.withUpdateTableRedirectDDL(isUpdateTableRedirectDDL) {
    val table = loadTable(ident) match {
      case deltaTable: DeltaTableV2 => deltaTable
      case _ if changes.exists(_.isInstanceOf[ClusterBy]) =>
        throw DeltaErrors.alterClusterByNotOnDeltaTableException()
      case _ if changes.exists(_.isInstanceOf[SyncIdentity]) =>
        throw DeltaErrors.identityColumnAlterNonDeltaFormatError()
      case _ => return super.alterTable(ident, changes: _*)
    }

    val columnUpdates = new mutable.HashMap[Seq[String], DeltaChangeColumnSpec]()
    val isReplaceColumnsCommand = grouped.get(classOf[DeleteColumn]) match {
      case Some(deletes) if grouped.contains(classOf[AddColumn]) =>
        // Convert to Seq so that contains method works
        val deleteSet = deletes.asInstanceOf[Seq[DeleteColumn]].map(_.fieldNames().toSeq).toSet
        // Ensure that all the table top level columns are being deleted
        table.schema().fieldNames.forall(f => deleteSet.contains(Seq(f)))
      case _ =>
        false
    }

    if (isReplaceColumnsCommand &&
        spark.sessionState.conf.getConf(DeltaSQLConf.DELTA_REPLACE_COLUMNS_SAFE)) {
      // The new schema is essentially the AddColumn operators
      val tableToUpdate = table
      val colsToAdd = grouped(classOf[AddColumn]).asInstanceOf[Seq[AddColumn]]
      val structFields = colsToAdd.map { col =>
        assert(
          col.fieldNames().length == 1, "We don't expect replace to provide nested column adds")
        var field = StructField(col.fieldNames().head, col.dataType, col.isNullable)
        Option(col.comment()).foreach { comment =>
          field = field.withComment(comment)
        }
        Option(col.defaultValue()).foreach { defValue =>
          field = field.withCurrentDefaultValue(defValue.getSql)
        }
        field
      }
      AlterTableReplaceColumnsDeltaCommand(
        tableToUpdate, ObjectTypeShims.encode(StructType(structFields))).run(spark)
      return loadTable(ident)
    }

    grouped.foreach {
      case (t, newColumns) if t == classOf[AddColumn] =>
        val tableToUpdate = table
        AlterTableAddColumnsDeltaCommand(
          tableToUpdate,
          newColumns.asInstanceOf[Seq[AddColumn]].map { col =>
            // Convert V2 `AddColumn` to V1 `QualifiedColType` as `AlterTableAddColumnsDeltaCommand`
            // is a V1 command.
            val name = col.fieldNames()
            val path = if (name.length > 1) Some(UnresolvedFieldName(name.init)) else None
            QualifiedColType(
              path,
              name.last,
              col.dataType(),
              col.isNullable,
              Option(col.comment()),
              Option(col.position()).map(UnresolvedFieldPosition),
              QualifiedColTypeShims.getDefaultValueArgFromAddColumn(col)
            )
          }).run(spark)

      case (t, deleteColumns) if t == classOf[DeleteColumn] =>
        AlterTableDropColumnsDeltaCommand(
          table, deleteColumns.asInstanceOf[Seq[DeleteColumn]].map(_.fieldNames().toSeq)).run(spark)

      case (t, newProperties) if t == classOf[SetProperty] =>
        AlterTableSetPropertiesDeltaCommand(
          table,
          DeltaConfigs.validateConfigurations(
            newProperties.asInstanceOf[Seq[SetProperty]].map { prop =>
              prop.property() -> prop.value()
            }.toMap)
        ).run(spark)

      case (t, oldProperties) if t == classOf[RemoveProperty] =>
        AlterTableUnsetPropertiesDeltaCommand(
          table,
          oldProperties.asInstanceOf[Seq[RemoveProperty]].map(_.property()),
          // Data source V2 REMOVE PROPERTY is always IF EXISTS.
          ifExists = true).run(spark)

      case (t, columnChanges) if classOf[ColumnChange].isAssignableFrom(t) =>
        // TODO: Theoretically we should be able to fetch the snapshot from a txn.
        val schema = table.initialSnapshot.schema
        def getColumn(fieldNames: Seq[String])
            : DeltaChangeColumnSpec = {
          columnUpdates.getOrElseUpdate(fieldNames, {
            val colName = UnresolvedAttribute(fieldNames).name
            val fieldOpt = schema.findNestedField(fieldNames, includeCollections = true,
              spark.sessionState.conf.resolver)
              .map(_._2)
            val field = fieldOpt.getOrElse {
              throw DeltaErrors.nonExistentColumnInSchema(colName, schema.treeString)
            }
            DeltaChangeColumnSpec(
              fieldNames.init,
              fieldNames.last,
              field,
              colPosition = None,
              syncIdentity = false)
          })
        }

        // Any ColumnChange not explicitly on the allowlist is blocked from making changes on
        // Identity Columns
        val disallowedColumnChangesOnIdentityColumns = columnChanges.filterNot {
            case _: UpdateColumnComment | _: UpdateColumnPosition | _: RenameColumn
                 | _: SyncIdentity => true
            case _ => false
        }
        disallowedColumnChangesOnIdentityColumns.foreach {
          case change: ColumnChange =>
            val field = change.fieldNames()
            val spec = getColumn(field)
            if (ColumnWithDefaultExprUtils.isIdentityColumn(spec.newColumn)) {
              throw DeltaErrors.identityColumnAlterColumnNotSupported()
            }
        }

        columnChanges.foreach {
          case comment: UpdateColumnComment =>
            val field = comment.fieldNames()
            val spec = getColumn(field)
            // A null comment comes from `COMMENT ON COLUMN ... IS NULL` and removes the comment.
            val newColumn = Option(comment.newComment()) match {
              case Some(newComment) => spec.newColumn.withComment(newComment)
              case None =>
                if (spark.sessionState.conf.getConf(
                    DeltaSQLConf.DELTA_ALTER_TABLE_DROP_COLUMN_COMMENT_ENABLED)) {
                  spec.newColumn.copy(metadata = new MetadataBuilder()
                    .withMetadata(spec.newColumn.metadata)
                    .remove("comment")
                    .build())
                } else {
                  // Kill switch off: the behavior before the fix, which keeps the comment.
                  spec.newColumn.withComment(null)
                }
            }
            columnUpdates(field) = spec.copy(newColumn = newColumn)

          case dataType: UpdateColumnType =>
            val field = dataType.fieldNames()
            val spec = getColumn(field)
            // `spec` has the stored type, in which an OBJECT is a STRUCT.
            ObjectTypeShims.decode(schema).findNestedField(
              field, includeCollections = true, spark.sessionState.conf.resolver
            ).map(_._2).filter(f => SchemaUtils.changesObjects(f.dataType, dataType.newDataType()))
              .foreach { oldField =>
                throw DeltaErrors.alterTableChangeColumnException(
                  fieldPath = UnresolvedAttribute(field).name,
                  oldField = oldField,
                  newField = oldField.copy(dataType = dataType.newDataType()))
              }
            val newField = SchemaUtils.setFieldDataTypeCharVarcharSafe(
              spec.newColumn, dataType.newDataType())
            columnUpdates(field) = spec.copy(newColumn = newField)

          case position: UpdateColumnPosition =>
            val field = position.fieldNames()
            val spec = getColumn(field)
            columnUpdates(field) = spec.copy(colPosition = Option(position.position()))

          case nullability: UpdateColumnNullability =>
            val field = nullability.fieldNames()
            val spec = getColumn(field)
            columnUpdates(field) = spec.copy(
              newColumn = spec.newColumn.copy(nullable = nullability.nullable()))

          case rename: RenameColumn =>
            val field = rename.fieldNames()
            val spec = getColumn(field)
            columnUpdates(field) = spec.copy(
              newColumn = spec.newColumn.copy(name = rename.newName()))

          case sync: SyncIdentity =>
            val field = sync.fieldNames
            val spec = getColumn(field).copy(syncIdentity = true)
            columnUpdates(field) = spec
            if (!ColumnWithDefaultExprUtils.isIdentityColumn(spec.newColumn)) {
              throw DeltaErrors.identityColumnAlterNonIdentityColumnError()
            }
            // If the IDENTITY column does not allow explicit insert, high water mark should
            // always be sync'ed and this is a no-op.
            // TODO: This is redundant at the moment because columnUpdates is always set above.
            // The original intention was to avoid running sync identity when the column does not
            // allow explicit insert, so columnUpdates should only be set here, but doing so would
            // fail a test related to DELTA_IDENTITY_ALLOW_SYNC_IDENTITY_TO_LOWER_HIGH_WATER_MARK.
            // This should be fixed in the future.
            if (IdentityColumn.allowExplicitInsert(spec.newColumn)) {
              columnUpdates(field) = spec
            }

          case updateDefault: UpdateColumnDefaultValue =>
            val field = updateDefault.fieldNames()
            val spec = getColumn(field)
            val updatedField = updateDefault.newDefaultValue() match {
              case "" => spec.newColumn.clearCurrentDefaultValue()
              case newDefault => spec.newColumn.withCurrentDefaultValue(newDefault)
            }
            columnUpdates(field) = spec.copy(newColumn = updatedField)

          case other =>
            throw DeltaErrors.unrecognizedColumnChange(s"${other.getClass}")
        }

      case (t, locations) if t == classOf[SetLocation] =>
        if (locations.size != 1) {
          throw DeltaErrors.cannotSetLocationMultipleTimes(
            locations.asInstanceOf[Seq[SetProperty]].map(_.value()))
        }
        if (table.tableIdentifier.isEmpty) {
          throw DeltaErrors.setLocationNotSupportedOnPathIdentifiers()
        }
        AlterTableSetLocationDeltaCommand(
          table,
          locations.head.asInstanceOf[SetProperty].value()).run(spark)

      case (t, constraints) if t == classOf[AddConstraint] =>
        constraints.foreach { constraint =>
          val c = constraint.asInstanceOf[AddConstraint]
          AlterTableAddConstraintDeltaCommand(table, c.constraintName, c.expr).run(spark)
        }

      case (t, constraints) if t == classOf[DropConstraint] =>
        constraints.foreach { constraint =>
          val c = constraint.asInstanceOf[DropConstraint]
          AlterTableDropConstraintDeltaCommand(table, c.constraintName, c.ifExists).run(spark)
        }

      case (t, dropFeature) if t == classOf[DropFeature] =>
        // Only single feature removal is supported.
        val dropFeatureTableChange = dropFeature.head.asInstanceOf[DropFeature]
        val featureName = dropFeatureTableChange.featureName
        val truncateHistory = dropFeatureTableChange.truncateHistory
        AlterTableDropFeatureDeltaCommand(
          table, featureName, truncateHistory = truncateHistory).run(spark)

      case (t, clusterBy) if t == classOf[ClusterBy] =>
        clusterBy.asInstanceOf[Seq[ClusterBy]].foreach { c =>
          if (c.clusteringColumns.nonEmpty) {
            val clusterBySpec = ClusterBySpec(c.clusteringColumns.toSeq)
            validateClusterBySpec(Some(clusterBySpec), table.schema())
          }
          if (table.initialSnapshot.metadata.partitionColumns.nonEmpty) {
            throw DeltaErrors.alterTableClusterByOnPartitionedTableException()
          }
          AlterTableClusterByDeltaCommand(
            table, c.clusteringColumns.map(_.fieldNames().toSeq).toSeq).run(spark)
        }
    }

    if (columnUpdates.nonEmpty) {
      AlterTableChangeColumnDeltaCommand(table, columnUpdates.values.toSeq).run(spark)
    }

    loadTable(ident)
  }
  }

  // We want our catalog to handle Delta, therefore for other data sources that want to be
  // created, we just have this wrapper StagedTable to only drop the table if the commit fails.
  private case class BestEffortStagedTable(
      ident: Identifier,
      table: Table,
      catalog: TableCatalog) extends StagedTable with SupportsWrite {
    override def abortStagedChanges(): Unit = catalog.dropTable(ident)

    override def commitStagedChanges(): Unit = {}

    // Pass through
    override def name(): String = table.name()
    override def schema(): StructType = table.schema()
    override def partitioning(): Array[Transform] = table.partitioning()
    override def capabilities(): util.Set[TableCapability] = table.capabilities()
    override def properties(): util.Map[String, String] = table.properties()

    override def newWriteBuilder(info: LogicalWriteInfo): WriteBuilder = table match {
      case supportsWrite: SupportsWrite => supportsWrite.newWriteBuilder(info)
      case _ => throw DeltaErrors.unsupportedWriteStagedTable(name)
    }
  }
}

/**
 * A trait for handling table access through delta.`/some/path`. This is a stop-gap solution
 * until PathIdentifiers are implemented in Apache Spark.
 */
trait SupportsPathIdentifier extends TableCatalog { self: AbstractDeltaCatalog =>

  private def supportSQLOnFile: Boolean = spark.sessionState.conf.runSQLonFile

  protected lazy val catalog: SessionCatalog = spark.sessionState.catalog

  private def hasDeltaNamespace(ident: Identifier): Boolean = {
    ident.namespace().length == 1 && DeltaSourceUtils.isDeltaDataSourceName(ident.namespace().head)
  }

  private def hasIcebergNamespace(ident: Identifier): Boolean = {
    ident.namespace().length == 1 && ident.namespace().head.equalsIgnoreCase("iceberg")
  }

  protected def isIcebergPathIdentifier(ident: Identifier): Boolean = {
    hasIcebergNamespace(ident) && new Path(ident.name()).isAbsolute
  }

  protected def newIcebergPathTable(ident: Identifier): IcebergTablePlaceHolder = {
    IcebergTablePlaceHolder(TableIdentifier(ident.name(), Some("iceberg")))
  }

  protected def isPathIdentifier(ident: Identifier): Boolean = {
    // Should be a simple check of a special PathIdentifier class in the future
    try {
      supportSQLOnFile && hasDeltaNamespace(ident) && new Path(ident.name()).isAbsolute
    } catch {
      case _: IllegalArgumentException => false
    }
  }

  protected def isPathIdentifier(table: CatalogTable): Boolean = {
    isPathIdentifier(table.identifier)
  }

  protected def isPathIdentifier(tableIdentifier: TableIdentifier) : Boolean = {
    isPathIdentifier(Identifier.of(tableIdentifier.database.toArray, tableIdentifier.table))
  }

  override def tableExists(ident: Identifier): Boolean = recordFrameProfile(
      "DeltaCatalog", "tableExists") {
    if (isPathIdentifier(ident)) {
      val path = new Path(ident.name())
      // scalastyle:off deltahadoopconfiguration
      val fs = path.getFileSystem(spark.sessionState.newHadoopConf())
      // scalastyle:on deltahadoopconfiguration
      fs.exists(path) && fs.listStatus(path).nonEmpty
    } else {
      deltaCatalogClient
        .map(_.tableExists(ident))
        .getOrElse(super.tableExists(ident))
    }
  }
}

object AbstractDeltaCatalog {
  private def isFileSystemOption(key: String): Boolean = {
    DeltaTableUtils.validDeltaTableHadoopPrefixes.exists(key.startsWith)
  }

  private def withoutFileSystemOptions(options: Map[String, String]): Map[String, String] = {
    options.filterNot { case (key, _) =>
      isFileSystemOption(key.toLowerCase(Locale.ROOT))
    }
  }

  private[catalog] def mergeStagedWriteOptions(
      writeOptions: Map[String, String],
      sqlWriteOptions: Map[String, String],
      isUnityCatalog: Boolean): Map[String, String] = {
    if (writeOptions.isEmpty) {
      return sqlWriteOptions
    }
    if (!isUnityCatalog) {
      return writeOptions
    }
    // Spark may supply only the V1 saveAsTable overwrite marker in writeOptions. Even then,
    // UC's filesystem options must reach DeltaLog. Other SQL options keep the old behavior:
    // they are used only when the writer supplied no options.
    val sqlFileSystemOptions = sqlWriteOptions.filter { case (key, _) =>
      isFileSystemOption(key)
    }
    // UC filesystem options fill missing keys; an explicit writer option wins on exact-key
    // collisions, matching DeltaFileSystemOptions.buildFsOptions.
    sqlFileSystemOptions ++ writeOptions
  }
}

object BucketTransform {
  def unapply(transform: Transform): Option[(Int, Seq[NamedReference], Seq[NamedReference])] = {
    val arguments = transform.arguments()
    if (transform.name() == "sorted_bucket") {
      var posOfLit: Int = -1
      var numOfBucket: Int = -1
      arguments.zipWithIndex.foreach {
        case (literal: Literal[_], i) if literal.dataType() == IntegerType =>
          numOfBucket = literal.value().asInstanceOf[Integer]
          posOfLit = i
        case _ =>
      }
      Some(numOfBucket, arguments.take(posOfLit).map(_.asInstanceOf[NamedReference]),
        arguments.drop(posOfLit + 1).map(_.asInstanceOf[NamedReference]))
    } else if (transform.name() == "bucket") {
      val numOfBucket = arguments(0) match {
        case literal: Literal[_] if literal.dataType() == IntegerType =>
          literal.value().asInstanceOf[Integer]
        case _ => throw new IllegalStateException("invalid bucket transform")
      }
      Some(numOfBucket, arguments.drop(1).map(_.asInstanceOf[NamedReference]),
        Seq.empty[FieldReference])
    } else {
      None
    }
  }
}
