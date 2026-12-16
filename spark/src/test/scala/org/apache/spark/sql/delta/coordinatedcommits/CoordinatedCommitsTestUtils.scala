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

package org.apache.spark.sql.delta.coordinatedcommits

import java.io.File
import java.util.Optional
import java.util.UUID
import java.util.concurrent.atomic.{AtomicInteger, AtomicReference}
import scala.collection.mutable
import scala.util.control.NonFatal
import org.apache.spark.sql.delta.{CatalogManagedTableFeature, CheckpointPolicy, DeltaColumnMappingMode, DeltaConfig, DeltaConfigs, DeltaLog, DeltaTestUtilsBase, DomainMetadataTableFeature, MaterializedRowCommitVersion, MaterializedRowId, RowTrackingFeature, Snapshot, TableFeature}
import org.apache.spark.sql.delta.DeltaOperations._
import org.apache.spark.sql.delta.actions.{CommitInfo, Metadata, Protocol, TableFeatureProtocolUtils}
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, JsonUtils}
import io.delta.storage.LogStore
import io.delta.storage.commit.{CommitCoordinatorClient, CommitResponse, TableDescriptor, TableIdentifier, UpdatedActions, GetCommitsResponse => JGetCommitsResponse}
import io.delta.storage.commit.actions.{AbstractMetadata, AbstractProtocol}
import io.delta.storage.commit.uccommitcoordinator.UCCommitCoordinatorClient
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.scalactic.source.Position
import org.scalatest.Tag
import org.apache.spark.{SparkConf, SparkFunSuite}
import org.apache.spark.sql.{QueryTest, Row, SparkSession}
import org.apache.spark.sql.catalyst.{TableIdentifier => CatalystTableIdentifier}
import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.test.SharedSparkSession

case object CatalogManagedMaintenanceIncompatible
  extends Tag("CatalogManagedMaintenanceIncompatible")

// This trait is built to serve as a base trait for tests built for both CatalogManaged
// and commit-coordinators table feature.
trait CommitCoordinatorUtilBase {
  /**
   * Runs a specific test with commit coordinator feature unset.
   */
  def testWithDefaultCommitCoordinatorUnset(testName: String)(f: => Unit)

  /**
   * Runs the function `f` with commit coordinator table feature unset.
   * Any table created in function `f` have CatalogManaged/CoordinatedCommits disabled by default.
   */
  def withoutDefaultCCTableFeature(f: => Unit): Unit

  /**
   * Runs the function `f` with commit coordinator table feature set.
   * Any table created in function `f` have CatalogManaged/CoordinatedCommits enabled by default.`
   */
  def withDefaultCCTableFeature(f: => Unit): Unit

  /** Run the test with different backfill batch sizes: 1, 2, 10 */
  def testWithDifferentBackfillInterval(testName: String)(f: Int => Unit): Unit

  /** Register a builder to the appropriate builder provider. */
  def registerBuilder(builder: CommitCoordinatorBuilder): Unit

  /** Clear relevant table feature commit coordinator builders that are registered. */
  def clearBuilders(): Unit

  /** Returns the properties string to be used in the table creation for test. */
  def propertiesString: String

  /**
   * Returns true if this test is about CatalogManaged table feature.
   * Returns false if this test is about CoordinatedCommits tabel feature.
   */
  def isCatalogManagedTest: Boolean

  /** Old name of [[isCatalogManagedTest]], for code that still reads it. */
  final def isCatalogOwnedTest: Boolean = isCatalogManagedTest

  /** Keeps track of the number of table names pointing to the location. */
  protected val locRefCount: mutable.Map[String, Int] = mutable.Map.empty
}

trait CatalogManagedTestBaseSuite
  extends SparkFunSuite
  with DeltaTestUtilsBase
  with CommitCoordinatorUtilBase
  with SharedSparkSession {

  val defaultCatalogManagedFeatureEnabledKey: String =
    TableFeatureProtocolUtils.defaultPropertyKey(CatalogManagedTableFeature)

  // If this config is not overridden, newly created table is not CatalogManaged by default.
  // It returns the old name below. Override the old name until every reader reads this one.
  def catalogManagedCoordinatorBackfillBatchSize: Option[Int] =
    catalogOwnedCoordinatorBackfillBatchSize

  /**
   * Old name of [[catalogManagedCoordinatorBackfillBatchSize]], for suites that still override it.
   */
  def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = None

  def catalogManagedDefaultCreationEnabledInTests: Boolean =
    catalogManagedCoordinatorBackfillBatchSize.nonEmpty

  /** Old name of [[catalogManagedDefaultCreationEnabledInTests]], for code that still reads it. */
  final def catalogOwnedDefaultCreationEnabledInTests: Boolean =
    catalogManagedDefaultCreationEnabledInTests

  /**
   * Returns the commit coordinator client for the specified catalog.
   *
   * @param catalogName The name of the catalog to get the commit coordinator client for.
   * @return The commit coordinator client for the specified catalog.
   */
  protected def getCatalogManagedCommitCoordinatorClient(
      catalogName: String): CommitCoordinatorClient = {
    CatalogManagedCommitCoordinatorProvider.getBuilder(catalogName).getOrElse {
      throw new IllegalStateException(
        s"Commit coordinator builder is not available for the specified catalog: $catalogName")
    }.buildForCatalog(spark, catalogName)
  }

  override protected def sparkConf: SparkConf = {
    if (catalogManagedDefaultCreationEnabledInTests) {
      super.sparkConf.set(defaultCatalogManagedFeatureEnabledKey, "supported")
    } else {
      super.sparkConf
    }
  }

  override def clearBuilders(): Unit = {
    CatalogManagedCommitCoordinatorProvider.clearBuilders()
  }

  override def propertiesString: String =
    s"('delta.feature.${CatalogManagedTableFeature.name}' = 'supported')"

  override protected def beforeEach(): Unit = {
    super.beforeEach()
    CatalogManagedCommitCoordinatorProvider.clearBuilders()
    catalogManagedCoordinatorBackfillBatchSize.foreach { batchSize =>
      CatalogManagedCommitCoordinatorProvider.registerBuilder(
        catalogName = CatalogManagedTableUtils.DEFAULT_CATALOG_NAME_FOR_TESTING,
        commitCoordinatorBuilder = TrackingInMemoryCommitCoordinatorBuilder(batchSize)
      )
    }
    DeltaLog.clearCache()
  }

  override def testWithDefaultCommitCoordinatorUnset(testName: String)(f: => Unit): Unit = {
    test(testName) {
      withoutDefaultCCTableFeature {
        f
      }
    }
  }

  override def withDefaultCCTableFeature(f: => Unit): Unit = {
    val oldConfig = spark.conf.getOption(defaultCatalogManagedFeatureEnabledKey)
    spark.conf.set(defaultCatalogManagedFeatureEnabledKey, "supported")
    try { f } finally {
      if (oldConfig.isDefined) {
        spark.conf.set(defaultCatalogManagedFeatureEnabledKey, oldConfig.get)
      } else {
        spark.conf.unset(defaultCatalogManagedFeatureEnabledKey)
      }
    }
  }

  override def withoutDefaultCCTableFeature(f: => Unit): Unit = {
    val oldConfig = spark.conf.getOption(defaultCatalogManagedFeatureEnabledKey)
    spark.conf.unset(defaultCatalogManagedFeatureEnabledKey)
    try { f } finally {
      if (oldConfig.isDefined) {
        spark.conf.set(defaultCatalogManagedFeatureEnabledKey, oldConfig.get)
      }
    }
  }

  override protected def test(testName: String, testTags: Tag*)(testFun: => Any)(
      implicit pos: Position): Unit = {
    super.test(testName, testTags: _*) {
      if (catalogManagedDefaultCreationEnabledInTests &&
          testTags.contains(CatalogManagedMaintenanceIncompatible)) {
        cancel("Maintenance operation is not supported for catalog-managed tables")
      }
      testFun
    }
  }

  override def testWithDifferentBackfillInterval(testName: String)(f: Int => Unit): Unit = {
    Seq(1, 2, 10).foreach { backfillBatchSize =>
      test(s"$testName [Backfill batch size: $backfillBatchSize]") {
        CatalogManagedCommitCoordinatorProvider.clearBuilders()
        CatalogManagedCommitCoordinatorProvider.registerBuilder(
          "spark_catalog", TrackingInMemoryCommitCoordinatorBuilder(batchSize = backfillBatchSize))
        f(backfillBatchSize)
      }
    }
  }

  /** Run the test with:
   * 1. Without catalog-managed commits
   * 2. With catalog-managed commits at backfill batch sizes 1, 2, and 10
   */
  def testWithDifferentBackfillIntervalOptional(testName: String)(f: Option[Int] => Unit): Unit = {
    test(s"$testName [Backfill batch size: None]") {
      withoutDefaultCCTableFeature {
        f(None)
      }
    }
    testWithDifferentBackfillInterval(testName) { backfillBatchSize =>
      withDefaultCCTableFeature {
        f(Some(backfillBatchSize))
      }
    }
  }

  /**
   * Run the test against a [[TrackingCommitCoordinatorClient]] with backfill batch size =
   * `batchBackfillSize`
   */
  def testWithCatalogManaged(backfillBatchSize: Int)(testName: String)(f: => Unit): Unit = {
    test(s"$testName [Backfill batch size: $backfillBatchSize]") {
      CatalogManagedCommitCoordinatorProvider.clearBuilders()
      CatalogManagedCommitCoordinatorProvider.registerBuilder(
        CatalogManagedTableUtils.DEFAULT_CATALOG_NAME_FOR_TESTING,
        TrackingInMemoryCommitCoordinatorBuilder(batchSize = backfillBatchSize))
      withDefaultCCTableFeature {
        f
      }
    }
  }

  override def registerBuilder(builder: CommitCoordinatorBuilder): Unit = {
    assert(builder.isInstanceOf[CatalogManagedCommitCoordinatorBuilder],
      s"builder $builder(${builder.getName}) must be CatalogManagedCommitCoordinatorBuilder")
    CatalogManagedCommitCoordinatorProvider.registerBuilder(
      "spark_catalog", builder.asInstanceOf[CatalogManagedCommitCoordinatorBuilder])
  }

  override def isCatalogManagedTest: Boolean = true

  def deleteCatalogManagedTableFromCommitCoordinator(tableName: String): Unit = {
    val location = try {
      spark.sql(s"describe detail $tableName")
        .select("location")
        .first()
        .getAs[String](0)
    } catch {
      case NonFatal(_) =>
        // Ignore if the table does not exist/broken.
        return
    }
    deleteCatalogManagedTableFromCommitCoordinator(path = new Path(location))
  }

  def deleteCatalogManagedTableFromCommitCoordinator(path: Path): Unit = {
    val catalogName = "spark_catalog"
    val cc = CatalogManagedCommitCoordinatorProvider.getBuilder(catalogName).getOrElse {
      throw new IllegalStateException(
        s"Unable to get CatalogManagedCommitCoordinatorBuilder for table at path: ${path.toString}")
    }.buildForCatalog(spark, catalogName)

    assert(
      cc.isInstanceOf[TrackingCommitCoordinatorClient],
      s"Please implement delete/drop method for coordinator: ${cc.getClass.getName}")

    val locKey = path.toString.stripPrefix("file:")
    if (locRefCount.contains(locKey)) {
      locRefCount(locKey) -= 1
    }
    // When we create an external table in a location where some table already existed, two table
    // names could be pointing to the same location. We should only clean up the table data in the
    // commit coordinator when the last table name pointing to the location is dropped.
    if (locRefCount.getOrElse(locKey, 0) == 0) {
      val logPath = new Path(path, "_delta_log")
      cc.asInstanceOf[TrackingCommitCoordinatorClient]
        .delegatingCommitCoordinatorClient
        .asInstanceOf[InMemoryCommitCoordinator]
        .dropTable(logPath)
    }
    DeltaLog.clearCache()
  }

  /**
   * Old name of [[deleteCatalogManagedTableFromCommitCoordinator]], for suites that still call it.
   */
  final def deleteCatalogOwnedTableFromCommitCoordinator(tableName: String): Unit =
    deleteCatalogManagedTableFromCommitCoordinator(tableName)

  /**
   * Constructs the specific table properties for Catalog Managed tables.
   *
   * @param spark The Spark session.
   * @param metadata The metadata of the CC table.
   * @return A map of CC specific table properties.
   */
  def constructCatalogManagedSpecificTableProperties(
      spark: SparkSession,
      metadata: Metadata): Map[String, String] = {
    if (catalogManagedDefaultCreationEnabledInTests) {
      val qolConfs = CatalogManagedTableUtils.QOL_TABLE_FEATURES_AND_PROPERTIES
        .collect {
          case (feature, config, value)
          => config.key -> value
        }
        .toMap
      // RowTracking specific properties.
      qolConfs ++ Map(
        MaterializedRowId.MATERIALIZED_COLUMN_NAME_PROP ->
          metadata.configuration.getOrElse(
            MaterializedRowId.MATERIALIZED_COLUMN_NAME_PROP,
            fail(s"Failed to get ${MaterializedRowId.MATERIALIZED_COLUMN_NAME_PROP}.")
          ),
        MaterializedRowCommitVersion.MATERIALIZED_COLUMN_NAME_PROP ->
          metadata.configuration.getOrElse(
            MaterializedRowCommitVersion.MATERIALIZED_COLUMN_NAME_PROP,
            fail(s"Failed to get ${MaterializedRowCommitVersion.MATERIALIZED_COLUMN_NAME_PROP}.")
          )
      ) ++
      Map(DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key -> "true")
    } else {
      Map.empty
    }
  }

  /**
   * Returns the properties that are expected to show up in the table properties of a Delta table
   * when catalog managed is enabled in tests.
   */
  def extractCatalogManagedSpecificPropertiesIfEnabled(
      metadata: Metadata): Iterable[(String, String)] = {
    if (catalogManagedDefaultCreationEnabledInTests) {
      val CATALOG_MANAGED_TABLE_QOL_PROPERTY_KEYS =
        CatalogManagedTableUtils.QOL_TABLE_FEATURES_AND_PROPERTIES
          .map { case (_, config, _) => config.key }
          .filterNot(Set(
            DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key
          )) ++
          Seq(
            MaterializedRowId.MATERIALIZED_COLUMN_NAME_PROP,
            MaterializedRowCommitVersion.MATERIALIZED_COLUMN_NAME_PROP
          )
      CATALOG_MANAGED_TABLE_QOL_PROPERTY_KEYS.map { key =>
        key -> metadata.configuration.getOrElse(key,
          fail( s"Expected $key to be defined in the table properties"))
      } ++
      Option(DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key -> "true")
    } else {
      Seq.empty
    }
  }

  protected def withClassicCheckpointPolicyForCatalogManaged(f: => Unit): Unit = {
    if (catalogManagedDefaultCreationEnabledInTests) {
      withSQLConf(
        DeltaConfigs.CHECKPOINT_POLICY.defaultTablePropertyKey -> CheckpointPolicy.Classic.name) {
        f
      }
    } else {
      f
    }
  }

  protected def getDeltaLogWithSnapshot(
      tableIdentifier: CatalystTableIdentifier): (DeltaLog, Snapshot) = {
    DeltaLog.forTableWithSnapshot(spark, tableIdentifier)
  }

  protected def isICTEnabledForNewTablesCatalogManaged: Boolean = {
    catalogManagedCoordinatorBackfillBatchSize.nonEmpty ||
      spark.conf.getOption(
        DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.defaultTablePropertyKey).contains("true")
  }

  protected def validateTableFeatureAndMetadata(
      tableName: String,
      tableFeature: TableFeature,
      tableFeatureShouldPresent: Boolean,
      metadataShouldPresent: Boolean,
      config: DeltaConfig[_],
      targetValue: String): Unit = {
    val (_, snapshot) = getDeltaLogWithSnapshot(CatalystTableIdentifier(tableName))
    assert(snapshot.protocol.readerAndWriterFeatureNames.contains(tableFeature.name)
      === tableFeatureShouldPresent, s"expected table feature " +
      s"${tableFeature.name} to be ${if (tableFeatureShouldPresent) "present" else "absent"}")
    val metadataValue: String = if (config.key == DeltaConfigs.COLUMN_MAPPING_MODE.key) {
      config.fromMetaData(snapshot.metadata).asInstanceOf[DeltaColumnMappingMode].name
    } else if (config.key == DeltaConfigs.CHECKPOINT_POLICY.key) {
      config.fromMetaData(snapshot.metadata).asInstanceOf[CheckpointPolicy.Policy].name
    } else {
      config.fromMetaData(snapshot.metadata).toString
    }
    assert((metadataValue == targetValue) === metadataShouldPresent,
      s"expected the metadata configuration of ${tableFeature.name} to be " +
        s"${if (metadataShouldPresent) "present" else "absent"}")
  }

  protected def validateOnlySpecifiedQoLTableFeaturesAndMetadataPresent(
      tableName: String,
      supportedTableFeatures: Set[TableFeature]): Unit = {
    CatalogManagedTableUtils.qolTableFeatureAndProperties.foreach {
      case (t, config, value) =>
        val isSpecifiedTableFeature = supportedTableFeatures.contains(t)
        validateTableFeatureAndMetadata(
          tableName,
          tableFeature = t,
          tableFeatureShouldPresent = isSpecifiedTableFeature,
          metadataShouldPresent = isSpecifiedTableFeature,
          config,
          targetValue = value)
    }
    validateRowTrackingEnablement(
      tableName, expected = supportedTableFeatures.contains(RowTrackingFeature))
  }

  protected def validateRowTrackingEnablement(tableName: String, expected: Boolean): Unit = {
    // [[DomainMetadataTableFeature]] is a dependent feature of
    // [[RowTrackingFeature]] and would be enabled at the same time.
    // Note: [[DomainMetadataTableFeature]] does not have the corresponding metadata.
    val (_, snapshot) = getDeltaLogWithSnapshot(CatalystTableIdentifier(tableName))
    if (expected) {
      // If row tracking is enabled, we expect domain metadata to be added.
      // But when row tracking is not enabled, other features
      // such as Iceberg V2 could still add domain metadata.
      assert(
        snapshot.protocol.readerAndWriterFeatureNames.contains(DomainMetadataTableFeature.name))
    }
    // All [[AddFiles]] should have `baseRowId` properly propagated if RowTracking is enabled.
    if (expected) {
      assert(snapshot.allFiles.where(col("baseRowId").isNull).isEmpty)
    } else {
      assert(snapshot.allFiles.where(col("baseRowId").isNotNull).isEmpty)
    }
  }

  protected def validateQoLFeaturesEnablement(tableName: String, expected: Boolean): Unit = {
    CatalogManagedTableUtils.QOL_TABLE_FEATURES_AND_PROPERTIES.foreach { case (t, config, value) =>
      validateTableFeatureAndMetadata(
        tableName,
        tableFeature = t,
        tableFeatureShouldPresent = expected,
        metadataShouldPresent = expected,
        config,
        targetValue = value)
    }
    sql(s"INSERT INTO $tableName VALUES (3), (4), (5), (6)")
    QueryTest.checkAnswer(sql(s"SELECT * FROM $tableName"),
      Seq(Row(1), Row(2), Row(3), Row(4), Row(5), Row(6)))
    validateRowTrackingEnablement(
      tableName,
      expected)
  }

  /**
   * Helper function to manually populate `UCCommitCoordinatorClient.UC_TABLE_ID_KEY` in the
   * latest snapshot's metadata so the table looks as if the UC commit coordinator early path had
   * populated it. The `tableSource` selects between a path-based table (`Left(tempDir)`) and a
   * catalog table (`Right(tableName)`).
   */
  def addUCTableIdToTable(
      tableSource: Either[File, String],
      ucTableId: Option[String] = None): String = {
    val tableIdToUse = ucTableId.getOrElse(UUID.randomUUID().toString)
    val (txn, initialSnapshot) = tableSource match {
      case Left(tempDir) =>
        val (log, initialSnapshot) = DeltaLog.forTableWithSnapshot(spark, tempDir.getCanonicalPath)
        (log.startTransaction(), initialSnapshot)
      case Right(tableName) =>
        val deltaTable = DeltaTableV2(spark, CatalystTableIdentifier(tableName))
        val txn = deltaTable.startTransaction()
        (txn, txn.snapshot)
    }
    txn.commitActions(
      op = ManualUpdate,
      actions = initialSnapshot.metadata.copy(
        configuration = initialSnapshot.metadata.configuration ++
          Map(UCCommitCoordinatorClient.UC_TABLE_ID_KEY -> tableIdToUse)))
    tableIdToUse
  }
}

/** Old name of [[CatalogManagedTestBaseSuite]], for suites that still extend it. */
trait CatalogOwnedTestBaseSuite extends CatalogManagedTestBaseSuite

trait CoordinatedCommitsTestUtils
  extends DeltaTestUtilsBase
  with CommitCoordinatorUtilBase { self: SparkFunSuite with SharedSparkSession =>

  protected val defaultCommitsCoordinatorName = "tracking-in-memory"
  protected val defaultCommitsCoordinatorConf = Map("randomConf" -> "randomConfValue")

  override def testWithDefaultCommitCoordinatorUnset(testName: String)(f: => Unit): Unit = {
    test(testName) {
      withoutDefaultCCTableFeature {
        f
      }
    }
  }

  override def withDefaultCCTableFeature(f: => Unit): Unit = {
    val confJson = JsonUtils.toJson(defaultCommitsCoordinatorConf)
    withSQLConf(
      DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.defaultTablePropertyKey ->
        defaultCommitsCoordinatorName,
      DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.defaultTablePropertyKey -> confJson) {
      f
    }
  }

  override def withoutDefaultCCTableFeature(f: => Unit): Unit = {
    val defaultCoordinatedCommitsConfs = CoordinatedCommitsUtils
      .getDefaultCCConfigurations(spark, withDefaultKey = true)
    defaultCoordinatedCommitsConfs.foreach { case (defaultKey, _) =>
      spark.conf.unset(defaultKey)
    }
    try { f } finally {
      defaultCoordinatedCommitsConfs.foreach { case (defaultKey, oldValue) =>
        spark.conf.set(defaultKey, oldValue)
      }
    }
  }

  def withCustomCoordinatedCommitsTableProperties(
      commitCoordinatorName: String,
      conf: Map[String, String] = Map("randomConf" -> "randomConfValue"))(f: => Unit): Unit = {
    withSQLConf(
      DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.defaultTablePropertyKey ->
        commitCoordinatorName,
      DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.defaultTablePropertyKey ->
        JsonUtils.toJson(conf)) {
      f
    }
  }

  override def testWithDifferentBackfillInterval(testName: String)(f: Int => Unit): Unit = {
    Seq(1, 2, 10).foreach { backfillBatchSize =>
      test(s"$testName [Backfill batch size: $backfillBatchSize]") {
        CommitCoordinatorProvider.clearNonDefaultBuilders()
        CommitCoordinatorProvider.registerBuilder(
          TrackingInMemoryCommitCoordinatorBuilder(backfillBatchSize))
        CommitCoordinatorProvider.registerBuilder(
          InMemoryCommitCoordinatorBuilder(backfillBatchSize))
        f(backfillBatchSize)
      }
    }
  }

  override def registerBuilder(builder: CommitCoordinatorBuilder): Unit = {
    CommitCoordinatorProvider.registerBuilder(builder)
  }

  override def clearBuilders(): Unit = {
    CommitCoordinatorProvider.clearNonDefaultBuilders()
  }

  override def propertiesString: String = {
    val coordinatedCommitsConfJson = JsonUtils.toJson(defaultCommitsCoordinatorConf)
    s"('${DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.key}' =" +
      s"'$defaultCommitsCoordinatorName', " +
      s"'${DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.key}' = '$coordinatedCommitsConfJson')"
  }

  override def isCatalogManagedTest: Boolean = false

  def getUpdatedActionsForZerothCommit(
      commitInfo: CommitInfo,
      oldMetadata: Metadata = Metadata()): UpdatedActions = {
    val newMetadataConfiguration =
      oldMetadata.configuration +
        (DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.key -> defaultCommitsCoordinatorName)
    val newMetadata = oldMetadata.copy(configuration = newMetadataConfiguration)
    new UpdatedActions(commitInfo, newMetadata, Protocol(), oldMetadata, Protocol())
  }

  def getUpdatedActionsForNonZerothCommit(commitInfo: CommitInfo): UpdatedActions = {
    val updatedActions = getUpdatedActionsForZerothCommit(commitInfo)
    new UpdatedActions(
      updatedActions.getCommitInfo,
      updatedActions.getNewMetadata,
      updatedActions.getNewProtocol,
      updatedActions.getNewMetadata,
      updatedActions.getOldProtocol
    )
  }

}

case class TrackingInMemoryCommitCoordinatorBuilder(
    batchSize: Long,
    defaultCommitCoordinatorClientOpt: Option[CommitCoordinatorClient] = None,
    defaultCommitCoordinatorName: String = "tracking-in-memory")
  extends CatalogManagedCommitCoordinatorBuilder {
  lazy val trackingInMemoryCommitCoordinatorClient =
    defaultCommitCoordinatorClientOpt.getOrElse {
      new TrackingCommitCoordinatorClient(
        new PredictableUuidInMemoryCommitCoordinatorClient(batchSize))
    }

  override def getName: String = defaultCommitCoordinatorName
  override def build(spark: SparkSession, conf: Map[String, String]): CommitCoordinatorClient = {
    trackingInMemoryCommitCoordinatorClient
  }

  override def buildForCatalog(
      spark: SparkSession, catalogName: String): CommitCoordinatorClient = {
    trackingInMemoryCommitCoordinatorClient
  }
}

class PredictableUuidInMemoryCommitCoordinatorClient(batchSize: Long)
  extends InMemoryCommitCoordinator(batchSize) {

  var nextUuidSuffix = 1L
  override def generateUUID(): String = {
    nextUuidSuffix += 1
    s"uuid-${nextUuidSuffix - 1}"
  }
}

object TrackingCommitCoordinatorClient {
  private val insideOperation = new ThreadLocal[Boolean] {
    override def initialValue(): Boolean = false
  }
}

class TrackingCommitCoordinatorClient(
    val delegatingCommitCoordinatorClient: CommitCoordinatorClient)
  extends CommitCoordinatorClient {

  val numCommitsCalled = new AtomicInteger(0)
  val numGetCommitsCalled = new AtomicInteger(0)
  val numBackfillToVersionCalled = new AtomicInteger(0)
  val numRegisterTableCalled = new AtomicInteger(0)
  val lastGetCommitsStartVersion = new AtomicReference[java.lang.Long](null)

  def recordOperation[T](op: String)(f: => T): T = {
    val oldInsideOperation = TrackingCommitCoordinatorClient.insideOperation.get()
    try {
      if (!TrackingCommitCoordinatorClient.insideOperation.get()) {
        op match {
          case "commit" => numCommitsCalled.incrementAndGet()
          case "getCommits" => numGetCommitsCalled.incrementAndGet()
          case "backfillToVersion" => numBackfillToVersionCalled.incrementAndGet()
          case "registerTable" => numRegisterTableCalled.incrementAndGet()
          case _ => ()
        }
      }
      TrackingCommitCoordinatorClient.insideOperation.set(true)
      f
    } finally {
      TrackingCommitCoordinatorClient.insideOperation.set(oldInsideOperation)
    }
  }

  override def commit(
      logStore: LogStore,
      hadoopConf: Configuration,
      tableDesc: TableDescriptor,
      commitVersion: Long,
      actions: java.util.Iterator[String],
      updatedActions: UpdatedActions): CommitResponse = recordOperation("commit") {
    delegatingCommitCoordinatorClient.commit(
      logStore,
      hadoopConf,
      tableDesc,
      commitVersion,
      actions,
      updatedActions)
  }

  override def getCommits(
      tableDesc: TableDescriptor,
      startVersion: java.lang.Long,
      endVersion: java.lang.Long): JGetCommitsResponse = recordOperation("getCommits") {
    lastGetCommitsStartVersion.set(startVersion)
    delegatingCommitCoordinatorClient.getCommits(tableDesc, startVersion, endVersion)
  }

  override def backfillToVersion(
      logStore: LogStore,
      hadoopConf: Configuration,
      tableDesc: TableDescriptor,
      version: Long,
      lastKnownBackfilledVersion: java.lang.Long): Unit = recordOperation("backfillToVersion") {
    delegatingCommitCoordinatorClient.backfillToVersion(
      logStore,
      hadoopConf,
      tableDesc,
      version,
      lastKnownBackfilledVersion)
  }

  override def semanticEquals(other: CommitCoordinatorClient): Boolean = {
    other match {
      case otherTracking: TrackingCommitCoordinatorClient =>
        delegatingCommitCoordinatorClient.semanticEquals(
          otherTracking.delegatingCommitCoordinatorClient)
      case _ =>
        delegatingCommitCoordinatorClient.semanticEquals(other)
    }
  }

  def reset(): Unit = {
    numCommitsCalled.set(0)
    numGetCommitsCalled.set(0)
    numBackfillToVersionCalled.set(0)
    lastGetCommitsStartVersion.set(null)
  }

  override def registerTable(
      logPath: Path,
      tableIdentifier: Optional[TableIdentifier],
      currentVersion: Long,
      currentMetadata: AbstractMetadata,
      currentProtocol: AbstractProtocol): java.util.Map[String, String] =
    recordOperation("registerTable") {
      delegatingCommitCoordinatorClient.registerTable(
        logPath, tableIdentifier, currentVersion, currentMetadata, currentProtocol)
    }
}

/**
 * A helper class which enables coordinated-commits for the test suite based on the given
 * `coordinatedCommitsBackfillBatchSize` conf.
 */
trait CoordinatedCommitsBaseSuite
  extends SparkFunSuite
  with SharedSparkSession
  with CoordinatedCommitsTestUtils {

  // If this config is not overridden, coordinated commits are disabled.
  def coordinatedCommitsBackfillBatchSize: Option[Int] = None

  final def coordinatedCommitsEnabledInTests: Boolean = coordinatedCommitsBackfillBatchSize.nonEmpty

  // In case some tests reuse the table path/name with DROP table, this method can be used to
  // clean the table data in the commit coordinator. Note that we should call this before
  // the table actually gets DROP.
  def deleteTableFromCommitCoordinator(tableName: String): Unit = {
    val location = try {
      spark.sql(s"describe detail $tableName")
        .select("location")
        .first()
        .getAs[String](0)
    } catch {
      case NonFatal(_) =>
        // Ignore if the table does not exist/broken.
        return
    }
    deleteTableFromCommitCoordinator(new Path(location))
  }

  def deleteTableFromCommitCoordinator(path: Path): Unit = {
    val cc = CommitCoordinatorProvider.getCommitCoordinatorClient(
      defaultCommitsCoordinatorName, defaultCommitsCoordinatorConf, spark)
    assert(
      cc.isInstanceOf[TrackingCommitCoordinatorClient],
      s"Please implement delete/drop method for coordinator: ${cc.getClass.getName}")

    val locKey = path.toString.stripPrefix("file:")
    if (locRefCount.contains(locKey)) {
      locRefCount(locKey) -= 1
    }
    // When we create an external table in a location where some table already existed, two table
    // names could be pointing to the same location. We should only clean up the table data in the
    // commit coordinator when the last table name pointing to the location is dropped.
    if (locRefCount.getOrElse(locKey, 0) == 0) {
      val logPath = new Path(path, "_delta_log")
      cc.asInstanceOf[TrackingCommitCoordinatorClient]
        .delegatingCommitCoordinatorClient
        .asInstanceOf[InMemoryCommitCoordinator]
        .dropTable(logPath)
    }
    DeltaLog.clearCache()
  }

  override protected def sparkConf: SparkConf = {
    if (coordinatedCommitsBackfillBatchSize.nonEmpty) {
      val coordinatedCommitsCoordinatorJson = JsonUtils.toJson(defaultCommitsCoordinatorConf)
      super.sparkConf
        .set(
          DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.defaultTablePropertyKey,
          defaultCommitsCoordinatorName)
        .set(
          DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.defaultTablePropertyKey,
          coordinatedCommitsCoordinatorJson)
    } else {
      super.sparkConf
    }
  }

  override def beforeEach(): Unit = {
    super.beforeEach()
    CommitCoordinatorProvider.clearNonDefaultBuilders()
    coordinatedCommitsBackfillBatchSize.foreach { batchSize =>
      CommitCoordinatorProvider.registerBuilder(TrackingInMemoryCommitCoordinatorBuilder(batchSize))
    }
    DeltaLog.clearCache()
  }

  protected def isICTEnabledForNewTables: Boolean = {
    spark.conf.getOption(
      DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.defaultTablePropertyKey).nonEmpty ||
      spark.conf.getOption(
        DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.defaultTablePropertyKey).contains("true")
  }
}

trait WithCatalogOwnedBatch1 { self: CatalogManagedTestBaseSuite =>
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

trait WithCatalogOwnedBatch2 { self: CatalogManagedTestBaseSuite =>
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

trait WithCatalogOwnedBatch100 { self: CatalogManagedTestBaseSuite =>
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}
