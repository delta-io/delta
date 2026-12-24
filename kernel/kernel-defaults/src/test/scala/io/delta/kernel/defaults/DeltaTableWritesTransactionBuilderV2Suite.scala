/*
 * Copyright (2025) The Delta Lake Project Authors.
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
package io.delta.kernel.defaults

import java.util.{Optional, UUID}

import scala.collection.JavaConverters._
import scala.collection.immutable.Seq

import io.delta.kernel.{Operation, Table, TableManager}
import io.delta.kernel.commit.{CommitMetadata, CommitResponse, Committer}
import io.delta.kernel.data.Row
import io.delta.kernel.defaults.engine.{DefaultEngine, DefaultJsonHandler}
import io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO
import io.delta.kernel.defaults.utils.WriteUtilsWithV2Builders
import io.delta.kernel.engine.{Engine, JsonHandler}
import io.delta.kernel.exceptions.{KernelException, MaxCommitRetryLimitReachedException, TableAlreadyExistsException}
import io.delta.kernel.expressions.Column
import io.delta.kernel.internal.{SnapshotImpl, TableConfig}
import io.delta.kernel.internal.actions.{AddFile, CommitInfo, SingleAction}
import io.delta.kernel.internal.commit.DefaultFileSystemManagedTableOnlyCommitter
import io.delta.kernel.internal.fs.{Path => KernelPath}
import io.delta.kernel.internal.table.SnapshotBuilderImpl
import io.delta.kernel.internal.tablefeatures.TableFeatures
import io.delta.kernel.internal.util.ColumnMapping
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.transaction.UpdateTableTransactionBuilder
import io.delta.kernel.types.IntegerType
import io.delta.kernel.utils.CloseableIterable.{emptyIterable, inMemoryIterable}
import io.delta.kernel.utils.CloseableIterator

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.actions.{CommitInfo => SparkCommitInfo}
import org.apache.spark.sql.delta.clustering.{ClusteringMetadataDomain => SparkClusteringMetadataDomain}

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path

/**
 * Tests for the V2 transaction builders [[CreateTableTransactionBuilder]] and
 * [[UpdateTableTransactionBuilder]]. We don't cover the full scope of tests we have for
 * TransactionBuilderV1 (to do so, we would have to duplicate many, many of the existing suites).
 * Instead, we selectively run everything in [[DeltaTableWritesSuite]] as well as some additional
 * white-box-tests for the logic specific to the new builders. The main metadata validation +
 * update logic is shared by both V1 + V2 builders in
 * [[io.delta.kernel.internal.TransactionMetadataFactory]] and thus is covered by all the existing
 * tests we have for the V1 builder (ideally we would have unit tests for just
 * TransactionMetadataFactory in the future).
 *
 * <p>In the future, we should consider duplicating additional test suites with these builders
 * (requires sharding our Kernel CI tests first to avoid increasing CI runtime too much).
 */
class DeltaTableWritesTransactionBuilderV2Suite extends DeltaTableWritesSuite
    with WriteUtilsWithV2Builders {

  ///////////////////////////////////////////////////
  // Tests for code logic within the builder impls //
  ///////////////////////////////////////////////////

  // TablePropertiesTransactionBuilderV2Suite tests table property validation, normalization and
  // unset/set overlap for Create + Update

  // Tested in DeltaTableWritesSuite: setTxnOpt (covered by idempotent writes test)
  // Tested in DeltaTableWritesSuite: validateKernelCanWriteToTable (covered by unsupported
  // writer feature test)

  test("Cannot add clustering columns to a partitioned table") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(
        engine,
        tablePath,
        testPartitionSchema,
        partCols = testPartitionColumns)
      val e = intercept[KernelException] {
        TableManager.loadSnapshot(tablePath)
          .asInstanceOf[SnapshotBuilderImpl].build(engine)
          .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
          .withClusteringColumns(List(new Column("part1")).asJava)
      }
      assert(e.getMessage.contains("Cannot enable clustering on a partitioned table"))

    }
  }

  test("Cannot use UpdateTableTransactionBuilder with incompatible operations") {
    Seq(Operation.CREATE_TABLE, Operation.REPLACE_TABLE).foreach { op =>
      withTempDirAndEngine { (tablePath, engine) =>
        createEmptyTable(
          engine,
          tablePath,
          testSchema)
        val e = intercept[IllegalArgumentException] {
          TableManager.loadSnapshot(tablePath)
            .build(engine)
            .buildUpdateTableTransaction(testEngineInfo, op)
        }
        assert(e.getMessage.contains(
          s"Operation $op is not compatible with Snapshot::buildUpdateTableTransaction"))
      }
    }
  }

  test("UpdateTableTransactionBuilder uses the committer provided during snapshot building") {
    withTempDirAndEngine { (tablePath, engine) =>
      class FakeCommitter extends Committer {
        override def commit(
            engine: Engine,
            finalizedActions: CloseableIterator[Row],
            commitMetadata: CommitMetadata): CommitResponse = {
          throw new RuntimeException("This is a fake committer")
        }
      }
      createEmptyTable(
        engine,
        tablePath,
        testSchema)

      // Build snapshot with committer and start txn
      val txn = TableManager.loadSnapshot(tablePath)
        .withCommitter(new FakeCommitter())
        .build(engine)
        .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
        .build(engine)

      // Check the txn returns the correct committer
      assert(txn.getCommitter.isInstanceOf[FakeCommitter])
      // Check that the txn invokes the provided committer upon commit
      val e = intercept[RuntimeException] {
        txn.commit(engine, emptyIterable())
      }
      assert(e.getMessage.contains("This is a fake committer"))
    }
  }

  test("UpdateTableTransactionBuilder records a declared blind append in the commitInfo") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)
      val txn = TableManager.loadSnapshot(tablePath)
        .build(engine)
        .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
        .withBlindAppend()
        .build(engine)
      val version = commitAppendData(engine, txn, seqOfUnpartitionedDataBatch1).getVersion

      // Delta Spark reads the commit as a blind append
      val deltaLog = DeltaLog.forTable(spark, new Path(tablePath))
      assert(deltaLog.history.getHistory(version, Some(version)).head.isBlindAppend === Some(true))
    }
  }

  /** Returns the AddFile that the append at version 0 committed. */
  private def readAddFileOfVersion0(engine: Engine, tablePath: String): AddFile = {
    readCommitFile(
      engine,
      tablePath,
      version = 0,
      row => {
        val addOrdinal = row.getSchema.indexOf("add")
        if (row.isNullAt(addOrdinal)) None else Some(new AddFile(row.getStruct(addOrdinal)))
      }).get.asInstanceOf[AddFile]
  }

  private def buildBlindAppend(engine: Engine, tablePath: String) = {
    TableManager.loadSnapshot(tablePath)
      .build(engine)
      .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
      .withBlindAppend()
  }

  test("UpdateTableTransactionBuilder fails a declared blind append that removes a file") {
    withTempDirAndEngine { (tablePath, engine) =>
      appendData(
        engine,
        tablePath,
        isNewTable = true,
        testSchema,
        data = seqOfUnpartitionedDataBatch1)
      val committedFile = readAddFileOfVersion0(engine, tablePath)

      // The commit fails on a remove with either dataChange value
      Seq(true, false).foreach { dataChange =>
        val removeAction = SingleAction.createRemoveFileSingleAction(
          committedFile.toRemoveFileRow(dataChange, Optional.empty()))

        val txn = buildBlindAppend(engine, tablePath).build(engine)
        val actions = inMemoryIterable(toCloseableIterator(Seq(removeAction).asJava.iterator()))
        val e = intercept[KernelException] {
          txn.commit(engine, actions)
        }
        assert(e.getMessage.contains("built with withBlindAppend() and tried to remove a file"))
        assert(TableManager.loadSnapshot(tablePath).build(engine).getVersion === 0)

        // The commit checks the actions as it writes them, so it also fails when a valid add
        // comes before the remove
        val addThenRemoveTxn = buildBlindAppend(engine, tablePath).build(engine)
        val adds = stageData(
          addThenRemoveTxn.getTransactionState(engine),
          Map.empty,
          seqOfUnpartitionedDataBatch1.flatMap(_._2))
        val addThenRemove =
          inMemoryIterable(adds.combine(toCloseableIterator(Seq(removeAction).asJava.iterator())))
        val addThenRemoveError = intercept[KernelException] {
          addThenRemoveTxn.commit(engine, addThenRemove)
        }
        assert(addThenRemoveError.getMessage.contains(
          "built with withBlindAppend() and tried to remove a file"))
        assert(TableManager.loadSnapshot(tablePath).build(engine).getVersion === 0)
      }
    }
  }

  test("UpdateTableTransactionBuilder fails a declared blind append that adds a file with " +
    "dataChange=false") {
    withTempDirAndEngine { (tablePath, engine) =>
      appendData(
        engine,
        tablePath,
        isNewTable = true,
        testSchema,
        data = seqOfUnpartitionedDataBatch1)
      val committedFile = readAddFileOfVersion0(engine, tablePath)
      val addWithoutDataChange = SingleAction.createAddFileSingleAction(
        AddFile.createAddFileRowWithStatsJson(
          committedFile.getPath,
          committedFile.getPartitionValues,
          committedFile.getSize,
          committedFile.getModificationTime,
          false, /* dataChange */
          Optional.empty(),
          Optional.empty(),
          Optional.empty(),
          Optional.empty(),
          committedFile.getStatsJson))

      val txn = buildBlindAppend(engine, tablePath).build(engine)
      val actions =
        inMemoryIterable(toCloseableIterator(Seq(addWithoutDataChange).asJava.iterator()))
      val e = intercept[KernelException] {
        txn.commit(engine, actions)
      }
      assert(e.getMessage.contains(
        "built with withBlindAppend() and tried to add a file with dataChange=false"))
      assert(TableManager.loadSnapshot(tablePath).build(engine).getVersion === 0)
    }
  }

  test("UpdateTableTransactionBuilder rejects a declared blind append that changes the schema or " +
    "the table properties") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(
        engine,
        tablePath,
        testSchema,
        tableProperties = Map(ColumnMapping.COLUMN_MAPPING_MODE_KEY -> "id"))
      val newSchema = getMetadata(engine, tablePath).getSchema.add("newCol", IntegerType.INTEGER)

      Seq[UpdateTableTransactionBuilder => UpdateTableTransactionBuilder](
        _.withUpdatedSchema(newSchema),
        _.withTablePropertiesAdded(Map(TableConfig.APPEND_ONLY_ENABLED.getKey -> "true").asJava))
        .foreach { change =>
          val e = intercept[IllegalArgumentException] {
            change(buildBlindAppend(engine, tablePath)).build(engine)
          }
          assert(e.getMessage.contains(
            "withBlindAppend() does not support metadata or protocol changes"))
        }
      assert(TableManager.loadSnapshot(tablePath).build(engine).getVersion === 0)
    }
  }

  test("UpdateTableTransactionBuilder records the caller's txnId, operationParameters and " +
    "operationMetrics in the commitInfo of an OPTIMIZE") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)
      val txnId = UUID.randomUUID()
      val operationParameters = Map("predicate" -> "[]", "zOrderBy" -> "[]", "clusterBy" -> "[]")
      val operationMetrics = Map("numRemovedFiles" -> "2", "numAddedFiles" -> "1")

      val version = TableManager.loadSnapshot(tablePath)
        .build(engine)
        .buildUpdateTableTransaction(testEngineInfo, Operation.OPTIMIZE)
        .withCommitInfoTxnId(txnId)
        .withOperationParameters(operationParameters.asJava)
        .withOperationMetrics(operationMetrics.asJava)
        .build(engine)
        .commit(engine, emptyIterable[Row]())
        .getVersion

      // Delta Spark reads all four from the commit
      val commitInfo = sparkCommitInfo(tablePath, version)
      assert(commitInfo.operation === "OPTIMIZE")
      assert(commitInfo.txnId === Some(txnId.toString))
      assert(commitInfo.operationParameters === operationParameters)
      assert(commitInfo.operationMetrics === Some(operationMetrics))
    }
  }

  test("UpdateTableTransactionBuilder records a random txnId and empty operationParameters and " +
    "operationMetrics when the caller sets none") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)
      appendData(engine, tablePath, data = seqOfUnpartitionedDataBatch1)
      appendData(engine, tablePath, data = seqOfUnpartitionedDataBatch1)

      val commitInfos = Seq(1L, 2L).map(sparkCommitInfo(tablePath, _))
      // Each transaction records its own random UUID
      val txnIds = commitInfos.map(_.txnId.get)
      txnIds.foreach(UUID.fromString)
      assert(txnIds.distinct.size === 2)
      commitInfos.foreach { commitInfo =>
        assert(commitInfo.operationParameters === Map.empty)
        assert(commitInfo.operationMetrics === Some(Map.empty))
      }
    }
  }

  /** Returns the commitInfo that Delta Spark reads from the commit at the given version. */
  private def sparkCommitInfo(tablePath: String, version: Long): SparkCommitInfo = {
    DeltaLog.forTable(spark, new Path(tablePath))
      .getChanges(version)
      .next()
      ._2
      .collectFirst { case commitInfo: SparkCommitInfo => commitInfo }
      .get
  }

  test("transaction builders record the caller's commit tags in the commitInfo") {
    withTempDirAndEngine { (tablePath, engine) =>
      val createTags = Map("purpose" -> "create")
      val updateTags = Map("purpose" -> "update", "maintenance" -> "true")
      val replaceTags = Map("purpose" -> "replace")

      TableManager.buildCreateTableTransaction(tablePath, testSchema, testEngineInfo)
        .withCommitTags(createTags.asJava)
        .build(engine)
        .commit(engine, emptyIterable[Row]())
      TableManager.loadSnapshot(tablePath)
        .build(engine)
        .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
        .withCommitTags(updateTags.asJava)
        .build(engine)
        .commit(engine, emptyIterable[Row]())
      TableManager.loadSnapshot(tablePath)
        .build(engine)
        .asInstanceOf[SnapshotImpl]
        .buildReplaceTableTransaction(testSchema, testEngineInfo)
        .withCommitTags(replaceTags.asJava)
        .build(engine)
        .commit(engine, emptyIterable[Row]())

      // Kernel and Delta Spark read the tags of each commit
      Seq(createTags, updateTags, replaceTags).zipWithIndex.foreach { case (tags, version) =>
        assert(kernelCommitInfo(engine, tablePath, version).getTags.asScala === tags)
        assert(sparkCommitInfo(tablePath, version).tags === Some(tags))
      }
    }
  }

  test("transaction builders write no commit tags when the caller sets none or an empty map") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)
      TableManager.loadSnapshot(tablePath)
        .build(engine)
        .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
        .withCommitTags(Map.empty[String, String].asJava)
        .build(engine)
        .commit(engine, emptyIterable[Row]())

      Seq(0L, 1L).foreach { version =>
        assert(kernelCommitInfo(engine, tablePath, version).getTags.isEmpty)
        assert(sparkCommitInfo(tablePath, version).tags === None)
      }
    }
  }

  test("commitInfo records the version that the transaction read as readVersion") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)
      // Built on version 0, but another append commits version 1 first
      val txn = TableManager.loadSnapshot(tablePath)
        .build(engine)
        .buildUpdateTableTransaction(testEngineInfo, Operation.WRITE)
        .build(engine)
      appendData(engine, tablePath, data = seqOfUnpartitionedDataBatch1)
      // The commit resolves the conflict with version 1 and lands at version 2
      assert(commitAppendData(engine, txn, seqOfUnpartitionedDataBatch2).getVersion === 2)

      // A create read no version; both appends read version 0
      assert(sparkCommitInfo(tablePath, 0).readVersion === None)
      assert(sparkCommitInfo(tablePath, 1).readVersion === Some(0L))
      assert(sparkCommitInfo(tablePath, 2).readVersion === Some(0L))
      assert(kernelCommitInfo(engine, tablePath, 2).getReadVersion === Optional.of(0L))
    }
  }

  /** Returns the commitInfo that Kernel reads from the commit at the given version. */
  private def kernelCommitInfo(engine: Engine, tablePath: String, version: Long): CommitInfo = {
    CommitInfo
      .unsafeTryReadCommitInfoFromPublishedDeltaFile(
        engine,
        new KernelPath(tablePath, "_delta_log"),
        version)
      .get
  }

  test("create table fails when the table already exists (non-catalog-managed)") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)
      intercept[TableAlreadyExistsException] {
        TableManager.buildCreateTableTransaction(
          tablePath,
          testSchema,
          testEngineInfo).build(engine)
      }
    }
  }

  test("CreateTableTransactionBuilderImpl::build does NOT check if the table already exists " +
    "when creating a catalogManaged table") {
    // The catalog is responsible for providing a valid, empty table location when creating
    // catalogManaged tables. CreateTableTransactionBuilderImpl::build does NOT check if the table
    // exists when creating a catalogManaged table.
    //
    // This test validates that the above logic is correct, by first creating a table at a given
    // path P, and then trying to create a catalogManaged table at the same path P. We expect that
    // CreateTableTransactionBuilderImpl::build should NOT throw.
    withTempDirAndEngine { (tablePath, engine) =>
      // Create the table
      createEmptyTable(engine, tablePath, testSchema)

      // Now create it again but with catalogManaged supported. This should NOT throw.
      TableManager.buildCreateTableTransaction(tablePath, testSchema, testEngineInfo)
        .withTableProperties(
          Map(
            TableFeatures.CATALOG_MANAGED_RW_FEATURE.getTableFeatureSupportKey
              -> "supported").asJava)
        .build(engine)
    }
  }

  //////////////////////////////////////////////////////////////////////////////////////////////////
  // Tests that builder impls correctly propagate inputs + outputs for TransactionMetadataFactory //
  //////////////////////////////////////////////////////////////////////////////////////////////////

  // Table props are checked in TablePropertiesTransactionBuilderV2Suite + DeltaTableWritesSuite
  // Transaction Id is checked in DeltaTableWritesSuite
  // Max retries is checked DeltaTableWritesSuite for Update
  // Creating partitioned table is covered in DeltaTableWritesSuite

  test("Creating a table with clustering columns and updating the clustering columns") {
    withTempDirAndEngine { (tablePath, engine) =>
      def checkClusteringColsWithSpark(expectedCols: Seq[Seq[String]]): Unit = {
        val deltaLog = DeltaLog.forTable(spark, new Path(tablePath))
        val clusteringMetadataDomainRead =
          SparkClusteringMetadataDomain.fromSnapshot(deltaLog.update())
        assert(clusteringMetadataDomainRead.exists(_.clusteringColumns === expectedCols))
      }
      createEmptyTable(
        engine,
        tablePath,
        testPartitionSchema,
        clusteringColsOpt = Some(testClusteringColumns))
      // Validate with Spark that the clustering columns are set
      checkClusteringColsWithSpark(Seq(Seq("part1"), Seq("part2")))
      // Update clustering columns and check that they are updated
      updateTableMetadata(engine, tablePath, clusteringColsOpt = Some(List(new Column("part1"))))
      checkClusteringColsWithSpark(Seq(Seq("part1")))
    }
  }

  test("CreateTableTransactionBuilder writes the table description") {
    withTempDirAndEngine { (tablePath, engine) =>
      TableManager.buildCreateTableTransaction(tablePath, testSchema, testEngineInfo)
        .withDescription("table description")
        .build(engine)
        .commit(engine, emptyIterable())

      assert(getMetadata(engine, tablePath).getDescription === Optional.of("table description"))
      // Delta Spark reads it as the table description
      assert(sparkDescription(tablePath) === Some("table description"))
    }

    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(engine, tablePath, testSchema)

      assert(!getMetadata(engine, tablePath).getDescription.isPresent)
      assert(sparkDescription(tablePath) === None)
    }
  }

  test("UpdateTableTransactionBuilder changes the table description") {
    withTempDirAndEngine { (tablePath, engine) =>
      def updateDescription(description: String): Long = {
        TableManager.loadSnapshot(tablePath)
          .build(engine)
          .buildUpdateTableTransaction(testEngineInfo, Operation.MANUAL_UPDATE)
          .withDescription(description)
          .build(engine)
          .commit(engine, emptyIterable())
          .getVersion
      }
      def commitHasMetadata(version: Long): Boolean = {
        getMetadataActionFromCommit(engine, Table.forPath(engine, tablePath), version).isDefined
      }

      createEmptyTable(
        engine,
        tablePath,
        testSchema,
        tableProperties = Map("key" -> "value"))
      val metadataBefore = getMetadata(engine, tablePath)

      // A new description commits a metadata action that keeps the rest of the metadata
      val newDescriptionVersion = updateDescription("new description")
      assert(commitHasMetadata(newDescriptionVersion))
      val metadataAfter = getMetadata(engine, tablePath)
      assert(metadataAfter.getDescription === Optional.of("new description"))
      assert(metadataAfter.getId === metadataBefore.getId)
      assert(metadataAfter.getSchema === metadataBefore.getSchema)
      assert(metadataAfter.getConfiguration === metadataBefore.getConfiguration)
      assert(sparkDescription(tablePath) === Some("new description"))

      // The same description again does not commit a metadata action
      val sameDescriptionVersion = updateDescription("new description")
      assert(!commitHasMetadata(sameDescriptionVersion))

      // Later metadata changes keep the description
      updateTableMetadata(engine, tablePath, tableProperties = Map("key" -> "newValue"))
      assert(getMetadata(engine, tablePath).getDescription === Optional.of("new description"))
      assert(sparkDescription(tablePath) === Some("new description"))
    }
  }

  test("Can evolve schema using withUpdatedSchema") {
    withTempDirAndEngine { (tablePath, engine) =>
      createEmptyTable(
        engine,
        tablePath,
        testSchema,
        tableProperties = Map(ColumnMapping.COLUMN_MAPPING_MODE_KEY -> "id"))
      val currentSchema = getMetadata(engine, tablePath).getSchema
      assert(currentSchema.indexOf("newCol") == -1)
      val newSchema = currentSchema.add("newCol", IntegerType.INTEGER)
      updateTableMetadata(engine, tablePath, schema = newSchema)
      // Validate that the new column exits
      assert(getMetadata(engine, tablePath).getSchema.indexOf("newCol") >= 0)
    }
  }

  test("maxRetries is obeyed for Create table (error not a conflict)") {
    withTempDirAndEngine { (tablePath, engine) =>
      val fileIO = new HadoopFileIO(new Configuration())
      class CustomJsonHandler extends DefaultJsonHandler(fileIO) {
        var attemptCount = 0
        override def writeJsonFileAtomically(
            filePath: String,
            data: CloseableIterator[Row],
            overwrite: Boolean): Unit = {
          attemptCount += 1
          if (attemptCount == 1) {
            // The default committer will turn this into a CFE(isRetryable=true, isConflict=false)
            throw new java.io.IOException("Transient network error")
          }
          super.writeJsonFileAtomically(filePath, data, overwrite)
        }
      }

      class CustomEngine extends DefaultEngine(fileIO) {
        val jsonHandler = new CustomJsonHandler()
        override def getJsonHandler: JsonHandler = jsonHandler
      }

      // Commit fails when maxRetries = 0
      {
        val transientErrorEngine = new CustomEngine()
        intercept[MaxCommitRetryLimitReachedException] {
          getCreateTxn(
            transientErrorEngine,
            tablePath,
            schema = testSchema,
            maxRetries = 0).commit(transientErrorEngine, emptyIterable())
        }
      }

      // Commit succeeds when maxRetries > 1
      {
        val transientErrorEngine = new CustomEngine()
        getCreateTxn(
          transientErrorEngine,
          tablePath,
          schema = testSchema,
          maxRetries = 10).commit(transientErrorEngine, emptyIterable())
      }
    }
  }

  test("CreateTableTransactionBuilder uses the committer when provided") {
    withTempDirAndEngine { (tablePath, engine) =>
      class FakeCommitter extends Committer {
        override def commit(
            engine: Engine,
            finalizedActions: CloseableIterator[Row],
            commitMetadata: CommitMetadata): CommitResponse = {
          throw new RuntimeException("This is a fake committer")
        }
      }
      val txn = TableManager.buildCreateTableTransaction(tablePath, testSchema, testEngineInfo)
        .withCommitter(new FakeCommitter())
        .build(engine)

      // Check the txn returns the correct committer
      assert(txn.getCommitter.isInstanceOf[FakeCommitter])

      // Check that the txn invokes the provided committer upon commit
      val e = intercept[RuntimeException] {
        txn.commit(engine, emptyIterable())
      }
      assert(e.getMessage.contains("This is a fake committer"))
    }
  }

  test("CreateTableTransactionBuilder uses the default file system committer if none is provided") {
    withTempDirAndEngine { (tablePath, engine) =>
      val txn = TableManager.buildCreateTableTransaction(tablePath, testSchema, testEngineInfo)
        .build(engine)
      // Check the txn returns the correct committer
      assert(txn.getCommitter == DefaultFileSystemManagedTableOnlyCommitter.INSTANCE)
    }
  }

  private def sparkDescription(tablePath: String): Option[String] = {
    Option(DeltaLog.forTable(spark, new Path(tablePath)).update().metadata.description)
  }
}
