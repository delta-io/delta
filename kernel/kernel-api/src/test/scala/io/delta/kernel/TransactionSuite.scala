/*
 * Copyright (2024) The Delta Lake Project Authors.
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
package io.delta.kernel

import java.lang.{Long => JLong}
import java.util
import java.util.Optional

import scala.collection.JavaConverters._

import io.delta.kernel.PartitionKeyType
import io.delta.kernel.Transaction.{generateAppendActions, getWriteContext, transformLogicalData}
import io.delta.kernel.commit.{CommitMetadata, CommitResponse, Committer}
import io.delta.kernel.data._
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.KernelException
import io.delta.kernel.expressions.{Column, Literal, Predicate}
import io.delta.kernel.internal.{DataWriteContextImpl, SnapshotImpl, TableConfig, TransactionImpl}
import io.delta.kernel.internal.TableConfig.{COLUMN_MAPPING_MODE, ICEBERG_COMPAT_V2_ENABLED, ICEBERG_COMPAT_V3_ENABLED}
import io.delta.kernel.internal.actions.{Format, Metadata, Protocol, SingleAction}
import io.delta.kernel.internal.data.{GenericRow, TransactionStateRow}
import io.delta.kernel.internal.files.ParsedPublishedDeltaData
import io.delta.kernel.internal.fs.Path
import io.delta.kernel.internal.tablefeatures.TableFeatures
import io.delta.kernel.internal.types.DataTypeJsonSerDe
import io.delta.kernel.internal.util.ColumnMapping
import io.delta.kernel.internal.util.Utils.toCloseableIterator
import io.delta.kernel.internal.util.VectorUtils
import io.delta.kernel.internal.util.VectorUtils.stringStringMapValue
import io.delta.kernel.statistics.DataFileStatistics
import io.delta.kernel.test.{BaseMockJsonHandler, MockEngineUtils, MockFileSystemClientUtils, MockListFromFileSystemClient, VectorTestUtils}
import io.delta.kernel.types.{DoubleType, FieldMetadata, FloatType, IntegerType, LongType, StringType, StructField, StructType, TimestampType, VariantType}
import io.delta.kernel.types.StringType.STRING
import io.delta.kernel.utils.{CloseableIterable, CloseableIterator, DataFileStatus, FileStatus}

import org.scalatest.funsuite.AnyFunSuite

class TransactionSuite extends AnyFunSuite with VectorTestUtils with MockEngineUtils {

  import io.delta.kernel.TransactionSuite._

  def withIcebergCompatVersions(testNamePrefix: String)(
      body: (Boolean, Boolean) => Unit): Unit = {
    Seq((false, false), (true, false), (false, true)).foreach {
      case (v2, v3) =>
        test(s"$testNamePrefix, icebergCompatV2Enabled=$v2 icebergCompatV3Enabled=$v3") {
          body(v2, v3)
        }
    }
  }

  withIcebergCompatVersions("transformLogicalData: un-partitioned table") {
    case (icebergCompatV2Enabled, icebergCompatV3Enabled) =>
      val transformedDateIter = transformLogicalData(
        mockEngine(),
        testTxnState(
          testSchema,
          enableIcebergCompatV2 = icebergCompatV2Enabled,
          enableIcebergCompatV3 = icebergCompatV3Enabled),
        testData(includePartitionCols = false),
        Map.empty[String, Literal].asJava /* partition values */ )
      transformedDateIter.map(_.getData).forEachRemaining(batch => {
        assert(batch.getSchema === testSchema)
      })
  }

  withIcebergCompatVersions("transformLogicalData: partitioned table") {
    case (icebergCompatV2Enabled, icebergCompatV3Enabled) =>
      val transformedDateIter = transformLogicalData(
        mockEngine(),
        testTxnState(
          testSchemaWithPartitions,
          testPartitionColNames,
          enableIcebergCompatV2 = icebergCompatV2Enabled,
          enableIcebergCompatV3 = icebergCompatV3Enabled),
        testData(includePartitionCols = true),
        /* partition values */
        Map("state" -> Literal.ofString("CA"), "country" -> Literal.ofString("USA")).asJava)

      transformedDateIter.map(_.getData).forEachRemaining { batch =>
        if (icebergCompatV2Enabled || icebergCompatV3Enabled) {
          // when icebergCompatV2Enabled is true, the partition columns included in the output
          assert(batch.getSchema === testSchemaWithPartitions)
        } else {
          assert(batch.getSchema === testSchema)
        }
      }
  }

  test("transformLogicalData: partitioned table with MaterializePartitionColumns feature") {
    val transformedDateIter = transformLogicalData(
      mockEngine(),
      testTxnState(
        testSchemaWithPartitions,
        testPartitionColNames,
        enableMaterializePartitionColumns = true),
      testData(includePartitionCols = true),
      /* partition values */
      Map("state" -> Literal.ofString("CA"), "country" -> Literal.ofString("USA")).asJava)

    transformedDateIter.map(_.getData).forEachRemaining { batch =>
      // when MaterializePartitionColumns feature is enabled, partition columns are included
      assert(batch.getSchema === testSchemaWithPartitions)
    }
  }

  test("transformLogicalData: partitioned table without MaterializePartitionColumns feature") {
    val transformedDateIter = transformLogicalData(
      mockEngine(),
      testTxnState(
        testSchemaWithPartitions,
        testPartitionColNames,
        enableMaterializePartitionColumns = false),
      testData(includePartitionCols = true),
      /* partition values */
      Map("state" -> Literal.ofString("CA"), "country" -> Literal.ofString("USA")).asJava)

    transformedDateIter.map(_.getData).forEachRemaining { batch =>
      // when MaterializePartitionColumns feature is disabled, partition columns are filtered out
      assert(batch.getSchema === testSchema)
    }
  }

  test("getWriteContext: non-column-mapped partitioned table uses logical partition names") {
    val ctx = getWriteContext(
      mockEngine(),
      testTxnState(testSchemaWithPartitions, testPartitionColNames),
      Map("state" -> Literal.ofString("CA"), "country" -> Literal.ofString("USA")).asJava)
    // Directory keeps logical names when not using column mapping.
    assert(ctx.getTargetDirectory.endsWith("/state=CA/country=USA"))
    val partitionKeys =
      ctx.asInstanceOf[DataWriteContextImpl].getPartitionValues.keySet().asScala
    assert(partitionKeys === Set("state", "country"))
  }

  Seq("name", "id").foreach { cmMode =>
    test(s"getWriteContext: partitioned column-mapped table uses physical names: cmMode=$cmMode") {
      // Connector-passed logical partition-value keys must come back keyed by the physical names.
      val ctx = getWriteContext(
        mockEngine(),
        testTxnState(columnMappedPartitionSchema, testPartitionColNames, cmMode = cmMode),
        Map("state" -> Literal.ofString("CA"), "country" -> Literal.ofString("USA")).asJava)

      // Directory uses physical names.
      assert(ctx.getTargetDirectory.endsWith("/col-state=CA/col-country=USA"))

      // AddFile partition-value keys use physical names.
      val partitionKeys =
        ctx.asInstanceOf[DataWriteContextImpl].getPartitionValues.keySet().asScala
      assert(partitionKeys === Set("col-state", "col-country"))

      assert(ctx.getStatisticsColumns.asScala.toSet === Set(
        new Column("col-name"),
        new Column("col-id"),
        new Column("col-city")))
    }
  }

  Seq("name", "id").foreach { cmMode =>
    test(s"getWriteContext: PHYSICAL keys used as-is on column-mapped table: cmMode=$cmMode") {
      // Physical keys are used as-is: same physical target dir and keys as the LOGICAL path.
      val ctx = getWriteContext(
        mockEngine(),
        testTxnState(columnMappedPartitionSchema, testPartitionColNames, cmMode = cmMode),
        Map(
          "col-state" -> Literal.ofString("CA"),
          "col-country" -> Literal.ofString("USA")).asJava,
        PartitionKeyType.PHYSICAL)

      assert(ctx.getTargetDirectory.endsWith("/col-state=CA/col-country=USA"))
      val partitionKeys =
        ctx.asInstanceOf[DataWriteContextImpl].getPartitionValues.keySet().asScala
      assert(partitionKeys === Set("col-state", "col-country"))
    }
  }

  test("getWriteContext: PHYSICAL rejects a value whose type mismatches the column") {
    val e = intercept[IllegalArgumentException] {
      getWriteContext(
        mockEngine(),
        testTxnState(columnMappedPartitionSchema, testPartitionColNames, cmMode = "name"),
        Map(
          "col-state" -> Literal.ofInt(5), // state is StringType
          "col-country" -> Literal.ofString("USA")).asJava,
        PartitionKeyType.PHYSICAL)
    }
    assert(
      e.getMessage ===
        "Partition column col-state is of type string but the value provided is of type integer")
  }

  test("getWriteContext: PHYSICAL rejects an unknown physical partition column") {
    val e = intercept[IllegalArgumentException] {
      getWriteContext(
        mockEngine(),
        testTxnState(columnMappedPartitionSchema, testPartitionColNames, cmMode = "name"),
        Map(
          "col-bogus" -> Literal.ofString("CA"),
          "col-country" -> Literal.ofString("USA")).asJava,
        PartitionKeyType.PHYSICAL)
    }
    assert(
      e.getMessage ===
        "Partition values provided are not matching the partition columns. " +
        "Partition columns: [col-state, col-country], " +
        "Partition values: {col-bogus=CA, col-country=USA}")
  }

  test("getWriteContext: PHYSICAL rejects a missing partition column") {
    val e = intercept[IllegalArgumentException] {
      getWriteContext(
        mockEngine(),
        testTxnState(columnMappedPartitionSchema, testPartitionColNames, cmMode = "name"),
        Map("col-state" -> Literal.ofString("CA")).asJava, // missing col-country
        PartitionKeyType.PHYSICAL)
    }
    assert(
      e.getMessage ===
        "Partition values provided are not matching the partition columns. " +
        "Partition columns: [col-state, col-country], " +
        "Partition values: {col-state=CA}")
  }

  withIcebergCompatVersions("generateAppendActions: iceberg comaptibily checks") {
    case (icebergCompatV2Enabled, icebergCompatV3Enabled) =>
      val txnState = testTxnState(
        testSchema,
        enableIcebergCompatV2 = icebergCompatV2Enabled,
        enableIcebergCompatV3 = icebergCompatV3Enabled)
      val engine = mockEngine()

      Seq(
        // missing stats
        (
          testDataFileStatuses(
            "file1" -> testStats(Some(10)), // valid stats
            "file2" -> None // missing stats
          ),
          "compatibility requires 'numRecords' statistic." // expected error message
        )).foreach { case (actionRows, expectedErrorMsg) =>
        if (icebergCompatV2Enabled || icebergCompatV3Enabled) {
          val ex = intercept[KernelException] {
            generateAppendActions(engine, txnState, actionRows, testDataWriteContext())
              .forEachRemaining(_ => ()) // consume the iterator
          }
          assert(ex.getMessage.contains(expectedErrorMsg))
        } else {
          // when icebergCompatV2Enabled is disabled, no exception should be thrown
          generateAppendActions(engine, txnState, actionRows, testDataWriteContext())
            .forEachRemaining(_ => ()) // consume the iterator
        }
      }

      // valid stats
      val dataFileStatuses = testDataFileStatuses(
        "file1" -> testStats(Some(10)),
        "file2" -> testStats(Some(20)))
      var actStats: Seq[String] = Seq.empty
      generateAppendActions(engine, txnState, dataFileStatuses, testDataWriteContext())
        .forEachRemaining { addActionRow =>
          val addOrdinal = addActionRow.getSchema.indexOf("add")
          val add = addActionRow.getStruct(addOrdinal)
          val statsOrdinal = add.getSchema.indexOf("stats")
          actStats = actStats :+ add.getString(statsOrdinal)
        }

      assert(actStats === Seq(
        "{\"numRecords\":10,\"minValues\":{},\"maxValues\":{},\"nullCount\":{}}",
        "{\"numRecords\":20,\"minValues\":{},\"maxValues\":{},\"nullCount\":{}}"))
  }

  Seq(0, -1).foreach { numIndexedCols =>
    test(s"stats: validate DATA_SKIPPING_NUM_INDEXED_COLS limit" +
      s" is respected when set to: $numIndexedCols") {
      // Create schema with simple and nested columns
      val schema = new StructType()
        .add("id", IntegerType.INTEGER)
        .add("name", StringType.STRING)
        .add(
          "metrics",
          new StructType()
            .add("temperature", DoubleType.DOUBLE)
            .add("humidity", FloatType.FLOAT))
        .add("timestamp", TimestampType.TIMESTAMP)

      // Create transaction state with specified numIndexedCols
      val configMap = Map(TableConfig
        .DATA_SKIPPING_NUM_INDEXED_COLS.getKey -> numIndexedCols.toString)
      val metadata = new Metadata(
        "id",
        Optional.empty(),
        Optional.empty(),
        new Format(),
        DataTypeJsonSerDe.serializeDataType(schema),
        schema,
        VectorUtils.buildArrayValue(Seq.empty.asJava, StringType.STRING),
        Optional.empty(),
        stringStringMapValue(configMap.asJava))
      val protocol = new Protocol(1, 1) // simple protocol for this test
      val txnState = TransactionStateRow.of(
        metadata,
        protocol,
        "table path",
        200 /* maxRetries */ )

      // Get statistics columns and define expected result
      val statsColumns = TransactionImpl.getStatisticsColumns(txnState)
      if (numIndexedCols == -1) {
        // For -1, all leaf columns should be included
        val expectedColumns = Set(
          new Column("id"),
          new Column("name"),
          new Column(Array("metrics", "temperature")),
          new Column(Array("metrics", "humidity")),
          new Column("timestamp"))

        assert(
          statsColumns.size == 5,
          s"With numIndexedCols=$numIndexedCols, expected 5 columns but got ${statsColumns.size}")

        // Verify the expected columns are present
        val statsColumnsSet = statsColumns.asScala.toSet
        assert(statsColumnsSet == expectedColumns, s"Expected columns do not match actual columns")
      } else if (numIndexedCols == 0) {
        // For 0, no columns should be included
        assert(
          statsColumns.isEmpty,
          s"With numIndexedCols=$numIndexedCols," +
            s" expected no columns but got ${statsColumns.size} columns")
      }
    }
  }

  Seq("name", "id").foreach { cmMode =>
    Seq(false, true).foreach { partitioned =>
      test(s"transformLogicalData: column-mapped table: " +
        s"cmMode=$cmMode, partitioned=$partitioned") {
        val logicalSchema = if (partitioned) {
          columnMappedPartitionSchema
        } else {
          columnMappedSchema
        }
        val partitionColumns = if (partitioned) testPartitionColNames else Seq.empty
        val partitionValues = if (partitioned) {
          Map("state" -> Literal.ofString("CA"), "country" -> Literal.ofString("USA"))
        } else {
          Map.empty[String, Literal]
        }
        val txnState = testTxnState(logicalSchema, partitionColumns, cmMode = cmMode)
        val logicalData = testData(includePartitionCols = partitioned).map { batch =>
          new FilteredColumnarBatch(
            batch.getData.withNewSchema(logicalSchema),
            batch.getSelectionVector)
        }

        transformLogicalData(
          mockEngine(),
          txnState,
          logicalData,
          partitionValues.asJava)
          .map(_.getData)
          .forEachRemaining { batch =>
            assert(batch.getSchema === expectedColumnMappedDataSchema(cmMode))
          }
      }
    }
  }

  test("transformLogicalData: Writing to tables with variant is blocked") {
    val txnState = testTxnState(new StructType().add("variant", VariantType.VARIANT))
    val engine = mockEngine()

    val ex = intercept[UnsupportedOperationException] {
      transformLogicalData(
        engine,
        txnState,
        testData(includePartitionCols = false),
        Map.empty[String, Literal].asJava /* partition values */ )
        .forEachRemaining(_ => ()) // consume the iterator
    }
    assert(ex.getMessage.contains(
      "Transforming logical data with variant data is currently unsupported"))
  }

  test("transformLogicalData: Writing to tables with nested variant is blocked") {
    val txnState = testTxnState(new StructType().add(
      "nested",
      new StructType().add("nested_variant", VariantType.VARIANT)))
    val engine = mockEngine()

    val ex = intercept[UnsupportedOperationException] {
      transformLogicalData(
        engine,
        txnState,
        testData(includePartitionCols = false),
        Map.empty[String, Literal].asJava /* partition values */ )
        .forEachRemaining(_ => ()) // consume the iterator
    }
    assert(ex.getMessage.contains(
      "Transforming logical data with variant data is currently unsupported"))
  }

  test("commit: a commit without AddFiles does not parse the table schema") {
    val schemaString = """{"type":"struct","fields":[""" +
      """{"name":"y","type":"future_test_type","nullable":true,"metadata":{}}]}"""
    val metadataValues = new java.util.HashMap[Integer, Object]()
    metadataValues.put(0, "id")
    metadataValues.put(1, "name")
    metadataValues.put(2, "description")
    metadataValues.put(3, new Format("parquet", java.util.Collections.emptyMap()).toRow)
    metadataValues.put(4, schemaString)
    metadataValues.put(5, VectorUtils.buildArrayValue(java.util.Collections.emptyList(), STRING))
    metadataValues.put(6, null) // createdTime
    metadataValues.put(7, stringStringMapValue(java.util.Collections.emptyMap()))
    val metadata = Metadata.fromRow(new GenericRow(Metadata.FULL_SCHEMA, metadataValues))

    val tablePath = MockFileSystemClientUtils.dataPath.toString
    var numCommittedActions = 0
    var numCommittedAddFiles = 0
    val committer = new Committer {
      override def commit(
          engine: Engine,
          finalizedActions: CloseableIterator[Row],
          commitMetadata: CommitMetadata): CommitResponse = {
        finalizedActions.forEachRemaining { action =>
          numCommittedActions += 1
          if (!action.isNullAt(SingleAction.FULL_SCHEMA.indexOf("add"))) {
            numCommittedAddFiles += 1
          }
        }
        new CommitResponse(ParsedPublishedDeltaData.forFileStatus(
          MockFileSystemClientUtils.deltaFileStatus(2)))
      }
    }
    // The engine lists the delta files of versions 0 and 1, which contain no actions. Its other
    // components throw when used.
    val deltaFiles = MockFileSystemClientUtils.deltaFileStatuses(Seq(0L, 1L))
    val engine = mockEngine(
      fileSystemClient = new MockListFromFileSystemClient(_ => deltaFiles),
      jsonHandler = new BaseMockJsonHandler {
        override def readJsonFiles(
            fileIter: CloseableIterator[FileStatus],
            physicalSchema: StructType,
            predicate: Optional[Predicate]): CloseableIterator[ColumnarBatch] =
          toCloseableIterator(Seq.empty[ColumnarBatch].iterator.asJava)
      })
    val snapshot = TableManager.loadSnapshot(tablePath)
      .atVersion(1)
      .withCommitter(committer)
      .withProtocolAndMetadata(new Protocol(1, 1), metadata)
      .build(engine)
    // Built directly: the transaction builders check metadata-enabled table features, which
    // parses the schema.
    val txn = new TransactionImpl(
      false, /* isCreateOrReplace */
      new Path(tablePath),
      Optional.of(snapshot.asInstanceOf[SnapshotImpl]),
      "test-engine",
      Operation.WRITE,
      false, /* isBlindAppend */
      Optional.empty(), /* newProtocol */
      Optional.empty(), /* newMetadata */
      committer,
      Optional.empty(), /* setTxnOpt */
      Optional.empty(), /* newClusteringColumnsOpt */
      Optional.empty(), /* maxRetriesOpt */
      0, /* logCompactionInterval */
      () => 0L)

    txn.commit(engine, CloseableIterable.emptyIterable())

    assert(numCommittedActions > 0) // the CommitInfo action
    assert(numCommittedAddFiles === 0)
    val e = intercept[IllegalArgumentException] {
      metadata.getSchema
    }
    assert(e.getMessage.contains("future_test_type is not a supported delta data type"))
  }
}

object TransactionSuite extends VectorTestUtils with MockEngineUtils {
  def testData(includePartitionCols: Boolean): CloseableIterator[FilteredColumnarBatch] = {
    toCloseableIterator(
      Seq.range(0, 5).map(_ => testBatch(includePartitionCols)).asJava.iterator()).map(batch =>
      new FilteredColumnarBatch(batch, Optional.empty()))
  }

  def testBatch(includePartitionCols: Boolean): ColumnarBatch = {
    val testColumnVectors = Seq(
      stringVector(Seq("Alice", "Bob", "Charlie", "David", "Eve")), // name
      longVector(Seq(20L, 30L, 40L, 50L, 60L)), // id
      stringVector(Seq("Campbell", "Roanoke", "Dallas", "Monte Sereno", "Minneapolis")) // city
    ) ++ {
      if (includePartitionCols) {
        Seq(
          stringVector(Seq("CA", "TX", "NC", "CA", "MN")), // state
          stringVector(Seq("USA", "USA", "USA", "USA", "USA")) // country
        )
      } else Seq.empty
    }

    columnarBatch(
      schema = if (includePartitionCols) testSchemaWithPartitions else testSchema,
      testColumnVectors)
  }

  val testSchema: StructType = new StructType()
    .add("name", StringType.STRING)
    .add("id", LongType.LONG)
    .add("city", StringType.STRING)

  val testSchemaWithPartitions: StructType = new StructType(testSchema.fields())
    .add("state", StringType.STRING) // partition column
    .add("country", StringType.STRING) // partition column

  val testPartitionColNames = Seq("state", "country")

  /** Column-mapping metadata for a logical field. */
  private def columnMappingMetadata(physicalName: String, columnId: Long): FieldMetadata =
    FieldMetadata.builder()
      .putString(ColumnMapping.COLUMN_MAPPING_PHYSICAL_NAME_KEY, physicalName)
      .putLong(ColumnMapping.COLUMN_MAPPING_ID_KEY, columnId)
      .build()

  /**
   * A partitioned schema where every column carries column-mapping metadata.
   */
  val columnMappedPartitionSchema: StructType = new StructType()
    .add("name", StringType.STRING, true, columnMappingMetadata("col-name", 1))
    .add("id", LongType.LONG, true, columnMappingMetadata("col-id", 2))
    .add("city", StringType.STRING, true, columnMappingMetadata("col-city", 3))
    .add("state", StringType.STRING, true, columnMappingMetadata("col-state", 4))
    .add("country", StringType.STRING, true, columnMappingMetadata("col-country", 5))

  val columnMappedSchema: StructType =
    new StructType(columnMappedPartitionSchema.fields().subList(0, 3))

  def expectedColumnMappedDataSchema(cmMode: String): StructType = {
    val txnState = testTxnState(columnMappedSchema, cmMode = cmMode)
    TransactionStateRow.getPhysicalSchema(txnState)
  }

  def columnarBatch(schema: StructType, vectors: Seq[ColumnVector]): ColumnarBatch = {
    new ColumnarBatch {
      override def getSchema: StructType = schema

      override def getColumnVector(ordinal: Int): ColumnVector = vectors(ordinal)

      override def withDeletedColumnAt(ordinal: Int): ColumnarBatch = {
        // Update the schema
        val newStructFields = new util.ArrayList(schema.fields)
        newStructFields.remove(ordinal)
        val newSchema: StructType = new StructType(newStructFields)

        // Update the vectors
        val newColumnVectors = vectors.toBuffer
        newColumnVectors.remove(ordinal)
        columnarBatch(newSchema, newColumnVectors.toSeq)
      }

      override def withNewSchema(newSchema: StructType): ColumnarBatch = {
        require(schema.equivalent(newSchema))
        columnarBatch(newSchema, vectors)
      }

      override def withNewColumn(
          ordinal: Int,
          columnSchema: StructField,
          columnVector: ColumnVector): ColumnarBatch = {
        // Update the schema
        val newStructFields = new util.ArrayList(schema.fields)
        newStructFields.add(ordinal, columnSchema)
        val newSchema: StructType = new StructType(newStructFields)

        // Update the vectors
        val newColumnVectors = vectors.toBuffer
        newColumnVectors.insert(ordinal, columnVector)
        columnarBatch(newSchema, newColumnVectors.toSeq)
      }

      override def getSize: Int = vectors.head.getSize
    }
  }

  def testTxnState(
      schema: StructType,
      partitionCols: Seq[String] = Seq.empty,
      cmMode: String = "none",
      enableIcebergCompatV2: Boolean = false,
      enableIcebergCompatV3: Boolean = false,
      enableMaterializePartitionColumns: Boolean = false): Row = {
    val configurationMap = Map(
      ICEBERG_COMPAT_V2_ENABLED.getKey -> enableIcebergCompatV2.toString,
      ICEBERG_COMPAT_V3_ENABLED.getKey -> enableIcebergCompatV3.toString,
      COLUMN_MAPPING_MODE.getKey -> cmMode)
    val metadata = new Metadata(
      "id",
      Optional.empty(), /* name */
      Optional.empty(), /* description */
      new Format(),
      DataTypeJsonSerDe.serializeDataType(schema),
      schema,
      VectorUtils.buildArrayValue(partitionCols.asJava, StringType.STRING), // partitionColumns
      Optional.empty(), // createdTime
      stringStringMapValue(configurationMap.asJava) // configurationMap
    )

    // Create protocol with appropriate features
    val writerFeatures: java.util.Set[String] = if (enableMaterializePartitionColumns) {
      Set(TableFeatures.MATERIALIZE_PARTITION_COLUMNS_W_FEATURE.featureName()).asJava
    } else {
      java.util.Collections.emptySet[String]()
    }
    val protocol = new Protocol(
      3, // minReaderVersion
      7, // minWriterVersion to support table features
      java.util.Collections.emptySet[String](), // readerFeatures
      writerFeatures)

    TransactionStateRow.of(metadata, protocol, "table path", 200 /* maxRetries */ )
  }

  def testStats(numRowsOpt: Option[Long]): Option[DataFileStatistics] = {
    numRowsOpt.map(numRows => {
      new DataFileStatistics(
        numRows,
        Map.empty[Column, Literal].asJava, // minValues - empty value as this is just for tests.
        Map.empty[Column, Literal].asJava, // maxValues - empty value as this is just for tests.
        Map.empty[Column, JLong].asJava, // nullCount - empty value as this is just for tests.
        Optional.empty() // tightBounds is unspecified
      )
    })
  }

  def testDataFileStatuses(fileNameStatsPairs: (String, Option[DataFileStatistics])*)
      : CloseableIterator[DataFileStatus] = {

    toCloseableIterator(
      fileNameStatsPairs.map { case (fileName, statsOpt) =>
        new DataFileStatus(
          fileName,
          23L, // size - arbitrary value as this is just for tests.
          23L, // modificationTime - arbitrary value as this is just for tests.
          Optional.ofNullable(statsOpt.orNull))
      }.asJava.iterator())
  }

  /** Test [[DataWriteContext]]. As of now we don't need any custom values in this suite. */
  def testDataWriteContext(): DataWriteContext = {
    new DataWriteContextImpl("targetDir", Map.empty[String, Literal].asJava, Seq.empty.asJava)
  }
}
