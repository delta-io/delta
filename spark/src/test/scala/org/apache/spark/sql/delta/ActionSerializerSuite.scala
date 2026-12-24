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

import java.util.UUID

import org.apache.spark.sql.delta.DeltaOperations.ManualUpdate
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.actions.TableFeatureProtocolUtils.{TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION}
import org.apache.spark.sql.delta.amt.AMTPassthrough
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}
import com.fasterxml.jackson.databind.annotation.JsonSerialize
import org.apache.hadoop.fs.Path

import org.apache.spark.sql.{QueryTest, SaveMode}
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{ArrayType, StructType}
import org.apache.spark.util.Utils

// scalastyle:off: removeFile
class ActionSerializerSuite extends QueryTest with SharedSparkSession with DeltaSQLCommandTest {

  roundTripCompare("Add",
    AddFile("test", Map.empty, 1, 1, dataChange = true))
  roundTripCompare("Add with partitions",
    AddFile("test", Map("a" -> "1"), 1, 1, dataChange = true))
  roundTripCompare("Add with stats",
    AddFile("test", Map.empty, 1, 1, dataChange = true, stats = "stats"))
  roundTripCompare("Add with tags",
    AddFile("test", Map.empty, 1, 1, dataChange = true, tags = Map("a" -> "1")))
  roundTripCompare("Add with empty tags",
    AddFile("test", Map.empty, 1, 1, dataChange = true, tags = Map.empty))

  roundTripCompare("Remove",
    RemoveFile("test", Some(2)))

  test("AddFile tags") {
    val action1 =
      AddFile(
        path = "a",
        partitionValues = Map.empty,
        size = 1,
        modificationTime = 2,
        dataChange = false,
        stats = null,
        tags = Map("key1" -> "val1", "key2" -> "val2"))
    val json1 =
      """{
        |  "add": {
        |    "path": "a",
        |    "partitionValues": {},
        |    "size": 1,
        |    "modificationTime": 2,
        |    "dataChange": false,
        |    "tags": {
        |      "key1": "val1",
        |      "key2": "val2"
        |    }
        |  }
        |}""".stripMargin
    assert(action1 === Action.fromJson(json1))
    assert(action1.json === json1.replaceAll("\\s", ""))

    val json2 =
      """{
        |  "add": {
        |    "path": "a",
        |    "partitionValues": {},
        |    "size": 1,
        |    "modificationTime": 2,
        |    "dataChange": false,
        |    "tags": {}
        |  }
        |}""".stripMargin
    val action2 =
      AddFile(
        path = "a",
        partitionValues = Map.empty,
        size = 1,
        modificationTime = 2,
        dataChange = false,
        stats = null,
        tags = Map.empty)
    assert(action2 === Action.fromJson(json2))
    assert(action2.json === json2.replaceAll("\\s", ""))
  }

  test("AddFile - backReference json serialization/deserialization") {
    val withBackRef = AddFile(
      path = "a",
      partitionValues = Map.empty,
      size = 1,
      modificationTime = 2,
      dataChange = false,
      backReference = Some(BackReference(manifest = "metadata/leaf-1.parquet", pos = 7)))
    assert(withBackRef.json.contains("\"backReference\":{\"manifest\":" +
      "\"metadata/leaf-1.parquet\",\"pos\":7}"))
    assert(Action.fromJson(withBackRef.json) === withBackRef)

    // Absent (default None) -> omitted from the serialized action.
    val withoutBackRef = AddFile("a", Map.empty, 1, 2, dataChange = false)
    assert(!withoutBackRef.json.contains("backReference"))
    assert(Action.fromJson(withoutBackRef.json).asInstanceOf[AddFile].backReference.isEmpty)
  }

  test("RemoveFile - backReference json serialization/deserialization") {
    val withBackRef = RemoveFile(
      path = "a",
      deletionTimestamp = Some(1L),
      backReference = Some(BackReference(manifest = "metadata/leaf-2.parquet", pos = 3)))
    assert(withBackRef.json.contains("\"backReference\":{\"manifest\":" +
      "\"metadata/leaf-2.parquet\",\"pos\":3}"))
    assert(Action.fromJson(withBackRef.json) === withBackRef)

    val withoutBackRef = RemoveFile("a", Some(1L))
    assert(!withoutBackRef.json.contains("backReference"))
    assert(Action.fromJson(withoutBackRef.json).asInstanceOf[RemoveFile].backReference.isEmpty)
  }

  test("AddFile back reference propagates to removeWithTimestamp and copy") {
    val backRef = Some(BackReference(manifest = "metadata/leaf-3.parquet", pos = 11))
    val add = AddFile("a", Map.empty, 1, 2, dataChange = true, backReference = backRef)
    // removeWithTimestamp -> tombstone inherits the back reference.
    assert(add.removeWithTimestamp().backReference == backRef)
    // copy (the mechanism the superseding AddFile of removeRows relies on) preserves it.
    assert(add.copy(dataChange = false).backReference == backRef)
  }

  test("AddFile - amtPassthrough json serialization/deserialization") {
    val withPassthrough = AddFile(
      path = "a",
      partitionValues = Map.empty,
      size = 1,
      modificationTime = 2,
      dataChange = false,
      amtPassthrough = Some(AMTPassthrough(spec_id = Some(7))))
    assert(withPassthrough.json.contains("\"amtPassthrough\":{\"spec_id\":7}"))
    assert(Action.fromJson(withPassthrough.json) === withPassthrough)

    // Absent (default None) -> omitted from the serialized action.
    val withoutPassthrough = AddFile("a", Map.empty, 1, 2, dataChange = false)
    assert(!withoutPassthrough.json.contains("amtPassthrough"))
    assert(Action.fromJson(withoutPassthrough.json).asInstanceOf[AddFile].amtPassthrough.isEmpty)

    // A present-but-empty passthrough keeps the struct, with its own field omitted.
    val emptyPassthrough = AddFile(
      "a", Map.empty, 1, 2, dataChange = false, amtPassthrough = Some(AMTPassthrough()))
    assert(emptyPassthrough.json.contains("\"amtPassthrough\":{}"))
    assert(Action.fromJson(emptyPassthrough.json) === emptyPassthrough)
  }

  test("AddFile snapshot IDs serialize and transition to RemoveFile") {
    val passthrough = Some(AMTPassthrough(spec_id = Some(7)))
    val add = AddFile(
      "a",
      Map.empty,
      1,
      2,
      dataChange = true,
      amtPassthrough = passthrough,
      snapshotId = Some(11L),
      modifiedSnapshotId = Some(12L))
    assert(add.json.contains("\"snapshotId\":11"))
    assert(add.json.contains("\"modifiedSnapshotId\":12"))
    assert(Action.fromJson(add.json) === add)

    // copy (the mechanism the superseding AddFile of removeRows relies on) preserves it.
    val copied = add.copy(dataChange = false)
    assert(copied.snapshotId.contains(11L))
    assert(copied.modifiedSnapshotId.contains(12L))
    val remove = add.removeWithTimestamp()
    assert(!remove.json.contains("amtPassthrough"))
    assert(remove.snapshotId.isEmpty)
    assert(remove.modifiedSnapshotId.contains(12L))
    assert(Action.fromJson(remove.json) === remove)
  }

  // This is the same test as "removefile" in OSS, but due to a Jackson library upgrade the behavior
  // has diverged between Spark 3.1 and Spark 3.2.
  // We don't believe this is a practical issue because all extant versions of Delta explicitly
  // write the dataChange field.
  test("remove file deserialization") {
    val removeJson = RemoveFile("a", Some(2L)).json
    assert(removeJson.contains(""""deletionTimestamp":2"""))
    assert(!removeJson.contains("""delTimestamp"""))
    val json1 = """{"remove":{"path":"a","deletionTimestamp":2,"dataChange":true}}"""
    val json2 = """{"remove":{"path":"a","dataChange":false}}"""
    val json4 = """{"remove":{"path":"a","deletionTimestamp":5}}"""
    assert(Action.fromJson(json1) === RemoveFile("a", Some(2L), dataChange = true))
    assert(Action.fromJson(json2) === RemoveFile("a", None, dataChange = false))
    assert(Action.fromJson(json4) === RemoveFile("a", Some(5L), dataChange = true))
  }

  roundTripCompare("SetTransaction",
    SetTransaction("a", 1, Some(1234L)))

  roundTripCompare("SetTransaction without lastUpdated",
    SetTransaction("a", 1, None))

  roundTripCompare("MetaData",
    Metadata(
      "id",
      "table",
      "testing",
      Format("parquet", Map.empty),
      new StructType().json,
      Seq("a")))

  test("extra fields") {
    // TODO reading from checkpoint
    Action.fromJson("""{"txn": {"test": 1}}""")
  }

  test("deserialization of CommitInfo without tags") {
    val expectedCommitInfo = CommitInfo(
      time = 123L,
      operation = "CONVERT",
      inCommitTimestamp = Some(123L),
      operationParameters = Map.empty,
      commandContext = Map.empty,
      readVersion = Some(23),
      isolationLevel = Some("SnapshotIsolation"),
      isBlindAppend = Some(true),
      dataChange = None,
      operationMetrics = Some(Map("m1" -> "v1", "m2" -> "v2")),
      userMetadata = Some("123"),
      tags = None,
      txnId = None,
      lastManifestCommit = Some(LastManifestCommit(version = 43, contentRootVersion = 41))
    ).copy(engineInfo = None)

    // json of commit info actions without tag or engineInfo field
    val json1 =
      """{"commitInfo":{"inCommitTimestamp":123,"timestamp":123,"operation":"CONVERT",""" +
        """"operationParameters":{},"readVersion":23,""" +
        """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
        """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123",""" +
        """"lastManifestCommit":{"version":43,"contentRootVersion":41}}}""".stripMargin
    assert(Action.fromJson(json1) === expectedCommitInfo)
  }

  test("deserialization of CommitInfo without commitTime") {
    val expectedCommitInfo = CommitInfo(
      time = 123L,
      operation = "CONVERT",
      operationParameters = Map.empty,
      commandContext = Map.empty,
      readVersion = Some(23),
      isolationLevel = Some("SnapshotIsolation"),
      isBlindAppend = Some(true),
      dataChange = None,
      operationMetrics = Some(Map("m1" -> "v1", "m2" -> "v2")),
      userMetadata = Some("123"),
      tags = None,
      txnId = None,
      lastManifestCommit = Some(LastManifestCommit(version = 43, contentRootVersion = 41))
    ).copy(engineInfo = None)

    // json of commit info actions without tag or engineInfo field
    val json1 =
      """{"commitInfo":{"timestamp":123,"operation":"CONVERT",""" +
        """"operationParameters":{},"readVersion":23,""" +
        """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
        """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123",""" +
        """"lastManifestCommit":{"version":43,"contentRootVersion":41}}}""".stripMargin
    assert(Action.fromJson(json1) === expectedCommitInfo)
  }

  test("deserialization of CommitInfo with a very small ICT") {
    val json1 =
      """{"commitInfo":{"inCommitTimestamp":123,"timestamp":123,"operation":"CONVERT",""" +
        """"operationParameters":{},"readVersion":23,""" +
        """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
        """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123"}}""".stripMargin
    assert(Action.fromJson(json1).asInstanceOf[CommitInfo].inCommitTimestamp.get == 123L)
  }

  test("deserialization of CommitInfo with a very large ICT") {
    val json1 =
      """{"commitInfo":{"inCommitTimestamp":123333333,"timestamp":123,"operation":"CONVERT",""" +
        """"operationParameters":{},"readVersion":23,""" +
        """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
        """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123"}}""".stripMargin
    assert(Action.fromJson(json1).asInstanceOf[CommitInfo].inCommitTimestamp.get == 123333333L)
  }

  test("deserialization of CommitInfo with missing ICT") {
    val json1 =
      """{"commitInfo":{"timestamp":123,"operation":"CONVERT",""" +
        """"operationParameters":{},"readVersion":23,""" +
        """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
        """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123"}}""".stripMargin
    val ictOpt: Option[Long] = Action.fromJson(json1).asInstanceOf[CommitInfo].inCommitTimestamp
    assert(ictOpt.isEmpty)
  }

  test("deserialization of CommitInfo with non-string operation metrics") {
    // Other writers, such as delta-rs, store numbers, booleans and nested objects in
    // operationMetrics. The protocol allows any valid JSON in commitInfo.
    val json =
      """{"commitInfo":{"timestamp":123,"operation":"OPTIMIZE",""" +
        """"operationParameters":{"targetSize":"1000"},""" +
        """"operationMetrics":{"filesAdded":{"avg":2.5,"max":3,"min":2,"totalFiles":2},""" +
        """"numFilesAdded":2,"preserveInsertionOrder":true,"numBatches":"7",""" +
        """"skipped":null}}}"""
    val metrics = Action.fromJson(json).asInstanceOf[CommitInfo].operationMetrics.get
    assert(metrics === Map(
      "filesAdded" -> """{"avg":2.5,"max":3,"min":2,"totalFiles":2}""",
      "numFilesAdded" -> "2",
      "preserveInsertionOrder" -> "true",
      "numBatches" -> "7",
      "skipped" -> null))
  }

  test("round trip of operation parameters: primitive types in operation parameters") {
    val rawOperationParameters: Map[String, Any] = Map(
      "catalogTable" -> "t1",
      "numFiles" -> 23L,
      "partitionedBy" -> JsonUtils.toJson(Seq("a", false)),
      "sourceFormat" -> "parquet",
      "collectStats" -> false,
      "k1" -> null,
      "" -> null)
    val operationParameters = rawOperationParameters.mapValues(JsonUtils.toJson(_)).toMap

    val expectedOperationParameters = Map(
      "catalogTable" -> "\"t1\"",
      "numFiles" -> "23",
      "partitionedBy" -> "\"[\\\"a\\\",false]\"",
      "sourceFormat" -> "\"parquet\"",
      "collectStats" -> "false",
      "k1" -> "null",
      "" -> "null")

    assert(operationParameters === expectedOperationParameters)

    val expectedLegacyOperationParameters = Map(
      "catalogTable" -> "t1",
      "numFiles" -> "23",
      "partitionedBy" -> "[\"a\",false]",
      "sourceFormat" -> "parquet",
      "collectStats" -> "false",
      "k1" -> null,
      "" -> null)

    val commitInfo = CommitInfo.empty().withTimestamp(1)
      .copy(operationParameters = operationParameters)

    // Try a couple rounds of round trips.
    val roundTrippedCommitInfo1 = JsonUtils.fromJson[CommitInfo](JsonUtils.toJson(commitInfo))
    assert(roundTrippedCommitInfo1.operationParameters === expectedOperationParameters)
    assert(CommitInfo.getLegacyPostDeserializationOperationParameters(
      roundTrippedCommitInfo1.operationParameters) === expectedLegacyOperationParameters)

    val roundTrippedCommitInfo2 =
      JsonUtils.fromJson[CommitInfo](JsonUtils.toJson(roundTrippedCommitInfo1))
    assert(roundTrippedCommitInfo2.operationParameters === expectedOperationParameters)
    assert(CommitInfo.getLegacyPostDeserializationOperationParameters(
      roundTrippedCommitInfo2.operationParameters) === expectedLegacyOperationParameters)
  }

  test("round trip of operation parameters: non-primitive types in operation parameters") {
    val rawOperationParameters: Map[String, Any] = Map(
      "k1" -> Seq(1, 2),
      "k2" -> Map("a" -> "x", "b" -> 1, "c" -> TestObject("f1", -1, None), "d" -> Seq(3, "e")),
      "k3" -> Seq.empty,
      "k4" -> TestObject("field1", 99, Some(Seq("v1", "v2"))))
    val operationParameters = rawOperationParameters.mapValues(JsonUtils.toJson(_)).toMap

    val expectedOperationParameters = Map(
      "k1" -> "[1,2]",
      "k2" -> "{\"a\":\"x\",\"b\":1,\"c\":{\"field1\":\"f1\",\"field2\":-1},\"d\":[3,\"e\"]}",
      "k3" -> "[]",
      "k4" -> "{\"field1\":\"field1\",\"field2\":99,\"field3\":[\"v1\",\"v2\"]}")

    assert(operationParameters === expectedOperationParameters)

    val expectedLegacyOperationParameters = Map(
      "k1" -> "[1,2]",
      "k2" -> "{\"a\":\"x\",\"b\":1,\"c\":{\"field1\":\"f1\",\"field2\":-1},\"d\":[3,\"e\"]}",
      "k3" -> "[]",
      "k4" -> "{\"field1\":\"field1\",\"field2\":99,\"field3\":[\"v1\",\"v2\"]}")

    val commitInfo = CommitInfo.empty().withTimestamp(1)
      .copy(operationParameters = operationParameters)

    // Try a couple rounds of round trips.
    val roundTrippedCommitInfo1 = JsonUtils.fromJson[CommitInfo](JsonUtils.toJson(commitInfo))
    assert(roundTrippedCommitInfo1.operationParameters === expectedOperationParameters)
    intercept[com.fasterxml.jackson.databind.exc.MismatchedInputException] {
      // Non-primitive type values are not supported with legacy deserialization.
      // Note that this is not a quirk specific to getLegacyPostDeserializationOperationParameters
      // but rather a quirk of the legacy deserialization.
      CommitInfo.getLegacyPostDeserializationOperationParameters(
        roundTrippedCommitInfo1.operationParameters)
    }

    val roundTrippedCommitInfo2 =
      JsonUtils.fromJson[CommitInfo](JsonUtils.toJson(roundTrippedCommitInfo1))
    assert(roundTrippedCommitInfo2.operationParameters === expectedOperationParameters)
  }

  test("getLegacyPostDeserializationOperationParameters is same as reading operation parameters  " +
      "without custom deserialize") {
    val rawOperationParameters: Map[String, Any] = Map(
      "catalogTable" -> "t1",
      "numFiles" -> 23L,
      "partitionedBy" -> "[\"a\",\"b\"]",
      "sourceFormat" -> "parquet",
      "collectStats" -> false,
      "k1" -> JsonUtils.toJson(Seq(1, 2)),
      "k2" -> JsonUtils.toJson(Map("a" -> "x", "b" -> 1, "c" -> Seq(3, "e"))),
      "k3" -> null,
      "k4" -> JsonUtils.toJson(Seq.empty),
      "" -> null)
    val operationParameters = rawOperationParameters.mapValues(JsonUtils.toJson(_)).toMap

    val commitInfo = CommitInfo
      .empty()
      .withTimestamp(1)
      .copy(operationParameters = operationParameters)

    val testRawDeserialization = TestRawDeserialization(
      operationParameters = commitInfo.operationParameters)
    val expectedLegacyOperationParameters = JsonUtils.fromJson[TestRawDeserialization](
      JsonUtils.toJson(testRawDeserialization)).operationParameters

    // Try a couple rounds of round trips.
    val roundTrippedCommitInfo1 = JsonUtils.fromJson[CommitInfo](JsonUtils.toJson(commitInfo))
    assert(CommitInfo.getLegacyPostDeserializationOperationParameters(
      roundTrippedCommitInfo1.operationParameters) === expectedLegacyOperationParameters)

    val roundTrippedCommitInfo2 =
      JsonUtils.fromJson[CommitInfo](JsonUtils.toJson(roundTrippedCommitInfo1))
    assert(CommitInfo.getLegacyPostDeserializationOperationParameters(
      roundTrippedCommitInfo2.operationParameters) === expectedLegacyOperationParameters)
  }

  testActionSerDe(
    "Protocol - json serialization/deserialization",
    Protocol(minReaderVersion = 1, minWriterVersion = 2),
    expectedJson = """{"protocol":{"minReaderVersion":1,"minWriterVersion":2}}""")

  testActionSerDe(
    "Protocol - json serialization/deserialization with writer features",
    Protocol(minReaderVersion = 1, minWriterVersion = TABLE_FEATURES_MIN_WRITER_VERSION)
      .withFeature(AppendOnlyTableFeature),
    expectedJson = """{"protocol":{"minReaderVersion":1,""" +
      s""""minWriterVersion":$TABLE_FEATURES_MIN_WRITER_VERSION,""" +
      """"writerFeatures":["appendOnly"]}}""")

  testActionSerDe(
    "Protocol - json serialization/deserialization with reader and writer features",
    Protocol(
      minReaderVersion = TABLE_FEATURES_MIN_READER_VERSION,
      minWriterVersion = TABLE_FEATURES_MIN_WRITER_VERSION)
      .withFeature(TestLegacyReaderWriterFeature),
    expectedJson =
      s"""{"protocol":{"minReaderVersion":$TABLE_FEATURES_MIN_READER_VERSION,""" +
        s""""minWriterVersion":$TABLE_FEATURES_MIN_WRITER_VERSION,""" +
        """"readerFeatures":["testLegacyReaderWriter"],""" +
        """"writerFeatures":["testLegacyReaderWriter"]}}""")

  testActionSerDe(
    "Protocol - json serialization/deserialization with several reader and writer features",
    Protocol(
      minReaderVersion = TABLE_FEATURES_MIN_READER_VERSION,
      minWriterVersion = TABLE_FEATURES_MIN_WRITER_VERSION)
      .withFeature(TestLegacyReaderWriterFeature)
      .withFeature(TestReaderWriterFeature),
    expectedJson =
      s"""{"protocol":{"minReaderVersion":$TABLE_FEATURES_MIN_READER_VERSION,""" +
        s""""minWriterVersion":$TABLE_FEATURES_MIN_WRITER_VERSION,""" +
        """"readerFeatures":["testLegacyReaderWriter","testReaderWriter"],""" +
        """"writerFeatures":["testLegacyReaderWriter","testReaderWriter"]}}""")

  testActionSerDe(
    "Protocol - json serialization/deserialization with empty reader and writer features",
    Protocol(
      minReaderVersion = TABLE_FEATURES_MIN_READER_VERSION,
      minWriterVersion = TABLE_FEATURES_MIN_WRITER_VERSION),
    expectedJson =
      s"""{"protocol":{"minReaderVersion":$TABLE_FEATURES_MIN_READER_VERSION,""" +
        s""""minWriterVersion":$TABLE_FEATURES_MIN_WRITER_VERSION,""" +
        """"readerFeatures":[],"writerFeatures":[]}}""")

  testActionSerDe(
    "SetTransaction (lastUpdated is None) - json serialization/deserialization",
    SetTransaction(appId = "app-1", version = 2L, lastUpdated = None),
    expectedJson = """{"txn":{"appId":"app-1","version":2}}""".stripMargin)

  testActionSerDe(
    "SetTransaction (lastUpdated is not None) - json serialization/deserialization",
    SetTransaction(appId = "app-2", version = 3L, lastUpdated = Some(4L)),
    expectedJson = """{"txn":{"appId":"app-2","version":3,"lastUpdated":4}}""".stripMargin)

  testActionSerDe(
    "AddFile (without tags) - json serialization/deserialization",
    AddFile("x=2/f1", partitionValues = Map("x" -> "2"),
      size = 10, modificationTime = 1, dataChange = true, stats = "{\"numRecords\": 2}"),
    expectedJson = """{"add":{"path":"x=2/f1","partitionValues":{"x":"2"},"size":10,""" +
      """"modificationTime":1,"dataChange":true,"stats":"{\"numRecords\": 2}"}}""".stripMargin)

  testActionSerDe(
    "AddFile (with tags) - json serialization/deserialization",
    AddFile("part=p1/f1", partitionValues = Map("x" -> "2"), size = 10, modificationTime = 1,
      dataChange = true, stats = "{\"numRecords\": 2}", tags = Map("TAG1" -> "23")),
    expectedJson = """{"add":{"path":"part=p1/f1","partitionValues":{"x":"2"},"size":10""" +
      ""","modificationTime":1,"dataChange":true,"stats":"{\"numRecords\": 2}",""" +
      """"tags":{"TAG1":"23"}}}"""
  )

  testActionSerDe(
    "AddFile (with clusteringProvider) - json serialization/deserialization",
    AddFile(
      "clusteredFile.part",
      partitionValues = Map.empty[String, String],
      size = 10,
      modificationTime = 1,
      dataChange = true,
      stats = "{\"numRecords\": 2}",
      tags = Map("TAG1" -> "23"),
      clusteringProvider = Some("liquid")),
    expectedJson =
      """{"add":{"path":"clusteredFile.part","partitionValues":{},"size":10""" +
        ""","modificationTime":1,"dataChange":true,"stats":"{\"numRecords\": 2}",""" +
        """"tags":{"TAG1":"23"}""" +
        ""","clusteringProvider":"liquid"}}""")

  testActionSerDe(
    "RemoveFile (without tags) - json serialization/deserialization",
    AddFile("part=p1/f1", partitionValues = Map("x" -> "2"), size = 10, modificationTime = 1,
      dataChange = true, stats = "{\"numRecords\": 2}").removeWithTimestamp(timestamp = 11),
    expectedJson = """{"remove":{"path":"part=p1/f1","deletionTimestamp":11,"dataChange":true,""" +
      """"extendedFileMetadata":true,"partitionValues":{"x":"2"},"size":10,""" +
      """"stats":"{\"numRecords\": 2}"}}""")

  testActionSerDe(
    "RemoveFile (without tags and stats) - json serialization/deserialization",
    AddFile("part=p1/f1", partitionValues = Map("x" -> "2"), size = 10, modificationTime = 1,
        dataChange = true, stats = "{\"numRecords\": 2}")
      .removeWithTimestamp(timestamp = 11)
      .copy(stats = null),
    expectedJson = """{"remove":{"path":"part=p1/f1","deletionTimestamp":11,"dataChange":true,""" +
      """"extendedFileMetadata":true,"partitionValues":{"x":"2"},"size":10}}""")

  private def deletionVectorWithRelativePath: DeletionVectorDescriptor =
    DeletionVectorDescriptor.onDiskWithUuidRelativePath(
      id = UUID.randomUUID(),
      randomPrefix = "a1",
      sizeInBytes = 10,
      cardinality = 2,
      offset = Some(10))

  private def deletionVectorWithAbsolutePath: DeletionVectorDescriptor =
    DeletionVectorDescriptor.onDiskWithAbsolutePath(
      path = "/test.dv",
      sizeInBytes = 10,
      cardinality = 2,
      offset = Some(10))

  private def deletionVectorInline: DeletionVectorDescriptor =
    DeletionVectorDescriptor.inlineInLog(Array(1, 2, 3, 4), 1)

  roundTripCompare("Add with deletion vector - relative path",
    AddFile(
      path = "test",
      partitionValues = Map.empty,
      size = 1,
      modificationTime = 1,
      dataChange = true,
      tags = Map.empty,
      deletionVector = deletionVectorWithRelativePath))
  roundTripCompare("Add with deletion vector - absolute path",
    AddFile(
      path = "test",
      partitionValues = Map.empty,
      size = 1,
      modificationTime = 1,
      dataChange = true,
      tags = Map.empty,
      deletionVector = deletionVectorWithAbsolutePath))
  roundTripCompare("Add with deletion vector - inline",
    AddFile(
      path = "test",
      partitionValues = Map.empty,
      size = 1,
      modificationTime = 1,
      dataChange = true,
      tags = Map.empty,
      deletionVector = deletionVectorInline))

  roundTripCompare("Remove with deletion vector - relative path",
    RemoveFile(
      path = "test",
      deletionTimestamp = Some(1L),
      extendedFileMetadata = Some(true),
      partitionValues = Map.empty,
      dataChange = true,
      size = Some(1L),
      tags = Map.empty,
      deletionVector = deletionVectorWithRelativePath))
  roundTripCompare("Remove with deletion vector - absolute path",
    RemoveFile(
      path = "test",
      deletionTimestamp = Some(1L),
      extendedFileMetadata = Some(true),
      partitionValues = Map.empty,
      dataChange = true,
      size = Some(1L),
      tags = Map.empty,
      deletionVector = deletionVectorWithAbsolutePath))
  roundTripCompare("Remove with deletion vector - inline",
    RemoveFile(
      path = "test",
      deletionTimestamp = Some(1L),
      extendedFileMetadata = Some(true),
      partitionValues = Map.empty,
      dataChange = true,
      size = Some(1L),
      tags = Map.empty,
      deletionVector = deletionVectorInline))

  // These make sure we don't accidentally serialise something we didn't mean to.
  testActionSerDe(
    name = "AddFile (with deletion vector) - json serialization/deserialization",
    action = AddFile(
      path = "test",
      partitionValues = Map.empty,
      size = 1,
      modificationTime = 1,
      dataChange = true,
      stats = """{"numRecords":3}""",
      tags = Map.empty,
      deletionVector = deletionVectorWithAbsolutePath),
    expectedJson =
      """
        |{"add":{
        |"path":"test",
        |"partitionValues":{},
        |"size":1,
        |"modificationTime":1,
        |"dataChange":true,
        |"stats":"{\"numRecords\":3}",
        |"tags":{},
        |"deletionVector":{
        |"storageType":"p",
        |"pathOrInlineDv":"/test.dv",
        |"offset":10,
        |"sizeInBytes":10,
        |"cardinality":2}}
        |}""".stripMargin.replaceAll("\n", ""),
    extraSettings = Seq(
      // Skip the table property check, so this write doesn't fail.
      DeltaSQLConf.DELETION_VECTORS_COMMIT_CHECK_ENABLED.key -> "false")
  )

  test("DomainMetadata action - json serialization/deserialization") {
    val table = "testTable"
    withTable(table) {
      sql(
        s"""
           | CREATE TABLE $table(id int) USING delta
           | tblproperties
           | ('${TableFeatureProtocolUtils.propertyKey(DomainMetadataTableFeature)}' = 'enabled')
           |""".stripMargin)
      val deltaTable = DeltaTableV2(spark, TableIdentifier(table))
      val deltaLog = deltaTable.deltaLog
      val domainMetadatas = DomainMetadata(
        domain = "testDomain",
        configuration = JsonUtils.toJson(Map("key1" -> "value1")),
        removed = false) :: Nil
      val version = deltaTable.startTransactionWithInitialSnapshot()
        .commit(domainMetadatas, ManualUpdate)
      val committedActions = deltaLog.store.read(
        FileNames.unsafeDeltaFile(deltaLog.logPath, version),
        deltaLog.newDeltaHadoopConf())
      assert(committedActions.size == 2)
      val serializedJson = committedActions.last
      val expectedJson =
        """
          |{"domainMetadata":{
          |"domain":"testDomain",
          |"configuration":
          |"{\"key1\":\"value1\"}",
          |"removed":false}
          |}""".stripMargin.replaceAll("\n", "")
      assert(serializedJson === expectedJson)
      val asObject = Action.fromJson(serializedJson)
      assert(domainMetadatas.head === asObject)
    }
  }

  test("CheckpointMetadata - serialize/deserialize") {
    val m1 = CheckpointMetadata(version = 1, tags = null) // tags are null
    val m2 = m1.copy(tags = Map()) // tags are empty
    val m3 = m1.copy( // tags are non empty
      tags = Map("k1" -> "v1", "schema" -> """{"type":"struct","fields":[]}""")
    )

    assert(m1.json === """{"checkpointMetadata":{"version":1}}""")
    assert(m2.json === """{"checkpointMetadata":{"version":1,"tags":{}}}""")
    assert(m3.json ===
      """{"checkpointMetadata":{"version":1,""" +
        """"tags":{"k1":"v1","schema":"{\"type\":\"struct\",\"fields\":[]}"}}}""")

    Seq(m1, m2, m3).foreach { metadata =>
      assert(metadata === JsonUtils.fromJson[SingleAction](metadata.json).unwrap)
    }
  }

  test("SidecarFile - serialize/deserialize") {
    val f1 = // tags are null
      SidecarFile(path = "/t1/p1", sizeInBytes = 1L, modificationTime = 3, tags = null)
    val f2 = f1.copy(tags = Map()) // tags are empty
    val f3 = f2.copy( // tags are non empty
      tags = Map("k1" -> "v1", "schema" -> """{"type":"struct","fields":[]}""")
    )

    assert(f1.json ===
      """{"sidecar":{"path":"/t1/p1","sizeInBytes":1,"modificationTime":3}}""")
    assert(f2.json ===
      """{"sidecar":{"path":"/t1/p1","sizeInBytes":1,""" +
        """"modificationTime":3,"tags":{}}}""")
    assert(f3.json ===
      """{"sidecar":{"path":"/t1/p1","sizeInBytes":1,"modificationTime":3,""" +
        """"tags":{"k1":"v1","schema":"{\"type\":\"struct\",\"fields\":[]}"}}}""".stripMargin)

    Seq(f1, f2, f3).foreach { file =>
      assert(file === JsonUtils.fromJson[SingleAction](file.json).unwrap)
    }
  }

  test("Checkpoint - Spark log schema stores an array of action structs") {
    val elementSchema = Action.logSchema("checkpoint").dataType match {
      case ArrayType(schema: StructType, _) => schema
      case other => fail(s"Expected an array of checkpoint action structs, found $other")
    }
    // Compare Spark's inferred array element schema with AMTCheckpointSingleAction's fields.
    // Keep the expected names explicit to catch accidental changes to the schema.
    assert(elementSchema.fieldNames.toSeq === Seq(
      "checkpointMetadata",
      "contentRoot",
      "protocol",
      "metaData",
      "domainMetadata",
      "txn",
      "sidecar"))
    assert(elementSchema.fields.forall(_.dataType.isInstanceOf[StructType]))
  }

  // Snapshot replay can decode trailing commit JSON with Spark and call `SingleAction.unwrap`.
  // A deferred Checkpoint must pass validation before replay ignores its pointer.
  // Spark ignores Jackson's annotations and custom deserializer, so Jackson round-trip tests
  // do not cover this path or guarantee that required sidecar types survive decoding.
  Seq(false, true).foreach { withSidecars =>
    test(s"Checkpoint - Spark decodes the action array with sidecars=$withSidecars") {
      import deltaImplicits._

      val sidecars = if (withSidecars) {
        Seq(
          SidecarFile(
            path = "domain-metadata.parquet",
            sizeInBytes = 100L,
            modificationTime = 0L,
            `type` = Some(SidecarType.Type.DomainMetadata)),
          SidecarFile(
            path = "transactions.parquet",
            sizeInBytes = 2048L,
            modificationTime = 0L,
            `type` = Some(SidecarType.Type.Txn)))
      } else {
        Seq.empty
      }
      val checkpoint = Checkpoint(
        version = 1L,
        contentRoot = ContentRoot("metadata/root.parquet", sizeInBytes = 4096L, version = 1L),
        protocol = Protocol(minReaderVersion = 3, minWriterVersion = 7),
        metaData = Metadata(id = "metadata-id"),
        domainMetadata = Seq(
          DomainMetadata("domain-1", "{}", removed = false),
          DomainMetadata("domain-2", "{}", removed = false)),
        txns = Seq(
          SetTransaction("app-1", 7L, Some(100L)),
          SetTransaction("app-2", 8L, None)),
        sidecars = sidecars)
      val decoded = spark.read.schema(Action.logSchema)
        .option("mode", "FAILFAST")
        .json(Seq(checkpoint.json).toDS())
        .as[SingleAction](SingleAction.encoder)
        .collect().toSeq
      assert(decoded === Seq(checkpoint.wrap))
      assert(decoded.map(_.unwrap) === Seq(checkpoint))
    }
  }

  testActionSerDe(
    "AddCDCFile (without tags) - json serialization/deserialization",
    AddCDCFile("part=p1/f1", partitionValues = Map("x" -> "2"), size = 10),
    expectedJson = """{"cdc":{"path":"part=p1/f1","partitionValues":{"x":"2"},""" +
      """"size":10,"dataChange":false}}""".stripMargin)

  testActionSerDe(
    "AddCDCFile (with tags) - json serialization/deserialization",
    AddCDCFile("part=p2/f1", partitionValues = Map("x" -> "2"),
      size = 11, tags = Map("key1" -> "value1")),
    expectedJson = """{"cdc":{"path":"part=p2/f1","partitionValues":{"x":"2"},""" +
      """"size":11,"tags":{"key1":"value1"},"dataChange":false}}""".stripMargin)

  testActionSerDe(
    "AddCDCFile (without null value in partitionValues) - json serialization/deserialization",
    AddCDCFile("part=p1/f1", partitionValues = Map("x" -> null), size = 10),
    expectedJson = """{"cdc":{"path":"part=p1/f1","partitionValues":{"x":null},""" +
      """"size":10,"dataChange":false}}""".stripMargin)

  {
    val metadata = Metadata(id = "testId", createdTime = Some(2222))
    testActionSerDe(
      "Metadata (with all defaults) - json serialization/deserialization",
      metadata,
      expectedJson = """{"metaData":{"id":"testId","format":{"provider":"parquet",""" +
        """"options":{}},"partitionColumns":[],"configuration":{},"createdTime":2222}}""")
    testActionSerDe(
      "Metadata (with all defaults and empty createdTime) - json serialization/deserialization",
      metadata.copy(createdTime = None),
      expectedJson = """{"metaData":{"id":"testId","format":{"provider":"parquet",""" +
        """"options":{}},"partitionColumns":[],"configuration":{}}}""")
  }

  {
    val schemaStr = new StructType().add("a", "long").json
    val metadata = Metadata(
      id = "testId",
      name = "t1",
      description = "desc",
      format = Format(provider = "parquet", options = Map("o1" -> "v1")),
      partitionColumns = Seq("a"),
      createdTime = Some(2222),
      configuration = Map("delta.enableXyz" -> "true"),
      schemaString = schemaStr)
    testActionSerDe(
      "Metadata - json serialization/deserialization", metadata,
      expectedJson = """{"metaData":{"id":"testId","name":"t1","description":"desc",""" +
        """"format":{"provider":"parquet","options":{"o1":"v1"}},""" +
        s""""schemaString":${JsonUtils.toJson(schemaStr)},"partitionColumns":["a"],""" +
        """"configuration":{"delta.enableXyz":"true"},"createdTime":2222}}""".stripMargin)
    testActionSerDe(
      "Metadata with empty createdTime- json serialization/deserialization",
      metadata.copy(createdTime = None),
      expectedJson = """{"metaData":{"id":"testId","name":"t1","description":"desc",""" +
        """"format":{"provider":"parquet","options":{"o1":"v1"}},""" +
        s""""schemaString":${JsonUtils.toJson(schemaStr)},"partitionColumns":["a"],""" +
        """"configuration":{"delta.enableXyz":"true"}}}""".stripMargin)
  }

  {
    // Test for CommitInfo
    val commitInfo = CommitInfo(
      time = 123L,
      operation = "CONVERT",
      inCommitTimestamp = Some(123L),
      operationParameters = Map.empty,
      commandContext = Map("clusterId" -> "23"),
      readVersion = Some(23),
      isolationLevel = Some("SnapshotIsolation"),
      isBlindAppend = Some(true),
      dataChange = None,
      operationMetrics = Some(Map("m1" -> "v1", "m2" -> "v2")),
      userMetadata = Some("123"),
      tags = Some(Map("k1" -> "v1")),
      txnId = Some("123"),
      lastManifestCommit = Some(LastManifestCommit(version = 43, contentRootVersion = 41))
    ).copy(engineInfo = None)

    testActionSerDe(
      "CommitInfo (without operationParameters) - json serialization/deserialization",
      commitInfo,
      expectedJson =
        """{"commitInfo":{"inCommitTimestamp":123,"timestamp":123,"operation":"CONVERT",""" +
          """"operationParameters":{},"clusterId":"23","readVersion":23,""" +
          """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
          """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123",""" +
          """"tags":{"k1":"v1"},"txnId":"123",""" +
          """"lastManifestCommit":{"version":43,"contentRootVersion":41}}}""".stripMargin)

    test("CommitInfo (with operationParameters) - json serialization/deserialization") {
      val operation = DeltaOperations.Convert(
        numFiles = 23L,
        partitionBy = Seq("a", "b"),
        collectStats = false,
        catalogTable = Some("t1"),
        sourceFormat = Some("parquet"))
      val commitInfo1 = commitInfo.copy(operationParameters = operation.jsonEncodedValues)
      val expectedCommitInfoJson1 = // TODO JSON ordering differs between 2.12 and 2.13
        if (scala.util.Properties.versionNumberString.startsWith("2.13")) {
          """{"commitInfo":{"inCommitTimestamp":123,""" +
            """"timestamp":123,"operation":"CONVERT","operationParameters"""" +
            """:{"catalogTable":"t1","numFiles":23,"partitionedBy":"[\"a\",\"b\"]",""" +
            """"sourceFormat":"parquet","collectStats":false},"clusterId":"23","readVersion"""" +
            """:23,"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
            """"operationMetrics":{"m1":"v1","m2":"v2"},""" +
            """"userMetadata":"123","tags":{"k1":"v1"},"txnId":"123",""" +
            """"lastManifestCommit":{"version":43,"contentRootVersion":41}}}"""
        } else {
          """{"commitInfo":{"inCommitTimestamp":123,""" +
            """"timestamp":123,"operation":"CONVERT","operationParameters"""" +
            """:{"catalogTable":"t1","numFiles":23,"partitionedBy":"[\"a\",\"b\"]",""" +
            """"sourceFormat":"parquet","collectStats":false},"clusterId":"23","readVersion""" +
            """":23,"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
            """"operationMetrics":{"m1":"v1","m2":"v2"},""" +
            """"userMetadata":"123","tags":{"k1":"v1"},"txnId":"123",""" +
            """"lastManifestCommit":{"version":43,"contentRootVersion":41}}}"""
        }
      assert(commitInfo1.json == expectedCommitInfoJson1)
      val newCommitInfo1 = Action.fromJson(expectedCommitInfoJson1).asInstanceOf[CommitInfo]
      assert(newCommitInfo1 == commitInfo1)
    }

    testActionSerDe(
      "CommitInfo (with engineInfo) - json serialization/deserialization",
      commitInfo.copy(engineInfo = Some("Apache-Spark/3.1.1 Delta-Lake/10.1.0")),
      expectedJson =
        """{"commitInfo":{"inCommitTimestamp":123,"timestamp":123,"operation":"CONVERT",""" +
          """"operationParameters":{},"clusterId":"23","readVersion":23,""" +
          """"isolationLevel":"SnapshotIsolation","isBlindAppend":true,""" +
          """"operationMetrics":{"m1":"v1","m2":"v2"},"userMetadata":"123",""" +
          """"tags":{"k1":"v1"},"engineInfo":"Apache-Spark/3.1.1 Delta-Lake/10.1.0",""" +
          """"txnId":"123",""" +
          """"lastManifestCommit":{"version":43,"contentRootVersion":41}}}""".stripMargin)
  }

  test("CommitInfo operationParameters deserialization with primitive types") {
    // Test edge cases described in JsonMapDeserializer for primitive values
    // This test verifies that the custom deserializer correctly handles mixed primitive types
    // in operationParameters: strings, numbers, booleans, and null values
    val operationParameters = Map(
      "stringValue" -> "\"simpleString\"",
      "numberValue" -> "123",
      "booleanValue" -> "true",
      "floatValue" -> "45.67",
      "jsonEncodedString" -> "\"\\\"quoted string\\\"\""
    )

    val commitInfo = CommitInfo(
      time = 1234567890L,
      operation = "WRITE",
      operationParameters = operationParameters,
      commandContext = Map("clusterId" -> "test-cluster"),
      readVersion = Some(5),
      isolationLevel = Some("WriteSerializable"),
      isBlindAppend = Some(false),
      dataChange = None,
      operationMetrics = Some(Map("numFiles" -> "10")),
      userMetadata = Some("test metadata"),
      tags = Some(Map("source" -> "test")),
      txnId = Some("txn-123"),
      lastManifestCommit = Some(LastManifestCommit(version = 43, contentRootVersion = 41))
    )

    // Serialize and deserialize to test the JsonMapDeserializer
    val serialized = commitInfo.json
    val deserialized = Action.fromJson(serialized).asInstanceOf[CommitInfo]

    // Verify that operationParameters are correctly preserved after round-trip
    assert(deserialized.operationParameters == operationParameters)
    assert(deserialized.operation == "WRITE")
    assert(deserialized.readVersion == Some(5))

    // Test that getLegacyPostDeserializationOperationParameters works correctly
    val legacyParams = CommitInfo.getLegacyPostDeserializationOperationParameters(
      deserialized.operationParameters)
    assert(legacyParams.nonEmpty)
  }

  test("CommitInfo operationParameters deserialization with complex operation") {
    // Test with actual DeltaOperation parameters to verify real-world usage
    // This focuses on the edge case where operation parameters contain JSON-encoded values
    val operation = DeltaOperations.Write(
      mode = SaveMode.Append,
      partitionBy = Some(Seq("year", "month")),
      predicate = Some("id > 100"),
      userMetadata = Some("batch write operation")
    )

    val commitInfo = CommitInfo(
      time = 9876543210L,
      operation = operation.name,
      operationParameters = operation.jsonEncodedValues,
      commandContext = Map("clusterId" -> "prod-cluster"),
      readVersion = Some(42),
      isolationLevel = Some("WriteSerializable"),
      isBlindAppend = Some(true),
      dataChange = None,
      operationMetrics = Some(Map("numFiles" -> "25", "numOutputRows" -> "1000")),
      userMetadata = operation.userMetadata,
      tags = Some(Map("environment" -> "production", "team" -> "data-eng")),
      txnId = Some("txn-write-456"),
      lastManifestCommit = Some(LastManifestCommit(version = 43, contentRootVersion = 41))
    )

    // Test round-trip serialization/deserialization
    val serialized = commitInfo.json
    val deserialized = Action.fromJson(serialized).asInstanceOf[CommitInfo]

    // Verify that complex operationParameters are correctly handled
    assert(deserialized.operationParameters == operation.jsonEncodedValues)
    assert(deserialized.operation == operation.name)
    assert(deserialized.userMetadata == operation.userMetadata)

    // Verify the specific operation parameters that should be preserved
    val params = deserialized.operationParameters
    assert(params.contains("mode"))
    assert(params.contains("partitionBy"))
    assert(params.contains("predicate"))

    // Test legacy operation parameters for backward compatibility
    val legacyParams = CommitInfo.getLegacyPostDeserializationOperationParameters(
      deserialized.operationParameters)
    // Legacy parameters should be different due to the broken deserialization that the
    // JsonMapDeserializer fixes
    assert(legacyParams != deserialized.operationParameters)
  }

  private def roundTripCompare(name: String, actions: Action*) = {
    test(name) {
      val asJson = actions.map(_.json)
      val asObjects = asJson.map(Action.fromJson)

      assert(actions === asObjects)
    }
  }

  /** Test serialization/deserialization of [[Action]] by doing an actual commit */
  private def testActionSerDe(
      name: String,
      action: => Action,
      expectedJson: String,
      extraSettings: Seq[(String, String)] = Seq.empty,
      testTags: Seq[org.scalatest.Tag] = Seq.empty): Unit = {
    import org.apache.spark.sql.delta.test.DeltaTestImplicits._
    test(name, testTags: _*) {
      withTempDir { tempDir =>
        val deltaLog = DeltaLog.forTable(spark, new Path(tempDir.getAbsolutePath))
        // Disable different delta validations so that the passed action can be committed in
        // all cases.
        val settings = Seq(
          DeltaSQLConf.DELTA_PROTOCOL_DEFAULT_READER_VERSION.key -> "1",
          DeltaSQLConf.DELTA_PROTOCOL_DEFAULT_WRITER_VERSION.key -> "1",
          DeltaSQLConf.DELTA_COMMIT_VALIDATION_ENABLED.key -> "false") ++ extraSettings
        withSQLConf(settings: _*) {

          // Do one empty commit so that protocol gets committed.
          val protocol = Protocol(
            minReaderVersion = spark.conf.get(DeltaSQLConf.DELTA_PROTOCOL_DEFAULT_READER_VERSION),
            minWriterVersion = spark.conf.get(DeltaSQLConf.DELTA_PROTOCOL_DEFAULT_WRITER_VERSION))
          deltaLog.startTransaction().commitManually(protocol, Metadata())

          // Commit the actual action.
          val version = deltaLog.startTransaction().commit(Seq(action), ManualUpdate)
          // Read the commit file and get the serialized committed actions
          val committedActions = deltaLog.store.read(
            FileNames.unsafeDeltaFile(deltaLog.logPath, version),
            deltaLog.newDeltaHadoopConf())

          assert(committedActions.size == 2)
          val serializedJson = committedActions.last
          assert(serializedJson === expectedJson)
          val asObject = Action.fromJson(serializedJson)
          assert(action === asObject)
        }
      }
    }
  }
}

// Both of these are used for CommitInfo serde tests
case class TestObject(field1: String, field2: Int, field3: Option[Seq[String]])

/**
 * Test class to deserialize operation parameters without using custom
 * JsonMapDeserializer.
 */
private final case class TestRawDeserialization(
    @JsonSerialize(using = classOf[JsonMapSerializer])
    operationParameters: Map[String, String])
