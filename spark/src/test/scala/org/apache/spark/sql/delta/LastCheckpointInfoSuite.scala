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
import java.util.Base64
import com.databricks.spark.util.Log4jUsageLogger
import org.apache.spark.sql.delta.actions.{Checkpoint, ContentRoot, DomainMetadata, Metadata, Protocol, SetTransaction, SidecarFile, SidecarType}
import org.apache.spark.sql.delta.amt.{AMTBinaryJsonCodec, AMTLeafComparisons, AMTRootInfo, AMTSingleAction, AMTUsageLogs, AMTWriteResult, DataManifestEntry, ManifestInfo, SingleAMTWriteMetrics, Tracking}
import org.apache.spark.sql.delta.amt.AMTBinaryJsonCodec.{encodeOptions, MalformedInputException}
import org.apache.spark.sql.delta.amt.AMTBinaryJsonCodec.ConstantsForFormatVersion1.MAX_PAYLOAD_BYTES
import org.apache.spark.sql.delta.deletionvectors.ManifestBitmap
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.sources.DeltaSQLConf.AMTBinaryJsonCompressionPolicy.{DISABLED, IF_BENEFICIAL, VALUES}
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.Codec.Base85Codec
import org.apache.spark.sql.delta.util.JsonUtils
import com.fasterxml.jackson.databind.{JsonMappingException, JsonNode}
import com.fasterxml.jackson.databind.exc.MismatchedInputException
import com.fasterxml.jackson.databind.node.{IntNode, NullNode, ObjectNode, TextNode}
import com.google.common.io.{ByteStreams, Closeables}
import org.apache.commons.codec.digest.DigestUtils
import org.apache.commons.io.IOUtils

import org.apache.spark.SparkConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.{IntegerType, StructType}

class LastCheckpointInfoSuite extends SharedSparkSession
  with DeltaSQLCommandTest {

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(DeltaSQLConf.AMT_BINARY_JSON_FORMAT_VERSION.key, "1")

  // same checkpoint schema for tests
  private val checkpointSchema = Some(new StructType().add("c1", IntegerType, nullable = false))

  private def jsonStringToChecksum(jsonStr: String): String = {
    val rootNode = JsonUtils.mapper.readValue(jsonStr, classOf[JsonNode])
    LastCheckpointInfo.treeNodeToChecksum(rootNode)
  }

  test("test json to checksum conversion with maps") {
    // test with different ordering and spaces, with different value data types
    val s1 = """{"k1":"v1","k4":"v4","k3":23.45,"k2":123}"""
    val s2 = """{"k1":"v1","k3":23.45,"k2":123,      "k4":"v4"}"""
    assert(jsonStringToChecksum(s1) === jsonStringToChecksum(s2))

    // test json with nested maps
    val s3 =
      """{"k1":"v1","k4":{"k41":"v41","k40":{"k401":401,"k402":"402"}},"k3":23.45,"k2":123}"""
    val s4 =
      """{"k1":"v1","k4":{"k40":{"k401":401,"k402":"402"},   "k41":"v41"},"k3":23.45,"k2":123}"""
    assert(jsonStringToChecksum(s3) === jsonStringToChecksum(s4))

    // test empty json
    val s5 = """{    }"""
    val s6 = """{}"""
    assert(jsonStringToChecksum(s5) === jsonStringToChecksum(s6))

    // negative test: value for a specific key k4 is not same.
    val s7 = """{"k1":"v1","k4":"v4","k3":23.45,"k2":123}"""
    val s8 = """{"k1":"v1","k4":"v1","k3":23.45,"k2":123}"""
    assert(jsonStringToChecksum(s7) != jsonStringToChecksum(s8))
  }

  test("test json to checksum conversion with array") {
    // has top level array and array values are json objects
    val s1 = """[{"id":"j1","stuff":"things"},{"stuff":"t2","id":"j2"}]"""
    val s2 = """[{"id" : "j1", "stuff" : "things"}, {"id" : "j2", "stuff" : "t2"}]"""
    assert(jsonStringToChecksum(s1) === jsonStringToChecksum(s2))

    // array as part of value for a json key and array value has single json object
    val s3 = """{"id":"j1","stuff":[{"hello": "world", "hello1": "world1"}]}"""
    val s4 = """{"id":   "j1","stuff":[{"hello1": "world1", "hello": "world"}]}"""
    assert(jsonStringToChecksum(s3) === jsonStringToChecksum(s4))

    // array as part of value for a json key and array values are multiple json objects
    val s5 = """{"id":"j1","stuff":[{"hello": "world"}, {"hello1": "world1"}]}"""
    val s6 = """{"id":   "j1","stuff":[{"hello":"world"},{"hello1":"world1"}]}"""
    assert(jsonStringToChecksum(s5) === jsonStringToChecksum(s6))

    // Negative case: array as part of value for a json key and array values are multiple json
    // objects with different order.
    val s7 = """{"id":"j1","stuff":[{"hello1": "world1"}, {"hello": "world"}]}"""
    val s8 = """{"id":   "j1","stuff":[{"hello":"world"},{"hello1":"world1"}]}"""
    assert(jsonStringToChecksum(s7) != jsonStringToChecksum(s8))

    // array has scalar string values
    val s9 = """{"id":"j1","stuff":["a", "b"]}"""
    val s10 = """{"stuff":["a","b"], "id":   "j1"}"""
    assert(jsonStringToChecksum(s9) === jsonStringToChecksum(s10))

    // array has scalar int values
    val s11 = """{"id":"j1","stuff":[1, 2]}"""
    val s12 = """{"stuff":[1,2], "id":   "j1"}"""
    assert(jsonStringToChecksum(s11) === jsonStringToChecksum(s12))

    // Negative case: array has scalar values in different order
    val s13 = """{"id":"j1","stuff":["a", "b", "c"]}"""
    val s14 = """{"id":"j1","stuff":["c", "a", "b"]}"""
    assert(jsonStringToChecksum(s13) != jsonStringToChecksum(s14))
  }

  // scalastyle:off line.size.limit
  test("test json normalization") {
    // test with different data types
    val s1 = """{"k1":"v1","k4":"v4","k3":23.45,"k2":123,"k6":null,"k5":true}"""
    val normalizedS1 = """"k1"="v1","k2"=123,"k3"=23.45,"k4"="v4","k5"=true,"k6"=null"""
    assert(jsonStringToChecksum(s1) === DigestUtils.md5Hex(normalizedS1))

    // test json with nested maps
    val s2 =
      """{"k1":"v1","k4":{"k41":"v41","k40":{"k401":401,"k402":"402"}},"k3":23.45,"k2":123}"""
    val normalizedS2 = """"k1"="v1","k2"=123,"k3"=23.45,"k4"+"k40"+"k401"=401,"k4"+"k40"+"k402"="402","k4"+"k41"="v41""""
    assert(jsonStringToChecksum(s2) === DigestUtils.md5Hex(normalizedS2))

    // test with arrays
    val s3 = """{"stuff":[{"hx": "wx","h1":"w1"}, {"h2": "w2"}],"id":1}"""
    val normalizedS3 = """"id"=1,"stuff"+0+"h1"="w1","stuff"+0+"hx"="wx","stuff"+1+"h2"="w2""""
    assert(jsonStringToChecksum(s3) === DigestUtils.md5Hex(normalizedS3))

    // test top level `checksum` key is ignored in canonicalization
    val s4 = """{"k1":"v1","checksum":"daswefdssfd","k3":23.45,"k2":123}"""
    val normalizedS4 = """"k1"="v1","k2"=123,"k3"=23.45"""
    assert(jsonStringToChecksum(s4) === DigestUtils.md5Hex(normalizedS4))

    // test empty json
    val s5 = """{    }"""
    val normalizedS5 = """"""
    assert(jsonStringToChecksum(s5) === DigestUtils.md5Hex(normalizedS5))

    // test with complex strings
    val s6 = """{"k0":"normal","k1":"'v1'","k4":"'v4","k3":":hello","k2":"\"double quote str\""}"""
    val normalizedS6 = """"k0"="normal","k1"="%27v1%27","k2"="%22double%20quote%20str%22","k3"="%3Ahello","k4"="%27v4""""
    assert(jsonStringToChecksum(s6) === DigestUtils.md5Hex(normalizedS6))

    // test covering different ASCII characters
    val s7 = """{"k0":"normal","k1":"abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789%'`~!@#$%^&*()_+-={[}]|\\;:'\"\/?.>,<"}"""
    val normalizedS7 = """"k0"="normal","k1"="abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789%25%27%60~%21%40%23%24%25%5E%26%2A%28%29_%2B-%3D%7B%5B%7D%5D%7C%5C%3B%3A%27%22%2F%3F.%3E%2C%3C""""
    assert(jsonStringToChecksum(s7) === DigestUtils.md5Hex(normalizedS7))

    // test with nested maps and arrays
    // This example is also part of Delta's PROTOCOL.md. We should keep these two in sync.
    val s8 = """{"k0":"'v 0'", "checksum": "adsaskfljadfkjadfkj", "k1":{"k2": 2, "k3": ["v3", [1, 2], {"k4": "v4", "k5": ["v5", "v6", "v7"]}]}}"""
    val normalizedS8 = """"k0"="%27v%200%27","k1"+"k2"=2,"k1"+"k3"+0="v3","k1"+"k3"+1+0=1,"k1"+"k3"+1+1=2,"k1"+"k3"+2+"k4"="v4","k1"+"k3"+2+"k5"+0="v5","k1"+"k3"+2+"k5"+1="v6","k1"+"k3"+2+"k5"+2="v7""""
    assert(jsonStringToChecksum(s8) === DigestUtils.md5Hex(normalizedS8))
    assert(jsonStringToChecksum(s8) === "6a92d155a59bf2eecbd4b4ec7fd1f875")

    // test non-ASCII character
    // scalastyle:off nonascii
    val s9 = s"""{"k0":"normal","k1":"a€+"}"""
    val normalizedS9 = """"k0"="normal","k1"="a%E2%82%AC%2B""""
    assert(jsonStringToChecksum(s9) === DigestUtils.md5Hex(normalizedS9))
    // scalastyle:on nonascii
  }
  // scalastyle:on line.size.limit

  test("test LastCheckpointInfo checksum") {
    val ci1 = LastCheckpointInfo(version = 1, size = 2, parts = Some(3),
      sizeInBytes = Some(20L), numOfAddFiles = Some(2L), checkpointSchema = checkpointSchema)
    val (stored1, actual1) =
      LastCheckpointInfo.getChecksums(
        LastCheckpointInfo.serializeToJson(spark, ci1, addChecksum = true))
    assert(stored1 === Some(actual1))

    // checksum mismatch when version changes.
    val ci2 = LastCheckpointInfo(version = 2, size = 2, parts = Some(3),
      sizeInBytes = Some(20L), numOfAddFiles = Some(2L),
      checkpointSchema = checkpointSchema)
    val (stored2, actual2) =
      LastCheckpointInfo.getChecksums(
        LastCheckpointInfo.serializeToJson(spark, ci2, addChecksum = true))
    assert(stored2 === Some(actual2))
    assert(stored2 != stored1)

    // `checksum` doesn't participate in `actualChecksum` calculation.
    val ci3 = LastCheckpointInfo(version = 1, size = 2, parts = Some(3),
      checksum = Some("XYZ"), sizeInBytes = Some(20L), numOfAddFiles = Some(2L),
      checkpointSchema = checkpointSchema)
    val (stored3, actual3) =
      LastCheckpointInfo.getChecksums(
        LastCheckpointInfo.serializeToJson(spark, ci3, addChecksum = true))
    assert(stored3 === Some(actual3))
    assert(stored3 === stored1)

    // checksum doesn't depend on spaces and order of field
    val json1 = """{"version":1,"size":2,"parts":3}"""
    val json2 = """{"version":1 ,"parts":3,"size":2}"""
    assert(jsonStringToChecksum(json1) === jsonStringToChecksum(json2))
    // `checksum` is ignored while calculating json
    val json3 = """{"version":1 ,"parts":3,"size":2,"checksum":"xyz"}"""
    assert(jsonStringToChecksum(json1) === jsonStringToChecksum(json3))
    // Change in any value changes the checksum
    val json4 = """{"version":4,"size":2,"parts":3}"""
    assert(jsonStringToChecksum(json1) != jsonStringToChecksum(json4))

  }

  test("test backward compatibility - json without checksum is deserialized properly") {
    val jsonStr = """{"version":1,"size":2,"parts":3,"sizeInBytes":20,"numOfAddFiles":2,""" +
     """"checkpointSchema":{"type":"struct","fields":[{"name":"c1","type":"integer"""" +
     ""","nullable":false,"metadata":{}}]}}"""
    val expectedLastCheckpointInfo = LastCheckpointInfo(
      version = 1, size = 2, parts = Some(3), sizeInBytes = Some(20), numOfAddFiles = Some(2),
      checkpointSchema = Some(new StructType().add("c1", IntegerType, nullable = false)))
    assert(LastCheckpointInfo.deserializeFromJson(jsonStr, validate = true) ===
      expectedLastCheckpointInfo)
  }

  test("LastCheckpointInfo - serialize/deserialize") {
    val ci1 = LastCheckpointInfo(version = 1, size = 2, parts = Some(3),
      checksum = Some("XYZ"), sizeInBytes = Some(20L), numOfAddFiles = Some(2L),
      checkpointSchema = checkpointSchema)
    val ci2 = LastCheckpointInfo(version = 1, size = 2, parts = Some(3), checksum = None,
      sizeInBytes = Some(20L), numOfAddFiles = Some(2L),
      checkpointSchema = checkpointSchema)

    val actualChecksum = LastCheckpointInfo.getChecksums(
      LastCheckpointInfo.serializeToJson(spark, ci1, addChecksum = true))._2
    val ciWithCorrectChecksum = ci1.copy(checksum = Some(actualChecksum))

    for(ci <- Seq(ci1, ci2)) {
      val json = LastCheckpointInfo.serializeToJson(spark, ci, addChecksum = true)
      assert(LastCheckpointInfo.deserializeFromJson(json, validate = true)
        === ciWithCorrectChecksum)
      // The below assertion also validates that fields version/size/parts are in the beginning of
      // the json.
      assert(LastCheckpointInfo.serializeToJson(spark, ci, addChecksum = true) ===
        """{"version":1,"size":2,"parts":3,"sizeInBytes":20,"numOfAddFiles":2,""" +
          s""""checkpointSchema":${JsonUtils.toJson(checkpointSchema)},""" +
          """"checksum":"524d4e2226f3c3f923df4ee42dae347e"}""")
    }

    assert(LastCheckpointInfo.serializeToJson(spark, ci1, addChecksum = true)
      === LastCheckpointInfo.serializeToJson(spark, ci2, addChecksum = true))
  }

  /** A [[Checkpoint]] at `version`, with a root at `rootPath` and every supported action type. */
  private def sampleCheckpointAction(
      version: Long = 1L,
      rootPath: String = "metadata/root-abc.parquet",
      rootSizeInBytes: Long = 4096L,
      protocol: Protocol = Protocol(minReaderVersion = 3, minWriterVersion = 7)
        .withFeature(AdaptiveMetadataTableFeature)): Checkpoint = Checkpoint(
    version = version,
    contentRoot = ContentRoot(path = rootPath, sizeInBytes = rootSizeInBytes, version = version),
    protocol = protocol,
    metaData = Metadata(id = "metadata-id", name = "t"),
    domainMetadata = Seq(
      DomainMetadata(domain = "user.tag", configuration = """{"k":"v"}""", removed = false),
      DomainMetadata(domain = "user.other", configuration = "{}", removed = false)),
    txns = Seq(
      SetTransaction(appId = "app-1", version = 7L, lastUpdated = Some(100L)),
      SetTransaction(appId = "app-2", version = 8L, lastUpdated = None)),
    sidecars = Seq(
      SidecarFile(
        path = "domain-metadata.parquet",
        sizeInBytes = 1024L,
        modificationTime = 100L,
        `type` = Some(SidecarType.Type.DomainMetadata)),
      SidecarFile(
        path = "transactions.parquet",
        sizeInBytes = 2048L,
        modificationTime = 200L,
        `type` = Some(SidecarType.Type.Txn))))

  private def sampleAMTCheckpoint(
      version: Long = 1L,
      leaves: Seq[DataManifestEntry] =
        Seq(sampleLeaf("metadata/leaf-1.parquet"))): LastAMTCheckpoint =
    LastAMTCheckpoint(
      manifestCommitVersion = version,
      checkpoint = Some(sampleCheckpointAction(version)),
      leaves = Some(leaves))

  /**
   * A leaf pointer carrying `recordCount` entries and occupying `sizeInBytes` on disk. Every
   * optional field is populated with a distinct non-empty value so the round-trip tests actually
   * exercise their serialization -- in particular the byte-array fields (`key_metadata`,
   * `deleted_positions`, `replaced_positions`, `dv`) whose JSON encoding must preserve the bytes.
   */
  private def sampleLeaf(
      location: String,
      recordCount: Long = 1L,
      sizeInBytes: Long = 1024L): DataManifestEntry = DataManifestEntry(
    location = location,
    file_format = AMTSingleAction.FileFormatParquet,
    tracking = Tracking(
      status = Tracking.Status.Added,
      snapshot_id = Some(11L),
      modified_snapshot_id = Some(12L),
      sequence_number = Some(13L),
      file_sequence_number = Some(14L),
      first_row_id = Some(15L),
      deleted_positions = Some(Array[Byte](1, 2, 3)),
      replaced_positions = Some(Array[Byte](4, 5))),
    record_count = recordCount,
    file_size_in_bytes = sizeInBytes,
    manifest_info = ManifestInfo(
      format_version = AMTSingleAction.FormatVersionV4,
      added_files_count = recordCount.toInt,
      existing_files_count = 2,
      deleted_files_count = 3,
      replaced_files_count = 4,
      modified_files_count = 5,
      added_rows_count = 100L,
      existing_rows_count = 200L,
      deleted_rows_count = 300L,
      replaced_rows_count = 400L,
      modified_rows_count = 500L,
      min_sequence_number = 7L,
      dv = Some(Array[Byte](9, 8, 7))),
    partition = Some(Map("part_col" -> "part_val")),
    spec_id = Some(1),
    content_stats = Some("""{"minValues":{"col-1":1}}"""),
    key_metadata = Some(Array[Byte](16, 17, 18)),
    split_offsets = Some(Seq(0L, 128L, 256L)))

  private val amtBinaryFieldPaths = Seq(
    "/key_metadata",
    "/tracking/deleted_positions",
    "/tracking/replaced_positions",
    "/manifest_info/dv")

  /** Replaces one binary field while preserving all other leaf metadata. */
  private def withAMTBinaryValue(
      leaf: DataManifestEntry,
      fieldPath: String,
      value: Option[Array[Byte]]): DataManifestEntry = fieldPath match {
    case "/key_metadata" => leaf.copy(key_metadata = value)
    case "/tracking/deleted_positions" =>
      leaf.copy(tracking = leaf.tracking.copy(deleted_positions = value))
    case "/tracking/replaced_positions" =>
      leaf.copy(tracking = leaf.tracking.copy(replaced_positions = value))
    case "/manifest_info/dv" => leaf.copy(manifest_info = leaf.manifest_info.copy(dv = value))
    case other => fail(s"Unknown AMT binary field: $other")
  }

  /** Builds a sample leaf with the same value in all four binary fields. */
  private def sampleLeafWithBinaryValue(value: Option[Array[Byte]]): DataManifestEntry = {
    amtBinaryFieldPaths.foldLeft(sampleLeaf("metadata/leaf.parquet")) {
      (entry, path) => withAMTBinaryValue(entry, path, value)
    }
  }

  /** Builds a checkpoint hint with enough metadata to verify that fallback only drops leaves. */
  private def sampleAMTCheckpointInfo(leaves: Seq[DataManifestEntry]): LastCheckpointInfo =
    LastCheckpointInfo(
      version = 1,
      size = -1,
      parts = Some(leaves.size),
      sizeInBytes = Some(leaves.map(_.file_size_in_bytes).sum),
      numOfAddFiles = None,
      checkpointSchema = None,
      checkpointType = Some(LastCheckpointInfo.CheckpointType.AMT),
      amtCheckpoint = Some(sampleAMTCheckpoint(leaves = leaves)))

  /** Replaces a JSON field addressed by a pointer, including fields nested inside a leaf. */
  private def setJsonValue(root: JsonNode, path: String, value: JsonNode): Unit = {
    val separator = path.lastIndexOf('/')
    root.at(path.substring(0, separator)).asInstanceOf[ObjectNode]
      .set[JsonNode](path.substring(separator + 1), value)
  }

  private def sampleAMTWriteResult(
      contentRootVersion: Long = 1L,
      leaves: Seq[DataManifestEntry] = Seq(sampleLeaf("metadata/leaf-1.parquet"))): AMTWriteResult =
    AMTWriteResult(
      contentRootVersion = contentRootVersion,
      checkpoint = sampleCheckpointAction(contentRootVersion),
      rootInfo = new AMTRootInfo(leaves, cachedRootRows = None),
      includeActionsInCommitJson = true,
      amtWriteMetrics = sampleAMTWriteMetrics)

  private val sampleAMTWriteMetrics = SingleAMTWriteMetrics(
    trigger = "TEST",
    incremental = false,
    materializeDurationMs = 0L,
    contentRootSizeInBytes = 0L,
    checkpointSizeInBytes = 0L,
    numLeaves = 0L,
    numLiveDataEntries = 0L,
    numTombstoneDataEntries = 0L,
    numSetTransactions = 0L,
    numDomainMetadata = 0L)

  /** Reads `_last_checkpoint` back as raw json. */
  private def readLastCheckpointFileAsJson(log: DeltaLog): String = {
    val fs = log.LAST_CHECKPOINT.getFileSystem(log.newDeltaHadoopConf())
    val is = fs.open(log.LAST_CHECKPOINT)
    try {
      IOUtils.toString(is, "UTF-8")
    } finally {
      is.close()
    }
  }

  ////////////////////////////////////////
  // writeLastCheckpointFileForAMT
  ////////////////////////////////////////

  test("writeLastCheckpointFileForAMT - writes an AMT-format _last_checkpoint") {
    withTempDir { dir =>
      spark.range(10).write.format("delta").save(dir.getAbsolutePath)
      val log = DeltaLog.forTable(spark, dir)
      val writeResult = sampleAMTWriteResult(contentRootVersion = 3)

      log.writeLastCheckpointFileForAMT(manifestCommitVersion = 4, writeResult)

      val info = log.readLastCheckpointFile().getOrElse(
        fail("writeLastCheckpointFileForAMT must produce a readable _last_checkpoint."))
      // The pointer describes the manifest tree's content-root version, and records the leaf count
      // in `parts`.
      assert(info.version == 3)
      assert(info.parts == Some(writeResult.leaves.size))
      // `size` (action count) and `numOfAddFiles` are intentionally unavailable for AMT.
      assert(info.size == -1)
      assert(info.numOfAddFiles.isEmpty)
      // The embedded Checkpoint action survives the round trip, so a cold reader can locate the
      // root manifest without reading the commit json.
      val amt = info.amtCheckpoint.getOrElse(fail("The written info must carry an amtCheckpoint."))
      assert(amt.checkpoint == Some(writeResult.checkpoint))
      assert(amt.manifestCommitVersion == 4)
      assert(amt.checkpoint.map(_.contentRoot.path) == Some("metadata/root-abc.parquet"))
      AMTLeafComparisons.assertLeavesEqual(amt.leaves.get, writeResult.leaves)
    }
  }

  test("writeLastCheckpointFileForAMT - records the leaf count") {
    withTempDir { dir =>
      spark.range(10).write.format("delta").save(dir.getAbsolutePath)
      val log = DeltaLog.forTable(spark, dir)
      val leaves = Seq(sampleLeaf("metadata/leaf-1.parquet"), sampleLeaf("metadata/leaf-2.parquet"))
      log.writeLastCheckpointFileForAMT(
        manifestCommitVersion = 4, sampleAMTWriteResult(contentRootVersion = 3, leaves = leaves))

      val info = log.readLastCheckpointFile().get
      assert(info.parts == Some(2), "`parts` carries the number of leaves for an AMT checkpoint.")
      assert(info.version == 3, "`version` carries the content root version.")
      assert(info.amtCheckpoint.map(_.manifestCommitVersion) == Some(4L))
    }
  }

  test("writeLastCheckpointFileForAMT - overwrites the previous pointer") {
    withTempDir { dir =>
      spark.range(10).write.format("delta").save(dir.getAbsolutePath)
      val log = DeltaLog.forTable(spark, dir)

      log.writeLastCheckpointFileForAMT(
        manifestCommitVersion = 4, sampleAMTWriteResult(contentRootVersion = 3))
      assert(log.readLastCheckpointFile().map(_.version) == Some(3L))

      // A later manifest commit replaces the pointer wholesale: `_last_checkpoint` names only the
      // latest checkpoint, so the newer content root must win.
      val newer = AMTWriteResult(
        contentRootVersion = 5,
        checkpoint = sampleCheckpointAction(version = 5, rootPath = "metadata/root-def.parquet"),
        rootInfo = new AMTRootInfo(
          leaves = Seq(sampleLeaf("metadata/leaf-9.parquet")),
          cachedRootRows = None),
        includeActionsInCommitJson = true,
        amtWriteMetrics = sampleAMTWriteMetrics)
      log.writeLastCheckpointFileForAMT(manifestCommitVersion = 6, newer)

      val info = log.readLastCheckpointFile().get
      assert(info.version == 5)
      assert(info.amtCheckpoint.flatMap(_.checkpoint).map(_.contentRoot.path)
        == Some("metadata/root-def.parquet"))
      assert(info.amtCheckpoint.map(_.manifestCommitVersion) == Some(6))
    }
  }

  test("writeLastCheckpointFileForAMT - honors the checksum config") {
    withTempDir { dir =>
      spark.range(10).write.format("delta").save(dir.getAbsolutePath)
      val log = DeltaLog.forTable(spark, dir)
      val writeResult = sampleAMTWriteResult(contentRootVersion = 1)

      withSQLConf(DeltaSQLConf.LAST_CHECKPOINT_CHECKSUM_ENABLED.key -> "true") {
        log.writeLastCheckpointFileForAMT(manifestCommitVersion = 1, writeResult)
        assert(readLastCheckpointFileAsJson(log).contains("checksum"))
      }

      withSQLConf(DeltaSQLConf.LAST_CHECKPOINT_CHECKSUM_ENABLED.key -> "false") {
        log.writeLastCheckpointFileForAMT(manifestCommitVersion = 1, writeResult)
        assert(!readLastCheckpointFileAsJson(log).contains("checksum"))
      }
    }
  }

  test("LastCheckpointInfo - amtCheckpoint serialize/deserialize round-trip") {
    val ci = LastCheckpointInfo(version = 1, size = -1, parts = None, sizeInBytes = None,
      numOfAddFiles = None, checkpointSchema = None,
      checkpointType = Some(LastCheckpointInfo.CheckpointType.AMT),
      amtCheckpoint = Some(sampleAMTCheckpoint()))
    val json = LastCheckpointInfo.serializeToJson(spark, ci, addChecksum = true)
    val checkpointJson = JsonUtils.mapper.readTree(json).path("amtCheckpoint").path("checkpoint")
    assert(checkpointJson.isArray)
    val deserialized = LastCheckpointInfo.deserializeFromJson(json, validate = true)
    val amt = deserialized.amtCheckpoint.getOrElse(fail("round-trip dropped the amtCheckpoint."))
    val expectedAmt = ci.amtCheckpoint.get
    assert(amt.manifestCommitVersion == expectedAmt.manifestCommitVersion)
    assert(amt.checkpoint == expectedAmt.checkpoint) // Checkpoint carries no Array[Byte] fields.
    AMTLeafComparisons.assertLeavesEqual(amt.leaves.get, expectedAmt.leaves.get)
    assert(deserialized.checkpointType == Some(LastCheckpointInfo.CheckpointType.AMT))
    // Compare the rest non-array fields by `==`.
    assert(deserialized.copy(amtCheckpoint = None, checkpointType = None, checksum = None)
      == ci.copy(amtCheckpoint = None, checkpointType = None))
  }

  for {
    writePolicy <- VALUES.toSeq.sorted
    readPolicy <- VALUES.toSeq.sorted
    addChecksum <- Seq(false, true)
  } {
    test("AMT binary JSON round trip " +
        s"(writePolicy=$writePolicy, readPolicy=$readPolicy, checksum=$addChecksum)") {
      val originalBytes = Array[Byte](1, 2, 3) ++ Array.fill[Byte](4096)(0)
      val leaf = sampleLeafWithBinaryValue(Some(originalBytes))
      val info = sampleAMTCheckpointInfo(Seq(leaf))
      val json = withSQLConf(DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY.key -> writePolicy) {
        val encodedBytes = AMTBinaryJsonCodec.encode(encodeOptions(spark), originalBytes).getOrElse(
          fail("AMTBinaryJsonCodec.encode should not fail."))
        assert(encodedBytes.startsWith("1:"))
        val jsonStr = LastCheckpointInfo.serializeToJson(spark, info, addChecksum)
        val root = JsonUtils.mapper.readTree(jsonStr)
        val leafJson = root.at("/amtCheckpoint/leaves/0")
        amtBinaryFieldPaths.foreach { path =>
          assert(encodedBytes == leafJson.at(path).asText())
        }
        jsonStr
      }
      // Read with both matching and different local write policies.
      withSQLConf(DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY.key -> readPolicy) {
        val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
        AMTLeafComparisons.assertLeavesEqual(decoded.amtCheckpoint.get.leaves.get, Seq(leaf))
        assert(decoded.checksum.isDefined == addChecksum)
      }
    }
  }

  test("AMT Z85 encoding is isolated from ordinary action JSON") {
    val originalBytes = Array[Byte](1, 2, 3, 0)
    val sample = sampleLeafWithBinaryValue(Some(originalBytes))
    val leaf = sample.copy(
      tracking = sample.tracking.copy(file_sequence_number = sample.tracking.sequence_number))
    val base64EncodedStr = Base64.getEncoder.encodeToString(originalBytes)

    def assertOrdinaryJsonUsesBase64(): Unit = {
      val json = JsonUtils.toJson(leaf)
      for (actionJson <- Seq(json, JsonUtils.toJson(leaf.wrap))) {
        val root = JsonUtils.mapper.readTree(actionJson)
        amtBinaryFieldPaths.foreach { path =>
          assert(root.at(path).asText() == base64EncodedStr)
        }
      }
      val decoded = JsonUtils.fromJson[DataManifestEntry](json)
      AMTLeafComparisons.assertLeavesEqual(Seq(decoded), Seq(leaf))
    }

    // Interleaved use must preserve the encoding selected by each mapper.
    assertOrdinaryJsonUsesBase64()
    withSQLConf(DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY.key -> DISABLED) {
      val json = LastCheckpointInfo.serializeToJson(
        spark, sampleAMTCheckpointInfo(Seq(leaf)), addChecksum = true)
      val leafJson = JsonUtils.mapper.readTree(json).at("/amtCheckpoint/leaves/0")
      val encodedStr = AMTBinaryJsonCodec.encode(encodeOptions(spark), originalBytes).toOption.get
      assert(encodedStr != base64EncodedStr)
      amtBinaryFieldPaths.foreach { path =>
        assert(leafJson.at(path).asText() == encodedStr)
      }
      val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
      AMTLeafComparisons.assertLeavesEqual(decoded.amtCheckpoint.get.leaves.get, Seq(leaf))
    }
    assertOrdinaryJsonUsesBase64()
  }

  test("AMT binary JSON uses the caller's settings even when a different session is active") {
    val originalBytes = new Array[Byte](4096)
    val leaf = sampleLeafWithBinaryValue(Some(originalBytes))
    val info = sampleAMTCheckpointInfo(Seq(leaf))
    val caller = spark.newSession()
    val formatVersion = DeltaSQLConf.AMT_BINARY_JSON_FORMAT_VERSION.key
    val compressionPolicy = DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY.key
    caller.conf.set(formatVersion, "1")
    caller.conf.set(compressionPolicy, IF_BENEFICIAL)

    withSQLConf(formatVersion -> "1", compressionPolicy -> DISABLED) {
      val raw = AMTBinaryJsonCodec.encode(encodeOptions(spark), originalBytes).toOption.get
      val compressed = AMTBinaryJsonCodec.encode(encodeOptions(caller), originalBytes).toOption.get
      assert(raw != compressed)
      for ((session, expectedEncodedStr) <- Seq(caller -> compressed, spark -> raw,
          caller -> compressed)) {
        val json = spark.withActive {
          LastCheckpointInfo.serializeToJson(session, info, addChecksum = true)
        }
        val leafJson = JsonUtils.mapper.readTree(json).at("/amtCheckpoint/leaves/0")
        amtBinaryFieldPaths.foreach { path =>
          assert(leafJson.at(path).asText() == expectedEncodedStr)
        }
        val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
        AMTLeafComparisons.assertLeavesEqual(decoded.amtCheckpoint.get.leaves.get, Seq(leaf))
      }
    }
  }

  test("AMT binary JSON only writes leaves for Dev tables") {
    val leaf = sampleLeaf("metadata/leaf.parquet")
    val baseProtocol = Protocol(minReaderVersion = 3, minWriterVersion = 7)
    val checkpoints = Seq(
      sampleCheckpointAction() -> true,
      sampleCheckpointAction(
        protocol = baseProtocol.withFeature(AdaptiveMetadataPreviewTableFeature)) -> false,
      sampleCheckpointAction(protocol = baseProtocol) -> false)

    for ((checkpoint, writesLeaves) <- checkpoints; addChecksum <- Seq(false, true)) {
      val info = Checkpoints.buildLastCheckpointInfoForAMT(
        manifestCommitVersion = 2,
        contentRootVersion = 1,
        checkpoint = checkpoint,
        leaves = Seq(leaf))
      assert(info.amtCheckpoint.get.leaves.isDefined == writesLeaves)
      assert(info.parts.contains(1))
      assert(info.sizeInBytes.contains(
        checkpoint.contentRoot.sizeInBytes + leaf.file_size_in_bytes))
      val json = LastCheckpointInfo.serializeToJson(spark, info, addChecksum)
      val amtNode = JsonUtils.mapper.readTree(json).path("amtCheckpoint")
      assert(amtNode.has("leaves") == writesLeaves)

      val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
      val expected = info.copy(amtCheckpoint = info.amtCheckpoint.map(
        _.copy(leaves = None)))
      assert(decoded.copy(checksum = None,
        amtCheckpoint = decoded.amtCheckpoint.map(_.copy(leaves = None))) == expected)
      assert(decoded.checksum.isDefined == addChecksum)
      if (writesLeaves) {
        AMTLeafComparisons.assertLeavesEqual(decoded.amtCheckpoint.get.leaves.get, Seq(leaf))
      } else {
        assert(decoded.amtCheckpoint.get.leaves.isEmpty)
      }
    }
  }

  test("AMT binary JSON discards legacy Base64 key metadata that also decodes as Z85") {
    val ambiguousValue = "0rrMe000000000000000"
    val metadata = Base64.getDecoder.decode(ambiguousValue)
    val leaf = sampleLeafWithBinaryValue(None).copy(key_metadata = Some(metadata))
    val info = sampleAMTCheckpointInfo(Seq(leaf))
    val json = JsonUtils.toJson(info)
    assert(JsonUtils.mapper.readTree(json).at("/amtCheckpoint/leaves/0/key_metadata").asText() ==
      ambiguousValue)
    val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
    assert(decoded == info.copy(amtCheckpoint = info.amtCheckpoint.map(_.copy(leaves = None))))
  }

  test("AMT binary JSON discards legacy Base64 bitmap leaves") {
    for {
      positions <- Seq(Seq.empty[Int], Seq(1, 3, 257))
      fieldPath <- amtBinaryFieldPaths.filterNot(_ == "/key_metadata")
      addChecksum <- Seq(false, true)
    } {
      val bitmapBytes = ManifestBitmap.fromPositions(positions).serializeAsByteArray()
      val leaf = withAMTBinaryValue(sampleLeafWithBinaryValue(None), fieldPath, Some(bitmapBytes))
      val info = sampleAMTCheckpointInfo(Seq(leaf))
      // The default mapper reproduces legacy writers' Base64 encoding.
      val root = JsonUtils.mapper.readTree(JsonUtils.toJson(info)).asInstanceOf[ObjectNode]
      assert(root.at(s"/amtCheckpoint/leaves/0$fieldPath").asText() ==
        Base64.getEncoder.encodeToString(bitmapBytes))
      if (addChecksum) root.put("checksum", LastCheckpointInfo.treeNodeToChecksum(root))

      val usageRecords = Log4jUsageLogger.track {
        val decoded = LastCheckpointInfo.deserializeFromJson(root.toString, validate = true)
        val expected = info.copy(amtCheckpoint = info.amtCheckpoint.map(_.copy(leaves = None)))
        assert(decoded.copy(checksum = None) == expected)
        assert(decoded.checksum.isDefined == addChecksum)
      }
      assert(usageRecords.count(_.tags.get("opType").contains(
        AMTUsageLogs.LAST_CHECKPOINT_LEAVES_DISCARDED_MALFORMED_INPUT)) == 1)
    }
  }

  test("AMT binary JSON preserves absent, null, and empty binary fields") {
    for (value <- Seq(None, Some(Array.emptyByteArray))) {
      val leaf = sampleLeafWithBinaryValue(value)
      val json = LastCheckpointInfo.serializeToJson(
        spark, sampleAMTCheckpointInfo(Seq(leaf)), addChecksum = false)
      val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
      AMTLeafComparisons.assertLeavesEqual(decoded.amtCheckpoint.get.leaves.get, Seq(leaf))

      val root = JsonUtils.mapper.readTree(json)
      amtBinaryFieldPaths.foreach { path =>
        val field = root.at(s"/amtCheckpoint/leaves/0$path")
        if (value.isEmpty) assert(field.isMissingNode) else assert(field.asText() == "1:00000")
      }
      if (value.isEmpty) {
        amtBinaryFieldPaths.foreach { path =>
          setJsonValue(root, s"/amtCheckpoint/leaves/0$path", NullNode.getInstance())
        }
        val withNulls = LastCheckpointInfo.deserializeFromJson(root.toString, validate = true)
        AMTLeafComparisons.assertLeavesEqual(withNulls.amtCheckpoint.get.leaves.get, Seq(leaf))
      }
    }
  }

  for (fieldPath <- amtBinaryFieldPaths) {
    test(s"AMT binary JSON omits all leaves when $fieldPath exceeds the payload limit") {
      val oversizedBytes = new Array[Byte](MAX_PAYLOAD_BYTES + 1)
      val oversizedLeaf = withAMTBinaryValue(
        sampleLeaf("metadata/oversized.parquet"), fieldPath, Some(oversizedBytes))
      val info = sampleAMTCheckpointInfo(
        Seq(
          sampleLeaf("metadata/first.parquet"),
          oversizedLeaf,
          sampleLeaf("metadata/last.parquet"))
      )
      withSQLConf(DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY.key -> DISABLED) {
        for (addChecksum <- Seq(false, true)) {
          val usageRecords = Log4jUsageLogger.track {
            val json = LastCheckpointInfo.serializeToJson(spark, info, addChecksum)
            assert(JsonUtils.mapper.readTree(json).at("/amtCheckpoint/leaves").isMissingNode)
            val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
            val expected = info.copy(amtCheckpoint = info.amtCheckpoint.map(_.copy(leaves = None)))
            assert(decoded.copy(checksum = None) == expected)
            assert(decoded.checksum.isDefined == addChecksum)
          }
          val events = usageRecords.filter(_.tags.get("opType").contains(
            AMTUsageLogs.LAST_CHECKPOINT_LEAVES_OMITTED_PAYLOAD_TOO_LARGE))
          assert(events.size == 1)
          assert(JsonUtils.mapper.readTree(events.head.blob).path("reason").asText() ==
            s"AMT binary payload has ${oversizedBytes.length} stored bytes, exceeding " +
              s"the maximum of $MAX_PAYLOAD_BYTES")
        }
      }
    }

    test(s"AMT binary JSON discards all leaves when $fieldPath is malformed") {
      val info = sampleAMTCheckpointInfo(Seq(
        sampleLeaf("metadata/first.parquet"),
        sampleLeaf("metadata/bad.parquet"),
        sampleLeaf("metadata/last.parquet")))
      val json = LastCheckpointInfo.serializeToJson(spark, info, addChecksum = false)
      val malformedValues = Seq(
        TextNode.valueOf(""),
        TextNode.valueOf("0rr91"),
        TextNode.valueOf("1:"),
        TextNode.valueOf("1:~~~~~"),
        // V1 declares ten payload bytes but only two bytes follow the header.
        TextNode.valueOf("1:" + Base85Codec.encodeBytes(Array[Byte](0, 10))),
        // V1 declares a one-byte compressed payload that is not a ZSTD frame.
        TextNode.valueOf("1:" + Base85Codec.encodeBytes(Array[Byte](-1, -1, 0))),
        TextNode.valueOf("2:00000"),
        TextNode.valueOf("255:00000"),
        IntNode.valueOf(42))
      for (value <- malformedValues; addChecksum <- Seq(false, true)) {
        val root = JsonUtils.mapper.readTree(json).asInstanceOf[ObjectNode]
        setJsonValue(root, s"/amtCheckpoint/leaves/1$fieldPath", value)
        if (addChecksum) {
          root.put("checksum", LastCheckpointInfo.treeNodeToChecksum(root))
        }
        val usageRecords = Log4jUsageLogger.track {
          val decoded = LastCheckpointInfo.deserializeFromJson(root.toString, validate = true)
          val expected = info.copy(amtCheckpoint = info.amtCheckpoint.map(_.copy(leaves = None)))
          assert(decoded.copy(checksum = None) == expected)
          assert(decoded.checksum.isDefined == addChecksum)
        }
        val events = usageRecords.filter(_.tags.get("opType").contains(
          AMTUsageLogs.LAST_CHECKPOINT_LEAVES_DISCARDED_MALFORMED_INPUT))
        assert(events.size == 1)
        assert(JsonUtils.mapper.readTree(events.head.blob).path("reason").asText()
          .startsWith("Invalid AMT binary JSON value: "))
      }
    }
  }

  test("AMT binary JSON keeps large original payloads when compression fits the stored limit") {
    val originalBytes = new Array[Byte](MAX_PAYLOAD_BYTES + 1)
    val leaf = sampleLeaf("metadata/leaf.parquet").copy(key_metadata = Some(originalBytes))
    withSQLConf(DeltaSQLConf.AMT_BINARY_JSON_COMPRESSION_POLICY.key -> IF_BENEFICIAL) {
      val json = LastCheckpointInfo.serializeToJson(
        spark, sampleAMTCheckpointInfo(Seq(leaf)), addChecksum = true)
      val decoded = LastCheckpointInfo.deserializeFromJson(json, validate = true)
      AMTLeafComparisons.assertLeavesEqual(decoded.amtCheckpoint.get.leaves.get, Seq(leaf))
    }
  }

  test("AMT binary fallback does not bypass checksum validation") {
    val info = sampleAMTCheckpointInfo(Seq(sampleLeaf("metadata/leaf.parquet")))
    val root = JsonUtils.mapper.readTree(
      LastCheckpointInfo.serializeToJson(spark, info, addChecksum = true)).asInstanceOf[ObjectNode]
    setJsonValue(root, "/amtCheckpoint/leaves/0/key_metadata", TextNode.valueOf("~~~~~"))
    val error = intercept[IllegalStateException] {
      LastCheckpointInfo.deserializeFromJson(root.toString, validate = true)
    }
    assert(error.getMessage.contains("Checksum validation failed"))

    // With validation disabled, the malformed binary value can be discarded.
    val decoded = LastCheckpointInfo.deserializeFromJson(root.toString, validate = false)
    assert(decoded.amtCheckpoint.get.leaves.isEmpty)
  }

  test("AMT binary fallback preserves errors in other fields") {
    val info = sampleAMTCheckpointInfo(Seq(sampleLeaf("metadata/leaf.parquet")))
    val root = JsonUtils.mapper.readTree(
      LastCheckpointInfo.serializeToJson(spark, info, addChecksum = false)).asInstanceOf[ObjectNode]
    setJsonValue(root, "/amtCheckpoint/leaves/0/key_metadata", TextNode.valueOf("~~~~~"))
    val amtNode = root.path("amtCheckpoint").asInstanceOf[ObjectNode]
    // Put the invalid version after leaves so decoding reaches the binary fallback first.
    amtNode.remove("manifestCommitVersion")
    amtNode.put("manifestCommitVersion", "invalid")
    val usageRecords = Log4jUsageLogger.track {
      val error = intercept[JsonMappingException] {
        LastCheckpointInfo.deserializeFromJson(root.toString, validate = false)
      }
      assert(!error.isInstanceOf[MalformedInputException])
      assert(error.getPath.size() == 2)
      assert(error.getPath.get(0).getFieldName == "amtCheckpoint")
      assert(error.getPath.get(1).getFieldName == "manifestCommitVersion")
    }
    assert(usageRecords.count(_.tags.get("opType").contains(
      AMTUsageLogs.LAST_CHECKPOINT_LEAVES_DISCARDED_MALFORMED_INPUT)) == 1)
  }

  test("LastCheckpointInfo - checkpointType serializes as a bare string") {
    val ci = LastCheckpointInfo(version = 1, size = -1, parts = None, sizeInBytes = None,
      numOfAddFiles = None, checkpointSchema = None,
      checkpointType = Some(LastCheckpointInfo.CheckpointType.AMT),
      amtCheckpoint = Some(sampleAMTCheckpoint()))
    val json = LastCheckpointInfo.serializeToJson(spark, ci, addChecksum = false)
    // The type must land as its bare `name`, not as a nested `{"name":...}` object. Jackson would
    // bean-serialize the sealed type without `@JsonValue`, which also changes the checksum shape
    // (one `"checkpointType"` entry instead of a `"checkpointType"+"name"` entry) and breaks
    // deserialization.
    assert(json.contains(s""""checkpointType":"${LastCheckpointInfo.CheckpointType.AMT.name}""""),
      s"Expected a bare-string checkpointType in: $json")
    assert(!json.contains(""""checkpointType":{"""),
      s"checkpointType must not serialize as an object: $json")

    // And it deserializes back to the same singleton, with the checksum validating over it.
    val withChecksum = LastCheckpointInfo.serializeToJson(spark, ci, addChecksum = true)
    val deserialized = LastCheckpointInfo.deserializeFromJson(withChecksum, validate = true)
    assert(deserialized.checkpointType == Some(LastCheckpointInfo.CheckpointType.AMT))
  }

  test("LastCheckpointInfo - an unknown checkpointType decodes to UNKNOWN") {
    val ci = LastCheckpointInfo(version = 1, size = -1, parts = None, sizeInBytes = None,
      numOfAddFiles = None, checkpointSchema = None,
      checkpointType = Some(LastCheckpointInfo.CheckpointType.UNKNOWN),
      amtCheckpoint = Some(sampleAMTCheckpoint()))
    val json = LastCheckpointInfo.serializeToJson(spark, ci, addChecksum = false)
    val forged = json.replace(
      s""""checkpointType":"${LastCheckpointInfo.CheckpointType.UNKNOWN.name}"""",
      """"checkpointType":"SomeFutureTree"""")
    val deserialized = LastCheckpointInfo.deserializeFromJson(forged, validate = false)
    assert(deserialized.checkpointType == Some(LastCheckpointInfo.CheckpointType.UNKNOWN),
      s"An unrecognized checkpointType must decode to UNKNOWN, got ${deserialized.checkpointType}.")
    // The amtCheckpoint alongside the unknown type must still be decoded, not dropped.
    val amt = deserialized.amtCheckpoint.getOrElse(
      fail("The amtCheckpoint must survive an unknown checkpointType."))
    assert(amt.manifestCommitVersion == ci.amtCheckpoint.get.manifestCommitVersion)
    assert(amt.checkpoint == ci.amtCheckpoint.get.checkpoint)
    AMTLeafComparisons.assertLeavesEqual(amt.leaves.get, ci.amtCheckpoint.get.leaves.get)
  }

  test("LastCheckpointInfo - json with duplicate keys should fail") {
    val jsonString =
      """{"version":1,"size":3,"parts":3,"checksum":"d84a0aa11c93304d57feca6acaceb7fb","size":2}"""
    intercept[MismatchedInputException] {
      LastCheckpointInfo.deserializeFromJson(jsonString, validate = true)
    }
    // Deserialization shouldn't fail when validate is false and the last `size` overrides the
    // previous size.
    assert(LastCheckpointInfo.deserializeFromJson(jsonString, validate = false).size === 2)
  }

  test("LastCheckpointInfo - test checksum is written only when config is enabled") {
    withTempDir { dir =>
      spark.range(10).write.format("delta").save(dir.getAbsolutePath)
      val log = DeltaLog.forTable(spark, dir)

      withSQLConf(DeltaSQLConf.LAST_CHECKPOINT_CHECKSUM_ENABLED.key -> "true") {
        DeltaLog.forTable(spark, dir).checkpoint()
        assert(readLastCheckpointFileAsJson(log).contains("checksum"))
      }

      spark.range(10).write.mode("append").format("delta").save(dir.getAbsolutePath)
      withSQLConf(DeltaSQLConf.LAST_CHECKPOINT_CHECKSUM_ENABLED.key -> "false") {
        DeltaLog.forTable(spark, dir).checkpoint()
        assert(!readLastCheckpointFileAsJson(log).contains("checksum"))
      }
    }
  }

  test("Suppress optional fields in _last_checkpoint") {
    val expectedStr = """{"version":1,"size":2,"parts":3}"""
    val info = LastCheckpointInfo(
      version = 1, size = 2, parts = Some(3), sizeInBytes = Some(20), numOfAddFiles = Some(2),
      checkpointSchema = Some(new StructType().add("c1", IntegerType, nullable = false)))
    val serializedJson = LastCheckpointInfo.serializeToJson(
      spark, info, addChecksum = true, suppressOptionalFields = true)
    assert(serializedJson === expectedStr)

    val expectedStrNoPart = """{"version":1,"size":2}"""
    val serializedJsonNoPart = LastCheckpointInfo.serializeToJson(
      spark, info.copy(parts = None), addChecksum = true, suppressOptionalFields = true)
    assert(serializedJsonNoPart === expectedStrNoPart)
  }

  test("read and write _last_checkpoint with optional fields suppressed") {
    withTempDir { dir =>
      withSQLConf(DeltaSQLConf.SUPPRESS_OPTIONAL_LAST_CHECKPOINT_FIELDS.key -> "true") {
        // Create a Delta table with a checkpoint.
        spark.range(10).write.format("delta").save(dir.getAbsolutePath)
        DeltaLog.forTable(spark, dir).checkpoint()
        DeltaLog.clearCache()

        val log = DeltaLog.forTable(spark, dir)
        val metadata = log.readLastCheckpointFile().get
        val trimmed = metadata.productIterator.drop(3).forall {
          case o: Option[_] => o.isEmpty
        }
        assert(trimmed, s"Unexpected fields in _last_checkpoint: $metadata")
      }
    }
  }

}
