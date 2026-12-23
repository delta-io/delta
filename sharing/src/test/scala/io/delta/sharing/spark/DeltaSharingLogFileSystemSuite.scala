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

package io.delta.sharing.spark

import java.nio.charset.StandardCharsets.UTF_8
import java.util.{Collections, Optional}

import org.apache.spark.sql.delta.{DeltaIllegalStateException, DeltaUnsupportedOperationException}
import org.apache.spark.sql.delta.DeltaTestUtils.collectUsageLogs
import org.apache.spark.sql.delta.actions.{AddFile, Metadata, Protocol}
import org.apache.spark.sql.delta.coordinatedcommits.{
  DeltaSharingSyntheticLogCommitCoordinatorProvider,
  InMemoryCommitCoordinator
}
import io.delta.storage.commit.{CommitCoordinatorClient, TableDescriptor}
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path, RawLocalFileSystem}

import org.apache.spark.{SharedSparkContext, SparkEnv, SparkFunSuite}
import org.apache.spark.sql.delta.SyntheticLogTestUtils.withSyntheticLogCoordinatorConf
import org.apache.spark.sql.delta.sharing.DeltaSharingTestSparkUtils
import org.apache.spark.storage.{BlockId, StorageLevel}

class DeltaSharingLogFileSystemSuite extends SparkFunSuite with SharedSparkContext {
  import DeltaSharingLogFileSystem._

  var hadoopConf: Configuration = new Configuration

  var path: Path = null
  var fs: FileSystem = null
  override def beforeAll(): Unit = {
    super.beforeAll()
    conf.set(
      s"spark.hadoop.fs.${DeltaSharingLogFileSystem.SCHEME}.impl",
      classOf[DeltaSharingLogFileSystem].getName
    )
    sc.hadoopConfiguration.setIfUnset(
      s"fs.${DeltaSharingLogFileSystem.SCHEME}.impl",
      classOf[DeltaSharingLogFileSystem].getName)
    hadoopConf = DeltaSharingTestSparkUtils.getHadoopConf(conf)

    path = encode(table1)
    fs = path.getFileSystem(hadoopConf)
  }

  // constants for testing.
  private val table1 = "table1"
  private val table2 = "table2"

  private val ucTable = "system.lakeflow_pipeline_events_preview.pipeline_events"
  private val ucTablePath = s"uc-deltasharing://$ucTable#$ucTable"

  private def readerLogPath(readerId: String, customTablePath: String = ucTablePath): Path = {
    val readerPath = DeltaSharingUtils.getTablePathWithIdSuffix(customTablePath, readerId)
    new Path(encode(readerPath), "_delta_log")
  }


  test("encode and decode") {
    assert(decode(encode(table1)) == table1)
  }


  test("delta log block IDs are flat, bounded, and scoped to one log") {
      val logPaths = Seq(ucTablePath, s"${"a" * 64}.$ucTablePath").map { tablePath =>
        readerLogPath("20261117_005400_1234abcd", tablePath)
      }
      assert(s"test_${logPaths.last}/00000000000000000000.json".length > 255)
      val suffixes = Seq("listing", "00000000000000000000.json", "00000000000000000001.json",
        "00000000000000000001.json_status", "00000000000000000000.checkpoint.parquet",
        "00000000000000000000.checkpoint.0000000001.0000000002.parquet", "_last_checkpoint")
      val ids = logPaths.flatMap { logPath =>
        val prefix = getDeltaSharingLogBlockId(logPath.toString).name.stripSuffix("listing")
        assert(prefix.matches(s"${DELTA_SHARING_LOG_BLOCK_ID_PREFIX}[0-9a-f]{64}_"))
        suffixes.map { suffix =>
          val path = if (suffix == "listing") logPath else new Path(logPath, suffix)
          val id = getDeltaSharingLogBlockId(path.toString)
          assert(id == getDeltaSharingLogBlockId(path.toString))
          assert(id.name == prefix + suffix)
          assert(!id.name.contains("/"))
          assert(id.name.getBytes("UTF-8").length < 255)
          id
        }
      }
      assert(ids.distinct.size == ids.size)
  }

  test("file system should be cached") {
    assert(fs.isInstanceOf[DeltaSharingLogFileSystem])
    assert(fs eq path.getFileSystem(hadoopConf))

    assert(fs.getScheme == "delta-sharing-log")
    assert(fs.getWorkingDirectory == new Path("delta-sharing-log:/"))
  }

  test("unsupported functions") {
    intercept[UnsupportedOperationException] { fs.create(path) }
    intercept[UnsupportedOperationException] { fs.append(path) }
    intercept[UnsupportedOperationException] { fs.rename(path, new Path(path, "a")) }
    intercept[UnsupportedOperationException] { fs.delete(path, true) }
    intercept[UnsupportedOperationException] { fs.listStatusIterator(path) }
    intercept[UnsupportedOperationException] { fs.setWorkingDirectory(path) }
    intercept[UnsupportedOperationException] { fs.mkdirs(path) }
  }

  test("open works ok") {
    val content = "this is the content\nanother line\nthird line"
    SparkEnv.get.blockManager.putSingle[String](
      blockId = getDeltaSharingLogBlockId(path.toString),
      value = content,
      level = StorageLevel.MEMORY_AND_DISK_SER,
      tellMaster = true
    )
    assert(scala.io.Source.fromInputStream(fs.open(path)).mkString == content)
  }

  test("delta log cleanup selects only matching versions and log") {
      val logPath = readerLogPath("20261117_005400_1234abcd")
      val jsonPaths = (0 to 1).map(version => new Path(logPath, f"$version%020d.json"))
      val ids = jsonPaths.map(path => getDeltaSharingLogBlockId(path.toString))
      val listingId = getDeltaSharingLogBlockId(logPath.toString)
      val lastCheckpointId = getDeltaSharingLogBlockId(
        new Path(logPath, "_last_checkpoint").toString)
      val otherLog = readerLogPath("20261117_005401_5678abcd")
      val otherId = getDeltaSharingLogBlockId(
        new Path(otherLog, "00000000000000000000.json").toString)
      val blockManager = SparkEnv.get.blockManager

      try {
        (ids :+ otherId).foreach { id =>
          assert(blockManager.putSingle(id, "{}\n", StorageLevel.MEMORY_ONLY))
        }
        assert(blockManager.putIterator(listingId,
          jsonPaths.map(path => DeltaSharingLogFileStatus(path.toString, 3, 0)).iterator,
          StorageLevel.MEMORY_ONLY))

        tryToCleanUpPreviousBlocks(
          logPath.toString, maxVersion = 0, preserveProtocolAndMetadata = false)
        assert(listedNames(logPath) ==
          Seq(f"${0}%020d.checkpoint.parquet", f"${1}%020d.json", "_last_checkpoint"))
        assert(blockManager.getStatus(ids.head).isEmpty)
        assert(blockManager.getStatus(ids.last).isDefined)
        assert(blockManager.getStatus(otherId).isDefined)
        assert(blockManager.getStatus(listingId).isDefined)
        assert(blockManager.getStatus(lastCheckpointId).isDefined)

        tryToCleanUpDeltaLog(logPath.toString)
        Seq(ids.last, listingId, lastCheckpointId).foreach { id =>
          assert(blockManager.getStatus(id).isEmpty)
        }
        assert(blockManager.getStatus(otherId).isDefined)
      } finally {
        (ids ++ Seq(listingId, lastCheckpointId, otherId)).foreach(blockManager.removeBlock(_))
      }
  }

  test("delta log cleanup preserves protocol and metadata at the boundary") {
      val logPath = readerLogPath("cleanup_preserves_metadata")
      val jsonPaths = (0 to 2).map(version => new Path(logPath, f"$version%020d.json"))
      val ids = jsonPaths.map(path => getDeltaSharingLogBlockId(path.toString))
      val listingId = getDeltaSharingLogBlockId(logPath.toString)
      val lastCheckpointId = getDeltaSharingLogBlockId(
        new Path(logPath, "_last_checkpoint").toString)
      val otherId = getDeltaSharingLogBlockId(
        new Path(readerLogPath("other_reader"), "00000000000000000000.json").toString)
      val blockManager = SparkEnv.get.blockManager
      val protocol = Protocol(1, 2).json
      // scalastyle:off nonascii
      val metadata = Metadata(schemaString = """{"type":"struct","fields":[]}""").json
        .dropRight(2) + ",\"future\":\"caf\u00e9\"}}"
      // scalastyle:on nonascii
      val addFile = AddFile("file", Map.empty, 1L, 0L, dataChange = true).json + "\n"
      val contents = Seq(s"$protocol\n$metadata\n$addFile", addFile, addFile)

      try {
        (ids.zip(contents) :+ (otherId -> addFile)).foreach { case (id, content) =>
          assert(blockManager.putSingle(id, content, StorageLevel.MEMORY_ONLY))
        }
        assert(blockManager.putSingle(lastCheckpointId, "stale", StorageLevel.MEMORY_ONLY))
        assert(blockManager.putIterator(listingId,
          jsonPaths.zip(contents).map { case (path, content) =>
            DeltaSharingLogFileStatus(path.toString, content.getBytes(UTF_8).length, 7L)
          }.iterator, StorageLevel.MEMORY_ONLY))

        Seq(0, 1, 2).foreach { version =>
          withClue(s"version=$version: ") {
            tryToCleanUpPreviousBlocks(
              logPath.toString, version, preserveProtocolAndMetadata = true)
            val retained = jsonPaths.drop(version)
            val checkpointNames = if (version == 0) {
              Seq.empty
            } else {
              Seq(f"${version - 1}%020d.checkpoint.parquet", "_last_checkpoint")
            }
            assert(ids.filter(blockManager.getStatus(_).isDefined) ==
              retained.map(path => getDeltaSharingLogBlockId(path.toString)))
            val listing = fs.listStatus(logPath)
            assert(listing.map(_.getPath.getName).toSeq.sorted ==
              (retained.map(_.getName) ++ checkpointNames).sorted)
            assert(blockManager.getStatus(lastCheckpointId).isDefined == (version > 0))
            val boundary = listing.find(_.getPath == jsonPaths(version)).get
            val content = readLogFile(boundary.getPath)
            assert(content.split("\n").toSeq.sorted == Seq(protocol, metadata).sorted)
            assert(boundary.getLen == content.getBytes(UTF_8).length)
            assert(boundary.getLen > content.length)
            assert(boundary.getModificationTime == 7L)
            retained.tail.foreach(path => assert(readLogFile(path) == addFile))
            assert(blockManager.getStatus(otherId).isDefined)
          }
        }
        tryToCleanUpDeltaLog(logPath.toString)
        (ids ++ Seq(listingId, lastCheckpointId)).foreach { id =>
          assert(blockManager.getStatus(id).isEmpty)
        }
        assert(blockManager.getStatus(otherId).isDefined)
      } finally {
        (ids ++ Seq(listingId, lastCheckpointId, otherId)).foreach(blockManager.removeBlock(_))
      }
  }

  private def syntheticLogPath(customTablePath: String): Path =
    new Path(encode(customTablePath), "_delta_log")

  private def descriptor(logPath: Path): TableDescriptor =
    new TableDescriptor(logPath, Optional.empty(), Collections.emptyMap[String, String]())

  private def listedNames(logPath: Path): Seq[String] =
    fs.listStatus(logPath).map(_.getPath.getName).toSeq.sorted

  test("synthetic coordinator resolves the enabled filesystem and reports its highest version") {
    withSyntheticLogCoordinatorConf(sc, enabled = true) {
      val logPath = syntheticLogPath("coordinator_versions")
      val listingId = getDeltaSharingLogBlockId(logPath.toString)
      val blockManager = SparkEnv.get.blockManager
      def setListing(names: String*): Unit = {
        blockManager.removeBlock(listingId)
        assert(blockManager.putIterator(listingId, names.iterator.map { name =>
          DeltaSharingLogFileStatus(new Path(logPath, name).toString, 0, 0)
        }, StorageLevel.MEMORY_ONLY))
      }
      try {
        setListing("00000000000000000010.json", "00000000000000000012.json",
          "00000000000000000099.checkpoint.parquet", "_last_checkpoint")
        val coordinator =
          DeltaSharingSyntheticLogCommitCoordinatorProvider.forPath(sc, logPath, hadoopConf).get
        assert(coordinator.isInstanceOf[DeltaSharingSyntheticLogCommitCoordinatorClient])
        Seq((0L, 5L), (13L, 14L)).foreach { case (start, end) =>
          val response = coordinator.getCommits(descriptor(logPath), start, end)
          assert(response.getCommits.isEmpty)
          assert(response.getLatestTableVersion == 12)
        }
        setListing("00000000000000000010.json", "00000000000000000012.json",
          "00000000000000000009.checkpoint.parquet", "_last_checkpoint")
        val originalListing = listedNames(logPath)
        tryToCleanUpPreviousBlocks(logPath.toString, 9L, preserveProtocolAndMetadata = true)
        assert(listedNames(logPath) == originalListing)
        setListing("00000000000000000013.json")
        assert(coordinator.getCommits(descriptor(logPath), null, null).getLatestTableVersion == 13)
        setListing("00000000000000000099.checkpoint.parquet")
        val error = intercept[DeltaIllegalStateException] {
          coordinator.getCommits(descriptor(logPath), null, null)
        }
        checkError(
          error,
          condition = "DELTA_SHARING_SYNTHETIC_LOG_NO_COMMIT_FILE",
          sqlState = "XX000",
          parameters = Map.empty[String, String])
        withTempDir { dir =>
          val otherLogPath = new Path(dir.getCanonicalPath, "_delta_log")
          checkError(
            intercept[DeltaIllegalStateException] {
              coordinator.getCommits(descriptor(otherLogPath), null, null)
            },
            condition = "DELTA_SHARING_SYNTHETIC_LOG_UNEXPECTED_TABLE",
            sqlState = "XX000",
            parameters = Map.empty[String, String])
        }
      } finally {
        tryToCleanUpDeltaLog(logPath.toString)
      }
    }
  }

  test("synthetic log commit coordinator equality accepts only synthetic coordinators") {
    val first = new DeltaSharingSyntheticLogCommitCoordinatorClient(hadoopConf)
    val second = new DeltaSharingSyntheticLogCommitCoordinatorClient(new Configuration(hadoopConf))
    assert(first.semanticEquals(second))
    assert(!first.semanticEquals(null))
    val ordinaryCoordinator = new InMemoryCommitCoordinator(batchSize = 1L)
    assert(!first.semanticEquals(ordinaryCoordinator))
  }

  gridTest("coordinator rejects disabled or ordinary paths before configuration access")(
      Seq((false, syntheticLogPath("disabled")), (true, new Path("file:/table/_delta_log")))) {
    case (enabled, logPath) =>
      withSyntheticLogCoordinatorConf(sc, enabled) {
        assert(DeltaSharingSyntheticLogCommitCoordinatorProvider.forPath(
          sc, logPath, fail("Unexpected configuration access")).isEmpty)
      }
  }

  test("synthetic coordinator trusts the built-in filesystem by its current class name") {
    // Delta core names this class instead of importing it, so a rename must fail here.
    assert(DeltaSharingSyntheticLogCommitCoordinatorProvider.BUILT_IN_FILE_SYSTEM_CLASS_NAME ==
      classOf[DeltaSharingLogFileSystem].getName)
  }

  test("synthetic coordinator resolution rejects an untrusted provider") {
    withSyntheticLogCoordinatorConf(sc, enabled = true) {
      val reboundConf = new Configuration(hadoopConf)
      reboundConf.set(
        "fs.delta-sharing-log.impl",
        classOf[UntrustedSyntheticLogFileSystem].getName)
      reboundConf.setBoolean("fs.delta-sharing-log.impl.disable.cache", true)
      assert(DeltaSharingSyntheticLogCommitCoordinatorProvider.forPath(
        sc, syntheticLogPath("rebound"), reboundConf).isEmpty)
    }
  }

  test("synthetic log commit coordinator rejects all mutations with read-only errors") {
    val logPath = syntheticLogPath("read_only")
    val coordinator = new DeltaSharingSyntheticLogCommitCoordinatorClient(hadoopConf)
    val desc = descriptor(logPath)
    val rejections = Seq(
      "registerTable" -> intercept[DeltaUnsupportedOperationException] {
        coordinator.registerTable(logPath, Optional.empty(), 1L, null, null)
      },
      "commit" -> intercept[DeltaUnsupportedOperationException] {
        coordinator.commit(null, hadoopConf, desc, 2L, Collections.emptyIterator[String](), null)
      },
      "backfillToVersion" -> intercept[DeltaUnsupportedOperationException] {
        coordinator.backfillToVersion(null, hadoopConf, desc, 1L, 0L)
      }
    )
    rejections.foreach {
      case (operation, error) =>
        withClue(operation) {
          checkError(
            error,
            condition = "DELTA_SHARING_SYNTHETIC_LOG_READ_ONLY",
            sqlState = "0A000",
            parameters = Map.empty[String, String])
        }
    }
  }

  private def readLogFile(path: Path): String = {
    val source = scala.io.Source.fromInputStream(fs.open(path), UTF_8.name())
    try source.mkString finally source.close()
  }

  /** Builds a synthetic log with the given JSON contents by version and returns its block ids. */
  private def putSyntheticLog(logPath: Path, contents: Map[Long, String]): Seq[BlockId] = {
    val blockManager = SparkEnv.get.blockManager
    val jsonIds = contents.toSeq.sortBy(_._1).map { case (version, content) =>
      val id = getDeltaSharingLogBlockId(new Path(logPath, f"$version%020d.json").toString)
      assert(blockManager.putSingle(id, content, StorageLevel.MEMORY_ONLY))
      id
    }
    val listingId = getDeltaSharingLogBlockId(logPath.toString)
    assert(blockManager.putIterator(listingId, contents.toSeq.sortBy(_._1).map {
      case (version, content) => DeltaSharingLogFileStatus(
        new Path(logPath, f"$version%020d.json").toString, content.getBytes(UTF_8).length, 7L)
    }.iterator, StorageLevel.MEMORY_ONLY))
    jsonIds :+ listingId
  }

  test("delta log cleanup without a commit at maxVersion keeps an earlier commit") {
      val logPath = readerLogPath("cleanup_without_boundary")
      val protocol = Protocol(1, 2).json
      val metadata = Metadata(schemaString = """{"type":"struct","fields":[]}""").json
      val addFile = AddFile("file", Map.empty, 1L, 0L, dataChange = true).json + "\n"
      val ids = putSyntheticLog(logPath, Map(
        0L -> s"$protocol\n$metadata\n$addFile", 1L -> addFile, 3L -> addFile))
      val Seq(id0, id1, id3, listingId) = ids
      val blockManager = SparkEnv.get.blockManager
      def jsonName(version: Long): String = f"$version%020d.json"
      try {
        // Version 2 has no JSON, so the boundary is version 1.
        tryToCleanUpPreviousBlocks(logPath.toString, 2L, preserveProtocolAndMetadata = true)
        assert(listedNames(logPath) == Seq(
          f"${0}%020d.checkpoint.parquet", jsonName(1), jsonName(3), "_last_checkpoint"))
        assert(readLogFile(new Path(logPath, jsonName(1))).split("\n").toSeq ==
          Seq(protocol, metadata))
        assert(readLogFile(new Path(logPath, jsonName(3))) == addFile)
        assert(ids.filter(blockManager.getStatus(_).isDefined) == Seq(id1, id3, listingId))
        assert(blockManager.getStatus(id0).isEmpty)

        // Version 4 is beyond the log, so the boundary is version 3, and the protocol and
        // metadata carry across the gap from version 1.
        tryToCleanUpPreviousBlocks(logPath.toString, 4L, preserveProtocolAndMetadata = true)
        assert(listedNames(logPath) == Seq(
          f"${2}%020d.checkpoint.parquet", jsonName(3), "_last_checkpoint"))
        assert(readLogFile(new Path(logPath, jsonName(3))).split("\n").toSeq ==
          Seq(protocol, metadata))
        assert(ids.filter(blockManager.getStatus(_).isDefined) == Seq(id3, listingId))
      } finally {
        tryToCleanUpDeltaLog(logPath.toString)
      }
  }

  test("delta log cleanup after a refetch removes the unlisted blocks") {
      val logPath = readerLogPath("cleanup_after_refetch")
      val protocol = Protocol(1, 2).json
      val metadata = Metadata(schemaString = """{"type":"struct","fields":[]}""").json
      val addFile = AddFile("file", Map.empty, 1L, 0L, dataChange = true).json + "\n"
      // A refetch from version 3 relisted the log; versions 1 and 2 are still stored.
      val listedIds = putSyntheticLog(logPath, Map(
        3L -> s"$protocol\n$metadata\n$addFile", 4L -> addFile))
      val unlistedIds = Seq(1L, 2L).map { version =>
        val id = getDeltaSharingLogBlockId(new Path(logPath, f"$version%020d.json").toString)
        assert(SparkEnv.get.blockManager.putSingle(id, addFile, StorageLevel.MEMORY_ONLY))
        id
      }
      val blockManager = SparkEnv.get.blockManager
      try {
        val listing = listedNames(logPath)
        tryToCleanUpPreviousBlocks(logPath.toString, 2L, preserveProtocolAndMetadata = true)
        assert(unlistedIds.filter(blockManager.getStatus(_).isDefined).isEmpty)
        assert(listedIds.filter(blockManager.getStatus(_).isEmpty).isEmpty)
        assert(listedNames(logPath) == listing)
        assert(readLogFile(new Path(logPath, f"${3}%020d.json")) ==
          s"$protocol\n$metadata\n$addFile")
      } finally {
        tryToCleanUpDeltaLog(logPath.toString)
      }
  }

  test("delta log cleanup keeps a log without protocol and metadata") {
      val logPath = readerLogPath("cleanup_without_state")
      val addFile = AddFile("file", Map.empty, 1L, 0L, dataChange = true).json + "\n"
      val ids = putSyntheticLog(logPath, Map(0L -> addFile, 1L -> addFile))
      try {
        val listing = listedNames(logPath)
        val events = collectUsageLogs(
          "delta.sharing.streaming.logCleanup.missingProtocolAndMetadata") {
          tryToCleanUpPreviousBlocks(logPath.toString, 1L, preserveProtocolAndMetadata = true)
        }
        assert(events.map(_.blob) == Seq("""{"maxVersion":1,"boundaryVersion":1}"""))
        assert(listedNames(logPath) == listing)
        assert(ids.filter(SparkEnv.get.blockManager.getStatus(_).isEmpty).isEmpty)
        assert(readLogFile(new Path(logPath, f"${1}%020d.json")) == addFile)
      } finally {
        tryToCleanUpDeltaLog(logPath.toString)
      }
  }

  test("delta log cleanup releases the locks of partly read commits") {
    val logPath = readerLogPath("cleanup_partly_read")
    val protocol = Protocol(1, 2).json
    val metadata = Metadata(schemaString = """{"type":"struct","fields":[]}""").json
    val addFile = AddFile("file", Map.empty, 1L, 0L, dataChange = true).json + "\n"
    // Like log construction, store one element per action, so compaction stops mid-block.
    val contents = Seq(Seq(s"$protocol\n$metadata\n", addFile, addFile), Seq(addFile, addFile),
      Seq(addFile, addFile))
    val jsonPaths = contents.indices.map(version => new Path(logPath, f"$version%020d.json"))
    val ids = jsonPaths.map(path => getDeltaSharingLogBlockId(path.toString))
    val listingId = getDeltaSharingLogBlockId(logPath.toString)
    val blockManager = SparkEnv.get.blockManager
    try {
      ids.zip(contents).foreach { case (id, lines) =>
        assert(blockManager.putIterator(id, lines.iterator, StorageLevel.MEMORY_ONLY))
      }
      assert(blockManager.putIterator(listingId, jsonPaths.zip(contents).map {
        case (path, lines) =>
          DeltaSharingLogFileStatus(path.toString, lines.map(_.getBytes(UTF_8).length).sum, 7L)
      }.iterator, StorageLevel.MEMORY_ONLY))

      // Each round overwrites the boundary and removes older blocks, which would wait forever on
      // a read lock that compaction leaked.
      tryToCleanUpPreviousBlocks(logPath.toString, 1L, preserveProtocolAndMetadata = true)
      assert(ids.filter(blockManager.getStatus(_).isDefined) == ids.tail)
      tryToCleanUpPreviousBlocks(logPath.toString, 2L, preserveProtocolAndMetadata = true)
      assert(ids.filter(blockManager.getStatus(_).isDefined) == Seq(ids(2)))
      assert(readLogFile(jsonPaths(2)).split("\n").toSeq == Seq(protocol, metadata))
    } finally {
      tryToCleanUpDeltaLog(logPath.toString)
    }
  }

  test("exists works ok") {
    val newPath = encode(table1)
    val fileAndSizeSeq = Seq[DeltaSharingLogFileStatus](
      DeltaSharingLogFileStatus("filea", 10, 100)
    )
    SparkEnv.get.blockManager.putIterator[DeltaSharingLogFileStatus](
      blockId = getDeltaSharingLogBlockId(newPath.toString),
      values = fileAndSizeSeq.toIterator,
      level = StorageLevel.MEMORY_AND_DISK_SER,
      tellMaster = true
    )

    assert(fs.exists(newPath))
    assert(!fs.exists(new Path(newPath, "A")))
  }

  test("listStatus works ok") {
    val newPath = encode(table2)
    val fileAndSizeSeq = Seq[DeltaSharingLogFileStatus](
      DeltaSharingLogFileStatus("file_a", 10, 100),
      DeltaSharingLogFileStatus("file_b", 20, 200)
    )
    SparkEnv.get.blockManager.putIterator[DeltaSharingLogFileStatus](
      blockId = getDeltaSharingLogBlockId(newPath.toString),
      values = fileAndSizeSeq.toIterator,
      level = StorageLevel.MEMORY_AND_DISK_SER,
      tellMaster = true
    )

    val files = fs.listStatus(newPath)
    assert(files.length == 2)
    assert(files(0).getPath == new Path("file_a"))
    assert(files(0).getLen == 10)
    assert(files(0).getModificationTime == 100)
    assert(files(1).getPath == new Path("file_b"))
    assert(files(1).getLen == 20)
    assert(files(1).getModificationTime == 200)

    intercept[java.io.FileNotFoundException] {
      fs.listStatus(new Path(newPath, "random"))
    }
  }
}

class UntrustedSyntheticLogFileSystem
    extends RawLocalFileSystem
    with DeltaSharingSyntheticLogCommitCoordinatorProvider {
  override def readOnlyCommitCoordinator(
      hadoopConf: Configuration): Option[CommitCoordinatorClient] =
    Some(new DeltaSharingSyntheticLogCommitCoordinatorClient(hadoopConf))
}
