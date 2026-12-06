/*
 * Copyright (2023) The Delta Lake Project Authors.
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
package io.delta.kernel.internal.checkpoints

import java.io.{ByteArrayInputStream, FileNotFoundException, IOException, UncheckedIOException}
import java.nio.charset.StandardCharsets
import java.nio.file.NoSuchFileException
import java.util.Optional
import java.util.concurrent.TimeUnit

import scala.util.control.NonFatal

import io.delta.kernel.TableManager
import io.delta.kernel.data.{ColumnarBatch, ColumnVector}
import io.delta.kernel.engine.FileReadRequest
import io.delta.kernel.exceptions.KernelEngineException
import io.delta.kernel.expressions.Predicate
import io.delta.kernel.internal.checkpoints.Checkpointer.findLastCompleteCheckpointBeforeHelper
import io.delta.kernel.internal.fs.Path
import io.delta.kernel.internal.util.FileNames
import io.delta.kernel.internal.util.FileNames.checkpointFileSingular
import io.delta.kernel.internal.util.Utils
import io.delta.kernel.test.{BaseMockFileSystemClient, BaseMockJsonHandler, MockFileSystemClientUtils, MockListFromFileSystemClient, VectorTestUtils}
import io.delta.kernel.types.StructType
import io.delta.kernel.utils.{CloseableIterator, FileStatus}

import com.fasterxml.jackson.core.JsonParseException
import org.scalatest.funsuite.AnyFunSuite

class CheckpointerSuite extends AnyFunSuite with MockFileSystemClientUtils {
  import CheckpointerSuite._

  //////////////////////////////////////////////////////////////////////////////////
  // readLastCheckpointFile tests
  //////////////////////////////////////////////////////////////////////////////////
  private def mockLastCheckpointEngine(
      maxFailures: Int): (io.delta.kernel.engine.Engine, MockLastCheckpointMetadataFileReader) = {
    val jsonHandler = new MockLastCheckpointMetadataFileReader(maxFailures)
    (mockEngine(jsonHandler = jsonHandler), jsonHandler)
  }

  private def mockSerializedLastCheckpointEngine(
      maxFailures: Int): (io.delta.kernel.engine.Engine, MockLastCheckpointFileSystemClient) = {
    val fsClient = new MockLastCheckpointFileSystemClient(maxFailures)
    (mockEngine(fileSystemClient = fsClient), fsClient)
  }

  private def wrapIoError(error: IOException, wrapping: String): Exception = wrapping match {
    case "direct" => error
    case "engine" => new KernelEngineException("read checkpoint hint", error)
    case "unchecked" => new UncheckedIOException(error)
    case "runtime" => new RuntimeException(error)
  }

  test("load a valid last checkpoint metadata file") {
    val (engine, jsonHandler) = mockLastCheckpointEngine(maxFailures = 0)
    val lastCheckpoint = new Checkpointer(VALID_LAST_CHECKPOINT_FILE_TABLE)
      .readLastCheckpointFile(engine)
    assertValidCheckpointMetadata(lastCheckpoint)
    assert(jsonHandler.currentFailCount == 0)
  }

  test("load a zero-sized last checkpoint metadata file") {
    val (engine, jsonHandler) = mockLastCheckpointEngine(maxFailures = 0)
    val lastCheckpoint = new Checkpointer(ZERO_SIZED_LAST_CHECKPOINT_FILE_TABLE)
      .readLastCheckpointFile(engine)
    assert(!lastCheckpoint.isPresent)
    assert(jsonHandler.currentFailCount == 0)
  }

  test("load an invalid last checkpoint metadata file") {
    val (engine, jsonHandler) = mockLastCheckpointEngine(maxFailures = 0)
    val lastCheckpoint = new Checkpointer(INVALID_LAST_CHECKPOINT_FILE_TABLE)
      .readLastCheckpointFile(engine)
    assert(!lastCheckpoint.isPresent)
    assert(jsonHandler.currentFailCount == 0)
  }

  test("retry last checkpoint metadata loading - succeeds at third attempt") {
    val (engine, jsonHandler) = mockLastCheckpointEngine(maxFailures = 2)
    val start = System.nanoTime()
    val lastCheckpoint = new Checkpointer(VALID_LAST_CHECKPOINT_FILE_TABLE)
      .readLastCheckpointFile(engine)
    assertValidCheckpointMetadata(lastCheckpoint)
    assert(jsonHandler.currentFailCount == 2)
    // Allow a concurrently overwritten hint to settle instead of exhausting retries immediately.
    assert(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(200))
  }

  test("retry last checkpoint metadata loading - exceeds max failures") {
    val (engine, jsonHandler) = mockLastCheckpointEngine(maxFailures = 4)
    val error = intercept[KernelEngineException] {
      new Checkpointer(VALID_LAST_CHECKPOINT_FILE_TABLE).readLastCheckpointFile(engine)
    }
    assert(error.getCause.isInstanceOf[IOException])
    assert(error.getCause.getMessage == "Retryable exception")
    assert(jsonHandler.currentFailCount == 3)
  }

  for {
    failurePoint <- Seq("open", "hasNext", "next", "close")
    wrapping <- Seq("direct", "engine", "unchecked", "runtime")
  } {
    test(s"snapshot load fails without listing on hint I/O error: $failurePoint, $wrapping") {
      val ioError = new IOException("Cannot read checkpoint hint")
      val failure = wrapIoError(ioError, wrapping)
      var attempts = 0
      var closed = 0
      val jsonHandler = new BaseMockJsonHandler {
        override def readJsonFiles(
            files: CloseableIterator[FileStatus],
            schema: StructType,
            predicate: Optional[Predicate]): CloseableIterator[ColumnarBatch] = {
          assert(files.next().getPath.endsWith("/_last_checkpoint"))
          attempts += 1
          if (failurePoint == "open") throw failure
          new CloseableIterator[ColumnarBatch] {
            private var consumed = false

            override def hasNext: Boolean = {
              if (failurePoint == "hasNext") throw failure
              !consumed
            }

            override def next(): ColumnarBatch = {
              if (failurePoint == "next") throw failure
              consumed = true
              SAMPLE_LAST_CHECKPOINT_FILE_CONTENT
            }

            override def close(): Unit = {
              closed += 1
              if (failurePoint == "close") throw failure
            }
          }
        }
      }
      val fsClient = new MockListFromFileSystemClient(_ => Seq.empty)
      val engine = mockEngine(fileSystemClient = fsClient, jsonHandler = jsonHandler)

      val error = intercept[KernelEngineException] {
        TableManager.loadSnapshot(dataPath.toString).build(engine)
      }
      assert(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
        .exists(_ eq ioError))
      assert(attempts == 3)
      assert(closed == (if (failurePoint == "open") 0 else 3))
      assert(fsClient.getListFromCalls.isEmpty)
    }
  }

  for (wrapping <- Seq("direct", "engine", "unchecked", "runtime")) {
    test(s"interrupting a hint I/O retry fails without listing: $wrapping") {
      val ioError = new IOException("Cannot read checkpoint hint")
      val failure = wrapIoError(ioError, wrapping)
      var attempts = 0
      val jsonHandler = new BaseMockJsonHandler {
        override def readJsonFiles(
            files: CloseableIterator[FileStatus],
            schema: StructType,
            predicate: Optional[Predicate]): CloseableIterator[ColumnarBatch] = {
          attempts += 1
          Thread.currentThread().interrupt()
          throw failure
        }
      }
      val fsClient = new MockListFromFileSystemClient(_ => Seq.empty)
      val engine = mockEngine(fileSystemClient = fsClient, jsonHandler = jsonHandler)

      try {
        val error = intercept[KernelEngineException] {
          TableManager.loadSnapshot(dataPath.toString).build(engine)
        }
        assert(Thread.currentThread().isInterrupted)
        assert(Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
          .exists(_ eq ioError))
        assert(attempts == 1)
        assert(fsClient.getListFromCalls.isEmpty)
      } finally {
        Thread.interrupted()
      }
    }
  }

  test("try to load last checkpoint metadata when the file is missing") {
    val (engine, jsonHandler) = mockLastCheckpointEngine(maxFailures = 0)
    val lastCheckpoint = new Checkpointer(LAST_CHECKPOINT_FILE_NOT_FOUND_TABLE)
      .readLastCheckpointFile(engine)
    assert(!lastCheckpoint.isPresent)
    assert(jsonHandler.currentFailCount == 0)
  }

  for (wrapping <- Seq("direct", "engine", "unchecked", "runtime")) {
    test(s"a missing NIO checkpoint hint allows fallback: $wrapping") {
      val failure = wrapIoError(new NoSuchFileException("_last_checkpoint"), wrapping)
      var attempts = 0
      val jsonHandler = new BaseMockJsonHandler {
        override def readJsonFiles(
            files: CloseableIterator[FileStatus],
            schema: StructType,
            predicate: Optional[Predicate]): CloseableIterator[ColumnarBatch] = {
          attempts += 1
          throw failure
        }
      }
      val lastCheckpoint = new Checkpointer(logPath)
        .readLastCheckpointFile(mockEngine(jsonHandler = jsonHandler))
      assert(!lastCheckpoint.isPresent)
      assert(attempts == 1)
    }
  }

  test("readLastCheckpointSerialized returns the opaque JSON blob") {
    val (engine, fsClient) = mockSerializedLastCheckpointEngine(maxFailures = 0)
    val serialized = new Checkpointer(VALID_LAST_CHECKPOINT_FILE_TABLE)
      .readLastCheckpointSerialized(engine)
    assert(serialized.isPresent)
    assert(serialized.get().json() == SAMPLE_LAST_CHECKPOINT_JSON)
    assert(fsClient.currentFailCount == 0)
  }

  test("readLastCheckpointSerialized rejects malformed JSON after retries") {
    val (engine, fsClient) = mockSerializedLastCheckpointEngine(maxFailures = 0)
    val serialized = new Checkpointer(MALFORMED_JSON_LAST_CHECKPOINT_FILE_TABLE)
      .readLastCheckpointSerialized(engine)
    assert(!serialized.isPresent)
    assert(fsClient.currentFailCount == 0)
  }

  test("CheckpointMetaData round-trips classic fields through toRow -> fromRow") {
    val cpm = new CheckpointMetaData(
      12L,
      34L,
      Optional.of(2L),
      java.util.Map.of("k", "v"))
    val restored = CheckpointMetaData.fromRow(cpm.toRow())
    assert(restored.version == 12L)
    assert(restored.size == 34L)
    assert(restored.parts == Optional.of(2L))
    assert(restored.tags == java.util.Map.of("k", "v"))
  }

  //////////////////////////////////////////////////////////////////////////////////
  // findLastCompleteCheckpointBefore tests
  //////////////////////////////////////////////////////////////////////////////////
  test("findLastCompleteCheckpointBefore - no checkpoints") {
    val files = deltaFileStatuses(Seq.range(0, 25))

    Seq((0, 0), (10, 10), (20, 20), (27, 25 /* no delta log files after version 24 */ )).foreach {
      case (beforeVersion, expNumFilesListed) =>
        assertNoLastCheckpoint(files, beforeVersion, expNumFilesListed)
    }
  }

  test("findLastCompleteCheckpointBefore - small batches list zero prefix once") {
    val deltas = deltaFileStatuses(0L until 25L)
    val incompleteCheckpoint = multiCheckpointFileStatuses(Seq(10L), 3).take(2)

    Seq(Seq.empty[FileStatus], incompleteCheckpoint).foreach { checkpoints =>
      val fileSystemClient = new MockListFromFileSystemClient(
        listFromProvider(deltas ++ checkpoints))
      val result = findLastCompleteCheckpointBeforeHelper(
        mockEngine(fileSystemClient = fileSystemClient),
        logPath,
        25L,
        5)

      assert(!result._1.isPresent)
      assert(fileSystemClient.getListFromCalls === Seq(20L, 15L, 10L, 5L, 0L)
        .map(version => FileNames.listingPrefix(logPath, version)))
    }
  }

  test("findLastCompleteCheckpointBefore - closes listing iterators across batches") {
    val files = deltaFileStatuses(0L until 25L) ++ singularCheckpointFileStatuses(Seq(10L))
    var events = Seq.empty[String]
    val fileSystemClient = new MockListFromFileSystemClient(listFromProvider(files)) {
      override def listFrom(filePath: String): CloseableIterator[FileStatus] = {
        events = events :+ s"open $filePath"
        val delegate = super.listFrom(filePath)
        new CloseableIterator[FileStatus] {
          override def hasNext: Boolean = delegate.hasNext
          override def next(): FileStatus = delegate.next()
          override def close(): Unit = {
            events = events :+ s"close $filePath"
            delegate.close()
          }
        }
      }
    }

    val result = findLastCompleteCheckpointBeforeHelper(
      mockEngine(fileSystemClient = fileSystemClient),
      logPath,
      25L,
      5)

    assert(result._1.isPresent && result._1.get().version == 10L)
    val expectedEvents = Seq(20L, 15L, 10L).flatMap { version =>
      val prefix = FileNames.listingPrefix(logPath, version)
      Seq(s"open $prefix", s"close $prefix")
    }
    assert(events === expectedEvents)
  }

  test("findLastCompleteCheckpointBefore - single checkpoint") {
    // 25 delta files and 1 checkpoint file = total 26 files.
    val files = deltaFileStatuses(Seq.range(0, 25)) ++ singularCheckpointFileStatuses(Seq(10))

    Seq((0, 0), (4, 4), (9, 9), (10, 10)).foreach {
      case (beforeVersion, expNumFilesListed) =>
        assertNoLastCheckpoint(files, beforeVersion, expNumFilesListed)
    }

    Seq((14, 10, 15), (25, 10, 26), (27, 10, 26)).foreach {
      case (beforeVersion, expCheckpointVersion, expNumFilesListed) =>
        assertLastCheckpoint(files, beforeVersion, expCheckpointVersion, expNumFilesListed)
    }
  }

  test("findLastCompleteCheckpointBefore - multi-part checkpoint") {
    // 25 delta files and 20 checkpoint files = total 45 files.
    val files = deltaFileStatuses(Seq.range(0, 25)) ++ multiCheckpointFileStatuses(Seq(10), 20)

    Seq((0, 0), (4, 4), (9, 9), (10, 10)).foreach {
      case (beforeVersion, expNumFilesListed) =>
        assertNoLastCheckpoint(files, beforeVersion, expNumFilesListed)
    }

    Seq((14, 10, 14 + 20), (25, 10, 25 + 20), (27, 10, 25 + 20)).foreach {
      case (beforeVersion, expCheckpointVersion, expNumFilesListed) =>
        assertLastCheckpoint(files, beforeVersion, expCheckpointVersion, expNumFilesListed)
    }
  }

  test("findLastCompleteCheckpointBefore - multi-part checkpoint per 10commits - 10K commits") {
    // 10K delta files and 1K checkpoints * 20 files for each checkpoint = total 30K files.
    val files = deltaFileStatuses(Seq.range(0, 10000)) ++
      multiCheckpointFileStatuses(Seq.range(10, 10000, 10), 20)

    Seq(0, 4, 9, 10).foreach { beforeVersion =>
      val expNumFilesListed = beforeVersion
      assertNoLastCheckpoint(files, beforeVersion, expNumFilesListed)
    }

    Seq(789, 1005, 5787, 9999).foreach { beforeVersion =>
      val expCheckpointVersion = (beforeVersion / 10) * 10
      // Listing size is 1000 delta versions (i.e list _delta_log/0001000* to _delta_log/0001999*)
      val versionsListed = Math.min(beforeVersion, 1000)
      val expNumFilesListed =
        versionsListed /* delta files */ +
          (versionsListed / 10) * 20 /* checkpoints */
      assertLastCheckpoint(files, beforeVersion, expCheckpointVersion, expNumFilesListed)
    }
  }

  test("findLastCompleteCheckpointBefore - multi-part checkpoint per 2.5K commits - 10K commits") {
    // 10K delta files and 4 checkpoints * 50 files for each checkpoint = total 10,080 files.
    val files = deltaFileStatuses(Seq.range(0, 10000)) ++
      multiCheckpointFileStatuses(Seq.range(2500, 10000, 2500), 50)

    Seq((0, 0), (889, 889), (1001, 1002), (2400, 2402)).foreach {
      case (beforeVersion, expNumFilesListed) =>
        assertNoLastCheckpoint(files, beforeVersion, expNumFilesListed)
    }

    Seq(2600, 5002, 7980, 9999).foreach { beforeVersion =>
      val expCheckpointVersion = (beforeVersion / 2500) * 2500
      // Listing size is 1000 delta versions (i.e list _delta_log/0001000* to _delta_log/0001999*)
      // We list until the checkpoint is encounters in increments of 1000 versions at a time
      val numListCalls = ((beforeVersion - expCheckpointVersion) / 1000) + 1
      val versionsListed = 1000 * numListCalls
      val expNumFilesListed =
        numListCalls - 1 /* last file scanned that fails the search and stops */ +
          versionsListed /* delta files */ +
          50 /* one multi-part checkpoint */
      assertLastCheckpoint(files, beforeVersion, expCheckpointVersion, expNumFilesListed)
    }
  }

  test("findLastCompleteCheckpointBefore - two checkpoints (one is zero-sized - not valid)") {
    // 25 delta files and 2 checkpoint file = total 27 files.
    val files = deltaFileStatuses(Seq.range(0, 25)) ++
      singularCheckpointFileStatuses(Seq(10)) ++
      Seq(FileStatus.of(
        checkpointFileSingular(logPath, 20).toString,
        0,
        0
      )) // zero-sized CP

    Seq((0, 0), (4, 4), (9, 9), (10, 10)).foreach {
      case (beforeVersion, expNumFilesListed) =>
        assertNoLastCheckpoint(files, beforeVersion, expNumFilesListed)
    }

    Seq((14, 10, 15), (25, 10, 27), (27, 10, 27)).foreach {
      case (beforeVersion, expCheckpointVersion, expNumFilesListed) =>
        assertLastCheckpoint(files, beforeVersion, expCheckpointVersion, expNumFilesListed)
    }
  }

  test("findLastCompleteCheckpointBefore - checksum files don't break first search iteration") {
    // Unrecognized files (e.g. .crc) used to break the first search window immediately,
    // causing the search to miss nearby checkpoints and fall back to older ones.
    val versions = Seq.range(0L, 2100L)
    val files = deltaFileStatuses(versions) ++
      versions.map(checksumFileStatus) ++
      singularCheckpointFileStatuses(Seq(1000, 2000))

    // First search window covers v1100-2099. Should find checkpoint 2000, not fall back to 1000.
    assertLastCheckpoint(
      files,
      beforeVersion = 2100,
      expCheckpointVersion = 2000,
      expNumFilesListed = 1000 /* deltas */ + 1000 /* checksums */ + 1 /* checkpoint at 2000 */ )

    // Checkpoint well within the first search window (v1050-2049) is also found.
    // Files scanned: 1000 deltas + 1000 checksums (v1050-2049) + 1 checkpoint (v2000)
    // + 1 crc at v2050 (skipped but counted, before break on v2050 delta)
    assertLastCheckpoint(
      files,
      beforeVersion = 2050,
      expCheckpointVersion = 2000,
      expNumFilesListed = 2002)
  }

  /** Assert that the checkpoint metadata is same as [[SAMPLE_LAST_CHECKPOINT_FILE_CONTENT]] */
  def assertValidCheckpointMetadata(actual: Optional[CheckpointMetaData]): Unit = {
    assert(actual.isPresent)
    val metadata = actual.get()
    assert(metadata.version == 40L)
    assert(metadata.size == 44L)
    assert(metadata.parts == Optional.of(20L))
  }

  def assertLastCheckpoint(
      deltaLogFiles: Seq[FileStatus],
      beforeVersion: Long,
      expCheckpointVersion: Long,
      expNumFilesListed: Long): Unit = {
    val engine = createMockFSListFromEngine(deltaLogFiles)
    val result = findLastCompleteCheckpointBeforeHelper(
      engine,
      logPath,
      beforeVersion,
      Checkpointer.DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE)
    assert(result._1.isPresent, s"Checkpoint should be found for version=$beforeVersion")
    assert(
      result._1.get().version === expCheckpointVersion,
      s"Incorrect checkpoint version before version=$beforeVersion")
    assert(result._2 === expNumFilesListed, s"Invalid number of files listed: $beforeVersion")
  }

  def assertNoLastCheckpoint(
      deltaLogFiles: Seq[FileStatus],
      beforeVersion: Long,
      expNumFilesListed: Long): Unit = {
    val engine = createMockFSListFromEngine(deltaLogFiles)
    val result = findLastCompleteCheckpointBeforeHelper(
      engine,
      logPath,
      beforeVersion,
      Checkpointer.DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE)
    assert(!result._1.isPresent, s"No checkpoint should be found for version=$beforeVersion")
    assert(result._2 == expNumFilesListed, s"Invalid number of files listed: $beforeVersion")
  }
}

object CheckpointerSuite extends VectorTestUtils {
  val SAMPLE_LAST_CHECKPOINT_FILE_CONTENT: ColumnarBatch = new ColumnarBatch {
    override def getSchema: StructType = CheckpointMetaData.READ_SCHEMA

    override def getColumnVector(ordinal: Int): ColumnVector = {
      ordinal match {
        case 0 => longVector(Seq(40)) // version
        case 1 => longVector(Seq(44)) // size
        case 2 => longVector(Seq(20)) // parts
        case 3 => mapTypeVector(Seq(Map.empty[String, String])) // tags
      }
    }

    override def getSize: Int = 1
  }

  val ZERO_ENTRIES_COLUMNAR_BATCH: ColumnarBatch = new ColumnarBatch {
    override def getSchema: StructType = CheckpointMetaData.READ_SCHEMA

    // empty vector for all columns
    override def getColumnVector(ordinal: Int): ColumnVector = longVector(Seq.empty)

    override def getSize: Int = 0
  }

  val VALID_LAST_CHECKPOINT_FILE_TABLE = new Path("/valid")
  val ZERO_SIZED_LAST_CHECKPOINT_FILE_TABLE = new Path("/zero_sized")
  val INVALID_LAST_CHECKPOINT_FILE_TABLE = new Path("/invalid")
  val MALFORMED_JSON_LAST_CHECKPOINT_FILE_TABLE = new Path("/malformed_json")
  val LAST_CHECKPOINT_FILE_NOT_FOUND_TABLE = new Path("/filenotfoundtable")

  val SAMPLE_LAST_CHECKPOINT_JSON: String = """{"version":40,"size":44,"parts":20}"""
  val MALFORMED_LAST_CHECKPOINT_JSON: String = """{not valid json"""
}

/** `maxFailures` allows how many times to fail before returning the valid data */
class MockLastCheckpointFileSystemClient(maxFailures: Int) extends BaseMockFileSystemClient {
  import CheckpointerSuite._
  var currentFailCount = 0

  private def tableFor(path: String): Path = new Path(path).getParent

  override def getFileStatus(path: String): FileStatus = {
    tableFor(path) match {
      case LAST_CHECKPOINT_FILE_NOT_FOUND_TABLE =>
        throw new FileNotFoundException("File not found")
      case ZERO_SIZED_LAST_CHECKPOINT_FILE_TABLE =>
        FileStatus.of(path, 0, 0)
      case VALID_LAST_CHECKPOINT_FILE_TABLE | INVALID_LAST_CHECKPOINT_FILE_TABLE =>
        FileStatus.of(
          path,
          SAMPLE_LAST_CHECKPOINT_JSON.getBytes(StandardCharsets.UTF_8).length,
          0)
      case MALFORMED_JSON_LAST_CHECKPOINT_FILE_TABLE =>
        FileStatus.of(
          path,
          MALFORMED_LAST_CHECKPOINT_JSON.getBytes(StandardCharsets.UTF_8).length,
          0)
      case _ => throw new IOException("Unknown table")
    }
  }

  override def readFiles(
      readRequests: CloseableIterator[FileReadRequest]): CloseableIterator[ByteArrayInputStream] = {
    val request = readRequests.next()
    val table = tableFor(request.getPath)

    Utils.singletonCloseableIterator(
      try {
        if (currentFailCount < maxFailures) {
          currentFailCount += 1
          throw new IOException("Retryable exception")
        }

        table match {
          case VALID_LAST_CHECKPOINT_FILE_TABLE =>
            new ByteArrayInputStream(
              SAMPLE_LAST_CHECKPOINT_JSON.getBytes(StandardCharsets.UTF_8))
          case MALFORMED_JSON_LAST_CHECKPOINT_FILE_TABLE =>
            new ByteArrayInputStream(
              MALFORMED_LAST_CHECKPOINT_JSON.getBytes(StandardCharsets.UTF_8))
          case INVALID_LAST_CHECKPOINT_FILE_TABLE =>
            throw new IOException("Invalid last checkpoint file")
          case _ => throw new IOException("Unknown table")
        }
      } catch {
        case NonFatal(e) => throw new KernelEngineException("Failed to read last checkpoint", e)
      })
  }
}

class MockLastCheckpointMetadataFileReader(maxFailures: Int) extends BaseMockJsonHandler {
  import CheckpointerSuite._
  var currentFailCount = 0

  override def readJsonFiles(
      fileIter: CloseableIterator[FileStatus],
      physicalSchema: StructType,
      predicate: Optional[Predicate]): CloseableIterator[ColumnarBatch] = {
    val file = fileIter.next()
    val path = new Path(file.getPath)

    Utils.singletonCloseableIterator(
      try {
        if (currentFailCount < maxFailures) {
          currentFailCount += 1
          throw new IOException("Retryable exception")
        }

        path.getParent match {
          case VALID_LAST_CHECKPOINT_FILE_TABLE => SAMPLE_LAST_CHECKPOINT_FILE_CONTENT
          case ZERO_SIZED_LAST_CHECKPOINT_FILE_TABLE => ZERO_ENTRIES_COLUMNAR_BATCH
          case INVALID_LAST_CHECKPOINT_FILE_TABLE =>
            throw new JsonParseException(null, "Invalid last checkpoint file")
          case LAST_CHECKPOINT_FILE_NOT_FOUND_TABLE =>
            throw new FileNotFoundException("File not found")
          case _ => throw new IOException("Unknown table")
        }
      } catch {
        case NonFatal(e) => throw new KernelEngineException("Failed to read last checkpoint", e)
      })
  }
}
