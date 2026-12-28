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

import java.io.File
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.Files
import java.sql.Timestamp

import org.apache.spark.sql.delta.actions.{Action, Protocol}
import org.apache.spark.sql.delta.sources.{DeltaLogStreamingBackend, DeltaSource, DeltaSourceOffset, DeltaSQLConf, IndexedFile}
import org.apache.spark.sql.delta.sources.DeltaSourceMetadataEvolutionSupport.{collectMetadataActions, collectMetadataAtVersion, collectProtocolActions, collectProtocolAtVersion}
import org.apache.spark.sql.delta.storage.ClosableIterator
import org.apache.spark.sql.delta.storage.ClosableIterator.ClosableWrapper
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.FileNames
import com.fasterxml.jackson.core.JsonParseException

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, EqualTo, Literal}
import org.apache.spark.sql.connector.read.streaming.ReadLimit
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.LongType

class DeltaLogStreamingBackendSuite
  extends QueryTest
    with SharedSparkSession
    with DeltaSQLCommandTest
    with DeltaTableProvider {

  private def defaultOptions: DeltaOptions =
    new DeltaOptions(Map.empty[String, String], spark.sessionState.conf)

  test("protocolRead rejects a protocol that this client cannot read") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      val backend = new DeltaLogStreamingBackend(
        DeltaLog.forTable(spark, path), () => None, spark, defaultOptions, filters = Nil)
      val snapshot = backend.update()

      backend.protocolRead(Protocol(1, 2), snapshot)
      val versionError = intercept[InvalidProtocolVersionException] {
        backend.protocolRead(Protocol(Integer.MAX_VALUE, Integer.MAX_VALUE), snapshot)
      }
      assert(versionError.tableNameOrPath === snapshot.dataPath.toString)
      val unknownReaderFeature = Protocol(3, 7).withReaderFeatures(Set("unknownFeature"))
        .withWriterFeatures(Set("unknownFeature"))
      val featureError = intercept[DeltaUnsupportedTableFeatureException] {
        backend.protocolRead(unknownReaderFeature, snapshot)
      }
      assert(featureError.getErrorClass === "DELTA_UNSUPPORTED_FEATURES_FOR_READ")
    }
  }

  test("each read gets the catalog table again") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      spark.range(1).write.format(writeFormat).mode("append").save(path)
      var catalogTableReads = 0
      val backend = new DeltaLogStreamingBackend(
        DeltaLog.forTable(spark, path),
        () => {
          catalogTableReads += 1
          None
        },
        spark,
        options = defaultOptions,
        filters = Nil)

      def assertCatalogTableReads(expected: Int)(read: => Any): Unit = {
        val before = catalogTableReads
        read
        assert(catalogTableReads - before == expected)
      }

      // A source can refresh its catalog table while it runs, so a read must not reuse the value
      // that an earlier read got.
      assertCatalogTableReads(1)(backend.update())
      assertCatalogTableReads(1)(backend.update())
      assertCatalogTableReads(1)(backend.getSnapshotAt(0))
      assertCatalogTableReads(1)(backend.getSnapshotToValidateProtocol(0))
      assertCatalogTableReads(1)(backend.getActiveCommitAtTime(
        new Timestamp(System.currentTimeMillis()),
        canReturnLastCommit = true,
        mustBeRecreatable = true,
        canReturnEarliestCommit = false))
      assertCatalogTableReads(1)(backend.getSingleCommitIterator(0, failOnDataLoss = true).toList)
      assertCatalogTableReads(1)(
        backend.getCommitActionsForCDC(0, failOnDataLoss = true).processAndClose(_.toList))
      assertCatalogTableReads(1)(collectMetadataActions(backend, 0, Some(1)))
      assertCatalogTableReads(1)(collectProtocolActions(backend, 0, Some(1)))
      // These reads have never used the catalog table.
      assertCatalogTableReads(0)(backend.unsafeVolatileSnapshot)
      assertCatalogTableReads(0)(backend.unsafeVolatileTableId)
      assertCatalogTableReads(0)(backend.checkVersionExists(
        version = 1, mustBeRecreatable = false, allowOutOfRange = false))
    }
  }

  test("unsafeVolatileTableId returns the table id of the Delta log") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      val deltaLog = DeltaLog.forTable(spark, path)
      val backend = new DeltaLogStreamingBackend(
        deltaLog, () => None, spark, defaultOptions, filters = Nil)

      // The source writes this id into the metadata tracking log, so it must be the same string
      // that DeltaLog.unsafeVolatileTableId returns.
      assert(backend.unsafeVolatileTableId eq deltaLog.unsafeVolatileTableId)
      assert(backend.unsafeVolatileTableId == deltaLog.update().metadata.id)
    }
  }

  test("getSnapshotFiles applies the source's partition filters") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(4).withColumn("part", col("id") % 2)
        .write.format(writeFormat).partitionBy("part").save(path)
      val partitionFilter = EqualTo(AttributeReference("part", LongType)(), Literal(0L))
      val backend = new DeltaLogStreamingBackend(
        DeltaLog.forTable(spark, path), () => None, spark, defaultOptions,
        filters = Seq(partitionFilter))

      val files = backend.getSnapshotFiles(backend.update())
      try {
        assert(files.iterator().map(_.add.partitionValues("part")).toSet === Set("0"))
      } finally {
        files.close(unpersistSnapshot = false)
      }
    }
  }

  test("commit reads return the commits from the start version") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      // Versions 0, 1 and 2.
      (0 until 3).foreach { _ =>
        spark.range(1).write.format(writeFormat).mode("append").save(path)
      }
      val backend = new DeltaLogStreamingBackend(
        DeltaLog.forTable(spark, path), () => None, spark, options = defaultOptions,
        filters = Nil)

      def checkStartVersion(versions: Long => Seq[Long]): Unit = {
        assert(versions(0) === Seq(0, 1, 2))
        assert(versions(1) === Seq(1, 2))
        assert(versions(3).isEmpty)
      }
      checkStartVersion(start => backend.getSingleCommitIterator(start, failOnDataLoss = true)
        .processAndClose(_.map(_.version).toList))
      checkStartVersion(start => backend.getCommitActionsForCDC(start, failOnDataLoss = true)
        .processAndClose(_.map(_._1).toList))
    }
  }

  test("closeCommitsWithFiles returns the files unchanged") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      val backend = new DeltaLogStreamingBackend(
        DeltaLog.forTable(spark, path), () => None, spark, defaultOptions, filters = Nil)
      val files: ClosableIterator[IndexedFile] = Iterator[IndexedFile]().toClosable
      val commits = backend.getSingleCommitIterator(0, failOnDataLoss = true)
      // A DeltaLog commit iterator holds nothing to close, so the files need no wrapper.
      assert(backend.closeCommitsWithFiles(files, commits) eq files)
    }
  }

  test("commit reads honor failOnDataLoss with a missing commit file") {
    withSQLConf(DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key -> "false") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        (0 until 5).foreach { _ =>
          spark.range(1).write.format(writeFormat).mode("append").save(path)
        }
        val deltaLog = DeltaLog.forTable(spark, path)
        deltaLog.checkpoint()
        assert(new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 2).toUri).delete())
        val backend = new DeltaLogStreamingBackend(
          deltaLog, () => None, spark, defaultOptions, filters = Nil)

        def checkMissingVersion(versions: Boolean => Seq[Long]): Unit = {
          val e = intercept[DeltaIllegalStateException] { versions(true) }
          checkError(e, "DELTA_MISSING_FILES_UNEXPECTED_VERSION", "42K03",
            Map("startVersion" -> "2", "earliestVersion" -> "3", "option" -> "failOnDataLoss"))
          assert(versions(false) === Seq(0, 1, 3, 4))
        }
        checkMissingVersion(fail => backend.getSingleCommitIterator(0, fail)
          .processAndClose(_.map(_.version).toList))
        checkMissingVersion(fail => backend.getCommitActionsForCDC(0, fail)
          .processAndClose(_.map(_._1).toList))
      }
    }
  }

  test("CDC opens the commit listing after the snapshot and closes it on early stop or error") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).coalesce(1).write.format(writeFormat)
        .option(DeltaConfigs.CHANGE_DATA_FEED.key, "true").save(path)
      val tableLog = DeltaLog.forTable(spark, path)
      val pinned = tableLog.update()
      (1 to 2).foreach { _ =>
        spark.range(1).coalesce(1).write.format(writeFormat).mode("append").save(path)
      }

      val cdcOptions = new DeltaOptions(Map(DeltaOptions.CDC_READ_OPTION -> "true"),
        spark.sessionState.conf)
      var opened = 0
      var closed = 0
      var failRead = false
      val readError = new IllegalStateException("injected CDC read failure")
      class RecordingSource extends DeltaSource(
          DeltaLogStreamingBackendSuite.this.spark, tableLog, None, cdcOptions, pinned, "") {
        override protected lazy val streamingBackend: DeltaLogStreamingBackend =
          new DeltaLogStreamingBackend(tableLog, () => None, spark, cdcOptions, filters = Nil) {
            override def getCommitActionsForCDC(
                startVersion: Long,
                failOnDataLoss: Boolean): ClosableIterator[(Long, Seq[Action])] = {
              val commits = super.getCommitActionsForCDC(startVersion, failOnDataLoss)
              opened += 1
              new ClosableIterator[(Long, Seq[Action])] {
                override def hasNext: Boolean = commits.hasNext
                override def next(): (Long, Seq[Action]) = {
                  if (failRead) throw readError
                  commits.next()
                }
                override def close(): Unit = {
                  commits.close()
                  closed += 1
                }
              }
            }
          }

        def checkLazyCommitListing(): Unit = {
          getFileChangesForCDC(pinned.version, DeltaSourceOffset.BASE_INDEX,
            isInitialSnapshot = true, limits = None, endOffset = None).processAndClose { groups =>
            val (version, files, _) = groups.next()
            assert(version === pinned.version)
            assert(files.count(_.hasFileAction) === 1)
            assert(opened === 0)
            assert(groups.next()._1 === pinned.version + 1)
            assert(opened === 1)
          }
        }
      }

      val source = new RecordingSource
      try {
        source.checkLazyCommitListing()
        assert(closed === 1)

        val start = DeltaSourceOffset(pinned.metadata.id, pinned.version + 1,
          DeltaSourceOffset.BASE_INDEX, isInitialSnapshot = false)
        val end = DeltaSourceOffset(pinned.metadata.id, source.latestOffset(start,
          ReadLimit.maxFiles(1)))
        assert(end.compare(start) > 0 && end.reservoirVersion <= pinned.version + 2)
        assert(opened === 2 && closed === 2)

        failRead = true
        val thrown = intercept[IllegalStateException] { source.getBatch(Some(start), end) }
        assert(thrown eq readError)
        assert(opened === 3 && closed === 3)
      } finally {
        source.stop()
      }
    }
  }

  test("collectMetadataActions preserves version order and inclusive bounds") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      spark.range(1).write.format(writeFormat).mode("append").save(path)
      sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (value STRING)")
      val deltaLog = DeltaLog.forTable(spark, path)
      val backend = new DeltaLogStreamingBackend(
        deltaLog, () => None, spark, defaultOptions, filters = Nil)

      val changes = collectMetadataActions(backend, 0, Some(2))
      assert(changes.map(_._1) === Seq(0, 2))
      changes.foreach { case (version, metadata) =>
        assert(metadata === deltaLog.getSnapshotAt(version).metadata)
      }
      assert(collectMetadataActions(backend, 1, Some(2)) === changes.tail)
      assert(collectMetadataActions(backend, 0, Some(1)) === changes.take(1))
      assert(collectMetadataActions(backend, 2, Some(2)) === changes.tail)
      assert(collectMetadataActions(backend, 0, None) === changes)
      assert(collectMetadataActions(backend, 1, Some(1)).isEmpty)
    }
  }

  test("collectProtocolActions omits commits without a protocol change") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      spark.range(1).write.format(writeFormat).mode("append").save(path)
      val deltaLog = DeltaLog.forTable(spark, path)
      val backend = new DeltaLogStreamingBackend(
        deltaLog, () => None, spark, defaultOptions, filters = Nil)

      val changes = collectProtocolActions(backend, 0, Some(1))
      assert(changes === Seq(0L -> deltaLog.getSnapshotAt(0).protocol))
      assert(collectProtocolActions(backend, 0, None) === changes)
      assert(collectProtocolActions(backend, 1, Some(1)).isEmpty)
    }
  }

  test("action collectors honor failOnDataLoss when a commit is missing") {
    withSQLConf(DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key -> "false") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        (0 until 3).foreach { _ =>
          spark.range(1).write.format(writeFormat).mode("append").save(path)
        }
        val deltaLog = DeltaLog.forTable(spark, path)
        deltaLog.checkpoint()
        assert(new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 1).toUri).delete())
        val backend = new DeltaLogStreamingBackend(
          deltaLog, () => None, spark, defaultOptions, filters = Nil)

        intercept[DeltaIllegalStateException] {
          collectMetadataActions(backend, 0, Some(2))
        }
        intercept[DeltaIllegalStateException] {
          collectProtocolActions(backend, 0, Some(2))
        }
        val tolerantBackend = new DeltaLogStreamingBackend(
          deltaLog, () => None, spark,
          new DeltaOptions(Map("failOnDataLoss" -> "false"), spark.sessionState.conf),
          filters = Nil)
        assert(collectMetadataActions(tolerantBackend, 0, Some(2))
          .map(_._1) === Seq(0))
        assert(collectProtocolActions(tolerantBackend, 0, Some(2))
          .map(_._1) === Seq(0))
      }
    }
  }

  test("action collectors preserve V1 gap handling after the end version") {
    withSQLConf(DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key -> "false") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        (0 until 4).foreach { _ =>
          spark.range(1).write.format(writeFormat).mode("append").save(path)
        }
        val deltaLog = DeltaLog.forTable(spark, path)
        deltaLog.checkpoint()
        assert(new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 2).toUri).delete())
        val backend = new DeltaLogStreamingBackend(
          deltaLog, () => None, spark, defaultOptions, filters = Nil)

        // Preserve the existing lookahead, which can fail on a gap beyond the requested range.
        intercept[DeltaIllegalStateException] {
          collectMetadataActions(backend, 0, Some(1))
        }
        intercept[DeltaIllegalStateException] {
          collectProtocolActions(backend, 0, Some(1))
        }
        intercept[DeltaIllegalStateException] {
          collectMetadataAtVersion(backend, 1)
        }
        intercept[DeltaIllegalStateException] {
          collectProtocolAtVersion(backend, 1)
        }
      }
    }
  }

  test("action collectors preserve duplicates and return the first action at a version") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(1).write.format(writeFormat).save(path)
      val deltaLog = DeltaLog.forTable(spark, path)
      val metadata = deltaLog.snapshot.metadata
      val secondMetadata = metadata.copy(description = "second metadata")
      val protocols = Seq(Protocol(1, 1), Protocol(1, 2))
      val actions = Seq(metadata, secondMetadata) ++ protocols
      Files.write(new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 1).toUri).toPath,
        actions.map(_.json).mkString("\n").getBytes(UTF_8))
      val backend = new DeltaLogStreamingBackend(
        deltaLog, () => None, spark, defaultOptions, filters = Nil)

      assert(collectMetadataActions(backend, 1, Some(1)).map(_._2) ===
        Seq(metadata, secondMetadata))
      assert(collectProtocolActions(backend, 1, Some(1)).map(_._2) === protocols)
      assert(collectMetadataAtVersion(backend, 1).contains(metadata))
      assert(collectProtocolAtVersion(backend, 1).contains(protocols.head))
    }
  }

  test("single-version collectors stop early while range collectors read all actions") {
    withSQLConf(DeltaSQLConf.LOG_SIZE_IN_MEMORY_THRESHOLD.key -> "0") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(1).write.format(writeFormat).save(path)
        val deltaLog = DeltaLog.forTable(spark, path)
        val snapshot = deltaLog.snapshot
        val actions = Seq(snapshot.metadata.json, snapshot.protocol.json, "invalid JSON")
        Files.write(new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 1).toUri).toPath,
          actions.mkString("\n").getBytes(UTF_8))
        val backend = new DeltaLogStreamingBackend(
          deltaLog, () => None, spark, defaultOptions, filters = Nil)

        assert(collectMetadataAtVersion(backend, 1).contains(snapshot.metadata))
        assert(collectProtocolAtVersion(backend, 1).contains(snapshot.protocol))
        intercept[JsonParseException] {
          collectMetadataActions(backend, 1, Some(1))
        }
        intercept[JsonParseException] {
          collectProtocolActions(backend, 1, Some(1))
        }
      }
    }
  }
}
