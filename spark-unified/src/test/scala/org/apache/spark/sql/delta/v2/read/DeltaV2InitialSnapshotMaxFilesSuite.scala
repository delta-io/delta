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

package org.apache.spark.sql.delta.v2.read

import java.io.File

import org.apache.spark.sql.delta.{DeltaLog, DeltaUnsupportedOperationException}
import org.apache.spark.sql.delta.sources.{DeltaSourceMetadataTrackingLog, DeltaSQLConf, PersistedMetadata}
import org.apache.spark.sql.delta.storage.LogStore
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.shims.StreamingTestShims.StreamingQueryWrapper
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}
import org.apache.spark.sql.delta.v2.interop.DeltaV2Snapshot
import org.apache.spark.sql.delta.v2.kernel.KernelContext
import io.delta.kernel.TableManager
import io.delta.kernel.internal.SnapshotImpl

import org.apache.spark.sql.streaming.{StreamingQueryException, StreamTest, Trigger}

/**
 * Tests spark.databricks.delta.streaming.initialSnapshotMaxFiles. The initial snapshot of a V2
 * stream collects its files on the driver, so the stream checks the number of files before it
 * reads them. Only the initial snapshot of a V2 stream applies the limit; other callers of
 * allFiles do not.
 */
class DeltaV2InitialSnapshotMaxFilesSuite extends StreamTest with DeltaSQLCommandTest {

  private val numFiles = 20
  private val maxFilesKey = DeltaSQLConf.DELTA_STREAMING_INITIAL_SNAPSHOT_MAX_FILES.key

  private def withConnector[T](connector: String)(body: => T): T = withSQLConf(
    DeltaSQLConf.V2_ENABLE_MODE.key -> (if (connector == "V2") "STRICT" else "NONE"))(body)

  /**
   * Runs `body` with a table that has `numFiles` data files, all in version 0. With
   * `withCrc = false`, the CRC files are deleted, so the file count comes from a log scan. With
   * `withRemovesAndDvs = true`, later versions remove two files and add deletion vectors to four,
   * so the active files are not the files of version 0.
   */
  private def withManyFileTable(
      withCrc: Boolean = true,
      enableCdf: Boolean = false,
      withRemovesAndDvs: Boolean = false)(body: (File, String) => Unit): Unit =
    withTempDir { dir =>
      val path = new File(dir, "table").getCanonicalPath
      withConnector("V1") {
        val cdfDefaultKey = "spark.databricks.delta.properties.defaults.enableChangeDataFeed"
        withSQLConf(
            cdfDefaultKey -> enableCdf.toString) {
          val rowsPerFile = if (withRemovesAndDvs) 2 else 1
          spark.range(0, numFiles * rowsPerFile, 1, numFiles).write.format("delta").save(path)
        }
        assert(DeltaLog.forTable(spark, path).update().allFiles.count() == numFiles)
        if (withRemovesAndDvs) {
          sql(s"ALTER TABLE delta.`$path` " +
            "SET TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
          withSQLConf(DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true") {
            // One of the two rows of four files: the four files get a deletion vector.
            sql(s"DELETE FROM delta.`$path` WHERE id < 8 AND id % 2 = 0")
          }
          // Both rows of the last two files: the two files are removed.
          sql(s"DELETE FROM delta.`$path` WHERE id >= ${numFiles * 2 - 4}")
          val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
          assert(files.length == numFiles - 2)
          assert(files.count(_.deletionVector != null) == 4)
        }
      }
      val crcFiles = new File(path, "_delta_log").listFiles().filter(_.getName.endsWith(".crc"))
      if (!withCrc) {
        crcFiles.foreach(f => assert(f.delete()))
      } else {
        assert(crcFiles.nonEmpty)
      }
      DeltaLog.clearCache()
      // The limit check takes the count from the CRC file exactly when the snapshot has one.
      val (kernelSnapshot, _) = loadKernelSnapshot(path)
      assert(kernelSnapshot.getCurrentCrcInfo.isPresent == withCrc)
      body(dir, path)
    }

  /**
   * Reads the table to the end and returns the number of distinct ids the stream wrote. The memory
   * sink cannot restart from a checkpoint, so a test that restarts writes to `fileSinkDir`.
   */
  private def readAll(
      dir: File,
      path: String,
      connector: String,
      options: Map[String, String] = Map.empty,
      fileSinkDir: Option[File] = None): Long = {
    val queryName = s"max_files_$connector"
    val reader = spark.readStream.options(options)
    // The V2 connector reads a path table through the catalog.
    val source = if (connector == "V2") {
      reader.table(s"delta.`$path`")
    } else {
      reader.format("delta").load(path)
    }
    val writer = source.writeStream
      .option("checkpointLocation", new File(dir, s"checkpoint-$connector").toString)
    val query = fileSinkDir match {
      case Some(out) => writer.format("parquet").start(out.getCanonicalPath)
      case None => writer.format("memory").queryName(queryName).start()
    }
    try {
      query.processAllAvailable()
      val expectedSource = if (connector == "V2") "DeltaV2MicroBatchStream" else "DeltaSource"
      val execution = query.asInstanceOf[StreamingQueryWrapper].streamingQuery
      val sources = execution.committedOffsets.keysIterator.map(_.getClass.getSimpleName).toList
      assert(sources == Seq(expectedSource))
      val rows = fileSinkDir.map(out => spark.read.parquet(out.getCanonicalPath))
        .getOrElse(spark.table(queryName))
      assert(rows.count() == rows.select("id").distinct().count())
      rows.count()
    } finally {
      query.stop()
    }
  }

  private def checkTooLarge(
      error: DeltaUnsupportedOperationException,
      maxFiles: Int,
      snapshotVersion: Long): Unit =
    checkError(
      exception = error,
      condition = "DELTA_STREAMING_INITIAL_SNAPSHOT_TOO_LARGE",
      sqlState = Some("54000"),
      parameters = Map(
        // The table path depends on the temporary directory.
        "tablePath" -> ".*table/?",
        "snapshotVersion" -> snapshotVersion.toString,
        "maxFiles" -> maxFiles.toString),
      matchPVals = true)

  private def latestVersion(path: String): Long = DeltaLog.forTable(spark, path).update().version

  /** Sets numFiles in the CRC file of the latest version, so a test can see which count is used. */
  private def setCrcNumFiles(path: String, crcNumFiles: Long): Unit = {
    val log = DeltaLog.forTable(spark, path)
    val version = log.update().version
    val checksum = log.readChecksum(version).getOrElse(fail(s"No CRC file at version $version"))
    // Kernel rejects a CRC whose numFiles disagrees with its file list, so the list goes too.
    val patched = JsonUtils.toJson(checksum.copy(numFiles = crcNumFiles, allFiles = None))
    log.store.write(
      FileNames.checksumFile(log.logPath, version), Iterator(patched), overwrite = true,
      log.newDeltaHadoopConf())
    DeltaLog.clearCache()
  }

  /** Loads the latest Kernel snapshot of the table, with the KernelContext that loaded it. */
  private def loadKernelSnapshot(path: String): (SnapshotImpl, KernelContext) = {
    val kernelContext = new KernelContext(Map.empty, LogStore(spark))
    val kernelSnapshot = TableManager.loadSnapshot(path).build(kernelContext.getDefaultEngine())
      .asInstanceOf[SnapshotImpl]
    (kernelSnapshot, kernelContext)
  }

  /** Reads the table with a V2 stream and checks that it fails with the file limit. */
  private def assertStreamTooLarge(
      dir: File,
      path: String,
      maxFiles: Int,
      options: Map[String, String] = Map.empty,
      fileSinkDir: Option[File] = None): Unit = {
    // The initial snapshot of the stream is the latest version when the stream starts.
    val snapshotVersion = latestVersion(path)
    val error =
      intercept[StreamingQueryException](readAll(dir, path, "V2", options, fileSinkDir))
    val cause = Iterator.iterate[Throwable](error)(_.getCause).takeWhile(_ != null)
      .collectFirst { case e: DeltaUnsupportedOperationException => e }
      .getOrElse(fail("Expected DELTA_STREAMING_INITIAL_SNAPSHOT_TOO_LARGE", error))
    checkTooLarge(cause, maxFiles, snapshotVersion)
  }

  for (withCrc <- Seq(true, false)) {
    test(s"V2 initial snapshot with more files than the limit - CRC: $withCrc") {
      withManyFileTable(withCrc) { (dir, path) =>
        withSQLConf(maxFilesKey -> "10") {
          withConnector("V2") {
            assertStreamTooLarge(dir, path, maxFiles = 10)
          }
        }
      }
    }

    test(s"V2 initial snapshot at the limit and one file over it - CRC: $withCrc") {
      withManyFileTable(withCrc) { (dir, path) =>
        withConnector("V2") {
          withSQLConf(maxFilesKey -> numFiles.toString) {
            assert(readAll(dir, path, "V2") == numFiles)
          }
          withSQLConf(maxFilesKey -> (numFiles - 1).toString) {
            assertStreamTooLarge(new File(dir, "over"), path, maxFiles = numFiles - 1)
          }
        }
      }
    }
  }

  test("a batch read before the stream does not bypass the limit") {
    withManyFileTable() { (dir, path) =>
      withSQLConf(maxFilesKey -> "10") {
        withConnector("V2") {
          assert(spark.read.table(s"delta.`$path`").count() == numFiles)
          assertStreamTooLarge(dir, path, maxFiles = 10)
        }
      }
    }
  }

  test("only the initial snapshot of a V2 stream applies the limit") {
    withManyFileTable() { (_, path) =>
      withSQLConf(maxFilesKey -> "10") {
        val (kernelSnapshot, kernelContext) = loadKernelSnapshot(path)
        val snapshot = new DeltaV2Snapshot(kernelSnapshot, kernelContext)
        // Other callers of allFiles, such as numOfFiles, have no limit.
        assert(snapshot.allFiles.count() == numFiles)
        val error = intercept[DeltaUnsupportedOperationException] {
          snapshot.failIfMoreFilesThan(maxFiles = 10)
        }
        checkTooLarge(error, maxFiles = 10, kernelSnapshot.getVersion)
      }
    }
  }

  test("a V2 change data feed stream applies the limit to its initial snapshot") {
    withManyFileTable(enableCdf = true) { (dir, path) =>
      withSQLConf(maxFilesKey -> "10") {
        withConnector("V2") {
          assertStreamTooLarge(dir, path, maxFiles = 10, Map("readChangeFeed" -> "true"))
        }
      }
    }
  }

  test("a restart with a higher limit reads every row once") {
    withManyFileTable() { (dir, path) =>
      withConnector("V2") {
        val output = new File(dir, "output")
        withSQLConf(maxFilesKey -> "10") {
          assertStreamTooLarge(dir, path, maxFiles = 10, fileSinkDir = Some(output))
        }
        // The failed start committed no batch, so the restart reads the initial snapshot.
        withSQLConf(maxFilesKey -> "100") {
          assert(readAll(dir, path, "V2", fileSinkDir = Some(output)) == numFiles)
        }
      }
    }
  }

  test("a restart inside the initial snapshot checks the limit again") {
    withManyFileTable() { (dir, path) =>
      withConnector("V2") {
        val output = new File(dir, "output")
        // One batch of 5 files, so the checkpoint stops inside the initial snapshot.
        val query = spark.readStream.option("maxFilesPerTrigger", "5")
          .table(s"delta.`$path`")
          .writeStream.format("parquet")
          .option("checkpointLocation", new File(dir, "checkpoint-V2").toString)
          .trigger(Trigger.ProcessingTime("1 hour"))
          .start(output.getCanonicalPath)
        try {
          eventually(timeout(streamingTimeout)) {
            assert(query.recentProgress.exists(_.batchId == 0))
          }
        } finally {
          query.stop()
        }
        assert(spark.read.parquet(output.getCanonicalPath).count() == 5)
        withSQLConf(maxFilesKey -> "10") {
          assertStreamTooLarge(dir, path, maxFiles = 10, fileSinkDir = Some(output))
        }
        withSQLConf(maxFilesKey -> "100") {
          assert(readAll(dir, path, "V2", fileSinkDir = Some(output)) == numFiles)
        }
      }
    }
  }

  test("a schema-tracked restart over the limit fails before it replaces the schema log entry") {
    withManyFileTable() { (dir, path) =>
      val log = DeltaLog.forTable(spark, path)
      val seedSnapshot = log.update()
      val schemaLocation = new File(dir, "checkpoint-V2/_schema_location").getCanonicalPath
      def schemaLog: DeltaSourceMetadataTrackingLog = DeltaSourceMetadataTrackingLog.create(
        spark, schemaLocation, log.unsafeVolatileTableId, log.dataPath.toString, Map.empty)
      // The seed has no source metadata path, so the stream must not check it.
      withSQLConf(
          DeltaSQLConf.DELTA_STREAMING_SCHEMA_TRACKING_METADATA_PATH_CHECK_ENABLED.key -> "false") {
        // The entry of a stream that failed before it committed a batch: the schema of version 0.
        schemaLog.writeNewMetadata(PersistedMetadata(
          log.unsafeVolatileTableId,
          seedSnapshot.version,
          seedSnapshot.schema.json,
          seedSnapshot.metadata.partitionSchema.json,
          sourceMetadataPath = ""))
        val trackedEntry = schemaLog.getCurrentTrackedMetadata
        assert(trackedEntry.map(_.deltaCommitVersion).contains(seedSnapshot.version))
        // A newer schema, so the initial snapshot of the restart no longer matches the entry.
        withConnector("V1") {
          sql(s"ALTER TABLE delta.`$path` ADD COLUMNS (extra STRING)")
        }
        withSQLConf(maxFilesKey -> "10") {
          withConnector("V2") {
            assertStreamTooLarge(
              dir, path, maxFiles = 10, Map("schemaTrackingLocation" -> schemaLocation))
          }
        }
        // The limit fails the load of the initial snapshot before the entry can be replaced.
        assert(schemaLog.getCurrentTrackedMetadata == trackedEntry)
      }
    }
  }

  for (withCrc <- Seq(true, false)) {
    test(s"a later snapshot with removes and deletion vectors - CRC: $withCrc") {
      withManyFileTable(withCrc, withRemovesAndDvs = true) { (dir, path) =>
        val activeFiles = numFiles - 2
        assert(latestVersion(path) == 3)
        val rows = spark.read.format("delta").load(path).count()
        withConnector("V2") {
          withSQLConf(maxFilesKey -> activeFiles.toString) {
            assert(readAll(dir, path, "V2") == rows)
          }
          withSQLConf(maxFilesKey -> (activeFiles - 1).toString) {
            assertStreamTooLarge(new File(dir, "over"), path, maxFiles = activeFiles - 1)
          }
        }
      }
    }
  }

  test("the CRC fast path skips the scan") {
    withManyFileTable() { (_, path) =>
      // A CRC that claims one file: the check passes only if it does not count all the files.
      setCrcNumFiles(path, crcNumFiles = 1)
      val (kernelSnapshot, kernelContext) = loadKernelSnapshot(path)
      assert(kernelSnapshot.getCurrentCrcInfo.get.getNumFiles == 1)
      new DeltaV2Snapshot(kernelSnapshot, kernelContext).failIfMoreFilesThan(maxFiles = 10)
      // Without the CRC, the scan counts all the files.
      new File(path, "_delta_log").listFiles().filter(_.getName.endsWith(".crc"))
        .foreach(f => assert(f.delete()))
      val (scannedSnapshot, scannedContext) = loadKernelSnapshot(path)
      assert(!scannedSnapshot.getCurrentCrcInfo.isPresent)
      val error = intercept[DeltaUnsupportedOperationException] {
        new DeltaV2Snapshot(scannedSnapshot, scannedContext).failIfMoreFilesThan(maxFiles = 10)
      }
      checkTooLarge(error, maxFiles = 10, scannedSnapshot.getVersion)
    }
  }

  test("a restart after the initial snapshot is not blocked by a lower limit") {
    withManyFileTable() { (dir, path) =>
      withConnector("V2") {
        val output = new File(dir, "output")
        assert(readAll(dir, path, "V2", fileSinkDir = Some(output)) == numFiles)
        withConnector("V1") {
          spark.range(numFiles, numFiles + 1).write.format("delta").mode("append").save(path)
        }
        // The stream is past its initial snapshot, so the limit does not apply to the restart.
        withSQLConf(maxFilesKey -> "10") {
          assert(readAll(dir, path, "V2", fileSinkDir = Some(output)) == numFiles + 1)
        }
      }
    }
  }

  test("V2 initial snapshot within the default limit") {
    withManyFileTable() { (dir, path) =>
      withConnector("V2") {
        assert(readAll(dir, path, "V2") == numFiles)
      }
    }
  }

  test("V2 with startingVersion skips the initial snapshot and its limit") {
    withManyFileTable() { (dir, path) =>
      withSQLConf(maxFilesKey -> "10") {
        withConnector("V2") {
          assert(readAll(dir, path, "V2", Map("startingVersion" -> "0")) == numFiles)
        }
      }
    }
  }

  test("V1 does not apply the limit") {
    withManyFileTable() { (dir, path) =>
      withSQLConf(maxFilesKey -> "10") {
        withConnector("V1") {
          assert(readAll(dir, path, "V1") == numFiles)
        }
      }
    }
  }
}
