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

import java.nio.file.{Files, Paths}

import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, DomainMetadata, RemoveFile, SetTransaction}
import org.apache.spark.sql.delta.hooks.LogCompactionHook
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.util.{FileNames, JsonUtils}

import org.apache.spark.sql.QueryTest
import org.apache.spark.sql.test.SharedSparkSession

/**
 * Tests for the writing side of log compaction files: the [[LogCompaction]] writer and the
 * [[LogCompactionHook]] post-commit hook that produces `<x>.<y>.compacted.json` files.
 *
 * The reading side (consuming compaction files for snapshot construction) is covered by
 * [[DeltaLogMinorCompactionSuite]].
 */
class LogCompactionSuite extends QueryTest
  with SharedSparkSession
  with DeltaSQLCommandTest {

  /** Returns the sorted (startVersion, endVersion) ranges of compaction files on disk. */
  private def compactedRanges(deltaLog: DeltaLog): Seq[(Long, Long)] = {
    val fs = deltaLog.logPath.getFileSystem(deltaLog.newDeltaHadoopConf())
    fs.listStatus(deltaLog.logPath)
      .filter(FileNames.isCompactedDeltaFile)
      .map(f => FileNames.compactedDeltaVersions(f.getPath))
      .sorted
      .toSeq
  }

  /** Returns the sorted versions of checkpoint files on disk. */
  private def checkpointVersions(deltaLog: DeltaLog): Seq[Long] = {
    val fs = deltaLog.logPath.getFileSystem(deltaLog.newDeltaHadoopConf())
    fs.listStatus(deltaLog.logPath)
      .filter(FileNames.isCheckpointFile)
      .map(f => FileNames.checkpointVersion(f.getPath))
      .distinct
      .sorted
      .toSeq
  }

  /** Appends a single row with the given value, producing one new commit. */
  private def appendRow(path: String, value: Long): Unit = {
    spark.range(value, value + 1).write.format("delta").mode("append").save(path)
  }

  /**
   * Appends rows until the table reaches `targetVersion` (inclusive). The committed values are
   * `0..targetVersion`, one per commit, so the table contents are `spark.range(targetVersion + 1)`.
   */
  private def commitUpToVersion(path: String, targetVersion: Long): DeltaLog = {
    (0L to targetVersion).foreach(v => appendRow(path, v))
    val deltaLog = DeltaLog.forTable(spark, path)
    assert(deltaLog.update().version === targetVersion)
    deltaLog
  }

  private def withCompactionWindows(
      enabled: Option[Boolean],
      targetVersion: Long,
      expectedRanges: Seq[(Long, Long)],
      checkpointInterval: Int = 100)(check: DeltaLog => Unit): Unit = {
    val configs = Seq(
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> checkpointInterval.toString) ++
      enabled.map(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> _.toString)
    withSQLConf(configs: _*) {
      withTempDir { dir =>
        val log = commitUpToVersion(dir.getCanonicalPath, targetVersion)
        assert(compactedRanges(log) === expectedRanges)
        check(log)
      }
    }
  }

  private def captureCompactionStats(f: => Unit): LogCompactionMetrics = {
    val logs = DeltaTestUtils.collectUsageLogs("delta.logCompaction.stats")(f)
    assert(logs.size === 1, "exactly one stats event should be emitted")
    JsonUtils.mapper.readValue[LogCompactionMetrics](logs.head.blob)
  }

  test("log compaction writes are opt-in and produce full, non-overlapping windows") {
    // (useForWrites override, last commit version, expected ranges)
    val cases = Seq(
      (None, 5L, Seq.empty),
      (Some(false), 10L, Seq.empty),
      (Some(true), 4L, Seq.empty),
      (Some(true), 10L, Seq((1L, 5L), (6L, 10L))))

    cases.foreach { case (enabled, targetVersion, expectedRanges) =>
      withClue(s"useForWrites=$enabled, targetVersion=$targetVersion: ") {
        withCompactionWindows(enabled, targetVersion, expectedRanges) { log =>
          assert(checkpointVersions(log).isEmpty)
        }
      }
    }
  }

  test("produced compaction files are used for snapshot construction and preserve state") {
    withSQLConf(
      DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "true",
      DeltaConfigs.LOG_COMPACTION_INTERVAL.defaultTablePropertyKey -> "5",
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        commitUpToVersion(path, 10)

        DeltaLog.clearCache()
        val compactedSnapshot = DeltaLog.forTable(spark, path).unsafeVolatileSnapshot
        val usedCompactions = compactedSnapshot.logSegment.deltas
          .map(_.getPath)
          .filter(FileNames.isCompactedDeltaFile)
          .map(p => FileNames.compactedDeltaVersions(p))
          .sorted
        assert(usedCompactions === Seq((1L, 5L), (6L, 10L)),
          "snapshot should be backed by the compaction files instead of individual commits")

        // The snapshot built from compaction files must match the one built from raw commits.
        withSQLConf(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_READS.key -> "false") {
          DeltaLog.clearCache()
          val rawSnapshot = DeltaLog.forTable(spark, path).unsafeVolatileSnapshot
          assert(rawSnapshot.logSegment.deltas
            .forall(f => !FileNames.isCompactedDeltaFile(f.getPath)))
          assert(rawSnapshot.computeChecksum === compactedSnapshot.computeChecksum)
          checkAnswer(rawSnapshot.stateDF, compactedSnapshot.stateDF)
          checkAnswer(rawSnapshot.allFiles.toDF(), compactedSnapshot.allFiles.toDF())
        }

        checkAnswer(spark.read.format("delta").load(path), spark.range(11).toDF())
      }
    }
  }

  test("log compaction skips conflicting spellings of the same Spark path") {
    withSQLConf(
      DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "true",
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "false",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "false",
      DeltaConfigs.LOG_COMPACTION_INTERVAL.defaultTablePropertyKey -> "2") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(20).coalesce(1).write.format("delta").save(path)
        val log = DeltaLog.forTable(spark, path)
        val original = log.update().allFiles.head()
        Files.copy(Paths.get(original.absolutePath(log).toUri), dir.toPath.resolve("copy.parquet"))
        val add = original.copy(path = "z/../copy.parquet", dataChange = true)

        // The removal can use either the canonical path or a second non-canonical spelling.
        Seq("copy.parquet", "./copy.parquet").foreach { removePath =>
          log.startTransaction().commit(Seq(add), DeltaOperations.ManualUpdate)
          val stats = captureCompactionStats {
            log.startTransaction().commit(
              Seq(add.remove.copy(path = removePath)), DeltaOperations.ManualUpdate)
          }
          assert(compactedRanges(log).isEmpty)
          assert(stats.skipReason.contains(LogCompaction.SKIP_REASON_AMBIGUOUS_PATH))
        }
        DeltaLog.clearCache()
        checkAnswer(spark.read.format("delta").load(path), spark.range(20).toDF())
      }
    }
  }

  for (absolute <- DeltaTestUtils.BOOLEAN_DOMAIN) {
    test(s"log compaction skips URI-equal paths with different Spark keys: absolute=$absolute") {
      withSQLConf(
        DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "true",
        DeltaConfigs.LOG_COMPACTION_INTERVAL.defaultTablePropertyKey -> "2") {
        withTempDir { dir =>
          val path = dir.getCanonicalPath
          spark.range(20).coalesce(1).write.format("delta").save(path)
          val log = DeltaLog.forTable(spark, path)
          val original = log.update().allFiles.head()
          val copy = Files.copy(
            Paths.get(original.absolutePath(log).toUri), dir.toPath.resolve("copy+file.parquet"))
          val (first, second) = if (absolute) {
            (copy.toUri.toString, copy.toFile.toURI.toString)
          } else {
            ("copy%2Bfile.parquet", "copy%2bfile.parquet")
          }

          // The removal in [3, 4] must still cancel the add in [1, 2]. Spark can send the
          // re-add to a different partition even though Java URI equality matches both paths.
          val add = original.copy(path = first, dataChange = true)
          log.startTransaction().commit(Seq(original.remove), DeltaOperations.ManualUpdate)
          log.startTransaction().commit(Seq(add), DeltaOperations.ManualUpdate)
          log.startTransaction().commit(Seq(add.remove), DeltaOperations.ManualUpdate)
          val stats = captureCompactionStats {
            log.startTransaction().commit(
              Seq(add.copy(path = second)), DeltaOperations.ManualUpdate)
          }
          assert(stats.skipReason.contains(LogCompaction.SKIP_REASON_AMBIGUOUS_PATH))
          assert(compactedRanges(log) === Seq((1L, 2L)))
          DeltaLog.clearCache()
          checkAnswer(spark.read.format("delta").load(path), spark.range(20).toDF())
        }
      }
    }
  }

  test("non-AMT compaction skips conflicting encodings of the same deletion vector") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "false",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "false",
      DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "false") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(100).coalesce(1).write.format("delta")
          .option("delta.enableDeletionVectors", "true").save(path)
        sql(s"DELETE FROM delta.`$path` WHERE id = 33")
        val log = DeltaLog.forTable(spark, path)
        val original = log.update().allFiles.head()
        assert(original.deletionVector != null && original.deletionVector.isUuidRelative)
        log.checkpoint()

        // The checkpoint has a UUID-relative DV. A descriptor-based reader needs its removal
        // even though the re-add refers to the same physical DV by absolute path.
        val readd = original.copy(
          dataChange = true,
          deletionVector = original.deletionVector.copyWithAbsolutePath(log.dataPath))
        log.startTransaction().commit(Seq(original.remove), DeltaOperations.ManualUpdate)
        log.startTransaction().commit(Seq(readd), DeltaOperations.ManualUpdate)
        val snapshot = log.update()
        for (objectIdentity <- DeltaTestUtils.BOOLEAN_DOMAIN) {
          withSQLConf(DeltaSQLConf.DELETION_VECTORS_USE_OBJECT_IDENTITY_FOR_NON_AMT.key ->
              objectIdentity.toString) {
            val stats = captureCompactionStats {
              LogCompaction.compact(log, snapshot, 2, 3, catalogTableOpt = None)
            }
            assert(compactedRanges(log).isEmpty)
            assert(stats.skipReason.contains(LogCompaction.SKIP_REASON_AMBIGUOUS_DV))
            DeltaLog.clearCache()
            checkAnswer(
              spark.read.format("delta").load(path), spark.range(100).where("id != 33").toDF())
          }
        }
      }
    }
  }

  test("a checkpoint subsumes compaction and bounds the next window") {
    withCompactionWindows(
        enabled = Some(true),
        targetVersion = 15L,
        expectedRanges = Seq((1L, 5L), (11L, 15L)),
        checkpointInterval = 10) { log =>
      assert(checkpointVersions(log) === Seq(10L))

      DeltaLog.clearCache()
      val snapshot = DeltaLog.forTable(spark, log.dataPath).unsafeVolatileSnapshot
      assert(snapshot.logSegment.checkpointProvider.version === 10L)
      val usedCompactions = snapshot.logSegment.deltas
        .filter(FileNames.isCompactedDeltaFile)
        .map(FileNames.compactedDeltaVersions)
      assert(usedCompactions === Seq((11L, 15L)))
    }
  }

  test("hook is registered on V1 transactions") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      appendRow(path, 0)
      val txn = DeltaLog.forTable(spark, path).startTransaction()
      assert(txn.containsPostCommitHook(LogCompactionHook))
    }
  }

  test("LogCompaction.compact writes a reconciled file without commitInfo") {
    withSQLConf(
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        val deltaLog = commitUpToVersion(path, 5)

        LogCompaction.compact(deltaLog, deltaLog.update(), 1, 4, catalogTableOpt = None)

        val compactedPath = FileNames.compactedDeltaFile(deltaLog.logPath, 1, 4)
        val actions = deltaLog.store
          .read(compactedPath, deltaLog.newDeltaHadoopConf())
          .map(Action.fromJson)
        // commitInfo actions are stripped during reconciliation, just like checkpoints.
        assert(actions.forall(!_.isInstanceOf[CommitInfo]))
        assert(actions.exists(_.isInstanceOf[AddFile]))
      }
    }
  }

  test("log compaction keeps only the last removal of a logical file") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "false",
      DeltaSQLConf.INCREMENTAL_COMMIT_ENABLED.key -> "false") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        appendRow(path, 0)
        val log = DeltaLog.forTable(spark, path)
        val add = DeltaTestUtils.createTestAddFile("removed.parquet")
        val last = add.removeWithTimestamp(10L)
        Seq(add, add.removeWithTimestamp(20L), last).foreach { action =>
          log.startTransaction().commit(Seq(action), DeltaOperations.ManualUpdate)
        }

        LogCompaction.compact(log, log.update(), 1, 3, catalogTableOpt = None)
        val compacted = FileNames.compactedDeltaFile(log.logPath, 1, 3)
        val removes = log.store.read(compacted, log.newDeltaHadoopConf())
          .map(Action.fromJson).collect { case r: RemoveFile => r }
        assert(removes === Seq(last.copy(dataChange = false)))
      }
    }
  }

  test("LogCompaction.compact is a no-op when the target file already exists") {
    withSQLConf(
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        val deltaLog = commitUpToVersion(path, 5)
        val hadoopConf = deltaLog.newDeltaHadoopConf()
        val compactedPath = FileNames.compactedDeltaFile(deltaLog.logPath, 1, 4)

        // Pre-create the compaction file with sentinel content that real reconciliation would
        // never produce, so we can detect whether `compact` overwrote it.
        val sentinel = """{"sentinel":"do-not-overwrite"}"""
        deltaLog.store.write(compactedPath, Iterator(sentinel), overwrite = true, hadoopConf)

        LogCompaction.compact(deltaLog, deltaLog.update(), 1, 4, catalogTableOpt = None)

        // The existing file must be left untouched: `compact` skips when the target exists.
        assert(deltaLog.store.read(compactedPath, hadoopConf).toSeq === Seq(sentinel),
          "an existing compaction file should not be recomputed or overwritten")
      }
    }
  }

  test("LogCompaction.compact emits telemetry for completed and skipped compactions") {
    withSQLConf(
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        val deltaLog = commitUpToVersion(path, 5)
        val snapshot = deltaLog.update()

        // A completed compaction reports the range, commit/action counts, and file size.
        val completed = captureCompactionStats {
          LogCompaction.compact(deltaLog, snapshot, 1, 4, catalogTableOpt = None)
        }
        assert(completed.status === LogCompaction.STATUS_COMPLETED)
        assert(completed.skipReason.isEmpty)
        assert(completed.startVersion === 1 && completed.endVersion === 4)
        assert(completed.numCommitsCompacted === 4)
        assert(completed.numActions > 0, "the compaction should contain reconciled actions")
        assert(completed.compactedFileSizeBytes > 0, "the written file should have a size")
        assert(completed.durationMs >= 0)

        // Compacting the same range again is skipped with the target-already-exists reason.
        val skipped = captureCompactionStats {
          LogCompaction.compact(deltaLog, snapshot, 1, 4, catalogTableOpt = None)
        }
        assert(skipped.status === LogCompaction.STATUS_SKIPPED)
        assert(skipped.skipReason === Some(LogCompaction.SKIP_REASON_TARGET_EXISTS))
        assert(skipped.numCommitsCompacted === 0L)
        assert(skipped.numActions === 0L)
        assert(skipped.compactedFileSizeBytes === 0L)
      }
    }
  }

  test("compaction preserves non-trivial action types (DVs, row tracking, domain metadata, txn)") {
    withSQLConf(
      // Keep versions deterministic: no auto-compaction, and no checkpoint within the range.
      DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "false",
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        // Deletion vectors + row tracking produce non-trivial actions (DV-bearing AddFiles and
        // per-file baseRowId); domainMetadata is enabled explicitly so the raw DomainMetadata
        // commit below is allowed.
        sql(
          s"""CREATE TABLE delta.`$path` (id LONG) USING delta TBLPROPERTIES (
             |  'delta.enableDeletionVectors' = 'true',
             |  'delta.enableRowTracking' = 'true',
             |  'delta.feature.domainMetadata' = 'supported')""".stripMargin)
        spark.range(0, 50).write.format("delta").mode("append").save(path)   // v1
        spark.range(50, 100).write.format("delta").mode("append").save(path) // v2
        // v3: a partial-file delete produces deletion vectors.
        sql(s"DELETE FROM delta.`$path` WHERE id IN (3, 60)")

        val deltaLog = DeltaLog.forTable(spark, path)
        // v4: an explicit domain metadata and a transaction identifier, committed directly.
        deltaLog.startTransaction().commit(
          Seq(
            DomainMetadata("test.compaction.domain", """{"k":"v"}""", removed = false),
            SetTransaction("app-id", 7, Some(123L))),
          DeltaOperations.ManualUpdate)

        val endVersion = deltaLog.update().version
        LogCompaction.compact(deltaLog, deltaLog.update(), 1, endVersion, catalogTableOpt = None)

        // The compaction file must preserve every non-trivial action type.
        val compactedPath = FileNames.compactedDeltaFile(deltaLog.logPath, 1, endVersion)
        val actions = deltaLog.store
          .read(compactedPath, deltaLog.newDeltaHadoopConf())
          .map(Action.fromJson)
        val addFiles = actions.collect { case a: AddFile => a }
        assert(addFiles.exists(_.deletionVector != null),
          "a deletion-vector-bearing AddFile must be preserved")
        assert(addFiles.exists(_.baseRowId.isDefined),
          "row-tracking baseRowId must be preserved on AddFiles")
        assert(
          actions.collect { case d: DomainMetadata => d.domain }.contains("test.compaction.domain"),
          "domain metadata must be preserved")
        assert(
          actions.collect { case s: SetTransaction => s }
            .exists(s => s.appId == "app-id" && s.version == 7),
          "the transaction identifier must be preserved")
        assert(actions.forall(!_.isInstanceOf[CommitInfo]), "commitInfo must be stripped")

        // The snapshot built from the compaction must be identical to one built from raw commits.
        DeltaLog.clearCache()
        val compactedSnapshot = DeltaLog.forTable(spark, path).unsafeVolatileSnapshot
        assert(
          compactedSnapshot.logSegment.deltas.exists(f =>
            FileNames.isCompactedDeltaFile(f.getPath)),
          "the snapshot should be backed by the compaction file")
        withSQLConf(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_READS.key -> "false") {
          DeltaLog.clearCache()
          val rawSnapshot = DeltaLog.forTable(spark, path).unsafeVolatileSnapshot
          assert(rawSnapshot.computeChecksum === compactedSnapshot.computeChecksum)
          checkAnswer(compactedSnapshot.allFiles.toDF(), rawSnapshot.allFiles.toDF())
          assert(compactedSnapshot.domainMetadata.toSet === rawSnapshot.domainMetadata.toSet)
          assert(compactedSnapshot.setTransactions.toSet === rawSnapshot.setTransactions.toSet)
        }

        // The data must read back correctly (deleted rows excluded).
        checkAnswer(spark.read.format("delta").load(path),
          spark.range(0, 100).where("id NOT IN (3, 60)").toDF())
      }
    }
  }

  test("compaction retains a domain metadata removal whose add precedes the window") {
    withSQLConf(
      DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "false",
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        sql(s"CREATE TABLE delta.`$path` (id LONG) USING delta " +
          "TBLPROPERTIES ('delta.feature.domainMetadata' = 'supported')")           // v0
        val deltaLog = DeltaLog.forTable(spark, path)
        // v1: add the domain - this is OUTSIDE the compacted window below.
        deltaLog.startTransaction().commit(
          Seq(DomainMetadata("test.domain", """{"k":"v"}""", removed = false)),
          DeltaOperations.ManualUpdate)
        // v2: remove the domain - this is INSIDE the compacted window.
        deltaLog.startTransaction().commit(
          Seq(DomainMetadata("test.domain", "", removed = true)),
          DeltaOperations.ManualUpdate)
        spark.range(0, 1).write.format("delta").mode("append").save(path)           // v3

        val endVersion = deltaLog.update().version
        // Compact [2, endVersion]: the window contains the removal but NOT the original add.
        LogCompaction.compact(deltaLog, deltaLog.update(), 2, endVersion, catalogTableOpt = None)

        // The compaction file must carry the removal tombstone (like a RemoveFile tombstone) so it
        // suppresses the earlier add when it replaces the commit range.
        val compactedPath = FileNames.compactedDeltaFile(deltaLog.logPath, 2, endVersion)
        val actions = deltaLog.store
          .read(compactedPath, deltaLog.newDeltaHadoopConf())
          .map(Action.fromJson)
        assert(
          actions.collect { case d: DomainMetadata if d.removed => d.domain }
            .contains("test.domain"),
          "the removal tombstone for an out-of-window domain add must be preserved")

        // The compaction-backed snapshot must agree with the raw-commit snapshot: domain removed.
        DeltaLog.clearCache()
        val compactedSnapshot = DeltaLog.forTable(spark, path).unsafeVolatileSnapshot
        assert(
          compactedSnapshot.logSegment.deltas.exists(f =>
            FileNames.isCompactedDeltaFile(f.getPath)),
          "the snapshot should be backed by the compaction file")
        assert(!compactedSnapshot.domainMetadata.exists(_.domain == "test.domain"),
          "the domain must be absent (removed) in the compaction-backed snapshot")
        withSQLConf(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_READS.key -> "false") {
          DeltaLog.clearCache()
          val rawSnapshot = DeltaLog.forTable(spark, path).unsafeVolatileSnapshot
          assert(rawSnapshot.domainMetadata.map(_.domain).toSet ===
            compactedSnapshot.domainMetadata.map(_.domain).toSet)
        }
      }
    }
  }

  test("LogCompaction.compact skips a window whose commit files exceed the size guard") {
    withSQLConf(
      DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        val deltaLog = commitUpToVersion(path, 5)
        val snapshot = deltaLog.update()
        val fs = deltaLog.logPath.getFileSystem(deltaLog.newDeltaHadoopConf())
        val compactedPath = FileNames.compactedDeltaFile(deltaLog.logPath, 1, 4)

        // A 1-byte cap is exceeded by the (non-empty) window, so compaction is skipped: no file is
        // written, and a `windowTooLarge` skip event carrying the measured window size is emitted.
        val skipped = withSQLConf(
          DeltaSQLConf.DELTALOG_MINOR_COMPACTION_MAX_WINDOW_SIZE.key -> "1") {
          captureCompactionStats {
            LogCompaction.compact(deltaLog, snapshot, 1, 4, catalogTableOpt = None)
          }
        }
        assert(!fs.exists(compactedPath),
          "no compaction file should be written when the size guard trips")
        assert(skipped.status === LogCompaction.STATUS_SKIPPED)
        assert(skipped.skipReason === Some(LogCompaction.SKIP_REASON_WINDOW_TOO_LARGE))
        assert(skipped.windowSizeBytes > 1,
          "the measured window size should exceed the configured cap")

        // With the guard disabled (non-positive threshold), the same window is compacted.
        withSQLConf(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_MAX_WINDOW_SIZE.key -> "0") {
          LogCompaction.compact(deltaLog, snapshot, 1, 4, catalogTableOpt = None)
        }
        assert(fs.exists(compactedPath),
          "the window should be compacted when the size guard is disabled")
      }
    }
  }

  for (checkpoint <- Seq(false, true)) {
    test(s"size guard measures raw commits with a checkpointed snapshot: $checkpoint") {
      withSQLConf(
        DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "false",
        DeltaConfigs.CHECKPOINT_INTERVAL.defaultTablePropertyKey -> "100") {
        withTempDir { dir =>
          val path = dir.getCanonicalPath
          val deltaLog = commitUpToVersion(path, 5)
          if (checkpoint) {
            deltaLog.checkpoint()
          } else {
            LogCompaction.compact(deltaLog, deltaLog.update(), 1, 5, catalogTableOpt = None)
          }

          DeltaLog.clearCache()
          val reloadedLog = DeltaLog.forTable(spark, path)
          val snapshot = reloadedLog.update()
          if (checkpoint) {
            assert(snapshot.logSegment.checkpointProvider.version === 5L)
          } else {
            assert(snapshot.logSegment.deltas.exists(FileNames.isCompactedDeltaFile))
          }
          val fs = reloadedLog.logPath.getFileSystem(reloadedLog.newDeltaHadoopConf())
          val windowSize = (1L to 4L).map { version =>
            fs.getFileStatus(FileNames.unsafeDeltaFile(reloadedLog.logPath, version)).getLen
          }.sum
          val compactedPath = FileNames.compactedDeltaFile(reloadedLog.logPath, 1, 4)

          val skipped = withSQLConf(
            DeltaSQLConf.DELTALOG_MINOR_COMPACTION_MAX_WINDOW_SIZE.key ->
              (windowSize - 1).toString) {
            captureCompactionStats {
              LogCompaction.compact(reloadedLog, snapshot, 1, 4, catalogTableOpt = None)
            }
          }
          assert(!fs.exists(compactedPath))
          assert(skipped.skipReason === Some(LogCompaction.SKIP_REASON_WINDOW_TOO_LARGE))
          assert(skipped.windowSizeBytes === windowSize)

          val completed = withSQLConf(
            DeltaSQLConf.DELTALOG_MINOR_COMPACTION_MAX_WINDOW_SIZE.key -> windowSize.toString) {
            captureCompactionStats {
              LogCompaction.compact(reloadedLog, snapshot, 1, 4, catalogTableOpt = None)
            }
          }
          assert(fs.exists(compactedPath))
          assert(completed.status === LogCompaction.STATUS_COMPLETED)
          assert(completed.windowSizeBytes === windowSize)
        }
      }
    }
  }
}
