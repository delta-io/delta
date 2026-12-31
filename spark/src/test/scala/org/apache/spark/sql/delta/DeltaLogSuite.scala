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

import java.io.{BufferedReader, File, InputStreamReader, IOException}
import java.nio.charset.StandardCharsets
import java.util.{Locale, Optional}

import scala.collection.JavaConverters._
import scala.language.postfixOps

import com.databricks.spark.util.Log4jUsageLogger
import org.apache.spark.sql.delta.DeltaOperations.Truncate
import org.apache.spark.sql.delta.DeltaTestUtils.createTestAddFile
import org.apache.spark.sql.delta.actions._
import org.apache.spark.sql.delta.coordinatedcommits.{CatalogManagedTableUtils, CatalogManagedTestBaseSuite, InMemoryCommitCoordinator, TrackingCommitCoordinatorClient}
import org.apache.spark.sql.delta.deletionvectors.{RoaringBitmapArray, RoaringBitmapArrayFormat}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.FileSizeHistogram
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest
import org.apache.spark.sql.delta.test.DeltaSQLTestUtils
import org.apache.spark.sql.delta.test.DeltaTestImplicits._
import org.apache.spark.sql.delta.util.{FileActionPathIndex, FileNames, JsonUtils, SamePathFileActionMetrics}
import com.fasterxml.jackson.databind.ObjectMapper
import com.fasterxml.jackson.module.scala.DefaultScalaModule
import io.delta.storage.commit.{CommitCoordinatorClient, TableDescriptor}
import org.apache.hadoop.fs.Path
import org.apache.hadoop.fs.permission.FsPermission

import org.apache.spark.rdd.RDD
import org.apache.spark.sql._
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.catalyst.expressions.JsonToStructs
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession
import org.apache.spark.sql.types.NullType
import org.apache.spark.unsafe.types.UTF8String
import org.apache.spark.util.Utils

// scalastyle:off: removeFile
class DeltaLogSuite extends QueryTest
  with SharedSparkSession
  with DeltaSQLCommandTest
  with CatalogManagedTestBaseSuite
  with DeltaCheckpointTestUtils
  with DeltaSQLTestUtils {


  protected val testOp = Truncate()

  private def trackCommitStatsBlob(operation: => Unit): String = {
    Log4jUsageLogger.track(operation).filter(_.tags.get("opType").contains("delta.commit.stats"))
      .last.blob
  }

  for (enabled <- Seq(true, false)) {
    def whenEnabled(value: Long): Option[Long] = if (enabled) Some(value) else None

    test(s"CommitStats for an append and a DV DELETE, DV-aware metrics = $enabled") {
      withSQLConf(
          DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> enabled.toString,
          DeltaSQLConf.DELTA_FILE_SIZE_HISTOGRAM_ENABLED.key -> "true",
          DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "true",
          DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true",
          DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false") {
        withTempDir { dir =>
          val path = dir.getCanonicalPath
          val table = s"delta.`$path`"
          spark.range(0, 4, 1, 1).write.format("delta").save(path)
          val log = DeltaLog.forTable(spark, dir)
          val blob = trackCommitStatsBlob {
            spark.range(4, 8, 1, 1).write.format("delta").mode("append").save(path)
          }
          val append = JsonUtils.fromJson[CommitStats](blob)
          assert(append.numAdd === 1 && append.numRemove === 0 && append.bytesNew > 0)
          assert(append.bytesRemoved === whenEnabled(0L))
          assert(append.addFilesHistogram.get.fileCounts.sum === 1L)
          assert(append.removeFilesHistogram.get.fileCounts.sum === 0L)
          assert(append.numDeletionVectorsAdded === whenEnabled(0L))
          assert(append.numDeletionVectorsRemoved === whenEnabled(0L))
          assert(append.numDeletionVectorsBytesAdded === whenEnabled(0L))
          assert(append.numDeletionVectorsBytesRemoved === whenEnabled(0L))
          if (!enabled) {
            val json = JsonUtils.mapper.readTree(blob)
            Seq("bytesRemoved", "numDeletionVectorsAdded", "numDeletionVectorsRemoved",
              "numDeletionVectorsBytesAdded", "numDeletionVectorsBytesRemoved").foreach { field =>
              assert(!json.has(field), field)
            }
          }

          sql(s"DELETE FROM $table WHERE id = 4")
          val deleted = JsonUtils.fromJson[CommitStats](trackCommitStatsBlob {
            sql(s"DELETE FROM $table WHERE id = 5").collect()
          })
          val actions = log.getChanges(deleted.commitVersion).next()._2
          val adds = actions.collect { case a: AddFile => a }
          val removes = actions.collect { case r: RemoveFile => r }
          assert(adds.size === 1 && removes.size === 1 && adds.head.path === removes.head.path)
          val addedDV = adds.head.deletionVector
          val removedDV = removes.head.deletionVector
          assert(addedDV != null && removedDV != null && addedDV != removedDV)
          val physicalCount = if (enabled) 0L else 1L
          assert(deleted.numAdd === physicalCount && deleted.numRemove === physicalCount)
          assert(deleted.bytesNew === (if (enabled) 0L else adds.head.size))
          assert(deleted.bytesRemoved === whenEnabled(0L))
          assert(deleted.addFilesHistogram.get.fileCounts.sum === physicalCount)
          assert(deleted.removeFilesHistogram.get.fileCounts.sum === physicalCount)
          assert(deleted.numDeletionVectorsAdded === whenEnabled(1L))
          assert(deleted.numDeletionVectorsRemoved === whenEnabled(1L))
          assert(deleted.numDeletionVectorsBytesAdded === whenEnabled(addedDV.sizeInBytes))
          assert(deleted.numDeletionVectorsBytesRemoved === whenEnabled(removedDV.sizeInBytes))
        }
      }
    }

    test(s"CommitStats for OPTIMIZE with more removes than adds, DV-aware metrics = $enabled") {
      withSQLConf(
          DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> enabled.toString,
          DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false",
          DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "false",
          DeltaSQLConf.DELTA_OPTIMIZE_MIN_FILE_SIZE.key -> "1048576",
          DeltaSQLConf.DELTA_OPTIMIZE_MAX_FILE_SIZE.key -> "1048576") {
        withTempDir { dir =>
          val path = dir.getCanonicalPath
          // Catalog-managed tables disallow OPTIMIZE. Run this metric test on a path table.
          withoutDefaultCCTableFeature {
            spark.range(0, 4, 1, 1).write.format("delta").save(path)
          }
          spark.range(4, 8, 1, 1).write.format("delta").mode("append").save(path)
          val log = DeltaLog.forTable(spark, dir)
          val inputs = log.update().allFiles.collect()
          assert(inputs.length === 2)
          val stats = JsonUtils.fromJson[CommitStats](trackCommitStatsBlob {
            sql(s"OPTIMIZE delta.`$path`").collect()
          })
          val actions = log.getChanges(stats.commitVersion).next()._2
          val adds = actions.collect { case a: AddFile => a }
          val removes = actions.collect { case r: RemoveFile => r }
          assert(adds.size === 1 && !adds.head.dataChange)
          assert(removes.size === 2 && removes.forall(r => !r.dataChange))
          assert(removes.map(_.path).toSet === inputs.map(_.path).toSet)
          assert(stats.numAdd === 1 && stats.numRemove === 2)
          assert(stats.bytesNew === 0L)
          assert(stats.bytesRemoved === whenEnabled(inputs.map(_.size).sum))
        }
      }
    }
  }

  test("CommitStats for a DV UPDATE with more adds than removes") {
    withSQLConf(
        DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> "true",
        DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "true",
        DeltaSQLConf.UPDATE_USE_PERSISTENT_DELETION_VECTORS.key -> "true") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(0, 4, 1, 1).write.format("delta").save(path)
        val log = DeltaLog.forTable(spark, dir)
        val original = log.update().allFiles.head()
        val stats = JsonUtils.fromJson[CommitStats](trackCommitStatsBlob {
          sql(s"UPDATE delta.`$path` SET id = 10 WHERE id = 1").collect()
        })
        val actions = log.getChanges(stats.commitVersion).next()._2
        val adds = actions.collect { case a: AddFile => a }
        val removes = actions.collect { case r: RemoveFile => r }
        assert(adds.size === 2 && removes.map(_.path) === Seq(original.path))
        assert(adds.exists(a => a.path == original.path && a.deletionVector != null))
        assert(stats.numAdd === 1 && stats.numRemove === 0)
        assert(stats.bytesNew === adds.find(_.path != original.path).get.size)
        assert(stats.bytesRemoved.contains(0L))
      }
    }
  }

  for (histogramsEnabled <- Seq(true, false)) {
    test(s"Mixed same-path commit reports physical file metrics, histograms = $histogramsEnabled") {
      withSQLConf(
          DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> "true",
          DeltaSQLConf.DELTA_FILE_SIZE_HISTOGRAM_ENABLED.key -> histogramsEnabled.toString,
          DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "true") {
        withTempDir { dir =>
          val log = DeltaLog.forTable(spark, dir)
          spark.range(0).write.format("delta").save(dir.getCanonicalPath)
          val paired: AddFile = createTestAddFile("paired", size = 400L,
            stats = """{"numRecords":2}""")
          val smallRemove = createTestAddFile("small-remove", size = 100L)
          val largeRemove = createTestAddFile("large-remove", size = 14000L)
          log.startTransaction().commit(Seq(paired, smallRemove, largeRemove),
            DeltaOperations.ManualUpdate)

          val bitmap = RoaringBitmapArray(0L)
          val dv = DeletionVectorDescriptor.inlineInLog(
            bitmap.serializeAsByteArray(RoaringBitmapArrayFormat.Portable), bitmap.cardinality)
          val (pairedAdd, pairedRemove) = paired.removeRows(
            dv, updateStats = true)
          val events = Log4jUsageLogger.track {
            log.startTransaction().commit(Seq(pairedAdd, pairedRemove, smallRemove.remove,
              largeRemove.remove, createTestAddFile("small-add", size = 300L),
              createTestAddFile("another-small-add", size = 200L),
              createTestAddFile("large-add", size = 12000L)), DeltaOperations.ManualUpdate)
          }
          val stats = events.filter(_.tags.get("opType").contains("delta.commit.stats"))
            .map(e => JsonUtils.fromJson[CommitStats](e.blob)).last
          assert(stats.numAdd === 3 && stats.numRemove === 2)
          assert(stats.bytesNew === 12500L && stats.bytesRemoved.contains(14100L))
          assert(stats.numDeletionVectorsAdded.contains(1L))
          assert(stats.numDeletionVectorsBytesAdded.exists(_ == dv.sizeInBytes.toLong))
          assert(stats.numDeletionVectorsRemoved.contains(0L))
          assert(stats.numDeletionVectorsBytesRemoved.contains(0L))
          if (histogramsEnabled) {
            val bounds = IndexedSeq(0L, 8192L, 16384L)
            assert(stats.addFilesHistogram.contains(
              FileSizeHistogram(bounds, Array(2L, 1L, 0L), Array(500L, 12000L, 0L))))
            assert(stats.removeFilesHistogram.contains(
              FileSizeHistogram(bounds, Array(1L, 1L, 0L), Array(100L, 14000L, 0L))))
          } else {
            assert(stats.addFilesHistogram.isEmpty && stats.removeFilesHistogram.isEmpty)
          }
        }
      }
    }
  }

  for (metricsEnabled <- Seq(true, false)) {
    test(s"Mixed same-path commit with dataChange=false, DV-aware metrics = $metricsEnabled") {
      withSQLConf(
          DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> metricsEnabled.toString,
          DeltaSQLConf.DELTA_FILE_SIZE_HISTOGRAM_ENABLED.key -> "true",
          DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "true") {
        withTempDir { dir =>
          val log = DeltaLog.forTable(spark, dir)
          spark.range(0).write.format("delta").save(dir.getCanonicalPath)
          // Both encodings delete the same row, so replacing the DV preserves the logical data.
          val bitmap = RoaringBitmapArray(0L)
          def dv(format: RoaringBitmapArrayFormat.Value): DeletionVectorDescriptor =
            DeletionVectorDescriptor.inlineInLog(
              bitmap.serializeAsByteArray(format), bitmap.cardinality)
          val paired: AddFile = createTestAddFile("paired", size = 400L,
            stats = """{"numRecords":2,"tightBounds":false}""")
            .copy(deletionVector = dv(RoaringBitmapArrayFormat.Native))
          val emptyFile = createTestAddFile("empty", size = 100L, stats = """{"numRecords":0}""")
          log.startTransaction().commit(Seq(paired, emptyFile), DeltaOperations.ManualUpdate)

          val (add, remove) = paired.removeRows(
            dv(RoaringBitmapArrayFormat.Portable), updateStats = true, dataChange = false)
          val actions = Seq(remove, emptyFile.removeWithTimestamp(dataChange = false), add)
          val events = Log4jUsageLogger.track {
            log.startTransaction().commit(actions, DeltaOperations.ManualUpdate)
          }
          val stats = events.filter(_.tags.get("opType").contains("delta.commit.stats"))
            .map(e => JsonUtils.fromJson[CommitStats](e.blob)).last
          assert(stats.bytesNew === 0L)
          if (metricsEnabled) {
            assert(stats.numAdd === 0 && stats.numRemove === 1)
            assert(stats.bytesRemoved.contains(emptyFile.size))
            assert(stats.addFilesHistogram.get.fileCounts.sum === 0L)
            assert(stats.removeFilesHistogram.get.fileCounts.sum === 1L)
            assert(stats.numDeletionVectorsAdded.contains(1L))
            assert(stats.numDeletionVectorsRemoved.contains(1L))
            assert(stats.numDeletionVectorsBytesAdded.contains(
              add.deletionVector.sizeInBytes.toLong))
            assert(stats.numDeletionVectorsBytesRemoved.contains(
              paired.deletionVector.sizeInBytes.toLong))
          } else {
            assert(stats.numAdd === 1 && stats.numRemove === 2)
            assert(stats.addFilesHistogram.get.fileCounts.sum === 1L)
            assert(stats.removeFilesHistogram.get.fileCounts.sum === 2L)
            assert(stats.bytesRemoved.isEmpty)
            assert(stats.numDeletionVectorsAdded.isEmpty && stats.numDeletionVectorsRemoved.isEmpty)
            assert(stats.numDeletionVectorsBytesAdded.isEmpty)
            assert(stats.numDeletionVectorsBytesRemoved.isEmpty)
          }
        }
      }
    }
  }

  test("large mixed commit excludes same-path pairs from file metrics") {
    withSQLConf(
        DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> "true",
        DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "true") {
      withTempDir { dir =>
        spark.range(0).write.format("delta").save(dir.getCanonicalPath)
        val log = DeltaLog.forTable(spark, new Path(dir.getCanonicalPath))
        val count = 4097
        val files: Seq[AddFile] = (0 until count).map { i =>
          createTestAddFile(s"paired-$i.parquet", size = i + 1L, stats = """{"numRecords":2}""")
        }
        val removed = createTestAddFile("removed.parquet", size = 31L)
        val added = createTestAddFile("added.parquet", size = 47L)
        val version = log.startTransaction().commit(files :+ removed, DeltaOperations.ManualUpdate)
        val bitmap = RoaringBitmapArray(0L)
        val dv = DeletionVectorDescriptor.inlineInLog(
          bitmap.serializeAsByteArray(RoaringBitmapArrayFormat.Portable), bitmap.cardinality)
        val (adds, removes) = files.map(_.removeRows(
          dv, updateStats = true)).unzip
        val actions = removes.reverse ++ Seq(removed.remove, added) ++ adds
        val events = Log4jUsageLogger.track {
          val txn = log.startTransaction()
          // A caller knew its original inputs were one-sided. The final actions now include pairs.
          val committed = txn.withKnownFileMetrics(Seq(added), SamePathFileActionMetrics.empty) {
            txn.commit(actions, DeltaOperations.ManualUpdate)
          }
          assert(committed === version + 1)
        }
        assert(log.update().version === version + 1)
        val event = events.filter(_.tags.get("opType").contains("delta.commit.stats")).last
        val stats = JsonUtils.fromJson[CommitStats](event.blob)
        assert(stats.numAdd === 1 && stats.numRemove === 1)
        assert(stats.bytesNew === 47L && stats.bytesRemoved.contains(31L))
        assert(stats.numDeletionVectorsAdded.contains(count.toLong))
      }
    }
  }

  test("file metrics count adjacent and separated pairs exactly once") {
    val a = createTestAddFile("a", size = 2L)
    val b = createTestAddFile("b", size = 3L, dataChange = false)
    val c = createTestAddFile("c", size = 5L)
    val d = createTestAddFile("d", size = 7L)
    val e = createTestAddFile("e", size = 11L)
    val actions: Seq[Action] = Seq(c.remove, a.remove, a, d.remove, b, b.remove, e, c)
    val pairs = Vector.newBuilder[(Long, Boolean, Long)]
    FileActionPathIndex.foreachMatch(actions) { (size, change, removedSize) =>
      pairs += ((size, change, removedSize))
    }
    assert(pairs.result().sortBy(_._1) === Seq((2L, true, 2L), (3L, false, 3L), (5L, true, 5L)))
    assert(FileActionPathIndex.sameMetricInputs(actions, actions.updated(2, a.copy(stats = null))))
    assert(!FileActionPathIndex.sameMetricInputs(actions, actions.updated(2, a.copy(size = 99))))
    assert(!FileActionPathIndex.sameMetricInputs(actions, actions.updated(2, a.copy(path = "z"))))
    assert(!FileActionPathIndex.sameMetricInputs(actions, actions.updated(2, a.remove)))
    val restamped = actions.updated(2, a.copy(dataChange = false))
    assert(!FileActionPathIndex.sameMetricInputs(actions, restamped))
    assert(!FileActionPathIndex.sameMetricInputs(actions, actions.tail))
  }

  test("file metrics skip verified DV pairs when probing residual paths") {
    val removed = createTestAddFile("removed").remove
    val added = createTestAddFile("added")
    val middle = Vector.tabulate(100) { i =>
      val file = createTestAddFile(s"dv-$i")
      Seq[Action](file.remove, file)
    }.flatten
    val input = Vector[Action](removed) ++ middle :+ added
    val reads = Array.fill(input.size)(0)
    val counted = new IndexedSeq[Action] {
      override def length: Int = input.size
      override def apply(i: Int): Action = {
        reads(i) += 1
        input(i)
      }
    }
    var pairs = 0
    FileActionPathIndex.foreachMatch(counted)((_, _, _) => pairs += 1)
    assert(pairs === 100)
    assert(reads.slice(1, reads.length - 1).forall(_ == 1))
  }

  test("file metrics preserve DV pairs and per-file stats in a multi-file DELETE") {
    withSQLConf(
        DeltaSQLConf.DELTA_DV_AWARE_FILE_METRICS_ENABLED.key -> "true",
        DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.defaultTablePropertyKey -> "true",
        DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true",
        DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED.key -> "false",
        DeltaSQLConf.DELTA_OPTIMIZE_WRITE_ENABLED.key -> "false") {
      withTempDir { dir =>
        val path = dir.getCanonicalPath
        spark.range(0, 16, 1, 4).write.format("delta").save(path)
        val log = DeltaLog.forTable(spark, dir)
        val before = log.update()
        val original = before.allFiles.collect().map { f =>
          f.path -> JsonUtils.mapper.readTree(f.stats)
        }.toMap
        assert(original.size === 4)
        assert(original.values.map(_.get("minValues").get("id").asLong()).toSet.size === 4)

        sql(s"DELETE FROM delta.`$path` WHERE id % 4 = 0").collect()
        val actions = log.getChanges(before.version + 1).next()._2.collect {
          case a: AddFile => a
          case r: RemoveFile => r
        }
        assert(actions.size === 2 * original.size)
        actions.grouped(2).foreach {
          case Seq(r: RemoveFile, a: AddFile) =>
            assert(r.path === a.path)
            assert(a.deletionVector != null && a.deletionVector.cardinality === 1L)
            val stats = JsonUtils.mapper.readTree(a.stats)
            assert(stats.get("minValues") === original(a.path).get("minValues"))
            assert(stats.get("maxValues") === original(a.path).get("maxValues"))
          case other => fail(s"Expected the removal and its DV replacement together: $other")
        }
      }
    }
  }

  test("file metrics count pairs across bounded in-memory batches") {
    val count = FileActionPathIndex.MaxInMemoryEntries + 1
    val files = (0 until count).map { i =>
      createTestAddFile(s"path-$i", size = i + 1L, dataChange = i % 2 == 0)
    }
    var scans = 0
    def removes: Iterator[RemoveFile] = {
      scans += 1
      files.reverseIterator.map(_.remove)
    }
    val result = SamePathFileActionMetrics.fromFileActions(
      count, files.iterator, count, removes, collectFileSizeHistograms = true)
    assert(scans === 2)
    assert(result.numAddRemovePathPairs === count.toLong)
    assert(result.addedBytes === files.map(_.size).sum)
    assert(result.dataChangeAddedBytes === files.filter(_.dataChange).map(_.size).sum)
    assert(result.removedBytes === result.addedBytes)
    for (histogram <- Seq(result.addedFileSizeHistogram, result.removedFileSizeHistogram)) {
      assert(histogram.get.fileCounts.sum === count.toLong)
      assert(histogram.get.totalBytes.sum === result.addedBytes)
    }
  }

  testDifferentCheckpoints("checkpoint", quiet = true) { (_, _) =>
    val tempDir = Utils.createTempDir()
    val log1 = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))

    (1 to 15).foreach { i =>
      val txn = log1.startTransaction()
      val file = createTestAddFile(encodedPath = i.toString) :: Nil
      val delete: Seq[Action] = if (i > 1) {
        RemoveFile(i - 1 toString, Some(System.currentTimeMillis()), true) :: Nil
      } else {
        Nil
      }
      txn.commitManually(delete ++ file: _*)
    }

    DeltaLog.clearCache()
    val log2 = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))
    assert(log2.snapshot.version == log1.snapshot.version)
    assert(log2.snapshot.allFiles.count == 1)
  }

  testDifferentCheckpoints("update deleted directory", quiet = true) { (_, _) =>
    withTempDir { dir =>
      val path = new Path(dir.getCanonicalPath)
      val log = DeltaLog.forTable(spark, path)

      // Commit data so the in-memory state isn't consistent with an empty log.
      val txn = log.startTransaction()
      val files = (1 to 10).map(f => createTestAddFile(encodedPath = f.toString))
      txn.commitManually(files: _*)
      log.checkpoint()

      val fs = path.getFileSystem(log.newDeltaHadoopConf())
      fs.delete(path, true)

      val snapshot = log.update()
      assert(snapshot.version === -1)
    }
  }

  testDifferentCheckpoints(
      "checkpoint write should use the correct Hadoop configuration") { (_, _) =>
    withTempDir { dir =>
      withSQLConf(
          "fs.AbstractFileSystem.fake.impl" -> classOf[FakeAbstractFileSystem].getName,
          "fs.fake.impl" -> classOf[FakeFileSystem].getName,
          "fs.fake.impl.disable.cache" -> "true") {
        val path = s"fake://${dir.getCanonicalPath}"
        val log = DeltaLog.forTable(spark, path)
        val txn = log.startTransaction()
        txn.commitManually(createTestAddFile())
        log.checkpoint()
      }
    }
  }

  testDifferentCheckpoints("update should pick up checkpoints", quiet = true) { (_, _) =>
    withTempDir { tempDir =>
      val log = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))
      val checkpointInterval = log.checkpointInterval()
      for (f <- 0 until (checkpointInterval * 2)) {
        val txn = log.startTransaction()
        txn.commitManually(createTestAddFile(encodedPath = f.toString))
      }

      def collectReservoirStateRDD(rdd: RDD[_]): Seq[RDD[_]] = {
        if (rdd.name != null && rdd.name.startsWith("Delta Table State")) {
          Seq(rdd) ++ rdd.dependencies.flatMap(d => collectReservoirStateRDD(d.rdd))
        } else {
          rdd.dependencies.flatMap(d => collectReservoirStateRDD(d.rdd))
        }
      }

      val numOfStateRDDs = collectReservoirStateRDD(log.snapshot.stateDS.rdd).size
      assert(numOfStateRDDs >= 1, "collectReservoirStateRDD may not work properly")
      assert(numOfStateRDDs < checkpointInterval)
    }
  }

  testDifferentCheckpoints(
      "update shouldn't pick up delta files earlier than checkpoint") { (_, _) =>
    val tempDir = Utils.createTempDir()
    val log1 = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))

    (1 to 5).foreach { i =>
      val txn = log1.startTransaction()
      val file = if (i > 1) {
        createTestAddFile(encodedPath = i.toString) :: Nil
      } else {
        Metadata(configuration = Map(DeltaConfigs.CHECKPOINT_INTERVAL.key -> "10")) :: Nil
      }
      val delete: Seq[Action] = if (i > 1) {
        RemoveFile(i - 1 toString, Some(System.currentTimeMillis()), true) :: Nil
      } else {
        Nil
      }
      txn.commitManually(delete ++ file: _*)
    }

    DeltaLog.clearCache()
    val log2 = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))

    (6 to 15).foreach { i =>
      val txn = log1.startTransaction()
      val file = createTestAddFile(encodedPath = i.toString) :: Nil
      val delete: Seq[Action] = if (i > 1) {
        RemoveFile(i - 1 toString, Some(System.currentTimeMillis()), true) :: Nil
      } else {
        Nil
      }
      txn.commitManually(delete ++ file: _*)
    }

    // Since log2 is a separate instance, it shouldn't be updated to version 15
    assert(log2.snapshot.version == 4)
    val updateLog2 = log2.update()
    assert(updateLog2.version == log1.snapshot.version, "Did not update to correct version")

    val deltas = log2.snapshot.logSegment.deltas
    assert(deltas.length === 4, "Expected 4 files starting at version 11 to 14")
    val versions = deltas.map(FileNames.deltaVersion).sorted
    assert(versions === Seq[Long](11, 12, 13, 14), "Received the wrong files for update")
  }

  testQuietly("ActionLog cache should use the normalized path as key") {
    withTempDir { tempDir =>
      val dir = tempDir.getAbsolutePath.stripSuffix("/")
      assert(dir.startsWith("/"))
      // scalastyle:off deltahadoopconfiguration
      val fs = new Path("/").getFileSystem(spark.sessionState.newHadoopConf())
      // scalastyle:on deltahadoopconfiguration
      val samePaths = Seq(
        new Path(dir + "/foo"),
        new Path(dir + "/foo/"),
        new Path(fs.getScheme + ":" + dir + "/foo"),
        new Path(fs.getScheme + "://" + dir + "/foo")
      )
      val logs = samePaths.map(DeltaLog.forTable(spark, _))
      logs.foreach { log =>
        assert(log eq logs.head)
      }
    }
  }

  testDifferentCheckpoints(
      "handle corrupted '_last_checkpoint' file", quiet = true) { (checkpointPolicy, format) =>
    withTempDir { tempDir =>
      val log = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))

      val checkpointInterval = log.checkpointInterval()
      for (f <- 0 to checkpointInterval) {
        val txn = log.startTransaction()
        txn.commitManually(createTestAddFile(encodedPath = f.toString))
      }
      val lastCheckpointOpt = log.readLastCheckpointFile()
      assert(lastCheckpointOpt.isDefined)
      val lastCheckpoint = lastCheckpointOpt.get
      import  CheckpointInstance.Format._
      val expectedCheckpointFormat = if (checkpointPolicy == CheckpointPolicy.V2) V2 else SINGLE
      assert(CheckpointInstance(lastCheckpoint).format === expectedCheckpointFormat)

      // Create an empty "_last_checkpoint" (corrupted)
      val fs = log.LAST_CHECKPOINT.getFileSystem(log.newDeltaHadoopConf())
      fs.create(log.LAST_CHECKPOINT, true /* overwrite */).close()

      // Create a new DeltaLog
      DeltaLog.clearCache()
      val log2 = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))
      // Make sure we create a new DeltaLog in order to test the loading logic.
      assert(log ne log2)

      // We should get the same metadata even if "_last_checkpoint" is corrupted.
      assert(CheckpointInstance(log2.readLastCheckpointFile().get) ===
        CheckpointInstance(lastCheckpoint.version, SINGLE))
    }
  }

  testQuietly("paths should not be canonicalized") {
    Seq("file:", "file://").foreach { scheme =>
      withTempDir { dir =>
        val log = DeltaLog.forTable(spark, dir)
        assert(new File(log.logPath.toUri).mkdirs())
        val path = "/some/unqualified/absolute/path"
        val add = AddFile(
          path, Map.empty, 100L, 10L, dataChange = true)
        val rm = RemoveFile(
          s"$path", Some(200L), dataChange = false)

        log.store.write(
          FileNames.unsafeDeltaFile(log.logPath, 0L),
          Iterator(Action.supportedProtocolVersion(
            featuresToExclude =
              Seq(CatalogManagedTableFeature) ++ AdaptiveMetadataTableFeatureBase.features),
            Metadata(), add)
            .map(a => JsonUtils.toJson(a.wrap)),
          overwrite = false,
          log.newDeltaHadoopConf())
        log.store.write(
          FileNames.unsafeDeltaFile(log.logPath, 1L),
          Iterator(JsonUtils.toJson(rm.wrap)),
          overwrite = false,
          log.newDeltaHadoopConf())

        assert(log.update().version === 1)
        assert(log.snapshot.numOfFiles === 0)
      }
    }
  }

  testQuietly("paths should not be canonicalized - special characters") {
    Seq("file:", "file://").foreach { scheme =>
      withTempDir { dir =>
        val log = DeltaLog.forTable(spark, dir)
        assert(new File(log.logPath.toUri).mkdirs())
        val path = new Path("/some/unqualified/with space/p@#h").toUri.toString
        val add = AddFile(
          path, Map.empty, 100L, 10L, dataChange = true)
        val rm = RemoveFile(
          s"$path", Some(200L), dataChange = false)

        log.store.write(
          FileNames.unsafeDeltaFile(log.logPath, 0L),
          Iterator(Action.supportedProtocolVersion(
            featuresToExclude =
              Seq(CatalogManagedTableFeature) ++ AdaptiveMetadataTableFeatureBase.features),
            Metadata(), add)
            .map(a => JsonUtils.toJson(a.wrap)),
          overwrite = false,
          log.newDeltaHadoopConf())
        log.store.write(
          FileNames.unsafeDeltaFile(log.logPath, 1L),
          Iterator(JsonUtils.toJson(rm.wrap)),
          overwrite = false,
          log.newDeltaHadoopConf())

        assert(log.update().version === 1)
        assert(log.snapshot.numOfFiles === 0)
      }
    }
  }

  test("Reject read from Delta if no path is passed") {
    val e = intercept[IllegalArgumentException](spark.read.format("delta").load()).getMessage
    assert(e.contains("'path' is not specified"))
  }

  test("do not relativize paths in RemoveFiles") {
    withTempDir { dir =>
      val log = DeltaLog.forTable(spark, dir)
      assert(new File(log.logPath.toUri).mkdirs())
      val path = new File(dir, "a/b%c/d").toURI.toString
      val rm = RemoveFile(path, Some(System.currentTimeMillis()), dataChange = true)
      log.startTransaction().commitManually(rm)

      val committedRemove = log.update(stalenessAcceptable = false).tombstones.collect().head
      assert(committedRemove.path === path)
    }
  }

  test("delete and re-add the same file in different transactions") {
    withTempDir { dir =>
      val log = DeltaLog.forTable(spark, dir)
      assert(new File(log.logPath.toUri).mkdirs())

      val add1 = createTestAddFile(modificationTime = System.currentTimeMillis())
      log.startTransaction().commitManually(add1)

      val rm = add1.remove
      log.startTransaction().commit(rm :: Nil, DeltaOperations.ManualUpdate)

      val add2 = createTestAddFile(modificationTime = System.currentTimeMillis())
      log.startTransaction().commit(add2 :: Nil, DeltaOperations.ManualUpdate)

      // Add a new transaction to replay logs using the previous snapshot. If it contained
      // AddFile("foo") and RemoveFile("foo"), "foo" would get removed and fail this test.
      val otherAdd =
        createTestAddFile(encodedPath = "bar", modificationTime = System.currentTimeMillis())
      log.startTransaction().commit(otherAdd :: Nil, DeltaOperations.ManualUpdate)

      assert(log.update().allFiles.collect().find(_.path == "foo")
        // `dataChange` is set to `false` after replaying logs.
        === Some(add2.copy(
          dataChange = false, baseRowId = Some(1), defaultRowCommitVersion = Some(2))))
    }
  }

  test("error - versions not contiguous") {
    if (catalogManagedCoordinatorBackfillBatchSize.contains(100L)) {
      cancel("Backfill size of 100 is not compatible w/ the test.")
    }
    withTempDir { dir =>
      val staleLog = DeltaLog.forTable(spark, dir)
      DeltaLog.clearCache()

      val log = DeltaLog.forTable(spark, dir)
      assert(new File(log.logPath.toUri).mkdirs())

      val metadata = Metadata(
        // Needs to manually enable ICT during manual Metadata update for CC.
        configuration = Map(DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key -> "true"))
      val add1 = AddFile("foo", Map.empty, 1L, System.currentTimeMillis(), dataChange = true)
      log.startTransaction().commit(metadata :: add1 :: Nil, DeltaOperations.ManualUpdate)

      val add2 = AddFile("bar", Map.empty, 1L, System.currentTimeMillis(), dataChange = true)
      log.startTransaction().commit(add2 :: Nil, DeltaOperations.ManualUpdate)

      val add3 = AddFile("baz", Map.empty, 1L, System.currentTimeMillis(), dataChange = true)
      log.startTransaction().commit(add3 :: Nil, DeltaOperations.ManualUpdate)

      new File(new Path(log.logPath, "00000000000000000001.json").toUri).delete()

      val ex = intercept[IllegalStateException] {
        staleLog.update()
      }
      assert(ex.getMessage.contains("Versions (0, 2) are not contiguous."))
    }
  }

  Seq("protocol", "metadata").foreach { action =>
    test(s"state reconstruction without $action should fail") {
      withTempDir { tempDir =>
        val log = DeltaLog.forTable(spark, new Path(tempDir.getCanonicalPath))
        assert(new File(log.logPath.toUri).mkdirs())
        val selectedAction = if (action == "metadata") {
          Protocol()
        } else {
          Metadata()
        }
        val file = AddFile("abc", Map.empty, 1, 1, true)
        log.store.write(
          FileNames.unsafeDeltaFile(log.logPath, 0L),
          Iterator(selectedAction, file).map(a => JsonUtils.toJson(a.wrap)),
          overwrite = false,
          log.newDeltaHadoopConf())
        val e = intercept[IllegalStateException] {
          log.update()
        }
        assert(e.getMessage === DeltaErrors.actionNotFoundException(action, 0).getMessage)
      }
    }
  }

  Seq("protocol", "metadata").foreach { action =>
    testDifferentCheckpoints(s"state reconstruction from checkpoint with" +
        s" missing $action should fail", quiet = true) { (_, _) =>
      withTempDir { tempDir =>
        import deltaImplicits._
        val staleLog = DeltaLog.forTable(spark, tempDir)
        DeltaLog.clearCache()

        val log = DeltaLog.forTable(spark, tempDir)
        assert (staleLog != log)
        val checkpointInterval = log.checkpointInterval()
        // Create a checkpoint regularly
        for (f <- 0 to checkpointInterval) {
          val txn = log.startTransaction()
          val addFile = createTestAddFile(encodedPath = f.toString)
          if (f == 0) {
            txn.commitManually(addFile)
          } else {
            txn.commit(Seq(addFile), testOp)
          }
        }

        val checksumFilePath = FileNames.checksumFile(log.logPath, log.snapshot.version)
        removeProtocolAndMetadataFromChecksumFile(checksumFilePath)

        {
          // Create an incomplete checkpoint without the action and overwrite the
          // original checkpoint
          val checkpointPathOpt =
            log.listFrom(log.snapshot.version).find(FileNames.isCheckpointFile).map(_.getPath)
          assert(checkpointPathOpt.nonEmpty)
          assert(FileNames.checkpointVersion(checkpointPathOpt.get) === log.snapshot.version)
          val checkpointPath = checkpointPathOpt.get
          def removeActionFromParquetCheckpoint(tmpCheckpoint: File): Unit = {
            val takeAction = if (action == "metadata") {
              "protocol"
            } else {
              "metadata"
            }
            val corruptedCheckpointData = spark.read.schema(SingleAction.encoder.schema)
              .parquet(checkpointPath.toString)
              .where(s"add is not null or $takeAction is not null")
              .as[SingleAction].collect()

            // Keep the add files and also filter by the additional condition
            corruptedCheckpointData.toSeq.toDS().coalesce(1).write
              .mode("overwrite").parquet(tmpCheckpoint.toString)
            val writtenCheckpoint =
              tmpCheckpoint.listFiles().toSeq.filter(_.getName.startsWith("part")).head
            val checkpointFile = new File(checkpointPath.toUri)
            new File(log.logPath.toUri).listFiles().toSeq.foreach { file =>
              if (file.getName.startsWith(".0")) {
                // we need to delete checksum files, otherwise trying to replace our incomplete
                // checkpoint file fails due to the LocalFileSystem's checksum checks.
                require(file.delete(), "Failed to delete checksum file")
              }
            }
            require(checkpointFile.delete(), "Failed to delete old checkpoint")
            require(writtenCheckpoint.renameTo(checkpointFile),
              "Failed to rename corrupt checkpoint")
          }
          if (checkpointPath.getName.endsWith("json")) {
            val conf = log.newDeltaHadoopConf()
            val filteredActions = log.store
              .read(checkpointPath, log.newDeltaHadoopConf())
              .map(Action.fromJson)
              .filter {
                case _: Protocol => action != "protocol"
                case _: Metadata => action != "metadata"
                case _ => true
              }.map(_.json)
            log.store.write(checkpointPath, filteredActions.toIterator, overwrite = true, conf)
          } else {
            withTempDir { f => removeActionFromParquetCheckpoint(f) }
          }
        }

        // Verify if the state reconstruction from the checkpoint fails.
        val e = intercept[IllegalStateException] {
          staleLog.update()
        }
        assert(e.getMessage ===
          DeltaErrors.actionNotFoundException(action, checkpointInterval).getMessage)
      }
    }
  }

  testDifferentCheckpoints("deleting and recreating a directory should" +
      " cause the snapshot to be recomputed", quiet = true) { (_, _) =>
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(10).write.format("delta").mode("append").save(path)
      spark.range(10, 20).write.format("delta").mode("append").save(path)
      val deltaLog = DeltaLog.forTable(spark, path)
      deltaLog.checkpoint()
      spark.range(20, 30).write.format("delta").mode("append").save(path)

      // Store these for later usage
      val actions = deltaLog.snapshot.stateDS.collect()
      val commitTimestamp = deltaLog.snapshot.logSegment.lastCommitFileModificationTimestamp

      checkAnswer(
        spark.read.format("delta").load(path),
        spark.range(30).toDF()
      )

      val fs = deltaLog.logPath.getFileSystem(deltaLog.newDeltaHadoopConf())

      // Now let's delete the last version
      deltaLog.store
        .listFrom(
          FileNames.listingPrefix(deltaLog.logPath, deltaLog.snapshot.version),
          deltaLog.newDeltaHadoopConf())
        .filter(!_.getPath.getName.startsWith("_"))
        .foreach(f => fs.delete(f.getPath, true))
      if (catalogManagedDefaultCreationEnabledInTests) {
        // For Catalog Managed table with a commit that is not backfilled, we can't use
        // 00000000002.json yet. Contact commit coordinator to get uuid file path to malform json
        // file.
        val oc = getCatalogManagedCommitCoordinatorClient(
          catalogName = CatalogManagedTableUtils.DEFAULT_CATALOG_NAME_FOR_TESTING)
        val tableDesc =
          new TableDescriptor(deltaLog.logPath, Optional.empty(), Map.empty[String, String].asJava)
        val commitResponse = oc.getCommits(tableDesc, 2, null)
        if (!commitResponse.getCommits.isEmpty) {
          val path = commitResponse.getCommits.asScala.last.getFileStatus.getPath
          fs.delete(path, true)
        }
        // Also deletes it from in-memory commit coordinator.
        oc.asInstanceOf[TrackingCommitCoordinatorClient]
          .delegatingCommitCoordinatorClient
          .asInstanceOf[InMemoryCommitCoordinator]
          .removeCommitTestOnly(deltaLog.logPath, 2)
      }

      // Should show up to 20
      checkAnswer(
        spark.read.format("delta").load(path),
        spark.range(20).toDF()
      )

      // Now let's delete the checkpoint and json file for version 1. We will try to list from
      // version 1, but since we can't find anything, we should start listing from version 0
      deltaLog.store
        .listFrom(
          FileNames.listingPrefix(deltaLog.logPath, 1),
          deltaLog.newDeltaHadoopConf())
        .filter(!_.getPath.getName.startsWith("_"))
        .foreach(f => fs.delete(f.getPath, true))
      if (catalogManagedDefaultCreationEnabledInTests) {
        val oc = getCatalogManagedCommitCoordinatorClient(
          catalogName = CatalogManagedTableUtils.DEFAULT_CATALOG_NAME_FOR_TESTING)
        oc.asInstanceOf[TrackingCommitCoordinatorClient]
          .delegatingCommitCoordinatorClient
          .asInstanceOf[InMemoryCommitCoordinator]
          .removeCommitTestOnly(deltaLog.logPath, 1)
      }
      checkAnswer(
        spark.read.format("delta").load(path),
        spark.range(10).toDF()
      )

      // Now let's delete that commit as well, and write a new first version
      deltaLog.listFrom(0)
        .filter(!_.getPath.getName.startsWith("_"))
        .foreach(f => fs.delete(f.getPath, false))

      assert(deltaLog.snapshot.version === 0)

      deltaLog.store.write(
        FileNames.unsafeDeltaFile(deltaLog.logPath, 0),
        actions.map(_.unwrap.json).iterator,
        overwrite = false,
        deltaLog.newDeltaHadoopConf())

      // To avoid flakiness, we manually set the modification timestamp of the file to a later
      // second
      new File(FileNames.unsafeDeltaFile(deltaLog.logPath, 0).toUri)
        .setLastModified(commitTimestamp + 5000)

      checkAnswer(
        spark.read.format("delta").load(path),
        spark.range(30).toDF()
      )
    }
  }

  test("forTableWithSnapshot should always return the latest snapshot") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(10).write.format("delta").mode("append").save(path)
      val deltaLog = DeltaLog.forTable(spark, path)
      assert(deltaLog.snapshot.version === 0)

      val (_, snapshot) = DeltaLog.withFreshSnapshot { _ =>
        // This update is necessary to advance the lastUpdatedTs beyond the start time of
        // withFreshSnapshot call.
        deltaLog.update()
        // Manually add a commit. However, the deltaLog should now be fresh enough
        // that we don't trigger another update, and thus don't find the commit.
        val add = AddFile(path, Map.empty, 100L, 10L, dataChange = true)
        deltaLog.store.write(
          FileNames.unsafeDeltaFile(deltaLog.logPath, 1L),
          Iterator(JsonUtils.toJson(add.wrap)),
          overwrite = false,
          deltaLog.newDeltaHadoopConf())
        (deltaLog, None)
      }
      assert(snapshot.version === 0)

      val deltaLog2 = DeltaLog.forTable(spark, path)
      assert(deltaLog2.snapshot.version === 0) // This shouldn't update
      val (_, snapshot2) = DeltaLog.forTableWithSnapshot(spark, path)
      assert(snapshot2.version === 1) // This should get the latest snapshot
    }
  }

  test("Delta log should handle malformed json") {
    val mapper = new ObjectMapper()
    mapper.registerModule(DefaultScalaModule)
    def testJsonCommitParser(
        path: String, func: Map[String, Map[String, String]] => String): Unit = {
      spark.range(10).write.format("delta").mode("append").save(path)
      spark.range(1).write.format("delta").mode("append").save(path)

      val log = DeltaLog.forTable(spark, path)
      var commitFilePath = FileNames.unsafeDeltaFile(log.logPath, 1L)
      if (catalogManagedDefaultCreationEnabledInTests) {
        // For Catalog Managed table with a commit that is not backfilled, we can't use
        // 00000000001.json yet. Contact commit coordinator to get uuid file path to malform json
        // file.
        val oc = getCatalogManagedCommitCoordinatorClient(
          catalogName = CatalogManagedTableUtils.DEFAULT_CATALOG_NAME_FOR_TESTING)
        val tableDesc =
          new TableDescriptor(log.logPath, Optional.empty(), Map.empty[String, String].asJava)
        val commitResponse = oc.getCommits(tableDesc, 1, null)
        if (!commitResponse.getCommits.isEmpty) {
          commitFilePath = commitResponse.getCommits.asScala.head.getFileStatus.getPath
        }
      }
      val fs = log.logPath.getFileSystem(log.newDeltaHadoopConf())
      val stream = fs.open(commitFilePath)
      val reader = new BufferedReader(new InputStreamReader(stream, StandardCharsets.UTF_8))
      val commitInfo = reader.readLine() + "\n"
      val addFile = reader.readLine()
      stream.close()

      val map = mapper.readValue(addFile, classOf[Map[String, Map[String, String]]])
      val output = fs.create(commitFilePath, true)
      output.write(commitInfo.getBytes(StandardCharsets.UTF_8))
      output.write(func(map).getBytes(StandardCharsets.UTF_8))
      output.close()
      DeltaLog.clearCache()

      val parser = JsonToStructs(
        schema = Action.logSchema,
        options = DeltaLog.jsonCommitParseOption,
        child = null,
        timeZoneId = Some(spark.sessionState.conf.sessionLocalTimeZone))

      val it = log.store.readAsIterator(commitFilePath, log.newDeltaHadoopConf())
      try {
        it.foreach { json =>
          val utf8json = UTF8String.fromString(json)
          parser.nullSafeEval(utf8json).asInstanceOf[InternalRow]
        }
      } finally {
        it.close()
      }
    }

    // Parser should succeed when AddFile in json commit has missing fields
    withTempDir { dir =>
      testJsonCommitParser(dir.toString, (content: Map[String, Map[String, String]]) => {
        mapper.writeValueAsString(Map("add" -> content("add").-("path").-("size"))) + "\n"
      })
    }

    // Parser should succeed when AddFile in json commit has extra fields
    withTempDir { dir =>
      testJsonCommitParser(dir.toString, (content: Map[String, Map[String, String]]) => {
        mapper.writeValueAsString(Map("add" -> content("add"). +("random" -> "field"))) + "\n"
      })
    }

    // Parser should succeed when AddFile in json commit has mismatched schema
    withTempDir { dir =>
      val json = """{"x": 1, "y": 2, "z": [10, 20]}"""
      testJsonCommitParser(dir.toString, (content: Map[String, Map[String, String]]) => {
        mapper.writeValueAsString(Map("add" -> content("add").updated("path", json))) + "\n"
      })
    }

    // Parser should throw exception when AddFile is a bad json
    withTempDir { dir =>
      val e = intercept[Throwable] {
        testJsonCommitParser(dir.toString, (content: Map[String, Map[String, String]]) => {
          "bad json{{{"
        })
      }
      assert(e.getMessage.contains("FAILFAST"))
    }
  }

  test("DeltaLog cache size should honor config limit") {
    def assertCacheSize(expected: Long): Unit = {
      for (_ <- 1 to 6) {
        withTempDir(dir => {
          val path = dir.getCanonicalPath
          spark.range(10).write.format("delta").mode("append").save(path)
        })
      }
      assert(DeltaLog.cacheSize === expected)
    }
    DeltaLog.unsetCache()
    withSQLConf(DeltaSQLConf.DELTA_LOG_CACHE_SIZE.key -> "4") {
      assertCacheSize(4)
      DeltaLog.unsetCache()
      // the larger of SQLConf and env var is adopted
      try {
        System.getProperties.setProperty("delta.log.cacheSize", "5")
        assertCacheSize(5)
      } finally {
        System.getProperties.remove("delta.log.cacheSize")
      }
    }

    // assert timeconf returns correct value
    withSQLConf(DeltaSQLConf.DELTA_LOG_CACHE_RETENTION_MINUTES.key -> "100") {
      assert(spark.sessionState.conf.getConf(
        DeltaSQLConf.DELTA_LOG_CACHE_RETENTION_MINUTES) === 100)
    }
  }

  test("DeltaLog should create log directory when ensureLogDirectory is called") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      val log = DeltaLog.forTable(spark, new Path(path))
      log.createLogDirectoriesIfNotExists()

      val logPath = log.logPath
      val fs = logPath.getFileSystem(log.newDeltaHadoopConf())
      assert(fs.exists(logPath), "Log path should exist.")
      assert(fs.getFileStatus(logPath).isDirectory, "Log path should be a directory")
      val commitPath = FileNames.commitDirPath(logPath)
      assert(fs.exists(commitPath), "Commit path should exist.")
      assert(fs.getFileStatus(commitPath).isDirectory, "Commit path should be a directory")
    }
  }

  test("DeltaLog should throw exception when unable to create log directory " +
      "with filesystem IO Exception") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      val log = DeltaLog.forTable(spark, new Path(path))
      val fs = log.logPath.getFileSystem(log.newDeltaHadoopConf())

      // create a file in place of what should be the directory.
      // Attempting to create a child file/directory should fail and throw an IOException.
      fs.create(log.logPath)

      val e = intercept[DeltaIOException] {
        log.createLogDirectoriesIfNotExists()
      }
      checkError(e, "DELTA_CANNOT_CREATE_LOG_PATH", "42KD5", Map("path" -> log.logPath.toString))
      e.getCause match {
        case e: IOException =>
          assert(e.getMessage.contains("Parent path is not a directory"))
        case _ =>
          fail(s"Expected IOException, got ${e.getCause}")
      }
    }
  }

  test("spark does not change path in Delta Log") {
    withTempDir { dir =>
      spark.sql(s"CREATE TABLE delta.`${dir.getCanonicalPath}` (id INT) USING DELTA")

      val absolutePath = "/tmp/file.parquet"

      val addFiles = Seq(
        AddFile(
          path = absolutePath,
          partitionValues = Map.empty,
          size = 1L,
          modificationTime = 1L,
          dataChange = true,
          stats = "{\"numRecords\": 1}"
        ))
      val deltaLog = DeltaLog.forTable(spark, dir.getCanonicalPath)
      deltaLog.startTransaction().commit(addFiles, DeltaOperations.ManualUpdate)

      assert(deltaLog.snapshot.allFiles.head.path == absolutePath)
    }
  }

  test("getCommitsInVersionRange returns the requested contiguous version range") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      val log = DeltaLog.forTable(spark, new Path(path))
      val commits = DeltaFileProviderUtils.getCommitsInVersionRange(
        spark, log, startVersion = 1, endVersion = 3, catalogTableOpt = None)
      // The range read returns exactly the requested contiguous versions, in ascending order, and
      // every commit in the range yields a non-empty action list.
      assert(commits.map(_.version) === Seq(1, 2, 3))
      assert(commits.forall(_.getActionsIterator().processAndClose(_.nonEmpty)))
    }
  }

  test("parallelReadAndParseDeltaFilesAsIterator reads the same commits as" +
      "getCommitsInVersionRange") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      spark.range(0, 1).write.format("delta").mode("overwrite").save(path)
      val log = DeltaLog.forTable(spark, new Path(path))
      val commits = DeltaFileProviderUtils.getCommitsInVersionRange(
        spark, log, startVersion = 1, endVersion = 3, catalogTableOpt = None)
      assert(commits.map(_.version) === Seq(1, 2, 3))
      // Reading the commits serially and in parallel must yield identical actions per version, and
      // parallelReadAndParseDeltaFilesAsIterator must preserve the input order.
      val expected =
        commits.map(c => c.version -> c.getActionsIterator().processAndClose(_.toList))
      val parallelActions =
        DeltaFileProviderUtils.parallelReadAndParseDeltaFilesAsIterator(spark, commits)
          .map(_.processAndClose(_.toList))
      val actual = commits.map(_.version).zip(parallelActions)
      assert(actual === expected)
    }
  }

  test("checksum file should contain protocol and metadata") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.USE_PROTOCOL_AND_METADATA_FROM_CHECKSUM_ENABLED.key -> "true"
    ) {
      withTempDir { dir =>
        val path = new Path("file://" + dir.getAbsolutePath)
        val log = DeltaLog.forTable(spark, path)

        val txn = log.startTransaction()
        val files = (1 to 10).map(f => createTestAddFile(encodedPath = f.toString))
        txn.commitManually(files: _*)
        val metadata = log.snapshot.metadata
        val protocol = log.snapshot.protocol
        DeltaLog.clearCache()

        val readLog = DeltaLog.forTable(spark, path)
        val checksum = readLog.snapshot.checksumOpt.get
        assert(checksum.metadata != null)
        assert(checksum.protocol != null)
        assert(checksum.metadata.equals(metadata))
        assert(checksum.protocol.equals(protocol))
      }
    }
  }

  test("checksum reader should be able to read incomplete checksum file without " +
    "protocol and metadata") {
    withSQLConf(
      DeltaSQLConf.DELTA_WRITE_CHECKSUM_ENABLED.key -> "true",
      DeltaSQLConf.USE_PROTOCOL_AND_METADATA_FROM_CHECKSUM_ENABLED.key -> "true"
    ) {
      withTempDir { dir =>
        val path = new Path("file://" + dir.getAbsolutePath)
        val log = DeltaLog.forTable(spark, path)

        val txn = log.startTransaction()
        val files = (1 to 10).map(f => createTestAddFile(encodedPath = f.toString))
        txn.commitManually(files: _*)
        val metadata = log.snapshot.metadata
        val protocol = log.snapshot.protocol
        DeltaLog.clearCache()
        val checksumFilePath = FileNames.checksumFile(log.logPath, 0L)
        removeProtocolAndMetadataFromChecksumFile(checksumFilePath)

        val readLog = DeltaLog.forTable(spark, path)
        val checksum = readLog.snapshot.checksumOpt.get
        assert(checksum.metadata == null)
        assert(checksum.protocol == null)

        // check we are still able to read protocol and metadata from checkpoint
        assert(readLog.snapshot.metadata.equals(metadata))
        assert(readLog.snapshot.protocol.equals(protocol))
      }
    }
  }

  private def testCreateDataFrame(shouldDropNullTypeColumns: Boolean): Unit = {
    withSQLConf(DeltaSQLConf.DELTA_CREATE_DATAFRAME_DROP_NULL_COLUMNS.key ->
      shouldDropNullTypeColumns.toString) {
      withTempDir { tempDir =>
        spark.sql("select CAST(null as VOID) as nullTypeCol, id from range(10)")
          .write
          .format("delta")
          .mode("append")
          .save(tempDir.getCanonicalPath)
        val deltaLog = DeltaLog.forTable(spark, tempDir)
        val df = deltaLog.createDataFrame(deltaLog.update(), Seq.empty, isStreaming = false)
        val nullTypeFields = df.schema.filter(_.dataType == NullType)
        if (shouldDropNullTypeColumns) {
          assert(nullTypeFields.isEmpty)
        } else {
          assert(nullTypeFields.size == 1)
        }
      }
    }
  }

  test("DeltaLog.createDataFrame should drop null columns with feature flag") {
    testCreateDataFrame(shouldDropNullTypeColumns = true)
  }

  test("DeltaLog.createDataFrame should not drop null columns without feature flag") {
    testCreateDataFrame(shouldDropNullTypeColumns = false)
  }

  /**
   * Creates a delta table with `numVersions + 1` commits (1 CREATE + `numVersions` INSERTs, so
   * versions `0..numVersions`), then deletes the requested commit JSON files so the next
   * listing returns a non-contiguous sequence. Returns the [[DeltaLog]] of the resulting table.
   */
  private def createDeltaTableWithCommitGaps(
      tableDir: File,
      numVersions: Int,
      versionsToDelete: Seq[Long]): DeltaLog = {
    val log = DeltaLog.forTable(spark, tableDir.getCanonicalPath)
    spark.sql(s"CREATE TABLE delta.`${tableDir.getCanonicalPath}` (id INT) USING delta")
    (1 to numVersions).foreach { i =>
      spark.sql(s"INSERT INTO delta.`${tableDir.getCanonicalPath}` VALUES ($i)")
    }
    val fs = log.logPath.getFileSystem(log.newDeltaHadoopConf())
    versionsToDelete.foreach { v =>
      val deltaFile = FileNames.unsafeDeltaFile(log.logPath, v)
      assert(fs.delete(deltaFile, false),
        s"failed to delete $deltaFile when seeding commit gaps for the test")
    }
    log
  }

  for (api <- Seq("getChangeLogFiles", "getChanges")) {
    test(s"$api: failOnGapsInTests=true records the gap usage event and then throws") {
      withTempDir { tableDir =>
        val log = createDeltaTableWithCommitGaps(
          tableDir, numVersions = 10, versionsToDelete = Seq(0, 1, 2, 3, 7))
        val records = Log4jUsageLogger.track {
          withSQLConf(
              DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_LOG_GAPS.key -> "true",
              DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key -> "true") {
            val e = intercept[IllegalStateException] {
              val iter =
                if (api == "getChangeLogFiles") log.getChangeLogFiles(startVersion = 0)
                else log.getChanges(startVersion = 0)
              // Consume the iterator. We expect a gap between version 6 and version 8 (we
              // deleted version 7); the iterator starts at version 4 because versions 0..3
              // were deleted (no constraint on the first emitted version).
              iter.toList
            }
            assert(e.getMessage.contains("expected 7"))
            assert(e.getMessage.contains("got 8"))
          }
        }
        val gapEvents = records.filter(
          _.tags.get("opType").contains("delta.getChangeLogFiles.versionGap"))
        assert(gapEvents.size === 1,
          "FATAL mode must still emit the gap usage event before throwing, " +
            s"got: $gapEvents")
      }
    }

    test(s"$api: logGaps=true (failOnGapsInTests=false) throttles to at most 2 even with 4 gaps") {
      // Versions present after deletion: 2,3,4,7,8,9,11,12,13,15,16,19,20. Deleting 0/1 just
      // shifts the start (no gap fires for the unconstrained first emit). The four honest gaps
      // are 4->7, 9->11, 13->15, 16->19. The ThrottledEventLogger caps emission at the first 2.
      withTempDir { tableDir =>
        val log = createDeltaTableWithCommitGaps(
          tableDir, numVersions = 20, versionsToDelete = Seq(0, 1, 5, 6, 10, 14, 17, 18))
        val records = Log4jUsageLogger.track {
          withSQLConf(
              DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_LOG_GAPS.key -> "true",
              DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key -> "false") {
            val iter =
              if (api == "getChangeLogFiles") log.getChangeLogFiles(startVersion = 0)
              else log.getChanges(startVersion = 0)
            iter.toList // force-consume so all gaps are observed
          }
        }
        val gapEvents = records.filter(
          _.tags.get("opType").contains("delta.getChangeLogFiles.versionGap"))
        assert(gapEvents.size === 2,
          s"expected the throttler to cap at 2 gap events despite 4 underlying gaps, " +
            s"got ${gapEvents.size}: $gapEvents")

        // The two events that survive throttling are the first two encountered, in order.
        val payloads = gapEvents.map(r => JsonUtils.fromJson[Map[String, Any]](r.blob))
        assert(payloads(0)("prevVersion").toString == "4" &&
            payloads(0)("nextVersion").toString == "7",
          s"first gap event should describe the 4->7 gap, got: ${payloads(0)}")
        assert(payloads(1)("prevVersion").toString == "9" &&
            payloads(1)("nextVersion").toString == "11",
          s"second gap event should describe the 9->11 gap, got: ${payloads(1)}")
      }
    }

    test(s"$api: both switches off skips the check entirely") {
      withTempDir { tableDir =>
        val log = createDeltaTableWithCommitGaps(
          tableDir, numVersions = 10, versionsToDelete = Seq(0, 1, 2, 3, 7))
        val records = Log4jUsageLogger.track {
          withSQLConf(
              DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_LOG_GAPS.key -> "false",
              DeltaSQLConf.DELTA_GET_CHANGE_LOG_FILES_FAIL_ON_GAPS_IN_TESTS.key -> "false") {
            val iter =
              if (api == "getChangeLogFiles") log.getChangeLogFiles(startVersion = 0)
              else log.getChanges(startVersion = 0)
            iter.toList // must not throw
          }
        }
        val gapEvents = records.filter(
          _.tags.get("opType").contains("delta.getChangeLogFiles.versionGap"))
        assert(gapEvents.isEmpty,
          s"expected no gap events when both switches are off, got: $gapEvents")
      }
    }
  }

}

class DeltaLogWithCatalogOwnedBatch1Suite extends DeltaLogSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)
}

class DeltaLogWithCatalogOwnedBatch2Suite extends DeltaLogSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(2)
}

class DeltaLogWithCatalogOwnedBatch100Suite extends DeltaLogSuite {
  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(100)
}
