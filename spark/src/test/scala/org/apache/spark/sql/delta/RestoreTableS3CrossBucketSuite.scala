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

import java.net.URI

import scala.jdk.CollectionConverters._

import org.apache.spark.sql.delta.DeltaTestUtils.BOOLEAN_DOMAIN
import org.apache.spark.sql.delta.actions.{AddFile, DeletionVectorDescriptor}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.{DeltaSQLCommandTest, DeltaSQLTestUtils}
import org.apache.spark.sql.delta.util.DeltaFileOperations
import io.delta.storage.integration.S3NativeTestFixture
import io.delta.storage.integration.S3NativeTestFixture.{Abort, Complete, Copy, Delete, Head, Initiate, Part, Put}

import org.apache.spark.sql.{DataFrame, QueryTest, Row}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * RESTORE of a SHALLOW CLONE in another S3 bucket than its source, through the real Hadoop S3A
 * file system: each bucket is served by its own in-process S3 endpoint ([[S3NativeTestFixture]]),
 * so S3A creates one file system per bucket, as with two buckets on AWS. S3A rejects the paths of
 * another bucket with "Wrong FS", so RESTORE must check each data file on the file system of its
 * own bucket.
 */
class RestoreTableS3CrossBucketSuite
  extends QueryTest
  with SharedSparkSession
  with DeltaSQLTestUtils
  with DeltaSQLCommandTest {

  private val sourceBucket = "delta-source"
  private val cloneBucket = "delta-clone"
  private val sourcePath = s"s3a://$sourceBucket/source"
  private val clonePath = s"s3a://$cloneBucket/clone"

  /** The operations of [[S3NativeTestFixture]] that change objects. */
  private val writeOperations = Set(Put, Initiate, Part, Complete, Abort, Copy, Delete, "DELETE")

  /** The two partition values of a partitioned table: both have characters to escape. */
  private val partitionValues = Seq("a b%c", "d=e/f:g")

  private def readTable(path: String): DataFrame = spark.read.format("delta").load(path)

  private def restore(path: String, version: Long): Unit = {
    sql(s"RESTORE TABLE delta.`$path` TO VERSION AS OF $version")
  }

  /**
   * Creates a table of ids 0 to 9 in two data files, partitioned by a string column with values
   * to escape if `partitioned`. [[S3NativeTestFixture]] returns a fixed `Last-Modified` for every
   * object, which Delta reads as the commit timestamps: long retentions keep time travel (and so
   * RESTORE) to these commits allowed, and their log files. SHALLOW CLONE copies the properties
   * to the clone.
   */
  private def createSourceTable(path: String, dvEnabled: Boolean, partitioned: Boolean): Unit = {
    val (partitioning, partitionColumn) = if (partitioned) {
      ("PARTITIONED BY (part)",
        s", CASE WHEN id < 5 THEN '${partitionValues(0)}' ELSE '${partitionValues(1)}' END AS part")
    } else {
      ("", "")
    }
    sql(
      s"""CREATE TABLE delta.`$path` USING delta $partitioning
         |TBLPROPERTIES (
         |  '${DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key}' = '$dvEnabled',
         |  '${DeltaConfigs.TOMBSTONE_RETENTION.key}' = 'interval 36500 days',
         |  '${DeltaConfigs.LOG_RETENTION.key}' = 'interval 36500 days')
         |AS SELECT id$partitionColumn FROM range(0, 10, 1, 2)""".stripMargin)
  }

  private def latestFiles(path: String): Seq[AddFile] = {
    DeltaLog.forTable(spark, path).update().allFiles.collect().toSeq
  }

  /** Bucket (or `<relative>`) of each data file path in the latest snapshot of `path`. */
  private def dataFileBuckets(path: String): Set[String] = {
    latestFiles(path).map(f => Option(new URI(f.path).getAuthority).getOrElse("<relative>")).toSet
  }

  /** The S3 key of `file`, a data file of the table at `tablePath`. */
  private def key(tablePath: String, file: AddFile): String = {
    DeltaFileOperations.absolutePath(tablePath, file.path).toUri.getPath.stripPrefix("/")
  }

  /**
   * The files that RESTORE of the table at `path` to `version` adds back: those of `version`
   * that the latest snapshot does not have, with the same deletion vector.
   */
  private def filesToAddBack(path: String, version: Long): Seq[AddFile] = {
    def id(f: AddFile): (String, Option[DeletionVectorDescriptor]) =
      (f.path, Option(f.deletionVector))
    val latest = latestFiles(path).map(id).toSet
    DeltaLog.forTable(spark, path).getSnapshotAt(version).allFiles.collect().toSeq
      .filterNot(f => latest.contains(id(f)))
  }

  /** Keys of the HEAD requests that `fixture` received, from its request number `from` on. */
  private def heads(fixture: S3NativeTestFixture, from: Int): Set[String] = {
    fixture.requests.drop(from).filter(_.operation == Head).map(_.key).toSet
  }

  /** Whether `fixture` received a data file, and not a checkpoint of the Delta log. */
  private def wroteDataFile(fixture: S3NativeTestFixture): Boolean = {
    fixture.requests.exists { r =>
      r.operation == Put && r.key.endsWith(".parquet") && !r.key.contains("/_delta_log/")
    }
  }

  /**
   * Runs `f(sourceFixture, cloneFixture)` with a source table at [[sourcePath]] in one S3 bucket
   * and its shallow clone at [[clonePath]] in another bucket, each served by its own endpoint:
   * the clone's bucket gets it through the per-bucket option `fs.s3a.bucket.<name>.endpoint`.
   * Then checks that the commands on the clone sent no request that changes the source's
   * bucket.
   */
  private def withCrossBucketClone(dvEnabled: Boolean, partitioned: Boolean = false)(
      f: (S3NativeTestFixture, S3NativeTestFixture) => Unit): Unit = {
    val source = new S3NativeTestFixture(bucket = sourceBucket)
    try {
      val clone = new S3NativeTestFixture(bucket = cloneBucket)
      try {
        val confs = S3NativeTestFixture.configuration(source.endpoint).iterator().asScala
          .map(e => e.getKey -> e.getValue).toSeq :+
          (s"fs.s3a.bucket.$cloneBucket.endpoint" -> clone.endpoint)
        withSQLConf(confs: _*) {
          try {
            createSourceTable(sourcePath, dvEnabled, partitioned)
            val sourceRequests = source.requests.length
            sql(s"CREATE TABLE delta.`$clonePath` SHALLOW CLONE delta.`$sourcePath`")
            // Precondition of every test here: the clone is in its own bucket and holds no data
            // file of its own, only absolute paths into the source's table.
            assert(DeltaLog.forTable(spark, clonePath).dataPath.toUri.getAuthority === cloneBucket)
            assert(latestFiles(clonePath).forall(_.path.startsWith(s"$sourcePath/")))
            assert(!wroteDataFile(clone))

            f(source, clone)

            val writes = source.requests.drop(sourceRequests)
              .filter(r => writeOperations.contains(r.operation))
            assert(writes.isEmpty, s"Requests that change the source's bucket: $writes")
          } finally {
            DeltaLog.clearCache()
          }
        }
        assert(source.handlerErrors.isEmpty, source.handlerErrors.mkString("\n"))
        assert(clone.handlerErrors.isEmpty, clone.handlerErrors.mkString("\n"))
      } finally {
        clone.close()
      }
    } finally {
      source.close()
    }
  }

  for (dvEnabled <- BOOLEAN_DOMAIN) {
    test(s"restore a shallow clone in another S3 bucket than its source - dv=$dvEnabled") {
      withCrossBucketClone(dvEnabled) { (source, _) =>
        val sourceVersion = DeltaLog.forTable(spark, sourcePath).update().version
        sql(s"DELETE FROM delta.`$clonePath` WHERE id = 1")
        checkAnswer(readTable(clonePath), spark.range(10).where("id != 1").toDF())
        val addedBack = filesToAddBack(clonePath, 0)
        assert(addedBack.nonEmpty)
        val from = source.requests.length

        restore(clonePath, 0)

        // Each file added back is checked with a HEAD request to its own bucket.
        assert(addedBack.map(key(clonePath, _)).toSet.subsetOf(heads(source, from)))
        checkAnswer(readTable(clonePath), spark.range(10).toDF())
        assert(dataFileBuckets(clonePath) === Set(sourceBucket))
        assert(DeltaLog.forTable(spark, clonePath).update().version === 2)
        assert(DeltaLog.forTable(spark, sourcePath).update().version === sourceVersion)
        checkAnswer(readTable(sourcePath), spark.range(10).toDF())
      }
    }
  }

  test("restore a shallow clone in another S3 bucket adds back files of both buckets") {
    // One partition puts the files of both buckets in the same task, where a file system chosen
    // once per task, or cached by scheme only, would check some of them in the other bucket.
    withSQLConf(
        DeltaSQLConf.DELTA_SNAPSHOT_PARTITIONS.key -> "1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      withCrossBucketClone(dvEnabled = false) { (source, clone) =>
        sql(s"INSERT INTO delta.`$clonePath` SELECT id FROM range(10, 15, 1, 1)")
        assert(wroteDataFile(clone))
        assert(dataFileBuckets(clonePath) === Set(sourceBucket, "<relative>"))
        sql(s"DELETE FROM delta.`$clonePath`")
        val (sourceFiles, cloneFiles) =
          filesToAddBack(clonePath, 1).partition(f => new URI(f.path).isAbsolute)
        assert(sourceFiles.nonEmpty && cloneFiles.nonEmpty)
        val (fromSource, fromClone) = (source.requests.length, clone.requests.length)

        restore(clonePath, 1)

        assert(sourceFiles.map(key(clonePath, _)).toSet.subsetOf(heads(source, fromSource)))
        assert(cloneFiles.map(key(clonePath, _)).toSet.subsetOf(heads(clone, fromClone)))
        checkAnswer(readTable(clonePath), spark.range(15).toDF())
        assert(dataFileBuckets(clonePath) === Set(sourceBucket, "<relative>"))
      }
    }
  }

  test("restore a shallow clone in another S3 bucket still reports missing source files") {
    withCrossBucketClone(dvEnabled = false) { (source, _) =>
      val cloneFiles = latestFiles(clonePath)
      sql(s"DELETE FROM delta.`$clonePath`")
      // Remove one of the source's data files that version 0 of the clone needs.
      assert(source.remove(key(clonePath, cloneFiles.head)))

      val e = intercept[IllegalArgumentException] {
        restore(clonePath, 0)
      }
      assert(e.getMessage.contains("Not all files from version 0 are available"))
      assert(e.getMessage.contains(cloneFiles.head.path))
      assert(!e.getMessage.contains(cloneFiles.last.path))
      assert(DeltaLog.forTable(spark, clonePath).update().version === 1)
    }
  }

  test("restore a shallow clone in another S3 bucket with paths to escape") {
    withCrossBucketClone(dvEnabled = false, partitioned = true) { (source, _) =>
      // Spark escapes `%`, `=`, `/` and `:` in the partition directories, then the log
      // URI-encodes the paths: the keys are only right if both are decoded.
      assert(latestFiles(clonePath).exists(_.path.contains("%20")))
      assert(latestFiles(clonePath).exists(_.path.contains("%2525")))
      sql(s"DELETE FROM delta.`$clonePath` WHERE id = 1")
      val addedBack = filesToAddBack(clonePath, 0)
      assert(addedBack.nonEmpty)
      val from = source.requests.length

      restore(clonePath, 0)

      assert(addedBack.map(key(clonePath, _)).toSet.subsetOf(heads(source, from)))
      checkAnswer(readTable(clonePath).select("id"), spark.range(10).toDF())
      checkAnswer(
        readTable(clonePath).select("part").distinct(),
        partitionValues.map(Row(_)))
    }
  }
}
