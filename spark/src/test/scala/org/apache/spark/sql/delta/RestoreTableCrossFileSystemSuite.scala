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
import java.net.URI

import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.{DeltaSQLCommandTest, DeltaSQLTestUtils}
import org.apache.hadoop.fs.Path

import org.apache.spark.sql.{DataFrame, QueryTest}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.test.SharedSparkSession

/**
 * RESTORE on a table whose data files are on another Hadoop file system than the table itself.
 *
 * A SHALLOW CLONE stores absolute paths into its source table. When the clone is on another
 * file system (another S3 bucket, another scheme, another HDFS cluster), each data file must be
 * checked on the file system of its own path. Here the source table is on `file:` and the clone
 * is on `fake:` ([[FakeFileSystem]]), which rejects `file:` paths with "Wrong FS", the same way
 * one S3A bucket rejects the paths of another bucket.
 */
class RestoreTableCrossFileSystemSuite
  extends QueryTest
  with SharedSparkSession
  with DeltaSQLTestUtils
  with DeltaSQLCommandTest {

  private val fakeFileSystemConfs: Seq[(String, String)] = Seq(
    "fs.fake.impl" -> classOf[FakeFileSystem].getName,
    "fs.fake.impl.disable.cache" -> "true",
    "fs.AbstractFileSystem.fake.impl" -> classOf[FakeAbstractFileSystem].getName)

  /** The directory `dir`, reached through the `fake:` file system. */
  private def fakePath(dir: File): String = s"fake://${dir.toURI.getPath.stripSuffix("/")}"

  private def readTable(path: String): DataFrame = spark.read.format("delta").load(path)

  /** Creates a table of ids 0 to 9 in two data files, without deletion vectors. */
  private def createSourceTable(path: String): Unit = {
    sql(
      s"""CREATE TABLE delta.`$path` USING delta
         |TBLPROPERTIES ('${DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key}' = 'false')
         |AS SELECT id FROM range(0, 10, 1, 2)""".stripMargin)
  }

  private def shallowClone(source: String, target: String): Unit = {
    sql(s"CREATE TABLE delta.`$target` SHALLOW CLONE delta.`$source`")
  }

  private def restore(path: String, version: Long): Unit = {
    sql(s"RESTORE TABLE delta.`$path` TO VERSION AS OF $version")
  }

  /** The local file of `file`, a data file with a relative path of the table in `dir`. */
  private def localFile(dir: File, file: AddFile): File = new File(dir, new URI(file.path).getPath)

  /** Scheme of each data file path in the latest snapshot of the table at `path`. */
  private def dataFileSchemes(path: String): Set[String] = {
    DeltaLog.forTable(spark, path).update().allFiles.collect()
      .map(f => Option(new URI(f.path).getScheme).getOrElse("<relative>"))
      .toSet
  }

  /**
   * Runs `f(sourcePath, clonePath)` with a source table on `file:` and its shallow clone on
   * `fake:`, in two different directories.
   */
  private def withCrossFileSystemClone(f: (String, String) => Unit): Unit = {
    withTempDir { sourceDir =>
      withTempDir { cloneDir =>
        withSQLConf(fakeFileSystemConfs: _*) {
          val source = sourceDir.getCanonicalPath
          val clone = fakePath(cloneDir)
          createSourceTable(source)
          shallowClone(source, clone)
          // Precondition of every test here: the clone's data files are absolute `file:` paths,
          // while the clone itself is on `fake:`.
          assert(DeltaLog.forTable(spark, clone).dataPath.toUri.getScheme === "fake")
          assert(dataFileSchemes(clone) === Set("file"))
          f(source, clone)
        }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Reproduction of the bug: these tests fail with "Wrong FS" when RESTORE checks every file
  // on the file system of the table.
  // ---------------------------------------------------------------------------------------------

  test("restore a shallow clone on another file system than its source") {
    withCrossFileSystemClone { (source, clone) =>
      val sourceVersion = DeltaLog.forTable(spark, source).update().version

      sql(s"DELETE FROM delta.`$clone` WHERE id = 1")
      checkAnswer(readTable(clone), spark.range(10).where("id != 1").toDF())

      restore(clone, 0)

      checkAnswer(readTable(clone), spark.range(10).toDF())
      assert(DeltaLog.forTable(spark, clone).update().version === 2)
      // RESTORE of the clone does not change the source.
      assert(DeltaLog.forTable(spark, source).update().version === sourceVersion)
      checkAnswer(readTable(source), spark.range(10).toDF())
    }
  }

  test("restore a shallow clone on another file system still reports missing source files") {
    withCrossFileSystemClone { (_, clone) =>
      val cloneFiles = DeltaLog.forTable(spark, clone).update().allFiles.collect()
      sql(s"DELETE FROM delta.`$clone`")
      // Remove one of the source's data files that version 0 of the clone needs.
      val missingFile = new File(new URI(cloneFiles.head.path))
      assert(missingFile.delete())

      val e = intercept[IllegalArgumentException] {
        restore(clone, 0)
      }
      assert(e.getMessage.contains("Not all files from version 0 are available"))
      assert(e.getMessage.contains(cloneFiles.head.path))
      assert(!e.getMessage.contains(cloneFiles.last.path))
      assert(DeltaLog.forTable(spark, clone).update().version === 1)
    }
  }

  test("restore a shallow clone on another file system adds back files of both file systems") {
    // One RESTORE adds back the source's files (absolute `file:` paths) and a file of the clone
    // itself (a relative path, on `fake:`): each one must be checked on its own file system.
    // One partition puts the files of both file systems in the same task, where a file system
    // chosen once per task, or cached under a wrong key, would check some of them on the other.
    withSQLConf(
        DeltaSQLConf.DELTA_SNAPSHOT_PARTITIONS.key -> "1",
        SQLConf.SHUFFLE_PARTITIONS.key -> "1") {
      withCrossFileSystemClone { (_, clone) =>
        sql(s"INSERT INTO delta.`$clone` SELECT id FROM range(10, 15, 1, 1)")
        assert(dataFileSchemes(clone) === Set("file", "<relative>"))
        sql(s"DELETE FROM delta.`$clone`")
        checkAnswer(readTable(clone), Seq.empty)

        restore(clone, 1)

        checkAnswer(readTable(clone), spark.range(15).toDF())
        assert(dataFileSchemes(clone) === Set("file", "<relative>"))
        assert(DeltaLog.forTable(spark, clone).update().version === 3)
      }
    }
  }

  test("restore a table with an absolute path without a scheme on the default file system") {
    // Delta reads an absolute path without a scheme on `fs.defaultFS` (here `file:`): the snapshot
    // qualifies it with that file system. On a table on another file system (here `fake:`),
    // RESTORE must check the file on `fs.defaultFS` too.
    withTempDir { dir =>
      withSQLConf(fakeFileSystemConfs: _*) {
        val path = fakePath(dir)
        createSourceTable(path)
        val deltaLog = DeltaLog.forTable(spark, path)
        val file = deltaLog.update().allFiles.collect().head
        val pathWithoutScheme = new Path(localFile(dir, file).getAbsolutePath).toUri.toString
        assert(new URI(pathWithoutScheme).getScheme === null)
        deltaLog.startTransaction().commit(
          Seq(file.removeWithTimestamp(), file.copy(path = pathWithoutScheme)),
          DeltaOperations.ManualUpdate)
        assert(dataFileSchemes(path) === Set("file", "<relative>"))
        sql(s"DELETE FROM delta.`$path`")

        restore(path, 1)

        checkAnswer(readTable(path), spark.range(10).toDF())
        assert(dataFileSchemes(path) === Set("file", "<relative>"))
        assert(deltaLog.update().version === 3)
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Regression tests: behaviour that worked before the fix and must not change.
  // ---------------------------------------------------------------------------------------------

  test("restore a shallow clone on the same file system as its source") {
    withTempDir { sourceDir =>
      withTempDir { cloneDir =>
        val source = sourceDir.getCanonicalPath
        val clone = cloneDir.getCanonicalPath
        createSourceTable(source)
        shallowClone(source, clone)
        assert(dataFileSchemes(clone) === Set("file"))

        sql(s"DELETE FROM delta.`$clone` WHERE id = 1")
        restore(clone, 0)

        checkAnswer(readTable(clone), spark.range(10).toDF())
      }
    }
  }

  test("restore to a version with a missing data file fails") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createSourceTable(path)
      val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
      assert(files.length === 2)
      assert(dataFileSchemes(path) === Set("<relative>"))
      sql(s"DELETE FROM delta.`$path`")
      val missingFile = localFile(dir, files.head)
      assert(missingFile.delete())

      val e = intercept[IllegalArgumentException] {
        restore(path, 0)
      }
      assert(e.getMessage.contains("Not all files from version 0 are available"))
      assert(e.getMessage.contains(files.head.path))
      assert(!e.getMessage.contains(files.last.path))
      assert(DeltaLog.forTable(spark, path).update().version === 1)
    }
  }

  test(s"restore to a version with a missing data file with ${SQLConf.IGNORE_MISSING_FILES.key}") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      createSourceTable(path)
      val files = DeltaLog.forTable(spark, path).update().allFiles.collect()
      assert(files.length === 2)
      sql(s"DELETE FROM delta.`$path`")
      assert(localFile(dir, files.head).delete())

      withSQLConf(SQLConf.IGNORE_MISSING_FILES.key -> "true") {
        restore(path, 0)
        // Both files are restored to the log, but scans skip the missing one. `collect()` and not
        // `count()`, which Delta can answer from the file statistics without reading the files.
        assert(DeltaLog.forTable(spark, path).update().numOfFiles === 2)
        assert(readTable(path).collect().length === 5)
      }
    }
  }
}
