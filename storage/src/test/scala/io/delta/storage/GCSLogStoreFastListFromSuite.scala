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

package io.delta.storage

import java.io.{File, FileNotFoundException}
import java.nio.file.Files

import scala.collection.JavaConverters._

import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.Path
import org.scalatest.funsuite.AnyFunSuite

/**
 * Unit tests for the GCSLogStore.listFrom override, exercising the branches that
 * PublicGCSLogStoreSuite (local file system, so always the default path) and the GCS
 * integration test (real GCS) cannot cover in regular CI: the FileNotFoundException probe,
 * empty-past-latest, the flag-off and local-fs fallthroughs, and the fallback when the fast
 * path fails to link. Uses [[FakeGoogleHadoopFileSystem]] registered as the gs:// scheme.
 */
class GCSLogStoreFastListFromSuite extends AnyFunSuite {
  private val logDir = "tbl/_delta_log"

  private def v(version: Int): String = f"$logDir/$version%020d.json"

  private def gs(key: String): Path = new Path(s"gs://bucket/$key")

  private def newConf(fastListFrom: Boolean): Configuration = {
    val conf = new Configuration()
    conf.set("fs.gs.impl", classOf[FakeGoogleHadoopFileSystem].getName)
    conf.setBoolean("fs.gs.impl.disable.cache", true)
    conf.setBoolean("delta.enableFastGCSListFrom", fastListFrom)
    conf
  }

  private def listedKeys(store: GCSLogStore, conf: Configuration, path: Path): Seq[String] =
    store.listFrom(path, conf).asScala
      .map(s => s.getPath.toUri.getPath.stripPrefix("/")).toSeq

  private def listedEntries(
      store: GCSLogStore,
      conf: Configuration,
      path: Path): Seq[(String, Boolean)] =
    store.listFrom(path, conf).asScala
      .map(s => (s.getPath.toUri.getPath.stripPrefix("/"), s.isDirectory)).toSeq

  /**
   * Mimics DeltaFileOperations.recursiveListDirs / listUsingLogStore + recurseDirectories:
   * lists a starting path (either `new Path(dir, "\u0000")` for a full directory walk or
   * `new Path(dir + "\u0000")` for an incremental walk), filters hidden names (`_` / `.`),
   * and recurses into every returned directory entry using `new Path(subDir, "\u0000")`.
   */
  private def recursiveWalk(
      store: GCSLogStore,
      conf: Configuration,
      startPath: Path): Set[(String, Boolean)] = {
    def isHidden(name: String): Boolean = name.startsWith("_") || name.startsWith(".")
    def walkFrom(path: Path): Seq[(String, Boolean)] = {
      store.listFrom(path, conf).asScala.toSeq
        .filterNot(f => isHidden(f.getPath.getName))
        .flatMap { f =>
          val entry = (f.getPath.toUri.getPath.stripPrefix("/"), f.isDirectory)
          if (f.isDirectory) {
            entry +: walkFrom(new Path(f.getPath, "\u0000"))
          } else {
            Seq(entry)
          }
        }
    }
    walkFrom(startPath).toSet
  }

  test("missing parent directory throws FileNotFoundException") {
    FakeGoogleHadoopFileSystem.reset((1 to 3).map(v))
    val conf = newConf(fastListFrom = true)
    val store = new GCSLogStore(conf)
    assertThrows[FileNotFoundException] {
      store.listFrom(gs("othertable/_delta_log/00000000000000000001.json"), conf)
    }
  }

  test("listing past the latest version returns an empty iterator") {
    FakeGoogleHadoopFileSystem.reset((1 to 3).map(v))
    val conf = newConf(fastListFrom = true)
    val store = new GCSLogStore(conf)
    assert(listedKeys(store, conf, gs(v(5))).isEmpty)
    // The fast path was really taken.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.nonEmpty)
  }

  test("fast path lists the tail, ordered, inclusive of the requested version") {
    FakeGoogleHadoopFileSystem.reset((1 to 9).map(v), newPageSize = 4)
    val conf = newConf(fastListFrom = true)
    val store = new GCSLogStore(conf)
    assert(listedKeys(store, conf, gs(v(4))) == (4 to 9).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.nonEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.isEmpty)
  }

  test("fast path matches the default implementation on files and non-empty subdirectories") {
    val keys = (1 to 9).map(v) ++ Seq(
      s"$logDir/_staged_commits/${"%020d".format(9)}.uuid.json",
      "tbl/data/part-00000")
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 3)

    val fastConf = newConf(fastListFrom = true)
    val fast = listedEntries(new GCSLogStore(fastConf), fastConf, gs(v(4)))

    val slowConf = newConf(fastListFrom = false)
    val slow = listedEntries(new GCSLogStore(slowConf), slowConf, gs(v(4)))

    assert(fast == slow)
    assert(fast.contains((s"$logDir/_staged_commits", true)))
  }

  test("fast path matches default order for subdirectories with siblings below '/'") {
    val keys = Seq(
      "tbl/a-1",
      "tbl/a.b-1",
      "tbl/a.b/f1",
      "tbl/a/f1",
      "tbl/part-00000.parquet",
      "tbl/part.crc",
      "tbl/part/f1.parquet",
      "tbl/zz.parquet")
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 2)

    val fastConf = newConf(fastListFrom = true)
    val slowConf = newConf(fastListFrom = false)
    val store = new GCSLogStore(slowConf)

    for (start <- Seq("tbl/a", "tbl/part")) {
      val fast = listedEntries(store, fastConf, gs(start))
      val slow = listedEntries(store, slowConf, gs(start))
      assert(fast == slow)
    }
  }

  test("flag is read per call so session-level overrides take effect without a new LogStore") {
    FakeGoogleHadoopFileSystem.reset((1 to 3).map(v))
    val offConf = newConf(fastListFrom = false)
    val onConf = newConf(fastListFrom = true)

    // Store constructed with flag off (like DelegatingLogStore's cached per-scheme instance).
    val store = new GCSLogStore(offConf)

    assert(listedKeys(store, offConf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 1)

    // Session override enables the fast path on the same GCSLogStore instance.
    assert(listedKeys(store, onConf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.nonEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 1)

    // Session override disables it again on the same instance.
    val fastCallsBefore = FakeGoogleHadoopFileSystem.listStartingFromCalls.size
    assert(listedKeys(store, offConf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == fastCallsBefore)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 2)

    // Store constructed with flag on also honours a per-call override to false.
    FakeGoogleHadoopFileSystem.reset((1 to 3).map(v))
    val storeOn = new GCSLogStore(onConf)
    assert(listedKeys(storeOn, offConf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 1)
  }

  test("flag off uses the default implementation without creating an extra FileSystem") {
    FakeGoogleHadoopFileSystem.reset((1 to 3).map(v))
    val conf = newConf(fastListFrom = false) // fs.gs.impl.disable.cache=true
    val store = new GCSLogStore(conf)
    assert(listedKeys(store, conf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 1)
    // Only super.listFrom called path.getFileSystem(hadoopConf).
    assert(FakeGoogleHadoopFileSystem.initializeCalls == 1)
  }

  test("full-directory listing (NUL name) falls back to super.listFrom without extra FileSystem") {
    val keys = Seq(
      "tbl/_delta_log/00000000000000000000.json",
      "tbl/empty_part/",
      "tbl/part=1/a.parquet",
      "tbl/top.parquet")
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 2)
    val conf = newConf(fastListFrom = true) // fs.gs.impl.disable.cache=true
    val store = new GCSLogStore(conf)

    val entries = listedEntries(store, conf, new Path("gs://bucket/tbl", "\u0000"))
    assert(entries == Seq(
      ("tbl/_delta_log", true),
      ("tbl/empty_part", true),
      ("tbl/part=1", true),
      ("tbl/top.parquet", false)))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.toSeq == Seq("tbl"))
    // Fell back before path.getFileSystem, so only super.listFrom created a FileSystem.
    assert(FakeGoogleHadoopFileSystem.initializeCalls == 1)
  }

  test("bucket-root table falls back to super.listFrom instead of throwing") {
    val keys = Seq(
      "_delta_log/00000000000000000000.json",
      "part=1/a.parquet",
      "part=2/b.parquet",
      "root.parquet")
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 2)
    val conf = newConf(fastListFrom = true)
    val store = new GCSLogStore(conf)

    // Non-NUL listing at bucket root falls back instead of throwing UnsupportedOperationException.
    assert(listedEntries(store, conf, gs("part=1")) == Seq(
      ("part=1", true),
      ("part=2", true),
      ("root.parquet", false)))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.toSeq == Seq(""))

    // FULL VACUUM style NUL listing at bucket root also falls back without an extra FileSystem.
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 2)
    assert(listedEntries(store, conf, new Path("gs://bucket/", "\u0000")) == Seq(
      ("_delta_log", true),
      ("part=1", true),
      ("part=2", true),
      ("root.parquet", false)))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.toSeq == Seq(""))
    assert(FakeGoogleHadoopFileSystem.initializeCalls == 1)
  }

  test("full directory walk always uses default listing; incremental walk uses fast path") {
    val keys = Seq(
      "tbl/_delta_log/00000000000000000000.json",
      "tbl/_delta_log/_staged_commits/00000000000000000001.uuid.json",
      "tbl/top.parquet") ++
      (1 to 5).map(i => s"tbl/year=2025/month=01/part-$i.parquet") ++
      (1 to 4).map(i => s"tbl/year=2025/month=02/part-$i.parquet") ++
      (1 to 5).map(i => s"tbl/year=2026/month=01/part-$i.parquet")

    val fastConf = newConf(fastListFrom = true)
    val slowConf = newConf(fastListFrom = false)
    val store = new GCSLogStore(slowConf)

    // Full directory walk (listAsDirectories = true, i.e. FULL VACUUM / CONVERT TO DELTA):
    // every level lists with a NUL name, so the fast path is never called.
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 2)
    val fullFast = recursiveWalk(store, fastConf, new Path("gs://bucket/tbl", "\u0000"))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    val fullSlow = recursiveWalk(store, slowConf, new Path("gs://bucket/tbl", "\u0000"))
    assert(fullFast == fullSlow)
    assert(fullFast.contains(("tbl/year=2025", true)))
    assert(fullFast.contains(("tbl/year=2025/month=01", true)))
    assert(fullFast.contains(("tbl/year=2026/month=01/part-5.parquet", false)))
    assert(!fullFast.exists(_._1.startsWith("tbl/_delta_log")))

    // Incremental walk (listAsDirectories = false, i.e. DeltaFileOperations.recursiveListFrom):
    // top-level start path is non-NUL ("year=2025\u0000"), so the fast path runs, skips
    // year=2025's subtree without re-emitting year=2025, and emits year=2026 to recurse into.
    FakeGoogleHadoopFileSystem.reset(keys, newPageSize = 2)
    val incFast = recursiveWalk(store, fastConf, new Path("gs://bucket/tbl/year=2025\u0000"))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.nonEmpty)
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.contains("tbl/year=20250"))
    assert(!FakeGoogleHadoopFileSystem.listStartingFromCalls.exists(_.startsWith("tbl/year=2025/")))
    val incSlow = recursiveWalk(store, slowConf, new Path("gs://bucket/tbl/year=2025\u0000"))
    assert(incFast == incSlow)
    assert(!incFast.exists(_._1.startsWith("tbl/year=2025")))
    assert(incFast.contains(("tbl/year=2026", true)))
    assert(incFast.contains(("tbl/year=2026/month=01/part-5.parquet", false)))
  }

  test("local file system uses the default implementation even with the flag on") {
    FakeGoogleHadoopFileSystem.reset(Seq.empty)
    val tempDir = Files.createTempDirectory("gcs-log-store-suite").toFile
    try {
      val log = new File(tempDir, "_delta_log")
      assert(log.mkdir())
      (1 to 3).foreach { i =>
        Files.write(new File(log, f"$i%020d.json").toPath, "{}".getBytes("UTF-8"))
      }
      val conf = newConf(fastListFrom = true)
      val store = new GCSLogStore(conf)
      val listed = store
        .listFrom(new Path(s"file://${log.getAbsolutePath}/${"%020d".format(2)}.json"), conf)
        .asScala.map(_.getPath.getName).toSeq
      assert(listed == (2 to 3).map(i => f"$i%020d.json"))
      assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.isEmpty)
    } finally {
      deleteRecursively(tempDir)
    }
  }

  test("falls back to the default implementation when the fast path fails to link") {
    FakeGoogleHadoopFileSystem.reset((1 to 3).map(v))
    FakeGoogleHadoopFileSystem.maybeThrowOnListStartingFrom =
      Some(new NoSuchMethodError("listStatusStartingFrom"))
    val conf = newConf(fastListFrom = true)
    val store = new GCSLogStore(conf)

    // First call: attempts the fast path, catches the LinkageError, falls back.
    assert(listedKeys(store, conf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 1)

    // Second call: the failure is remembered, the fast path is not attempted again and no
    // extra FileSystem is created.
    val initsBeforeSecondCall = FakeGoogleHadoopFileSystem.initializeCalls
    assert(listedKeys(store, conf, gs(v(2))) == (2 to 3).map(v))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    assert(FakeGoogleHadoopFileSystem.listStatusCalls.size == 2)
    assert(FakeGoogleHadoopFileSystem.initializeCalls == initsBeforeSecondCall + 1)
  }

  private def deleteRecursively(dir: File): Unit = {
    Option(dir.listFiles()).foreach(_.foreach { f =>
      if (f.isDirectory) deleteRecursively(f) else f.delete()
    })
    dir.delete()
  }
}
