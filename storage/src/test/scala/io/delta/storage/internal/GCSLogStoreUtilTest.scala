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

package io.delta.storage.internal

import java.net.URI

import scala.collection.JavaConverters._

import io.delta.storage.FakeGoogleHadoopFileSystem
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileStatus, FilterFileSystem, Path, RawLocalFileSystem}
import org.scalatest.funsuite.AnyFunSuite

class GCSLogStoreUtilTest extends AnyFunSuite {
  private val logDir = "tbl/_delta_log"

  /** The NUL character used by the successor-based page resume. */
  private val Nul: String = 0.toChar.toString

  private def v(version: Int): String = f"$logDir/$version%020d.json"

  private def p(key: String): Path = new Path(s"gs://bucket/$key")

  private def newFakeFs(keys: Seq[String], pageSize: Int = 1000): FakeGoogleHadoopFileSystem = {
    FakeGoogleHadoopFileSystem.reset(keys, pageSize)
    val fs = new FakeGoogleHadoopFileSystem
    fs.initialize(new URI("gs://bucket/"), new Configuration())
    fs
  }

  private def listFrom(fs: FakeGoogleHadoopFileSystem, version: Int): Seq[String] =
    GCSLogStoreUtil.gcsListFrom(fs, p(v(version)), p(logDir))
      .asScala.map(s => GCSLogStoreUtil.pathToKey(s.getPath)).toSeq

  private def listEntries(
      fs: FakeGoogleHadoopFileSystem,
      startKey: String,
      parentKey: String): Seq[(String, Boolean)] =
    GCSLogStoreUtil.gcsListFrom(fs, p(startKey), p(parentKey))
      .asScala.map(s => (GCSLogStoreUtil.pathToKey(s.getPath), s.isDirectory)).toSeq

  test("pathToKey strips the leading slash") {
    assert("tbl/_delta_log/00.json"
      == GCSLogStoreUtil.pathToKey(new Path("gs://bucket/tbl/_delta_log/00.json")))
    assert("tbl/_delta_log" == GCSLogStoreUtil.pathToKey(p(logDir)))
  }

  test("isGoogleHadoopFileSystem recognizes the connector, wrappers, and rejects others") {
    val fake = newFakeFs(Seq.empty)
    assert(GCSLogStoreUtil.isGoogleHadoopFileSystem(fake))

    val local = new RawLocalFileSystem()
    local.initialize(new URI("file:///"), new Configuration())
    assert(!GCSLogStoreUtil.isGoogleHadoopFileSystem(local))

    val wrapped = new FilterFileSystem(fake)
    assert(GCSLogStoreUtil.isGoogleHadoopFileSystem(wrapped))
  }

  test("gcsListFrom rejects file systems that are not a GoogleHadoopFileSystem") {
    val local = new RawLocalFileSystem()
    local.initialize(new URI("file:///"), new Configuration())
    assertThrows[UnsupportedOperationException] {
      GCSLogStoreUtil.gcsListFrom(local, p(v(1)), p(logDir))
    }
  }

  test("gcsListFrom rejects listing from a bucket root") {
    val fake = newFakeFs(Seq("x.json"))
    assertThrows[UnsupportedOperationException] {
      GCSLogStoreUtil.gcsListFrom(fake, new Path("gs://bucket/x.json"), new Path("gs://bucket/"))
    }
  }

  test("single page: inclusive of the start path, ordered, tail only") {
    val fake = newFakeFs((1 to 10).map(v) :+ "aaa/before.json")
    assert(listFrom(fake, 4) == (4 to 10).map(v))
    // The requested path itself is the first server-side offset.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.head == v(4))
  }

  test("empty when listing past the latest version") {
    // Nothing at all after the offset.
    val fake = newFakeFs((1 to 3).map(v))
    assert(listFrom(fake, 5).isEmpty)

    // Only keys outside the parent directory after the offset ('data' sorts after '_delta_log').
    val fake2 = newFakeFs((1 to 3).map(v) :+ "tbl/data/part-00000")
    assert(listFrom(fake2, 5).isEmpty)
  }

  test("pagination resumes from the NUL successor of the last listed key") {
    val fake = newFakeFs((1 to 7).map(v), pageSize = 3)
    assert(listFrom(fake, 1) == (1 to 7).map(v))
    // Page 1 raw: [v1 v2 v3]; resume at the NUL successor of v3: [v4 v5 v6]; then [v7];
    // then an empty page ends the listing.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      v(1),
      v(3) + Nul,
      v(6) + Nul,
      v(7) + Nul))
  }

  test("pages are fetched lazily as the consumer advances") {
    val fake = newFakeFs((1 to 7).map(v), pageSize = 3)
    val it = GCSLogStoreUtil.gcsListFrom(fake, p(v(1)), p(logDir))
    // The first page is fetched eagerly at construction.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    (1 to 3).foreach(_ => it.next())
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    it.next() // element 4 needs page 2
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 2)
  }

  test("a directory placeholder in page 1 produces a short page and resumes past it") {
    // Raw page 1 is [v1, placeholder]; the connector filters the placeholder AFTER cutting
    // the page, so page 1 returns only [v1] (short: size 1 < pageSize 2). Stopping on a short
    // page would miss v2 and late; the iterator must resume past it.
    // '_' > '.' so placeholder sorts strictly between v1 and v2.
    val placeholder = s"$logDir/00000000000000000001_subdir/"
    val late = s"$logDir/zzz.json"
    val fake = newFakeFs(Seq(v(1), placeholder, v(2), late), pageSize = 2)
    assert(FakeGoogleHadoopFileSystem.keys == Seq(v(1), placeholder, v(2), late))
    assert(listFrom(fake, 1) == Seq(v(1), v(2), late))
    assert(FakeGoogleHadoopFileSystem.listStartingFromPageSizes.head == 1)
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      v(1),
      v(1) + Nul,
      v(2) + Nul,
      late + Nul))
  }

  test("a raw page consisting entirely of directory placeholders does not end the listing") {
    // The connector transparently continues past all-placeholder raw pages, so the file
    // beyond them must be listed; page size 2 makes [ph1, ph2] one full raw page.
    val ph1 = s"$logDir/za-subdir/"
    val ph2 = s"$logDir/zb-subdir/"
    val late = s"$logDir/zz.json"
    val fake = newFakeFs(Seq(v(1), v(2), ph1, ph2, late), pageSize = 2)
    assert(listFrom(fake, 1) == Seq(v(1), v(2), late))
  }

  test("stops at the first key outside the parent directory and fetches no further pages") {
    val keys = (1 to 3).map(v) ++ Seq("tbl/data/part-00000", "zzz/other.json")
    val fake = newFakeFs(keys, pageSize = 2)
    assert(listFrom(fake, 1) == (1 to 3).map(v))
    // No startOffset was ever positioned at or past the out-of-directory keys.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.forall(_ < "tbl/data/part-00000"))
  }

  test("direct subdirectories are emitted once and their subtrees are skipped via startOffset") {
    val staged = s"$logDir/_staged_commits/" +:
      (1 to 10).map(i => s"$logDir/_staged_commits/${"%020d".format(i)}.uuid$i.json")
    val tail = s"$logDir/zzz.json"
    // '_' sorts after digits, so _staged_commits is inside the listed tail.
    val fake = newFakeFs((1 to 3).map(v) ++ staged :+ tail, pageSize = 2)
    val statuses = GCSLogStoreUtil.gcsListFrom(fake, p(v(1)), p(logDir)).asScala.toSeq

    assert(statuses.map(s => (GCSLogStoreUtil.pathToKey(s.getPath), s.isDirectory)) == Seq(
      (v(1), false),
      (v(2), false),
      (v(3), false),
      (s"$logDir/_staged_commits", true),
      (tail, false)))

    val dirStatus = statuses(3)
    assert(dirStatus.isDirectory)
    assert(dirStatus.getPath == p(s"$logDir/_staged_commits"))
    assert(dirStatus.getPath.getName == "_staged_commits")
    assert(dirStatus.getLen == 0L)
    assert(dirStatus.getModificationTime == 0L)

    // Page 1: [v1, v2]; Page 2 raw: [v3, _staged_commits/] -> [v3]; Page 3 raw:
    // [_staged_commits/, _staged_commits/01] -> [_staged_commits/01]; resume jumps straight to
    // _staged_commits0 ('0' = '/' + 1) instead of paging through the remaining 9 staged commits.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      v(1),
      v(2) + Nul,
      v(3) + Nul,
      s"$logDir/_staged_commits0",
      tail + Nul))
  }

  test("subtree skip does not lose sibling keys starting with subDir + '0'") {
    val keys = Seq(
      "tbl/part=1/a.parquet",
      "tbl/part=1/b.parquet",
      "tbl/part=1/c.parquet",
      "tbl/part=10/a.parquet",
      "tbl/part=100",
      "tbl/part=2/a.parquet")
    val fake = newFakeFs(keys, pageSize = 2)
    assert(listEntries(fake, "tbl/part=1", "tbl") == Seq(
      ("tbl/part=1", true),
      ("tbl/part=10", true),
      ("tbl/part=100", false),
      ("tbl/part=2", true)))
    // Page 1: [part=1/a, part=1/b] -> skips part=1/c via startOffset "tbl/part=10" (inclusive).
    // Page 2: [part=10/a, part=100] -> resumes at "tbl/part=100\0" to find part=2.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      "tbl/part=1",
      "tbl/part=10",
      "tbl/part=100" + Nul,
      "tbl/part=20"))
  }

  test("direct subdirectory is emitted in key order after siblings with bytes below '/'") {
    // In UTF-8, '-' (0x2D) and '.' (0x2E) sort before '/' (0x2F), so keys under tbl/part/ sort
    // after tbl/part-00000.parquet and tbl/part.crc. Because gcsListFrom streams lazily in
    // key order without buffering across pages, directory "part" is emitted after those
    // siblings rather than before them.
    val keys = Seq(
      "tbl/part-00000.parquet",
      "tbl/part.crc",
      "tbl/part/f1.parquet",
      "tbl/part/f2.parquet",
      "tbl/zz.parquet")
    for (pageSize <- Seq(1, 2, 1000)) {
      val fake = newFakeFs(keys, pageSize = pageSize)
      assert(listEntries(fake, "tbl/part", "tbl") == Seq(
        ("tbl/part-00000.parquet", false),
        ("tbl/part.crc", false),
        ("tbl/part", true),
        ("tbl/zz.parquet", false)))
    }
  }

  test("subdirectory whose name precedes startName is neither emitted nor paged through") {
    val keys = (1 to 6).map(i => s"tbl/part=1/f$i.parquet") ++ Seq("tbl/part=2/f1.parquet")
    val fake = newFakeFs(keys, pageSize = 2)

    // DeltaFileOperations.recursiveListFrom passes dir + "\u0000"; in UTF-8, "part=1" <
    // "part=1\u0000" < "part=1/f1.parquet", so part=1 must not be re-emitted and its subtree
    // must be skipped in one jump.
    assert(listEntries(fake, "tbl/part=1\u0000", "tbl") == Seq(("tbl/part=2", true)))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      "tbl/part=1\u0000",
      "tbl/part=10",
      "tbl/part=20"))

    // Same when startName has '.' (< '/') after the subdir name.
    val fake2 = newFakeFs(keys :+ "tbl/part=1.json", pageSize = 2)
    assert(listEntries(fake2, "tbl/part=1.json", "tbl") == Seq(
      ("tbl/part=1.json", false),
      ("tbl/part=2", true)))
    assert(!FakeGoogleHadoopFileSystem.listStartingFromCalls.exists(_.startsWith("tbl/part=1/")))
  }

  test("direct subdirectory names with special characters round-trip cleanly") {
    val keys = Seq(
      "tbl/part=a#b/f1.parquet",
      "tbl/part=a#b/f2.parquet",
      "tbl/ts=2026-01-01T12:00:00/f1.parquet",
      "tbl/ts=2026-01-01T12:00:00/f2.parquet")
    val fake = newFakeFs(keys, pageSize = 1)
    val statuses = GCSLogStoreUtil.gcsListFrom(fake, p("tbl/a"), p("tbl")).asScala.toSeq
    assert(statuses.map(s => (s.getPath.getName, s.isDirectory)) == Seq(
      ("part=a#b", true),
      ("ts=2026-01-01T12:00:00", true)))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      "tbl/a",
      "tbl/part=a#b0",
      "tbl/ts=2026-01-01T12:00:000"))
  }

  test("recursiveListDirs-style walk with gcsListFrom over partitioned layout matches listStatus") {
    val keys = Seq(
      "tbl/_delta_log/00000000000000000000.json",
      "tbl/_delta_log/_staged_commits/00000000000000000001.uuid.json",
      "tbl/top.parquet") ++
      (1 to 5).map(i => s"tbl/year=2025/month=01/part-$i.parquet") ++
      (1 to 4).map(i => s"tbl/year=2025/month=02/part-$i.parquet") ++
      (1 to 5).map(i => s"tbl/year=2026/month=01/part-$i.parquet")
    val fake = newFakeFs(keys, pageSize = 2)

    def walk(
        dir: Path,
        listDir: Path => Seq[FileStatus],
        skipHidden: Boolean): Set[(String, Boolean)] = {
      listDir(dir)
        .filterNot(f => skipHidden &&
          (f.getPath.getName.startsWith("_") || f.getPath.getName.startsWith(".")))
        .flatMap { f =>
          val entry = (GCSLogStoreUtil.pathToKey(f.getPath), f.isDirectory)
          if (f.isDirectory) entry +: walk(f.getPath, listDir, skipHidden).toSeq else Seq(entry)
        }.toSet
    }

    val fastWalk: Path => Seq[FileStatus] = d =>
      GCSLogStoreUtil.gcsListFrom(fake, new Path(d, "\u0000"), d).asScala.toSeq
    val slowWalk: Path => Seq[FileStatus] = d => fake.listStatus(d).toSeq

    // Filtered like DeltaFileOperations.defaultHiddenFileFilter (VACUUM / CONVERT TO DELTA).
    assert(walk(p("tbl"), fastWalk, skipHidden = true) ==
      walk(p("tbl"), slowWalk, skipHidden = true))
    // Unfiltered walk also matches (including _delta_log and _delta_log/_staged_commits).
    assert(walk(p("tbl"), fastWalk, skipHidden = false) ==
      walk(p("tbl"), slowWalk, skipHidden = false))
  }

  test("results carry the connector's FileStatus metadata") {
    val fake = newFakeFs(Seq(v(1)))
    val statuses: Seq[FileStatus] =
      GCSLogStoreUtil.gcsListFrom(fake, p(v(1)), p(logDir)).asScala.toSeq
    assert(statuses.map(_.getPath) == Seq(p(v(1))))
    assert(statuses.forall(!_.isDirectory))
    assert(statuses.forall(_.getLen > 0))
    assert(statuses.forall(_.getModificationTime > 0))
  }
}
