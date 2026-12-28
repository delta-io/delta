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
    // Names with no character below '/' have no barrier, so all 3 items of page 1 are ready
    // immediately without fetching page 2.
    val plainKeys = (1 to 7).map(i => s"tbl/part=$i")
    val plainFake = newFakeFs(plainKeys, pageSize = 3)
    val plainIt = GCSLogStoreUtil.gcsListFrom(plainFake, p("tbl/part=1"), p("tbl"))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    (1 to 3).foreach(_ => plainIt.next())
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    plainIt.next() // element 4 needs page 2
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 2)

    // In _delta_log, '.' < '/', so v1 (prefix < startName) and v2 (passed by v3.json) are ready
    // from page 1, while only the trailing version on page 1 (v3.json) waits for page 2 to see
    // whether a directory named v3 exists.
    val fake = newFakeFs((1 to 7).map(v), pageSize = 3)
    val it = GCSLogStoreUtil.gcsListFrom(fake, p(v(1)), p(logDir))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    (1 to 2).foreach(_ => it.next())
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    it.next() // v3.json needs page 2 to pass v3/
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 2)
    (4 to 5).foreach(_ => it.next())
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

  test("direct subdirectory sorts before siblings below '/' even on a later page") {
    // In UTF-8, '-' (0x2D) and '.' (0x2E) sort before '/' (0x2F), so keys under tbl/part/ sort
    // after tbl/part-00000.parquet and tbl/part.crc. Holding entries whose prefix has a byte
    // below '/' until passing part/ preserves sorted-by-file-name order across page boundaries.
    val keys = Seq(
      "tbl/part-00000.parquet",
      "tbl/part-00001.parquet",
      "tbl/part.crc",
      "tbl/part/f1.parquet",
      "tbl/part/f2.parquet",
      "tbl/zz.parquet",
      "tbl/zzz.parquet")
    val expected = Seq(
      ("tbl/part", true),
      ("tbl/part-00000.parquet", false),
      ("tbl/part-00001.parquet", false),
      ("tbl/part.crc", false),
      ("tbl/zz.parquet", false),
      ("tbl/zzz.parquet", false))
    for (pageSize <- Seq(1, 2, 1000)) {
      val fake = newFakeFs(keys, pageSize = pageSize)
      assert(listEntries(fake, "tbl/part", "tbl") == expected)
    }

    // With pageSize = 2, page 1 is [part-00000, part-00001] (both held behind part/) and
    // page 2 is [part.crc, part/f1], releasing all 4 part* entries; page 3 (zz) is not fetched
    // until those 4 entries are consumed.
    val lazyFake = newFakeFs(keys, pageSize = 2)
    val it = GCSLogStoreUtil.gcsListFrom(lazyFake, p("tbl/part"), p("tbl"))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 2)
    val firstFour = (1 to 4).map { _ =>
      val s = it.next()
      (GCSLogStoreUtil.pathToKey(s.getPath), s.isDirectory)
    }
    assert(firstFour == expected.take(4))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 2)
    assert(GCSLogStoreUtil.pathToKey(it.next().getPath) == "tbl/zz.parquet")
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 3)
  }

  test("_delta_log version files sort after a sibling directory with the same version prefix") {
    val v1 = f"$logDir/${1}%020d"
    val v2 = f"$logDir/${2}%020d"
    val v3 = f"$logDir/${3}%020d"
    val keys = Seq(
      s"$v1.crc",
      s"$v1.json",
      s"$v2.checkpoint.parquet",
      s"$v2.crc",
      s"$v2.json",
      s"$v2/extra.tmp",
      s"$v3.crc",
      s"$v3.json")
    val expected = Seq(
      (s"$v1.crc", false),
      (s"$v1.json", false),
      (v2, true),
      (s"$v2.checkpoint.parquet", false),
      (s"$v2.crc", false),
      (s"$v2.json", false),
      (s"$v3.crc", false),
      (s"$v3.json", false))
    for (pageSize <- Seq(1, 2, 3, 1000)) {
      val fake = newFakeFs(keys, pageSize = pageSize)
      assert(listEntries(fake, s"$v1.crc", logDir) == expected)
    }
  }

  test("nested prefixes with directories sort strictly by file name") {
    val keys = Seq(
      "tbl/a-1",
      "tbl/a.b-1",
      "tbl/a.b.c",
      "tbl/a.b.c-1",
      "tbl/a.b.c/f1",
      "tbl/a.b/f1",
      "tbl/a/f1",
      "tbl/b")
    val expected = Seq(
      ("tbl/a", true),
      ("tbl/a-1", false),
      ("tbl/a.b", true),
      ("tbl/a.b-1", false),
      ("tbl/a.b.c", false),
      ("tbl/a.b.c", true),
      ("tbl/a.b.c-1", false),
      ("tbl/b", false))
    for (pageSize <- Seq(1, 2, 3, 1000)) {
      val fake = newFakeFs(keys, pageSize = pageSize)
      assert(listEntries(fake, "tbl/a", "tbl") == expected)
    }
  }

  test("subtree jump preserves sorted order for held nested prefixes") {
    val keys = Seq(
      "tbl/a.b-1",
      "tbl/a.b/f1",
      "tbl/a.b/f2",
      "tbl/a.b/f3",
      "tbl/a/f1",
      "tbl/a/f2",
      "tbl/a/f3",
      "tbl/b")
    val fake = newFakeFs(keys, pageSize = 1)
    assert(listEntries(fake, "tbl/a", "tbl") == Seq(
      ("tbl/a", true),
      ("tbl/a.b", true),
      ("tbl/a.b-1", false),
      ("tbl/b", false)))
    // Jumps past a.b/* via tbl/a.b0 without losing tbl/a/f1, then jumps past a/* via tbl/a0.
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.toSeq == Seq(
      "tbl/a",
      "tbl/a.b-1" + Nul,
      "tbl/a.b0",
      "tbl/a0",
      "tbl/b" + Nul))
  }

  test("startName bounds both directory emission and barrier holding") {
    val keys = Seq(
      "tbl/a-1",
      "tbl/a.b-1",
      "tbl/a.b/f1",
      "tbl/a/f1",
      "tbl/b")

    val fake1 = newFakeFs(keys, pageSize = 1)
    assert(listEntries(fake1, "tbl/a", "tbl") == Seq(
      ("tbl/a", true),
      ("tbl/a-1", false),
      ("tbl/a.b", true),
      ("tbl/a.b-1", false),
      ("tbl/b", false)))

    // startName = "a-1" excludes directory "a", so "a-1" has no eligible barrier and is
    // released on page 1 without waiting for "a/".
    val fake2 = newFakeFs(keys, pageSize = 1)
    val it2 = GCSLogStoreUtil.gcsListFrom(fake2, p("tbl/a-1"), p("tbl"))
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    val first = it2.next()
    assert(GCSLogStoreUtil.pathToKey(first.getPath) == "tbl/a-1")
    assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.size == 1)
    val rest2 = it2.asScala.map(s => (GCSLogStoreUtil.pathToKey(s.getPath), s.isDirectory)).toSeq
    assert(rest2 == Seq(
      ("tbl/a.b", true),
      ("tbl/a.b-1", false),
      ("tbl/b", false)))

    // startName = "a.a" excludes "a" but keeps "a.b", which must still sort before "a.b-1".
    val fake3 = newFakeFs(keys, pageSize = 1)
    assert(listEntries(fake3, "tbl/a.a", "tbl") == Seq(
      ("tbl/a.b", true),
      ("tbl/a.b-1", false),
      ("tbl/b", false)))

    // startName = "a\u0000" excludes "a" but keeps "a-1" and "a.b".
    val fake4 = newFakeFs(keys, pageSize = 1)
    assert(listEntries(fake4, "tbl/a\u0000", "tbl") == Seq(
      ("tbl/a-1", false),
      ("tbl/a.b", true),
      ("tbl/a.b-1", false),
      ("tbl/b", false)))
  }

  test("held entries flush in sorted order at listing end without barrier directory") {
    val baseKeys = Seq(
      "tbl/a-1",
      "tbl/a.b-1",
      "tbl/a.b/f1")
    val expected = Seq(
      ("tbl/a-1", false),
      ("tbl/a.b", true),
      ("tbl/a.b-1", false))

    // Listing ends on an empty page while entries are held behind non-existent "a/".
    for (pageSize <- Seq(1, 2, 1000)) {
      val fake = newFakeFs(baseKeys, pageSize = pageSize)
      assert(listEntries(fake, "tbl/a", "tbl") == expected)
    }

    // Listing ends by leaving the parent directory while entries are held behind "a/".
    val keysWithOutside = baseKeys :+ "zzz/other.parquet"
    for (pageSize <- Seq(1, 2, 1000)) {
      val fake = newFakeFs(keysWithOutside, pageSize = pageSize)
      assert(listEntries(fake, "tbl/a", "tbl") == expected)
      assert(FakeGoogleHadoopFileSystem.listStartingFromCalls.forall(_ < "zzz/other.parquet"))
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

  test("compareUtf8 matches unsigned UTF-8 byte order including supplementary characters") {
    def cp(codePoint: Int): String = new String(Character.toChars(codePoint))
    val samples = Seq(
      "",
      "\u0000",
      " ",
      "-",
      ".",
      "/",
      "0",
      "a",
      "a-1",
      "a.b",
      "a/",
      cp(0x00E9),   // Latin small letter e with acute
      cp(0xD7FF),   // highest BMP before surrogates
      cp(0xE000),   // first BMP after surrogates (PUA)
      cp(0xFF5E),   // fullwidth tilde
      cp(0xFFFF),   // highest BMP
      cp(0x10000),  // lowest supplementary code point
      cp(0x1F600),  // supplementary emoji
      cp(0x1F601),  // adjacent supplementary emoji
      cp(0x10FFFF)  // highest Unicode code point
    )
    for (a <- samples; b <- samples) {
      val expected = java.util.Arrays.compareUnsigned(
        a.getBytes(java.nio.charset.StandardCharsets.UTF_8),
        b.getBytes(java.nio.charset.StandardCharsets.UTF_8))
      val actual = GCSLogStoreUtil.compareUtf8(a, b)
      assert(Integer.signum(actual) == Integer.signum(expected), s"mismatch for ($a, $b)")
    }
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
