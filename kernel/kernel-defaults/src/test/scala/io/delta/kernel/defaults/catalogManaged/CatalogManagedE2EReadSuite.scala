/*
 * Copyright (2025) The Delta Lake Project Authors.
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

package io.delta.kernel.defaults.catalogManaged

import java.io.{FileNotFoundException, IOException}
import java.nio.charset.StandardCharsets.UTF_8
import java.nio.file.{Files, NoSuchFileException, Paths}
import java.nio.file.attribute.FileTime
import java.util.ArrayList

import scala.collection.JavaConverters._

import io.delta.kernel.{CommitRange, SnapshotBuilder, TableManager}
import io.delta.kernel.CommitRangeBuilder.CommitBoundary
import io.delta.kernel.Snapshot.ChecksumWriteMode
import io.delta.kernel.defaults.MetricsEngine
import io.delta.kernel.defaults.engine.fileio.InputFile
import io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO
import io.delta.kernel.defaults.internal.json.JsonUtils
import io.delta.kernel.defaults.utils.{TestRow, TestUtilsWithTableManagerAPIs, WriteUtilsWithV2Builders}
import io.delta.kernel.engine.Engine
import io.delta.kernel.exceptions.{KernelEngineException, KernelException, MaxCatalogVersionException, UnsupportedProtocolVersionException, UnsupportedTableFeatureException, VersionToLoadAfterLatestCommitException}
import io.delta.kernel.expressions.Literal
import io.delta.kernel.internal.{DeltaHistoryManager, SnapshotImpl}
import io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction
import io.delta.kernel.internal.actions.Protocol
import io.delta.kernel.internal.actions.SingleAction.{createMetadataSingleAction, createProtocolSingleAction}
import io.delta.kernel.internal.commitrange.CommitRangeImpl
import io.delta.kernel.internal.files.{ParsedCatalogCommitData, ParsedLogData}
import io.delta.kernel.internal.fs.Path
import io.delta.kernel.internal.table.SnapshotBuilderImpl
import io.delta.kernel.internal.tablefeatures.TableFeatures.{isCatalogManagedSupported, CATALOG_MANAGED_RW_FEATURE, CHECKPOINT_PROTECTION_W_FEATURE, IN_COMMIT_TIMESTAMP_W_FEATURE, TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION}
import io.delta.kernel.internal.util.FileNames
import io.delta.kernel.utils.{CloseableIterator, FileStatus}

import com.fasterxml.jackson.databind.ObjectMapper
import org.apache.hadoop.conf.Configuration
import org.scalatest.funsuite.AnyFunSuite

/**
 * Test suite for end-to-end reads of catalog-managed Delta tables.
 *
 * The goal of this suite is to simulate how a real "Catalog-Managed-Client" would read a
 * catalog-managed Delta table, without introducing a full, or even partial (e.g. in-memory)
 * catalog client implementation.
 *
 * The catalog boundary is simulated by tests manually providing [[ParsedLogData]]. For example,
 * there can be X commits in the _staged_commits directory, and a given test can decide that Y
 * commits (subset of X) are in fact "ratified". The test can then turn those commits into
 * [[ParsedLogData]] and inject them into the [[SnapshotBuilder]]. This is,
 * in essence, doing exactly what we would expect a "Catalog-Managed-Client" to do.
 */
class CatalogManagedE2EReadSuite extends AnyFunSuite
    with TestUtilsWithTableManagerAPIs with WriteUtilsWithV2Builders {

  def withCatalogOwnedPreviewTestTable(testFx: (String, List[ParsedLogData]) => Unit): Unit = {
    val tablePath = getTestResourceFilePath("catalog-owned-preview")

    // Note: We need to *resolve* each test resource file path, because the table root file path
    //       will itself be resolved when we create the Snapshot. If we resolved some paths but
    //       not others, we would get an error like `File <commit-file> doesn't belong in the
    //       transaction log at <log-path>`.

    val parsedLogData = Seq(
      // scalastyle:off line.size.limit
      getTestResourceFilePath("catalog-owned-preview/_delta_log/_staged_commits/00000000000000000001.4cb9708e-b478-44de-b203-53f9ba9b2876.json"),
      getTestResourceFilePath("catalog-owned-preview/_delta_log/_staged_commits/00000000000000000002.5b9bba4a-0085-430d-a65e-b0d38c1afbe9.json"))
      // scalastyle:on line.size.limit
      .map { path => defaultEngine.getFileSystemClient.resolvePath(path) }
      .map { p => FileStatus.of(p) }
      .map { fs => ParsedLogData.forFileStatus(fs) }
      .toList
    testFx(tablePath, parsedLogData)
  }

  test("simple e2e read of catalogManaged table with staged ratified commits") {
    withCatalogOwnedPreviewTestTable { (tablePath, parsedLogData) =>
      // ===== WHEN =====
      val snapshot = TableManager
        .loadSnapshot(tablePath)
        .asInstanceOf[SnapshotBuilderImpl]
        .atVersion(2)
        .withLogData(parsedLogData.asJava)
        .withMaxCatalogVersion(2)
        .build(defaultEngine)

      // ===== THEN =====
      assert(snapshot.getVersion === 2)
      assert(snapshot.getLogSegment.getDeltas.size() === 3)
      assert(snapshot.getTimestamp(defaultEngine) === 1749830881799L)

      val protocol = snapshot.getProtocol
      assert(protocol.getMinReaderVersion == TABLE_FEATURES_MIN_READER_VERSION)
      assert(protocol.getMinWriterVersion == TABLE_FEATURES_MIN_WRITER_VERSION)
      assert(protocol.getReaderFeatures.contains(CATALOG_MANAGED_RW_FEATURE.featureName()))
      assert(protocol.getWriterFeatures.contains(CATALOG_MANAGED_RW_FEATURE.featureName()))
      assert(protocol.getWriterFeatures.contains(IN_COMMIT_TIMESTAMP_W_FEATURE.featureName()))

      val actualResult = readSnapshot(snapshot)
      val expectedResult = (0 to 199).map { x => TestRow(x / 100, x) }
      checkAnswer(actualResult, expectedResult)
    }
  }

  test("e2e DeltaHistoryManager.getActiveCommitAtTimestamp with catalogManaged table " +
    "with staged ratified commits") {
    withCatalogOwnedPreviewTestTable { (tablePath, parsedLogData) =>
      val logPath = new Path(tablePath, "_delta_log")

      val parsedRatifiedCatalogCommits = parsedLogData
        .filter(_.isInstanceOf[ParsedCatalogCommitData])
        .map(_.asInstanceOf[ParsedCatalogCommitData])

      val latestSnapshot = TableManager
        .loadSnapshot(tablePath)
        .asInstanceOf[SnapshotBuilderImpl]
        .withLogData(parsedLogData.asJava)
        .withMaxCatalogVersion(2)
        .build(defaultEngine)

      def checkGetActiveCommitAtTimestamp(
          timestamp: Long,
          expectedVersion: Long,
          canReturnLastCommit: Boolean = false,
          canReturnEarliestCommit: Boolean = false): Unit = {
        val activeCommit = DeltaHistoryManager.getActiveCommitAtTimestamp(
          defaultEngine,
          latestSnapshot,
          logPath,
          timestamp,
          true, /* mustBeRecreatable */
          canReturnLastCommit,
          canReturnEarliestCommit,
          parsedRatifiedCatalogCommits.asJava)
        assert(activeCommit.getVersion == expectedVersion)
      }

      val v0Ts = 1749830855993L // published commit
      val v1Ts = 1749830871085L // staged commit
      val v2Ts = 1749830881799L // staged commit

      // Query a timestamp before V0 should fail if canReturnEarliestCommit = false
      val e1 = intercept[KernelException] {
        checkGetActiveCommitAtTimestamp(v0Ts - 1, 0)
      }
      assert(e1.getMessage.contains("before the earliest available version"))

      // Query a timestamp before V0 with canReturnEarliestCommit = true
      checkGetActiveCommitAtTimestamp(v0Ts - 1, 0, canReturnEarliestCommit = true)

      // Query @ V0
      checkGetActiveCommitAtTimestamp(v0Ts, 0)

      // Query between V0 and V1
      checkGetActiveCommitAtTimestamp(v0Ts + 1, 0)

      // Query at V1
      checkGetActiveCommitAtTimestamp(v1Ts, 1)

      // Query between V1 and V2
      checkGetActiveCommitAtTimestamp(v1Ts + 1, 1)

      // Query at V2
      checkGetActiveCommitAtTimestamp(v2Ts, 2)

      // Query a timestamp after V2 should fail with canReturnLastCommit = false
      val e2 = intercept[KernelException] {
        checkGetActiveCommitAtTimestamp(v2Ts + 1, 2)
      }
      assert(e2.getMessage.contains("is after the latest available version"))

      // Query a timestamp after V2 with canReturnLastCommit = true
      checkGetActiveCommitAtTimestamp(v2Ts + 1, 2, canReturnLastCommit = true)

    }
  }

  test("time-travel by ts read of catalogManaged table with ratified commits") {
    withCatalogOwnedPreviewTestTable { (tablePath, parsedLogData) =>
      val v0Ts = 1749830855993L // published commit
      val v1Ts = 1749830871085L // ratified staged commit
      val v2Ts = 1749830881799L // ratified staged commit

      val latestSnapshot = TableManager
        .loadSnapshot(tablePath)
        .asInstanceOf[SnapshotBuilderImpl]
        .withLogData(parsedLogData.asJava)
        .withMaxCatalogVersion(2)
        .build(defaultEngine)

      def checkTimeTravelByTimestamp(
          timestamp: Long,
          expectedVersion: Long,
          expectedSnapshotTimestamp: Long): Unit = {
        val snapshot = TableManager
          .loadSnapshot(tablePath)
          .atTimestamp(timestamp, latestSnapshot)
          .withMaxCatalogVersion(2)
          .withLogData(parsedLogData.asJava)
          .build(defaultEngine)
        assert(snapshot.getVersion == expectedVersion)
        assert(snapshot.getTimestamp(defaultEngine) == expectedSnapshotTimestamp)
      }

      // Between v0 and v1 should return v0 (between published & ratified)
      checkTimeTravelByTimestamp(v0Ts + 1, 0, v0Ts)

      // Exactly v1 should return v1
      checkTimeTravelByTimestamp(v1Ts, 1, v1Ts)

      // Between v1 and v2 should return v1 (between 2 ratified commits)
      checkTimeTravelByTimestamp(v1Ts + 1, 1, v1Ts)

      // Exactly v2 should return v2
      checkTimeTravelByTimestamp(v2Ts, 2, v2Ts)

      // After v2 should fail
      val e = intercept[KernelException] {
        checkTimeTravelByTimestamp(v2Ts + 1, 2, v2Ts)
      }
      assert(e.getMessage.contains("is after the latest available version"))
    }
  }

  test("e2e CommitRange test with catalogManaged table with staged ratified commits") {
    withCatalogOwnedPreviewTestTable { (tablePath, parsedLogData) =>
      val v0Ts = 1749830855993L // published commit
      val v1Ts = 1749830871085L // staged commit
      val v2Ts = 1749830881799L // staged commit

      val latestSnapshot = TableManager
        .loadSnapshot(tablePath)
        .withLogData(parsedLogData.asJava)
        .withMaxCatalogVersion(2)
        .build(defaultEngine)

      def checkStartBoundary(timestamp: Long, expectedVersion: Long): Unit = {
        assert(TableManager.loadCommitRange(
          tablePath,
          CommitBoundary.atTimestamp(timestamp, latestSnapshot))
          .withLogData(parsedLogData.asJava)
          .withMaxCatalogVersion(2)
          .build(defaultEngine)
          .getStartVersion == expectedVersion)
      }
      def checkEndBoundary(timestamp: Long, expectedVersion: Long): Unit = {
        assert(TableManager.loadCommitRange(tablePath, CommitBoundary.atVersion(0))
          .withLogData(parsedLogData.asJava)
          .withMaxCatalogVersion(2)
          .withEndBoundary(CommitBoundary.atTimestamp(timestamp, latestSnapshot))
          .build(defaultEngine)
          .getEndVersion == expectedVersion)
      }

      // startTimestamp is before V0
      checkStartBoundary(v0Ts - 1, 0)
      // endTimestamp is before V0
      intercept[KernelException] {
        checkEndBoundary(v0Ts - 1, -1)
      }

      // startTimestamp is at V0
      checkStartBoundary(v0Ts, 0)
      // endTimestamp is at V0
      checkEndBoundary(v0Ts, 0)

      // startTimestamp is between V0 and V1
      checkStartBoundary(v0Ts + 100L, 1)
      // endTimestamp is between V0 and V1
      checkEndBoundary(v0Ts + 100L, 0)

      // startTimestamp is at V1
      checkStartBoundary(v1Ts, 1)
      // endTimestamp is at V1
      checkEndBoundary(v1Ts, 1)

      // startTimestamp is between V1 and V2
      checkStartBoundary(v1Ts + 100L, 2)
      // endTimestamp is between V1 and V2
      checkEndBoundary(v1Ts + 100L, 1)

      // startTimestamp is at V2
      checkStartBoundary(v2Ts, 2)
      // endTimestamp is at V2
      checkEndBoundary(v2Ts, 2)

      // startTimestamp is after V2
      intercept[KernelException] {
        checkStartBoundary(v2Ts + 10, -1)
      }
      // endTimestamp is after V2
      checkEndBoundary(v2Ts + 10, 2)

      // Verify the fileList in the CommitRange
      val commitRange = TableManager
        .loadCommitRange(tablePath, CommitBoundary.atVersion(0))
        .withLogData(parsedLogData.asJava)
        .withMaxCatalogVersion(2)
        .build(defaultEngine)

      val expectedFileList = Seq(
        // scalastyle:off line.size.limit
        getTestResourceFilePath("catalog-owned-preview/_delta_log/00000000000000000000.json"),
        getTestResourceFilePath("catalog-owned-preview/_delta_log/_staged_commits/00000000000000000001.4cb9708e-b478-44de-b203-53f9ba9b2876.json"),
        getTestResourceFilePath("catalog-owned-preview/_delta_log/_staged_commits/00000000000000000002.5b9bba4a-0085-430d-a65e-b0d38c1afbe9.json")
        // scalastyle:on line.size.limit
      ).map(path => defaultEngine.getFileSystemClient.resolvePath(path))

      assert(commitRange.asInstanceOf[CommitRangeImpl].getDeltaFiles().asScala.map(_.getPath) ==
        expectedFileList)
    }
  }

  private val catalogManaged = CATALOG_MANAGED_RW_FEATURE.featureName()
  private val checkpointProtection = CHECKPOINT_PROTECTION_W_FEATURE.featureName()
  private val protectBeforeVersion = "delta.requireCheckpointProtectionBeforeVersion"

  private class CatalogManagedTransitionHistory(
      val tablePath: String,
      catalogManagedAtVersion: Seq[Boolean],
      removedRowAtDowngrade: Option[(Int, Int)]) {
    private val logPath = new Path(tablePath, "_delta_log")
    private val fileIO = new HadoopFileIO(new Configuration())

    def overwriteCommit(path: java.nio.file.Path, actions: Seq[String]): Unit = {
      val output = fileIO.newOutputFile(path.toString).create(false)
      try output.write(actions.mkString("", "\n", "\n").getBytes(UTF_8))
      finally output.close()
    }

    def commitFile(version: Long): java.nio.file.Path =
      Paths.get(FileNames.deltaFile(logPath, version))

    def stageCommit(version: Long): ParsedLogData = {
      Files.createDirectories(Paths.get(FileNames.stagedCommitDirectory(logPath)))
      val path = FileNames.stagedCommitFile(logPath, version)
      val publishedPath = commitFile(version).toString
      fileIO.copyFileAtomically(publishedPath, path, false)
      assert(fileIO.delete(publishedPath))
      ParsedLogData.forFileStatus(fileIO.getFileStatus(path))
    }

    def publish(commit: ParsedLogData): Unit = {
      fileIO.copyFileAtomically(
        commit.getFileStatus.getPath,
        commitFile(commit.getVersion).toString,
        false)
    }

    def publishedCatalogCommit(version: Long): ParsedLogData = {
      val fs = defaultEngine.getFileSystemClient
      val resolved = fs.resolvePath(commitFile(version).toString)
      ParsedCatalogCommitData.forCatalogFileStatus(
        fs.resolvePath(logPath.toString),
        version,
        fs.getFileStatus(resolved))
    }

    def snapshot(
        version: Option[Long] = None,
        bound: Option[Long] = None,
        tail: List[ParsedLogData] = Nil,
        engine: Engine = defaultEngine): SnapshotImpl = {
      val builder = TableManager.loadSnapshot(tablePath).withLogData(tail.asJava)
      version.foreach(builder.atVersion(_))
      bound.foreach(builder.withMaxCatalogVersion(_))
      builder.build(engine).asInstanceOf[SnapshotImpl]
    }

    def checkSnapshot(snapshot: SnapshotImpl, version: Int): Unit = {
      assert(snapshot.getVersion === version.toLong)
      assert(isCatalogManagedSupported(snapshot.getProtocol) === catalogManagedAtVersion(version))
      assert(snapshot.getSchema === testSchema)
      val rows = (1 to version).filterNot { id =>
        removedRowAtDowngrade.exists { case (downgradeVersion, removedId) =>
          version >= downgradeVersion && id == removedId
        }
      }
      checkAnswer(readSnapshot(snapshot), rows.map(TestRow(_)))
    }
  }

  /** Writes real data first, then sets protocol actions to simulate catalog management changes. */
  private def withTransitionHistory(
      catalogManagedAtVersion: Seq[Boolean],
      protectedDowngrade: Option[Int] = None,
      unsupportedReaderAt: Option[Int] = None,
      removedRowAtDowngrade: Option[(Int, Int)] = None)(
      run: CatalogManagedTransitionHistory => Unit): Unit = {
    withTempDir { dir =>
      val tablePath = dir.getCanonicalPath
      val history = new CatalogManagedTransitionHistory(
        tablePath,
        catalogManagedAtVersion,
        removedRowAtDowngrade)
      createEmptyTable(
        tablePath = tablePath,
        schema = testSchema,
        tableProperties = Map("delta.enableInCommitTimestamps" -> "true"))
      val initialMetadata = history.snapshot().getMetadata
      for (version <- 1 until catalogManagedAtVersion.length) {
        val data = generateData(
          testSchema,
          Seq("id"),
          Map("id" -> Literal.ofInt(version)),
          batchSize = 1,
          numBatches = 1)
        appendData(tablePath = tablePath, data = Seq(Map.empty[String, Literal] -> data))
      }

      val logPath = new Path(tablePath, "_delta_log")
      val jsonMapper = new ObjectMapper()
      for ((managed, version) <- catalogManagedAtVersion.zipWithIndex) {
        val readerFeatures = (if (managed) Set(catalogManaged) else Set.empty[String]) ++
          unsupportedReaderAt.filter(_ == version).map(_ => "testUnsupportedReaderFeature")
        val writerFeatures = readerFeatures + IN_COMMIT_TIMESTAMP_W_FEATURE.featureName() ++
          protectedDowngrade.filter(_ <= version).map(_ => checkpointProtection)
        val protocol = new Protocol(
          TABLE_FEATURES_MIN_READER_VERSION,
          TABLE_FEATURES_MIN_WRITER_VERSION,
          readerFeatures.asJava,
          writerFeatures.asJava)
        val protocolAction = JsonUtils.rowToJson(createProtocolSingleAction(protocol.toRow))
        val metadataAction = protectedDowngrade.filter(_ == version).map { v =>
          JsonUtils.rowToJson(createMetadataSingleAction(
            initialMetadata.withMergedConfiguration(
              Map(protectBeforeVersion -> s"$v").asJava).toRow))
        }
        val removeAction = removedRowAtDowngrade.collect {
          case (downgrade, removedVersion) if downgrade == version =>
            val add = Files.readAllLines(history.commitFile(removedVersion), UTF_8).asScala
              .find(_.startsWith("""{"add":""")).get
            val path = jsonMapper.readTree(add).get("add").get("path")
            s"""{"remove":{"path":$path,"dataChange":true}}"""
        }
        val file = history.commitFile(version)
        val oldActions = Files.readAllLines(file, UTF_8).asScala.filterNot(
          _.startsWith("""{"protocol":"""))
        val actions = oldActions.toList ++ Seq(protocolAction) ++ metadataAction ++ removeAction
        history.overwriteCommit(file, actions)
        Files.deleteIfExists(Paths.get(FileNames.checksumFile(logPath, version).toString))
      }

      run(history)
    }
  }

  for (
    (name, catalogHistory, bound) <- Seq(
      ("filesystem", Seq(false, false, false, false), 3L),
      ("catalog", Seq(true, true, true, true), 3L),
      ("upgrade", Seq(false, false, true, true), 3L),
      ("downgrade", Seq(true, true, false, false), 2L),
      ("upgrade then downgrade", Seq(false, true, false, false), 2L),
      ("downgrade then upgrade", Seq(true, false, true, true), 3L),
      ("upgrade then downgrade then upgrade", Seq(false, true, false, true), 3L))
  ) {
    test(s"catalog bound and requested version across $name") {
      withTransitionHistory(catalogHistory) { history =>
        for {
          target <- None +: catalogHistory.indices.map(i => Some(i.toLong))
          limit <- Seq(None, Some(bound))
        } {
          withClue(s"target=$target maxCatalogVersion=$limit: ") {
            if (target.exists(v => limit.exists(v > _))) {
              intercept[IllegalArgumentException](history.snapshot(target, limit))
            } else if (target.isEmpty && limit.isEmpty && catalogHistory.last) {
              intercept[MaxCatalogVersionException](history.snapshot())
            } else {
              val expected = target.orElse(limit).getOrElse(catalogHistory.length.toLong - 1)
              history.checkSnapshot(history.snapshot(target, limit), expected.toInt)
            }
          }
        }
      }
    }
  }

  for {
    checkpointed <- Seq(false, true)
    published <- Seq(false, true)
  } {
    test(s"ratified downgrade replay: checkpointed=$checkpointed, published=$published") {
      withTransitionHistory(Seq(true, true, false), removedRowAtDowngrade = Some(2 -> 1)) {
        history =>
          if (checkpointed) {
            history.snapshot(Some(1)).writeCheckpoint(defaultEngine)
          }
          val staged = history.stageCommit(2)
          if (published) {
            history.publish(staged)
          }

          for (version <- Seq(None, Some(0L), Some(2L))) {
            intercept[MaxCatalogVersionException] {
              history.snapshot(version, tail = List(staged))
            }
          }
          intercept[IllegalArgumentException] {
            history.snapshot(Some(2), Some(1), List(staged))
          }
          for (bound <- Seq(2L, 3L)) {
            history.checkSnapshot(history.snapshot(Some(2), Some(bound), List(staged)), 2)
          }

          var listingCalls = 0
          val fileIO = new HadoopFileIO(new Configuration()) {
            override def listFrom(path: String): CloseableIterator[FileStatus] = {
              listingCalls += 1
              super.listFrom(path)
            }
          }
          val engine = new MetricsEngine(fileIO)
          val snapshot = history.snapshot(bound = Some(2), tail = List(staged), engine = engine)
          assert(listingCalls === 1)
          val segment = snapshot.getLogSegment
          assert(segment.getDeltaFileAtEndVersion.getPath === staged.getFileStatus.getPath)
          assert(engine.getJsonHandler.getVersionsRead.contains(2L))
          assert(engine.getJsonHandler.getVersionsRead.forall(_ <= 2))
          assert(engine.getParquetHandler.getVersionsRead === (if (checkpointed) Seq(1L) else Nil))
          history.checkSnapshot(snapshot, 2)

          val downgradeTimestamp = snapshot.getTimestamp(defaultEngine)
          def atDowngradeTimestamp(): SnapshotBuilder = TableManager.loadSnapshot(history.tablePath)
            .atTimestamp(downgradeTimestamp, snapshot)

          if (published) {
            history.checkSnapshot(history.snapshot(bound = Some(2)), 2)
            history.checkSnapshot(
              history.snapshot(tail = List(history.publishedCatalogCommit(2))),
              2)
            snapshot.writeCheckpoint(defaultEngine)
          } else {
            // A staged file absent from the catalog tail cannot resolve a bound at the downgrade.
            intercept[KernelException](history.snapshot(bound = Some(2)))
            history.checkSnapshot(history.snapshot(bound = Some(1)), 1)
            intercept[MaxCatalogVersionException](history.snapshot())

            val v1 = history.snapshot(Some(1))
            val timestampSnapshot = TableManager.loadSnapshot(history.tablePath)
              .atTimestamp(v1.getTimestamp(defaultEngine), snapshot)
              .build(defaultEngine).asInstanceOf[SnapshotImpl]
            history.checkSnapshot(timestampSnapshot, 1)

            // The supplied snapshot can resolve the exact staged version without a new tail.
            val exact = atDowngradeTimestamp().build(defaultEngine).asInstanceOf[SnapshotImpl]
            assert(exact.getLogSegment eq segment)
            history.checkSnapshot(exact, 2)
            history.checkSnapshot(
              atDowngradeTimestamp().withMaxCatalogVersion(2)
                .build(defaultEngine).asInstanceOf[SnapshotImpl],
              2)

            val withStagedPath = atDowngradeTimestamp().withLogData(List(staged).asJava)
            intercept[MaxCatalogVersionException](withStagedPath.build(defaultEngine))
            history.checkSnapshot(
              withStagedPath.withMaxCatalogVersion(2).build(defaultEngine)
                .asInstanceOf[SnapshotImpl],
              2)

            val error = intercept[KernelException](snapshot.writeCheckpoint(defaultEngine))
            assert(error.getMessage.contains("has unpublished commits"))
            history.publish(staged)
            history.snapshot(bound = Some(2), tail = List(staged)).writeCheckpoint(defaultEngine)
          }

          val reloaded = history.snapshot(Some(2))
          assert(reloaded.getLogSegment.getCheckpointVersionOpt.get() === 2L)
          history.checkSnapshot(reloaded, 2)

          val withCatalogEndpoint = history.snapshot(bound = Some(2), tail = List(staged))
          assert(withCatalogEndpoint.getLogSegment.getCheckpointVersionOpt.get() === 2L)
          assert(
            withCatalogEndpoint.getLogSegment.getDeltaFileAtEndVersion.getPath ===
              staged.getFileStatus.getPath)

          // A published copy can still serve an exact read after staged-file cleanup.
          Files.delete(Paths.get(new Path(staged.getFileStatus.getPath).toUri))
          assert(withCatalogEndpoint.getTimestamp(defaultEngine) === downgradeTimestamp)
          val afterCleanup = atDowngradeTimestamp().build(defaultEngine).asInstanceOf[SnapshotImpl]
          assert(FileNames.isPublishedDeltaFile(
            afterCleanup.getLogSegment.getDeltaFileAtEndVersion.getPath))
          history.checkSnapshot(afterCleanup, 2)
      }
    }
  }

  for {
    checkpointAtEndpoint <- Seq(false, true)
    publishedBeforeLoad <- Seq(false, true)
    // A checkpoint at the endpoint requires that commit to have been published already.
    if !checkpointAtEndpoint || publishedBeforeLoad
  } {
    test(s"cold staged endpoint timestamp after cleanup: checkpoint=$checkpointAtEndpoint, " +
      s"publishedBeforeLoad=$publishedBeforeLoad") {
      withTransitionHistory(Seq(true, true, false)) { history =>
        // Given: a cold snapshot retaining an authoritative staged endpoint.
        val expected = history.snapshot(Some(2)).getTimestamp(defaultEngine)
        if (checkpointAtEndpoint) history.snapshot(Some(2)).writeCheckpoint(defaultEngine)
        val staged = history.stageCommit(2)
        if (publishedBeforeLoad) history.publish(staged)
        val snapshot = history.snapshot(bound = Some(2), tail = List(staged))
        assert(snapshot.getLogSegment.getCheckpointVersionOpt.isPresent === checkpointAtEndpoint)
        assert(snapshot.getLogSegment.getDeltaFileAtEndVersion === staged.getFileStatus)

        // When: publication and a checkpoint make the staged endpoint eligible for cleanup.
        if (!publishedBeforeLoad) history.publish(staged)
        if (!checkpointAtEndpoint) history.snapshot(Some(2)).writeCheckpoint(defaultEngine)
        Files.delete(Paths.get(new Path(staged.getFileStatus.getPath).toUri))

        // Then: the first timestamp read uses the immutable published copy, even if listing at
        // snapshot construction preceded publication.
        val lengthCheckingFileIO = new HadoopFileIO(new Configuration()) {
          override def newInputFile(path: String, size: Long): InputFile = {
            if (FileNames.isPublishedDeltaFile(path)) {
              assert(size === Files.size(Paths.get(new Path(path).toUri)))
            }
            super.newInputFile(path, size)
          }
        }
        assert(snapshot.getTimestamp(new MetricsEngine(lengthCheckingFileIO)) === expected)
      }
    }
  }

  test("staged timestamp failures do not silently switch to the published endpoint") {
    withTransitionHistory(Seq(true, true, false)) { history =>
      val expected = history.snapshot(Some(2)).getTimestamp(defaultEngine)
      val staged = history.stageCommit(2)
      history.publish(staged)
      val snapshot = history.snapshot(bound = Some(2), tail = List(staged))
      val stagedPath = staged.getFileStatus.getPath

      // A staged file can still have readable metadata when its open fails.
      for (
        failure <- Seq(
          new IOException("injected staged read failure"),
          new FileNotFoundException("injected staged open failure"),
          new NoSuchFileException("injected missing backing file"))
      ) {
        val failingFileIO = new HadoopFileIO(new Configuration()) {
          override def newInputFile(path: String, size: Long): InputFile = {
            if (path == stagedPath) throw failure
            super.newInputFile(path, size)
          }
        }
        val error = intercept[KernelEngineException] {
          snapshot.getTimestamp(new MetricsEngine(failingFileIO))
        }
        assert(error.getCause eq failure)
      }

      // A present but malformed staged file remains authoritative; do not mask data errors.
      val stagedFile = Paths.get(new Path(stagedPath).toUri)
      val contents = Files.readAllLines(stagedFile, UTF_8).asScala.toList
      history.overwriteCommit(stagedFile, Seq("invalid json"))
      intercept[RuntimeException](snapshot.getTimestamp(defaultEngine))
      history.overwriteCommit(stagedFile, contents)
      assert(snapshot.getTimestamp(defaultEngine) === expected)
    }
  }

  test("lazy version reads use the catalog tail validated by build") {
    withTransitionHistory(Seq(true, true, false)) { history =>
      val staged = history.stageCommit(2)
      history.publish(staged)
      val published = history.snapshot(Some(2))
      val tail = new ArrayList[ParsedLogData]()
      // Given: an explicit snapshot with injected metadata, whose replay starts on first use.
      val snapshot = TableManager.loadSnapshot(history.tablePath)
        .atVersion(2)
        .withProtocolAndMetadata(published.getProtocol, published.getMetadata)
        .withLogData(tail)
        .build(defaultEngine).asInstanceOf[SnapshotImpl]

      // When: the caller adds a staged entry to the original list after build.
      tail.add(staged)

      // Then: replay still uses the published path selected by the validated empty tail.
      assert(
        FileNames.isPublishedDeltaFile(snapshot.getLogSegment.getDeltaFileAtEndVersion.getPath))
      history.checkSnapshot(snapshot, 2)
    }
  }

  test("a later timestamp setter cannot redirect a lazy version read to a staged snapshot") {
    withTransitionHistory(Seq(true, true, false)) { history =>
      val staged = history.stageCommit(2)
      val latest = history.snapshot(bound = Some(2), tail = List(staged))
      val builder = TableManager.loadSnapshot(history.tablePath)
        .atVersion(2)
        .withProtocolAndMetadata(latest.getProtocol, latest.getMetadata)
      val versionSnapshot = builder.build(defaultEngine)

      // When: the builder is reconfigured after the explicit snapshot was created.
      builder.atTimestamp(latest.getTimestamp(defaultEngine), latest)

      // Then: the explicit snapshot still uses a fresh version load.
      intercept[VersionToLoadAfterLatestCommitException] {
        versionSnapshot.getTimestamp(defaultEngine)
      }
    }
  }

  test("published history remains readable when the catalog ratifies a re-upgrade") {
    withTransitionHistory(Seq(false, true, false, true)) { history =>
      // Given: an upgrade, a published downgrade, and a ratified but unpublished re-upgrade.
      val reupgrade = history.stageCommit(3)
      val tail = List(reupgrade)
      history.checkSnapshot(history.snapshot(), 2)
      history.checkSnapshot(history.snapshot(Some(0), Some(1)), 0)

      for (version <- 0 to 2) {
        history.checkSnapshot(history.snapshot(Some(version.toLong), Some(3), tail), version)
        history.checkSnapshot(history.snapshot(Some(version.toLong)), version)
      }
      intercept[MaxCatalogVersionException](history.snapshot(tail = tail))
      history.checkSnapshot(history.snapshot(bound = Some(3), tail = tail), 3)

      history.publish(reupgrade)
      intercept[MaxCatalogVersionException](history.snapshot())
      history.checkSnapshot(history.snapshot(Some(3)), 3)
    }
  }

  for {
    managedAtTip <- Seq(false, true)
    withTail <- Seq(false, true)
  } {
    test(s"checkpointing catalog context leaves expired history intact: " +
      s"managedAtTip=$managedAtTip, withTail=$withTail") {
      val versions = if (managedAtTip) Seq(false, true, true) else Seq(false, true, false, true)
      withTransitionHistory(versions) { history =>
        // Given: cleanup is enabled, and earlier commits and a checkpoint have expired.
        history.snapshot(Some(1)).writeCheckpoint(defaultEngine)
        val logPath = new Path(history.tablePath, "_delta_log")
        val checkpoint = Paths.get(FileNames.checkpointFileSingular(logPath, 1).toString)
        val expired = FileTime.fromMillis(0)
        Seq(history.commitFile(0), history.commitFile(1), checkpoint).foreach { file =>
          Files.setLastModifiedTime(file, expired)
        }

        // When: checkpointing either the catalog-managed tip or a bounded downgrade view.
        val snapshot = history.snapshot(
          bound = if (managedAtTip || !withTail) Some(2) else None,
          tail = if (withTail) List(history.publishedCatalogCommit(2)) else Nil)
        assert(snapshot.wasBuiltAsLatest())
        assert(snapshot.getTableProperties.getOrDefault("delta.enableExpiredLogCleanup", "true")
          === "true")
        snapshot.writeCheckpoint(defaultEngine)

        // Then: catalog context suppresses automatic cleanup for both kinds of snapshot.
        assert(Files.exists(Paths.get(FileNames.checkpointFileSingular(logPath, 2).toString)))
        assert(Files.exists(history.commitFile(0)))
      }
    }
  }

  test("published-only catalog tail is authoritative for snapshot replay") {
    withTransitionHistory(Seq(false, true, true, true, true, false, false)) { history =>
      // Given a published filesystem successor to the catalog tail at v5.
      val tail = List(history.publishedCatalogCommit(5))
      val latest = history.snapshot()
      history.checkSnapshot(latest, 6)

      val timestampSnapshot = TableManager.loadSnapshot(history.tablePath)
        .atTimestamp(latest.getTimestamp(defaultEngine), latest)
        .withLogData(tail.asJava)
        .build(defaultEngine).asInstanceOf[SnapshotImpl]
      history.checkSnapshot(timestampSnapshot, 6)

      val rangeBuilder =
        TableManager.loadCommitRange(history.tablePath, CommitBoundary.atVersion(5))
          .withLogData(tail.asJava)
      assert(rangeBuilder.build(defaultEngine).getEndVersion === 6L)
      assert(rangeBuilder.withMaxCatalogVersion(5).build(defaultEngine).getEndVersion === 5L)

      for (version <- Seq(5L, 6L)) {
        history.snapshot(Some(version)).writeChecksum(defaultEngine, ChecksumWriteMode.FULL)
      }
      val logPath = new Path(history.tablePath, "_delta_log")
      val laterCompaction = Paths.get(FileNames.logCompactionPath(logPath, 5, 6).toString)
      Files.write(laterCompaction, Seq("{}").asJava, UTF_8)

      val boundedByTail = history.snapshot(tail = tail)
      history.checkSnapshot(boundedByTail, 5)
      assert(boundedByTail.getLogSegment.getCompactions.isEmpty)
      assert(FileNames.checksumVersion(
        new Path(boundedByTail.getLogSegment.getLastSeenChecksum.get().getPath))
        === 5L)
      history.checkSnapshot(history.snapshot(bound = Some(5)), 5)
      intercept[KernelException](history.snapshot(Some(6), tail = tail))
      intercept[IllegalArgumentException](history.snapshot(Some(6), Some(5)))

      Files.delete(laterCompaction)
      // A complete checkpoint can advance a latest snapshot past the published-only tail.
      history.snapshot(Some(6)).writeCheckpoint(defaultEngine)
      history.checkSnapshot(history.snapshot(tail = tail), 6)
      history.checkSnapshot(history.snapshot(bound = Some(5), tail = tail), 5)
    }
  }

  for (published <- Seq(false, true)) {
    test(s"version time travel ignores a later unreadable protocol: published=$published") {
      withTransitionHistory(Seq(false, true, true), unsupportedReaderAt = Some(2)) { history =>
        val tail = if (published) Nil else List(history.stageCommit(1), history.stageCommit(2))
        intercept[UnsupportedTableFeatureException](history.snapshot(bound = Some(2), tail = tail))

        val engine = new MetricsEngine(new HadoopFileIO(new Configuration()))
        val tails = if (published) Seq(Nil) else Seq(Nil, tail.take(1), tail)
        for (catalogTail <- tails) {
          engine.resetMetrics()
          history.checkSnapshot(history.snapshot(Some(0), Some(2), catalogTail, engine), 0)
          assert(engine.getJsonHandler.getVersionsRead === Seq(0L))
        }
        history.checkSnapshot(history.snapshot(Some(0)), 0)
      }
    }
  }

  test("timestamp time travel requires a bound for a catalog-managed latest snapshot") {
    withTransitionHistory(Seq(false, true)) { history =>
      val timestamp = history.snapshot(Some(0)).getTimestamp(defaultEngine)
      val latest = history.snapshot(bound = Some(1))
      val builder = TableManager.loadSnapshot(history.tablePath).atTimestamp(timestamp, latest)
      val engine = new MetricsEngine(new HadoopFileIO(new Configuration()))
      intercept[MaxCatalogVersionException](builder.build(engine))
      assert(engine.getJsonHandler.getVersionsRead.isEmpty)
      history.checkSnapshot(
        builder.withMaxCatalogVersion(1).build(engine).asInstanceOf[SnapshotImpl],
        0)
    }
  }

  for (
    (damage, replacement, errorType) <- Seq(
      ("missing", None, classOf[KernelEngineException]),
      ("malformed JSON", Some("{"), classOf[KernelEngineException]),
      (
        "unsupported protocol",
        Some(JsonUtils.rowToJson(createProtocolSingleAction(
          new Protocol(TABLE_FEATURES_MIN_READER_VERSION + 1, TABLE_FEATURES_MIN_WRITER_VERSION)
            .toRow))),
        classOf[UnsupportedProtocolVersionException]))
  ) {
    test(s"fresh replay rejects a staged downgrade with $damage") {
      withTransitionHistory(Seq(true, false)) { history =>
        val staged = history.stageCommit(1)
        history.publish(staged)
        history.checkSnapshot(history.snapshot(bound = Some(1), tail = List(staged)), 1)
        val path = Paths.get(new Path(staged.getFileStatus.getPath).toUri)
        replacement match {
          case Some(action) => history.overwriteCommit(path, Seq(action))
          case None => Files.delete(path)
        }

        val error = intercept[Exception] {
          history.snapshot(bound = Some(1), tail = List(staged))
        }
        assert(errorType.isInstance(error), s"Unexpected replay error: $error")
        if (replacement.isEmpty) {
          assert(error.getMessage.contains(path.getFileName.toString))
        }
        history.checkSnapshot(history.snapshot(bound = Some(1)), 1)
      }
    }
  }

  test("downgrade retains checkpoint protection metadata and readable checkpoints") {
    withTransitionHistory(Seq(false, true, true, false, false), protectedDowngrade = Some(3)) {
      history =>
        history.snapshot(Some(2)).writeCheckpoint(defaultEngine)
        history.snapshot(Some(3)).writeCheckpoint(defaultEngine)

        val latest = history.snapshot()
        val beforeDowngrade = history.snapshot(Some(2))
        history.checkSnapshot(latest, 4)
        history.checkSnapshot(beforeDowngrade, 2)
        assert(latest.getProtocol.getWriterFeatures.contains(checkpointProtection))
        assert(latest.getTableProperties.get(protectBeforeVersion) === "3")
        assert(latest.getLogSegment.getCheckpointVersionOpt.get() === 3L)
        assert(beforeDowngrade.getLogSegment.getCheckpointVersionOpt.get() === 2L)
    }
  }

  test("commit ranges read each version across upgrade and downgrade in order") {
    def versions(range: CommitRange): Seq[Long] = {
      val actions =
        range.getCommitActions(defaultEngine, Set(DeltaAction.ADD, DeltaAction.PROTOCOL).asJava)
      try actions.asScala.map { commit =>
          try {
            val batches = commit.getActions()
            var adds = 0
            var protocols = List.empty[Protocol]
            try batches.asScala.foreach { batch =>
                val rows = batch.getRows()
                try rows.asScala.foreach { row =>
                    val addIndex = row.getSchema.indexOf("add")
                    val protocolIndex = row.getSchema.indexOf("protocol")
                    if (!row.isNullAt(addIndex)) {
                      assert(row.getStruct(addIndex).getString(0).nonEmpty)
                      adds += 1
                    }
                    if (!row.isNullAt(protocolIndex)) {
                      protocols :+= Protocol.fromRow(row.getStruct(protocolIndex))
                    }
                  }
                finally {
                  rows.close()
                  (0 until batch.getSchema.length()).foreach(batch.getColumnVector(_).close())
                }
              }
            finally batches.close()
            assert(adds === (if (commit.getVersion == 0) 0 else 1))
            assert(protocols.size === 1)
            assert(isCatalogManagedSupported(protocols.head) ===
              Set(1L, 2L).contains(commit.getVersion))
            commit.getVersion
          } finally commit.close()
        }.toList
      finally actions.close()
    }

    withTransitionHistory(Seq(false, true, true, false, false)) { history =>
      val pending = (2L to 4L).map(history.stageCommit)
      val beforeDowngrade = TableManager.loadCommitRange(
        history.tablePath,
        CommitBoundary.atVersion(0))
        .withEndBoundary(CommitBoundary.atVersion(2))
        .withMaxCatalogVersion(2)
        .withLogData(List(pending.head).asJava)
        .build(defaultEngine)
      assert(versions(beforeDowngrade) === Seq(0L, 1L, 2L))

      pending.foreach(history.publish)
      val afterDowngrade = TableManager.loadCommitRange(
        history.tablePath,
        CommitBoundary.atVersion(3)).build(defaultEngine)
      val fullRange = TableManager.loadCommitRange(history.tablePath, CommitBoundary.atVersion(0))
        .withEndBoundary(CommitBoundary.atVersion(4))
        .build(defaultEngine)
      assert(versions(afterDowngrade) === Seq(3L, 4L))
      assert(versions(fullRange) === Seq(0L, 1L, 2L, 3L, 4L))
    }
  }

  test("for latest queries we do not load past the maxRatifiedVersion even if " +
    "later versions exist on the file-system") {
    withTempDir { tempDir =>
      withCatalogOwnedPreviewTestTable { (resourceTablePath, resourceLogData) =>
        // Copy the catalog-owned-preview test resource table to the temp directory
        org.apache.commons.io.FileUtils.copyDirectory(
          new java.io.File(resourceTablePath),
          tempDir)

        // "Publish" v1 and v2 (we do both to maintain ordered backfill)
        val deltaLogPath = new Path(tempDir.getPath, "_delta_log")
        val stagedCommitPath = new Path(deltaLogPath, "_staged_commits")
        resourceLogData.foreach { stagedCommit =>
          val stagedCommitFile = new java.io.File(
            stagedCommitPath.toString,
            new Path(stagedCommit.getFileStatus.getPath).getName)
          val publishedCommitFile = new java.io.File(
            FileNames.deltaFile(deltaLogPath.toString, stagedCommit.getVersion))
          org.apache.commons.io.FileUtils.copyFile(stagedCommitFile, publishedCommitFile)
        }

        def convertResourceLogData(logData: ParsedLogData): ParsedLogData = {
          val path = new Path(stagedCommitPath, new Path(logData.getFileStatus.getPath).getName)
          ParsedLogData.forFileStatus(FileStatus.of(
            defaultEngine.getFileSystemClient.resolvePath(path.toString)))
        }

        Seq(0, 1, 2).foreach { maxCatalogVersion =>
          {
            // Try to read the table with no parsedLogData
            val snapshot = TableManager
              .loadSnapshot(tempDir.getPath)
              .withMaxCatalogVersion(maxCatalogVersion)
              .build(defaultEngine)
            assert(snapshot.getVersion == maxCatalogVersion)

          }
          {
            // Try to read the table with parsedLogData
            val parsedLogData = resourceLogData
              .filter(_.getVersion <= maxCatalogVersion)
              .map(convertResourceLogData)
            val snapshot = TableManager
              .loadSnapshot(tempDir.getPath)
              .withMaxCatalogVersion(maxCatalogVersion)
              .withLogData(parsedLogData.asJava)
              .build(defaultEngine)
            assert(snapshot.getVersion == maxCatalogVersion)
          }
        }
      }
    }
  }

  test("for latest queries if we cannot load the maxRatifiedVersion we fail") {
    withCatalogOwnedPreviewTestTable { (tablePath, _) =>
      // We can only test this when no logData is provided. Otherwise we require logData to end
      // with maxRatifiedVersion ==> it should be able to be read.
      val e = intercept[KernelException] {
        TableManager
          .loadSnapshot(tablePath)
          .withMaxCatalogVersion(2)
          .build(defaultEngine)
      }
      assert(e.getMessage.contains("Cannot load table version 2"))
    }
  }

  test("for latest queries we read the _last_checkpoint file") {
    withCatalogOwnedPreviewTestTable { (resourceTablePath, resourceLogData) =>
      // It doesn't matter if the checkpoint actually exists; we just want to check that during
      // log segment building we try to read _last_checkpoint
      val engine = new MetricsEngine(new HadoopFileIO(new Configuration()))
      val snapshot = TableManager
        .loadSnapshot(resourceTablePath)
        .withMaxCatalogVersion(2)
        .withLogData(resourceLogData.asJava)
        .build(engine)
      assert(snapshot.getVersion == 2)
      assert(engine.getJsonHandler.getLastCheckpointMetadataReadCalls == 1)
    }
  }

  test("for commitRange queries with no end boundary we do not load past the maxRatifiedVersion " +
    "even if later versions exist on the file-system") {
    withTempDir { tempDir =>
      withCatalogOwnedPreviewTestTable { (resourceTablePath, resourceLogData) =>
        // Copy the catalog-owned-preview test resource table to the temp directory
        org.apache.commons.io.FileUtils.copyDirectory(
          new java.io.File(resourceTablePath),
          tempDir)

        // "Publish" v1 and v2 (we do both to maintain ordered backfill)
        val deltaLogPath = new Path(tempDir.getPath, "_delta_log")
        val stagedCommitPath = new Path(deltaLogPath, "_staged_commits")
        resourceLogData.foreach { stagedCommit =>
          val stagedCommitFile = new java.io.File(
            stagedCommitPath.toString,
            new Path(stagedCommit.getFileStatus.getPath).getName)
          val publishedCommitFile = new java.io.File(
            FileNames.deltaFile(deltaLogPath.toString, stagedCommit.getVersion))
          org.apache.commons.io.FileUtils.copyFile(stagedCommitFile, publishedCommitFile)
        }

        def convertResourceLogData(logData: ParsedLogData): ParsedLogData = {
          val path = new Path(stagedCommitPath, new Path(logData.getFileStatus.getPath).getName)
          ParsedLogData.forFileStatus(FileStatus.of(
            defaultEngine.getFileSystemClient.resolvePath(path.toString)))
        }

        Seq(0, 1, 2).foreach { maxCatalogVersion =>
          {
            // Try to read the table with no parsedLogData
            val commitRange = TableManager
              .loadCommitRange(tempDir.getPath, CommitBoundary.atVersion(0))
              .withMaxCatalogVersion(maxCatalogVersion)
              .build(defaultEngine)
            assert(commitRange.getEndVersion == maxCatalogVersion)
          }
          {
            // Try to read the table with parsedLogData
            val parsedLogData = resourceLogData
              .filter(_.getVersion <= maxCatalogVersion)
              .map(convertResourceLogData)
            val commitRange = TableManager
              .loadCommitRange(tempDir.getPath, CommitBoundary.atVersion(0))
              .withMaxCatalogVersion(maxCatalogVersion)
              .withLogData(parsedLogData.asJava)
              .build(defaultEngine)
            assert(commitRange.getEndVersion == maxCatalogVersion)
          }
        }
      }
    }
  }

  test("for commitRange queries with no end boundary if we cannot load the maxRatifiedVersion we " +
    "fail") {
    withCatalogOwnedPreviewTestTable { (tablePath, _) =>
      // We can only test this when no logData is provided. Otherwise we require logData to end
      // with maxRatifiedVersion ==> it should be able to be read.
      val e = intercept[KernelException] {
        TableManager
          .loadCommitRange(tablePath, CommitBoundary.atVersion(0))
          .withMaxCatalogVersion(2)
          .build(defaultEngine)
      }
      assert(e.getMessage.contains(
        "Requested table changes ending with endVersion=2 but no log file found for version 2"))
    }
  }
}
