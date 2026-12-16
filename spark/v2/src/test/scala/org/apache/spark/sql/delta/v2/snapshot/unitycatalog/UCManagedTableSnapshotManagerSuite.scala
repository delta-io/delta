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
package org.apache.spark.sql.delta.v2.snapshot.unitycatalog

import scala.jdk.CollectionConverters._

import io.delta.kernel.exceptions.{KernelException, VersionToLoadAfterLatestCommitException}
import io.delta.kernel.unitycatalog.{InMemoryUCClient, UCCatalogManagedClient, UCCatalogManagedTestUtils, UCTableIdentifier}
import org.apache.spark.sql.delta.v2.exception.VersionNotFoundException
import org.apache.spark.sql.delta.v2.interop.DeltaV2SnapshotManager.GetTableChangesParam
import org.apache.spark.sql.delta.v2.kernel.KernelContext
import io.delta.storage.commit.uccommitcoordinator.InvalidTargetTableException

import org.apache.spark.sql.delta.storage.LogStore
import org.scalatest.Outcome
import org.scalatest.funsuite.AnyFunSuite

/** Integration tests for [[UCManagedTableSnapshotManager]]. */
class UCManagedTableSnapshotManagerSuite
    extends AnyFunSuite
    with UCCatalogManagedTestUtils {

  override protected def withFixture(test: NoArgTest): Outcome =
    spark.withActive(super.withFixture(test))

  private val testUcTableId = "testUcTableId"
  private val testTableIdentifier = new UCTableIdentifier("cat", "sch", "tbl")
  private val testUcUri = "https://test-uc.example.com"
  private val testUcToken = "test-token"
  private val testUcAuthConfig = Map("token" -> testUcToken).asJava

  private def kernelContext =
    new KernelContext(Map.empty, LogStore(spark))

  private def createManager(
      ucClient: InMemoryUCClient,
      tablePath: String) = {
    val client = new UCCatalogManagedClient(ucClient)
    val tableInfo =
      new UCTableInfo(testUcTableId, tablePath, testTableIdentifier, testUcUri, testUcAuthConfig)
    new UCManagedTableSnapshotManager(client, tableInfo, kernelContext)
  }

  // Delta Spark creates catalog-managed tables with vacuumProtocolCheck; the shared test table
  // predates that, so this runs `testFx` on a copy whose protocol lists it, with UC ratifying the
  // copy's staged commits.
  private def withUCClientAndTestTableWithVacuumProtocolCheck(
      testFx: (InMemoryUCClientWithMetrics, String, Long) => Unit): Unit = {
    val tempDir = java.nio.file.Files.createTempDirectory("uc-test-table").toFile
    try {
      org.apache.commons.io.FileUtils.copyDirectory(
        new java.io.File(getTestResourceFilePath("catalog-owned-preview")), tempDir)
      val v0 = new java.io.File(tempDir, "_delta_log/00000000000000000000.json").toPath
      val log = new String(java.nio.file.Files.readAllBytes(v0), "UTF-8")
      val withVacuumProtocolCheck =
        log.replace("\"catalogManaged\"", "\"catalogManaged\",\"vacuumProtocolCheck\"")
      assert(withVacuumProtocolCheck != log)
      java.nio.file.Files.write(v0, withVacuumProtocolCheck.getBytes("UTF-8"))

      val ucClient = new InMemoryUCClientWithMetrics("ucMetastoreId")
      val fs = org.apache.hadoop.fs.FileSystem.get(new org.apache.hadoop.conf.Configuration())
      val stagedCommits =
        new java.io.File(tempDir, "_delta_log/_staged_commits").listFiles().sortBy(_.getName)
      stagedCommits.foreach { file =>
        val status = fs.getFileStatus(new org.apache.hadoop.fs.Path(file.getCanonicalPath))
        val version = file.getName.takeWhile(_ != '.').toLong
        ucClient.commit(
          testUcTableId,
          tempDir.toURI,
          new io.delta.storage.commit.TableIdentifier("cat", "sch", "tbl"),
          java.util.Optional.of(new io.delta.storage.commit.Commit(
            version, status, status.getModificationTime)),
          java.util.Optional.empty(),
          java.util.Optional.empty(),
          java.util.Optional.empty(),
          java.util.Optional.empty(),
          java.util.Optional.empty(),
          java.util.Collections.emptyList(),
          java.util.Optional.empty())
      }
      testFx(ucClient, tempDir.getCanonicalPath, stagedCommits.length.toLong)
    } finally {
      org.apache.commons.io.FileUtils.deleteDirectory(tempDir)
    }
  }

  // ==================== Constructor ====================

  test("constructor rejects null arguments") {
    val ucClient = new InMemoryUCClient("testMetastore")
    val client = new UCCatalogManagedClient(ucClient)
    val tableInfo =
      new UCTableInfo(
        testUcTableId,
        "/test/path",
        testTableIdentifier,
        testUcUri,
        testUcAuthConfig)

    val ex1 = intercept[NullPointerException] {
      new UCManagedTableSnapshotManager(null, tableInfo, kernelContext)
    }
    assert(ex1.getMessage == "ucCatalogManagedClient is null")

    val ex2 = intercept[NullPointerException] {
      new UCManagedTableSnapshotManager(client, null, kernelContext)
    }
    assert(ex2.getMessage == "tableInfo is null")

    val ex3 = intercept[NullPointerException] {
      new UCManagedTableSnapshotManager(client, tableInfo, null)
    }
    assert(ex3.getMessage == "kernelContext is null")
  }

  // ==================== loadLatestSnapshot ====================

  test("loadLatestSnapshot: returns snapshot at max ratified version") {
    withUCClientAndTestTableWithVacuumProtocolCheck { (ucClient, tablePath, maxRatifiedVersion) =>
      val manager = createManager(ucClient, tablePath)

      val snapshot = manager.loadLatestSnapshot()

      assert(snapshot.version == maxRatifiedVersion)
      assert(ucClient.getLastGetCommitsTableIdentifier.getNamespace.toSeq == Seq("cat", "sch"))
      assert(ucClient.getLastGetCommitsTableIdentifier.getName == "tbl")
    }
  }

  test("loadLatestSnapshot: throws when table does not exist in catalog") {
    val ucClient = new InMemoryUCClient("ucMetastoreId")
    val tableInfo = new UCTableInfo(
      "nonExistentTableId",
      "/fake/path",
      testTableIdentifier,
      testUcUri,
      testUcAuthConfig)
    val client = new UCCatalogManagedClient(ucClient)
    val manager = new UCManagedTableSnapshotManager(client, tableInfo, kernelContext)

    val ex = intercept[RuntimeException] {
      manager.loadLatestSnapshot()
    }
    assert(ex.getCause.isInstanceOf[InvalidTargetTableException])
  }

  // ==================== loadSnapshotAt ====================

  test("loadSnapshotAt: valid versions including v0 succeed, invalid versions throw") {
    withUCClientAndTestTableWithVacuumProtocolCheck { (ucClient, tablePath, maxRatifiedVersion) =>
      val manager = createManager(ucClient, tablePath)

      assert(manager.loadSnapshotAt(0L).version == 0L)
      assert(manager.loadSnapshotAt(1L).version == 1L)

      intercept[IllegalArgumentException] { manager.loadSnapshotAt(-1L) }
      Seq(maxRatifiedVersion + 1, maxRatifiedVersion + 10).foreach { version =>
        intercept[VersionToLoadAfterLatestCommitException] { manager.loadSnapshotAt(version) }
      }
    }
  }

  // ==================== checkVersionExists ====================

  test("checkVersionExists: validates version bounds and allowOutOfRange flag") {
    withUCClientAndTestTable { (ucClient, tablePath, maxRatifiedVersion) =>
      val manager = createManager(ucClient, tablePath)

      // Valid versions including v0 do not throw
      manager.checkVersionExists(
        0L,
        /* mustBeRecreatable= */ true,
        /* allowOutOfRange= */ false)
      manager.checkVersionExists(
        maxRatifiedVersion,
        /* mustBeRecreatable= */ true,
        /* allowOutOfRange= */ false)
      manager.checkVersionExists(
        maxRatifiedVersion - 1,
        /* mustBeRecreatable= */ true,
        /* allowOutOfRange= */ false)
      manager.checkVersionExists(
        1L,
        /* mustBeRecreatable= */ true,
        /* allowOutOfRange= */ false)
      manager.checkVersionExists(
        1L,
        /* mustBeRecreatable= */ false,
        /* allowOutOfRange= */ false)

      // Out-of-bounds versions throw
      val belowLowerBound = intercept[VersionNotFoundException] {
        manager.checkVersionExists(
          -1L,
          /* mustBeRecreatable= */ true,
          /* allowOutOfRange= */ false)
      }
      assert(belowLowerBound.getUserVersion == -1L)
      assert(belowLowerBound.getEarliest == 0L)
      assert(belowLowerBound.getLatest == maxRatifiedVersion)

      val aboveUpperBound = intercept[VersionNotFoundException] {
        manager.checkVersionExists(
          maxRatifiedVersion + 10,
          /* mustBeRecreatable= */ true,
          /* allowOutOfRange= */ false)
      }
      assert(aboveUpperBound.getUserVersion == maxRatifiedVersion + 10)
      assert(aboveUpperBound.getEarliest == 0L)
      assert(aboveUpperBound.getLatest == maxRatifiedVersion)

      // allowOutOfRange=true bypasses upper bound check
      manager.checkVersionExists(
        maxRatifiedVersion + 10,
        /* mustBeRecreatable= */ true,
        /* allowOutOfRange= */ true)
    }
  }

  // ==================== getActiveCommitAtTime ====================

  test("getActiveCommitAtTime: resolves timestamps across all boundaries") {
    withUCClientAndTestTable { (ucClient, tablePath, _) =>
      val manager = createManager(ucClient, tablePath)

      // Before first commit (v0) - throws without canReturnEarliestCommit
      intercept[KernelException] {
        manager.getActiveCommitAtTime(
          v0Ts - 1,
          /* canReturnLastCommit= */ false,
          /* mustBeRecreatable= */ true,
          /* canReturnEarliestCommit= */ false)
      }
      intercept[KernelException] {
        manager.getActiveCommitAtTime(
          -100L,
          /* canReturnLastCommit= */ false,
          /* mustBeRecreatable= */ true,
          /* canReturnEarliestCommit= */ false)
      }
      // With canReturnEarliestCommit, returns v0
      val earliestCommit = manager.getActiveCommitAtTime(
        v0Ts - 1,
        /* canReturnLastCommit= */ false,
        /* mustBeRecreatable= */ true,
        /* canReturnEarliestCommit= */ true)
      assert(earliestCommit.getVersion == 0L)

      // Exact and between-commit timestamps
      def activeVersion(ts: Long): Long =
        manager
          .getActiveCommitAtTime(
            ts,
            /* canReturnLastCommit= */ false,
            /* mustBeRecreatable= */ true,
            /* canReturnEarliestCommit= */ false)
          .getVersion

      assert(activeVersion(v0Ts) == 0L)
      assert(activeVersion(v0Ts + 1) == 0L)
      assert(activeVersion(v1Ts) == 1L)
      assert(activeVersion(v1Ts + 1) == 1L)
      assert(activeVersion(v2Ts) == 2L)

      // After last commit (v2) - throws without canReturnLastCommit
      intercept[KernelException] {
        manager.getActiveCommitAtTime(
          v2Ts + 1,
          /* canReturnLastCommit= */ false,
          /* mustBeRecreatable= */ true,
          /* canReturnEarliestCommit= */ false)
      }
      intercept[KernelException] {
        manager.getActiveCommitAtTime(
          Long.MaxValue,
          /* canReturnLastCommit= */ false,
          /* mustBeRecreatable= */ true,
          /* canReturnEarliestCommit= */ false)
      }
      // With canReturnLastCommit, returns v2
      val lastCommit = manager.getActiveCommitAtTime(
        v2Ts + 1,
        /* canReturnLastCommit= */ true,
        /* mustBeRecreatable= */ true,
        /* canReturnEarliestCommit= */ false)
      assert(lastCommit.getVersion == 2L)
    }
  }

  test("getActiveCommitAtTime: non-recreatable path returns earliest delta file") {
    withUCClientAndTestTable { (ucClient, tablePath, _) =>
      val manager = createManager(ucClient, tablePath)

      val active = manager.getActiveCommitAtTime(
        v0Ts - 1,
        /* canReturnLastCommit= */ false,
        /* mustBeRecreatable= */ false,
        /* canReturnEarliestCommit= */ true)

      assert(active.getVersion == 0L)
    }
  }

  // ==================== getTableChanges ====================

  test("getTableChanges: returns valid ranges and rejects invalid arguments") {
    withUCClientAndTestTable { (ucClient, tablePath, maxRatifiedVersion) =>
      val manager = createManager(ucClient, tablePath)

      // Valid ranges including v0 and latest boundaries
      val fullRange = manager.getTableChanges(
        defaultEngine, GetTableChangesParam(0L, Some(maxRatifiedVersion)))
      assert(fullRange.getStartVersion == 0L)
      assert(fullRange.getEndVersion == maxRatifiedVersion)
      assert(ucClient.getLastGetCommitsTableIdentifier.getNamespace.toSeq == Seq("cat", "sch"))
      assert(ucClient.getLastGetCommitsTableIdentifier.getName == "tbl")

      val toLatest = manager.getTableChanges(defaultEngine, GetTableChangesParam(1L, None))
      assert(toLatest.getStartVersion == 1L)
      assert(toLatest.getEndVersion == maxRatifiedVersion)

      val single = manager.getTableChanges(defaultEngine, GetTableChangesParam(1L, Some(1L)))
      assert(single.getStartVersion == 1L)
      assert(single.getEndVersion == 1L)

      val first = manager.getTableChanges(defaultEngine, GetTableChangesParam(0L, Some(0L)))
      assert(first.getStartVersion == 0L)
      assert(first.getEndVersion == 0L)

      val last = manager.getTableChanges(
        defaultEngine,
        GetTableChangesParam(maxRatifiedVersion, Some(maxRatifiedVersion)))
      assert(last.getStartVersion == maxRatifiedVersion)
      assert(last.getEndVersion == maxRatifiedVersion)

      // Invalid ranges throw
      intercept[IllegalArgumentException] {
        manager.getTableChanges(
          defaultEngine,
          GetTableChangesParam(maxRatifiedVersion, Some(maxRatifiedVersion - 1)))
      }
    }
  }

  test("getTableChanges: throws typed exceptions for future start and end versions") {
    withUCClientAndTestTable { (ucClient, tablePath, maxRatifiedVersion) =>
      val manager = createManager(ucClient, tablePath)

      Seq(maxRatifiedVersion + 1, maxRatifiedVersion + 5).foreach { version =>
        intercept[VersionToLoadAfterLatestCommitException] {
          manager.getTableChanges(defaultEngine, GetTableChangesParam(version, None))
        }
        intercept[VersionToLoadAfterLatestCommitException] {
          manager.getTableChanges(defaultEngine, GetTableChangesParam(0L, Some(version)))
        }
      }
    }
  }

  // ==================== Exception Propagation ====================

  test("operations propagate InvalidTargetTableException from client") {
    val ucClient = new InMemoryUCClient("ucMetastoreId")
    val tableInfo = new UCTableInfo(
      "nonExistentTableId",
      "/fake/path",
      testTableIdentifier,
      testUcUri,
      testUcAuthConfig)
    val client = new UCCatalogManagedClient(ucClient)
    val manager = new UCManagedTableSnapshotManager(client, tableInfo, kernelContext)

    val ex1 = intercept[RuntimeException] { manager.loadLatestSnapshot() }
    assert(ex1.getCause.isInstanceOf[InvalidTargetTableException])

    val ex2 = intercept[RuntimeException] { manager.loadSnapshotAt(0L) }
    assert(ex2.getCause.isInstanceOf[InvalidTargetTableException])

    val ex3 = intercept[RuntimeException] { manager.checkVersionExists(0L, true, false) }
    assert(ex3.getCause.isInstanceOf[InvalidTargetTableException])

    val ex4 = intercept[RuntimeException] {
      manager.getTableChanges(defaultEngine, GetTableChangesParam(0L, None))
    }
    assert(ex4.getCause.isInstanceOf[InvalidTargetTableException])
  }
}
