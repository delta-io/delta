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

package org.apache.spark.sql.delta.amt

import java.sql.Timestamp

import org.apache.spark.sql.delta.{DeltaConfigs, DeltaFileProviderUtils, DeltaLog, DeltaLogFileIndex, DeltaOperations, DeltaSingleCommit, SingleCommit, TypeWideningTableFeatureBase}
import org.apache.spark.sql.delta.DeltaTestUtils.createTestAddFile
import org.apache.spark.sql.delta.actions.{Action, AddCDCFile, AddFile, Checkpoint, CommitInfo, FileAction, RemoveFile, SingleAction}
import org.apache.spark.sql.delta.amt.AMTManifestReader.AMTInlineManifestCommit
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.implicits.singleActionEncoder
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.test.shims.GridTestShim
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, FileNames}
import org.apache.hadoop.fs.Path

import org.apache.spark.SparkConf
import org.apache.spark.sql.catalyst.TableIdentifier
import org.apache.spark.sql.functions.col
import org.apache.spark.sql.internal.SQLConf

private object RemoveFileHistoryFeature extends TypeWideningTableFeatureBase("testRemoveFile") {
  override def actionUsesFeature(action: Action): Boolean = action match {
    case remove: RemoveFile => remove.path == "part-00001.parquet"
    case _ => false
  }
}

/**
 * Tests for DeltaSingleCommit handling with log and manifest commits.
 */
class AMTSingleCommitSuite extends AMTIncrementalWriteTestBase with GridTestShim {

  override def catalogOwnedCoordinatorBackfillBatchSize: Option[Int] = Some(1)

  override protected def sparkConf: SparkConf = super.sparkConf
    .set(DeltaSQLConf.DELTA_COMMIT_INFO_DATA_CHANGE_READ_ENABLED.key, "true")
    .set(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key, "true")

  /**
   * Create an AMT-featured table with `numVersions` plain INSERT commits that all stay classic log
   * commits (checkpoint interval far away, huge size threshold so no manifest is emitted); return
   * its [[DeltaLog]].
   */
  private def createLogCommitTable(name: String, numVersions: Int): DeltaLog = {
    createAMTTable(name, checkpointInterval = 1000)
    (1 to numVersions).foreach(i => sql(s"INSERT INTO $name VALUES ($i)"))
    deltaLogForName(name)
  }

  /** A [[SingleCommit]] handle for exactly `version`. */
  private def commitAt(deltaLog: DeltaLog, version: Long): SingleCommit =
    deltaLog.getSingleCommitIterator(startVersion = version)
      .find(_.version == version)
      .getOrElse(fail(s"no commit at version $version"))
      .asInstanceOf[SingleCommit]

  gridTest("timestamp uses ICT or falls back to file modification time")(
    Seq[(Option[CommitInfo], Long)](
      (Some(CommitInfo.empty().copy(
        timestamp = new Timestamp(1000L), inCommitTimestamp = Some(2000L))), 2000L),
      (Some(CommitInfo.empty().copy(timestamp = new Timestamp(1000L))), 3000L),
      (None, 3000L))) { case (commitInfoOpt, expectedTimestamp) =>
    withTempDir { dir =>
      val deltaLog = DeltaLog.forTable(spark, new Path(dir.getCanonicalPath))
      val hadoopConf = deltaLog.newDeltaHadoopConf()
      val commitPath = FileNames.unsafeDeltaFile(deltaLog.logPath, 0L)
      val fs = commitPath.getFileSystem(hadoopConf)
      fs.mkdirs(deltaLog.logPath)
      val actions: Seq[Action] = commitInfoOpt.toSeq :+ createTestAddFile(encodedPath = "a")
      deltaLog.store.write(commitPath, actions.iterator.map(_.json), overwrite = false, hadoopConf)
      fs.setTimes(commitPath, 3000L, -1L)
      val status = fs.getFileStatus(commitPath)
      val commit: DeltaSingleCommit = SingleCommit(deltaLog, 0L, status)
      assert(commit.timestamp === expectedTimestamp)
      assert(commit.getActionsIterator().processAndClose(_.toList) === actions.toList)
    }
  }

  test("getActionsIterator returns the commit's actions and matches getChanges") {
    withTable("amt_getactions") {
      val deltaLog = createLogCommitTable("amt_getactions", numVersions = 3)
      val viaHandle = deltaLog.getSingleCommitIterator(startVersion = 0).map { commit =>
        (commit.version, commit.getActionsIterator().processAndClose(_.toList))
      }.toList
      val viaGetChanges = deltaLog.getChanges(startVersion = 0).map {
        case (version, actions) => (version, actions.toList)
      }.toList
      assert(viaHandle === viaGetChanges)
    }
  }

  test("getActionsIterator is rewindable and replays the same actions") {
    withTable("amt_rewind") {
      val deltaLog = createLogCommitTable("amt_rewind", numVersions = 1)
      // Version 1 is the single INSERT; open its actions and read twice via rewind().
      val iter = commitAt(deltaLog, 1L).getActionsIterator()
      try {
        val firstPass = iter.toList
        assert(firstPass.nonEmpty)
        iter.rewind()
        assert(iter.toList === firstPass)
      } finally {
        iter.close()
      }
    }
  }

  test("getActionsIterator returns all actions of a multi-action commit") {
    withTable("amt_multi_action") {
      val name = "amt_multi_action"
      // v1 adds "old"; v2 packs several data actions -- three new AddFiles and a RemoveFile of
      // "old" -- into one manual commit so the commit has more than one action.
      val deltaLog = createLogCommitTable(name, numVersions = 0)
      val oldFile = createTestAddFile(encodedPath = "old")
      deltaLog.startTransaction()
        .commit(Seq(oldFile), DeltaOperations.ManualUpdate)
      val dataActions: Seq[Action] = Seq(
        createTestAddFile(encodedPath = "a"),
        createTestAddFile(encodedPath = "b"),
        createTestAddFile(encodedPath = "c"),
        oldFile.remove)
      deltaLog.startTransaction()
        .commit(dataActions, DeltaOperations.ManualUpdate)

      // Read commit 2 (the multi-action one) back through the DeltaSingleCommit API.
      val commit = commitAt(deltaLog, 2L)
      val actions = commit.getActionsIterator().processAndClose(_.toList)

      // It contains more than one action, and every data action we committed is present (order and
      // exact identity of synthesized CommitInfo/Protocol are not asserted -- commit() adds those).
      assert(actions.size > 1, s"expected a multi-action commit, got: $actions")
      val addedPaths = actions.collect { case a: AddFile => a.path }.toSet
      assert(addedPaths === Set("a", "b", "c"), s"missing AddFiles, got: $addedPaths")
      val removedPaths = actions.collect { case r: RemoveFile => r.path }.toSet
      assert(removedPaths === Set("old"), s"missing RemoveFile, got: $removedPaths")

      // The authoritative invariant: getActionsIterator returns exactly what getChanges returns for
      // this same multi-action commit.
      val viaGetChanges = deltaLog.getChanges(startVersion = 2).next()._2.toList
      assert(actions === viaGetChanges)
    }
  }

  test("getSingleCommitIterator yields one DeltaSingleCommit per commit with the right version") {
    withSQLConf(DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.defaultTablePropertyKey -> "true") {
      withTable("amt_versions") {
        val deltaLog = createLogCommitTable("amt_versions", numVersions = 3)
        // CREATE is version 0, the three INSERTs are versions 1..3.
        val commits = deltaLog.getSingleCommitIterator(startVersion = 0).toList
        assert(commits.map(_.version) === (0L to 3L).toList)

        val inCommitTimestamps = deltaLog.getChanges(startVersion = 0).map {
          case (version, actions) =>
            actions.collectFirst { case info: CommitInfo => info }.flatMap(_.inCommitTimestamp)
              .getOrElse(fail(s"missing ICT for version $version"))
        }.toList
        assert(commits.map(_.timestamp) === inCommitTimestamps)

        // The implementation-specific modification time matches getChangeLogFiles even with ICT.
        val fileModTimes =
          deltaLog.getChangeLogFiles(startVersion = 0).map(_._2.getModificationTime).toList
        assert(commits.map(_.asInstanceOf[SingleCommit].fileModificationTimestamp) === fileModTimes)
      }
    }
  }

  test("getSingleCommitIterator endVersion override bounds the range (both inclusive)") {
    withTable("amt_range") {
      val deltaLog = createLogCommitTable("amt_range", numVersions = 5)
      val commits = deltaLog.getSingleCommitIterator(
        startVersion = 1, endVersion = 3, catalogTableOpt = None, failOnDataLoss = true).toList
      assert(commits.map(_.version) === List(1L, 2L, 3L))
    }
  }

  private val insertTwoRows: String => Unit = { name =>
    sql(s"INSERT INTO $name VALUES (1)")
    sql(s"INSERT INTO $name VALUES (2)")
  }

  private val insertThirdRow: Option[AMTCheckpointTrigger] =
    Some(name => Right(s"INSERT INTO $name VALUES (3)"))

  testAcrossAMTCheckpointScenarios(
    "getLogCommitActionsIteratorUnsafe reads a log commit like getActionsIterator",
    tableName = "amt_log_read")(
    setup = insertTwoRows,
    inlineCheckpointTriggerActionsOrSQL = insertThirdRow
  ) { context =>
    val deltaLog = deltaLogForName(context.tableName)
    val logCommits =
      (0L to context.manifestCommitVersion).filter(checkpointAt(deltaLog, _).isEmpty)
    assert(logCommits.nonEmpty, "expected at least one log commit before the manifest commit")
    logCommits.foreach { v =>
      val commit = commitAt(deltaLog, v)
      val viaUnsafe = commit.asInstanceOf[SingleCommit]
        .getLogCommitActionsIteratorUnsafe().processAndClose(_.toList)
      val viaPlain = commit.getActionsIterator().processAndClose(_.toList)
      assert(viaUnsafe === viaPlain, s"v$v disagreed between the unsafe and plain readers")
    }
  }

  testAcrossAMTCheckpointScenarios(
    "getLogCommitActionsIteratorUnsafe throws on a manifest commit",
    tableName = "amt_manifest_read")(
    setup = insertTwoRows,
    inlineCheckpointTriggerActionsOrSQL = insertThirdRow
  ) { context =>
    val deltaLog = deltaLogForName(context.tableName)
    val manifestVersion = context.manifestCommitVersion
    val commit = commitAt(deltaLog, manifestVersion)
    val e = intercept[IllegalStateException] {
      commit.asInstanceOf[SingleCommit]
        .getLogCommitActionsIteratorUnsafe().processAndClose(_.toList)
    }
    assert(e.getMessage.contains(s"commit $manifestVersion"))
    assert(e.getMessage.contains("cannot be read as a log commit"))
  }

  testAcrossAMTCheckpointScenarios(
    "parallelReadAndParseLogCommitsAsSeqUnsafe throws if any commit is a manifest commit",
    tableName = "amt_par_manifest")(
    setup = insertTwoRows,
    inlineCheckpointTriggerActionsOrSQL = insertThirdRow
  ) { context =>
    val deltaLog = deltaLogForName(context.tableName)
    val firstLogCommit = context.postSetupSnapshot.version
    assert(checkpointAt(deltaLog, firstLogCommit).isEmpty, s"v$firstLogCommit must be a log commit")
    val commits = DeltaFileProviderUtils.getCommitsInVersionRange(
      spark,
      deltaLog,
      startVersion = firstLogCommit,
      endVersion = context.manifestCommitVersion,
      catalogTableOpt = None)
    val e = intercept[Exception] {
      DeltaFileProviderUtils.parallelReadAndParseLogCommitsAsSeqUnsafe(spark, commits)
    }
    val causes = Iterator.iterate[Throwable](e)(_.getCause).takeWhile(_ != null).toList
    assert(
      causes.exists { c =>
        c.isInstanceOf[IllegalStateException] &&
          c.getMessage != null && c.getMessage.contains("cannot be read as a log commit")
      },
      s"expected an IllegalStateException about a manifest commit in the cause chain, got: " +
        causes.map(c => s"${c.getClass.getName}: ${c.getMessage}").mkString(" -> "))
  }

  testAcrossAMTCheckpointScenarios(
    "parallelReadAndParseLogCommitsAsSeqUnsafe reads a range after the manifest commit",
    tableName = "amt_par_after_manifest")(
    setup = insertTwoRows,
    inlineCheckpointTriggerActionsOrSQL = insertThirdRow
  ) { context =>
    val deltaLog = deltaLogForName(context.tableName)
    // Three log commits land after the manifest commit, so the table looks like
    // [.., log, manifest, log, log, log] and the range below starts past the manifest commit.
    (4 to 6).foreach(i => sql(s"INSERT INTO ${context.tableName} VALUES ($i)"))
    val firstLogCommit = context.manifestCommitVersion + 1
    val lastLogCommit = context.manifestCommitVersion + 3
    assert((firstLogCommit to lastLogCommit).forall(checkpointAt(deltaLog, _).isEmpty),
      s"v$firstLogCommit..v$lastLogCommit must all be log commits")

    val commits = DeltaFileProviderUtils.getCommitsInVersionRange(
      spark,
      deltaLog,
      startVersion = firstLogCommit,
      endVersion = lastLogCommit,
      catalogTableOpt = None)
    // Does not throw.
    val viaUnsafe = DeltaFileProviderUtils.parallelReadAndParseLogCommitsAsSeqUnsafe(spark, commits)
    val viaPlain = commits.map(_.getActionsIterator().processAndClose(_.toSeq))
    assert(viaUnsafe === viaPlain)
  }

  /**
   * The data-changing file actions in `actions`, keyed by (path, deletion-vector id,
   * add-vs-remove).
   */
  private def dataChangeKeys(amtDeltaLog: DeltaLog, actions: Seq[Action]): Set[(String, Boolean)] =
    actions
      .collect { case f: FileAction if f.dataChange => f }
      .map(f => (
        f.toUniqueFileActionTuple(amtDeltaLog.dataPath, useObjectIdentity = true).toString,
        f.isInstanceOf[AddFile]))
      .toSet

  /**
   * Asserts that the manifest commit at `version` reconstructs `expectedAdds` AddFiles and
   * `expectedRemoves` RemoveFiles for Change Data Feed, and that they are the data-changing file
   * actions the commit wrote inline.
   */
  private def assertReconstructedActions(
      amtDeltaLog: DeltaLog,
      version: Long,
      expectedAdds: Int,
      expectedRemoves: Int): Unit = {
    val actions = commitAt(amtDeltaLog, version).getActions(skipNoDataChangeFileActions = true)
    val adds = actions.count(_.isInstanceOf[AddFile])
    val removes = actions.count(_.isInstanceOf[RemoveFile])
    assert(adds == expectedAdds && removes == expectedRemoves,
      s"v$version: expected $expectedAdds add(s) / $expectedRemoves remove(s), got " +
        s"$adds / $removes from $actions")
    assert(
      dataChangeKeys(amtDeltaLog, actions) ==
        dataChangeKeys(amtDeltaLog, actionsAt(amtDeltaLog, version)),
      s"v$version: the reconstructed file actions must match the inline ones; got $actions")
  }

  test("getActions returns the inline actions on a log commit") {
    withTable("amt_cdf_log") {
      val deltaLog = createLogCommitTable("amt_cdf_log", numVersions = 3)
      assert(checkpointAt(deltaLog, 2L).isEmpty, "v2 must be a log commit for this test")
      val commit = commitAt(deltaLog, 2L)
      val fromApi = commit.getActions()
      val inline = commit.getActionsIterator().processAndClose(_.toList)
      assert(fromApi === inline,
        s"log-commit actions must equal the inline actions; got $fromApi vs $inline")
    }
  }

  test(
    "getActions returns inline file actions when the content root version lags"
  ) {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val manifestCommitVersion = amtDeltaLog.update().version
        val checkpoint = checkpointAt(amtDeltaLog, manifestCommitVersion)
          .getOrElse(fail(s"expected a checkpoint at v$manifestCommitVersion"))
        assert(checkpoint.contentRoot.version < manifestCommitVersion,
          "the deferred checkpoint must have a lagging content root")

        val inlineAdd = fakeAdd(100)
        val commitPath =
          DeltaCommitFileProvider(amtDeltaLog.unsafeVolatileSnapshot)
            .deltaFile(manifestCommitVersion)
        val hadoopConf = amtDeltaLog.newDeltaHadoopConf()
        val actions = amtDeltaLog.store.readAsIterator(commitPath, hadoopConf).toSeq :+
          inlineAdd.json
        amtDeltaLog.store.write(commitPath, actions.iterator, overwrite = true, hadoopConf)

        val fileActions = commitAt(amtDeltaLog, manifestCommitVersion).getActions()
          .collect { case action: FileAction => action }
        assert(fileActions === Seq(inlineAdd))
      }
    }
  }

  test("getActions return AddFiles from root correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        // A handful of net-new files, staying in root.
        withInline { commitAmt(amtDeltaLog, (100 to 102).map(fakeAdd)) }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 3, expectedRemoves = 0)
      }
    }
  }

  test("getActions return AddFiles from leaf correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val leavesBefore = leafPointers(amtDeltaLog.update()).size
        val version = amtDeltaLog.update().version + 1
        // Enough new files that the root spills to new leaves.
        withInline { commitAmt(amtDeltaLog, (100 to 124).map(fakeAdd)) }
        assert(leafPointers(amtDeltaLog.update()).size > leavesBefore,
          "The insert must spill at least one new leaf for this scenario to be meaningful.")
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 25, expectedRemoves = 0)
      }
    }
  }

  test("getActions returns RemoveFiles from deleted_positions correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, Seq(removeOf(amtDeltaLog, 1))) }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 0, expectedRemoves = 1)
      }
    }
  }

  test("getActions returns RemoveFiles from root tombstone correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        // Append a root-resident file (under the cap), then delete it in the next inline commit so
        // the delete is a no-back-reference remove that becomes a DELETED root DATA entry.
        withInline { commitAmt(amtDeltaLog, Seq(fakeAdd(31))) }
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, Seq(removeOf(amtDeltaLog, 31))) }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 0, expectedRemoves = 1)
      }
    }
  }

  test(
    "getActions returns RemoveFiles and AddFiles from replaced_positions correctly"
  ) {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        // Remove the leaf-resident file and re-add it under a new DV.
        withInline {
          commitAmt(amtDeltaLog, removeAndReAddWithDV(amtDeltaLog, Left(1)))
        }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 1, expectedRemoves = 1)
      }
    }
  }

  test("getActions returns RemoveFiles and AddFiles root update correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        withInline { commitAmt(amtDeltaLog, Seq(fakeAdd(31))) }
        val version = amtDeltaLog.update().version + 1
        // Remove the root-resident file and re-add it under a new DV.
        withInline {
          commitAmt(amtDeltaLog, removeAndReAddWithDV(amtDeltaLog, Left(31)))
        }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 1, expectedRemoves = 1)
      }
    }
  }

  test(
    "getActions mixed case correctly - insert + leaf delete + leaf DV update"
  ) {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        // File 1 deleted, file 2 DV-updated, file 100 inserted -- all in one inline commit.
        val actions =
          Seq[Action](removeOf(amtDeltaLog, 1)) ++
            removeAndReAddWithDV(amtDeltaLog, Left(2)) ++
            Seq(fakeAdd(100))
        withInline { commitAmt(amtDeltaLog, actions) }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 2, expectedRemoves = 2)
      }
    }
  }

  test("getActions returns RemoveFiles across multiple leaves correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val leaves = leafToAddFileMap(amtDeltaLog).values.toSeq
        assert(leaves.size >= 2, "scenario needs at least two leaves.")
        val version = amtDeltaLog.update().version + 1
        val actions = Seq[Action](leaves(0).head.remove, leaves(1).head.remove)
        withInline { commitAmt(amtDeltaLog, actions) }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 0, expectedRemoves = 2)
      }
    }
  }

  test("getActions pairs preimage/postimage across multiple leaves correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val leaves = leafToAddFileMap(amtDeltaLog).values.toSeq
        assert(leaves.size >= 2, "scenario needs at least two leaves.")
        val version = amtDeltaLog.update().version + 1
        // DV-update one file in each of two leaves: each leaf contributes a preimage remove
        // plus a modified root re-add.
        val actions =
          removeAndReAddWithDV(amtDeltaLog, Right(leaves(0).head)) ++
            removeAndReAddWithDV(amtDeltaLog, Right(leaves(1).head))
        withInline { commitAmt(amtDeltaLog, actions) }
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 2, expectedRemoves = 2)
      }
    }
  }

  test("getActions reconstructs a fully deleted leaf correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val leaf = leafToAddFileMap(amtDeltaLog).values.head
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, leaf.map(_.remove)) }
        assertReconstructedActions(
          amtDeltaLog, version, expectedAdds = 0, expectedRemoves = leaf.size)
      }
    }
  }

  test("getActions mixed case across leaves correctly") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        // A root-resident file to delete alongside the leaf-level changes.
        withInline { commitAmt(amtDeltaLog, Seq(fakeAdd(31))) }
        val leaves = leafToAddFileMap(amtDeltaLog).values.toSeq
        assert(leaves.size >= 2, "scenario needs at least two leaves.")
        val version = amtDeltaLog.update().version + 1
        // Leaf A: delete a file. Leaf B: DV-update. Plus a root delete and an insert.
        val actions =
          Seq[Action](leaves(0).head.remove) ++
            removeAndReAddWithDV(amtDeltaLog, Right(leaves(1).head)) ++
            Seq[Action](removeOf(amtDeltaLog, 31), fakeAdd(100))
        withInline { commitAmt(amtDeltaLog, actions) }
        // leaf A delete (1 rm) + leaf B DV update (1 add + 1 rm) + root delete (1 rm) + insert
        // (1 add) = 2 adds, 3 removes.
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 2, expectedRemoves = 3)
      }
    }
  }

  test("getActions honors commitInfo.dataChange with skipNoDataChangeFileActions") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.DELTA_COMMIT_INFO_DATA_CHANGE_READ_ENABLED.key -> "true") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        // A compaction style commit: remove a live leaf file and add a fresh file, both
        // dataChange=false. The tree still records the delete + insert, but CommitInfo.dataChange
        // is Some(false), so the reconstruction must suppress them entirely.
        val actions = Seq[Action](
          removeOf(amtDeltaLog, 1).copy(dataChange = false),
          fakeAdd(200, dataChange = false))
        withInline { commitAmt(amtDeltaLog, actions) }

        val commit = commitAt(amtDeltaLog, version)
        val commitInfo = commit.getActionsIterator().processAndClose(_.toList)
          .collectFirst { case ci: CommitInfo => ci }
        assert(commitInfo.flatMap(_.dataChange).contains(false),
          s"expected a no-data-change commit; got ${commitInfo.flatMap(_.dataChange)}.")
        assertReconstructedActions(amtDeltaLog, version, expectedAdds = 0, expectedRemoves = 0)
        // Without skipNoDataChangeFileActions, the tree's delete and insert are still returned,
        // and carry the commit's dataChange=false.
        val allFileActions = commit.getActions().collect { case action: FileAction => action }
        assert(allFileActions.count(_.isInstanceOf[AddFile]) === 1)
        assert(allFileActions.count(_.isInstanceOf[RemoveFile]) === 1)
        assert(allFileActions.forall(!_.dataChange), allFileActions)
      }
    }
  }

  test("feature history contains RemoveFile from an inline manifest commit") {
    withSQLConf(
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true",
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withTable("amt_feature_history") {
        createAMTTable("amt_feature_history", checkpointInterval = Int.MaxValue)
        val deltaLog = deltaLogForName("amt_feature_history")
        val table = DeltaTableV2(spark, TableIdentifier("amt_feature_history"), "DROP FEATURE")
        setupAmt(deltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 11)
        assert(!RemoveFileHistoryFeature.historyContainsFeature(spark, table, deltaLog.update()))

        val version = deltaLog.update().version + 1
        withInline {
          commitAmt(deltaLog, Seq(removeOf(deltaLog, 1).copy(dataChange = false)))
        }
        assert(checkpointAt(deltaLog, version).isDefined)
        val snapshot = deltaLog.update()
        stripInlineAddAndRemoveActions(deltaLog, version)
        assert(RemoveFileHistoryFeature.historyContainsFeature(spark, table, snapshot))
      }
    }
  }

  test("getChanges reconstructs AddFile and RemoveFile while preserving inline actions") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED.key -> "true") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        val cdc = AddCDCFile("cdc-100.parquet", Map.empty, size = 1L)
        val add = fakeAdd(100)
        val remove = removeOf(amtDeltaLog, 1)
        withInline {
          commitAmt(amtDeltaLog, Seq[Action](remove, add, cdc))
        }

        val retainedInlineActions = stripInlineAddAndRemoveActions(amtDeltaLog, version)
        val actions = amtDeltaLog.getChanges(version).next()._2
        val iteratorActions = commitAt(amtDeltaLog, version)
          .getActionsIterator()
          .processAndClose(_.toSeq)

        assert(actions.collect { case action: AddFile => action.path } === Seq(add.path))
        assert(actions.collect { case action: RemoveFile => action.path } === Seq(remove.path))
        // The tree does not record when a file was removed, so a reconstructed remove carries
        // the commit timestamp rather than the time it was read.
        val commitTimestamp = actions.collectFirst { case ci: CommitInfo => ci }
          .flatMap(_.inCommitTimestamp)
          .getOrElse(commitAt(amtDeltaLog, version).fileModificationTimestamp)
        assert(actions.collect { case action: RemoveFile => action.deletionTimestamp } ===
          Seq(Some(commitTimestamp)))
        assert(actions.collect { case action: AddCDCFile => action } === Seq(cdc))
        assert(actions.exists(_.isInstanceOf[Checkpoint]))
        assert(actions.filter {
          case _: AddFile | _: RemoveFile => false
          case _ => true
        } === retainedInlineActions)
        // Re-reading the commit reconstructs exactly the same actions.
        assert(amtDeltaLog.getChanges(version).next()._2 === actions)
        assert(iteratorActions === actions)
        // The commit changed data, so skipping file actions that change no data keeps them all,
        // including the AddCDCFile, whose dataChange is always false.
        assert(amtDeltaLog.getChanges(
          version,
          version,
          catalogTableOpt = None,
          failOnDataLoss = false,
          skipNoDataChangeFileActions = true).next()._2 === actions)
      }
    }
  }

  test("getActionsIterator reconstructs a manifest commit deterministically after rewind") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val leaves = leafToAddFileMap(amtDeltaLog).values.toSeq
        assert(leaves.size >= 2, "scenario needs at least two leaves.")
        val version = amtDeltaLog.update().version + 1
        val add = fakeAdd(100)
        val removes = Seq(leaves(0).head.remove, leaves(1).head.remove)
        val changes: Seq[Action] = removes :+ add
        withInline { commitAmt(amtDeltaLog, changes) }
        stripInlineAddAndRemoveActions(amtDeltaLog, version)

        // Zero disables the raw commit's in-memory replay path, so rewind must reopen both the
        // commit JSON and its deterministic AMT action stream.
        val actions = commitAt(amtDeltaLog, version)
          .getActionsIterator(maxInMemoryFileSizeBytes = 0)
        try {
          val firstPass = actions.processAndClose(_.toSeq)
          actions.rewind()
          val secondPass = actions.processAndClose(_.toSeq)

          assert(secondPass === firstPass)
          assert(firstPass.collect { case action: AddFile => action.path } === Seq(add.path))
          assert(firstPass.collect { case action: RemoveFile => action.path }.toSet ===
            removes.map(_.path).toSet)
          assert(firstPass.exists(_.isInstanceOf[Checkpoint]))
        } finally {
          actions.close()
        }
      }
    }
  }

  test("getActions and getActionsIterator list a manifest commit's file actions in one order") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        val (version, changes) = commitAcrossRootAndLeaves(amtDeltaLog)

        // getActions collects the commit in one job; getActionsIterator streams it.
        val commit = commitAt(amtDeltaLog, version)
        val collected = commit.getActions()
        val streamed = commit.getActionsIterator().processAndClose(_.toList)
        assert(streamed === collected)
        assert(collected.count(_.isInstanceOf[FileAction]) === changes.size)
      }
    }
  }

  test("reconstructFileActionsIterator streams the actions of reconstructFileActions in order") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        val (version, _) = commitAcrossRootAndLeaves(amtDeltaLog)
        val provider = providerAt(amtDeltaLog, version)
        val collected =
          provider.reconstructFileActions(
            spark, amtDeltaLog, dataChange = true, commitTimestamp = 0L)
        // The iterator pulls the sorted actions one partition at a time, so spread them out.
        withSQLConf(
            SQLConf.SHUFFLE_PARTITIONS.key -> "7",
            SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
          assert(provider.reconstructFileActionsIterator(
            spark, amtDeltaLog, dataChange = true, commitTimestamp = 0L).toList === collected)
        }
      }
    }
  }

  test("getActionsIterator reads a log commit as written") {
    withTable("amt_log_commit_iterator") {
      val deltaLog = createLogCommitTable("amt_log_commit_iterator", numVersions = 3)
      assert(checkpointAt(deltaLog, 2L).isEmpty, "v2 must be a log commit for this test")
      assert(commitAt(deltaLog, 2L).getActionsIterator().processAndClose(_.toList) ===
        actionsAt(deltaLog, 2L))
    }
  }

  test("getActionsIterator reads the log file as written with single-commit read off") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, Seq(removeOf(amtDeltaLog, 1), fakeAdd(100))) }
        // Without its inline file actions, only the tree records the commit's file actions.
        val retainedInlineActions = stripInlineAddAndRemoveActions(amtDeltaLog, version)
        val commit = commitAt(amtDeltaLog, version)

        withSQLConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "false") {
          val actions = commit.getActionsIterator()
          try {
            assert(actions.toList === retainedInlineActions)
            actions.rewind()
            assert(actions.toList === retainedInlineActions)
          } finally {
            actions.close()
          }
          assert(DeltaFileProviderUtils.parallelReadAndParseDeltaFilesAsSeq(spark, Seq(commit)) ===
            Seq(retainedInlineActions))
        }
        withSQLConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true") {
          val actions = commit.getActionsIterator().processAndClose(_.toList)
          assert(actions.exists(_.isInstanceOf[AddFile]))
          assert(actions.exists(_.isInstanceOf[RemoveFile]))
          assert(DeltaFileProviderUtils.parallelReadAndParseDeltaFilesAsSeq(spark, Seq(commit)) ===
            Seq(commit.getActions()))
        }
      }
    }
  }

  test("an inline manifest commit whose log file has its file actions is read as written") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED.key -> "true") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, Seq(removeOf(amtDeltaLog, 1), fakeAdd(100))) }
        val checkpoint = checkpointAt(amtDeltaLog, version)
          .filter(_.contentRoot.version == version)
          .getOrElse(fail(s"v$version must be an inline manifest commit"))
        val inlineActions = actionsAt(amtDeltaLog, version)
        // Without its root manifest, a read of the commit's tree fails.
        val root = checkpoint.contentRoot.getAbsolutePath(amtDeltaLog.dataPath)
        assert(root.getFileSystem(amtDeltaLog.newDeltaHadoopConf()).delete(root, false))

        val commit = commitAt(amtDeltaLog, version)
        assert(commit.getActionsIterator().processAndClose(_.toList) === inlineActions)
        assert(commit.getActions() === inlineActions)
        val loadedActions = amtDeltaLog
          .loadChangesDf(
            version,
            version,
            catalogTableOpt = None,
            failOnDataLoss = true,
            skipNoDataChangeFileActions = false)
          .drop(DeltaLogFileIndex.COMMIT_VERSION_COLUMN)
          .as[SingleAction](singleActionEncoder)
          .collect()
          .map(_.unwrap)
          .toSeq
        assert(fileActionKeys(amtDeltaLog, loadedActions) ===
          fileActionKeys(amtDeltaLog, inlineActions))
      }
    }
  }

  test("an inline manifest commit whose log file has its file actions is read from its tree " +
      "when reading log file actions is off") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED.key -> "false") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, Seq(removeOf(amtDeltaLog, 1), fakeAdd(100))) }
        val inlineActions = actionsAt(amtDeltaLog, version)
        val commitInfo = inlineActions.collectFirst { case commitInfo: CommitInfo => commitInfo }
          .getOrElse(fail(s"v$version must have a CommitInfo"))
        // The log file's file actions are dropped, and the tree supplies the commit's file actions.
        val treeActions = providerAt(amtDeltaLog, version).reconstructFileActions(
          spark, amtDeltaLog, commitInfo.getDataChangeOrThrow, commitInfo.getCommitTimestamp)
        val expected = inlineActions.filter {
          case _: AddFile | _: RemoveFile => false
          case _ => true
        } ++ treeActions

        val commit = commitAt(amtDeltaLog, version)
        assert(commit.getActionsIterator().processAndClose(_.toList) === expected)
        assert(commit.getActions() === expected)
        val loadedFileActions = amtDeltaLog
          .loadChangesDf(
            version,
            version,
            catalogTableOpt = None,
            failOnDataLoss = true,
            skipNoDataChangeFileActions = false)
          .where(col("add").isNotNull || col("remove").isNotNull)
          .drop(DeltaLogFileIndex.COMMIT_VERSION_COLUMN)
          .as[SingleAction](singleActionEncoder)
          .collect()
          .map(_.unwrap)
          .toSeq
        assert(loadedFileActions.toSet === treeActions.toSet,
          s"expected the tree's actions $treeActions, got $loadedFileActions")
      }
    }
  }

  test("skipNoDataChangeFileActions keeps only the log file's data-changing file actions") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED.key -> "true") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        withInline { commitAmt(amtDeltaLog, Seq(removeOf(amtDeltaLog, 1), fakeAdd(100))) }
        // A writer never mixes dataChange values in one commit, so the log file gains a
        // dataChange = false AddFile, and the commit's tree does not record it.
        val commitPath =
          DeltaCommitFileProvider(amtDeltaLog.unsafeVolatileSnapshot).deltaFile(version)
        val hadoopConf = amtDeltaLog.newDeltaHadoopConf()
        val actions = amtDeltaLog.store.readAsIterator(commitPath, hadoopConf).toSeq :+
          fakeAdd(101, dataChange = false).json
        amtDeltaLog.store.write(commitPath, actions.iterator, overwrite = true, hadoopConf)
        val expected = actionsAt(amtDeltaLog, version).collect {
          case f: FileAction if f.dataChange => f
        }

        val commit = commitAt(amtDeltaLog, version)
        assert(commit.getActions(skipNoDataChangeFileActions = true)
          .collect { case f: FileAction => f } === expected)
        val loadedFileActions = amtDeltaLog
          .loadChangesDf(
            version,
            version,
            catalogTableOpt = None,
            failOnDataLoss = true,
            skipNoDataChangeFileActions = true)
          .where(col("add").isNotNull || col("remove").isNotNull)
          .drop(DeltaLogFileIndex.COMMIT_VERSION_COLUMN)
          .as[SingleAction](singleActionEncoder)
          .collect()
          .map(_.unwrap)
          .toSeq
        assert(loadedFileActions.toSet === expected.toSet,
          s"expected only the data-changing file actions $expected, got $loadedFileActions")
      }
    }
  }

  /**
   * Commits leaf deletes, a leaf DV update (an add and a remove of one path), a root delete and
   * inserts out of path order, so the commit's changes span the root and several leaves. Returns
   * the commit's version and its file actions.
   */
  private def commitAcrossRootAndLeaves(amtDeltaLog: DeltaLog): (Long, Seq[Action]) = {
    setupAmt(
      amtDeltaLog,
      entriesPerLeaf = entriesPerLeaf,
      initialIdRangeInLeaf = 1 to leafPackedFiles)
    val rootFileId = leafPackedFiles + 1
    withInline { commitAmt(amtDeltaLog, Seq(fakeAdd(rootFileId))) }
    val leaves = leafToAddFileMap(amtDeltaLog).values.toSeq
    assert(leaves.size >= 2, "scenario needs at least two leaves.")
    val version = amtDeltaLog.update().version + 1
    val changes =
      Seq[Action](
        leaves(0).head.remove, leaves(1).head.remove, removeOf(amtDeltaLog, rootFileId)) ++
        removeAndReAddWithDV(amtDeltaLog, Right(leaves(0)(1))) ++
        Seq(fakeAdd(101), fakeAdd(100))
    withInline { commitAmt(amtDeltaLog, changes) }
    (version, changes)
  }

  /** The provider of the tree the inline manifest commit at `version` wrote. */
  private def providerAt(deltaLog: DeltaLog, version: Long): AMTCheckpointProvider = {
    val checkpoint = checkpointAt(deltaLog, version)
      .getOrElse(fail(s"expected a manifest commit at v$version"))
    AMTCheckpointProvider.fromCheckpoint(spark, deltaLog, checkpoint, version)
  }

  test("getChanges orders a manifest commit's reconstructed file actions by manifest position") {
    withSQLConf((leafPackingConfs :+
      (DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED.key -> "false")): _*) {
      withAmtTable { amtDeltaLog =>
        val (version, changes) = commitAcrossRootAndLeaves(amtDeltaLog)
        def fileActions(): Seq[FileAction] = amtDeltaLog.getChanges(version).next()._2
          .collect { case action: FileAction => action }

        val ordered = fileActions()
        assert(ordered.size === changes.size)
        // The actions follow the manifest path, then the position, of the entries recording them.
        val provider = providerAt(amtDeltaLog, version)
        val byManifestPosition = provider.manifestReader
          .loadFilteredChangeEntries(spark, amtDeltaLog, provider.changeManifests)
          .select("leafPath", "pos", "add.path", AMTManifestReader.REMOVED_COLUMN)
          .collect()
          .sortBy(row => (row.getString(0), row.getLong(1)))
          .map(row => (row.getString(2), row.getBoolean(3)))
          .toSeq
        assert(ordered.map {
          case add: AddFile => (add.path, false)
          case remove: RemoveFile => (remove.path, true)
          case action => fail(s"unexpected file action $action")
        } === byManifestPosition)
        // Re-reading lists them in the same order, however many partitions the sort uses.
        Seq("1", "7").foreach { numShufflePartitions =>
          withSQLConf(
              SQLConf.SHUFFLE_PARTITIONS.key -> numShufflePartitions,
              SQLConf.ADAPTIVE_EXECUTION_ENABLED.key -> "false") {
            assert(fileActions() === ordered)
          }
        }
      }
    }
  }

  /**
   * The actions of versions `startVersion` to `endVersion` through each overload of `getChanges`,
   * with single-commit read on or off.
   */
  private def changesWithSingleCommitRead(
      deltaLog: DeltaLog,
      startVersion: Long,
      endVersion: Long,
      singleCommitRead: Boolean): Seq[List[(Long, List[Action])]] =
    withSQLConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> singleCommitRead.toString) {
      Seq(
        deltaLog.getChanges(startVersion).takeWhile(_._1 <= endVersion),
        deltaLog.getChanges(
          startVersion,
          endVersion,
          catalogTableOpt = None,
          failOnDataLoss = false,
          skipNoDataChangeFileActions = false))
        .map(_.map { case (version, actions) => (version, actions.toList) }.toList)
    }

  test("getChanges reads log commits the same with single-commit read on or off") {
    withTable("amt_getchanges_single_commit_read") {
      val deltaLog = createLogCommitTable("amt_getchanges_single_commit_read", numVersions = 3)
      val latestVersion = deltaLog.update().version
      val enabled = changesWithSingleCommitRead(
        deltaLog, startVersion = 0, latestVersion, singleCommitRead = true)
      enabled.foreach(changes => assert(changes.map(_._1) === (0L to latestVersion).toList))
      assert(changesWithSingleCommitRead(
        deltaLog, startVersion = 0, latestVersion, singleCommitRead = false) === enabled)
    }
  }

  test("getChanges reads the log file as written with single-commit read off") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        val add = fakeAdd(100)
        val remove = removeOf(amtDeltaLog, 1)
        withInline {
          commitAmt(amtDeltaLog, Seq[Action](remove, add))
        }
        // Without its inline file actions, only the tree records the commit's file actions.
        val retainedInlineActions = stripInlineAddAndRemoveActions(amtDeltaLog, version).toList

        changesWithSingleCommitRead(amtDeltaLog, version, version, singleCommitRead = false)
          .foreach(changes => assert(changes === List((version, retainedInlineActions))))
        changesWithSingleCommitRead(amtDeltaLog, version, version, singleCommitRead = true)
          .foreach { changes =>
            assert(changes.map(_._1) === List(version))
            val actions = changes.head._2
            assert(actions.collect { case action: AddFile => action.path } === Seq(add.path))
            assert(actions.collect { case action: RemoveFile => action.path } === Seq(remove.path))
          }
      }
    }
  }

  /** The (is AddFile, file identity) keys of the AddFile and RemoveFile actions in `actions`. */
  private def fileActionKeys(deltaLog: DeltaLog, actions: Seq[Action]): Set[(Boolean, String)] =
    actions.collect {
      case add: AddFile => add
      case remove: RemoveFile => remove
    }.map { action =>
      (action.isInstanceOf[AddFile],
        action.toUniqueFileActionTuple(deltaLog.dataPath, useObjectIdentity = true).toString)
    }.toSet

  /**
   * Commits two inline manifest commits around a log commit, which both delete a file of the same
   * leaf, so that both trees list that leaf. The second also updates the DV of a file of another
   * leaf. Needs `AMT_ENTRIES_PER_LEAF` set to 10.
   *
   * @return The versions of the two manifest commits, and the location of the leaf both list.
   */
  private def commitManifestCommitsSharingALeaf(amtDeltaLog: DeltaLog): (Long, Long, String) = {
    setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
    val leafLocations = leafToAddFileMap(amtDeltaLog).keys.toSeq.sorted
    assert(leafLocations.size >= 2, "scenario needs at least two leaves.")
    val (firstLeaf, secondLeaf) = (leafLocations(0), leafLocations(1))

    // A manifest commit that deletes a file of the first leaf and inserts a file.
    val firstManifestCommit = amtDeltaLog.update().version + 1
    withInline {
      commitAmt(
        amtDeltaLog,
        Seq(leafToAddFileMap(amtDeltaLog)(firstLeaf).head.remove, fakeAdd(100)))
    }
    // A log commit.
    commitAmt(amtDeltaLog, Seq(fakeAdd(101)))
    // A manifest commit that deletes another file of the first leaf, so that both trees list
    // that leaf, and updates the DV of a file of the second leaf.
    val secondManifestCommit = amtDeltaLog.update().version + 1
    val liveFilesByLeaf = leafToAddFileMap(amtDeltaLog)
    withInline {
      commitAmt(
        amtDeltaLog,
        Seq[Action](liveFilesByLeaf(firstLeaf).head.remove, fakeAdd(102)) ++
          removeAndReAddWithDV(amtDeltaLog, Right(liveFilesByLeaf(secondLeaf).head)))
    }
    Seq(firstManifestCommit, secondManifestCommit).foreach { version =>
      assert(checkpointAt(amtDeltaLog, version).exists(_.contentRoot.version == version),
        s"v$version must be an inline manifest commit")
    }
    (firstManifestCommit, secondManifestCommit, firstLeaf)
  }

  test("loadActionsFromAMTManifestCommits stamps each tree's actions with its commit") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10") {
      withAmtTable { amtDeltaLog =>
        val (firstManifestCommit, secondManifestCommit, _) =
          commitManifestCommitsSharingALeaf(amtDeltaLog)
        val manifestCommitVersions = Seq(firstManifestCommit, secondManifestCommit)
        val manifestCommits = manifestCommitVersions.map { version =>
          val commitInfo = actionsAt(amtDeltaLog, version)
            .collectFirst { case commitInfo: CommitInfo => commitInfo }
            .getOrElse(fail(s"v$version must have a CommitInfo"))
          AMTInlineManifestCommit(
            providerAt(amtDeltaLog, version),
            commitInfo.dataChange.get,
            commitInfo.inCommitTimestamp.get)
        }
        val treeActions = AMTManifestReader
          .loadActionsFromAMTManifestCommits(spark, amtDeltaLog, manifestCommits)
          .getOrElse(fail("expected the file actions of the manifest commits"))
        manifestCommits.foreach { manifestCommit =>
          val version = manifestCommit.provider.manifestCommitVersion
          val actions = treeActions
            .where(col(DeltaLogFileIndex.COMMIT_VERSION_COLUMN) === version)
            .drop(DeltaLogFileIndex.COMMIT_VERSION_COLUMN)
            .as[SingleAction](singleActionEncoder)
            .collect()
            .map(_.unwrap)
            .toSeq
          assert(fileActionKeys(amtDeltaLog, actions) ===
            fileActionKeys(amtDeltaLog, actionsAt(amtDeltaLog, version)), s"v$version")
          actions.foreach {
            case add: AddFile =>
              assert(add.dataChange === manifestCommit.dataChange, s"v$version: $add")
            case remove: RemoveFile =>
              assert(remove.dataChange === manifestCommit.dataChange, s"v$version: $remove")
              assert(remove.deletionTimestamp === Some(manifestCommit.commitTimestamp),
                s"v$version: $remove")
            case action => fail(s"v$version: unexpected $action")
          }
        }
      }
    }
  }

  test("loadChangesDf reconstructs the file actions of several manifest commits") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_LOG_FILE_ACTIONS_ENABLED.key -> "true") {
      withAmtTable { amtDeltaLog =>
        val (firstManifestCommit, secondManifestCommit, _) =
          commitManifestCommitsSharingALeaf(amtDeltaLog)
        val versions = firstManifestCommit to secondManifestCommit
        val inlineKeys = versions.map { version =>
          version -> fileActionKeys(amtDeltaLog, actionsAt(amtDeltaLog, version))
        }.toMap
        // Only the trees can supply the file actions of the manifest commits from now on.
        stripInlineAddAndRemoveActions(amtDeltaLog, firstManifestCommit)
        stripInlineAddAndRemoveActions(amtDeltaLog, secondManifestCommit)

        val logicalActions = amtDeltaLog.loadChangesDf(
          firstManifestCommit,
          secondManifestCommit,
          catalogTableOpt = None,
          failOnDataLoss = true,
          skipNoDataChangeFileActions = false)
        versions.foreach { version =>
          val actions = logicalActions
            .where(col(DeltaLogFileIndex.COMMIT_VERSION_COLUMN) === version)
            .drop(DeltaLogFileIndex.COMMIT_VERSION_COLUMN)
            .as[SingleAction](singleActionEncoder)
            .collect()
            .map(_.unwrap)
            .toSeq
          assert(fileActionKeys(amtDeltaLog, actions) === inlineKeys(version), s"v$version")
          assert(actions.exists(_.isInstanceOf[CommitInfo]), s"v$version must keep its CommitInfo")
        }

      }
    }
  }

  test("loadChangesDf skips the file actions of a manifest commit that changes no data") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "10",
        DeltaSQLConf.DELTA_COMMIT_INFO_DATA_CHANGE_READ_ENABLED.key -> "true") {
      withAmtTable { amtDeltaLog =>
        setupAmt(amtDeltaLog, entriesPerLeaf = 10, initialIdRangeInLeaf = 1 to 30)
        val version = amtDeltaLog.update().version + 1
        // A compaction style commit: its tree records a delete and an insert, and its CommitInfo
        // has dataChange = false.
        withInline {
          commitAmt(amtDeltaLog, Seq[Action](
            removeOf(amtDeltaLog, 1).copy(dataChange = false),
            fakeAdd(200, dataChange = false)))
        }

        val isFileAction = col("add").isNotNull || col("remove").isNotNull
        val allFileActions = amtDeltaLog
          .loadChangesDf(
            version,
            version,
            catalogTableOpt = None,
            failOnDataLoss = true,
            skipNoDataChangeFileActions = false)
          .where(isFileAction)
          .drop(DeltaLogFileIndex.COMMIT_VERSION_COLUMN)
          .as[SingleAction](singleActionEncoder)
          .collect()
          .map(_.unwrap.asInstanceOf[FileAction])
          .toSeq
        assert(allFileActions.count(_.isInstanceOf[AddFile]) === 1, allFileActions)
        assert(allFileActions.count(_.isInstanceOf[RemoveFile]) === 1, allFileActions)
        assert(allFileActions.forall(!_.dataChange), allFileActions)

        val dataChangingFileActions = amtDeltaLog
          .loadChangesDf(
            version,
            version,
            catalogTableOpt = None,
            failOnDataLoss = true,
            skipNoDataChangeFileActions = true)
          .where(isFileAction)
        assert(dataChangingFileActions.isEmpty)
      }
    }
  }
}
