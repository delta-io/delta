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

import java.util.UUID

// scalastyle:off import.ordering.noEmptyLine
import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaConfigs, DeltaLog, DeltaOperations}
import org.apache.spark.sql.delta.AdaptiveMetadataTableFeature
import org.apache.spark.sql.delta.actions.Action
import org.apache.spark.sql.delta.actions.AddFile
import org.apache.spark.sql.delta.deletionvectors.ManifestBitmap
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.FileNames
import org.apache.spark.sql.delta.util.JsonUtils
import org.apache.hadoop.fs.Path

import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.catalyst.InternalRow
import org.apache.spark.sql.types.{IntegerType, StructType}

/**
 * The incremental-write engine: leafless/promoted-root basics, intermediate/window-commit
 * assembly and replay correctness, and version bookkeeping.
 */
class AMTIncrementalWriteCoreSuite extends AMTIncrementalWriteTestBase {

  test("root location URI reuse preserves replay keys") {
    val tableRoot = new Path("s3://bucket/table")
    Seq("part-1.parquet", "a b.parquet", "a%20b.parquet", "a#b.parquet",
      "s3://bucket/table/a%2520b.parquet", "/table/./part-1.parquet",
      "/table/../part-1.parquet").foreach { location =>
      val identity = AMTRootFileIdentity(
        location, None
      )
      val file = new InternalRowBackedAddFile(InternalRow.empty, identity)
      assert(file.toUniqueFileActionTuple(tableRoot, false).fileURI ===
        SparkPath.fromPathString(location).toUri)
    }
  }

  private def writeUncommittedIncremental(
      deltaLog: DeltaLog, actions: Seq[Action]): AMTWriteResult = {
    val snapshot = deltaLog.update()
    val provider = amtProvider(snapshot).getOrElse(fail("expected AMT"))
    val window = snapshot.logSegment.nonCompactedDeltasOpt
      .getOrElse(fail("expected non-compacted deltas"))
      .filter(FileNames.getFileVersion(_) > provider.checkpointAction.contentRoot.version)
    new IncrementalAMTWriter(spark, deltaLog).writeIncremental(
      new BaseAMTCheckpointActionsProvider(spark, deltaLog, provider),
      window,
      attemptVersion = snapshot.version + 1,
      actionsToCommit = actions,
      snapshotId = 1L,
      trigger = "native-root-replay-test")
  }

  test("snapshot-backed AMT base bootstraps an incremental write from an empty snapshot") {
    withTable("amt_snapshot_base_empty") {
      val tableName = "amt_snapshot_base_empty"
      createAMTTable(tableName, checkpointInterval = Int.MaxValue)
      val deltaLog = deltaLogForName(tableName)
      val snapshot = deltaLog.update()
      assert(snapshot.numOfFiles === 0L)
      assert(!snapshot.checkpointProvider.isInstanceOf[AMTCheckpointProviderBase])

      val baseProvider = new BaseSnapshotActionsProvider(snapshot)
      val base = baseProvider.load()
      assert(base.metadata === snapshot.metadata)
      assert(base.protocol === snapshot.protocol)
      assert(base.inlineSetTransactions === snapshot.setTransactions)
      assert(base.inlineDomainMetadatas === snapshot.domainMetadata)
      assert(base.version === snapshot.version)
      assert(base.liveRootDataRows.rows.isEmpty)
      assert(base.allLeafs.isEmpty)
      assert(base.lastManifestCommitWithFullRewrite.isEmpty)

      val add = fakeAdd(1)
      val attemptVersion = snapshot.version + 1
      val result = new IncrementalAMTWriter(spark, deltaLog).writeIncremental(
        oldAMTActionsProvider = baseProvider,
        intermediateLogCommits = Seq.empty,
        attemptVersion = attemptVersion,
        actionsToCommit = Seq(add),
        snapshotId = 1L,
        trigger = "snapshot-bootstrap-test")
      val metric = result.amtWriteMetrics

      assert(result.contentRootVersion === attemptVersion)
      assert(result.checkpoint.version === attemptVersion)
      assert(result.checkpoint.metaData === snapshot.metadata)
      assert(result.checkpoint.protocol === snapshot.protocol)
      assert(result.checkpoint.contentRoot.isIncremental.contains(true))
      assert(result.checkpoint.contentRoot.lastManifestCommitWithFullRewrite.contains(
        attemptVersion))
      assert(result.includeActionsInCommitJson)
      assert(result.leaves.isEmpty)
      assert(metric.incremental)
      val incrementalMetrics = metric.incrementalWriteMetrics.getOrElse(
        fail("The snapshot bootstrap must report incremental-write metrics."))
      assert(incrementalMetrics.numIntermediateCommits === 0)

      val rootPath = result.checkpoint.contentRoot
        .getAbsolutePath(deltaLog.dataPath).toString
      assert(trackingStatusToLocationsMap(rootPath) ===
        Map(Tracking.Status.Added -> Set(add.path)))
    }
  }

  test("snapshot-backed AMT base rejects a nonempty snapshot") {
    withTable("amt_snapshot_base_nonempty") {
      val tableName = "amt_snapshot_base_nonempty"
      createAMTTable(tableName, checkpointInterval = Int.MaxValue)
      val deltaLog = deltaLogForName(tableName)
      deltaLog.startTransaction().commit(Seq(fakeAdd(1)), writeOperation)
      val snapshot = deltaLog.update()
      assert(!snapshot.checkpointProvider.isInstanceOf[AMTCheckpointProviderBase])
      assert(snapshot.numOfFiles === 1L)

      val error = intercept[IllegalArgumentException] {
        new BaseSnapshotActionsProvider(snapshot)
      }
      assert(error.getMessage.contains("currently requires an empty snapshot"))
    }
  }

  test("snapshot-backed AMT base rejects a snapshot with an AMT checkpoint") {
    withTable("amt_snapshot_base_existing_amt") {
      val tableName = "amt_snapshot_base_existing_amt"
      createAMTTable(tableName, checkpointInterval = Int.MaxValue)
      val deltaLog = deltaLogForName(tableName)
      commitCheckpoint(deltaLog, incremental = false)
      val snapshot = deltaLog.update()
      assert(snapshot.numOfFiles === 0L)
      assert(snapshot.checkpointProvider.isInstanceOf[AMTCheckpointProviderBase])

      val error = intercept[IllegalArgumentException] {
        new BaseSnapshotActionsProvider(snapshot)
      }
      assert(error.getMessage.contains("must not already have an AMT checkpoint"))
    }
  }

  test("deleting a file from a promoted root drops it via replay, no leaf, no tombstone") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "8") {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        fullCheckpointPromotedToRoot(baselineDeltaLog, amtDeltaLog)
        // Add two more files; all three live in the promoted root (no leaves, under the cap).
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(2), fakeAdd(3)))
        commitCheckpoint(amtDeltaLog, incremental = true)
        assert(leafPointers(amtDeltaLog.update()).isEmpty,
          "The tree must stay leafless after a small append to a promoted root.")
        // Delete one root-resident file. It has no back reference, so replay drops it (as on
        // the deferred path): no leaf is touched and, deferred, no root tombstone is written.
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(removeOf(amtDeltaLog, 2)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numRootEntriesExistingStatus = 2))
        val (rootLiveAdds, tombstones) = liveAddsAndTombstonesCountInRoot(amtDeltaLog)
        assert(rootLiveAdds == 2, s"Two files must remain live in the root; got $rootLiveAdds.")
        assert(tombstones == 0,
          s"A deferred remove of a root-resident file writes no tombstone; got $tombstones.")
      }
    }
  }

  test("deleting every file from a promoted root yields an empty, still-readable tree") {
    withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "8") {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        fullCheckpointPromotedToRoot(baselineDeltaLog, amtDeltaLog)
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(2), fakeAdd(3)))
        commitCheckpoint(amtDeltaLog, incremental = true)
        // Remove all three root-resident files across two intermediate commits. Every remove is a
        // no-backref replay drop, so the new root ends with no live adds and the tree, having never
        // had a leaf, reconstructs an empty live set.
        commitBoth(
          baselineDeltaLog, amtDeltaLog, Seq(removeOf(amtDeltaLog, 1), removeOf(amtDeltaLog, 2)))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(removeOf(amtDeltaLog, 3)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics())
        assert(leafPointers(amtDeltaLog.update()).isEmpty,
          "The tree must remain leafless.")
        assert(livePathsInLatestAMTCheckpoint(amtDeltaLog).isEmpty,
          "The AMT tree must reconstruct an empty live set.")
      }
    }
  }

  test("deleting an old root-resident file drops it via replay, no MDV") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val numLeafCountBefore =
          amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT")).leaves.size
        assert(numLeafCountBefore >= 2,
          s"Need a tree-shaped bootstrap; got $numLeafCountBefore leaves.")
        // Append id=31 -> becomes root-resident (no leaf, no backref).
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numRootEntriesExistingStatus = 1,
            numLeavesExistingStatus = numLeafCountBefore))
        // Delete id=31 (root-resident): remove has NO backref -> dropped by replay, no MDV bit.
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(removeOf(amtDeltaLog, leafPackedFiles + 1)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numLeafMdvBitsAdded = 0,
            numLeavesExistingStatus = numLeafCountBefore))
      }
    }
  }

  test("an add then delete of the same file within the intermediate commits is net-zero") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val numLeafCountBefore =
          amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT")).leaves.size
        assert(numLeafCountBefore >= 2,
          s"Need a tree-shaped bootstrap; got $numLeafCountBefore leaves.")
        // The intermediate commits add a file and remove it again: net-zero, so nothing reaches
        // the new tree.
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(removeOf(amtDeltaLog, leafPackedFiles + 1)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numLeafMdvBitsAdded = 0,
            numLeavesExistingStatus = numLeafCountBefore))
      }
    }
  }

  test("a leaf file removed then re-added at the same path is masked once") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val leafToAddFileMapping = leafToAddFileMap(amtDeltaLog)
        assert(leafToAddFileMapping.size >= 2,
          s"Need a tree-shaped bootstrap; got ${leafToAddFileMapping.size} leaves.")
        // Window: remove a leaf-resident file (it carries a backref) then re-add the SAME path. The
        // old leaf entry is MDV-masked and the re-added copy becomes a root-resident EXISTING entry
        // (a re-commit of an already-live key, not a new add); reconstructed once. The re-add keeps
        // the back reference the file was stamped with: its path is still the one the leaf holds,
        // and a commit reusing a leaf-resident path must carry that leaf's reference.
        val victim = leafToAddFileMapping.toSeq.sortBy(_._1).head._2.head
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim.remove))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUpdated = 1,
            numOldLeavesUntouched = leafToAddFileMapping.size - 1,
            numRootEntriesExistingStatus = 1,
            numLeafMdvBitsAdded = 1,
            numLeavesModifiedStatus = 1,
            numLeavesExistingStatus = leafToAddFileMapping.size - 1))
      }
    }
  }

  test("a leaf file re-added and removed again is masked once, not double-counted") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val leafToAddFileMapping = leafToAddFileMap(amtDeltaLog)
        assert(leafToAddFileMapping.size >= 2,
          s"Need a tree-shaped bootstrap; got ${leafToAddFileMapping.size} leaves.")
        // Remove a leaf-resident file, re-add the same path, then remove it again. Both removes
        // carry the same back reference, so both target the same (leaf, position). Note the re-add
        // can only follow a remove: re-adding a path that is still live would be an in-place file
        // metadata update, which a WRITE is not allowed to perform.
        val victim = leafToAddFileMapping.toSeq.sortBy(_._1).head._2.head
        val victimLeaf = leafToAddFileMapping.toSeq.sortBy(_._1).head._1
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim.remove))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim.remove))
        // The two removes share one (leaf, position), which the writer holds as a set, so the write
        // reports a single MDV bit, matching what the leaf's bitmap actually gains. That
        // agreement is what lets this go through the shared validator, whose second check
        // derives the bits from the on-disk MDV bitmap.
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUpdated = 1,
            numOldLeavesUntouched = leafToAddFileMapping.size - 1,
            numLeafMdvBitsAdded = 1,
            numLeavesModifiedStatus = 1,
            numLeavesExistingStatus = leafToAddFileMapping.size - 1))
        val maskedLeaf = leafPointers(amtDeltaLog.update()).getOrElse(victimLeaf,
          fail(s"Leaf $victimLeaf must still be carried forward."))
        assert(mdvCardinality(maskedLeaf) == 1L,
          s"The twice-removed position must be masked once; " +
            s"got ${mdvCardinality(maskedLeaf)} bits.")
      }
    }
  }

  test("a re-add at a different path leaves both files live, no double-count") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val leafToAddFileMapping = leafToAddFileMap(amtDeltaLog)
        assert(leafToAddFileMapping.size >= 2,
          s"Need a tree-shaped bootstrap; got ${leafToAddFileMapping.size} leaves.")
        // Delete a leaf-resident file, then add a NEW file at a different path. The leaf gets one
        // MDV bit, the new file is a root-resident live add; both reconstruct exactly once.
        val victim = leafToAddFileMapping.toSeq.sortBy(_._1).head._2.head
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim.remove))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUpdated = 1,
            numOldLeavesUntouched = leafToAddFileMapping.size - 1,
            numRootEntriesExistingStatus = 1,
            numLeafMdvBitsAdded = 1,
            numLeavesModifiedStatus = 1,
            numLeavesExistingStatus = leafToAddFileMapping.size - 1))
      }
    }
  }

  test("an incremental AMT with no intermediate commits reconstructs unchanged") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val numLeafCountBefore =
          amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT")).leaves.size
        assert(numLeafCountBefore >= 2,
          s"Need a tree-shaped bootstrap; got $numLeafCountBefore leaves.")
        // Immediately checkpoint again with no intervening write: no shape change.
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numLeavesExistingStatus = numLeafCountBefore))
      }
    }
  }

  test("a deferred incremental AMT folds in every intermediate commit and counts them") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val numLeafCountBefore =
          amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT")).leaves.size
        assert(numLeafCountBefore >= 2,
          s"Need a tree-shaped bootstrap; got $numLeafCountBefore leaves.")
        // Three separate writes between the full AMT and the deferred incremental. Each
        // adds a distinct root-resident file; the deferred incremental must fold all three in.
        val businessCommits = 3
        (leafPackedFiles + 1 to leafPackedFiles + businessCommits)
          .foreach(fileID => commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(fileID))))
        // The intermediate commits span [oldAMTVersion+1, attemptVersion): the three writes plus
        // the OPTIMIZE CHECKPOINT commit that landed the bootstrap tree. Every appended file stays
        // root-resident.
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numRootEntriesExistingStatus = businessCommits,
            numLeavesExistingStatus = numLeafCountBefore),
          expectedNumIntermediateCommits = Some(businessCommits + 1))
      }
    }
  }

  test("replay re-derives the root across a chain of incremental AMTs") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val leafToAddFileMapping = leafToAddFileMap(amtDeltaLog)
        assert(leafToAddFileMapping.size >= 2,
          s"Need a tree-shaped bootstrap; got ${leafToAddFileMapping.size} leaves.")
        val numLeafCountBefore = leafToAddFileMapping.size

        // incr 1: append one file, which stays root-resident (carried pointers + 1 add <= cap).
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numRootEntriesExistingStatus = 1,
            numLeavesExistingStatus = numLeafCountBefore))

        // incr 2: delete a leaf-resident file -> its leaf gets one MDV bit. The file appended by
        // incr 1 must survive as a root-resident EXISTING entry, which is replay re-deriving the
        // root's live set from the PREVIOUS incremental's root (part 1a).
        val victim = leafToAddFileMapping.toSeq.sortBy(_._1).head._2.head
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(victim.remove))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUpdated = 1,
            numOldLeavesUntouched = numLeafCountBefore - 1,
            numRootEntriesExistingStatus = 1,
            numLeafMdvBitsAdded = 1,
            numLeavesModifiedStatus = 1,
            numLeavesExistingStatus = numLeafCountBefore - 1))

        // incr 3: append enough files to push the root past the cap, forcing a spill.
        commitBoth(
          baselineDeltaLog, amtDeltaLog,
          (leafPackedFiles + 2 to leafPackedFiles + 15).map(fakeAdd))
        // Spills; the exact shape depends on spill order, so only the live set is asserted.
        commitCheckpoint(amtDeltaLog, incremental = true)
        assertLiveAddFilesEquals(baselineDeltaLog, amtDeltaLog)
      }
    }
  }

  test("a long mixed chain of writes folds into ONE incremental AMT") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val leafToAddFileMapping = leafToAddFileMap(amtDeltaLog)
        assert(leafToAddFileMapping.size >= 2,
          s"Need a tree-shaped bootstrap; got ${leafToAddFileMapping.size} leaves.")

        // The opposite packing: NOTHING is checkpointed until the very end, so instead of
        // one write per incremental, all these interleaved appends and deletes land in a single
        // incremental's intermediate commits, to be folded in at once.
        val leafVictims = leafToAddFileMapping.toSeq.sortBy(_._1).flatMap(_._2.take(1))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(leafVictims.head.remove))
        commitBoth(
          baselineDeltaLog, amtDeltaLog,
          Seq(fakeAdd(leafPackedFiles + 2), fakeAdd(leafPackedFiles + 3)))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(leafVictims(1).remove))
        // A root-resident file added and removed inside the same stream is net-zero.
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 4)))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(removeOf(amtDeltaLog, leafPackedFiles + 4)))
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 5)))

        // One incremental for all seven writes: the 4 surviving net-new files stay root-resident
        // (2 leaf pointers + 4 adds is under the cap of 10), and the two leaf victims each
        // contribute one MDV bit to their own leaf.
        // The intermediate commits are the 7 writes plus the bootstrap's own OPTIMIZE CHECKPOINT.
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUpdated = 2,
            numOldLeavesUntouched = leafToAddFileMapping.size - 2,
            numRootEntriesExistingStatus = 4,
            numLeafMdvBitsAdded = 2,
            numLeavesModifiedStatus = 2,
            numLeavesExistingStatus = leafToAddFileMapping.size - 2),
          expectedNumIntermediateCommits = Some(8))
      }
    }
  }

  test("re-adding an already-live file leaves it live exactly once, no double-count") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val leafToAddFileMapping = leafToAddFileMap(amtDeltaLog)
        assert(leafToAddFileMapping.size >= 2,
          s"Need a tree-shaped bootstrap; got ${leafToAddFileMapping.size} leaves.")
        val livePathsBefore = livePathsInLatestAMTCheckpoint(amtDeltaLog)

        // Re-commit a currently-live leaf file's AddFile with NO remove.
        // The re-added AddFile carries the leaf back reference it was reconstructed with.
        val liveLeafFile = leafToAddFileMapping.toSeq.sortBy(_._1).head._2.head
        assert(liveLeafFile.backReference.isDefined, "The re-added file must be leaf-resident.")
        commitBoth(
          baselineDeltaLog, amtDeltaLog, Seq(liveLeafFile),
          operation = DeltaOperations.ComputeStats(predicate = Nil))
        // The re-added AddFile carries the leaf back reference it was reconstructed with, so the
        // writer recognizes it as a re-commit of an already-live file and keeps it EXISTING in the
        // root (numRootEntriesExistingStatus = 1), not ADDED. The back reference marks the original
        // leaf slot as superseded, so that leaf's MDV masks it (numOldLeavesUpdated = 1,
        // numLeafMdvBitsAdded = 1). The root EXISTING copy and the masked leaf slot net to no
        // change in the live set, and -- crucially -- the file is surfaced exactly once rather
        // than once from the leaf and once from the root.
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUpdated = 1,
            numOldLeavesUntouched = leafToAddFileMapping.size - 1,
            numRootEntriesExistingStatus = 1,
            numLeafMdvBitsAdded = 1,
            numLeavesModifiedStatus = 1,
            numLeavesExistingStatus = leafToAddFileMapping.size - 1))
        assert(livePathsInLatestAMTCheckpoint(amtDeltaLog) == livePathsBefore,
          "Re-adding an already-live file must not change the reconstructed live set.")
      }
    }
  }

  test("a deferred incremental AMT describes attemptVersion - 1") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val numLeafCountBefore =
          amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT")).leaves.size
        assert(numLeafCountBefore >= 2,
          s"Need a tree-shaped bootstrap; got $numLeafCountBefore leaves.")
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        val lastCommitted = amtDeltaLog.update().version
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numRootEntriesExistingStatus = 1,
            numLeavesExistingStatus = numLeafCountBefore))
        val provider = amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT"))
        // A deferred OPTIMIZE CHECKPOINT (no user actions) describes the last committed version,
        // i.e. attemptVersion - 1.
        assert(provider.checkpointAction.version == lastCommitted,
          s"Deferred checkpoint must describe the last committed version $lastCommitted; " +
            s"got ${provider.checkpointAction.version}.")
      }
    }
  }

  test("lastManifestCommitWithFullRewrite is pinned across a chain of incremental AMTs") {
    withSQLConf(leafPackingConfs: _*) {
      withTables() { (baselineDeltaLog, amtDeltaLog) =>
        commitBoth(baselineDeltaLog, amtDeltaLog, (1 to leafPackedFiles).map(fakeAdd))
        commitCheckpoint(amtDeltaLog, incremental = false)
        val numLeafCountBefore =
          amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT")).leaves.size
        assert(numLeafCountBefore >= 2,
          s"Need a tree-shaped bootstrap; got $numLeafCountBefore leaves.")
        val fullMarker = amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT"))
          .checkpointAction.contentRoot.lastManifestCommitWithFullRewrite
        assert(fullMarker.isDefined, "The full rewrite must set the last-full-rewrite marker.")
        // CREATE TABLE is v0 and the 30-file write is v1, so the full rewrite committed at v2 and
        // describes v1.
        assert(fullMarker.contains(1L), s"The full rewrite must be pinned to v1; got $fullMarker.")
        assertCheckpointDescribesVersion(amtDeltaLog, expectedVersion = 1L)

        // Two successive incrementals must both carry the SAME marker (pinned to the full rewrite),
        // while each describes the write it followed: the write lands at v3 and its deferred
        // checkpoint at v4 describes v3, then v5 / v6 describes v5.
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 1)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numRootEntriesExistingStatus = 1,
            numLeavesExistingStatus = numLeafCountBefore))
        assertCheckpointDescribesVersion(amtDeltaLog, expectedVersion = 3L)
        commitBoth(baselineDeltaLog, amtDeltaLog, Seq(fakeAdd(leafPackedFiles + 2)))
        createIncrementalAMTAndValidate(
          baselineDeltaLog,
          amtDeltaLog,
          createIncrementalAMTWriteMetrics(
            numOldLeavesUntouched = numLeafCountBefore,
            numRootEntriesExistingStatus = 2,
            numLeavesExistingStatus = numLeafCountBefore))
        assertCheckpointDescribesVersion(amtDeltaLog, expectedVersion = 5L)
        val marker = amtProvider(amtDeltaLog.update()).getOrElse(fail("expected AMT"))
          .checkpointAction.contentRoot.lastManifestCommitWithFullRewrite
        assert(marker == fullMarker,
          s"Incrementals must carry the full-rewrite marker forward unchanged: " +
            s"full=$fullMarker incr=$marker.")
      }
    }
  }

  Seq(false, true).foreach { cacheRoot =>
    testAcrossAMTCheckpointScenarios(
      s"native whole-root replay preserves refreshed stats and CDF, rootCache=$cacheRoot",
      tableName = s"amt_native_root_$cacheRoot",
      deferredScenarios = Seq(AMTCheckpointScenario.DeferredIncremental),
      sqlConfs = Seq(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "16",
        DeltaSQLConf.AMT_ROOT_CACHE_MAX_NUM_ENTRIES.key ->
          (if (cacheRoot) "50000" else "0")))(
      setup = tableName => {
        val deltaLog = deltaLogForName(tableName)
        setupAmt(deltaLog, entriesPerLeaf = 16, initialIdRangeInLeaf = 1 to 32,
          initialIdRangeInRoot = 33 to 37, rowCountPerDataEntry = 10L)
        val snapshot = deltaLog.update()
        val physicalId = DeltaColumnMapping.getPhysicalName(snapshot.metadata.schema("id"))
        val add = liveAddFilesInLatestSnapshot(deltaLog).find(_.path == fakeAdd(33).path).get
        val refreshed = add.copy(
          dataChange = false,
          stats = s"""{"numRecords":10,"minValues":{"$physicalId":7},""" +
            s""""maxValues":{"$physicalId":9},"nullCount":{"$physicalId":0}}""")
        commitAmt(deltaLog, Seq(refreshed), DeltaOperations.ComputeStats(predicate = Nil))
      },
      inlineCheckpointTriggerActionsOrSQL = Some(tableName => {
        val deltaLog = deltaLogForName(tableName)
        val oldB = liveAddFilesInLatestSnapshot(deltaLog).find(_.path == fakeAdd(34).path).get
        val newB = oldB.copy(
          deletionVector = syntheticDv("native-root-new-dv"),
          backReference = None,
          dataChange = true,
          stats = """{"numRecords":10,"tightBounds":false}""")
        Left((Seq(removeOf(deltaLog, 33), oldB.remove, newB,
          removeOf(deltaLog, 1), fakeAdd(38)), writeOperation))
      })) { context =>
      val deltaLog = deltaLogForName(context.tableName)
      val rootRows = context.provider.readLiveRootDataRows(spark, deltaLog)
      val liveEntries = AMTCheckpointProvider.decodeRootDataRows(
        spark, rootRows, context.checkpoint.metaData, context.checkpoint.protocol)
      assert(liveEntries.map(_.location).toSet === (34 to 38).map(fakeAdd(_).path).toSet)
      assert(liveEntries.find(_.location == fakeAdd(34).path).get.deletion_vector.isDefined)
      val rootPath = context.checkpoint.contentRoot.getAbsolutePath(deltaLog.dataPath).toString
      val statuses = trackingStatusToLocationsMap(rootPath)
      if (context.scenario.isInline) {
        assert(statuses(Tracking.Status.Existing) === (35 to 37).map(fakeAdd(_).path).toSet)
        assert(statuses(Tracking.Status.Deleted) === Set(fakeAdd(33).path))
        assert(statuses(Tracking.Status.Replaced) === Set(fakeAdd(34).path))
        val physicalId =
          DeltaColumnMapping.getPhysicalName(context.checkpoint.metaData.schema("id"))
        withManifestDataEntries(Seq(rootPath)) { entries =>
          val removedRows = entries.where(s"location = '${fakeAdd(33).path}'")
          val removed = AMTCheckpointProvider.decodeRootDataRows(
            spark,
            AMTRows(removedRows.queryExecution.executedPlan.executeCollect().toSeq,
              removedRows.schema),
            context.checkpoint.metaData, context.checkpoint.protocol).head
          assert(removed.content_stats.get.contains(s""""$physicalId":7"""))
          assert(removed.record_count === 10L)
        }
      } else {
        assert(statuses === Map(Tracking.Status.Existing -> (34 to 38).map(fakeAdd(_).path).toSet))
      }
      assert(context.provider.leaves.map(_.manifest_info.dvCardinality).sum === 1L)
      assert(livePathsInLatestAMTCheckpoint(deltaLog) ===
        ((2 to 32) ++ (34 to 38)).map(fakeAdd(_).path).toSet)
    }
  }


  test("native root replay preserves content metadata and normalizes tracking") {
    import testImplicits._
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "16",
        DeltaSQLConf.AMT_ROOT_CACHE_MAX_NUM_ENTRIES.key -> "50000") {
      val tableName = s"amt_native_root_tracking_${UUID.randomUUID().toString.replace('-', '_')}"
      withTable(tableName) {
        createAMTTable(tableName, checkpointInterval = Int.MaxValue,
          tableSchema = "id INT, p INT", partitionColumns = Seq("p"))
        val deltaLog = deltaLogForName(tableName)
        val snapshot = deltaLog.update()
        val physicalPartition = DeltaColumnMapping.getPhysicalName(snapshot.metadata.schema("p"))
        val stalePositions = AMTUtils.serializeMdv(ManifestBitmap.fromPositions(Seq(0)))
        val entries = (1 to 9).map { id =>
          val add = fakeAdd(id, dataChange = true, numRecords = 10L).copy(
            partitionValues = Map(physicalPartition -> id.toString),
            deletionVector = syntheticDv(s"native-root-tracking-dv-$id"),
            tags = Map("tag" -> s"value-$id")
          )
          DataEntry.fromAddFile(
            add, AMTWriteHelper.existingTrackingForDataEntry(), deltaLog.dataPath)
            .copy(tracking = AMTWriteHelper.addedTrackingForDataEntry().copy(
              snapshot_id = Some(1L),
              sequence_number = Some(10L),
              file_sequence_number = Some(11L),
              first_row_id = Some(100L + id),
              deleted_positions = Some(stalePositions),
              replaced_positions = Some(stalePositions)))
        }
        val expectedTracking = entries.map { entry =>
          entry.location -> entry.tracking.copy(
            status = Tracking.Status.Existing,
            deleted_positions = None,
            replaced_positions = None)
        }.toMap
        val expectedByLocation = entries.map(entry => entry.location -> entry).toMap
        val persisted = AMTContentStats.forWrite(
          AMTPartitionValues.forWrite(spark.createDataset(entries.map(_.wrap)).toDF(),
            snapshot.metadata.partitionSchema),
          snapshot.metadata, snapshot.protocol)
        val rootRows = AMTRows(
          persisted.queryExecution.executedPlan.executeCollect().toSeq,
          AMTSingleAction.persistedSchema(snapshot.metadata, snapshot.protocol))
        val base = new BaseSnapshotActionsProvider(snapshot).load()
        // Seed the root directly because AddFile cannot represent different SN and FSN values.
        val baseProvider = new BaseAMTActionsProvider {
          override def loadWithoutLiveRootDataRows(): BaseAMTActionsResult =
            base.copy(version = 11L)
          override def readLiveRootDataRows(): AMTRows = rootRows
        }
        val rootWriteCases = Seq(
          "copy" -> entries.size, "spill" -> 1, "schema change" -> 0, "schema change spill" -> 0)
        rootWriteCases.foreach { case (reason, expectedCopiedRows) =>
          val schemaChange = reason.startsWith("schema change")
          val spill = reason.endsWith("spill")
          val metadata = if (schemaChange) {
            snapshot.metadata.copy(configuration = snapshot.metadata.configuration +
              (DeltaConfigs.DATA_SKIPPING_NUM_INDEXED_COLS.key -> "0"))
          } else {
            snapshot.metadata
          }
          val newRootSchema = AMTSingleAction.persistedSchema(metadata, snapshot.protocol)
          assert((newRootSchema != rootRows.schema) === schemaChange)
          val result = withSQLConf(
              DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> (if (spill) "8" else "16")) {
            new IncrementalAMTWriter(spark, deltaLog).writeIncremental(
              oldAMTActionsProvider = baseProvider,
              intermediateLogCommits = Seq.empty,
              attemptVersion = 12L,
              actionsToCommit = if (schemaChange) Seq(metadata) else Seq.empty,
              snapshotId = 2L,
              trigger = "native-root-tracking-test")
          }
          val metrics = result.amtWriteMetrics.incrementalWriteMetrics.get
          assert(metrics.numRootEntriesCopiedUndecoded === expectedCopiedRows)
          assert(metrics.numRootEntriesSpilledUndecoded === (if (spill && !schemaChange) 8 else 0))
          assert(metrics.numNewLeaves === (if (spill) 1 else 0))
          assert(result.leaves.size === (if (spill) 1 else 0))
          val provider = AMTCheckpointProvider.fromWriteResult(
            deltaLog, result, result.contentRootVersion)
          val rootEntries = AMTCheckpointProvider.decodeRootDataRows(
            spark, provider.readLiveRootDataRows(spark, deltaLog), metadata, snapshot.protocol)
          val leafEntries = result.leaves.flatMap { leaf =>
            assert(leaf.record_count === 8L)
            assert(leaf.manifest_info.min_sequence_number === 10L)
            withManifestDataEntries(Seq(leaf.getAbsolutePath(deltaLog.dataPath).toString)) { rows =>
              AMTCheckpointProvider.decodeRootDataRows(
                spark,
                AMTRows(rows.queryExecution.executedPlan.executeCollect().toSeq, rows.schema),
                metadata, snapshot.protocol)
            }
          }
          val writtenEntries = rootEntries ++ leafEntries
          assert(writtenEntries.size === entries.size)
          assert(writtenEntries.map(entry => entry.location -> entry.tracking).toMap ===
            expectedTracking)
          assert(writtenEntries.map(entry => entry.location -> entry.record_count).toMap ===
            entries.map(entry => entry.location -> entry.record_count).toMap)
          assert(writtenEntries.map(entry => entry.location -> entry.file_size_in_bytes).toMap ===
            entries.map(entry => entry.location -> entry.file_size_in_bytes).toMap)
          writtenEntries.foreach { entry =>
            val expected = expectedByLocation(entry.location)
            assert(entry.partition === expected.partition)
            assert(entry.deletion_vector === expected.deletion_vector)
            assert(entry.tags === expected.tags)
          }
        }
      }
    }
  }

  test("cached root selection keeps only live DATA rows") {
    val trackingSchema = new StructType().add("status", IntegerType)
    val schema = new StructType()
      .add("tracking", trackingSchema).add("content_type", IntegerType)
    val data = AMTSingleAction.ContentType.Type.Data
    val live = Seq(Tracking.Status.Added, Tracking.Status.Existing, Tracking.Status.Modified)
      .map(status => InternalRow(InternalRow(status), data))
    val other = Seq(
      InternalRow(InternalRow(Tracking.Status.Deleted), data),
      InternalRow(InternalRow(Tracking.Status.Replaced), data),
      InternalRow(InternalRow(Tracking.Status.Existing),
        AMTSingleAction.ContentType.Type.DataManifest),
      InternalRow(null, data),
      InternalRow(InternalRow(null), data),
      InternalRow(InternalRow(Tracking.Status.Existing), null))
    val rootInfo = new AMTRootInfo(Seq.empty, Some(AMTRows(live ++ other, schema)))
    assert(rootInfo.liveDataRows === Some(AMTRows(live, schema)))
    assert(new AMTRootInfo(Seq.empty, None).liveDataRows.isEmpty)
  }

  test("native root rows remain cached across consecutive incremental writes") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "8",
        DeltaSQLConf.AMT_ROOT_CACHE_MAX_NUM_ENTRIES.key -> "50000") {
      withAmtTable { deltaLog =>
        setupAmt(deltaLog, entriesPerLeaf = 8, initialIdRangeInLeaf = 1 to 24,
          initialIdRangeInRoot = 25 to 27)
        val result = writeUncommittedIncremental(deltaLog, Seq(fakeAdd(28)))
        assert(result.rootInfo.hasCachedRootRows)
        assert(result.checkpoint.contentRoot.numRootEntries.contains(
          result.rootInfo.leaves.size.toLong + 4))
        assert(result.amtWriteMetrics.incrementalWriteMetrics.get
          .numRootEntriesCopiedUndecoded === 3)
        val provider = AMTCheckpointProvider.fromWriteResult(
          deltaLog, result, result.contentRootVersion)
        val rootPath = result.checkpoint.contentRoot.getAbsolutePath(deltaLog.dataPath)
        val savedRoot = new Path(rootPath.toString + ".saved")
        val fs = rootPath.getFileSystem(deltaLog.newDeltaHadoopConf())
        assert(fs.rename(rootPath, savedRoot))
        try {
          val warm = new IncrementalAMTWriter(spark, deltaLog).writeIncremental(
            new BaseAMTCheckpointActionsProvider(spark, deltaLog, provider),
            intermediateLogCommits = Seq.empty,
            attemptVersion = result.contentRootVersion + 1,
            actionsToCommit = Seq(fakeAdd(29)),
            snapshotId = 2L,
            trigger = "native-root-warm-cache-test")
          assert(warm.rootInfo.hasCachedRootRows)
          assert(warm.amtWriteMetrics.incrementalWriteMetrics.get
            .numRootEntriesCopiedUndecoded === 4)
          val warmRoot = warm.checkpoint.contentRoot.getAbsolutePath(deltaLog.dataPath).toString
          assert(trackingStatusToLocationsMap(warmRoot) === Map(
            Tracking.Status.Existing -> (25 to 28).map(fakeAdd(_).path).toSet,
            Tracking.Status.Added -> Set(fakeAdd(29).path)))
        } finally {
          assert(fs.rename(savedRoot, rootPath))
        }
      }
    }
  }

  test("native root rows left after a mixed spill remain encoded and cached") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "16",
        DeltaSQLConf.AMT_ROOT_CACHE_MAX_NUM_ENTRIES.key -> "50000") {
      withAmtTable { deltaLog =>
        setupAmt(deltaLog, entriesPerLeaf = 16, initialIdRangeInLeaf = 1 to 32,
          initialIdRangeInRoot = 33 to 42, rowCountPerDataEntry = 10L)
        commitAmt(deltaLog, Seq(fakeAdd(43)))
        withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "8") {
          val result = writeUncommittedIncremental(deltaLog, Seq.empty)
          val metrics = result.amtWriteMetrics.incrementalWriteMetrics.get
          assert(metrics.numNewLeaves === 1)
          assert(result.leaves.size === 3)
          assert(result.checkpoint.contentRoot.numRootEntries.contains(6L))
          assert(result.rootInfo.hasCachedRootRows)

          val provider = AMTCheckpointProvider.fromWriteResult(
            deltaLog, result, result.contentRootVersion)
          val rootEntries = AMTCheckpointProvider.decodeRootDataRows(
            spark, provider.readLiveRootDataRows(spark, deltaLog),
            result.checkpoint.metaData, result.checkpoint.protocol)
          val rootPaths = rootEntries.map(_.location).toSet
          assert(rootEntries.size === 3)
          assert(rootEntries.forall(_.tracking.status == Tracking.Status.Existing))
          val oldRootPaths = (33 to 42).map(fakeAdd(_).path).toSet
          val copiedRootRows = rootPaths.intersect(oldRootPaths).size
          assert(copiedRootRows >= 2)
          assert(metrics.numRootEntriesCopiedUndecoded === copiedRootRows)
          assert(metrics.numRootEntriesSpilledUndecoded === 10 - copiedRootRows)
          val spilledLeaf = result.leaves.find(_.tracking.status == Tracking.Status.Added).get
          assert(spilledLeaf.record_count === 8L)
          assert(spilledLeaf.manifest_info.existing_files_count === 8)
          assert(spilledLeaf.manifest_info.existing_rows_count ===
            (if (rootPaths.contains(fakeAdd(43).path)) 80L else 71L))

          import testImplicits._
          val actual = provider.loadActionsForStateReconstruction(spark, deltaLog).get
            .where("add is not null").select("add.path").as[String].collect().toSet
          assert(actual === (1 to 43).map(fakeAdd(_).path).toSet)

          val warm = new IncrementalAMTWriter(spark, deltaLog).writeIncremental(
            new BaseAMTCheckpointActionsProvider(spark, deltaLog, provider),
            intermediateLogCommits = Seq.empty,
            attemptVersion = result.contentRootVersion + 1,
            actionsToCommit = Seq(fakeAdd(44)),
            snapshotId = 2L,
            trigger = "native-root-partial-spill-cache-test")
          assert(warm.rootInfo.hasCachedRootRows)
          assert(warm.amtWriteMetrics.incrementalWriteMetrics.get
            .numRootEntriesCopiedUndecoded === 3)
          val warmRoot = warm.checkpoint.contentRoot.getAbsolutePath(deltaLog.dataPath).toString
          assert(trackingStatusToLocationsMap(warmRoot) === Map(
            Tracking.Status.Existing -> rootPaths,
            Tracking.Status.Added -> Set(fakeAdd(44).path)))
        }
      }
    }
  }

  test("uncached dev AMT root rows keep tightStats across multiple mixed leaf spills") {
    withSQLConf(
        DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "24",
        DeltaSQLConf.AMT_ROOT_CACHE_MAX_NUM_ENTRIES.key -> "0",
        DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true") {
      val tableName = s"amt_dev_spill_${UUID.randomUUID().toString.replace('-', '_')}"
      withTable(tableName) {
        createAMTTable(tableName, checkpointInterval = Int.MaxValue,
          amtFeature = AdaptiveMetadataTableFeature)
        val deltaLog = deltaLogForName(tableName)
        setupAmt(deltaLog, entriesPerLeaf = 24, initialIdRangeInLeaf = 1 to 48)
        val snapshot = deltaLog.update()
        assert(snapshot.protocol.isFeatureSupported(AdaptiveMetadataTableFeature))
        val physicalId = DeltaColumnMapping.getPhysicalName(snapshot.metadata.schema("id"))
        def addWithStats(id: Int): AddFile = fakeAdd(id).copy(
          stats = s"""{"numRecords":1,"minValues":{"$physicalId":$id},""" +
            s""""maxValues":{"$physicalId":$id},"nullCount":{"$physicalId":0},""" +
            s""""tightStats":${id % 2 == 0}}""")
        commitAmt(deltaLog, (49 to 62).map(addWithStats))
        commitCheckpoint(deltaLog, incremental = true)
        commitAmt(deltaLog, (63 to 73).map(addWithStats))
        val idByPath = (49 to 73).map(id => fakeAdd(id).path -> id).toMap
        val expectedEntries = liveAddFilesInLatestSnapshot(deltaLog)
          .filter(add => idByPath.contains(add.path)).map { add =>
            DataEntry.fromAddFile(add, AMTWriteHelper.existingTrackingForDataEntry(),
              deltaLog.dataPath).copy(
              content_stats = None, tight_stats = Some(idByPath(add.path) % 2 == 0))
          }
        withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "8") {
          val result = writeUncommittedIncremental(deltaLog, Seq.empty)
          val metrics = result.amtWriteMetrics.incrementalWriteMetrics.get
          assert(!result.rootInfo.hasCachedRootRows)
          assert(metrics.numNewLeaves === 3)
          assert(result.leaves.filter(_.tracking.status == Tracking.Status.Added)
            .map(_.record_count) === Seq(8L, 8L, 8L))
          assert(result.checkpoint.contentRoot.numRootEntries.contains(6L))

          val provider = AMTCheckpointProvider.fromWriteResult(
            deltaLog, result, result.contentRootVersion)
          val rootEntries = AMTCheckpointProvider.decodeRootDataRows(
            spark, provider.readLiveRootDataRows(spark, deltaLog),
            result.checkpoint.metaData, result.checkpoint.protocol)
          val oldRootPaths = (49 to 62).map(fakeAdd(_).path).toSet
          val copiedRootRows = rootEntries.count(entry => oldRootPaths.contains(entry.location))
          assert(metrics.numRootEntriesCopiedUndecoded === copiedRootRows)
          assert(metrics.numRootEntriesSpilledUndecoded === 14 - copiedRootRows)
          assert(metrics.numRootEntriesSpilledUndecoded > 0)
          val leafEntries = result.leaves.filter(_.tracking.status == Tracking.Status.Added)
            .flatMap { leaf =>
              val path = leaf.getAbsolutePath(deltaLog.dataPath).toString
              withManifestDataEntries(Seq(path)) { rows =>
                AMTCheckpointProvider.decodeRootDataRows(spark,
                  AMTRows(rows.queryExecution.executedPlan.executeCollect().toSeq, rows.schema),
                  result.checkpoint.metaData, result.checkpoint.protocol)
              }
            }
          val writtenEntries = rootEntries ++ leafEntries
          assert(writtenEntries.size === idByPath.size)
          assert(writtenEntries.map(entry => entry.copy(content_stats = None)).toSet ===
            expectedEntries.toSet)
          writtenEntries.foreach { entry =>
            val id = idByPath(entry.location)
            val stats = JsonUtils.mapper.readTree(entry.content_stats.get)
            assert(stats.get("minValues").get(physicalId).asInt() === id)
            assert(stats.get("maxValues").get(physicalId).asInt() === id)
            assert(stats.get("nullCount").get(physicalId).asLong() === 0L)
            assert(stats.get("tightStats").asBoolean() === (id % 2 == 0))
          }

          import testImplicits._
          val actual = provider.loadActionsForStateReconstruction(spark, deltaLog).get
            .where("add is not null").select("add.path").as[String].collect().toSet
          assert(actual === (1 to 73).map(fakeAdd(_).path).toSet)
        }
      }
    }
  }

  Seq("spill" -> "encoded", "schema change" -> "decoded").foreach { case (reason, expectedPath) =>
    test(s"native root rows use the $expectedPath path for $reason") {
      val tableName = s"amt_native_root_${reason.replace(' ', '_')}"
      withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "8") {
        withTable(tableName) {
          createAMTTable(tableName, checkpointInterval = Int.MaxValue)
          val deltaLog = deltaLogForName(tableName)
          setupAmt(deltaLog, entriesPerLeaf = 8, initialIdRangeInLeaf = 1 to 24,
            initialIdRangeInRoot = 25 to 28)
          if (reason == "spill") {
            commitAmt(deltaLog, Seq(fakeAdd(29), fakeAdd(30)))
          } else {
            sql(s"ALTER TABLE $tableName ADD COLUMN extra INT")
          }
          val result = writeUncommittedIncremental(deltaLog, Seq.empty)
          val metrics = result.amtWriteMetrics.incrementalWriteMetrics.get
          assert(metrics.numRootEntriesCopiedUndecoded === 0)
          assert(metrics.numRootEntriesSpilledUndecoded === (if (reason == "spill") 4 else 0))
          val provider = AMTCheckpointProvider.fromWriteResult(
            deltaLog, result, result.contentRootVersion)
          import testImplicits._
          val actual = provider.loadActionsForStateReconstruction(spark, deltaLog).get
            .where("add is not null").select("add.path").as[String].collect().toSet
          val lastId = if (reason == "spill") 30 else 28
          assert(actual === (1 to lastId).map(fakeAdd(_).path).toSet)
          assert(result.leaves.size === (if (reason == "spill") 4 else 3))
        }
      }
    }
  }
}
