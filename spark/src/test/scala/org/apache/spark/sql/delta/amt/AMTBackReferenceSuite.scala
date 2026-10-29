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

import scala.concurrent.{ExecutionContext, Future}
import scala.concurrent.duration.Duration

import org.apache.spark.sql.delta.{CurrentTransactionInfo, DeletionVectorsTestUtils, DeltaLog, DeltaLogFileIndex, DeltaMinorCompactionTestUtils, DeltaOperations, IsolationLevel, LogCompaction, OptimisticTransaction, Snapshot, WinningCommitMetrics}
import org.apache.spark.sql.delta.actions.{Action, AddFile, BackReference, DeletionVectorDescriptor, InMemoryLogReplay, RemoveFile}
import org.apache.spark.sql.delta.deletionvectors.RoaringBitmapArray
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.util.FileNames
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.DataFrame
import org.apache.spark.sql.execution.datasources.{HadoopFsRelation, LogicalRelation}
import org.apache.spark.sql.functions.col
import org.apache.spark.util.ThreadUtils

class AMTBackReferenceSuite
  extends AMTCheckpointTestBase
  with DeletionVectorsTestUtils
  with DeltaMinorCompactionTestUtils {

  import testImplicits._

  /** Relativizes an absolute leaf manifest path the same way the stamped `backReference.manifest`
   *  is, so test assertions compare against the identical value. */
  private def relativeManifest(snapshot: Snapshot, absLeaf: Path): String = {
    val tableRoot = snapshot.deltaLog.dataPath
    AMTUtils.relativizeLocation(tableRoot.toString, absLeaf.toString)
  }

  /**
   * The (relative leaf manifest, position) -> Delta AddFile path map for every live DATA entry
   * across the snapshot's leaves, read from leaf parquet via `_metadata.row_index`.
   */
  private def leafLocationByBackRef(snapshot: Snapshot): Map[(String, Long), String] = {
    val provider = amtProvider(snapshot).getOrElse(fail("expected AMTCheckpointProvider"))
    allowReadWithinDeltaLog {
      provider.liveLeafManifestAbsolutePaths.flatMap { leafPath =>
        val relManifest = relativeManifest(snapshot, leafPath)
        spark.read.parquet(leafPath.toString)
          .where(col("content_type") === AMTSingleAction.ContentType.Type.Data)
          .select(col("location"), col("_metadata.row_index").as("pos"))
          .collect()
          .map { row =>
            val deltaPath = SparkPath.fromPathString(row.getString(0)).urlEncoded
            (relManifest, row.getLong(1)) -> deltaPath
          }
      }.toMap
    }
  }

  /** All actions committed after `afterVersion`, up to the latest version. */
  private def actionsAfter(deltaLog: DeltaLog, afterVersion: Long): Seq[Action] = {
    val latest = deltaLog.update().version
    (afterVersion + 1 to latest).flatMap(v => actionsAt(deltaLog, v))
  }

  /**
   * Creates an AMT table, seeds it with single-row files, and checkpoints them into leaves. Returns
   * the reconstructed leaf-derived `AddFile`s (each carrying a back reference).
   */
  private def emitStampedAddFiles(name: String): Seq[AddFile] = {
    // The interval is parked out of reach so the tree comes from the explicit OPTIMIZE CHECKPOINT
    // below rather than from a commit happening to land on the interval grid.
    createAMTTable(name, checkpointInterval = 100)
    val deltaLog = deltaLogForName(name)
    withSQLConf(leafPackingConfs: _*) {
      appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles)
      commitCheckpoint(deltaLog, incremental = false)
    }
    val snapshot = deltaLog.update()
    assert(amtProvider(snapshot).isDefined, "table must be AMT-backed after the emit.")
    val adds = liveAddFiles(snapshot)
    assert(adds.size == leafPackedFiles && adds.forall(_.backReference.isDefined),
      "every emitted file must be reconstructed from the leaves with a back reference.")
    adds
  }

  /** The back references stamped on every live file reconstructed from an AMT checkpoint. */
  private def stampedBackRefs(snapshot: Snapshot): Map[String, Option[BackReference]] =
    stampedBackRefs(liveAddFiles(snapshot))

  private def stampedBackRefs(adds: Seq[AddFile]): Map[String, Option[BackReference]] = {
    val byPath = adds.map(add => add.path -> add.backReference).toMap
    assert(byPath.nonEmpty && byPath.values.forall(_.isDefined),
      "all emitted files must be reconstructed from the leaves with a back reference.")
    byPath
  }

  /**
   * Asserts that every file action committed after `afterVersion` that reuses a pre-command
   * leaf-derived file's path carries exactly that file's back reference. A file superseded under
   * the same path with a new DV is the one exception: the RemoveFile keeps the back reference
   * and the superseding AddFile must carry none.
   */
  private def assertBackRefsPropagated(
      deltaLog: DeltaLog,
      afterVersion: Long,
      backRefByPath: Map[String, Option[BackReference]]): Int = {
    val actions = actionsAfter(deltaLog, afterVersion)
    val supersededPaths = actions.collect {
      case r: RemoveFile if r.backReference.isDefined => r.path
    }.toSet
    var matched = 0
    actions.foreach {
      case r: RemoveFile if backRefByPath.contains(r.path) =>
        val expected = backRefByPath(r.path)
        assert(r.backReference == expected,
          s"RemoveFile ${r.path} back-ref ${r.backReference} must equal source $expected.")
        matched += 1
      case a: AddFile if supersededPaths.contains(a.path) =>
        assert(a.backReference.isEmpty,
          s"Superseding AddFile ${a.path} must carry no back reference, was ${a.backReference}.")
      case a: AddFile if backRefByPath.contains(a.path) =>
        val expected = backRefByPath(a.path)
        assert(a.backReference == expected,
          s"Re-added AddFile ${a.path} back-ref ${a.backReference} must equal source $expected.")
        matched += 1
      case _ => // A freshly written AddFile (new path) or a non-file action: nothing to inherit.
    }
    matched
  }

  testAcrossAMTCheckpointScenarios(
      "leaf back references match their positions and propagate through file mutations",
      "amt_back_ref_stamped",
      sqlConfs = leafPackingConfs)(
      setup = name => {
        Seq(1, 2).toDF("id").coalesce(1).write.mode("append").insertInto(name)
        appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 2, startId = 100)
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    val groundTruth = leafLocationByBackRef(context.postCheckpointSnapshot)
    val adds = liveAddFiles(context.postCheckpointSnapshot)
    assert(adds.size == leafPackedFiles,
      s"All $leafPackedFiles inserted files must be reconstructed from the leaves, " +
        s"got ${adds.size}.")

    val leafPaths = context.provider.liveLeafManifestAbsolutePaths
      .map(relativeManifest(context.postCheckpointSnapshot, _)).toSet
    adds.foreach { add =>
      val br = add.backReference.getOrElse(
        fail(s"Reconstructed AddFile ${add.path} must carry a back reference."))
      assert(leafPaths.contains(br.manifest),
        s"Back-ref manifest ${br.manifest} must be one of the tree's leaves $leafPaths.")
      // The back-ref must point at exactly the leaf entry describing this data file.
      assert(groundTruth.get((br.manifest, br.pos.toLong)).contains(add.path),
        s"Back-ref (${br.manifest}, ${br.pos}) must resolve to the entry for ${add.path}.")
    }

    // A log-only file can be added and removed without changing the checkpointed files.
    locally {
      val stampedPaths = adds.map(_.path).toSet

      // This file is added off a checkpoint boundary, so it never enters a leaf.
      sql(s"INSERT INTO ${context.tableName} VALUES ($leafPackedFiles)")
      val deltaLog = context.postCheckpointSnapshot.deltaLog
      val newFile = deltaLog.update().allFiles.collect()
        .find(add => !stampedPaths.contains(add.path))
        .getOrElse(fail("expected a newly added, non-leaf file."))
      assert(newFile.backReference.isEmpty,
        "A file added after the emit (not yet in a leaf) must not carry a back reference.")

      // Removing the unstamped file must produce an unstamped tombstone.
      val vBefore = deltaLog.update().version
      sql(s"DELETE FROM ${context.tableName} WHERE id = $leafPackedFiles")
      val remove = actionsAfter(deltaLog, vBefore).collect { case r: RemoveFile => r }
        .find(_.path == newFile.path)
        .getOrElse(fail(s"expected a RemoveFile for the post-emit file ${newFile.path}."))
      assert(remove.backReference.isEmpty,
        "Removing a file that never entered a leaf must produce an empty back reference.")
    }

    val backRefByPath = stampedBackRefs(adds)
    val twoRowFile = adds.find(_.numPhysicalRecords.contains(2L))
      .getOrElse(fail("expected the two-row file to be reconstructed from the leaves."))

    // removeRows does not commit; the command below still reads the original file.
    locally {
      // Mark row 0 deleted via a persistent DV, exercising the removeRows narrow waist.
      val dv = writeDV(context.postCheckpointSnapshot.deltaLog, RoaringBitmapArray(0L))
      val (supersedingAdd, removeFile) =
        twoRowFile.removeRows(
          deletionVector = dv, updateStats = false)

      assert(supersedingAdd.backReference.isEmpty,
        "The superseding AddFile (new DV) is a net-new root entry and must carry " +
          "no back reference.")
      assert(removeFile.backReference == twoRowFile.backReference,
        "The paired RemoveFile must inherit the source file's back reference.")
    }

    withSQLConf(DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true") {
      // Deleting one of the two rows emits a superseding AddFile and paired RemoveFile.
      val deltaLog = context.postCheckpointSnapshot.deltaLog
      sql(s"DELETE FROM ${context.tableName} WHERE id = 1")
      val actions = actionsAfter(deltaLog, context.manifestCommitVersion)
      val supersedingAdd = actions.collectFirst {
        case a: AddFile if a.path == twoRowFile.path => a
      }.getOrElse(fail("expected a superseding AddFile (DV update) for the two-row file."))
      val removed = actions.collectFirst {
        case r: RemoveFile if r.path == twoRowFile.path => r
      }.getOrElse(fail("expected a paired RemoveFile for the two-row file."))
      assert(supersedingAdd.deletionVector != null, "the superseding AddFile must carry the DV.")
      assert(supersedingAdd.backReference.isEmpty,
        "the superseding AddFile must not claim the source file's leaf position.")
      assert(removed.backReference == backRefByPath(twoRowFile.path),
        "the paired RemoveFile must inherit the source file's back reference.")
    }

    // A fresh version isolates this removal from the earlier DV and log-only removals.
    locally {
      val deltaLog = context.postCheckpointSnapshot.deltaLog
      val vBefore = deltaLog.update().version
      sql(s"DELETE FROM ${context.tableName} WHERE id = 100")

      val removes = actionsAfter(deltaLog, vBefore)
        .collect { case r: RemoveFile => r }
      assert(removes.size == 1, "The single-row file for id=100 must be removed whole.")
      val remove = removes.head
      val expected = backRefByPath.getOrElse(remove.path,
        fail(s"Removed file ${remove.path} was not among the leaf-reconstructed files."))
      assert(expected.isDefined, "The removed file must have carried a back reference.")
      assert(remove.backReference == expected,
        s"RemoveFile back-ref ${remove.backReference} must equal the source AddFile's $expected.")
    }
  }

  testAcrossAMTCheckpointScenarios(
      "no back references are generated for a root without leaves",
      "amt_back_ref_root_only")(
      setup = name => {
        sql(s"INSERT INTO $name VALUES (1)")
        sql(s"INSERT INTO $name VALUES (2)")
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (3)"))) { context =>
    assert(context.provider.leaves.isEmpty,
      "precondition: the tree must hold no leaves for entries to stay root-resident.")
    val adds = liveAddFiles(context.postCheckpointSnapshot)
    assert(adds.size == 3,
      s"All three live files must be reconstructed from the root; got ${adds.size}.")
    adds.foreach { add =>
      assert(add.backReference.isEmpty,
        s"Root-resident ${add.path} must carry no back reference, but was ${add.backReference}.")
    }

    // A DELETE of a root-resident file likewise has no back reference to propagate.
    val deltaLog = context.postCheckpointSnapshot.deltaLog
    val vBefore = deltaLog.update().version
    sql(s"DELETE FROM ${context.tableName} WHERE id = 1")
    val removes = actionsAfter(deltaLog, vBefore).collect { case r: RemoveFile => r }
    assert(removes.size == 1, s"The file holding id=1 must be removed whole; got ${removes.size}.")
    assert(removes.head.backReference.isEmpty,
      s"Removing a root-resident file must emit an empty back reference, " +
        s"but was ${removes.head.backReference}.")
  }

  /**
   * Helper for commands that rewrite or remove leaf-derived files: emit two stamped files,
   * run the command, then assert every resulting tombstone / superseding AddFile inherited
   * the source file's back reference.
   *
   * @param label         Human-readable command name.
   * @param table         Table name to create for the case.
   * @param run           Runs the command against the given table name.
   * @param tombstones    Expected number of matched (inherited) file actions.
   * @param exact         If true, require exactly `tombstones`; else require at least that many.
   */
  private case class PropagationCase(
      label: String,
      table: String,
      run: String => Unit,
      tombstones: Int,
      exact: Boolean)

  private val propagationCases: Seq[PropagationCase] = Seq(
    PropagationCase("UPDATE", "amt_back_ref_update",
      n => sql(s"UPDATE $n SET id = 100 WHERE id = 1"), tombstones = 1, exact = false),
    PropagationCase("MERGE", "amt_back_ref_merge",
      n => sql(
        s"""MERGE INTO $n t
           |USING (SELECT 1 AS id) s
           |ON t.id = s.id
           |WHEN MATCHED THEN UPDATE SET id = 200""".stripMargin),
      tombstones = 1, exact = false),
    PropagationCase("INSERT OVERWRITE", "amt_back_ref_insert_overwrite",
      n => sql(s"INSERT OVERWRITE $n VALUES (99)"),
      tombstones = leafPackedFiles, exact = true),
    PropagationCase("RESTORE", "amt_back_ref_restore",
      n => sql(s"RESTORE TABLE $n TO VERSION AS OF 1"), tombstones = 1, exact = false),
    PropagationCase("TRUNCATE", "amt_back_ref_truncate",
      n => sql(s"TRUNCATE TABLE $n"), tombstones = leafPackedFiles, exact = true))

  propagationCases.foreach { c =>
    testAcrossAMTCheckpointScenarios(
        s"${c.label} tombstones carry the source files' back references",
        c.table,
        sqlConfs = leafPackingConfs)(
        setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
        inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
          s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
      val backRefByPath = stampedBackRefs(context.postCheckpointSnapshot)
      c.run(context.tableName)

      val matched = assertBackRefsPropagated(
        context.postCheckpointSnapshot.deltaLog, context.manifestCommitVersion, backRefByPath)
      if (c.exact) {
        assert(matched == c.tombstones,
          s"${c.label} must tombstone exactly ${c.tombstones} leaf-derived files, saw $matched.")
      } else {
        assert(matched >= c.tombstones,
          s"${c.label} must tombstone >= ${c.tombstones} leaf-derived file(s), saw $matched.")
      }
    }
  }

  test("non-AMT tables produce no back references") {
    withTable("non_amt_back_ref") {
      val name = "non_amt_back_ref"
      // A plain (non-AMT) Delta table.
      sql(s"CREATE TABLE $name (id INT) USING DELTA " +
        s"TBLPROPERTIES ('delta.enableDeletionVectors' = 'true')")
      sql(s"INSERT INTO $name VALUES (1)") // v1.
      sql(s"INSERT INTO $name VALUES (2)") // v2.

      val snapshot = deltaLogForName(name).update()
      assert(amtProvider(snapshot).isEmpty, "This table must not be AMT-backed.")
      snapshot.allFiles.collect().foreach { add =>
        assert(add.backReference.isEmpty,
          s"Non-AMT AddFile ${add.path} must not carry a back reference.")
      }

      val deltaLog = deltaLogForName(name)
      val vBefore = deltaLog.update().version
      sql(s"DELETE FROM $name WHERE id = 1")
      val removes = actionsAfter(deltaLog, vBefore).collect { case r: RemoveFile => r }
      assert(removes.nonEmpty)
      removes.foreach { r =>
        assert(r.backReference.isEmpty,
          s"Non-AMT RemoveFile ${r.path} must not carry a back reference.")
      }
    }
  }

  /** Commits `actions` through a real transaction so the OptimisticTransaction back-reference
   *  check runs. */
  private def commitActions(name: String, actions: Seq[Action]): Unit = {
    val log = deltaLogForName(name)
    log.startTransaction().commit(actions, DeltaOperations.ManualUpdate)
  }

  test("commit validates back references and rejects invalid actions atomically") {
    withTable("amt_commit_validation") {
      val name = "amt_commit_validation"
      val adds = emitStampedAddFiles(name)
      val deltaLog = deltaLogForName(name)
      val initialVersion = deltaLog.update().version
      val initialBackRefs = adds.map(add => add.path -> add.backReference).toMap

      def assertUnchanged(): Unit = {
        val snapshot = deltaLog.update()
        assert(snapshot.version == initialVersion,
          "a rejected transaction must not advance the table version.")
        assert(liveAddFiles(snapshot).map(add => add.path -> add.backReference).toMap ==
          initialBackRefs, "a rejected transaction must not change the live file references.")
      }

      locally {
        val stripped = adds.head.removeWithTimestamp().copy(backReference = None)
        val ex = intercept[IllegalStateException] {
          commitActions(name, Seq(stripped))
        }
        assert(ex.getMessage.contains("does not match the AMT"))
        assert(ex.getMessage.contains(stripped.path))
        assertUnchanged()
      }

      locally {
        val spurious = adds.head.copy(path = "brand-new-file.parquet")
        val ex = intercept[IllegalStateException] {
          commitActions(name, Seq(spurious))
        }
        assert(ex.getMessage.contains("not present in the AMT"))
        assertUnchanged()
      }

      locally {
        val wrongBr = adds.head.backReference.get.copy(pos = adds.head.backReference.get.pos + 1000)
        val wrong = adds.head.removeWithTimestamp().copy(backReference = Some(wrongBr))
        val ex = intercept[IllegalStateException] {
          commitActions(name, Seq(wrong))
        }
        assert(ex.getMessage.contains("does not match the AMT"))
        assertUnchanged()
      }

      // Fresh transactions must still accept valid actions after the rejected attempts.
      commitActions(name, Seq(adds.head.removeWithTimestamp()))
      val fresh = adds.head.copy(path = "brand-new-file.parquet", backReference = None)
      commitActions(name, Seq(fresh))
      val expectedPaths = initialBackRefs.keySet - adds.head.path + fresh.path
      assert(liveAddFiles(deltaLog.update()).map(_.path).toSet == expectedPaths)
    }
  }

  test("reStampBackReferences drops an MDV-masked back reference and keeps a live one") {
    withTable("amt_restamp_mdv") {
      val name = "amt_restamp_mdv"
      // A tree with three full leaves; every seeded file is stamped with a leaf back reference.
      val adds = emitStampedAddFiles(name)
      val deltaLog = deltaLogForName(name)
      val originalLeafLocations = amtProvider(deltaLog.update())
        .getOrElse(fail("expected AMTCheckpointProvider")).leaves.map(_.location).toSet
      val victim = adds.head
      val keeper = adds.last
      val victimBr = victim.backReference.getOrElse(fail("victim must be leaf-resident."))
      val keeperBr = keeper.backReference.getOrElse(fail("keeper must be leaf-resident."))

      // Remove the victim whole, then fold the removal into the tree with an incremental
      // checkpoint. Its leaf keeps nine live entries, so it is carried forward at the SAME
      // location with the victim's position MDV-masked -- the case a leaf-location-only gate
      // would wrongly skip.
      commitActions(name, Seq(victim.removeWithTimestamp()))
      commitCheckpoint(deltaLog, incremental = true)

      val winnerSnapshot = deltaLog.update()
      val winner = amtProvider(winnerSnapshot).getOrElse(fail("expected AMTCheckpointProvider"))
      assert(winner.leaves.map(_.location).toSet == originalLeafLocations,
        "precondition: the winning tree must carry the leaves forward at the same locations.")
      assert(winner.leaves.exists(_.location == victimBr.manifest),
        "precondition: the victim's leaf must still be present (carried forward) in the winner.")
      val livePaths = liveAddFiles(winnerSnapshot).map(_.path).toSet
      assert(!livePaths.contains(victim.path),
        "precondition: the victim's leaf entry must be MDV-masked (no longer live).")
      assert(livePaths.contains(keeper.path),
        "precondition: the keeper must still be live at its stamped leaf position.")

      // Re-stamping tombstones for both against the winner tree: the victim's stale back reference
      // must be dropped (its entry moved out of the leaf), the keeper's must be preserved.
      val restamped = winner.reStampBackReferences(
        spark, deltaLog, Seq(victim.removeWithTimestamp(), keeper.removeWithTimestamp())).actions
      val backRefByPath =
        restamped.collect { case r: RemoveFile => r.path -> r.backReference }.toMap
      assert(backRefByPath(victim.path).isEmpty,
        s"the MDV-masked victim's stale back reference must be dropped, was " +
          s"${backRefByPath(victim.path)}.")
      assert(backRefByPath(keeper.path).contains(keeperBr),
        s"the still-live keeper's back reference must be preserved as $keeperBr, was " +
          s"${backRefByPath(keeper.path)}.")

      // When every back reference is still valid, the batch is returned untouched -- no live map is
      // built and no action is re-stamped.
      val keeperOnly = Seq(keeper.removeWithTimestamp())
      assert(winner.reStampBackReferences(spark, deltaLog, keeperOnly).actions eq keeperOnly,
        "a batch whose back references are all still valid must be returned as-is.")
    }
  }

  test("conflict-resolution rebase preserves a leaf-derived tombstone's back reference") {
    withTable("amt_commit_rebase") {
      val adds = emitStampedAddFiles("amt_commit_rebase")
      assert(adds.size >= 2, "the scenario needs two distinct leaf-derived files.")
      val deltaLog = deltaLogForName("amt_commit_rebase")
      val vBefore = deltaLog.update().version

      // T1 reads the current snapshot and plans to tombstone one leaf-derived file, carrying that
      // file's stamped back reference.
      val txn1 = deltaLog.startTransaction()
      val leafRemove = adds.head.removeWithTimestamp()
      assert(leafRemove.backReference.isDefined,
        "precondition: the file T1 tombstones must be leaf-derived (carry a back reference).")

      // A concurrent commit tombstones a different leaf-derived file and lands first, so T1 must
      // rebase over it during conflict resolution rather than conflict outright.
      deltaLog.startTransaction().commit(
        Seq(adds.last.removeWithTimestamp()), DeltaOperations.ManualUpdate)

      // T1 conflicts, rebases over the winner, and commits; the post-conflict-resolution invariant
      // would throw here if the rebase dropped the RemoveFile's back reference.
      txn1.commit(Seq(leafRemove), DeltaOperations.ManualUpdate)

      val rebasedRemove = actionsAfter(deltaLog, vBefore).collect {
        case r: RemoveFile if r.path == leafRemove.path => r
      }
      assert(rebasedRemove.size == 1,
        s"T1's tombstone for ${leafRemove.path} must land exactly once after the rebase.")
      assert(rebasedRemove.head.backReference == adds.head.backReference,
        s"the rebased tombstone must keep its source file's back reference " +
          s"${adds.head.backReference}, was ${rebasedRemove.head.backReference}.")
    }
  }

  test("conflict-resolution rebase re-stamps a tombstone onto a winning commit's new tree") {
    withTable("amt_commit_rebase_newtree") {
      val adds = emitStampedAddFiles("amt_commit_rebase_newtree")
      val deltaLog = deltaLogForName("amt_commit_rebase_newtree")

      // T1 reads the current snapshot and plans to tombstone a leaf-derived file.
      val txn1 = deltaLog.startTransaction()
      val target = adds.head
      val readSnapshotRef = target.backReference
      assert(readSnapshotRef.isDefined,
        "precondition: the file T1 tombstones must be leaf-derived (carry a back reference).")
      val leafRemove = target.removeWithTimestamp()

      // A concurrent full-rewrite OPTIMIZE CHECKPOINT wins T1's target version and installs a
      // brand-new tree.
      withSQLConf(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "1") {
        commitCheckpoint(deltaLog, incremental = false)
      }
      val winnerSnapshot = deltaLog.update()
      val winnerRef = stampedBackRefs(winnerSnapshot)(target.path)
      assert(winnerRef.isDefined && winnerRef != readSnapshotRef,
        s"precondition: the full rewrite must move the target to a new back reference; " +
          s"read=$readSnapshotRef winner=$winnerRef.")

      // T1 conflicts, rebases onto the winning tree
      txn1.commit(Seq(leafRemove), DeltaOperations.ManualUpdate)

      val rebasedRemove = actionsAfter(deltaLog, winnerSnapshot.version).collect {
        case r: RemoveFile if r.path == target.path => r
      }
      assert(rebasedRemove.size == 1,
        s"T1's tombstone for ${target.path} must land exactly once after the rebase.")
      assert(rebasedRemove.head.backReference == winnerRef,
        s"the rebased tombstone must carry the winning tree's back reference $winnerRef, " +
          s"was ${rebasedRemove.head.backReference}.")
    }
  }

  test("an AMT provider reuses its manifest DV filters across reads") {
    withTable("amt_mdv_filter_reuse") {
      val name = "amt_mdv_filter_reuse"
      val adds = emitStampedAddFiles(name)
      val deltaLog = deltaLogForName(name)
      val victim = adds.head
      // The incremental checkpoint carries the victim's leaf forward with its position MDV-masked.
      commitActions(name, Seq(victim.removeWithTimestamp()))
      commitCheckpoint(deltaLog, incremental = true)
      val provider =
        amtProvider(deltaLog.update()).getOrElse(fail("expected AMTCheckpointProvider"))
      assert(provider.leaves.exists(_.manifestDV.isDefined),
        "precondition: the victim's leaf must carry a manifest DV.")

      // Each read builds a new file index. Deserializing the MDVs again would attach new filter
      // instances to it.
      def manifestFilters(df: DataFrame): Map[String, AnyRef] =
        df.queryExecution.logical.collect {
          case relation: LogicalRelation => relation.relation
        }.collect {
          case fsRelation: HadoopFsRelation => fsRelation.location
        }.collect {
          case index: DeltaLogFileIndex => index.perFileRowIndexFilters
        }.flatMap(_.toSeq).toMap
      def stateReconstruction(): DataFrame =
        provider.loadActionsForStateReconstruction(spark, deltaLog).get
      val filters = manifestFilters(stateReconstruction())
      assert(filters.nonEmpty, "the state reconstruction must apply the manifest DV.")
      def assertReusesFilters(df: DataFrame): Unit = {
        val reused = manifestFilters(df)
        assert(reused.keySet == filters.keySet &&
          reused.forall { case (leaf, filter) => filter eq filters(leaf) },
          "every read of the provider must reuse its manifest DV filters.")
      }
      assertReusesFilters(stateReconstruction())

      // The shared filters still mask the victim, also when two threads read at the same time.
      val expectedPaths = adds.map(_.path).toSet - victim.path
      val pool = ThreadUtils.newDaemonFixedThreadPool(2, "amt-mdv-filter-reader")
      implicit val ec: ExecutionContext = ExecutionContext.fromExecutorService(pool)
      try {
        allowReadWithinDeltaLog {
          val readers = Seq.fill(2)(Future {
            stateReconstruction().where(col("add").isNotNull).select("add.path")
              .collect().map(_.getString(0)).toSet
          })
          readers.foreach { reader =>
            assert(ThreadUtils.awaitResult(reader, Duration.Inf) == expectedPaths,
              "each concurrent read must return the live files without the masked victim.")
          }
        }
      } finally {
        pool.shutdownNow()
      }
    }
  }

  test("a conflict resolution that drops a back reference fails the post-commit invariant") {
    withTable("amt_commit_rebase_drop") {
      val adds = emitStampedAddFiles("amt_commit_rebase_drop")
      assert(adds.size >= 2, "the scenario needs two distinct leaf-derived files.")
      val deltaLog = deltaLogForName("amt_commit_rebase_drop")

      // T1's overridden rebase drops the tombstone's back reference; the pre-conflict check already
      // passed on the intact actions, so only the post-conflict-resolution invariant can catch it.
      val txn1 = new OptimisticTransaction(
          deltaLog, deltaLog.getInitialCatalogTable, deltaLog.update()) {
        override protected def resolveConflicts(
            currentTransactionInfo: CurrentTransactionInfo,
            firstWinningVersion: Long,
            lastWinningVersion: Long,
            conflictingCommitFiles: Seq[FileStatus],
            commitIsolationLevel: IsolationLevel)
          : (CurrentTransactionInfo, Seq[WinningCommitMetrics]) = {
          val (resolved, metrics) = super.resolveConflicts(currentTransactionInfo,
            firstWinningVersion, lastWinningVersion, conflictingCommitFiles, commitIsolationLevel)
          (resolved.copy(actions = resolved.actions.map {
            case r: RemoveFile if r.backReference.isDefined => r.copy(backReference = None)
            case other => other
          }), metrics)
        }
      }
      val leafRemove = adds.head.removeWithTimestamp()
      assert(leafRemove.backReference.isDefined,
        "precondition: the file T1 tombstones must be leaf-derived (carry a back reference).")

      // A concurrent commit tombstones a different file and lands first, forcing T1 to rebase.
      deltaLog.startTransaction().commit(
        Seq(adds.last.removeWithTimestamp()), DeltaOperations.ManualUpdate)

      val ex = intercept[IllegalStateException] {
        txn1.commit(Seq(leafRemove), DeltaOperations.ManualUpdate)
      }
      assert(ex.getMessage.contains("does not match the AMT"))
      assert(ex.getMessage.contains(leafRemove.path))
    }
  }

  test("InMemoryLogReplay preserves back references across the collapse") {
    def add(path: String, br: Option[BackReference], modTime: Long): AddFile =
      AddFile(
        path = path, partitionValues = Map.empty, size = 1L, modificationTime = modTime,
        dataChange = true, backReference = br)
    def remove(path: String, br: Option[BackReference] = None): RemoveFile =
      add(path, br, modTime = 1L).removeWithTimestamp(2L)
    def newLogReplay: InMemoryLogReplay = new InMemoryLogReplay(
      minFileRetentionTimestamp = None,
      minSetTransactionRetentionTimestamp = None,
      tableRoot = new Path("/fake/table/root"),
      useDeletionVectorObjectIdentity = true,
      retainFirstBackreference = true)
    def postReplayAddFiles(replay: InMemoryLogReplay): Map[String, AddFile] =
      replay.checkpoint.collect { case a: AddFile => a.path -> a }.toMap
    def postReplayRemoveFiles(replay: InMemoryLogReplay): Map[String, RemoveFile] =
      replay.checkpoint.collect { case r: RemoveFile => r.path -> r }.toMap

    val backRef = BackReference("leaf-0", 3)

    // Re-added AddFiles are preserved across the collapse.
    val reAdd = newLogReplay
    reAdd.append(0L, Iterator(add("f", br = Some(backRef), modTime = 1L)))
    assert(postReplayAddFiles(reAdd)("f").backReference.contains(backRef),
      "the only add must preserve its own back reference.")
    reAdd.append(1L, Iterator(add("f", br = None, modTime = 2L)))
    assert(postReplayAddFiles(reAdd)("f").backReference.contains(backRef),
      "the collapsed re-add must preserve the first add's back reference.")

    // Cancelled RemoveFiles are preserved across the collapse.
    val removeThenAdd = newLogReplay
    removeThenAdd.append(0L, Iterator(remove("f", br = Some(backRef))))
    assert(postReplayRemoveFiles(removeThenAdd)("f").backReference.contains(backRef),
      "the only remove must preserve its own back reference.")
    removeThenAdd.append(1L, Iterator(add("f", br = None, modTime = 2L)))
    assert(!postReplayRemoveFiles(removeThenAdd).contains("f"),
      "the first remove must be cancelled by the later add.")
    assert(postReplayAddFiles(removeThenAdd)("f").backReference.contains(backRef),
      "the collapsed re-add must preserve the remove's back reference.")

    // Cancelled AddFiles are preserved across the collapse.
    val addThenRemove = newLogReplay
    addThenRemove.append(0L, Iterator(add("f", br = Some(backRef), modTime = 1L)))
    addThenRemove.append(1L, Iterator(remove("f", br = None)))
    assert(!postReplayAddFiles(addThenRemove).contains("f"),
      "the first add must be cancelled by the later remove.")
    assert(postReplayRemoveFiles(addThenRemove)("f").backReference.contains(backRef),
      "the collapsed tombstone must preserve the add's back reference.")

    // File actions with no back reference are preserved across the collapse.
    val unstamped = newLogReplay
    unstamped.append(0L, Iterator(
      add("a", br = None, modTime = 1L),
      remove("b", br = None),
      add("c", br = None, modTime = 3L)))
    unstamped.append(1L, Iterator(remove("c", br = None)))
    assert(postReplayAddFiles(unstamped)("a").backReference.isEmpty,
      "the only add must preserve its empty back reference.")
    assert(postReplayRemoveFiles(unstamped)("b").backReference.isEmpty,
      "the only remove must preserve its empty back reference.")
    assert(postReplayRemoveFiles(unstamped)("c").backReference.isEmpty,
      "the collapsed tombstone must preserve its empty back reference.")
  }

  test("log compaction writer preserves back-references") {
    withTable("amt_minor_compaction_e2e") {
      val name = "amt_minor_compaction_e2e"
      val adds = emitStampedAddFiles(name)
      val deltaLog = deltaLogForName(name)
      assert(adds.size >= 3, "need at least three leaf-resident files for the scenarios.")

      // Drive several scenarios through one compaction window, each on its own leaf-resident file
      // carrying its own distinct back reference, plus a net-new file:
      //   toAddThenAdd    -- re-added with back-reference, the later re-added without
      //   toRemoveThenAdd -- removed with back-reference, then re-added without
      //   toAddThenRemove -- re-added with back-reference, then removed without
      //   toAddWithoutBr  -- brand-new file, stays unstamped.
      val toAddThenAdd = adds(0)
      val toRemoveThenAdd = adds(1)
      val toAddThenRemove = adds(2)
      val toAddWithoutBr = AddFile(
        path = "add-without-br", partitionValues = Map.empty, size = 1L, modificationTime = 1L,
        dataChange = false, stats = """{"numRecords":1}""", backReference = None)
      val brAddThenAdd = toAddThenAdd.backReference.getOrElse(
        fail("toAddThenAdd must be leaf-resident."))
      val brRemoveThenAdd = toRemoveThenAdd.backReference.getOrElse(
        fail("toRemoveThenAdd must be leaf-resident"))
      val brAddThenRemove = toAddThenRemove.backReference.getOrElse(
        fail("toAddThenRemove must be leaf-resident."))
      assert(Set(brAddThenAdd, brRemoveThenAdd, brAddThenRemove).size == 3,
        "the files must carry distinct back references.")

      val startVersion = deltaLog.update().version + 1
      // Commit A: each file's first action, all carrying back references except for the last one.
      commitActions(name, Seq(
        toAddThenAdd,
        toRemoveThenAdd.removeWithTimestamp(dataChange = false),
        toAddThenRemove,
        toAddWithoutBr))
      // Commit B: the later actions on the same files, all without back-references.
      commitActions(name, Seq(
        toAddThenAdd.copy(backReference = None),
        toRemoveThenAdd.copy(backReference = None),
        toAddThenRemove.removeWithTimestamp(dataChange = false).copy(backReference = None)))
      val endVersion = deltaLog.update().version

      // Compact the two commits above.
      LogCompaction.compact(
        deltaLog = deltaLog,
        snapshot = deltaLog.update(),
        startVersion = startVersion,
        endVersion = endVersion,
        catalogTableOpt = Some(catalogTableFor(name)))

      val compactedDelta = FileNames.compactedDeltaFile(deltaLog.logPath, startVersion, endVersion)
      val compactedActions = deltaLog.store
        .readAsIterator(compactedDelta, deltaLog.newDeltaHadoopConf())
        .map(Action.fromJson).toSeq
      val compactedAdds = compactedActions.collect { case a: AddFile => a.path -> a }.toMap
      val compactedRemoves = compactedActions.collect { case r: RemoveFile => r.path -> r }.toMap

      // Post-compaction file actions must preserve their own back reference, or the lack thereof.
      assert(compactedAdds(toAddThenAdd.path).backReference.contains(brAddThenAdd),
        "re-added file must keep its leaf back reference through the collapse.")
      assert(compactedAdds(toRemoveThenAdd.path).backReference.contains(brRemoveThenAdd),
        "remove-then-re-added file must recover its leaf back reference.")
      assert(compactedRemoves(toAddThenRemove.path).backReference.contains(brAddThenRemove),
        "add-then-removed file must recover its leaf back reference.")
      assert(compactedAdds(toAddWithoutBr.path).backReference.isEmpty,
        "add-without-br file must stay unstamped.")

      // No path leaks across the add / remove partition.
      assert(!compactedAdds.contains(toAddThenRemove.path),
        "a removed file must not also appear as a live add.")
      assert(
        !compactedRemoves.contains(toAddThenAdd.path) &&
          !compactedRemoves.contains(toRemoveThenAdd.path),
        "a re-added file must not also appear as a tombstone.")
    }
  }

  // Snapshot selection is covered by AMTSnapshotDiscoverySuite and AMTLogSegmentTrimSuite.
  testAcrossAMTCheckpointScenarios(
      "minor compaction spanning a content root is allowed",
      "amt_minor_compaction_spanning_root",
      sqlConfs = Seq(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_READS.key -> "true"))(
      inlineCheckpointTriggerActionsOrSQL =
        Some(name => Right(s"INSERT INTO $name VALUES (1)"))) { context =>
    val deltaLog = context.postCheckpointSnapshot.deltaLog
    val rootVersion = context.checkpoint.contentRoot.version
    val manifestVersion = context.manifestCommitVersion

    sql(s"INSERT INTO ${context.tableName} VALUES (2)")
    val endSnapshot = deltaLog.update()

    val startVersion = rootVersion - 1
    val endVersion = endSnapshot.version
    assert(startVersion <= manifestVersion)
    assert(manifestVersion < endVersion)

    val compactedDeltaPath = FileNames.compactedDeltaFile(
      deltaLog.logPath, startVersion, endVersion)
    val fs = compactedDeltaPath.getFileSystem(deltaLog.newDeltaHadoopConf())
    assert(!fs.exists(compactedDeltaPath))

    minorCompactDeltaLog(
      tablePath = deltaLog.dataPath.toString,
      startVersion = startVersion,
      endVersion = endVersion,
      tableName = Some(context.tableName))
    assert(fs.exists(compactedDeltaPath), "Compaction must allow a content root within the window.")
  }

  testAcrossAMTCheckpointScenarios(
      "CLONE variants drop the source table's back references",
      "amt_clone_src",
      sqlConfs = leafPackingConfs)(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    val src = context.tableName
    val srcBackRefByPath = stampedBackRefs(context.postCheckpointSnapshot)
    val srcSnapshotIds = liveAddFiles(context.postCheckpointSnapshot).flatMap(_.snapshotId).toSet
    val srcLog = context.postCheckpointSnapshot.deltaLog
    val srcVersion = context.postCheckpointSnapshot.version

    // Each clone reads the same immutable source and owns a separate target and cleanup scope.
    def checkClone(variant: String)(clone: (String, String) => Unit): Unit = {
      val tgt = s"${src}_${variant}_tgt"
      withClue(s"$variant: ") {
        withTable(tgt) {
          clone(src, tgt)

          val tgtLog = deltaLogForName(tgt)
          val latest = tgtLog.update().version
          val addsBySnapshotId = (0L to latest)
            .flatMap(v => actionsAt(tgtLog, v))
            .collect { case add: AddFile => add }
            .groupBy(_.snapshotId)
          val cloneGroups = addsBySnapshotId.collect {
            case (Some(snapshotId), adds) if adds.size >= srcBackRefByPath.size =>
              snapshotId -> adds
          }
          assert(cloneGroups.size == 1,
            s"expected one CLONE snapshot with at least ${srcBackRefByPath.size} files, " +
              s"got ${cloneGroups.map { case (id, adds) => id -> adds.size }}.")
          val (cloneSnapshotId, clonedSourceAdds) = cloneGroups.head
          clonedSourceAdds.foreach { a =>
            assert(a.backReference.isEmpty,
              s"Cloned AddFile ${a.path} must not carry the source table's back reference.")
            assert(!srcSnapshotIds.contains(cloneSnapshotId),
              s"Cloned AddFile ${a.path} must start a new snapshot lifecycle.")
            assert(a.modifiedSnapshotId.isEmpty)
          }
          assert(srcLog.update().version == srcVersion, "CLONE must leave its source unchanged.")
        }
      }
    }

    Seq("SHALLOW").foreach { cloneType =>
      checkClone(s"${cloneType}_create") { (src, tgt) =>
        sql(s"CREATE TABLE $tgt $cloneType CLONE $src")
      }

    }
  }

  testAcrossAMTCheckpointScenarios(
      "CLONE target DML consumes target leaf back references with deletion vectors",
      "amt_clone_dv_mutation_src",
      sqlConfs = leafPackingConfs ++ Seq(
        DeltaSQLConf.DELETE_USE_PERSISTENT_DELETION_VECTORS.key -> "true",
        DeltaSQLConf.UPDATE_USE_PERSISTENT_DELETION_VECTORS.key -> "true",
        DeltaSQLConf.AMT_LARGE_COMMIT_ACTIONS_COUNT_THRESHOLD_FOR_INLINE_MANIFEST_COMMIT.key ->
          Long.MaxValue.toString))(
      setup = name => {
        appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles, rowsPerFile = 4)
        val deltaLog = deltaLogForName(name)
        commitCheckpoint(deltaLog, incremental = false)
        assert(liveAddFiles(deltaLog.update()).forall(_.backReference.isDefined))
      },
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"DELETE FROM $name WHERE id % 4 = 0"))) { context =>
    val src = context.tableName
    val srcLog = context.postCheckpointSnapshot.deltaLog
    val srcVersion = context.postCheckpointSnapshot.version
    val srcRoot = context.checkpoint.contentRoot
    val srcLeaves = context.provider.leaves.map(_.location).toSet
    val srcFiles = liveAddFiles(context.postCheckpointSnapshot)
    val sourceRows = (0 until leafPackedFiles * 4).filter(_ % 4 != 0)
    assert(srcLeaves.size >= 2, s"expected a multi-leaf source tree, got ${srcLeaves.size} leaves")
    assert(srcFiles.size == leafPackedFiles)
    srcFiles.foreach { add =>
      assert(add.backReference.isDefined && add.deletionVector != null,
        s"source file ${add.path} must be leaf-resident with a deletion vector")
      assert(add.deletionVector.cardinality == 1L,
        s"source file ${add.path} must hold exactly the trigger's deleted row, " +
          s"got cardinality ${add.deletionVector.cardinality}")
      assert(add.deletionVector.storageType == DeletionVectorDescriptor.RELATIVE_DV_MARKER,
        s"source file ${add.path} must carry a table-root-relative DV, " +
          s"got storageType ${add.deletionVector.storageType}")
    }

    Seq("SHALLOW").foreach { cloneType =>
      val tgt = s"${src}_${cloneType.toLowerCase(java.util.Locale.ROOT)}_tgt"
      withClue(s"$cloneType: ") {
        withTable(tgt) {
          sql(s"CREATE TABLE $tgt $cloneType CLONE $src")
          val tgtLog = deltaLogForName(tgt)
          assert(tgtLog.update().protocol.isFeatureSupported(amtTableFeature))
          commitCheckpoint(tgtLog, incremental = false)

          DeltaLog.clearCache()
          val targetSnapshot = deltaLogForName(tgt).update()
          val targetProvider = amtProvider(targetSnapshot).getOrElse(
            fail("the clone target must read its full tree"))
          assert(targetProvider.checkpointAction.contentRoot.isIncremental.contains(false))
          val targetLeaves = targetProvider.leaves.map(_.location).toSet
          // The full rewrite packs the files into leaves by hash of path, so the exact leaf count
          // varies with the file names; only the multi-leaf shape is deterministic.
          assert(targetLeaves.size >= 2,
            s"expected a multi-leaf target tree, got ${targetLeaves.size} leaves")
          assert(targetLeaves.intersect(srcLeaves).isEmpty)
          val targetFiles = liveAddFiles(targetSnapshot)
          assert(targetFiles.size == leafPackedFiles)
          targetFiles.foreach { add =>
            assert(add.backReference.isDefined && add.deletionVector != null,
              s"clone target file ${add.path} must be leaf-resident with a deletion vector")
          }
          val targetBackRefs = stampedBackRefs(targetFiles)
          val targetLeafLocations = leafLocationByBackRef(targetSnapshot)
          if (cloneType == "SHALLOW") {
            targetFiles.foreach { add =>
              assert(new Path(add.path).isAbsolute)
              assert(add.absolutePath(tgtLog).toString.startsWith(s"${srcLog.dataPath}/"))
              assert(add.deletionVector.storageType == DeletionVectorDescriptor.PATH_DV_MARKER)
              assert(add.deletionVector.absolutePath(tgtLog.dataPath).toString
                .startsWith(s"${srcLog.dataPath}/"))
            }
          }
          checkAnswer(spark.table(tgt), sourceRows.toDF("id"))

          val beforeDml = targetSnapshot.version
          sql(s"DELETE FROM $tgt WHERE id = 1")
          sql(s"UPDATE $tgt SET id = -5 WHERE id = 5")
          val dmlActions = actionsAfter(deltaLogForName(tgt), beforeDml)
          val removes = dmlActions.collect { case remove: RemoveFile => remove }
          assert(removes.size == 2)
          assert(removes.map(_.path).distinct.size == 2)
          removes.foreach { remove =>
            val backRef = remove.backReference.getOrElse(
              fail(s"target DML must retain the target leaf back reference for ${remove.path}"))
            assert(!srcLeaves.contains(backRef.manifest),
              s"the DML remove of ${remove.path} must reference a target leaf, not a source leaf")
            assert(targetLeafLocations.get((backRef.manifest, backRef.pos.toLong))
              .contains(remove.path),
              s"the back reference of ${remove.path} must point at its own target leaf entry")
            assert(remove.deletionVector != null && remove.deletionVector.cardinality == 1L,
              s"the DML remove of ${remove.path} must keep the clone's single-row DV, " +
                s"got ${remove.deletionVector}")
          }
          val supersedingAdds = dmlActions.collect {
            case add: AddFile if targetBackRefs.contains(add.path) => add
          }
          assert(supersedingAdds.size == 2,
            s"expected one superseding add per mutated target file, " +
              s"got ${supersedingAdds.map(_.path)}")
          supersedingAdds.foreach { add =>
            assert(add.deletionVector != null && add.deletionVector.cardinality == 2L,
              s"the superseding add of ${add.path} must merge its deleted row into the " +
                s"clone's DV, got ${add.deletionVector}")
          }
          // The helper owns the back-reference contract: every pre-DML path keeps its stamped
          // back reference on the RemoveFile, and each superseding add carries none.
          assert(assertBackRefsPropagated(deltaLogForName(tgt), beforeDml, targetBackRefs) == 2,
            "both target removes must keep their stamped back references and " +
              "their superseding adds none")

          val targetLog = deltaLogForName(tgt)
          commitCheckpoint(targetLog, incremental = true)
          val manifestVersion = targetLog.update().version
          DeltaLog.clearCache()
          val coldTarget = deltaLogForName(tgt).update()
          val incrementalProvider = amtProvider(coldTarget).getOrElse(
            fail("the clone target must cold-load its incremental tree"))
          assert(incrementalProvider.manifestCommitVersion == manifestVersion)
          assert(incrementalProvider.checkpointAction.contentRoot.isIncremental.contains(true))
          removes.foreach { remove =>
            val backRef = remove.backReference.get
            val leaf = incrementalProvider.leaves.find(_.location == backRef.manifest).getOrElse(
              fail(s"the incremental tree must reuse target leaf ${backRef.manifest}"))
            val (bytes, _) = leaf.manifestDV.getOrElse(fail("the target leaf must have an MDV"))
            assert(AMTUtils.deserializeMdv(bytes).contains(backRef.pos))
          }
          val expectedRows = sourceRows.filter(_ != 1).map(id => if (id == 5) -5 else id)
          checkAnswer(spark.table(tgt), expectedRows.toDF("id"))

          val coldSource = deltaLogForName(src).update()
          assert(coldSource.version == srcVersion)
          val sourceProvider = amtProvider(coldSource).getOrElse(
            fail("the source must retain its tree"))
          assert(sourceProvider.checkpointAction.contentRoot == srcRoot)
          assertLeavesEqual(sourceProvider.leaves, context.provider.leaves)
          checkAnswer(spark.table(src), sourceRows.toDF("id"))
        }
      }
    }
  }

  testAcrossAMTCheckpointScenarios(
      "RESTORE tombstones keep the current back ref; re-added files carry none",
      "amt_back_ref_restore_tombstones",
      sqlConfs = Seq(DeltaSQLConf.AMT_ENTRIES_PER_LEAF.key -> "1"))(
      setup = name => appendRowsAsSeparateFiles(name, numFiles = leafPackedFiles - 1),
      inlineCheckpointTriggerActionsOrSQL = Some(name => Right(
        s"INSERT INTO $name VALUES (${leafPackedFiles - 1})"))) { context =>
    val name = context.tableName
    // The version RESTORE returns to, where every seeded file is stamped from a leaf.
    val restoredToByPath = stampedBackRefs(context.postCheckpointSnapshot)
    val restoredToFiles = liveAddFiles(context.postCheckpointSnapshot)
    assert(restoredToFiles.forall(_.snapshotId.isDefined),
      "precondition: every restored-to file must have snapshot provenance.")
    val restoredToSnapshotIds = restoredToFiles.flatMap(_.snapshotId).toSet
    val deltaLog = deltaLogForName(name)
    val restoreTarget = context.checkpoint.version

    // The overwrite replaces every seeded file with one new file, and a second insert adds another.
    // One entry per leaf makes the explicit incremental checkpoint spill each net-new file into its
    // own leaf, so both current live files get stamped with this table's own back references.
    sql(s"INSERT OVERWRITE $name VALUES (99)")
    sql(s"INSERT INTO $name VALUES (100)")
    commitCheckpoint(deltaLog, incremental = true)

    val currentByPath =
      liveAddFiles(deltaLog.update()).map(a => a.path -> a.backReference).toMap
    assert(currentByPath.nonEmpty && currentByPath.values.forall(_.isDefined),
      "precondition: current live files (to be tombstoned by RESTORE) must be stamped.")
    assert(currentByPath.keySet.intersect(restoredToByPath.keySet).isEmpty,
      "precondition: restored-to files and current files must be disjoint.")

    val vBefore = deltaLog.update().version
    sql(s"RESTORE TABLE $name TO VERSION AS OF $restoreTarget")
    val actions = actionsAfter(deltaLog, vBefore)

    // toRemove side: a file live now but absent at restoreTarget is tombstoned through the narrow
    // waist removeWithTimestamp, so it keeps its valid CURRENT back reference.
    val removed = actions.collect {
      case r: RemoveFile if currentByPath.contains(r.path) => r
    }
    assert(removed.size == currentByPath.size,
      s"RESTORE must tombstone all ${currentByPath.size} current files, saw ${removed.size}.")
    removed.foreach { r =>
      assert(r.backReference == currentByPath(r.path),
        s"tombstone ${r.path} must keep its current back ref ${currentByPath(r.path)}.")
    }

    // toAdd side: a file present at restoreTarget but absent now is re-added. By definition it is
    // NOT in the current tree, so its restored-to pointer is stale and must be dropped.
    val readded = actions.collect {
      case a: AddFile if restoredToByPath.contains(a.path) => a
    }
    assert(readded.size == restoredToByPath.size,
      s"RESTORE must re-add all ${restoredToByPath.size} restored-to files, saw ${readded.size}.")
    val restoreSnapshotIds = readded.map(_.snapshotId).toSet
    assert(restoreSnapshotIds.size == 1 && restoreSnapshotIds.head.isDefined,
      s"RESTORE must assign one new random snapshot ID; got $restoreSnapshotIds.")
    val restoreSnapshotId = restoreSnapshotIds.head.get
    assert(!restoredToSnapshotIds.contains(restoreSnapshotId),
      s"RESTORE snapshot ID $restoreSnapshotId must differ from restored file IDs " +
        s"$restoredToSnapshotIds.")
    readded.foreach { add =>
      assert(add.modifiedSnapshotId.isEmpty)
      assert(add.backReference.isEmpty,
        s"re-added AddFile ${add.path} must carry no back reference (stale pointer), " +
          s"but was ${add.backReference}.")
    }
  }


  test("CONVERT TO DELTA adds files that carry no back reference") {
    withTempDir { dir =>
      val path = dir.getCanonicalPath
      // A plain parquet dataset converted in place becomes an ordinary (non-AMT) Delta table, so
      // none of the AddFiles the conversion commits may carry a back reference.
      spark.range(0, 5).selectExpr("CAST(id AS INT) AS id")
        .write.mode("overwrite").parquet(path)
      sql(s"CONVERT TO DELTA parquet.`$path`")

      val snapshot = DeltaLog.forTable(spark, new Path(path)).update()
      assert(amtProvider(snapshot).isEmpty, "a converted parquet table must not be AMT-backed.")
      val adds = snapshot.allFiles.collect()
      assert(adds.nonEmpty, "CONVERT must add the parquet data files to the Delta log.")
      adds.foreach { a =>
        assert(a.backReference.isEmpty,
          s"converted AddFile ${a.path} must carry no back reference.")
      }
    }
  }

}
