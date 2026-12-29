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

import java.util.concurrent.atomic.AtomicLong

import scala.concurrent.Future
import scala.concurrent.duration.Duration

import com.databricks.spark.util.{Log4jUsageLogger, MetricDefinitions}
import org.apache.spark.sql.delta.{
  AdaptiveMetadataTableFeature,
  ConcurrentAMTCheckpointLandedException,
  ConcurrentDeleteReadException,
  ConcurrentWriteException,
  DeltaLog,
  DeltaMinorCompactionTestUtils,
  DeltaOperations,
  FullAMTWriteFailedWithConflict,
  TableFeature,
  WinningCommitSummary}
import org.apache.spark.sql.delta.actions.{AddFile, RemoveFile, SetTransaction, SidecarFile, SidecarType}
import org.apache.spark.sql.delta.concurrency.{PhaseLockingTestMixin, TransactionExecutionTestMixin}
import org.apache.spark.sql.delta.coordinatedcommits.{CatalogManagedCommitCoordinatorProvider, CatalogManagedTableUtils, PredictableUuidInMemoryCommitCoordinatorClient, TrackingCommitCoordinatorClient, TrackingInMemoryCommitCoordinatorBuilder}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.DeltaStatistics.{TIGHT_BOUNDS, TIGHT_STATS}
import org.apache.spark.sql.delta.util.{DeltaCommitFileProvider, FileNames, JsonUtils}
import org.apache.spark.sql.delta.util.DeltaTestBarrier
import io.delta.storage.LogStore
import io.delta.storage.commit.{CommitFailedException, CommitResponse, TableDescriptor, UpdatedActions}
import org.apache.hadoop.conf.Configuration

import org.apache.spark.SparkException
import org.apache.spark.sql.Row
import org.apache.spark.sql.SparkSession
import org.apache.spark.util.ThreadUtils

/**
 * Conflict-resolution behavior for AMT-backed tables.
 */
class AMTConflictResolutionSuite
  extends AMTCheckpointTestBase
  with PhaseLockingTestMixin
  with TransactionExecutionTestMixin
  with DeltaMinorCompactionTestUtils {

  import AMTConflictResolutionRoundMetrics._
  import BackRefRebaseMetrics._

  // The phase-locking tests pause a transaction mid-commit at a TestBarrier, then commit a
  // concurrent winner from the test thread. The commit lock (enabled by default here) is held for
  // the whole commit attempt, so the paused transaction would block that winner and deadlock the
  // interleaving; disable it for the whole suite.
  override protected def sparkConf =
    super.sparkConf
      .set(DeltaSQLConf.DELTA_COMMIT_LOCK_ENABLED.key, "false")
      // The phase-locking tests arm a DeltaTestBarrier, which requires this config.
      .set(DeltaSQLConf.TEST_BARRIER_ENABLED.key, "true")

  // A large interval keeps the checkpoint-interval maintenance hook from firing its own checkpoint
  // mid-test; every AMT write here is one the test drives explicitly.
  private val noAutoCheckpointInterval = 1000

  private def trackConflictResolutionRounds(
      f: => Unit): Seq[AMTConflictResolutionRoundMetrics] = {
    val metrics = Log4jUsageLogger.track(f)
      .filter(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
        e.tags.get("opType").contains(AMTUsageLogs.CONFLICT_RESOLUTION_ROUND))
      .map(e => JsonUtils.fromJson[AMTMetrics](e.blob))
      .filter(_.conflictResolutionMetrics.nonEmpty)
      .sortBy(_.roundId)
    assert(metrics.forall(m => m.txnId.nonEmpty && m.roundId > 0),
      s"conflict rounds must identify their transaction and positive round ID: $metrics")
    metrics.flatMap(_.conflictResolutionMetrics)
  }

  // Asserts the common conflict-round grid metrics for a run that produced exactly one conflict
  // round, and returns that round so a caller can assert anything not covered here.
  private def assertSingleAMTConflictRoundMetrics(
      rounds: Seq[AMTConflictResolutionRoundMetrics],
      expectedLosingCommitType: String,
      expectedTreeOutcome: String,
      expectedWinnerTreeSatisfiesRequirement: Option[Boolean],
      expectedLosingTreeType: Option[String] = None,
      expectedException: Option[Class[_ <: Throwable]] = None,
      numLogOnlyWinners: Int = 0,
      numIncrementalCheckpointWinners: Int = 0,
      numFullCheckpointWinners: Int = 0,
      allLogWinnersPreserveLosingTree: Option[Boolean] = None)
    : AMTConflictResolutionRoundMetrics = {
    assert(rounds.size == 1, s"expected exactly one AMT conflict round, got $rounds")
    val round = rounds.head
    assert(round.losingCommitType == expectedLosingCommitType)
    assert(round.losingTreeType == expectedLosingTreeType)
    assert(round.treeOutcome == expectedTreeOutcome)
    assert(round.winnerTreeSatisfiesRequirement ==
      expectedWinnerTreeSatisfiesRequirement)
    assert(round.exceptionThrown == expectedException.map(_.getSimpleName))
    assert(round.winningCommits.numLogOnly == numLogOnlyWinners)
    assert(round.winningCommits.numInlineIncremental == 0)
    assert(round.winningCommits.numIncrementalCheckpoints ==
      numIncrementalCheckpointWinners)
    assert(round.winningCommits.numFullCheckpoints == numFullCheckpointWinners)
    assert((round.winningCommits.numFullCheckpoints > 0) == (numFullCheckpointWinners > 0))
    assert(round.winningCommits.allLogWinnersPreserveLosingTree ==
      allLogWinnersPreserveLosingTree)
    round
  }

  /** A transaction body that commits an incremental OPTIMIZE CHECKPOINT (writes a new AMT tree). */
  private def optimizeCheckpointTxn(deltaLog: DeltaLog): () => Array[Row] = () => {
    commitCheckpoint(deltaLog, incremental = true)
    Array.empty
  }

  /** A transaction body that commits a full-rewrite OPTIMIZE CHECKPOINT (a brand-new AMT tree). */
  private def fullCheckpointTxn(deltaLog: DeltaLog): () => Array[Row] = () => {
    commitCheckpoint(deltaLog, incremental = false)
    Array.empty
  }

  /** A transaction body that appends `id` using the current inline-manifest threshold. */
  private def appendTxn(tableName: String, id: Int): () => Array[Row] = () => {
    spark.sql(s"INSERT INTO $tableName VALUES ($id)").collect()
  }

  /** A transaction body that appends `id` without writing an inline AMT. */
  private def logOnlyAppendTxn(tableName: String, id: Int): () => Array[Row] = () => {
    withInlineThreshold(Int.MaxValue) {
      appendTxn(tableName, id)()
    }
  }

  /** A transaction body that deletes `id` -- a non-blind commit. */
  private def deleteTxn(tableName: String, id: Int): () => Array[Row] = () => {
    spark.sql(s"DELETE FROM $tableName WHERE id = $id").collect()
  }

  /**
   * Creates an AMT table with a full checkpoint base and a few seeded files, then returns its
   * [[DeltaLog]].
   */
  private def setupAMTTable(
      tableName: String,
      amtFeature: TableFeature = amtTableFeature): DeltaLog = {
    createAMTTable(
      tableName, checkpointInterval = noAutoCheckpointInterval, amtFeature = amtFeature)
    val deltaLog = deltaLogForName(tableName)
    // Do a full checkpoint -- it is to make sure that incremental checkpoints can be done in tests.
    commitCheckpoint(deltaLog, incremental = false)
    appendRowsAsSeparateFiles(tableName, numFiles = 3, startId = 1)
    deltaLog
  }

  /**
   * Awaits `future`, asserting that a losing full maintenance checkpoint signaled a full-AMT
   * regenerate via [[FullAMTWriteFailedWithConflict]] (distinct from a deferred
   * [[ConcurrentWriteException]]). Used when the checkpoint is driven directly rather than through
   * `CheckpointHook`, so the signal surfaces to the caller instead of being retried.
   */
  private def assertRetrySignal(future: Future[Array[Row]]): Unit = {
    val ex = intercept[SparkException] {
      ThreadUtils.awaitResult(future, Duration.Inf)
    }
    val causes = Iterator
      .iterate[Throwable](ex)(t => if (t.getCause eq t) null else t.getCause)
      .takeWhile(_ != null)
      .take(50)
      .toList
    assert(causes.exists(_.isInstanceOf[FullAMTWriteFailedWithConflict]),
      s"expected a FullAMTWriteFailedWithConflict in the cause chain, got " +
        causes.map(_.getClass.getName).mkString(" -> "))
    assert(!causes.exists(_.isInstanceOf[ConcurrentWriteException]),
      "the regenerate signal must be distinct from a deferred ConcurrentWriteException.")
  }

  /**
   * Awaits `future`, asserting that a losing maintenance checkpoint signaled a clean skip via
   * [[ConcurrentAMTCheckpointLandedException]] (distinct from a deferred
   * [[ConcurrentWriteException]]). Used when the checkpoint is driven directly rather than through
   * the maintenance path, so the skip signal surfaces to the caller instead of being suppressed.
   */
  private def assertCleanSkipSignal(future: Future[Array[Row]]): Unit = {
    val ex = intercept[SparkException] {
      ThreadUtils.awaitResult(future, Duration.Inf)
    }
    val causes = Iterator
      .iterate[Throwable](ex)(t => if (t.getCause eq t) null else t.getCause)
      .takeWhile(_ != null)
      .take(50)
      .toList
    assert(causes.exists(_.isInstanceOf[ConcurrentAMTCheckpointLandedException]),
      s"expected a ConcurrentAMTCheckpointLandedException in the cause chain, got " +
        causes.map(_.getClass.getName).mkString(" -> "))
    assert(!causes.exists(_.isInstanceOf[ConcurrentWriteException]),
      "the clean-skip signal must be distinct from a deferred ConcurrentWriteException.")
  }

  // A losing OPTIMIZE checkpoint -- whether its first attempt wrote a full or an incremental
  // tree -- that loses its target version to a single base-preserving log-only winner recommits
  // its already-written tree as-is at the next version instead of folding the winner in or redoing
  // the rewrite. The winner survives and the reused tree keeps its full/incremental flag.
  for ((label, losingCheckpointTxn, reusedTreeIsIncremental) <- Seq(
      ("full", fullCheckpointTxn _, false),
      ("incremental", optimizeCheckpointTxn _, true))) {
    test(s"one Log Commit vs a losing $label OPTIMIZE checkpoint - reuses base") {
      withTable(s"amt_conflict_${label}_ckpt_one_log_reuse") {
        val name = s"amt_conflict_${label}_ckpt_one_log_reuse"
        val deltaLog = setupAMTTable(name)
        val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

        // A is a losing OPTIMIZE checkpoint describing the read snapshot; B is a plain append that
        // wins A's target version and only adds brand-new files (defaultRowCommitVersion past A's
        // read version), so A's tree stays exact and is recommitted as-is.
        val rounds = trackConflictResolutionRounds {
          val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
            losingCheckpointTxn(deltaLog),
            appendTxn(name, id = 100))
          ThreadUtils.awaitResult(futureB, Duration.Inf)
          ThreadUtils.awaitResult(futureA, Duration.Inf)
        }
        assertSingleAMTConflictRoundMetrics(
          rounds,
          expectedLosingCommitType =
            if (reusedTreeIsIncremental) INCREMENTAL_CHECKPOINT else FULL_CHECKPOINT,
          expectedLosingTreeType =
            Some(if (reusedTreeIsIncremental) INCREMENTAL_TREE else FULL_TREE),
          expectedTreeOutcome = REUSED_LOSING_TREE,
          expectedWinnerTreeSatisfiesRequirement = None,
          numLogOnlyWinners = 1,
          allLogWinnersPreserveLosingTree = Some(true))

        // B survives and A reused its base: the live set reconstructs through A's reused tree plus
        // B's log delta. The reused checkpoint is A's first-attempt tree recommitted as-is, so its
        // incremental flag matches the first attempt (full or incremental).
        val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
        assert(liveIdsAfter == liveIdsBefore + 100,
          s"B's append must survive A's base reuse; before=$liveIdsBefore after=$liveIdsAfter")
        val latest = deltaLog.update()
        val checkpoint = checkpointAt(deltaLog, latest.version).getOrElse(
          fail("A's rebased commit must carry an AMT checkpoint."))
        assert(checkpoint.contentRoot.isIncremental.contains(reusedTreeIsIncremental),
          s"a base-preserving winner must let A recommit its $label base as-is.")
        assert(amtProvider(latest).isDefined, "the table must remain AMT-backed after the reuse.")
      }
    }
  }

  // A losing OPTIMIZE checkpoint -- whether its first attempt wrote a full or an incremental
  // tree -- that loses its target version to two base-preserving log-only winners recommits its
  // already-written tree as-is across the whole conflicted range: both winners survive and a
  // second base-preserving log winner does not drop it to a ConcurrentWriteException.
  for ((label, losingCheckpointTxn, reusedTreeIsIncremental) <- Seq(
      ("full", fullCheckpointTxn _, false),
      ("incremental", optimizeCheckpointTxn _, true))) {
    test(s"two Log Commits vs a losing $label OPTIMIZE checkpoint - reuses base") {
      withTable(s"amt_conflict_${label}_ckpt_two_log_reuse") {
        val name = s"amt_conflict_${label}_ckpt_two_log_reuse"
        val deltaLog = setupAMTTable(name)
        val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

        // A is a losing OPTIMIZE checkpoint describing the read snapshot; B and C are plain appends
        // that both win versions ahead of A. Both winners only add brand-new files (their
        // defaultRowCommitVersion postdates A's read version), so A's tree stays exact and it is
        // recommitted as-is across both winners.
        val rounds = trackConflictResolutionRounds {
          val (futureA, futureB, futureC) = runTxnsWithOrder__A_Start__B__C__A_End(
            losingCheckpointTxn(deltaLog),
            appendTxn(name, id = 100),
            appendTxn(name, id = 200))
          ThreadUtils.awaitResult(futureB, Duration.Inf)
          ThreadUtils.awaitResult(futureC, Duration.Inf)
          ThreadUtils.awaitResult(futureA, Duration.Inf)
        }
        assertSingleAMTConflictRoundMetrics(
          rounds,
          expectedLosingCommitType =
            if (reusedTreeIsIncremental) INCREMENTAL_CHECKPOINT else FULL_CHECKPOINT,
          expectedLosingTreeType =
            Some(if (reusedTreeIsIncremental) INCREMENTAL_TREE else FULL_TREE),
          expectedTreeOutcome = REUSED_LOSING_TREE,
          expectedWinnerTreeSatisfiesRequirement = None,
          numLogOnlyWinners = 2,
          allLogWinnersPreserveLosingTree = Some(true))

        // All commits survive: the live set reconstructs through A's reused tree plus B's and C's
        // log deltas. The reused checkpoint is A's first-attempt tree recommitted as-is, so its
        // incremental flag matches the first attempt (full or incremental).
        val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
        assert(liveIdsAfter == liveIdsBefore ++ Set(100, 200),
          s"all commits must survive A's base reuse; before=$liveIdsBefore after=$liveIdsAfter")
        val latest = deltaLog.update()
        val checkpoint = checkpointAt(deltaLog, latest.version).getOrElse(
          fail("A's rebased commit must carry an AMT checkpoint."))
        assert(checkpoint.contentRoot.isIncremental.contains(reusedTreeIsIncremental),
          s"a base-preserving winner must let A recommit its $label base as-is.")
        assert(amtProvider(latest).isDefined, "the table must remain AMT-backed after the reuse.")
      }
    }
  }

  test("Winning Commit [Log Commit] vs Losing commit [inline-incremental commit] - Success") {
    withTable("amt_conflict_inline_rebase") {
      val name = "amt_conflict_inline_rebase"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // Threshold 6: A's 10-file insert inlines its AMT tree, while B's single-file append (a
      // couple of actions) stays log-only. So A is a tree writer losing to a log-only winner -- it
      // must rebase and rebuild its tree with B folded into the incremental window rather than
      // hard-failing. Capture A's per-attempt AMT write metrics to inspect the window growth.
      val perAttempt = trackIncrementalAMTWriteMetricsPerAttempt {
        withInlineThreshold(6) {
          val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
            () => { appendRowsAsSeparateFiles(name, numFiles = 10, startId = 100); Array.empty },
            appendTxn(name, id = 200))
          ThreadUtils.awaitResult(futureB, Duration.Inf)
          ThreadUtils.awaitResult(futureA, Duration.Inf)
        }
      }

      // Reading the live set back goes through A's rebased inline tree, so a correct id set proves
      // the tree folded the winning append.
      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore ++ (100 to 109).toSet ++ Set(200),
        s"both commits must survive the rebase; before=$liveIdsBefore after=$liveIdsAfter")
      // A's commit rode an inline AMT checkpoint, confirming it took the tree-writing rebase path.
      val latest = deltaLog.update()
      assert(checkpointAt(deltaLog, latest.version).isDefined,
        "the rebased inline commit must carry an AMT checkpoint at its version.")
      assert(amtProvider(latest).isDefined, "the table must remain AMT-backed after the rebase.")

      // A materialized its tree exactly twice -- once on its first attempt and once on the rebase
      // -- and the rebase's incremental window folds in exactly one extra commit, the winning
      // append, so its numIntermediateCommits is precisely one more than the first attempt's.
      val numIntermediateCommits = perAttempt.map(_.numIntermediateCommits)
      assert(numIntermediateCommits.size == 2,
        s"A must materialize exactly twice (first attempt + rebase); got $numIntermediateCommits")
      assert(numIntermediateCommits(1) == numIntermediateCommits(0) + 1,
        "the rebase must fold exactly one more intermediate commit (the winning append) than the " +
          s"first attempt; got $numIntermediateCommits")
    }
  }

  test("Winning Commit [Incremental checkpoint commit] vs Losing commit " +
    "[inline-incremental commit] - Success") {
    withTable("amt_conflict_inline_vs_tree_winner") {
      val name = "amt_conflict_inline_vs_tree_winner"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A's 10-file insert inlines a tree; B installs a new tree (OPTIMIZE CHECKPOINT) and wins A's
      // target version. A must re-seat its incremental write onto B's tree and rebuild its own tree
      // on top (re-deriving back references if B's leaf set moved), rather than hard-failing.
      withInlineThreshold(6) {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          () => { appendRowsAsSeparateFiles(name, numFiles = 10, startId = 100); Array.empty },
          optimizeCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        ThreadUtils.awaitResult(futureA, Duration.Inf)
      }

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore ++ (100 to 109).toSet,
        s"A's files must survive the rebase onto the winner's tree; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      // A's rebased commit rode an inline AMT checkpoint built on the winner's tree.
      val latest = deltaLog.update()
      assert(checkpointAt(deltaLog, latest.version).isDefined,
        "the rebased inline commit must carry an AMT checkpoint at its version.")
      assert(amtProvider(latest).isDefined, "the table must remain AMT-backed after the rebase.")
    }
  }

  test("Winning Commit [log commit] vs Losing commit [log commit] - SUCCESS") {
    withTable("amt_conflict_log_vs_log") {
      val name = "amt_conflict_log_vs_log"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // Both A and B are plain appends of distinct rows: neither writes a tree and blind appends do
      // not logically conflict, so A must rebase past B and commit.
      val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
        appendTxn(name, id = 100),
        appendTxn(name, id = 200))

      // Neither future may fail: B wins its version and A rebases onto it.
      ThreadUtils.awaitResult(futureB, Duration.Inf)
      ThreadUtils.awaitResult(futureA, Duration.Inf)

      // Neither commit writes a tree, so the base AMT is unchanged. Reading the live set back
      // still goes through it, and a correct id set proves A rebased its log actions past B.
      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore ++ Set(100, 200),
        s"both appends must survive the rebase; before=$liveIdsBefore after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the rebase.")
    }
  }

  test("Winning Commit [Incremental checkpoint commit] vs Losing commit [log commit] - " +
    "Success") {
    withTable("amt_conflict_log_vs_tree_winner") {
      val name = "amt_conflict_log_vs_tree_winner"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A is a non-blind DELETE (it removes id 1's file); B installs a new tree (OPTIMIZE
      // CHECKPOINT) and wins A's target version. A must rebase past the new tree -- re-deriving its
      // RemoveFile's back reference against it when the tree's leaf set moved -- rather than
      // hard-failing.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          deleteTxn(name, id = 1),
          optimizeCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        ThreadUtils.awaitResult(futureA, Duration.Inf)
      }
      val round = assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = LOG_ONLY,
        expectedTreeOutcome = NO_TREE_REBASE,
        expectedWinnerTreeSatisfiesRequirement = None,
        numIncrementalCheckpointWinners = 1)

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore - 1,
        s"A's delete must survive the rebase onto the winner's tree; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the rebase.")
      // The rebase really ran: one round re-derived A's RemoveFile back reference against B's tree.
      assert(round.backRefRebaseMetrics.numActionsRegeneratingBackref.exists(_ >= 1),
        s"A must record one back-ref rebase that re-derived its RemoveFile; got $round")
    }
  }

  test("Winning Commit [Full checkpoint commit] vs Losing commit [log commit] - Success") {
    withTable("amt_conflict_log_vs_full_tree_winner") {
      val name = "amt_conflict_log_vs_full_tree_winner"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A is a non-blind DELETE (it removes id 1's file); B installs a brand-new FULL-rewrite tree
      // (OPTIMIZE CHECKPOINT, incremental = false) and wins A's target version. A full rewrite
      // moves every leaf position, so A's RemoveFile back reference is re-derived from scratch
      // against B's tree before A commits, rather than hard-failing.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          deleteTxn(name, id = 1),
          fullCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        ThreadUtils.awaitResult(futureA, Duration.Inf)
      }
      val round = assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = LOG_ONLY,
        expectedTreeOutcome = NO_TREE_REBASE,
        expectedWinnerTreeSatisfiesRequirement = None,
        numFullCheckpointWinners = 1)

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore - 1,
        s"A's delete must survive the rebase onto the full-rewrite winner's tree; " +
          s"before=$liveIdsBefore after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the rebase.")
      // The rebase really ran: the full rewrite forced A's RemoveFile back reference to be
      // re-derived against B's tree.
      assert(round.backRefRebaseMetrics.numActionsRegeneratingBackref.exists(_ >= 1),
        s"A must record one back-ref rebase that re-derived its RemoveFile; got $round")
    }
  }

  /** Runs `deltaLog.checkpoint`, the call that CheckpointHook makes. */
  private def hookCheckpoint(
      deltaLog: DeltaLog,
      tableName: String,
      triggerMode: AMTTriggerMode): Unit =
    deltaLog.checkpoint(deltaLog.update(), Some(catalogTableFor(tableName)), Some(triggerMode))

  private def sortedIds(tableName: String): Seq[Int] =
    spark.table(tableName).select("id").collect().map(_.getInt(0)).toSeq.sorted

  /** Creates a leaf-packed table whose v3 is an inline tree that describes v3. */
  private def setupInlineTreeAtV3(tableName: String, rowsPerFile: Int): DeltaLog = {
    createAMTTable(tableName, checkpointInterval = noAutoCheckpointInterval)
    val deltaLog = deltaLogForName(tableName)
    appendRowsAsSeparateFiles(tableName, numFiles = leafPackedFiles, rowsPerFile = rowsPerFile)
    hookCheckpoint(deltaLog, tableName, AMTTriggerMode.CheckpointIntervalFull)
    withInline {
      sql(s"INSERT INTO $tableName VALUES (100000)")
    }
    assert(checkpointAt(deltaLog, 3L).map(_.version).contains(3L),
      "precondition: v3 carries an inline tree that describes v3")
    deltaLog
  }

  for ((rowsPerFile, deleteKind) <- Seq(1 -> "file removal", 2 -> "deletion vector")) {
    test("Winning Commit [Full checkpoint of the version the loser read] vs Losing commit " +
        s"[$deleteKind DELETE that read an inline tree] - the delete survives the next tree") {
      val name = s"amt_conflict_delete_vs_full_rewrite_of_read_version_$rowsPerFile"
      withSQLConf(leafPackingConfs: _*) {
        withTable(name) {
          val deltaLog = setupInlineTreeAtV3(name, rowsPerFile)
          val expectedIds = sortedIds(name).filterNot(_ == 0)

          // A reads v3 and stamps its back reference against the inline tree. B is the full
          // rewrite that CheckpointHook runs after an inline commit on the full-rewrite cadence.
          // B's new leaves also describe v3, so A must see B's tree by its root.
          val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
            deleteTxn(name, id = 0),
            () => {
              hookCheckpoint(deltaLog, name, AMTTriggerMode.CheckpointIntervalFull)
              Array.empty
            })
          ThreadUtils.awaitResult(futureB, Duration.Inf)
          ThreadUtils.awaitResult(futureA, Duration.Inf)
          assert(checkpointAt(deltaLog, 4L).map(_.version).contains(3L),
            "precondition: the full rewrite at v4 also describes v3")
          assert(sortedIds(name) == expectedIds, "precondition: the DELETE applied")

          // A new cluster builds the next tree on the full rewrite. Outside tests a checksum
          // mismatch only logs, so readers see the state that this tree describes.
          withSQLConf(DeltaSQLConf.DELTA_CHECKSUM_MISMATCH_IS_FATAL.key -> "false") {
            DeltaLog.clearCache()
            hookCheckpoint(
              deltaLogForName(name), name, AMTTriggerMode.CheckpointIntervalIncremental)
            DeltaLog.clearCache()
            assert(checkpointAt(deltaLogForName(name), 6L).isDefined,
              "precondition: the next tree committed at v6")
            val ids = sortedIds(name)
            assert(ids == expectedIds,
              s"rows changed after the next tree: extra=${ids.diff(expectedIds)} " +
                s"missing=${expectedIds.diff(ids)}")
          }
        }
      }
    }
  }

  test("Winning Commits [Full checkpoint of the version the loser read, then a DELETE] vs " +
      "Losing commit [inline-incremental commit] - the inline tree keeps the delete") {
    val name = "amt_conflict_inline_vs_full_rewrite_of_read_version"
    withSQLConf(leafPackingConfs ++
        Seq(DeltaSQLConf.DELTA_CHECKSUM_MISMATCH_IS_FATAL.key -> "false"): _*) {
      withTable(name) {
        val deltaLog = setupInlineTreeAtV3(name, rowsPerFile = 1)
        val expectedIds = (sortedIds(name).filterNot(_ == 0) :+ 100001).sorted

        // A is an inline append that reads v3. Before A commits, a full rewrite of v3 commits v4
        // and a log-only DELETE stamped against that rewrite commits v5. A must build its tree on
        // the full rewrite, which has the same content version as the tree A read.
        val Seq(futureA) = runFunctionsWithOrderingFromObserver(Seq(
            () => withInline { sql(s"INSERT INTO $name VALUES (100001)").collect() })) {
          case observerA :: Nil =>
            unblockUntilPreCommit(observerA)
            waitForPrecommit(observerA)
            hookCheckpoint(deltaLog, name, AMTTriggerMode.CheckpointIntervalFull)
            withInlineThreshold(Int.MaxValue) { deleteTxn(name, id = 0)() }
            unblockCommit(observerA)
            waitForCommit(observerA)
        }
        ThreadUtils.awaitResult(futureA, Duration.Inf)
        assert(checkpointAt(deltaLog, 6L).isDefined, "precondition: A committed an inline tree")
        DeltaLog.clearCache()
        val ids = sortedIds(name)
        assert(ids == expectedIds,
          s"rows changed after A's inline tree: extra=${ids.diff(expectedIds)} " +
            s"missing=${expectedIds.diff(ids)}")
      }
    }
  }

  test("Winning Commit [Full checkpoint of the version the loser read] vs Losing commit " +
      "[incremental checkpoint that read an inline tree] - SKIP") {
    val name = "amt_conflict_incr_ckpt_vs_full_rewrite_of_read_version"
    withSQLConf(leafPackingConfs: _*) {
      withTable(name) {
        val deltaLog = setupInlineTreeAtV3(name, rowsPerFile = 1)
        val idsBefore = sortedIds(name)

        // A is an incremental OPTIMIZE CHECKPOINT that reads v3. B is a full rewrite of v3, so
        // B's tree has the read tree's content version but a newer manifest commit version.
        val rounds = trackConflictResolutionRounds {
          val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
            optimizeCheckpointTxn(deltaLog),
            fullCheckpointTxn(deltaLog))
          ThreadUtils.awaitResult(futureB, Duration.Inf)
          assertCleanSkipSignal(futureA)
        }
        assert(checkpointAt(deltaLog, 4L).map(_.version).contains(3L),
          "precondition: the full rewrite at v4 also describes v3")
        assertSingleAMTConflictRoundMetrics(
          rounds,
          expectedLosingCommitType = INCREMENTAL_CHECKPOINT,
          expectedLosingTreeType = Some(INCREMENTAL_TREE),
          expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
          expectedWinnerTreeSatisfiesRequirement = Some(true),
          expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
          numFullCheckpointWinners = 1)
        assert(sortedIds(name) == idsBefore)
      }
    }
  }

  test("Winning Commit [Full checkpoint commit] vs Losing commit " +
    "[inline-incremental commit] - Success") {
    withTable("amt_conflict_inline_vs_full_tree_winner") {
      val name = "amt_conflict_inline_vs_full_tree_winner"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A's 10-file insert inlines a tree; B installs a brand-new FULL-rewrite tree and wins A's
      // target version. A must re-seat its incremental write onto B's full tree and rebuild its
      // own tree on top, re-deriving all its back references, rather than hard-failing.
      withInlineThreshold(6) {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          () => { appendRowsAsSeparateFiles(name, numFiles = 10, startId = 100); Array.empty },
          fullCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        ThreadUtils.awaitResult(futureA, Duration.Inf)
      }

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore ++ (100 to 109).toSet,
        s"A's files must survive the rebase onto the full-rewrite winner's tree; " +
          s"before=$liveIdsBefore after=$liveIdsAfter")
      val latest = deltaLog.update()
      assert(checkpointAt(deltaLog, latest.version).isDefined,
        "the rebased inline commit must carry an AMT checkpoint at its version.")
      assert(amtProvider(latest).isDefined, "the table must remain AMT-backed after the rebase.")
    }
  }

  test("Winning Commit [Full checkpoint commit] vs Losing commit " +
    "[incremental checkpoint commit] - SKIP") {
    withTable("amt_conflict_incr_ckpt_vs_full_winner") {
      val name = "amt_conflict_incr_ckpt_vs_full_winner"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A is an incremental OPTIMIZE checkpoint; B installs a brand-new full AMT tree and wins A's
      // target version. B's tree supersedes A's, so the losing incremental checkpoint is redundant
      // and cleanly skips (ConcurrentAMTCheckpointLandedException) rather than hard-failing. A is a
      // direct checkpoint commit, so the skip signal surfaces to the caller.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          optimizeCheckpointTxn(deltaLog),
          fullCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        assertCleanSkipSignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = INCREMENTAL_CHECKPOINT,
        expectedLosingTreeType = Some(INCREMENTAL_TREE),
        expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
        expectedWinnerTreeSatisfiesRequirement = Some(true),
        expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
        numFullCheckpointWinners = 1)

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore,
        s"the skipped checkpoint must not change the live set; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the winner's checkpoint.")
    }
  }

  test("Winning Commit [Incremental checkpoint commit] vs Losing commit " +
    "[incremental checkpoint commit] - SKIP") {
    withTable("amt_conflict_incr_ckpt_skips") {
      val name = "amt_conflict_incr_ckpt_skips"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A and B are both incremental OPTIMIZE checkpoints. B wins A's target version and installs a
      // new tree, so A's checkpoint is redundant: the writer signals a clean skip
      // (ConcurrentAMTCheckpointLandedException) rather than deferring. A is a direct checkpoint
      // commit, so that skip signal surfaces to the caller.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          optimizeCheckpointTxn(deltaLog),
          optimizeCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        assertCleanSkipSignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = INCREMENTAL_CHECKPOINT,
        expectedLosingTreeType = Some(INCREMENTAL_TREE),
        expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
        expectedWinnerTreeSatisfiesRequirement = Some(true),
        expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
        numIncrementalCheckpointWinners = 1)

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore,
        s"the skipped checkpoint must not change the live set; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the winner's checkpoint.")
    }
  }

  test("Winning Commit [Full checkpoint commit] vs Losing commit " +
    "[full checkpoint commit] - SKIP") {
    withTable("amt_conflict_full_ckpt_skips") {
      val name = "amt_conflict_full_ckpt_skips"
      val deltaLog = setupAMTTable(name)

      // A and B are both full OPTIMIZE checkpoints. B wins A's target version and installs a
      // full-rewrite tree that already provides an up-to-date AMT, so A's full checkpoint is
      // redundant and cleanly skips (as opposed to the full-vs-incremental-winner case, which
      // defers). A is a direct checkpoint commit, so the skip signal surfaces to the caller.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          fullCheckpointTxn(deltaLog),
          fullCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        assertCleanSkipSignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
        expectedWinnerTreeSatisfiesRequirement = Some(true),
        expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
        numFullCheckpointWinners = 1)
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the winner's checkpoint.")
    }
  }

  test("Winning Commit [Incremental checkpoint commit] vs Losing commit " +
    "[full checkpoint commit] - regenerate") {
    withTable("amt_conflict_full_ckpt_regenerates_vs_incr_winner") {
      val name = "amt_conflict_full_ckpt_regenerates_vs_incr_winner"
      val deltaLog = setupAMTTable(name)

      // A is a full OPTIMIZE checkpoint; B installs an incremental tree and wins A's target
      // version. B's incremental tree neither satisfies A's requested full AMT nor serves as a full
      // base to fold onto, so A signals a full-AMT regenerate (FullAMTWriteFailedWithConflict) for
      // the maintenance path to refresh and retry -- distinct from a clean skip. A is a direct
      // checkpoint commit, so the signal surfaces to the caller.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          fullCheckpointTxn(deltaLog),
          optimizeCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        assertRetrySignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = RETRY_VIA_NEW_TXN,
        expectedWinnerTreeSatisfiesRequirement = Some(false),
        expectedException = Some(classOf[FullAMTWriteFailedWithConflict]),
        numIncrementalCheckpointWinners = 1)
    }
  }

  test("Winning Commits [Full checkpoint then Incremental checkpoint] vs Losing commit " +
    "[full checkpoint commit] - SKIP") {
    withTable("amt_conflict_full_ckpt_skips_full_then_incr_winners") {
      val name = "amt_conflict_full_ckpt_skips_full_then_incr_winners"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A is a full OPTIMIZE checkpoint. Two winners land ahead of it in one conflicted range: B
      // installs a full-rewrite tree, then C folds an incremental tree on top of B. The latest
      // installed tree is therefore incremental, but a full rewrite (B) already happened in A's
      // conflicted range, so A's periodic full-rewrite intent is satisfied and it cleanly skips
      // (ConcurrentAMTCheckpointLandedException) rather than regenerating. Deciding this off only
      // the latest installed tree (C's incremental) would wrongly signal a full-AMT regenerate.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB, futureC) = runTxnsWithOrder__A_Start__B__C__A_End(
          fullCheckpointTxn(deltaLog),
          fullCheckpointTxn(deltaLog),
          optimizeCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        ThreadUtils.awaitResult(futureC, Duration.Inf)
        assertCleanSkipSignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
        expectedWinnerTreeSatisfiesRequirement = Some(true),
        expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
        numIncrementalCheckpointWinners = 1,
        numFullCheckpointWinners = 1)

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore,
        s"the skipped checkpoint must not change the live set; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the winners' checkpoints.")
    }
  }

  test("Winning Commits [Incremental checkpoint then Full checkpoint] vs Losing commit " +
    "[full checkpoint commit] - SKIP") {
    withTable("amt_conflict_full_ckpt_skips_incr_then_full_winners") {
      val name = "amt_conflict_full_ckpt_skips_incr_then_full_winners"
      val deltaLog = setupAMTTable(name)
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // The mirror of the previous case: A is a full OPTIMIZE checkpoint and two winners land ahead
      // of it in one conflicted range, but now B folds an incremental tree first and C then writes
      // a full-rewrite tree last. A full rewrite (C) still happened in A's conflicted range, so A's
      // periodic full-rewrite intent is satisfied and it cleanly skips regardless of the earlier
      // incremental winner. Here the full winner is also the latest installed tree, so the skip
      // decision holds whether the full rewrite is the earliest or the latest winner in the range.
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB, futureC) = runTxnsWithOrder__A_Start__B__C__A_End(
          fullCheckpointTxn(deltaLog),
          optimizeCheckpointTxn(deltaLog),
          fullCheckpointTxn(deltaLog))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        ThreadUtils.awaitResult(futureC, Duration.Inf)
        assertCleanSkipSignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
        expectedWinnerTreeSatisfiesRequirement = Some(true),
        expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
        numIncrementalCheckpointWinners = 1,
        numFullCheckpointWinners = 1)

      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore,
        s"the skipped checkpoint must not change the live set; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the winners' checkpoints.")
    }
  }

  test("a full OPTIMIZE checkpoint signals a regenerate past a non-base-preserving winner") {
    withTable("amt_conflict_full_ckpt_regenerate") {
      val name = "amt_conflict_full_ckpt_regenerate"
      // setupAMTTable seeds ids 1..3 as separate files before A reads, so their
      // defaultRowCommitVersion predates A's read version (the full base A rewrote).
      val deltaLog = setupAMTTable(name)

      // A is a full OPTIMIZE checkpoint. B deletes id = 1, rewriting a file that predates A's base
      // (its defaultRowCommitVersion < the base version), so B is NOT base-preserving: A cannot
      // recommit the base as-is and signals a full-AMT regenerate (FullAMTWriteFailedWithConflict).
      // A is driven as a direct checkpoint commit here, so that signal surfaces to the caller
      // (folding the winner into the reused base is Part 4.5; CheckpointHook's refresh-and-retry is
      // covered below).
      val rounds = trackConflictResolutionRounds {
        val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
          fullCheckpointTxn(deltaLog),
          deleteTxn(name, id = 1))
        ThreadUtils.awaitResult(futureB, Duration.Inf)
        assertRetrySignal(futureA)
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = RETRY_VIA_NEW_TXN,
        expectedWinnerTreeSatisfiesRequirement = None,
        expectedException = Some(classOf[FullAMTWriteFailedWithConflict]),
        numLogOnlyWinners = 1,
        allLogWinnersPreserveLosingTree = Some(false))
      assert(amtProvider(deltaLog.update()).isDefined,
        "the table must remain AMT-backed after the winner's commit.")
    }
  }

  test("Winning Commit [inline manifest commit, file actions only in its tree] vs Losing commit " +
      "[reads the whole table] - ConcurrentDeleteReadException") {
    val name = "amt_conflict_tree_only_winner"
    withConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true") {
      withTable(name) {
        val deltaLog = setupAMTTable(name)
        val losingTxn = deltaLog.startTransaction(Some(catalogTableFor(name)))
        losingTxn.filterFiles()
        val newFiles = losingTxn.writeFiles(spark.range(1).selectExpr("CAST(100 AS INT) AS id"))
        val winningVersion = deltaLog.update().version + 1
        withInline { sql(s"DELETE FROM $name WHERE id = 1") }
        assert(checkpointAt(deltaLog, winningVersion).isDefined)
        stripInlineAddAndRemoveActions(deltaLog, winningVersion)
        intercept[ConcurrentDeleteReadException] {
          losingTxn.commit(newFiles, DeltaOperations.ManualUpdate)
        }
      }
    }
  }

  test("a winning inline manifest commit's summary reads its file actions from its tree") {
    val name = "amt_conflict_tree_only_winner_summary"
    withConf(DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true") {
      withTable(name) {
        val deltaLog = setupAMTTable(name)
        val version = deltaLog.update().version + 1
        withInline { sql(s"UPDATE $name SET id = 10 WHERE id = 1") }
        val committed = actionsAt(deltaLog, version)
        val committedRemoves = committed.collect { case r: RemoveFile => r.path }.sorted
        val committedAdds = committed.collect { case a: AddFile => a.path }.sorted
        assert(committedRemoves.nonEmpty && committedAdds.nonEmpty)
        stripInlineAddAndRemoveActions(deltaLog, version)
        val commitPath =
          DeltaCommitFileProvider(deltaLog.unsafeVolatileSnapshot).deltaFile(version)
        val commitFile =
          commitPath.getFileSystem(deltaLog.newDeltaHadoopConf()).getFileStatus(commitPath)
        val summary = WinningCommitSummary.createFromFileStatus(deltaLog, commitFile)
        assert(summary.removedFiles.map(_.path).sorted === committedRemoves)
        assert(summary.addedFiles.map(_.path).sorted === committedAdds)
      }
    }
  }

  test("an idempotent retry of an inline manifest commit passes the prepared actions check") {
    // The coordinator commits the inline manifest commit but reports a retryable conflict, so
    // the retry finds this transaction's own commit, whose file actions are read from its tree.
    val lostAckVersion = new AtomicLong(-1L)
    val coordinator = new PredictableUuidInMemoryCommitCoordinatorClient(
        batchSize = catalogOwnedCoordinatorBackfillBatchSize.get) {
      override def commit(
          logStore: LogStore,
          hadoopConf: Configuration,
          tableDesc: TableDescriptor,
          commitVersion: Long,
          actions: java.util.Iterator[String],
          updatedActions: UpdatedActions): CommitResponse = {
        val response =
          super.commit(logStore, hadoopConf, tableDesc, commitVersion, actions, updatedActions)
        if (lostAckVersion.compareAndSet(commitVersion, -1L)) {
          throw new CommitFailedException(true, true, "Lost commit response")
        }
        response
      }
    }
    CatalogManagedCommitCoordinatorProvider.clearBuilders()
    CatalogManagedCommitCoordinatorProvider.registerBuilder(
      CatalogManagedTableUtils.DEFAULT_CATALOG_NAME_FOR_TESTING,
      TrackingInMemoryCommitCoordinatorBuilder(
        batchSize = catalogOwnedCoordinatorBackfillBatchSize.get,
        defaultCommitCoordinatorClientOpt = Some(new TrackingCommitCoordinatorClient(coordinator))))
    val name = "amt_conflict_idempotent_inline_retry"
    withConf(
        DeltaSQLConf.AMT_SINGLE_COMMIT_READ_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_COMMIT_IDEMPOTENCY_CHECK_ENABLED.key -> "true",
        DeltaSQLConf.DELTA_COMMIT_IDEMPOTENCY_CHECK_VALIDATE_PREPARED_ACTIONS_ENABLED.key ->
          "true") {
      withTable(name) {
        val deltaLog = setupAMTTable(name)
        val version = deltaLog.update().version + 1
        lostAckVersion.set(version)
        val events = Log4jUsageLogger.track {
          withInline { sql(s"UPDATE $name SET id = 10 WHERE id = 1") }
        }
        assert(lostAckVersion.get == -1L, "The coordinator did not drop the commit response.")
        assert(events.count(e => e.metric == MetricDefinitions.EVENT_TAHOE.name &&
          e.tags.get("opType").contains("delta.commit.idempotentSelfCommitDetected")) == 1)
        assert(checkpointAt(deltaLog, version).isDefined)
        assert(deltaLog.update().version == version)
        checkAnswer(spark.table(name), Seq(Row(2), Row(3), Row(10)))
      }
    }
  }


  private def runTwoTreeRoundsReuseRegenerate(loserInlinesTree: Boolean): Unit = {
    val tableSuffix = if (loserInlinesTree) "inline" else "log"
    withTable(s"amt_conflict_two_tree_rounds_$tableSuffix") {
      val name = s"amt_conflict_two_tree_rounds_$tableSuffix"
      // Seed a MIXED tree so a rebase can both reuse and regenerate back references: a full
      // checkpoint packs whole leaves, then an incremental checkpoint promotes two files into the
      // root (root-resident, no back reference). A trailing log insert is left pending so round 1's
      // incremental winner has a new file to fold.
      createAMTTable(name, checkpointInterval = noAutoCheckpointInterval)
      val deltaLog = deltaLogForName(name)
      val firstRootId = leafPackedFiles + 1
      val trailingId = firstRootId + 2
      withSQLConf(leafPackingConfs: _*) {
        appendRowsAsSeparateFiles(
          name,
          numFiles = leafPackedFiles,
          startId = 1)
        commitCheckpoint(deltaLog, incremental = false)
        val fullCheckpointProvider = amtProvider(deltaLog.update()).get
        assertLeafCount(fullCheckpointProvider.leaves)
        appendRowsAsSeparateFiles(
          name,
          numFiles = 2,
          startId = firstRootId)
        commitCheckpoint(deltaLog, incremental = true)
        val incrementalCheckpointProvider = amtProvider(deltaLog.update()).get
        val fullLeafLocations = fullCheckpointProvider.leaves.map(_.location).toSet
        val incrementalLeafLocations = incrementalCheckpointProvider.leaves.map(_.location).toSet
        assert(incrementalLeafLocations == fullLeafLocations,
          s"expected the incremental checkpoint to preserve the full checkpoint leaves; " +
            s"fullLeaves=${fullCheckpointProvider.leaves} " +
            s"incrementalLeaves=${incrementalCheckpointProvider.leaves}")
        appendRowsAsSeparateFiles(
          name,
          numFiles = 1,
          startId = trailingId)
      }
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // A (a non-blind DELETE) removes id 2 (leaf-resident) and one root-resident file, then loses
      // two tree-installing rounds. Round 1's winner B is an incremental checkpoint that leaves the
      // leaves untouched, so A reuses id 2's still-valid leaf back reference and regenerates only
      // the root-resident file's one. Round 2's winner C is a FULL rewrite that moves every leaf,
      // so A regenerates BOTH. A TestBarrier pauses A right after round 1 so C can win A's rebased
      // target version and force the second round.
      val deleteLoser =
        () => spark.sql(s"DELETE FROM $name WHERE id IN (2, $firstRootId)").collect()
      val label = AMTWriterManager.REBASE_BACK_REFERENCES_TEST_BARRIER
      // A low inline threshold forces A's DELETE to inline its own tree instead of staying
      // log-only, so a log and an inline-AMT losing commit both exercise the same back-ref rebase.
      def maybeInline[T](body: => T): T =
        if (loserInlinesTree) withInlineThreshold(1)(body) else body
      val rounds = maybeInline {
        trackConflictResolutionRounds {
          val Seq(futureA) =
            runFunctionsWithOrderingFromObserver(Seq(deleteLoser)) {
              case observerA :: Nil =>
                // A reads the table, then is held before it commits.
                unblockUntilPreCommit(observerA)
                waitForPrecommit(observerA)
                // B installs a new tree (incremental OPTIMIZE checkpoint) and wins A's version.
                commitCheckpoint(deltaLog, incremental = true)
                // Arm the barrier so A pauses right after folding B, before its retry write.
                val barrier =
                  DeltaTestBarrier.createBarrier(spark.sessionState.conf, label)
                try {
                  unblockCommit(observerA)
                  barrier.waitUntilBlocked()
                  // C installs a FULL-rewrite tree and wins A's rebased target version.
                  commitCheckpoint(deltaLog, incremental = false)
                } finally {
                  DeltaTestBarrier.destroyBarrier(label)
                }
                waitForCommit(observerA)
            }
          ThreadUtils.awaitResult(futureA, Duration.Inf)
        }
      }

      // A survived after rebasing past both tree winners; only its two target ids are gone.
      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore -- Set(2, firstRootId),
        s"A's delete must survive both tree rebases; before=$liveIdsBefore after=$liveIdsAfter")
      assert(rounds.size == 2,
        s"expected two AMT conflict rounds across two tree-installing winners, got $rounds")
      val Seq(round1, round2) = rounds
      // Round 1's incremental winner left the leaves untouched: reuse id 2's leaf back reference,
      // regenerate only the root-resident file's one.
      assert(!round1.backRefRebaseMetrics.skipped)
      assert(round1.backRefRebaseMetrics.skipReason.isEmpty)
      assert(round1.backRefRebaseMetrics.numActionsReusingBackref.contains(1) &&
        round1.backRefRebaseMetrics.numActionsRegeneratingBackref.contains(1),
        s"unexpected round-1 back-reference split; round=$round1")
      // Round 2's full rewrite moved every leaf, so both back references are regenerated.
      assert(!round2.backRefRebaseMetrics.skipped)
      assert(round2.backRefRebaseMetrics.skipReason.isEmpty)
      assert(round2.backRefRebaseMetrics.numActionsReusingBackref.contains(0) &&
        round2.backRefRebaseMetrics.numActionsRegeneratingBackref.contains(2),
        s"unexpected round-2 back-reference split; round=$round2")
    }
  }

  test("Losing commit rebasing through two tree-installing conflict rounds reuses and " +
    "regenerates back references (log loser)") {
    runTwoTreeRoundsReuseRegenerate(loserInlinesTree = false)
  }

  test("Losing commit rebasing through two tree-installing conflict rounds reuses and " +
    "regenerates back references (inline-AMT loser)") {
    runTwoTreeRoundsReuseRegenerate(loserInlinesTree = true)
  }

  /** Exercises a compacted span present on the first attempt or discovered during retry. */
  private def runInlineRetryWithCompactedDelta(compactionBeforeLoserStarts: Boolean): Unit = {
    val suffix = if (compactionBeforeLoserStarts) "before_loser_start" else "on_retry"
    val name = s"amt_conflict_compacted_delta_$suffix"
    withTable(name) {
      val deltaLog = setupAMTTable(name)
      val initialSnapshot = deltaLog.update()
      val initialRootVersion = amtProvider(initialSnapshot)
        .getOrElse(fail("expected an initial AMT checkpoint"))
        .version
      val inlineLoser = () => withInline { appendTxn(name, id = 100)() }
      val transactions = Seq(optimizeCheckpointTxn(deltaLog), inlineLoser)

      // Invariants:
      // 1. compactionStartVersion <= winningRootVersion < compactedEndVersion.
      //    Trailing appends and compaction must happen after the winner captures its snapshot.
      // 2. Loser must discover the winning root upon conflict resolution. Winner commits after
      //    the loser captures its snapshot, but before loser's first commit attempt.
      //
      // Difference:
      //    Whether the compacted delta was already known by loser when it started, or only
      //    discovered during conflict resolution's relisting.
      //
      // Time flows downward; loser actions are aligned.
      //
      // compactionBeforeLoserStarts = true      | compactionBeforeLoserStarts = false
      // --------------------------------------- | ---------------------------------------
      // **Stage 1: before loser starts.**       |
      //                                         |
      // Append commits                          |
      // <Winner prepares checkpoint>            |
      // Append more commits                     |
      // Compact across winning root version     |
      //                                         |
      // **Stage 2: loser starts.**              |
      //                                         |
      // [LOSER STARTS]                          | [LOSER STARTS]
      //  Reads old AMT + compacted delta        |  Reads old AMT + individual deltas
      //  Prepares inline AMT; pauses pre-commit |  Prepares inline AMT; pauses pre-commit
      //                                         |
      //                                         | Append commits
      //                                         | <Winner prepares checkpoint>
      // <Winner commits prepared checkpoint>    | <Winner commits prepared checkpoint>
      //                                         | Append more commits
      //                                         | Compact across winning root version
      //                                         |
      // **Stage 3: loser commits and retries.** |
      //                                         |
      // [LOSER ATTEMPTS COMMIT -> CONFLICT]     | [LOSER ATTEMPTS COMMIT -> CONFLICT]
      //                                         |
      // [LOSER RETRIES]                         | [LOSER RETRIES]
      //  Discovers winning root;                |  Discovers winning root;
      //  compacted delta was already known;     |  also discovers newly created compacted delta;
      //  rebuilds AMT from individual deltas    |  rebuilds AMT from individual deltas
      //                                         |
      // [LOSER COMMITS]                         | [LOSER COMMITS]

      val futures = runFunctionsWithOrderingFromObserver(transactions) {
        case checkpointWinnerObserver :: loserObserver :: Nil =>
          val compactionStartVersion = initialSnapshot.version + 1
          var compactedEndVersion = -1L
          var winningRootVersion = -1L

          def appendThenPrepareWinner(): Long = {
            Seq(200, 300).foreach(id => logOnlyAppendTxn(name, id)())
            val rootVersion = deltaLog.update().version
            unblockUntilPreCommit(checkpointWinnerObserver)
            waitForPrecommit(checkpointWinnerObserver)
            rootVersion
          }

          def appendThenCompact(rootVersion: Long): Long = {
            Seq(400, 500).foreach(id => logOnlyAppendTxn(name, id)())
            val endVersion = deltaLog.update().version
            assert(compactionStartVersion <= rootVersion && rootVersion < endVersion)
            minorCompactDeltaLog(
              tablePath = deltaLog.dataPath.toString,
              startVersion = compactionStartVersion,
              endVersion = endVersion)
            endVersion
          }

          // Stage 1: before loser starts.
          if (compactionBeforeLoserStarts) {
            winningRootVersion = appendThenPrepareWinner()
            compactedEndVersion = appendThenCompact(winningRootVersion)

            // The loser must start from the old root plus the compacted span.
            DeltaLog.clearCache()
            val postCompactionSnapshot = deltaLogForName(name).update()
            val postCompactionAmt = amtProvider(postCompactionSnapshot)
            assert(postCompactionAmt.map(_.version).contains(initialRootVersion),
              "AMT should not be updated after compaction.")
            val compactedRange = (compactionStartVersion, compactedEndVersion)
            assert(postCompactionSnapshot.logSegment.deltas
              .filter(FileNames.isCompactedDeltaFile)
              .exists(FileNames.compactedDeltaVersions(_) == compactedRange))
          }

          // Stage 2: loser starts.
          unblockUntilPreCommit(loserObserver)
          waitForPrecommit(loserObserver)

          val loserDeltaLog = deltaLogForName(name)
          val loserSnapshot = loserDeltaLog.update()
          val loserSeesCompactedDelta = loserSnapshot.logSegment.deltas
            .exists(FileNames.isCompactedDeltaFile)
          assert(compactionBeforeLoserStarts == loserSeesCompactedDelta,
            s"CompactionBeforeLoserStarts($compactionBeforeLoserStarts) != " +
              s"LoserSeesCompactedDelta($loserSeesCompactedDelta).")

          if (!compactionBeforeLoserStarts) {
            winningRootVersion = appendThenPrepareWinner()
          }

          unblockCommit(checkpointWinnerObserver)
          waitForCommit(checkpointWinnerObserver)

          if (!compactionBeforeLoserStarts) {
            compactedEndVersion = appendThenCompact(winningRootVersion)
          }

          val preRetrySnapshot = loserDeltaLog.update()
          assert(amtProvider(preRetrySnapshot).map(_.version).contains(winningRootVersion),
            "The winner's root must remain current until the loser retries.")

          // Stage 3: loser commits and retries.
          unblockCommit(loserObserver)
          waitForCommit(loserObserver)
      }
      futures.foreach(future => ThreadUtils.awaitResult(future, Duration.Inf))

      DeltaLog.clearCache()
      val latestDeltaLog = deltaLogForName(name)
      val latestSnapshot = latestDeltaLog.update()
      // Table has advanced by 6 versions: 4 appends + 1 winner + 1 loser
      assert(latestSnapshot.version == initialSnapshot.version + 6)
      assert(checkpointAt(latestDeltaLog, latestSnapshot.version).isDefined,
        "The loser's retry must commit an inline AMT checkpoint.")
      assert(amtProvider(latestSnapshot).map(_.version).contains(latestSnapshot.version))
      checkAnswer(
        spark.sql(s"SELECT id FROM $name"),
        Seq(1, 2, 3, 100, 200, 300, 400, 500).map(id => Row(id)))
    }
  }

  Seq(true, false).foreach { compactionBeforeLoserStarts =>
    test("inline AMT retry uses individual deltas when compaction spans the winning root " +
        s"compactionBeforeLoserStarts=$compactionBeforeLoserStarts") {
      // The automatic [1, 5] window would take precedence over the span created by this test.
      withSQLConf(DeltaSQLConf.DELTALOG_MINOR_COMPACTION_USE_FOR_WRITES.key -> "false") {
        runInlineRetryWithCompactedDelta(compactionBeforeLoserStarts)
      }
    }
  }

  // A losing OPTIMIZE checkpoint -- full or incremental -- whose winner rewrote a pre-base file
  // (non-base-preserving) cannot reuse its base, so it rebuilds the tree rather than swallowing the
  // conflict or surfacing an error. A losing incremental checkpoint recreates itself in the same
  // transaction (its base is unchanged and its fold window is small). A losing full checkpoint
  // signals FullAMTWriteFailedWithConflict, and deltaLog.checkpoint refreshes (deltaLog.update())
  // and retries, regenerating the full AMT against the post-winner snapshot. Either way the rebuilt
  // tree keeps its full/incremental characteristic.
  for ((label, triggerMode, regeneratedTreeIsIncremental) <- Seq(
      ("full", AMTTriggerMode.CheckpointIntervalFull, false),
      ("incremental", AMTTriggerMode.CheckpointIntervalIncremental, true))) {
    test(s"deltaLog.checkpoint rebuilds a $label checkpoint that lost to a " +
        "non-base-preserving winner") {
      withTable(s"amt_ckpt_hook_regenerates_$label") {
        val name = s"amt_ckpt_hook_regenerates_$label"
        val deltaLog = setupAMTTable(name)
        // The maintenance checkpoint reads this snapshot; a winner commits past it first.
        val staleSnapshot = deltaLog.update()

        // A concurrent winner deletes id = 1 -- a log commit rewriting a file predating the base.
        spark.sql(s"DELETE FROM $name WHERE id = 1").collect()
        val versionBeforeRetry = deltaLog.update().version

        val rounds = trackConflictResolutionRounds {
          deltaLog.checkpoint(
            staleSnapshot, catalogTableOpt = None, amtTriggerModeOpt = Some(triggerMode))
        }
        assertSingleAMTConflictRoundMetrics(
          rounds,
          expectedLosingCommitType =
            if (regeneratedTreeIsIncremental) INCREMENTAL_CHECKPOINT else FULL_CHECKPOINT,
          expectedLosingTreeType =
            Some(if (regeneratedTreeIsIncremental) INCREMENTAL_TREE else FULL_TREE),
          // The incremental loser rebuilds its tree in-transaction
          // (REBUILT_OPTIMIZE_CHECKPOINT_INCREMENTAL_TREE, no exception); the full loser signals a
          // regenerate for deltaLog.checkpoint to retry.
          expectedTreeOutcome =
            if (regeneratedTreeIsIncremental) REBUILT_OPTIMIZE_CHECKPOINT_INCREMENTAL_TREE
            else RETRY_VIA_NEW_TXN,
          expectedWinnerTreeSatisfiesRequirement = None,
          expectedException =
            if (regeneratedTreeIsIncremental) None
            else Some(classOf[FullAMTWriteFailedWithConflict]),
          numLogOnlyWinners = 1,
          allLogWinnersPreserveLosingTree = Some(false))

        // The rebuild committed a fresh checkpoint past the winner (not a silent no-op), the delete
        // survived, and the table stays AMT-backed.
        val latest = deltaLog.update()
        assert(latest.version > versionBeforeRetry,
          s"the rebuild must commit a new checkpoint past the winner; before=$versionBeforeRetry " +
            s"after=${latest.version}")
        val checkpoint = checkpointAt(deltaLog, latest.version).getOrElse(
          fail("the rebuilt checkpoint must carry an AMT checkpoint at its version."))
        assert(checkpoint.contentRoot.isIncremental.contains(regeneratedTreeIsIncremental),
          s"the rebuilt checkpoint must be a fresh $label tree.")
        val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
        assert(!liveIdsAfter.contains(1) && liveIdsAfter.contains(2) && liveIdsAfter.contains(3),
          s"the delete of id=1 must survive the regenerated checkpoint; after=$liveIdsAfter")
        assert(amtProvider(latest).isDefined,
          "the table must remain AMT-backed after the regenerated checkpoint.")
      }
    }
  }

  test("a rebuilt OPTIMIZE checkpoint tree is not reused when a winner takes its attempt version") {
    withTable("amt_ckpt_rebuilt_tree_not_reused") {
      val name = "amt_ckpt_rebuilt_tree_not_reused"
      val deltaLog = setupAMTTable(name)
      val winnerAppId = "winner-at-rebuilt-attempt-version"
      val label = AMTWriterManager.REBUILT_OPTIMIZE_CHECKPOINT_TREE_TEST_BARRIER

      var winnerVersion = -1L
      val rounds = trackConflictResolutionRounds {
        val Seq(future) = runFunctionsWithOrderingFromObserver(
            Seq(optimizeCheckpointTxn(deltaLog))) {
          case observer :: Nil =>
            unblockUntilPreCommit(observer)
            waitForPrecommit(observer)
            // The DELETE removes a file older than the checkpoint's tree, so the checkpoint
            // rebuilds its tree.
            deleteTxn(name, id = 1)()
            // Pauses the checkpoint after the round that rebuilt its tree, before it commits.
            val barrier = DeltaTestBarrier.createBarrier(spark.sessionState.conf, label)
            try {
              unblockCommit(observer)
              barrier.waitUntilBlocked()
              // A commit with only a SetTransaction takes the rebuilt tree's attempt version.
              deltaLog.startTransaction().commit(
                Seq(SetTransaction(winnerAppId, 7L, None)), DeltaOperations.ManualUpdate)
              winnerVersion = deltaLog.update().version
            } finally {
              DeltaTestBarrier.destroyBarrier(label)
            }
            waitForCommit(observer)
        }
        ThreadUtils.awaitResult(future, Duration.Inf)
      }
      // The winner has no file actions, so it passes the defaultRowCommitVersion check.
      assert(rounds.map(_.treeOutcome) ==
        Seq.fill(2)(REBUILT_OPTIMIZE_CHECKPOINT_INCREMENTAL_TREE),
        s"the second round must rebuild the tree past the winner: $rounds")

      val checkpointVersion = deltaLog.update().version
      assert(checkpointVersion == winnerVersion + 1)
      val checkpoint = checkpointAt(deltaLog, checkpointVersion).getOrElse(
        fail("the OPTIMIZE checkpoint must commit an AMT checkpoint after the winner."))
      assert(checkpoint.contentRoot.version >= winnerVersion,
        s"the tree at v$checkpointVersion has contentRootVersion " +
          s"${checkpoint.contentRoot.version}, so readers skip the winner at v$winnerVersion.")
      withSQLConf(DeltaSQLConf.DELTA_READ_SET_TRANSACTIONS_FROM_CRC.key -> "false") {
        DeltaLog.clearCache()
        val setTransactions = deltaLogForName(name).update().setTransactions
        assert(setTransactions.exists(t => t.appId == winnerAppId && t.version == 7L),
          s"the winner's SetTransaction at v$winnerVersion is lost: $setTransactions")
      }
    }
  }

  test("deltaLog.checkpoint skips a maintenance checkpoint that lost to a tree-installing winner") {
    withTable("amt_ckpt_hook_skips_vs_tree_winner") {
      val name = "amt_ckpt_hook_skips_vs_tree_winner"
      val deltaLog = setupAMTTable(name)
      // The maintenance checkpoint reads this snapshot; a tree-installing winner commits past it.
      val staleSnapshot = deltaLog.update()

      // A concurrent winner installs a brand-new full AMT tree, superseding what the losing
      // checkpoint would write.
      commitCheckpoint(deltaLog, incremental = false)
      val versionAfterWinner = deltaLog.update().version
      val liveIdsBefore = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet

      // The losing checkpoint reads the stale snapshot, finds the winner's tree already serves as
      // an up-to-date AMT, and skips as a graceful no-op: emitAMTCheckpoint suppresses the
      // ConcurrentAMTCheckpointLandedException rather than surfacing it or committing a new tree.
      val rounds = trackConflictResolutionRounds {
        deltaLog.checkpoint(
          staleSnapshot, catalogTableOpt = None,
          amtTriggerModeOpt = Some(AMTTriggerMode.CheckpointIntervalFull))
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = SKIP_WINNER_SATISFIES_REQUIREMENT,
        expectedWinnerTreeSatisfiesRequirement = Some(true),
        expectedException = Some(classOf[ConcurrentAMTCheckpointLandedException]),
        numFullCheckpointWinners = 1)

      val latest = deltaLog.update()
      assert(latest.version == versionAfterWinner,
        s"the skipped checkpoint must not commit a new version; winner=$versionAfterWinner " +
          s"after=${latest.version}")
      val liveIdsAfter = spark.sql(s"SELECT id FROM $name").collect().map(_.getInt(0)).toSet
      assert(liveIdsAfter == liveIdsBefore,
        s"the skipped checkpoint must not change the live set; before=$liveIdsBefore " +
          s"after=$liveIdsAfter")
      assert(amtProvider(latest).isDefined,
        "the table must remain AMT-backed via the winner's checkpoint after the skip.")
    }
  }

  test("deltaLog.checkpoint retries a full checkpoint that lost to an incremental winner") {
    withTable("amt_ckpt_hook_retries_vs_incr_winner") {
      val name = "amt_ckpt_hook_retries_vs_incr_winner"
      val deltaLog = setupAMTTable(name)
      // The maintenance checkpoint reads this snapshot; an incremental-tree winner commits past it.
      val staleSnapshot = deltaLog.update()

      // A concurrent winner installs an incremental AMT tree. It does not satisfy the requested
      // full AMT and cannot serve as a full base to fold onto, so the full checkpoint must
      // regenerate against the refreshed snapshot rather than skip.
      commitCheckpoint(deltaLog, incremental = true)
      val versionBeforeRetry = deltaLog.update().version

      val rounds = trackConflictResolutionRounds {
        deltaLog.checkpoint(
          staleSnapshot, catalogTableOpt = None,
          amtTriggerModeOpt = Some(AMTTriggerMode.CheckpointIntervalFull))
      }
      assertSingleAMTConflictRoundMetrics(
        rounds,
        expectedLosingCommitType = FULL_CHECKPOINT,
        expectedLosingTreeType = Some(FULL_TREE),
        expectedTreeOutcome = RETRY_VIA_NEW_TXN,
        expectedWinnerTreeSatisfiesRequirement = Some(false),
        expectedException = Some(classOf[FullAMTWriteFailedWithConflict]),
        numIncrementalCheckpointWinners = 1)

      // The retry committed a fresh full checkpoint past the winner (not a skip / no-op).
      val latest = deltaLog.update()
      assert(latest.version > versionBeforeRetry,
        s"the retry must commit a new full checkpoint past the incremental winner; " +
          s"before=$versionBeforeRetry after=${latest.version}")
      val checkpoint = checkpointAt(deltaLog, latest.version).getOrElse(
        fail("the retried checkpoint must carry an AMT checkpoint at its version."))
      assert(checkpoint.contentRoot.isIncremental.contains(false),
        "the regenerated checkpoint must be a fresh full tree.")
      assert(amtProvider(latest).isDefined,
        "the table must remain AMT-backed after the regenerated checkpoint.")
    }
  }

  // Small non-content sidecar confs: more than 3 txns spill, at most 2 per sidecar. Only
  // adaptiveMetadata-dev tables write non-content sidecars, so the sidecar tests create such
  // tables, which needs their creation conf.
  private val smallTxnSidecarConfs: Seq[(String, String)] = Seq(
    DeltaSQLConf.V4_ADAPTIVE_METADATA_TABLE_ENABLED.key -> "true",
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_TXN_THRESHOLD.key -> "3",
    DeltaSQLConf.AMT_NON_CONTENT_SIDECAR_MAX_ENTRIES_PER_SIDECAR.key -> "2")

  private def spilledTxn(i: Int): SetTransaction =
    SetTransaction(appId = f"app-$i%03d", version = 1L, lastUpdated = None)

  private def txnSidecarsOf(deltaLog: DeltaLog, version: Long): Seq[SidecarFile] =
    AMTNonContentSidecars.sidecarsOfType(
      checkpointAt(deltaLog, version).getOrElse(fail(s"no AMT checkpoint at v$version")),
      SidecarType.Type.Txn)

  test("an inline commit rebasing past a txn winner rewrites the spilled txn kind") {
    withConf(smallTxnSidecarConfs: _*) {
      withTable("amt_conflict_inline_txn_sidecars") {
        val name = "amt_conflict_inline_txn_sidecars"
        val deltaLog = setupAMTTable(name, amtFeature = AdaptiveMetadataTableFeature)
        deltaLog.startTransaction().commit((1 to 5).map(spilledTxn), DeltaOperations.ManualUpdate)
        commitCheckpoint(deltaLog, incremental = false)
        val baseTxnSidecars = txnSidecarsOf(deltaLog, deltaLog.update().version)
        assert(baseTxnSidecars.nonEmpty)

        // A's first attempt writes txn sidecars for the 5 base txns. Its rebase folds in B's new
        // txn, so the checkpoint it commits must carry all 6 txns in freshly written sidecars.
        withInlineThreshold(6) {
          val (futureA, futureB) = runTxnsWithOrder__A_Start__B__A_End(
            () => { appendRowsAsSeparateFiles(name, numFiles = 10, startId = 100); Array.empty },
            () => {
              deltaLog.startTransaction().commit(Seq(spilledTxn(6)), DeltaOperations.ManualUpdate)
              Array.empty
            })
          ThreadUtils.awaitResult(futureB, Duration.Inf)
          ThreadUtils.awaitResult(futureA, Duration.Inf)
        }
        val latest = deltaLog.update()
        val rebasedTxnSidecars = txnSidecarsOf(deltaLog, latest.version)
        assert(rebasedTxnSidecars.map(_.path).toSet.intersect(
          baseTxnSidecars.map(_.path).toSet).isEmpty, "the rebase must write its own sidecars")
        assert(rebasedTxnSidecars.forall(_.path.startsWith(s"txn-v${latest.version}-")))
        assert(rebasedTxnSidecars.flatMap(AMTNonContentSidecars.numEntries).sum == 6L)
        DeltaLog.clearCache()
        assert(deltaLogForName(name).update().setTransactions.toSet ==
          (1 to 6).map(spilledTxn).toSet)
      }
    }
  }

  test("a regenerated full checkpoint writes its own non-content sidecars") {
    withConf(smallTxnSidecarConfs: _*) {
      withTable("amt_conflict_regenerate_sidecars") {
        val name = "amt_conflict_regenerate_sidecars"
        val deltaLog = setupAMTTable(name, amtFeature = AdaptiveMetadataTableFeature)
        deltaLog.startTransaction().commit((1 to 5).map(spilledTxn), DeltaOperations.ManualUpdate)
        val staleSnapshot = deltaLog.update()
        // An incremental winner spills the txns into its own sidecars; the full checkpoint that
        // read the stale snapshot then regenerates against the refreshed one.
        commitCheckpoint(deltaLog, incremental = true)
        val winnerTxnSidecars = txnSidecarsOf(deltaLog, deltaLog.update().version)
        assert(winnerTxnSidecars.nonEmpty)
        deltaLog.checkpoint(
          staleSnapshot, catalogTableOpt = None,
          amtTriggerModeOpt = Some(AMTTriggerMode.CheckpointIntervalFull))
        val latest = deltaLog.update()
        val checkpoint = checkpointAt(deltaLog, latest.version).getOrElse(
          fail("the regenerated checkpoint must carry an AMT checkpoint at its version."))
        assert(checkpoint.contentRoot.isIncremental.contains(false))
        val regenerated = txnSidecarsOf(deltaLog, latest.version)
        assert(regenerated.map(_.path).toSet.intersect(winnerTxnSidecars.map(_.path).toSet)
          .isEmpty, "a full rewrite never references another checkpoint's sidecars")
        assert(regenerated.forall(_.path.startsWith(s"txn-v${checkpoint.version}-")))
        assert(regenerated.flatMap(AMTNonContentSidecars.numEntries).sum == 5L)
        DeltaLog.clearCache()
        assert(deltaLogForName(name).update().setTransactions.toSet ==
          (1 to 5).map(spilledTxn).toSet)
      }
    }
  }

  test("deltaLog.checkpoint stops regenerating a full checkpoint after the configured " +
      "retry bound") {
    withTable("amt_ckpt_hook_retry_bound") {
      val name = "amt_ckpt_hook_retry_bound"
      val deltaLog = setupAMTTable(name) // seeds ids 1, 2, 3
      val maxRetries = 3
      withSQLConf(
          DeltaSQLConf.AMT_CONFLICT_CHECKING_MAX_FULL_REGENERATE_RETRIES.key ->
            maxRetries.toString) {
        val staleSnapshot = deltaLog.update()
        // A non-base-preserving winner lands before the maintenance checkpoint commits, so its
        // first attempt signals FullAMTWriteFailedWithConflict.
        spark.sql(s"DELETE FROM $name WHERE id = 1").collect()

        // The barrier pauses the checkpoint on each regenerate retry (after it refreshes its
        // snapshot). The test lands one more non-base-preserving winner per retry so every attempt
        // keeps conflicting; after `maxRetries` attempts the loop gives up and the last
        // FullAMTWriteFailedWithConflict propagates.
        val label = AMTWriterManager.FULL_AMT_REGENERATE_RETRY_TEST_BARRIER
        val barrier = DeltaTestBarrier.createBarrier(spark.sessionState.conf, label)
        @volatile var caught: Throwable = null
        val checkpointThread = new Thread(() => {
          SparkSession.setActiveSession(spark)
          try {
            deltaLog.checkpoint(
              staleSnapshot,
              catalogTableOpt = None,
              amtTriggerModeOpt = Some(AMTTriggerMode.CheckpointIntervalFull))
          } catch {
            case t: Throwable => caught = t
          }
        })
        checkpointThread.setDaemon(true)
        val rounds = trackConflictResolutionRounds {
          try {
            checkpointThread.start()
            // Drive maxRetries - 1 retries: each hits the barrier, lands a fresh conflicting
            // winner, and is released. The final attempt then conflicts with no retries left and
            // propagates.
            (2 to maxRetries).foreach { deleteId =>
              barrier.waitUntilBlocked()
              spark.sql(s"DELETE FROM $name WHERE id = $deleteId").collect()
              barrier.releaseOne()
              // Let the released retry leave the barrier before waiting on the next hit, so the
              // next waitUntilBlocked() can't observe this now-stale block.
              val deadlineMs = System.currentTimeMillis() + 120000L
              while (barrier.getNumBlockedThreads > 0) {
                assert(System.currentTimeMillis() < deadlineMs,
                  "timed out waiting for the retry to leave the barrier.")
                Thread.sleep(50)
              }
            }
          } finally {
            checkpointThread.join(120000L)
            DeltaTestBarrier.destroyBarrier(label)
          }
        }
        assert(rounds.size == maxRetries,
          s"expected one metric per failed checkpoint attempt, got $rounds")
        rounds.foreach { round =>
          assertSingleAMTConflictRoundMetrics(
            Seq(round),
            expectedLosingCommitType = FULL_CHECKPOINT,
            expectedLosingTreeType = Some(FULL_TREE),
            expectedTreeOutcome = RETRY_VIA_NEW_TXN,
            expectedWinnerTreeSatisfiesRequirement = None,
            expectedException = Some(classOf[FullAMTWriteFailedWithConflict]),
            numLogOnlyWinners = 1,
            allLogWinnersPreserveLosingTree = Some(false))
        }
        assert(!checkpointThread.isAlive,
          "the retry loop must terminate once the bound is exhausted.")
        val causes = caught match {
          case null => Nil
          case t => Iterator
            .iterate[Throwable](t)(c => if (c.getCause eq c) null else c.getCause)
            .takeWhile(_ != null).take(50).toList
        }
        assert(causes.exists(_.isInstanceOf[FullAMTWriteFailedWithConflict]),
          s"the last conflict past the retry bound must propagate a " +
            s"FullAMTWriteFailedWithConflict; got $caught")
      }
    }
  }
}
