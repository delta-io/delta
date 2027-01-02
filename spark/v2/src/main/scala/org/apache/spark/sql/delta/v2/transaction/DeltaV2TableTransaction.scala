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

package org.apache.spark.sql.delta.v2.transaction

import scala.collection.mutable

import org.apache.spark.sql.delta.{DeltaIllegalStateException, DeltaOperations, OptimisticTransaction}
import org.apache.spark.sql.delta.actions.{Action, AddFile}

import org.apache.spark.sql.catalyst.expressions.Expression

/**
 * The table transaction. This is the transaction opened against the target table of a write
 * operation. It maintains the transaction-related state and is responsible for transaction
 * lifecycle operations (commit/abort/close). It wraps a V1 `OptimisticTransaction` which
 * is responsible for performing the actual commit. The `OptimisticTransaction` is opened lazily
 * on first access which only occurs at the execution stage of a write.
 *
 * Thread safety: this class is thread-safe. All mutable state is guarded by this instance's
 * lock and every method that touches it is `synchronized`. Scans may record reads concurrently,
 * while the lifecycle methods (`stage`, `commit`, `abort`) are normally called by the thread
 * executing the write.
 *
 * To see how this is related to the Spark Transaction see documentation in
 * `DeltaV2SparkTransaction`.
 */
private[delta] class DeltaV2TableTransaction(
    pinnedVersion: Long,
    newOptimisticTransaction: () => OptimisticTransaction) {

  // What the table's scans read, recorded by reference: a scan already holds its pushed filters
  // and file listing, so recording copies nothing. Both are materialized onto the OT only at
  // commit, which only the write target reaches. Reads of the other pinned tables never are.
  // Only a table pinned by a Spark transaction records.
  private val readPredicates = mutable.ArrayBuffer.empty[Seq[Expression]]
  private val filesRead = mutable.ArrayBuffer.empty[Seq[AddFile]]

  /** Record the filters a scan pushed down. */
  private[v2] def recordReadFilters(filters: Seq[Expression]): Unit = synchronized {
    if (pinnedByTransaction) readPredicates += filters
  }

  /** Record the files a scan resolved to. Stores the reference only. */
  private[v2] def recordReadFiles(files: Seq[AddFile]): Unit = synchronized {
    if (pinnedByTransaction) filesRead += files
  }

  // Set once the optimistic transaction is opened. Lets `isStarted` report it without opening it.
  private var openedOptimisticTransaction: Option[OptimisticTransaction] = None

  /**
   * The v1 optimistic transaction of the write target. It is opened on first access, which must
   * only happen at commit.
   *
   * CAUTION: Do not access it anywhere else, e.g. from analysis, planning, EXPLAIN, scans, the
   * write, logging, metrics or tests. Under testing, the Spark transaction fails if a table
   * opened it before commit. To ask whether it is open, use `isStarted`.
   * Tests must only reach it through helpers that check `isStarted` first.
   */
  private[v2] def optimisticTransaction: OptimisticTransaction = synchronized {
    openedOptimisticTransaction.getOrElse {
      val txn = newOptimisticTransaction()
      // The optimistic transaction resolves its snapshot separately from the lookup that pinned
      // the table so the two may diverge.
      DeltaV2TransactionAssertions.assert(
        txn.readVersion == pinnedVersion,
        "optimisticTransactionReadVersionMismatch",
        s"The optimistic transaction reads version ${txn.readVersion}, but the table was " +
          s"pinned at version $pinnedVersion.",
        txn.deltaLog)(
        Map("pinnedVersion" -> pinnedVersion, "readVersion" -> txn.readVersion))

      openedOptimisticTransaction = Some(txn)
      txn
    }
  }

  /** Whether the transaction started, i.e. opened its optimistic transaction. */
  private[transaction] def isStarted: Boolean = synchronized {
    openedOptimisticTransaction.isDefined
  }

  /** Whether a write staged actions on this table, i.e. it is the write target. */
  private[transaction] def isWriteTarget: Boolean = synchronized { operation.isDefined }

  // Set when a DeltaV2SparkTransaction pins the table.
  private var pinnedByTransaction = false
  private[v2] def markPinnedByTransaction(): Unit = synchronized { pinnedByTransaction = true }
  private[v2] def isPinnedByTransaction: Boolean = synchronized { pinnedByTransaction }

  private var stagedActions: Seq[Action] = Seq.empty
  private var operation: Option[DeltaOperations.Operation] = None
  private var committed: Boolean = false

  // Whether an empty staged action set may skip recording a commit (see `commitIfNeeded`).
  private var skipEmptyCommits: Boolean = false

  /**
   * Stage the actions for this transaction. Called by the write batch commit once
   * `FileFormatWriter` has finished execution.
   */
  private[v2] def stage(
      actions: Seq[Action],
      op: DeltaOperations.Operation,
      canSkipEmptyCommits: Boolean,
      writeContext: => Map[String, Any] = Map.empty): Unit = synchronized {
    DeltaV2TransactionAssertions.assertAndThrow(
      pinnedByTransaction,
      "stageWithoutTransaction",
      "Cannot stage a write to a table not pinned by a Spark transaction, or whose transaction " +
        "finalized: nothing would commit it.")(
      writeContext ++ Map("operation" -> op.name, "committed" -> committed))

    // Only a single batch write is supported for now.
    if (operation.isDefined) {
      throw new DeltaIllegalStateException(
        "INTERNAL_ERROR", Array("DeltaV2TableTransaction.stage called twice."))
    }
    stagedActions = actions
    operation = Some(op)
    skipEmptyCommits = canSkipEmptyCommits
  }

  def commit(): Unit = synchronized {
    if (committed) {
      throw new DeltaIllegalStateException(
        "INTERNAL_ERROR", Array("DeltaV2TableTransaction has already been committed"))
    }

    val op = operation.getOrElse(throw new DeltaIllegalStateException(
      "INTERNAL_ERROR",
      Array("DeltaV2TableTransaction.commit called before any actions were staged")))


    // Replay the read set into the OT so it participates in conflict detection.
    // V1's `PrepareDeltaScan`, which populates them through the thread's active OT
    // is dormant in DSv2.
    //
    // Note, we only replay the read set right before the actual commit. This is safer than the
    // alternative of replaying it during the construction of the writer. This is
    // because it decouples the registration mechanism from the order the analyser builds the
    // scanner and writers.
    readPredicates.foreach(optimisticTransaction.trackReadPredicates(_))
    // The OT keeps the read files in a set, so a file listed by several scans is tracked once.
    filesRead.foreach(optimisticTransaction.trackFilesRead)

    // `commitIfNeeded` (canSkipEmptyCommits=true) lets the underlying transaction skip recording a
    // genuinely empty commit under Snapshot/Serializable isolation.
    if (skipEmptyCommits) {
      optimisticTransaction.commitIfNeeded(stagedActions, op)
    } else {
      optimisticTransaction.commit(stagedActions, op)
    }
    committed = true
    clearState()
  }

  // OptimisticTransaction has no explicit abort/rollback.
  // Aborting drops the staged actions and the read set. Idempotent.
  private[transaction] def abort(): Unit = synchronized { clearState() }

  // Holds no resources to release. Idempotent, as the contract requires.
  private[transaction] def close(): Unit = {}

  /**
   * Drops the recorded read set and the staged actions, and unpins the table so that it no
   * longer records reads or accepts a write. Called once the transaction is finalized.
   * Callers hold the lock.
   */
  private def clearState(): Unit = {
    readPredicates.clear()
    filesRead.clear()
    stagedActions = Seq.empty
    pinnedByTransaction = false
  }
}
