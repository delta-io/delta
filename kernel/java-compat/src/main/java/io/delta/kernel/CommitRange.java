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

package io.delta.kernel;

import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.utils.CloseableIterator;

import java.util.Set;

/**
 * Drop-in wrapper for {@code io.delta.kernel.CommitRange}.
 *
 * <p>Return type for table-changes lookups. A range can be used to iterate commit actions for
 * the requested versions. For a single commit, build a range with the same start and end version.
 */
public interface CommitRange {

    /**
     * Open an iterator over commit-file metadata in ascending version order.
     *
     * <p>The returned values are independent of the iterator and remain valid after it closes.
     * Their paths are decoded. Errors caused by missing commit versions may surface from
     * iterator advancement.
     *
     * <p>The native backend opens a fresh lazy listing on each call, using the options retained
     * at build time. Calls can observe different log states. Keep the engine used to build the
     * range open until the returned iterator closes.
     */
    default CloseableIterator<CommitFileStatus> getCommitFiles() {
        throw new UnsupportedOperationException(
            "CommitRange.getCommitFiles is not supported on this backend.");
    }

    /**
     * Open an iterator over per-commit actions in this range, projecting the requested Delta-log
     * action columns into each commit's read schema.
     */
    CloseableIterator<CommitActions> getCommitActions(
        Engine engine,
        Set<DeltaLogActionUtils.DeltaAction> actionSet);

    /**
     * Open an iterator over per-commit actions in this range, starting from
     * {@code startSnapshot}, which must be the snapshot at the range's start version.
     *
     * <p>Java Kernel checks only the snapshot's version and validates each commit's protocol
     * itself. The native backend also requires the snapshot to belong to this range's table and
     * uses its protocol and metadata as the validation starting point. On either backend the
     * snapshot is used only while this method runs: the returned iterator stays valid after the
     * snapshot or this range is closed, and the caller still owns the snapshot.
     *
     * @throws IllegalArgumentException if {@code startSnapshot} is not at the range's start
     *     version or is not backed by this range's backend, or, on the native backend, if
     *     {@code actionSet} is empty
     * @throws IllegalStateException if a native-backed {@code startSnapshot} is closed
     * @throws io.delta.kernel.exceptions.KernelException if the range was built without commit
     *     range validation, the range contains a commit whose reader protocol Kernel does not
     *     support, or the native backend rejects {@code startSnapshot}, for example because it
     *     belongs to another table
     * @throws UnsupportedOperationException if this backend does not support seeded iteration
     */
    default CloseableIterator<CommitActions> getCommitActions(
            Engine engine,
            Snapshot startSnapshot,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        throw new UnsupportedOperationException(
            "CommitRange.getCommitActions with a start snapshot is not supported on this "
                + "backend.");
    }

    /**
     * Open an iterator over this range's actions as flattened batches, in ascending version
     * order. Every row in a batch comes from one commit. Each batch's first two columns are that
     * commit's {@code version} and {@code timestamp}, followed by the requested action columns.
     *
     * <p>Equivalent to flattening {@link #getCommitActions(Engine, Set)}. A returned batch stays
     * readable until the next call to {@code hasNext()}, {@code next()}, or {@code close()}.
     */
    default CloseableIterator<ColumnarBatch> getActions(
            Engine engine,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        throw new UnsupportedOperationException(
            "CommitRange.getActions is not supported on this backend.");
    }

    /**
     * Seeded form of {@link #getActions(Engine, Set)}: equivalent to flattening
     * {@link #getCommitActions(Engine, Snapshot, Set)}, with the same {@code startSnapshot}
     * requirements and exceptions.
     */
    default CloseableIterator<ColumnarBatch> getActions(
            Engine engine,
            Snapshot startSnapshot,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        throw new UnsupportedOperationException(
            "CommitRange.getActions with a start snapshot is not supported on this backend.");
    }

    /**
     * Summarizes the commits of this range, in ascending version order. The commits apply to the
     * table as of {@code snapshotBeforeStart}, which must be the snapshot of this range's table
     * at the version before the range's start version. For a range that starts at version 0,
     * use {@link #getCommitSummariesFromVersionZero}. The snapshot is used only while this
     * method runs.
     *
     * <p>The engine passed to {@link CommitRangeBuilder#build(Engine)} must have a plan
     * executor, which runs the plan that reads the commits. The native backend's checks are
     * those of {@link io.delta.unified_kernel.CommitRange#commitSummaries}.
     *
     * @throws IllegalArgumentException if {@code snapshotBeforeStart} is not backed by this
     *     range's backend
     * @throws IllegalStateException if {@code snapshotBeforeStart} is closed
     * @throws io.delta.kernel.exceptions.KernelException if the snapshot is of another table or
     *     not at the version before the start version, if the range starts at version 0 or was
     *     built without commit range validation, if the engine has no plan executor, if a commit
     *     of the range is invalid, or if the native backend cannot read the table before the
     *     range or as of one of its commits
     * @throws UnsupportedOperationException if this backend does not summarize commits
     */
    default CommitSummaries getCommitSummaries(Snapshot snapshotBeforeStart) {
        throw new UnsupportedOperationException(
            "CommitRange.getCommitSummaries is not supported on this backend.");
    }

    /**
     * Like {@link #getCommitSummaries}, for a range that starts at version 0. That commit creates
     * the table and reports every top-level column of its schema as added.
     *
     * @throws io.delta.kernel.exceptions.KernelException if the range does not start at version
     *     0, and otherwise as {@link #getCommitSummaries}
     * @throws UnsupportedOperationException as {@link #getCommitSummaries}
     */
    default CommitSummaries getCommitSummariesFromVersionZero() {
        throw new UnsupportedOperationException(
            "CommitRange.getCommitSummariesFromVersionZero is not supported on this backend.");
    }
}
