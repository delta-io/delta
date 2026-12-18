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

package io.delta.kernel.internal.ffi.jnr.spi;

import io.delta.kernel.Snapshot;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.CommitActions;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.spi.HistorySpi;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.utils.CloseableIterator;

import io.delta.kernel.internal.ffi.jnr.JnrCommitRange;
import io.delta.kernel.internal.ffi.jnr.JnrDeltaActionMapping;

import io.delta.kernel.internal.ffi.jnr.JnrHistory;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * JNR-backend provider for {@link HistorySpi}, resolved by {@code
 * SpiLoader.loadFor(HistorySpi.class, ..., "jnr")} when the process is started
 * with {@code -Ddelta.kernel.engine=jnr}.
 *
 * <p>Implements the time-travel / earliest-commit lookups by delegating to
 * {@link JnrHistory}.
 */
public final class JnrHistorySpi implements HistorySpi {

    public JnrHistorySpi() {}

    @Override
    public String backend() {
        return KernelBackend.JNR.id();
    }

    @Override
    public DeltaHistoryManager.Commit getActiveCommitAtTimestamp(
            Engine engine,
            Snapshot snapshot,
            Object logPath,
            long timestampMillis,
            boolean mustBeRecreatable,
            boolean canReturnLastCommit,
            boolean canReturnEarliestCommit,
            List<?> catalogCommits) {
        return JnrHistory.getActiveCommitAtTimestamp(
            engine, snapshot, logPath, timestampMillis,
            mustBeRecreatable, canReturnLastCommit, canReturnEarliestCommit, catalogCommits);
    }

    @Override
    public long getEarliestDeltaFile(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        return JnrHistory.getEarliestDeltaFile(engine, logPath, earliestRatifiedCommitVersion);
    }

    @Override
    public long getEarliestRecreatableCommit(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        return JnrHistory.getEarliestRecreatableCommit(
            engine, logPath, earliestRatifiedCommitVersion);
    }

    /**
     * Opens the requested actions across a range of commits.
     *
     * <p>The SPI models a range as a list of commit files. Unified Kernel exposes a commit range
     * as one object instead, so {@link JnrCommitRange#getDeltaFiles()} returns a singleton list
     * containing the range. This method unwraps it and maps the requested Java Kernel actions to
     * Unified Kernel actions.
     */
    @Override
    public CloseableIterator<CommitActions> getActionsFromCommitFilesWithProtocolValidation(
            Engine engine,
            String tablePath,
            List<?> commitFiles,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        JnrCommitRange range = commitRangeFrom(commitFiles);
        if (actionSet == null || actionSet.isEmpty()) {
            throw new IllegalArgumentException(
                "getActionsFromCommitFilesWithProtocolValidation requires a non-empty actionSet");
        }
        return range.commits(JnrDeltaActionMapping.toKernelActions(actionSet));
    }

    /**
     * Unwrap the {@link JnrCommitRange} from the one-element list that
     * {@link JnrCommitRange#getDeltaFiles()} produces on the JNR backend. See
     * {@link #getActionsFromCommitFilesWithProtocolValidation} for why the range travels through
     * the {@code List<?>} parameter this way.
     */
    private static JnrCommitRange commitRangeFrom(List<?> commitFiles) {
        if (commitFiles != null && commitFiles.size() == 1
                && commitFiles.get(0) instanceof JnrCommitRange range) {
            return range;
        }
        throw new IllegalArgumentException(
            "JNR getActionsFromCommitFilesWithProtocolValidation expects the one-element list "
                + "produced by JnrCommitRange.getDeltaFiles(); got: "
                + describe(commitFiles)
                + ". Ensure the CommitRange was built under the JNR backend.");
    }

    private static String describe(List<?> commitFiles) {
        if (commitFiles == null) {
            return "null";
        }
        if (commitFiles.isEmpty()) {
            return "empty list";
        }
        Object first = commitFiles.get(0);
        return "list of size " + commitFiles.size() + " whose first element is "
            + (first == null ? "null" : first.getClass().getName());
    }

}
