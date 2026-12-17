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

package io.delta.kernel.spi;

import io.delta.kernel.CommitActions;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.utils.CloseableIterator;

import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * Service provider interface backing the static factories on
 * {@link io.delta.kernel.internal.DeltaHistoryManager} (time-travel + commit lookup) and
 * {@link io.delta.kernel.internal.DeltaLogActionUtils} (commit-file action iteration).
 *
 * <p>Same selector / lookup mechanics as {@link TableManagerSpi}: provider chosen by
 * {@link KernelBackend#resolve()} from {@code META-INF/services/io.delta.kernel.spi.HistorySpi}.
 *
 * <p>native backend inherits the throwing defaults for commit-range / streaming; JVM backend
 * overrides with kerneljvm-backed real impls.
 * TODO: Wire commit-range / streaming on the native backend.
 *
 * <p>The {@code logPath} parameters are typed as {@link Object} in the wrapper layer to
 * avoid forcing a Hadoop dependency on dropin. JVM impl casts to {@code org.apache.hadoop.fs.Path}
 * (or any toString-able path); FFI impl never receives the call (default throws).
 */
public interface HistorySpi {

    /** Identifies which {@link KernelBackend} this SPI provides. Defaults to the native (JNR) backend. */
    default String backend() {
        return KernelBackend.JNR.id();
    }

    /**
     * Find the active commit at a given wall-clock timestamp. Default throws (FFI
     * backend); JVM backend overrides.
     */
    default DeltaHistoryManager.Commit getActiveCommitAtTimestamp(
            Engine engine,
            Snapshot snapshot,
            Object logPath,
            long timestampMillis,
            boolean mustBeRecreatable,
            boolean canReturnLastCommit,
            boolean canReturnEarliestCommit,
            List<?> catalogCommits) {
        throw new UnsupportedOperationException(
            "DeltaHistoryManager.getActiveCommitAtTimestamp is not yet implemented in the "
                + backend() + " backend (time-travel / commit-range). "
                + "Use -Ddelta.kernel.engine=jvm or wait for FFI streaming-path support.");
    }

    /**
     * Earliest commit version that can be re-created (i.e. the protocol/metadata are
     * still inferrable). Default throws (native backend); JVM backend overrides.
     */
    default long getEarliestRecreatableCommit(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        throw new UnsupportedOperationException(
            "DeltaHistoryManager.getEarliestRecreatableCommit is not yet implemented in "
                + "the " + backend() + " backend (time-travel / commit-range).");
    }

    /**
     * Earliest delta-log file present (regardless of recreatability). Default throws
     * (native backend); JVM backend overrides.
     */
    default long getEarliestDeltaFile(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        throw new UnsupportedOperationException(
            "DeltaHistoryManager.getEarliestDeltaFile is not yet implemented in the "
                + backend() + " backend (time-travel / commit-range).");
    }

    /**
     * Iterate commit actions for streaming / CDC consumers. Default throws (FFI
     * backend); JVM backend overrides.
     */
    default CloseableIterator<CommitActions> getActionsFromCommitFilesWithProtocolValidation(
            Engine engine,
            String tablePath,
            List<?> commitFiles,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        throw new UnsupportedOperationException(
            "DeltaLogActionUtils.getActionsFromCommitFilesWithProtocolValidation is not "
                + "yet implemented in the " + backend() + " backend (streaming / CDC).");
    }
}
