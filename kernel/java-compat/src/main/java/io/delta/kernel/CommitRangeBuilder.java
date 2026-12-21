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

import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.files.ParsedLogData;

import java.util.List;

/**
 * Builder for a {@link CommitRange}.
 *
 * <p>Typical usage:
 * {@code TableManager.loadCommitRange(path, CommitBoundary.atVersion(v0))
 *   .withEndBoundary(CommitBoundary.atVersion(v1)).build(engine)}.
 */
public interface CommitRangeBuilder {

    CommitRangeBuilder withEndBoundary(CommitBoundary endBoundary);

    /** Set the catalog-ratified staged commits at the end of the log. */
    CommitRangeBuilder withLogData(List<ParsedLogData> logData);

    /** Limit the range to the latest table version ratified by the catalog. */
    CommitRangeBuilder withMaxCatalogVersion(long version);

    /**
     * Enable or disable build-time validation of start-version availability and contiguity.
     * The native backend defaults this option to {@code true}. The interface default throws
     * {@link UnsupportedOperationException}; backends that support the option override it.
     *
     * <p>Use {@code false} to check for missing versions as the caller advances
     * {@link CommitRange#getCommitFiles()}. Use the default for action reads.
     */
    default CommitRangeBuilder withCommitRangeValidation(boolean enabled) {
        throw new UnsupportedOperationException(
            "CommitRangeBuilder.withCommitRangeValidation is not supported on this backend.");
    }

    /**
     * Configure whether commit-file iteration fails when versions are missing. The native
     * backend defaults this option to {@code true}. The interface default throws
     * {@link UnsupportedOperationException}; backends that support the option override it.
     *
     * <p>Applies when listing files with range validation disabled. When
     * {@code true}, iteration fails once a later listed commit proves that the start version or a
     * version in the range is missing; a missing suffix with no later commit ends the range
     * without an error. When {@code false}, the available commit files are yielded across gaps.
     */
    default CommitRangeBuilder withFailOnDataLoss(boolean enabled) {
        throw new UnsupportedOperationException(
            "CommitRangeBuilder.withFailOnDataLoss is not supported on this backend.");
    }

    /**
     * Resolve a range. With validation enabled, the range also supports action reads.
     *
     * <p>The native backend retains only configuration when validation is disabled. Each
     * {@link CommitRange#getCommitFiles()} call opens a fresh listing. Keep the engine open
     * until its returned iterator closes.
     */
    CommitRange build(Engine engine);

    /**
     * Start or end boundary of a commit range, created via {@link #atVersion(long)} or
     * {@link #atTimestamp(long, io.delta.kernel.Snapshot)}.
     */
    interface CommitBoundary {

        /** Build a version-based commit boundary. */
        static CommitBoundary atVersion(long version) {
            return io.delta.kernel.internal.commitrange.CommitBoundaryImpl.forVersion(version);
        }

        /**
         * Build a timestamp-based commit boundary.
         *
         * <p>This overload is unsupported; use
         * {@link #atTimestamp(long, io.delta.kernel.Snapshot)} so a latest snapshot is
         * available for boundary clamping.
         */
        static CommitBoundary atTimestamp(long timestampMillis) {
            throw new UnsupportedOperationException(
                "CommitBoundary.atTimestamp(long) requires a snapshot for boundary "
                    + "clamping. Use atTimestamp(long, Snapshot) instead.");
        }

        /**
         * Build a timestamp-based commit boundary resolved against {@code snapshot}.
         */
        static CommitBoundary atTimestamp(long timestampMillis, io.delta.kernel.Snapshot snapshot) {
            return io.delta.kernel.internal.commitrange.CommitBoundaryImpl
                .forTimestamp(timestampMillis, snapshot);
        }

        /** @return whether this boundary is version-based. */
        boolean isVersion();

        /** @return whether this boundary is timestamp-based. */
        boolean isTimestamp();

        /**
         * Return the version.
         *
         * @throws IllegalStateException if this boundary is timestamp-based
         */
        long getVersion();

        /**
         * Return the timestamp.
         *
         * @throws IllegalStateException if this boundary is version-based
         */
        long getTimestamp();

        /**
         * Return the snapshot used to resolve a timestamp boundary.
         *
         * @throws IllegalStateException if this boundary is version-based
         */
        io.delta.kernel.Snapshot getLatestSnapshot();
    }
}
