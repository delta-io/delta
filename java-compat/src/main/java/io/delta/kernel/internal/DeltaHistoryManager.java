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

package io.delta.kernel.internal;

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;

import java.util.List;
import java.util.Optional;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.DeltaHistoryManager}.
 *
 * <p>Static helpers for time-travel commit lookup ({@code getActiveCommitAtTimestamp})
 * and earliest-version queries ({@code getEarliestRecreatableCommit}, {@code getEarliestDeltaFile}).
 * All three dispatch to the active {@link io.delta.kernel.spi.HistorySpi}: the JVM backend
 * implements them against {@code kerneljvm.*}, while the FFI/JNR backend inherits the SPI's
 * throwing defaults.
 *
 * <p>Method signatures here use loose types ({@link Snapshot} instead of {@code SnapshotImpl},
 * {@link Object} instead of kernel-internal {@code Path}, raw {@link List} for catalog commits)
 * so callers compile without cascading dependencies on unwrapped classes.
 *
 * <p>The {@link Commit} inner class is a real value type (version + timestamp) that callers
 * return from their own commit-lookup helpers. It is implemented locally
 * (not delegated) since it has no behavior beyond two getters.
 */
public final class DeltaHistoryManager {

    private DeltaHistoryManager() {}

    /** Returned by the active-commit lookups. Wraps a (version, timestamp) pair. */
    public static final class Commit {
        private final long version;
        private final long timestamp;

        public Commit(long version, long timestamp) {
            this.version = version;
            this.timestamp = timestamp;
        }

        public long getVersion() {
            return version;
        }

        public long getTimestamp() {
            return timestamp;
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) return true;
            if (!(o instanceof Commit)) return false;
            Commit other = (Commit) o;
            return version == other.version && timestamp == other.timestamp;
        }

        @Override
        public int hashCode() {
            return Long.hashCode(version) * 31 + Long.hashCode(timestamp);
        }
    }

    public static Commit getActiveCommitAtTimestamp(
            Engine engine,
            Snapshot snapshot,
            Object logPath,
            long timestampMillis,
            boolean mustBeRecreatable,
            boolean canReturnLastCommit,
            boolean canReturnEarliestCommit,
            List<?> catalogCommits) {
        return io.delta.kernel.spi.HistorySpiHolder.INSTANCE.getActiveCommitAtTimestamp(
            engine, Snapshots.unwrap(snapshot), logPath, timestampMillis,
            mustBeRecreatable, canReturnLastCommit, canReturnEarliestCommit, catalogCommits);
    }

    public static long getEarliestRecreatableCommit(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        return io.delta.kernel.spi.HistorySpiHolder.INSTANCE.getEarliestRecreatableCommit(
            engine, logPath, earliestRatifiedCommitVersion);
    }

    public static long getEarliestDeltaFile(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        return io.delta.kernel.spi.HistorySpiHolder.INSTANCE.getEarliestDeltaFile(
            engine, logPath, earliestRatifiedCommitVersion);
    }
}
