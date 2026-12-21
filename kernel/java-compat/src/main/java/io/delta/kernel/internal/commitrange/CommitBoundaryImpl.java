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

package io.delta.kernel.internal.commitrange;

import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;

import java.util.Objects;
import java.util.Optional;

/**
 * A version- or timestamp-based boundary for building a commit range.
 */
public final class CommitBoundaryImpl implements CommitRangeBuilder.CommitBoundary {

    private final boolean isVersion;
    private final long value;
    private final Optional<Snapshot> latestSnapshot;

    private CommitBoundaryImpl(
            boolean isVersion, long value, Optional<Snapshot> latestSnapshot) {
        if (!isVersion && !latestSnapshot.isPresent()) {
            throw new IllegalArgumentException(
                "A timestamp boundary requires the latest snapshot");
        }
        this.isVersion = isVersion;
        this.value = value;
        this.latestSnapshot = latestSnapshot;
    }

    /** Build a version boundary. */
    public static CommitRangeBuilder.CommitBoundary forVersion(long version) {
        if (version < 0) {
            throw new IllegalArgumentException(
                String.format("Version must be >= 0, but got: %d", version));
        }
        return new CommitBoundaryImpl(true, version, Optional.empty());
    }

    /** Build a timestamp boundary resolved against {@code snapshot}. */
    public static CommitRangeBuilder.CommitBoundary forTimestamp(
            long timestampMillis, Snapshot snapshot) {
        return new CommitBoundaryImpl(
            false,
            timestampMillis,
            Optional.of(Objects.requireNonNull(snapshot, "snapshot")));
    }

    /** @return whether this boundary is version-based. */
    @Override
    public boolean isVersion() {
        return isVersion;
    }

    /** @return whether this boundary is timestamp-based. */
    @Override
    public boolean isTimestamp() {
        return !isVersion;
    }

    /** Return the version, or throw when this is a timestamp boundary. */
    @Override
    public long getVersion() {
        if (!isVersion) {
            throw new IllegalStateException("This boundary is not version-based");
        }
        return value;
    }

    /** Return the timestamp, or throw when this is a version boundary. */
    @Override
    public long getTimestamp() {
        if (isVersion) {
            throw new IllegalStateException("This boundary is not timestamp-based");
        }
        return value;
    }

    /** Return the snapshot used to resolve a timestamp boundary. */
    @Override
    public Snapshot getLatestSnapshot() {
        if (isVersion) {
            throw new IllegalStateException("This boundary is not timestamp-based");
        }
        return latestSnapshot.get();
    }

    @Override
    public String toString() {
        if (isVersion) {
            return String.format("CommitBoundary{version=%d}", value);
        }
        return String.format(
            "CommitBoundary{timestamp=%d, latestSnapshot=%s}", value, latestSnapshot.get());
    }
}
