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

import java.util.Objects;

/** Controls whether a snapshot build advances a stale CRC by replaying later commits. */
public final class IncrementalReplay {
    /** The replay modes supported by the native snapshot builder. */
    public enum Kind {
        /** Leave a stale CRC unchanged. */
        DISABLED,
        /** Replay at most the configured number of commits. */
        UP_TO_COMMITS,
        /** Replay all commits needed to advance a stale CRC. */
        UNLIMITED
    }

    private static final IncrementalReplay DISABLED =
        new IncrementalReplay(Kind.DISABLED, 0);
    private static final IncrementalReplay UNLIMITED =
        new IncrementalReplay(Kind.UNLIMITED, 0);

    private final Kind kind;
    private final long maxCommits;

    private IncrementalReplay(Kind kind, long maxCommits) {
        this.kind = kind;
        this.maxCommits = maxCommits;
    }

    /** Do not advance a stale CRC. This is the default mode. */
    public static IncrementalReplay disabled() { return DISABLED; }

    /**
     * Advance a stale CRC only when it is at most {@code maxCommits} versions behind the target.
     * A budget of zero has the same effect as {@link #disabled()}. Use {@link #unlimited()}
     * when no finite Java {@code long} budget is needed.
     *
     * @throws IllegalArgumentException if {@code maxCommits} is negative
     */
    public static IncrementalReplay upToCommits(long maxCommits) {
        if (maxCommits < 0) {
            throw new IllegalArgumentException("maxCommits must be nonnegative: " + maxCommits);
        }
        return new IncrementalReplay(Kind.UP_TO_COMMITS, maxCommits);
    }

    /** Advance a stale CRC regardless of how many commits must be replayed. */
    public static IncrementalReplay unlimited() { return UNLIMITED; }

    /** Return the replay mode. */
    public Kind getKind() { return kind; }

    /**
     * Return the commit budget for {@link Kind#UP_TO_COMMITS}.
     *
     * @throws IllegalStateException if this mode has no commit budget
     */
    public long maxCommits() {
        if (kind != Kind.UP_TO_COMMITS) {
            throw new IllegalStateException("Only UP_TO_COMMITS has a commit budget");
        }
        return maxCommits;
    }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof IncrementalReplay)) {
            return false;
        }
        IncrementalReplay that = (IncrementalReplay) other;
        return kind == that.kind && maxCommits == that.maxCommits;
    }

    @Override
    public int hashCode() { return Objects.hash(kind, maxCommits); }

    @Override
    public String toString() {
        return kind == Kind.UP_TO_COMMITS ? kind + "(" + maxCommits + ")" : kind.toString();
    }
}
