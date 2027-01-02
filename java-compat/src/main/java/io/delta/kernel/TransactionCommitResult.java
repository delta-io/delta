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

import java.util.Optional;

/**
 * A committed version and the backend's optional post-commit snapshot.
 * Close the result after use, including when only reading its version. Returned snapshots are
 * independently owned and remain usable after the result is closed. Close each snapshot after use.
 */
public abstract class TransactionCommitResult implements AutoCloseable {

    private final long version;
    private boolean closed;

    /** Initializes a result with the committed version, which remains available after close. */
    protected TransactionCommitResult(long version) {
        this.version = version;
    }

    /** Version the transaction was committed at. */
    public final long getVersion() {
        return version;
    }

    /**
     * Returns an independently owned snapshot produced by this commit, when available.
     * Each call returns a separate owner that the caller must close. Keep the engine open
     * while using the snapshot.
     */
    public final synchronized Optional<Snapshot> getPostCommitSnapshot() {
        if (closed) throw new IllegalStateException("Commit result is closed");
        return postCommitSnapshot();
    }

    /** Returns the backend's snapshot while this result is open. */
    protected abstract Optional<Snapshot> postCommitSnapshot();

    /** Releases the resources owned by the backend. Called at most once. */
    protected void closeResources() {}

    /** Releases this result without closing returned snapshots. The version remains available. */
    @Override
    public final synchronized void close() {
        if (closed) return;
        closed = true;
        closeResources();
    }
}
