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

package io.delta.kernel.internal.ffi.jnr;

import java.util.Objects;
import java.util.Optional;

import io.delta.unified_kernel.CommittedTransaction;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.internal.Snapshots;

/** Owns a unified commit result and returns independently owned snapshots. */
final class JnrTransactionCommitResult extends TransactionCommitResult {
    private final CommittedTransaction delegate;
    private final JnrEngine engine;
    private final Committer committer;

    /** Takes ownership of the commit result on successful construction. */
    JnrTransactionCommitResult(
            CommittedTransaction delegate, JnrEngine engine, Committer committer) {
        super(Objects.requireNonNull(delegate, "delegate").version());
        this.delegate = delegate;
        this.engine = engine;
        this.committer = committer;
    }

    @Override
    protected Optional<Snapshot> postCommitSnapshot() {
        Optional<Snapshot> adapted = delegate.getPostCommitSnapshot()
            .map(value -> JnrSnapshot.fromKernelSnapshot(engine, value, committer));
        return DelegateCleanup.wrapOwned(adapted.orElse(null),
            () -> adapted.map(Snapshots::wrap));
    }

    @Override
    protected void closeResources() {
        delegate.close();
    }
}
