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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.Snapshots;

import java.util.Objects;
import java.util.Optional;

/** A JVM commit result with the engine needed to wrap its post-commit snapshot. */
public final class JvmTransactionCommitResult extends TransactionCommitResult {
    private final kerneljvm.io.delta.kernel.TransactionCommitResult delegate;
    private final Engine engine;

    /** Wraps a JVM result and retains the engine used by its snapshot. */
    public JvmTransactionCommitResult(
            kerneljvm.io.delta.kernel.TransactionCommitResult delegate, Engine engine) {
        super(Objects.requireNonNull(delegate, "delegate").getVersion());
        this.delegate = delegate;
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    protected Optional<Snapshot> postCommitSnapshot() {
        return delegate.getPostCommitSnapshot()
            .map(snapshot -> Snapshots.wrap(new JvmSnapshot(snapshot, engine)));
    }
}
