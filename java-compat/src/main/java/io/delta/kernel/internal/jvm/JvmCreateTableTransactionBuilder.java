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

import io.delta.kernel.Transaction;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.DataLayoutSpec;

import java.util.Map;
import java.util.Objects;

/**
 * JVM-kernel-backed {@link CreateTableTransactionBuilder} wrapping
 * {@code kerneljvm.transaction.CreateTableTransactionBuilder}.
 *
 * <p>The wrapper interface exposes {@link #withTableProperties} + {@link #build(Engine)};
 * this impl forwards both. The kerneljvm builder has more surface ({@code withDataLayoutSpec},
 * {@code withMaxRetries}, {@code withCommitter}) -- we don't expose those at the wrapper
 * level (not invoked by current callers).
 */
public final class JvmCreateTableTransactionBuilder implements CreateTableTransactionBuilder {

    // Non-final so we can rebind to the kerneljvm builder's return value: the kerneljvm builder
    // mutates in place and returns `this`, but we reassign defensively so a future move to
    // an immutable-builder shape doesn't silently drop configuration here.
    private kerneljvm.io.delta.kernel.transaction.CreateTableTransactionBuilder delegate;

    public JvmCreateTableTransactionBuilder(
            kerneljvm.io.delta.kernel.transaction.CreateTableTransactionBuilder delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public CreateTableTransactionBuilder withTableProperties(Map<String, String> properties) {
        this.delegate = delegate.withTableProperties(properties);
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withDataLayoutSpec(DataLayoutSpec dataLayoutSpec) {
        this.delegate = delegate.withDataLayoutSpec(dataLayoutSpec.toJavaKernel());
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withCommitter(Committer committer) {
        this.delegate = delegate.withCommitter(JvmCommitterFactory.unwrapOrNull(committer));
        return this;
    }

    @Override
    public Transaction build(Engine engine) {
        return new JvmTransaction(
            delegate.build(JvmEngineDelegateAccess.require(engine)), engine);
    }
}
