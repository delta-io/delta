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
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.TransactionBuilder;
import io.delta.kernel.types.StructType;

import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * JVM-kernel-backed {@link TransactionBuilder} (the top-level fluent builder used by
 * {@link io.delta.kernel.Table#createTransactionBuilder}). Wraps
 * {@code kerneljvm.io.delta.kernel.TransactionBuilder} (the kerneljvm equivalent at
 * the top-level package, distinct from {@code kerneljvm.transaction.UpdateTableTransactionBuilder}).
 */
public final class JvmTransactionBuilder implements TransactionBuilder {

    // Non-final so we can rebind to the kerneljvm builder's return value (defensive against
    // a future move to an immutable-builder shape; the kerneljvm builder returns `this`).
    private kerneljvm.io.delta.kernel.TransactionBuilder delegate;

    public JvmTransactionBuilder(kerneljvm.io.delta.kernel.TransactionBuilder delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public TransactionBuilder withSchema(Engine engine, StructType schema) {
        this.delegate = delegate.withSchema(
            JvmEngineDelegateAccess.require(engine), schema.toJavaKernelType());
        return this;
    }

    @Override
    public TransactionBuilder withPartitionColumns(Engine engine, List<String> partitionColumns) {
        this.delegate = delegate.withPartitionColumns(
            JvmEngineDelegateAccess.require(engine), partitionColumns);
        return this;
    }

    @Override
    public TransactionBuilder withTableProperties(Engine engine, Map<String, String> properties) {
        this.delegate = delegate.withTableProperties(
            JvmEngineDelegateAccess.require(engine), properties);
        return this;
    }

    @Override
    public Transaction build(Engine engine) {
        return new JvmTransaction(
            delegate.build(JvmEngineDelegateAccess.require(engine)), engine);
    }
}
