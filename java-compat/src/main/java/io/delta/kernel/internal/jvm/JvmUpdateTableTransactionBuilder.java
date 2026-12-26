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
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;

import java.util.Objects;

/**
 * JVM-kernel-backed {@link UpdateTableTransactionBuilder} wrapping
 * {@code kerneljvm.transaction.UpdateTableTransactionBuilder}.
 *
 * <p>Forwards {@link #build(Engine)} and {@link #withTransactionId} to the kerneljvm delegate.
 * {@link #withDataChange} accepts only the default {@code true} intent. Other builder methods
 * ({@code withUpdatedSchema}, {@code withTablePropertiesAdded}, etc.) remain on the delegate.
 */
public final class JvmUpdateTableTransactionBuilder implements UpdateTableTransactionBuilder {

    private final kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder delegate;

    public JvmUpdateTableTransactionBuilder(
            kerneljvm.io.delta.kernel.transaction.UpdateTableTransactionBuilder delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public UpdateTableTransactionBuilder withDataChange(boolean dataChange) {
        if (!dataChange) {
            throw new UnsupportedOperationException(
                "JVM kernel backend does not support withDataChange(false). Use the native "
                    + "backend (-Ddelta.kernel.engine=jnr) for compaction and other rewrites "
                    + "that preserve logical table contents.");
        }
        return this;
    }

    @Override
    public UpdateTableTransactionBuilder withTransactionId(
            String applicationId, long transactionVersion) {
        // kerneljvm's withTransactionId returns a (possibly new) builder; wrap whatever it returns
        // so the wrapper-typed fluent chain continues.
        return new JvmUpdateTableTransactionBuilder(
            delegate.withTransactionId(applicationId, transactionVersion));
    }

    @Override
    public Transaction build(Engine engine) {
        try {
            return new JvmTransaction(
                delegate.build(JvmEngineDelegateAccess.require(engine)), engine);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }
}
