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

package io.delta.kernel.transaction;

import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;

/**
 * Drop-in wrapper interface for {@code io.delta.kernel.transaction.UpdateTableTransactionBuilder}.
 *
 * <p>Returned by {@code Snapshot.buildUpdateTableTransaction(...)}. Both FFI and JVM
 * backends provide an impl via their respective {@code TableManagerSpi}; see
 * {@code io.delta.kernel.internal.ffi.jnr.transaction.UpdateTableTransactionBuilderImpl} for the FFI
 * impl.
 *
 * <p>Keep the source snapshot open through build and transaction use. Closing an unbuilt native
 * compatibility builder prevents further configuration or build; closing a built builder is
 * harmless. Closing a JVM builder is a no-op.
 *
 * <p><b>Abridged surface:</b> this builder exposes {@code build}, {@code withDataChange},
 * and {@code withTransactionId}. The remaining configuration methods
 * ({@code withUpdatedSchema}, {@code withTablePropertiesAdded},
 * {@code withTablePropertiesRemoved}, {@code withClusteringColumns},
 * {@code withMaxRetries}, {@code withLogCompactionInterval}) stay on the backing
 * kernel builder.
 */
public interface UpdateTableTransactionBuilder extends AutoCloseable {

    /**
     * Sets whether this transaction changes logical table contents. The initial value comes from
     * {@code Snapshot.buildUpdateTableTransaction}, whose two-argument overload defaults to
     * {@code true}.
     * Use {@code false} for rewrites that preserve logical contents, such as compaction.
     * The last value supplied before {@link #build(Engine)} wins.
     *
     * <p>Both values are supported on the native backend. The JVM backend accepts {@code true}
     * and throws {@link UnsupportedOperationException} for {@code false}, because its kernel
     * has no transaction-wide data-change setting.
     *
     * @return this builder
     */
    UpdateTableTransactionBuilder withDataChange(boolean dataChange);

    /**
     * Sets the idempotent-write transaction identifier ({@code applicationId},
     * {@code transactionVersion}) on the transaction, mapping to a Delta {@code SetTransaction}
     * action. On commit, a {@code transactionVersion} that is not greater than the last committed
     * version for {@code applicationId} makes the kernel raise
     * {@link io.delta.kernel.exceptions.ConcurrentTransactionException}, which callers treat as an
     * idempotent skip (e.g. streaming epoch replay).
     *
     * <p>Supported on both JVM and native backends.
     */
    UpdateTableTransactionBuilder withTransactionId(String applicationId, long transactionVersion);

    /**
     * Builds a transaction with the supplied execution engine. A native build attempt consumes
     * the builder even if validation fails. Close an unbuilt builder after an earlier failure.
     *
     * @param engine engine used to construct and operate the transaction
     * @return an owned transaction
     */
    Transaction build(Engine engine);

    /** Closes the builder; repeated calls are harmless. */
    @Override
    default void close() {}
}
