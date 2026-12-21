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

package io.delta.kernel.nativeapi;

import io.delta.kernel.engine.Engine;

/**
 * Represents a built create-table transaction that is ready to commit. Obtained by calling
 * {@link CreateTableTransactionBuilder#build(Engine)}.
 *
 * <p>The transaction holds a native handle that must be freed. Either call {@link #commit}
 * (which consumes the handle on the Rust side) or {@link #close} (which frees it without
 * committing). Safe to close after commit.
 *
 * @apiNote {@link #commit} returns the committed version as a {@code long} rather than a
 *     {@code TransactionCommitResult}; the FFI layer carries the version only.
 *     TODO: Surface post-commit hooks, transaction reports, and post-commit snapshots through
 *     the FFI layer.
 * @see CreateTableTransactionBuilder
 */
public interface CreateTableTransaction extends AutoCloseable {

    /**
     * Add user-controlled domain metadata to this CREATE TABLE transaction.
     *
     * <p>The table must enable the {@code domainMetadata} writer feature. System-controlled
     * domains whose names start with {@code delta.} are rejected by the kernel.
     *
     * @param domain the metadata domain name
     * @param configuration the domain's configuration payload
     */
    void withDomainMetadataAdded(String domain, String configuration);

    /**
     * Commit the table creation. Returns the committed version (always 0 for new tables).
     *
     * @apiNote Returns {@code long} instead of {@code TransactionCommitResult} because
     *     post-commit hooks, transaction reports, and post-commit snapshots are not
     *     available via the Rust FFI. No {@code dataActions} parameter is needed because
     *     CREATE TABLE is a metadata-only operation (the Rust FFI handles commit actions
     *     internally). The native transaction handle is consumed by the commit call as soon
     *     as the underlying FFI invocation returns (whether it succeeds or returns a Rust error),
     *     so commit retries on the same transaction instance are not supported.
     * @param engine the {@link Engine} to use for the commit
     * @return the committed version number (always 0)
     * @throws io.delta.kernel.exceptions.KernelException if the commit fails
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws io.delta.kernel.exceptions.APIException if commit is called more than once or after close
     */
    long commit(Engine engine);

    /**
     * Free the native transaction handle without committing. Safe to call multiple times
     * or after {@link #commit}.
     */
    @Override
    void close();
}
