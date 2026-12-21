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

package io.delta.kernel.spi;

import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.TransactionBuilder;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;
import io.delta.kernel.types.StructType;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

import java.util.Optional;

/**
 * Service provider interface backing {@link io.delta.kernel.TableManager}.
 *
 * <p>Lets the dropin layer construct FFI-backed {@link Snapshot} / {@link SnapshotBuilder}
 * instances without compile-time references to {@code io.delta.kernel.internal.*}. The jar
 * registers one or more implementations via
 * {@code META-INF/services/io.delta.kernel.spi.TableManagerSpi}; {@code TableManager}
 * picks the one whose {@link #backend()} matches the resolved {@link KernelBackend} on
 * first use.
 *
 * <p>Implementations must be thread-safe: {@code TableManager} caches a single instance for
 * the lifetime of the JVM and dispatches every call through it.
 */
public interface TableManagerSpi {

    /**
     * Identifies which {@link KernelBackend} this SPI provides. Defaults to the
     * native backend ({@code "jnr"}); the JVM backend overrides.
     */
    default String backend() {
        return KernelBackend.JNR.id();
    }

    /** Eagerly load the latest snapshot of {@code tablePath} via {@code engine}. */
    Snapshot loadSnapshot(Engine engine, String tablePath);

    /** Create a builder for the latest snapshot of {@code tablePath}. */
    SnapshotBuilder builder(Engine engine, String tablePath);

    /** Create a builder while preserving whether {@code tablePath} is already URL-encoded. */
    default SnapshotBuilder builder(
            Engine engine, String tablePath, PathEncoding pathEncoding) {
        return builder(engine, tablePath);
    }

    /** Create a builder seeded by an open snapshot for incremental log replay. */
    SnapshotBuilder builderFrom(Engine engine, Snapshot existingSnapshot);

    // === Static-factory dispatch surfaces (Pattern B: default throws) ==========
    //
    // These methods correspond to static factories on the public wrapper classes
    // (TableManager.buildCreateTableTransaction, TableManager.loadCommitRange,
    // Snapshot.buildUpdateTableTransaction, Table.createTransactionBuilder).
    // The wrapper static methods dispatch through this SPI so the JVM backend can
    // provide a real impl while the native backend inherits these defaults that throw
    // UnsupportedOperationException. JVM-backed callers get a working path via
    // JvmTableManagerSpi overrides.

    /**
     * Build a CREATE TABLE transaction builder. Default throws on the native backend
     * (writer-path stub); JVM backend overrides.
     */
    default CreateTableTransactionBuilder buildCreateTableTransaction(
            String tablePath, StructType schema, String engineInfo) {
        throw new UnsupportedOperationException(
            "TableManager.buildCreateTableTransaction is not yet implemented in the "
                + backend() + " backend (writer-path). "
                + "Use -Ddelta.kernel.engine=jvm or wait for FFI writer-path support.");
    }

    /**
     * Build an UPDATE TABLE transaction builder rooted at an existing snapshot.
     * Both JNR and JVM backends override; the default here only fires for future
     * backends that haven't wired a write path yet. The snapshot argument is the
     * wrapper {@link Snapshot}; impls cast to their backend-specific concrete type.
     */
    default UpdateTableTransactionBuilder buildUpdateTableTransaction(
            Snapshot snapshot, String engineInfo, Operation operation) {
        throw new UnsupportedOperationException(
            "Snapshot.buildUpdateTableTransaction not implemented in the "
                + backend() + " backend. Use -Ddelta.kernel.engine=jvm or "
                + "-Ddelta.kernel.engine=jnr.");
    }

    /**
     * Build a fluent {@link TransactionBuilder} for a path-bound table. Default throws
     * (native backend); JVM backend overrides.
     */
    default TransactionBuilder createTransactionBuilder(
            Engine engine, String tablePath, String engineInfo, Operation operation) {
        throw new UnsupportedOperationException(
            "Table.createTransactionBuilder is not yet implemented in the " + backend()
                + " backend (writer-path / catalog). "
                + "Use -Ddelta.kernel.engine=jvm or wait for FFI writer-path support.");
    }

    /**
     * Build a {@link CommitRangeBuilder} starting at {@code startBoundary}. Default
     * throws (native backend); JVM backend overrides.
     */
    default CommitRangeBuilder loadCommitRange(
            String tablePath, CommitRangeBuilder.CommitBoundary startBoundary) {
        throw new UnsupportedOperationException(
            "TableManager.loadCommitRange is not yet implemented in the " + backend()
                + " backend (commit-range / streaming). "
                + "Use -Ddelta.kernel.engine=jvm or wait for FFI streaming-path support.");
    }

    /**
     * Returns the result's post-commit snapshot. The result retains its backend and engine.
     */
    default Optional<Snapshot> postCommitSnapshot(TransactionCommitResult result) {
        return result.getPostCommitSnapshot();
    }
}
