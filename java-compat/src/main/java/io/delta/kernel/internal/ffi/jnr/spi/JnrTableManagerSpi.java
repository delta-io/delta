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

package io.delta.kernel.internal.ffi.jnr.spi;

import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.TableManagerSpi;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.TransactionBuilder;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;
import io.delta.kernel.types.StructType;

import io.delta.kernel.internal.ffi.jnr.JnrCommitRangeBuilder;
import io.delta.kernel.internal.ffi.jnr.JnrSnapshot;
import io.delta.kernel.internal.ffi.jnr.JnrSnapshotBuilder;
import io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl;
import io.delta.kernel.internal.ffi.jnr.transaction.TransactionBuilderImpl;
import io.delta.kernel.internal.ffi.jnr.transaction.UpdateTableTransactionBuilderImpl;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/**
 * JNR-FFI-backed {@link TableManagerSpi}. Picked up by
 * {@code SpiLoader.loadFor(TableManagerSpi.class)} when the resolved
 * {@link KernelBackend} is {@link KernelBackend#JNR}.
 *
 * <p>Read, update, and CREATE TABLE paths are all JNR-native. The CREATE
 * TABLE flow returns the shared {@code CreateTableTransactionBuilderImpl}, which
 * dispatches on the engine type at {@code build(engine)} time and routes
 * JNR-backed engines through {@code JnrCreateTableTransactionBuilder}.
 *
 * <ul>
 *   <li>{@link #loadSnapshot}, {@link #builder}, {@link #builderFrom},
 *       {@link #buildUpdateTableTransaction},
 *       {@link #buildCreateTableTransaction},
 *       {@link #createTransactionBuilder}, {@link #loadCommitRange}: JNR-native
 *       (modulo the shared builder's engine-type dispatch).</li>
 * </ul>
 */
public final class JnrTableManagerSpi implements TableManagerSpi {

    public JnrTableManagerSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JNR.id();
    }

    @Override
    public Snapshot loadSnapshot(Engine engine, String tablePath) {
        return JnrSnapshot.create(engine, tablePath);
    }

    @Override
    public SnapshotBuilder builder(Engine engine, String tablePath) {
        return JnrSnapshotBuilder.create(engine, tablePath);
    }

    @Override
    public SnapshotBuilder builder(
            Engine engine, String tablePath, PathEncoding pathEncoding) {
        return JnrSnapshotBuilder.create(engine, tablePath, pathEncoding);
    }

    @Override
    public SnapshotBuilder builderFrom(Engine engine, Snapshot existingSnapshot) {
        if (!(existingSnapshot instanceof JnrSnapshot sourceSnapshot)) {
            throw new io.delta.kernel.exceptions.APIException(
                "TableManager.builderFrom requires a JNR-kernel-backed Snapshot; got: "
                    + (existingSnapshot == null ? "null" : existingSnapshot.getClass().getName()));
        }
        if (sourceSnapshot.isClosed()) {
            throw new io.delta.kernel.exceptions.APIException(
                "TableManager.builderFrom: snapshot is closed");
        }
        return JnrSnapshotBuilder.createFrom(engine, sourceSnapshot);
    }

    // === CREATE TABLE ===============================================================

    @Override
    public CreateTableTransactionBuilder buildCreateTableTransaction(
            String tablePath, StructType schema, String engineInfo) {
        // CreateTableTransactionBuilderImpl dispatches on engine type at
        // build(engine) time -- JNR engines route through JnrCreateTableTransactionBuilder.
        return new io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl(
            tablePath, schema, engineInfo);
    }

    @Override
    public TransactionBuilder createTransactionBuilder(
            Engine engine, String tablePath, String engineInfo, Operation operation) {
        // TransactionBuilderImpl ultimately delegates to the
        // CreateTableTransactionBuilderImpl above, which engine-dispatches at build time.
        return new io.delta.kernel.internal.ffi.jnr.transaction.TransactionBuilderImpl(
            tablePath, engineInfo, operation);
    }

    // === UPDATE TABLE: JNR-native =================================================

    @Override
    public UpdateTableTransactionBuilder buildUpdateTableTransaction(
            Snapshot snapshot, String engineInfo, Operation operation) {
        // UpdateTableTransactionBuilderImpl opens a JnrTransaction at build(engine)
        // time and guards against a non-JNR engine reaching the native path.
        return new io.delta.kernel.internal.ffi.jnr.transaction.UpdateTableTransactionBuilderImpl(
            snapshot, engineInfo, operation);
    }

    @Override
    public CommitRangeBuilder loadCommitRange(
            String tablePath, CommitRangeBuilder.CommitBoundary startBoundary) {
        return JnrCommitRangeBuilder.create(tablePath, startBoundary);
    }
}
