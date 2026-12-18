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

package io.delta.kernel.internal.jvm.spi;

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

import io.delta.kernel.internal.jvm.JvmCommitBoundaryAdapter;
import io.delta.kernel.internal.jvm.JvmCommitRangeBuilder;
import io.delta.kernel.internal.jvm.JvmCreateTableTransactionBuilder;
import io.delta.kernel.internal.jvm.JvmEngineDelegateAccess;
import io.delta.kernel.internal.jvm.JvmSnapshot;
import io.delta.kernel.internal.jvm.JvmSnapshotBuilder;
import io.delta.kernel.internal.jvm.JvmTransactionBuilder;
import io.delta.kernel.internal.jvm.JvmUpdateTableTransactionBuilder;

import java.util.Objects;

/**
 * JVM-kernel-backed implementation of {@link TableManagerSpi}.
 *
 * <p>Activated when the process selects {@link KernelBackend#JVM}. Delegates to
 * {@code kerneljvm.io.delta.kernel.TableManager} for snapshot loading; bridges results
 * via {@link JvmSnapshot} / {@link JvmSnapshotBuilder}. Each call requires a JVM-backed
 * {@link Engine} (constructed by {@link JvmDefaultEngineSpi}); FFI engines are rejected
 * with a clear {@link IllegalArgumentException} rather than a silent ClassCastException.
 *
 * <p>{@link #builderFrom(Engine, Snapshot)} is unsupported on the JVM backend because
 * {@code kerneljvm.TableManager} has no equivalent factory -- the native backend exposes it
 * via the Rust kernel's {@code get_snapshot_builder_from} symbol, which has no JVM
 * counterpart. Callers that need incremental log replay must stay on the native backend.
 */
public final class JvmTableManagerSpi implements TableManagerSpi {

    public JvmTableManagerSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JVM.id();
    }

    @Override
    public Snapshot loadSnapshot(Engine engine, String tablePath) {
        try (SnapshotBuilder builder = builder(engine, tablePath)) {
            return builder.build();
        }
    }

    @Override
    public SnapshotBuilder builder(Engine engine, String tablePath) {
        Objects.requireNonNull(tablePath, "tablePath");
        return new JvmSnapshotBuilder(
            kerneljvm.io.delta.kernel.TableManager.loadSnapshot(tablePath), engine);
    }

    @Override
    public SnapshotBuilder builderFrom(Engine engine, Snapshot existingSnapshot) {
        throw new UnsupportedOperationException(
            "JVM kernel backend does not support TableManager.builderFrom; "
                + "kerneljvm.TableManager exposes no equivalent of the FFI "
                + "get_snapshot_builder_from. Use the native backend if incremental "
                + "log replay is required.");
    }

    @Override
    public CreateTableTransactionBuilder buildCreateTableTransaction(
            String tablePath, StructType schema, String engineInfo) {
        return new JvmCreateTableTransactionBuilder(
            kerneljvm.io.delta.kernel.TableManager.buildCreateTableTransaction(
                tablePath, schema.toJavaKernelType(), engineInfo));
    }

    @Override
    public UpdateTableTransactionBuilder buildUpdateTableTransaction(
            Snapshot snapshot, String engineInfo, Operation operation) {
        return new JvmUpdateTableTransactionBuilder(
            JvmSnapshot.require(snapshot).kerneljvmDelegate()
                .buildUpdateTableTransaction(engineInfo, operation.unwrap()));
    }

    @Override
    public TransactionBuilder createTransactionBuilder(
            Engine engine, String tablePath, String engineInfo, Operation operation) {
        kerneljvm.io.delta.kernel.engine.Engine kjvmEngine =
            JvmEngineDelegateAccess.require(engine);
        return new JvmTransactionBuilder(
            kerneljvm.io.delta.kernel.Table.forPath(kjvmEngine, tablePath)
                .createTransactionBuilder(kjvmEngine, engineInfo, operation.unwrap()));
    }

    @Override
    public CommitRangeBuilder loadCommitRange(
            String tablePath, CommitRangeBuilder.CommitBoundary startBoundary) {
        return new JvmCommitRangeBuilder(
            kerneljvm.io.delta.kernel.TableManager.loadCommitRange(
                tablePath, JvmCommitBoundaryAdapter.toKernel(startBoundary)));
    }

}
