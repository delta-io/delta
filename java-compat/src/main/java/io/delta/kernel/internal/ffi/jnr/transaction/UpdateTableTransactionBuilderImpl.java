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

package io.delta.kernel.internal.ffi.jnr.transaction;

import io.delta.kernel.internal.ffi.jnr.JnrEngine;
import io.delta.kernel.internal.ffi.jnr.JnrSnapshot;
import io.delta.kernel.internal.ffi.jnr.JnrTransaction;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;

import java.util.Objects;

/**
 * FFI-backed drop-in implementation of {@link UpdateTableTransactionBuilder}, returned
 * by {@code Snapshot.buildUpdateTableTransaction} when the FFI
 * backend is selected.
 *
 * <p>Stages configuration until build, then constructs the native builder with immutable commit
 * intent. Configuration remains available after the loading engine closes; build uses the supplied
 * execution engine. Keep the snapshot and execution engine open for the transaction lifetime.
 *
 * <p>Rejects {@link Operation#CREATE_TABLE} and {@link Operation#REPLACE_TABLE} at
 * <em>construction</em> -- an existing-table transaction is not the right surface for
 * those operations (use {@code TableManager.buildCreateTableTransaction}).
 *
 * <p>Native validation runs at build. A build attempt consumes the builder on success or failure;
 * argument validation before the attempt leaves it available for retry or close. The snapshot's
 * optional catalog committer is used at build; otherwise the transaction uses the filesystem
 * committer.
 */
public final class UpdateTableTransactionBuilderImpl
        implements UpdateTableTransactionBuilder {

    // === Instance state =============================================================

    private final Snapshot snapshot;
    private final String engineInfo;
    private final Operation operation;
    private boolean dataChange = true;
    private String applicationId;
    private long transactionVersion;
    private boolean usable = true;

    // === Construction ===============================================================

    public UpdateTableTransactionBuilderImpl(
            Snapshot snapshot, String engineInfo, Operation operation) {
        this.snapshot = Objects.requireNonNull(snapshot, "snapshot");
        this.engineInfo = Objects.requireNonNull(engineInfo, "engineInfo");
        this.operation = Objects.requireNonNull(operation, "operation");
        if (operation == Operation.CREATE_TABLE || operation == Operation.REPLACE_TABLE) {
            throw new IllegalArgumentException(
                "UpdateTableTransactionBuilder does not support " + operation
                    + "; use TableManager.buildCreateTableTransaction for CREATE / "
                    + "REPLACE TABLE.");
        }
        JnrSnapshot.require(snapshot);
    }

    // === UpdateTableTransactionBuilder ==============================================

    @Override
    public synchronized UpdateTableTransactionBuilder withDataChange(boolean dataChange) {
        ensureUsable();
        this.dataChange = dataChange;
        return this;
    }

    @Override
    public synchronized UpdateTableTransactionBuilder withTransactionId(
            String applicationId, long transactionVersion) {
        ensureUsable();
        this.applicationId = Objects.requireNonNull(applicationId, "applicationId");
        this.transactionVersion = transactionVersion;
        return this;
    }

    @Override
    public synchronized Transaction build(Engine engine) {
        ensureUsable();
        Objects.requireNonNull(engine, "engine");
        if (!(engine instanceof JnrEngine)) {
            throw new IllegalArgumentException(
                "FFI buildUpdateTableTransaction requires a JNR-backed Engine; got: "
                    + engine.getClass().getName()
                    + ". The SPI dispatched to the native backend but the engine was "
                    + "produced by a different backend -- check backend configuration.");
        }

        try (var nativeBuilder = JnrSnapshot.require(snapshot).newUpdateTransactionBuilder(
                engine, engineInfo, operation, dataChange)) {
            usable = false;
            if (applicationId != null) {
                nativeBuilder.withTransactionId(applicationId, transactionVersion);
            }
            return JnrTransaction.transactionFromSnapshot(engine, snapshot, nativeBuilder);
        }
    }

    @Override
    public synchronized void close() {
        usable = false;
    }

    // === Helpers ====================================================================

    private void ensureUsable() {
        if (!usable) {
            throw new IllegalStateException(
                "UpdateTableTransactionBuilderImpl has been closed or consumed. "
                    + "Obtain a fresh builder via Snapshot.buildUpdateTableTransaction.");
        }
    }
}
