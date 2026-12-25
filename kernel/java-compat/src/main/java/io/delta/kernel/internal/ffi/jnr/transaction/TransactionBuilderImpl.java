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

import io.delta.kernel.Operation;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.transaction.TransactionBuilder;
import io.delta.kernel.types.StructType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * FFI-backed drop-in implementation of {@link TransactionBuilder}, returned by
 * {@code Table.forPath(engine, path).createTransactionBuilder(engine, engineInfo, op)}.
 *
 * <p>Only {@link Operation#CREATE_TABLE} is supported: INSERT/UPDATE/MERGE throw
 * {@link UnsupportedOperationException} at {@link #build(Engine)}. All fluent methods stage
 * their inputs; the FFI native call happens inside {@link #build(Engine)} by delegating to
 * {@link CreateTableTransactionBuilderImpl}.
 *
 * <p>Fluent {@code withX(engine, ...)} methods capture their inputs but discard the
 * {@code engine} argument -- only the engine passed to {@link #build(Engine)} materializes
 * the FFI call. Callers that supply different engines across fluent + build see only the
 * build-time engine.
 */
public final class TransactionBuilderImpl implements TransactionBuilder {

    // === Instance state =============================================================

    private final String tablePath;
    private final String engineInfo;
    private final Operation operation;

    private StructType stagedSchema;
    private List<String> stagedPartitionColumns;
    private final Map<String, String> stagedProperties = new LinkedHashMap<>();

    private boolean built = false;

    // === Construction ===============================================================

    public TransactionBuilderImpl(String tablePath, String engineInfo, Operation operation) {
        this.tablePath = Objects.requireNonNull(tablePath, "tablePath");
        this.engineInfo = Objects.requireNonNull(engineInfo, "engineInfo");
        this.operation = Objects.requireNonNull(operation, "operation");
    }

    // === TransactionBuilder =========================================================

    @Override
    public TransactionBuilder withSchema(Engine engine, StructType schema) {
        ensureNotBuilt();
        this.stagedSchema = Objects.requireNonNull(schema, "schema");
        return this;
    }

    /**
     * Stages the partition columns. A null or empty list leaves the table unpartitioned.
     */
    @Override
    public TransactionBuilder withPartitionColumns(
            Engine engine, List<String> partitionColumns) {
        ensureNotBuilt();
        this.stagedPartitionColumns = partitionColumns;
        return this;
    }

    @Override
    public TransactionBuilder withTableProperties(
            Engine engine, Map<String, String> properties) {
        ensureNotBuilt();
        if (properties != null) {
            // Last-writer-wins replay at build time. Conflict detection is applied by
            // CreateTableTransactionBuilderImpl.withTableProperties once we delegate.
            stagedProperties.putAll(properties);
        }
        return this;
    }

    @Override
    public Transaction build(Engine engine) {
        ensureNotBuilt();
        Objects.requireNonNull(engine, "engine");

        if (operation != Operation.CREATE_TABLE) {
            throw new UnsupportedOperationException(
                "TransactionBuilderImpl.build only supports Operation.CREATE_TABLE on the "
                    + "native backend. Got: " + operation + ". The FFI writer path for "
                    + "INSERT/UPDATE/MERGE/REPLACE is not yet wired; use "
                    + "-Ddelta.kernel.engine=jvm for those flows.");
        }
        if (stagedSchema == null) {
            throw new IllegalStateException(
                "TransactionBuilderImpl.build: schema is required for CREATE_TABLE. "
                    + "Call .withSchema(engine, schema) before .build().");
        }
        built = true;

        // Delegate to the create-table builder: same FFI machinery, same staging
        // semantics for properties, same Rust path-validation. Consolidates the two entry
        // points into a single FFI code path.
        CreateTableTransactionBuilderImpl inner =
            new CreateTableTransactionBuilderImpl(tablePath, stagedSchema, engineInfo);
        inner.withTableProperties(stagedProperties);
        if (stagedPartitionColumns != null && !stagedPartitionColumns.isEmpty()) {
            inner.withDataLayoutSpec(DataLayoutSpec.partitioned(
                stagedPartitionColumns.stream().map(Column::new).toList()));
        }
        return inner.build(engine);
    }

    // === Helpers ====================================================================

    private void ensureNotBuilt() {
        if (built) {
            throw new IllegalStateException(
                "TransactionBuilderImpl already built; cannot reconfigure or rebuild. "
                    + "Obtain a fresh builder via Table.createTransactionBuilder.");
        }
    }
}
