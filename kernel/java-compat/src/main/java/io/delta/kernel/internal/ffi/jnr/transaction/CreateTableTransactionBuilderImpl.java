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

import io.delta.kernel.internal.ffi.jnr.JnrCreateTableTransactionBuilder;
import io.delta.kernel.internal.ffi.jnr.JnrEngine;
import io.delta.kernel.internal.util.LocalPaths;
import io.delta.kernel.nativeapi.CreateTableTransaction;

import io.delta.kernel.Transaction;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.transaction.DataLayoutSpec;
import io.delta.kernel.types.StructType;

import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * FFI-backed drop-in implementation of {@link CreateTableTransactionBuilder}, returned by
 * {@link io.delta.kernel.TableManager#buildCreateTableTransaction}.
 *
 * <p>The public contract takes no {@link Engine} at construction time (only at
 * {@link #build(Engine)}), so this class stages the schema, engine info, and table
 * properties in pure Java and defers the FFI-native {@code new_create_table_txn_builder} call
 * until build. Partition and clustering columns are staged as logical column references and
 * applied to the native builder before build, preserving nested clustering paths.
 *
 * <p><b>"Table already exists" semantics:</b> the Rust kernel's {@code create_table_txn_commit}
 * checks for an existing {@code _delta_log} directory at the target path and reports it with
 * message {@code "Table already exists at path: ..."}. It has no typed Java equivalent, so it
 * surfaces to callers as a generic {@code KernelException} carrying that message (and the
 * underlying {@code RustKernelException} as its cause).
 * TODO: Add a typed {@code TableAlreadyExistsException} to this drop-in layer.
 */
public final class CreateTableTransactionBuilderImpl
        implements CreateTableTransactionBuilder {

    // === Instance state =============================================================

    private final String tablePath;
    private final StructType schema;
    private final String engineInfo;

    // Insertion-ordered so that when the same key appears across multiple
    // withTableProperties(map) calls, the last-writer-wins replay order at build time is
    // deterministic rather than relying on HashMap's unspecified iteration order.
    private final Map<String, String> stagedProperties = new LinkedHashMap<>();

    private Committer stagedCommitter;
    private DataLayoutSpec stagedLayout = DataLayoutSpec.noDataLayout();

    private boolean built = false;

    // === Construction ===============================================================

    public CreateTableTransactionBuilderImpl(
            String tablePath, StructType schema, String engineInfo) {
        this.tablePath = Objects.requireNonNull(tablePath, "tablePath");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.engineInfo = Objects.requireNonNull(engineInfo, "engineInfo");
    }

    // === CreateTableTransactionBuilder ==============================================

    @Override
    public CreateTableTransactionBuilder withTableProperties(Map<String, String> properties) {
        ensureNotBuilt();
        if (properties == null) {
            return this;
        }
        for (Map.Entry<String, String> entry : properties.entrySet()) {
            String key = entry.getKey();
            String value = entry.getValue();
            String existing = stagedProperties.get(key);
            if (existing != null && !existing.equals(value)) {
                throw new IllegalArgumentException(
                    "Property '" + key + "' already set to '" + existing
                        + "'; cannot reassign to '" + value + "' on the same builder.");
            }
            stagedProperties.put(key, value);
        }
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withDataLayoutSpec(DataLayoutSpec dataLayoutSpec) {
        ensureNotBuilt();
        Objects.requireNonNull(dataLayoutSpec, "dataLayoutSpec");
        if (dataLayoutSpec.hasPartitioning()) {
            stagedLayout = DataLayoutSpec.partitioned(copyColumns(
                dataLayoutSpec.getPartitionColumns()));
        } else if (dataLayoutSpec.hasClustering()) {
            List<Column> columns = copyColumns(dataLayoutSpec.getClusteringColumns());
            stagedLayout = DataLayoutSpec.clustered(columns);
        } else {
            stagedLayout = DataLayoutSpec.noDataLayout();
        }
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withCommitter(Committer committer) {
        ensureNotBuilt();
        this.stagedCommitter = Objects.requireNonNull(committer, "committer");
        return this;
    }

    @Override
    public Transaction build(Engine engine) {
        ensureNotBuilt();
        Objects.requireNonNull(engine, "engine");

        // Rust's try_parse_uri errors with "Path does not exist" for local paths whose
        // directory is missing, whereas the JVM backend implicitly creates the directory.
        // Create it here so the FFI backend matches that implicit-create behavior.
        // See LocalPaths.createIfMissing.
        LocalPaths.createIfMissing(tablePath);

        // `built = true` is set only after the FFI work succeeds so a pre-FFI failure
        // (mkdir, native-library missing, etc.) leaves the wrapper re-usable.
        //
        // JNR is the sole native backend; a non-JNR engine reaching here means the SPI
        // router picked the wrong backend upstream.
        if (!(engine instanceof JnrEngine)) {
            throw new IllegalArgumentException(
                "Native CREATE TABLE requires a JNR-backed Engine; got: "
                    + engine.getClass().getName()
                    + ". Non-native flows use the JVM backend, which has its own "
                    + "CreateTableTransactionBuilder.");
        }
        io.delta.kernel.nativeapi.CreateTableTransactionBuilder internalBuilder =
            JnrCreateTableTransactionBuilder.create(engine, tablePath, schema, engineInfo);
        boolean transferredOwnership = false;
        try {
            for (Map.Entry<String, String> entry : stagedProperties.entrySet()) {
                internalBuilder.withTableProperty(entry.getKey(), entry.getValue());
            }
            if (stagedLayout.hasPartitioning()) {
                internalBuilder.withPartitionColumns(stagedLayout.getPartitionColumnsAsStrings());
            } else if (stagedLayout.hasClustering()) {
                internalBuilder.withClusteringColumns(stagedLayout.getClusteringColumns());
            }
            CreateTableTransaction internalTxn = stagedCommitter == null
                ? internalBuilder.build(engine)
                : internalBuilder.buildWithCommitter(engine, stagedCommitter);
            try {
                // CreateTableTransactionImpl implements both nativeapi CreateTableTransaction
                // and io.delta.kernel.Transaction, so the cast is safe.
                Transaction wrapped = (Transaction) internalTxn;
                transferredOwnership = true;
                built = true;
                return wrapped;
            } catch (Throwable t) {
                // The cast / return path failed after the native transaction handle was
                // allocated: close the txn handle so the native resource isn't leaked.
                try {
                    internalTxn.close();
                } catch (Throwable closeFailure) {
                    t.addSuppressed(closeFailure);
                }
                throw t;
            }
        } finally {
            if (!transferredOwnership) {
                internalBuilder.close();
            }
        }
    }

    // === Helpers ====================================================================

    private static List<Column> copyColumns(List<Column> columns) {
        return columns.stream().map(column -> new Column(column.getNames().clone())).toList();
    }

    private void ensureNotBuilt() {
        if (built) {
            throw new IllegalStateException(
                "CreateTableTransactionBuilderImpl already built; cannot reconfigure or "
                    + "rebuild. Obtain a fresh builder via "
                    + "TableManager.buildCreateTableTransaction.");
        }
    }
}
