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

import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.StructType;

import java.util.List;
import java.util.Map;

import io.delta.kernel.internal.ffi.jnr.JnrCreateTableTransactionBuilder;
import io.delta.kernel.visitor.schema.KernelSchemaVisitor;

/**
 * Builder for creating a new Delta table with a given schema and optional table properties.
 *
 * <p>Usage:
 * <pre>{@code
 * StructType schema = new StructType()
 *     .add("id", IntegerType.INTEGER, false)
 *     .add("name", StringType.STRING, true);
 *
 * try (CreateTableTransactionBuilder builder =
 *         CreateTableTransactionBuilder.create(engine, path, schema)) {
 *     builder.withTableProperty("delta.appendOnly", "true")
 *            .withTableProperty("delta.logRetentionDuration", "interval 30 days");
 *     try (CreateTableTransaction txn = builder.build(engine)) {
 *         long version = txn.commit(engine);
 *     }
 * }
 * }</pre>
 *
 * <p>The builder must be either built or closed. Closing without building frees the native
 * builder handle without writing anything. Building consumes the builder; further calls to
 * any setter or {@link #build} will throw.
 *
 * @apiNote Two contract points for callers:
 *     (1) the static factory {@link #create} requires {@link Engine} at construction time
 *     because the Rust FFI needs the engine handle for error reporting;
 *     (2) the builder is {@link AutoCloseable} because it owns a native handle.
 * @see CreateTableTransaction
 * @see Snapshot
 */
public interface CreateTableTransactionBuilder extends AutoCloseable {

    /**
     * Default engine info string used when no explicit value is provided.
     */
    String DEFAULT_ENGINE_INFO = "delta-kernel-java-compat";

    /**
     * Create a new table builder for the given path, schema, and engine info string.
     *
     * <p>The schema is encoded into the Rust kernel via the visitor pattern
     * ({@link KernelSchemaVisitor}).
     *
     * @param engine     the {@link Engine} instance to use
     * @param path       the filesystem path where the Delta table will be created
     * @param schema     the table schema
     * @param engineInfo the engine info string written to the Delta log commit info
     * @return a new {@link CreateTableTransactionBuilder} instance
     * @throws io.delta.kernel.exceptions.KernelException if the Rust kernel rejects the arguments
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     */
    static CreateTableTransactionBuilder create(
            Engine engine, String path, StructType schema, String engineInfo) {
        // JNR is the sole native backend.
        return JnrCreateTableTransactionBuilder.create(engine, path, schema, engineInfo);
    }

    /**
     * Create a new table builder for the given path and schema, using the default
     * engine info string ({@value #DEFAULT_ENGINE_INFO}).
     *
     * @param engine the {@link Engine} instance to use
     * @param path   the filesystem path where the Delta table will be created
     * @param schema the table schema
     * @return a new {@link CreateTableTransactionBuilder} instance
     * @throws io.delta.kernel.exceptions.KernelException if the Rust kernel rejects the arguments
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     */
    static CreateTableTransactionBuilder create(Engine engine, String path, StructType schema) {
        return create(engine, path, schema, DEFAULT_ENGINE_INFO);
    }

    /**
     * Set a table property on the builder.
     *
     * @param key   the table property key (e.g., {@code "delta.appendOnly"})
     * @param value the table property value
     * @return this builder, for chaining
     * @throws io.delta.kernel.exceptions.KernelException if Rust rejects the property
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     */
    CreateTableTransactionBuilder withTableProperty(String key, String value);

    /**
     * Set multiple table properties at once. Convenience wrapper that calls
     * {@link #withTableProperty(String, String)} for each entry.
     *
     * @apiNote Unlike {@code io.delta.kernel.transaction.CreateTableTransactionBuilder}, this
     * method does not reject duplicate keys -- if the map contains a key that was already set
     * via {@link #withTableProperty}, the last value wins. This matches the Rust FFI's
     * per-property setter semantics.
     *     Entries are applied in {@link Map#forEach} iteration order, which follows the map's
     *     entry-set iterator (unspecified for typical hash-based maps). Use
     *     {@link java.util.LinkedHashMap} when a deterministic ordering matters.
     */
    default CreateTableTransactionBuilder withTableProperties(Map<String, String> properties) {
        properties.forEach(this::withTableProperty);
        return this;
    }

    /**
     * Sets ordered top-level logical partition columns, replacing any prior layout.
     * The kernel requires at least one column and validates the layout at build.
     */
    CreateTableTransactionBuilder withPartitionColumns(List<String> columns);

    /**
     * Sets ordered logical clustering column paths, replacing any prior layout.
     * Paths contain literal field-name segments, including nested fields. An empty list is
     * accepted to create a clustered table with no initial clustering columns; the kernel
     * validates the layout at build.
     */
    CreateTableTransactionBuilder withClusteringColumns(List<Column> columns);

    /**
     * Build the transaction from this builder. Consumes the builder handle -- further calls
     * to any setter or {@link #build(Engine)} will throw.
     *
     * @param engine the {@link Engine} to use for building the transaction
     * @return a {@link CreateTableTransaction} ready to commit
     * @throws io.delta.kernel.exceptions.KernelException if the build fails
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws io.delta.kernel.exceptions.APIException if build is called more than once or after close
     */
    CreateTableTransaction build(Engine engine);

    /**
     * Build the transaction, committing through {@code committer} rather than the kernel's
     * default filesystem committer. Required for catalog-managed tables, whose commits must go
     * to the catalog. Consumes the builder handle, as {@link #build(Engine)} does.
     *
     * @param engine    the {@link Engine} to use for building the transaction
     * @param committer the catalog committer to commit through
     * @return a {@link CreateTableTransaction} ready to commit
     * @throws io.delta.kernel.exceptions.KernelException if the build fails
     * @throws io.delta.kernel.exceptions.KernelEngineException if the underlying engine/IO layer
     *     fails (note: this is not a {@code KernelException} subtype)
     * @throws io.delta.kernel.exceptions.APIException if build is called more than once or after close
     */
    CreateTableTransaction buildWithCommitter(Engine engine, Committer committer);

    /**
     * Free the native builder without building. Safe to call multiple times or after
     * {@link #build}.
     */
    @Override
    void close();
}
