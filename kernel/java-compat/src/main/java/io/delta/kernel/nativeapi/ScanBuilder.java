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

import io.delta.unified_kernel.StatsOptions;

import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;

import io.delta.kernel.visitor.expressions.ExpressionVisitor;
import io.delta.kernel.visitor.expressions.KernelExpressionVisitor;
import io.delta.kernel.visitor.schema.KernelSchemaVisitor;
import io.delta.kernel.visitor.schema.SchemaVisitor;

/**
 * Builder for configuring a {@link Scan} over a Delta table snapshot.
 *
 * <p>Native-backed scan builders also implement {@link io.delta.kernel.ScanBuilder}. The standard
 * Kernel methods accept {@link StructType} and {@link Predicate}; the visitor overloads here are
 * for callers that need to pass engine-specific schema or predicate types across the native
 * boundary.
 *
 * <p>Instances are not thread-safe. {@link #withReadSchema} and {@link #withFilter} consume and
 * replace the underlying Rust handle.
 */
public interface ScanBuilder extends io.delta.kernel.ScanBuilder {

    /**
     * Apply a column projection (read schema). Only the specified columns will be included
     * in the scan's logical schema.
     *
     * <p>Replaces any previously set schema. Uses a post-order visitor to encode the schema
     * across the C ABI -- see {@link SchemaVisitor} for the traversal contract.
     *
     * @param schema        the engine schema representing projected columns
     * @param schemaVisitor visitor that encodes {@code schema} into a kernel schema
     * @return {@code this} builder, for chaining
     */
    <S> ScanBuilder withReadSchema(S schema, SchemaVisitor<S> schemaVisitor);

    /**
     * Apply a predicate for file-level pruning. The kernel uses partition values and
     * column statistics to skip files that cannot satisfy the predicate.
     *
     * <p>Replaces any previously set predicate. Because file skipping is best-effort,
     * the kernel may not eliminate all files -- some files may still need row-level filtering.
     * Use {@link Scan#getRemainingFilter()} on the resulting {@link Scan} to retrieve the
     * residual data-column predicate that must still be applied at row level.
     *
     * @param predicate         the engine predicate to push down
     * @param expressionVisitor visitor that encodes {@code predicate} into a kernel predicate
     * @return {@code this} builder, for chaining
     */
    <T> ScanBuilder withFilter(T predicate, ExpressionVisitor<T> expressionVisitor);

    /**
     * Select what per-file statistics the resulting scan metadata carries.
     *
     * @param options which stats to emit; {@code null} is a no-op
     * @return {@code this} builder, for chaining
     */
    ScanBuilder withStats(StatsOptions options);

    /**
     * Select what partition-value representation the resulting scan metadata carries.
     *
     * @param options which partition-value representation to emit; {@code null} is a no-op
     * @return {@code this} builder, for chaining
     */
    ScanBuilder withPartitionValues(PartitionValuesOptions options);

    /** Copies an opaque ID into native scan metrics; an empty string clears it. */
    @Override
    ScanBuilder withCorrelationId(String correlationId);

    // === Convenience overloads matching io.delta.kernel.ScanBuilder ============

    /**
     * Apply a column projection using a {@link StructType}.
     * API-parity overload matching {@code io.delta.kernel.ScanBuilder#withReadSchema(StructType)}.
     *
     * <p>Supports the type set in {@link KernelSchemaVisitor}; schemas containing ArrayType
     * or MapType fields throw.
     * TODO: Support ArrayType and MapType fields in the read schema.
     *
     * @param readSchema subset of columns to read from the Delta table
     * @return this builder, for chaining
     */
    default ScanBuilder withReadSchema(StructType readSchema) {
        return withReadSchema(readSchema, KernelSchemaVisitor.INSTANCE);
    }

    /**
     * Apply a filter predicate using a {@link Predicate}.
     * API-parity overload matching {@code io.delta.kernel.ScanBuilder#withFilter(Predicate)}.
     *
     * <p>Not all Predicate operators and Literal types are supported; see
     * {@link KernelExpressionVisitor} for the supported subset. Unsupported
     * constructs throw {@link UnsupportedOperationException}.
     *
     * @param predicate a {@link Predicate} to prune the metadata or data
     * @return this builder, for chaining
     */
    default ScanBuilder withFilter(Predicate predicate) {
        return withFilter(predicate, KernelExpressionVisitor.INSTANCE);
    }

    /**
     * Consume this builder and produce a {@link Scan}.
     *
     * <p>After calling {@code build()}, this builder must not be used again for
     * {@link #withReadSchema} or {@link #withFilter} calls. Calling {@link #close()} after
     * {@code build()} is a safe no-op, so try-with-resources is encouraged.
     *
     * @return a {@link Scan} configured with any schema/predicate set on this builder
     */
    Scan build();

    /**
     * Release the native scan builder handle without building a scan.
     *
     * <p>Only call this if you will not call {@link #build()}. Calling {@code close()} after
     * {@link #build()} is a no-op (the handle was already consumed).
     */
    @Override
    void close();

    // TODO: Add buildPaginated(long pageSize, Optional<Row> pageToken) for paginated scan support.
    // See io.delta.kernel.ScanBuilder#buildPaginated.
}
