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

package io.delta.kernel;

import io.delta.kernel.nativeapi.PartitionValuesOptions;
import io.delta.unified_kernel.StatsOptions;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;

import java.util.Objects;

/**
 * Drop-in wrapper interface mirroring {@code io.delta.kernel.ScanBuilder}.
 *
 * <p>Builder for a {@link Scan}, optionally configured with a column projection and/or
 * a pushed-down filter predicate. Obtain an instance via
 * {@link Snapshot#getScanBuilder()} and call {@link #build()} to produce the scan.
 *
 * <p>The native implementation lives in {@code io.delta.kernel.internal.ffi.jnr.JnrScanBuilder},
 * which holds a native Rust scan-builder
 * handle. Each call to {@link #withFilter} or {@link #withReadSchema} consumes the
 * underlying handle and replaces it, so these methods must not be called concurrently or
 * after {@link #build()}. If you obtain a builder but decide not to build, call
 * {@link #close()} to release the handle:
 *
 * <pre>{@code
 * try (ScanBuilder builder = snapshot.getScanBuilder()) {
 *     // ... decide whether to build ...
 * }
 * }</pre>
 */
public interface ScanBuilder extends AutoCloseable {

    /**
     * Associates native metrics with a non-null opaque caller ID, replacing any previous ID; an
     * empty string clears it. Backends without native metric reporting ignore the ID.
     */
    default ScanBuilder withCorrelationId(String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        return this;
    }

    /**
     * Apply a filter predicate for file-level pruning. The kernel uses partition
     * values and column statistics to skip files that cannot satisfy the predicate.
     * Replaces any previously-set predicate.
     *
     * @param predicate the {@link Predicate} to push down for file pruning.
     * @return this builder, for chaining.
     */
    ScanBuilder withFilter(Predicate predicate);

    /**
     * Apply a column projection (read schema). Only the specified columns will be
     * included in the produced scan's logical schema. Replaces any previously-set
     * read schema.
     *
     * @param readSchema subset of columns to read from the Delta table.
     * @return this builder, for chaining.
     */
    ScanBuilder withReadSchema(StructType readSchema);

    /**
     * Select which per-file statistics the produced scan emits in its scan metadata.
     * Replaces the complete statistics selection. A null value leaves it unchanged on JNR.
     * Native-only: the JVM backend has no stats-options API, so the default throws.
     *
     * @param options the {@link StatsOptions} controlling struct/JSON stats emission.
     * @return this builder, for chaining.
     */
    default ScanBuilder withStats(StatsOptions options) {
        throw new UnsupportedOperationException(
            "withStats is only supported on the native (JNR) backend");
    }

    /**
     * Select what partition-value representation the produced scan emits in its scan metadata.
     * Native-only: the JVM backend has no partition-values-options API, so the default throws.
     *
     * @param options the {@link PartitionValuesOptions} controlling string-map/struct emission.
     * @return this builder, for chaining.
     */
    default ScanBuilder withPartitionValues(PartitionValuesOptions options) {
        throw new UnsupportedOperationException(
            "withPartitionValues is only supported on the native (JNR) backend");
    }

    /**
     * Consume this builder and produce a {@link Scan}. After calling {@code build()},
     * this builder must not be used again for {@link #withFilter} or
     * {@link #withReadSchema} calls. Calling {@link #close()} after {@code build()}
     * is a safe no-op.
     */
    Scan build();

    /**
     * Release the native builder handle without producing a scan. Calling
     * {@code close()} twice is a safe no-op; calling it after {@link #build()} is also
     * a no-op (the handle was already consumed).
     */
    @Override
    void close();
}
