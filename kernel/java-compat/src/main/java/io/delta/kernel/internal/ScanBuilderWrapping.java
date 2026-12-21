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

package io.delta.kernel.internal;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;

import io.delta.unified_kernel.StatsOptions;
import io.delta.kernel.nativeapi.PartitionValuesOptions;

import java.util.Objects;
import java.util.Optional;

/**
 * Pass-through {@link ScanBuilder} that intercepts {@link #build()} to wrap the
 * resulting {@link Scan} in a dropin {@link ScanImpl}. Used by
 * {@link SnapshotImpl#getScanBuilder()} so callers always see a
 * {@code ScanImpl} (the public FQCN) regardless of which backend produced the
 * underlying scan.
 *
 * <p>The {@code with*} setters mutate {@code inner} in place because the native
 * {@code JnrScanBuilder} replaces its handle and returns {@code this}, while the
 * JVM {@code JvmScanBuilder} returns a fresh builder. Capturing the returned
 * reference covers both contracts.
 */
final class ScanBuilderWrapping implements ScanBuilder {

    private ScanBuilder inner;

    /**
     * Last predicate passed to {@link #withFilter(Predicate)}. Retained for reflective
     * inspection by callers ({@code getDeclaredField("predicate")}); the field name is
     * part of the compatibility contract -- the same way it is read back from
     * {@code JvmScanBuilder}. Field name and type
     * ({@code Optional<Predicate>}) must match that sibling.
     */
    @SuppressWarnings("unused")  // read reflectively by callers; field name is API
    private Optional<Predicate> predicate = Optional.empty();

    ScanBuilderWrapping(ScanBuilder inner) {
        this.inner = Objects.requireNonNull(inner, "inner");
    }

    @Override
    public ScanBuilder withFilter(Predicate predicate) {
        inner = inner.withFilter(predicate);
        this.predicate = Optional.ofNullable(predicate);
        return this;
    }

    @Override
    public ScanBuilder withReadSchema(StructType readSchema) {
        inner = inner.withReadSchema(readSchema);
        return this;
    }

    @Override
    public ScanBuilder withCorrelationId(String correlationId) {
        inner = inner.withCorrelationId(correlationId);
        return this;
    }

    @Override
    public ScanBuilder withStats(StatsOptions options) {
        // Stats options are native-only. JnrScanBuilder overrides this signature, so the
        // call dispatches to the native builder; the JVM backend inherits the interface
        // default, which throws.
        inner = inner.withStats(options);
        return this;
    }

    @Override
    public ScanBuilder withPartitionValues(PartitionValuesOptions options) {
        inner = inner.withPartitionValues(options);
        return this;
    }

    @Override
    public Scan build() {
        return new ScanImpl(inner.build());
    }

    @Override
    public void close() {
        inner.close();
    }
}
