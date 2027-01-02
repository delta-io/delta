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

package io.delta.kernel.internal.ffi.jnr;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Supplier;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.unified_kernel.StatsOptions;
import io.delta.kernel.nativeapi.PartitionValuesOptions;
import io.delta.kernel.visitor.schema.SchemaVisitor;
import io.delta.kernel.visitor.schema.KernelSchemaVisitor;
import io.delta.kernel.visitor.expressions.ExpressionVisitor;
import io.delta.kernel.visitor.expressions.KernelExpressionVisitor;
import io.delta.unified_kernel.exceptions.RustException;

/** Java filter capture and visitor adaptation over the kernel scan builder. */
public final class JnrScanBuilder implements ScanBuilder {
    private final io.delta.unified_kernel.ScanBuilder delegate;
    private final JnrEngine engine;
    private Optional<Predicate> capturedPredicate = Optional.empty();

    JnrScanBuilder(io.delta.unified_kernel.ScanBuilder delegate, JnrEngine engine) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.engine = Objects.requireNonNull(engine, "engine");
    }

    @Override
    public synchronized <S> ScanBuilder withReadSchema(S schema, SchemaVisitor<S> visitor) {
        call(() -> delegate.withSchema(
            schema == null ? null : SchemaValueVisitor.convert(schema, visitor)));
        return this;
    }

    @Override
    public synchronized <P> ScanBuilder withFilter(P predicate, ExpressionVisitor<P> visitor) {
        call(() -> delegate.withPredicate(
            predicate == null ? null : ExpressionValueVisitor.convert(predicate, visitor)));
        if (visitor instanceof KernelExpressionVisitor && predicate instanceof Predicate value) {
            capturedPredicate = Optional.of(value);
        }
        return this;
    }

    @Override
    public ScanBuilder withReadSchema(StructType schema) {
        return withReadSchema(schema, KernelSchemaVisitor.INSTANCE);
    }

    @Override
    public ScanBuilder withFilter(Predicate predicate) {
        return withFilter(predicate, KernelExpressionVisitor.INSTANCE);
    }

    @Override
    public ScanBuilder withCorrelationId(String correlationId) {
        call(() -> delegate.withCorrelationId(correlationId));
        return this;
    }

    @Override
    public ScanBuilder withStats(StatsOptions options) {
        call(() -> delegate.withStats(options));
        return this;
    }

    @Override
    public ScanBuilder withPartitionValues(PartitionValuesOptions options) {
        call(() -> delegate.withPartitionValues(options == null ? null
            : io.delta.unified_kernel.PartitionValuesOptions.valueOf(options.name())));
        return this;
    }

    @Override
    public synchronized Scan build() {
        return call(() -> {
            var scan = delegate.build();
            return DelegateCleanup.wrapOwned(scan,
                () -> new JnrScan(scan, engine, capturedPredicate));
        });
    }

    @Override
    public void close() {
        call(() -> { delegate.close(); return null; });
    }

    private <T> T call(Supplier<T> operation) {
        try {
            return operation.get();
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }
}
