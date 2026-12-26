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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;

import java.util.Objects;
import java.util.Optional;

/**
 * JVM-kernel-backed {@link ScanBuilder} that wraps a {@code kerneljvm.ScanBuilder}.
 *
 * <p>{@link #withFilter(Predicate)} / {@link #withReadSchema(StructType)} both convert the
 * standalone input to its kerneljvm form (via {@code toJavaKernel}) before forwarding.
 * {@link #build()} produces a {@link JvmScan}.
 */
public final class JvmScanBuilder implements ScanBuilder {

    private final kerneljvm.io.delta.kernel.ScanBuilder delegate;

    /**
     * Last predicate passed to {@link #withFilter(Predicate)}. Retained for reflective
     * inspection by callers ({@code getDeclaredField("predicate")}); the field name is
     * part of the compatibility contract -- the same way it is read back from
     * the dropin {@code ScanBuilderWrapping}. The shape ({@code Optional<Predicate>})
     * mirrors that sibling so a {@code (Optional<?>) field.get(scanBuilder)} cast succeeds.
     */
    @SuppressWarnings("unused")  // read reflectively by callers; field name is API
    private Optional<Predicate> predicate = Optional.empty();

    public JvmScanBuilder(kerneljvm.io.delta.kernel.ScanBuilder delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public ScanBuilder withFilter(Predicate predicate) {
        Objects.requireNonNull(predicate, "predicate");
        JvmScanBuilder next = new JvmScanBuilder(
            delegate.withFilter(
                (kerneljvm.io.delta.kernel.expressions.Predicate)
                    DropinExpressionWrappers.toJavaKernel(predicate)));
        next.predicate = Optional.of(predicate);
        return next;
    }

    @Override
    public ScanBuilder withReadSchema(StructType readSchema) {
        return new JvmScanBuilder(
            delegate.withReadSchema(
                Objects.requireNonNull(readSchema, "readSchema").toJavaKernelType()));
    }

    @Override
    public Scan build() {
        return new JvmScan(delegate.build());
    }

    @Override
    public void close() {
        // kerneljvm.ScanBuilder is not AutoCloseable; nothing to release.
    }
}
