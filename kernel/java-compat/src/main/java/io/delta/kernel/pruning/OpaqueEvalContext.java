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

package io.delta.kernel.pruning;

import io.delta.kernel.internal.pruning.OpaqueEvalContextSpi;
import io.delta.kernel.internal.pruning.OpaqueEvalContextSpiFactory;

import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.SpiLoader;

import java.util.HashMap;
import java.util.Map;
import java.util.Objects;

import org.apache.arrow.memory.BufferAllocator;
import io.delta.unified_kernel.AllocatorSet;

/**
 * Registry of {@link OpaqueEvalHandler}s, keyed by operator name. Engines
 * register handlers once per query and pass the context to
 * {@code KernelExpressionVisitor.withEvalContext(ctx)} so opaque predicates
 * dispatched through the visitor reach the engine for kernel-side row and
 * stats evaluation.
 *
 * <p>The context owns a kernel-side handle that retains references to Java
 * upcall stubs. Always {@code close()} it (try-with-resources) to release
 * both sides. Re-using a context across multiple scans is fine; closing it
 * while a scan still holds it is not.
 *
 * <p>Usage (against the backend-agnostic native API):
 * <pre>{@code
 * try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
 *         .register("STARTS_WITH", new StartsWithHandler())
 *         .build()) {
 *     Scan scan = snapshot.getScanBuilder(engine)
 *         .withFilter(predicate, KernelExpressionVisitor.withEvalContext(ctx))
 *         .build();
 *     ...
 * }
 * }</pre>
 *
 * <p>{@code snapshot} above is the backend native-api snapshot (e.g. a JNR
 * snapshot). The public dropin {@code io.delta.kernel.ScanBuilder} only
 * exposes the no-visitor {@code withFilter(Predicate)} overload; the visitor
 * overload that accepts an
 * {@link io.delta.kernel.visitor.expressions.ExpressionItemVisitor} lives on
 * {@link io.delta.kernel.nativeapi.ScanBuilder}.
 *
 * <p><b>Backend support:</b> the Rust kernel (JNR). The context resolves its
 * impl at build time via {@link KernelBackend#resolve()}; the JVM backend has
 * no kernel FFI so the context is not applicable there (throws on build).
 */
public final class OpaqueEvalContext implements AutoCloseable {

    private final OpaqueEvalContextSpi impl;

    private OpaqueEvalContext(OpaqueEvalContextSpi impl) {
        this.impl = impl;
    }

    /** Internal: backend SPI accessor. Reach via {@code OpaqueEvalContexts.spi(ctx)}. */
    OpaqueEvalContextSpi spi() {
        return impl;
    }

    @Override
    public void close() {
        impl.close();
    }

    public static Builder builder() {
        return new Builder();
    }

    /** Builder for {@link OpaqueEvalContext}. */
    public static final class Builder {
        private final Map<String, OpaqueEvalHandler> handlers = new HashMap<>();
        private BufferAllocator allocator;
        private AllocatorSet allocators;

        private Builder() {}

        /**
         * Register a handler for an opaque operator name (e.g. {@code "STARTS_WITH"}).
         * Re-registering the same name overwrites the prior handler.
         */
        public Builder register(String opName, OpaqueEvalHandler handler) {
            handlers.put(opName, handler);
            return this;
        }

        /**
         * Borrows an allocator which kernel never closes. It must outlive all scans using this
         * context and their native-retained exports. Imported arguments use an internal unbounded
         * root and are accounted to this allocator; their vectors cannot be zero-copy transferred
         * to its root via Arrow TransferPair.
         */
        public Builder withAllocator(BufferAllocator allocator) {
            this.allocator = Objects.requireNonNull(allocator, "allocator");
            this.allocators = null;
            return this;
        }

        /** Borrows explicit branches which must outlive all scans and retained exports. */
        public Builder withAllocators(AllocatorSet allocators) {
            this.allocators = Objects.requireNonNull(allocators, "allocators");
            this.allocator = null;
            return this;
        }

        /**
         * Build the context. The active {@link KernelBackend} determines
         * which native impl backs it.
         *
         * @throws UnsupportedOperationException if the active backend is
         *         {@link KernelBackend#JVM}, which has no kernel FFI.
         */
        public OpaqueEvalContext build() {
            KernelBackend backend = KernelBackend.resolve();
            if (backend == KernelBackend.JVM) {
                throw new UnsupportedOperationException(
                    "OpaqueEvalContext requires the JNR backend; current backend is JVM");
            }
            OpaqueEvalContextSpiFactory factory = SpiLoader.loadFor(
                OpaqueEvalContextSpiFactory.class,
                f -> f.backend().name(),
                backend.name());
            return new OpaqueEvalContext(allocators != null
                ? factory.createWithAllocators(handlers, allocators)
                : allocator == null ? factory.create(handlers)
                : factory.create(handlers, allocator));
        }
    }
}
