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
import java.util.function.Function;
import jnr.ffi.Pointer;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.unified_kernel.internal.ArrowAllocators;
import io.delta.kernel.nativeapi.plans.PlanExecutor;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.unified_kernel.exceptions.RustException;

/** Java Kernel engine view over the unified plan-based engine. */
public final class JnrPlanBasedEngine implements JnrEngine {
    private final io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl delegate;

    private JnrPlanBasedEngine(io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl delegate) {
        this.delegate = delegate;
    }

    public static JnrPlanBasedEngine createWithoutFallback(PlanExecutor executor) {
        return new JnrPlanBasedEngine(
            io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl.createWithoutFallback(
                executor));
    }

    /** Creates an engine borrowing explicit allocator branches. */
    public static JnrPlanBasedEngine createWithoutFallbackWithAllocators(
            PlanExecutor executor, AllocatorSet allocators) {
        return new JnrPlanBasedEngine(
            io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl
                .createWithoutFallbackWithAllocators(executor, allocators));
    }

    public static JnrPlanBasedEngine create(
            PlanExecutor executor, JnrEngine fallback, String tablePath) {
        return create(executor, fallback, tablePath, PathEncoding.DECODED_PATH);
    }

    public static JnrPlanBasedEngine create(
            PlanExecutor executor, JnrEngine fallback, String tablePath, PathEncoding encoding) {
        AllocatorSet allocators =
            io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl.discoverAllocators(
                executor, fallback).orElseGet(ArrowAllocators::fallbackAllocators);
        return createWithAllocators(executor, fallback, tablePath, encoding, allocators);
    }

    /** Creates an engine with explicit allocator branches and an owned fallback. */
    public static JnrPlanBasedEngine createWithAllocators(PlanExecutor executor, JnrEngine fallback,
            String tablePath, PathEncoding encoding, AllocatorSet allocators) {
        try {
            Objects.requireNonNull(allocators, "allocators");
        } catch (RuntimeException | Error failure) {
            DelegateCleanup.closeSuppressing(fallback, failure);
            throw failure;
        }
        String url;
        io.delta.unified_kernel.internal.ffi.EngineImpl fallbackDelegate;
        try {
            url = FileUris.toKernelUrl(tablePath, encoding);
            fallbackDelegate = Objects.requireNonNull(fallback, "fallback").unifiedEngine();
        } catch (RuntimeException | Error failure) {
            DelegateCleanup.closeSuppressing(fallback, failure);
            throw failure;
        }
        return new JnrPlanBasedEngine(
            io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl.createWithAllocators(
                executor, fallbackDelegate, url, allocators));
    }

    @Override public io.delta.unified_kernel.internal.ffi.EngineImpl unifiedEngine() {
        return delegate;
    }

    @Override public <R> R withMaterializedHandle(
            String tablePath, PathEncoding encoding, Function<Pointer, R> operation) {
        return delegate.withHandle(operation);
    }
    @Override public <R> R withHandle(Function<Pointer, R> operation) {
        return delegate.withHandle(operation);
    }
    @Override public Optional<RustException> lastEngineError(String operation) {
        return delegate.lastEngineError(operation);
    }
    @Override public AllocatorSet getAllocators() { return delegate.getAllocators(); }
    @Override public boolean isClosed() { return delegate.isClosed(); }
    @Override public void close() { delegate.close(); }
}
