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

import io.delta.kernel.engine.Engine;

import jnr.ffi.Pointer;
import io.delta.unified_kernel.internal.ArrowAllocators;
import io.delta.unified_kernel.AllocatorSet;

import java.util.Objects;
import java.util.Optional;
import java.util.function.Function;
import java.util.function.Supplier;

import javax.annotation.Nullable;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.internal.ffi.PlanBasedEngineImpl;

import io.delta.kernel.internal.engine.LazyEngineState;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.nativeapi.plans.PlanExecutor;

/**
 * Lazy {@link JnrEngine} that defers building a {@link JnrPlanBasedEngine} until a concrete table
 * path is available.
 *
 * <p>Ownership: each materialization attempt creates a new fallback and gives it to
 * {@link JnrPlanBasedEngine#create}, which owns it on success and closes it on failure.
 */
public final class JnrLazyPlanBasedEngine implements JnrEngine, Engine {

    private final LazyEngineState state = new LazyEngineState();

    private final PlanExecutor planExecutor;
    private final AllocatorSet allocators;

    @Nullable
    private final Supplier<? extends JnrEngine> fallbackFactory;

    /**
     * Create a lazy plan-based engine. Nothing allocates native resources here; the kernel
     * engine is built on the first {@link #withMaterializedHandle(String, Function)} call.
     *
     * @param fallbackFactory called once per materialization attempt; must return a new,
     *     non-null engine that the caller does not retain. A failed attempt closes it; on success
     *     the built engine owns and closes it.
     */
    public JnrLazyPlanBasedEngine(
            PlanExecutor planExecutor, Supplier<? extends JnrEngine> fallbackFactory) {
        this.planExecutor = Objects.requireNonNull(planExecutor, "executor must not be null");
        this.fallbackFactory = Objects.requireNonNull(fallbackFactory, "fallbackFactory");
        this.allocators = PlanBasedEngineImpl.discoverAllocators(planExecutor, null)
            .orElseGet(ArrowAllocators::fallbackAllocators);
    }

    /** Creates a lazy engine without a fallback, discovering its borrowed allocator branches. */
    public JnrLazyPlanBasedEngine(PlanExecutor planExecutor) {
        this.planExecutor = Objects.requireNonNull(planExecutor, "executor must not be null");
        this.fallbackFactory = null;
        this.allocators = PlanBasedEngineImpl.discoverAllocators(planExecutor, null)
            .orElseGet(ArrowAllocators::fallbackAllocators);
    }

    @Override
    public AllocatorSet getAllocators() {
        return allocators;
    }

    @Override
    public <R> R withMaterializedHandle(
            String tablePath, PathEncoding pathEncoding, Function<Pointer, R> operation) {
        return ((JnrEngine) state.materialize(() -> buildEngine(tablePath, pathEncoding)))
            .withMaterializedHandle(tablePath, pathEncoding, operation);
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        Engine inner = state.current();
        if (!(inner instanceof JnrEngine)) {
            throw new IllegalStateException("Engine has not been materialized for a table path");
        }
        return ((JnrEngine) inner).withHandle(operation);
    }

    /**
     * The error callback that captures kernel messages lives on the materialized
     * {@link JnrPlanBasedEngine}, not on this lazy wrapper. Engine-scoped FFI calls are threaded
     * this wrapper, so delegate to the materialized engine to surface the kernel's real error
     * message rather than the wrapper's empty default.
     */
    @Override
    public Optional<RustException> lastEngineError(String operation) {
        Engine inner = state.current();
        return inner instanceof JnrEngine
            ? ((JnrEngine) inner).lastEngineError(operation)
            : Optional.empty();
    }

    private Engine buildEngine(String tablePath, PathEncoding pathEncoding) {
        if (fallbackFactory == null) {
            return JnrPlanBasedEngine.createWithoutFallbackWithAllocators(planExecutor, allocators);
        }
        // create() closes the fallback when construction fails, so each attempt needs a new one.
        JnrEngine fallback =
            Objects.requireNonNull(fallbackFactory.get(), "fallbackFactory returned null");
        return JnrPlanBasedEngine.createWithAllocators(
            planExecutor, fallback, tablePath, pathEncoding, allocators);
    }

    @Override
    public boolean isClosed() {
        return state.isClosed();
    }

    @Override
    public void close() {
        // The materialized engine, if any, owns and closes its fallback.
        state.close();
    }
}
