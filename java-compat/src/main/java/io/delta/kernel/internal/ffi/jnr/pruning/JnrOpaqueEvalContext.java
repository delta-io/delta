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

package io.delta.kernel.internal.ffi.jnr.pruning;

import io.delta.kernel.internal.pruning.OpaqueEvalContextSpi;
import io.delta.kernel.pruning.EvalMode;
import io.delta.kernel.pruning.OpaqueEvalHandler;
import io.delta.unified_kernel.helpers.pruning.OpaqueEvalContext;
import io.delta.unified_kernel.internal.ffi.bindings.OpaqueEvalPredicateCallback;
import io.delta.unified_kernel.internal.ffi.bindings.OpaqueFreeStateCallback;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import org.apache.arrow.memory.BufferAllocator;
import io.delta.unified_kernel.AllocatorSet;

/** Adapts Java Kernel opaque evaluators to the shared native callback implementation. */
public final class JnrOpaqueEvalContext implements OpaqueEvalContextSpi {
    private final OpaqueEvalContext delegate;

    /** Returns the Unified Kernel context used while converting an opaque predicate. */
    public OpaqueEvalContext unifiedContext() {
        return delegate;
    }

    /** Creates a context that adapts each compatibility-layer handler by operator name. */
    public JnrOpaqueEvalContext(Map<String, OpaqueEvalHandler> handlers) {
        this(handlers, null, null);
    }

    /** Creates a context borrowing the allocator, which must outlive its scans and exports. */
    public JnrOpaqueEvalContext(
            Map<String, OpaqueEvalHandler> handlers, BufferAllocator allocator) {
        this(handlers, allocator, null);
    }

    /** Creates a context borrowing explicit allocator branches. */
    public static JnrOpaqueEvalContext withAllocators(
            Map<String, OpaqueEvalHandler> handlers, AllocatorSet allocators) {
        return new JnrOpaqueEvalContext(handlers, null,
            Objects.requireNonNull(allocators, "allocators"));
    }

    private JnrOpaqueEvalContext(Map<String, OpaqueEvalHandler> handlers,
            BufferAllocator allocator, AllocatorSet supplied) {
        Map<String, io.delta.unified_kernel.helpers.pruning.OpaqueEvalHandler> adapted =
            new HashMap<>();
        handlers.forEach((name, handler) -> {
            Objects.requireNonNull(handler, "handler");
            adapted.put(name, (args, mode, inverted, callbackAllocator) ->
                    handler.evaluate(args, EvalMode.valueOf(mode.name()), inverted,
                        callbackAllocator));
        });
        delegate = supplied == null ? new OpaqueEvalContext(adapted, allocator)
            : OpaqueEvalContext.withAllocators(adapted, supplied);
    }

    @Override
    public OpaqueEvalPredicateCallback evalRowsCallback() {
        return delegate.evalRowsCallback();
    }

    @Override
    public OpaqueEvalPredicateCallback evalStatsCallback() {
        return delegate.evalStatsCallback();
    }

    @Override
    public OpaqueFreeStateCallback freeStateCallback() {
        return delegate.freeStateCallback();
    }

    @Override
    public void close() {
        delegate.close();
    }
}
