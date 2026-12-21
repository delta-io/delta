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

package io.delta.kernel.internal.pruning;

import io.delta.unified_kernel.internal.ffi.bindings.OpaqueEvalPredicateCallback;
import io.delta.unified_kernel.internal.ffi.bindings.OpaqueFreeStateCallback;

/**
 * Internal SPI backing the public {@link io.delta.kernel.pruning.OpaqueEvalContext}.
 *
 * <p>delta-kernel-rs#2627 passes the engine callbacks by value to
 * {@code visit_predicate_opaque_with_eval} at visit time (there is no kernel-side
 * context handle), so this exposes the three callbacks the visitor hands over. JNR
 * is the sole Rust backend, so they are typed directly. The implementation must keep
 * these objects reachable until {@link #close()} -- the kernel invokes them while a
 * scan built from the context is running.
 */
public interface OpaqueEvalContextSpi
        extends io.delta.unified_kernel.internal.ffi.OpaqueEvalCallbacks {

    /** Row-time evaluation callback. */
    OpaqueEvalPredicateCallback evalRowsCallback();

    /** Stats-based (file-pruning) evaluation callback. */
    OpaqueEvalPredicateCallback evalStatsCallback();

    /** Destructor callback the kernel invokes once per opaque predicate built from this context. */
    OpaqueFreeStateCallback freeStateCallback();

    /** Close once: release the context-owned allocator after all scans have finished. */
    @Override
    void close();
}
