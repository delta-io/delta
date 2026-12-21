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

import io.delta.unified_kernel.internal.ffi.HandleAccess;

import io.delta.kernel.engine.Engine;

import jnr.ffi.Pointer;
import io.delta.unified_kernel.internal.ArrowAllocators;
import io.delta.unified_kernel.AllocatorSet;

import java.util.Optional;
import java.util.function.Function;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/**
 * JNR-backed engine variant that can materialize a kernel-side engine handle for a concrete table
 * path. Once materialized, callers borrow that handle through {@link HandleAccess}.
 */
public interface JnrEngine extends Engine, AutoCloseable, HandleAccess,
        io.delta.unified_kernel.internal.ffi.EngineErrorSource {

    /** Adapts a legacy engine to the unified engine's encoded-URL input contract. */
    default io.delta.unified_kernel.internal.ffi.EngineImpl unifiedEngine() {
        JnrEngine owner = this;
        return new io.delta.unified_kernel.internal.ffi.EngineImpl() {
            @Override
            public <R> R withMaterializedHandle(String url, Function<Pointer, R> operation) {
                return owner.withMaterializedHandle(url, PathEncoding.ENCODED_URL, operation);
            }

            @Override
            public <R> R withHandle(Function<Pointer, R> operation) {
                return owner.withHandle(operation);
            }

            @Override
            public Optional<RustException> lastEngineError(String operation) {
                return owner.lastEngineError(operation);
            }

            @Override public AllocatorSet getAllocators() { return owner.getAllocators(); }

            @Override public boolean isClosed() { return owner.isClosed(); }
            @Override public void close() { owner.close(); }
        };
    }

    /** Returns the selected branches without transferring ownership. */
    default AllocatorSet getAllocators() {
        return ArrowAllocators.fallbackAllocators();
    }

    /**
     * Materialize this engine for {@code tablePath} if it has no native handle yet, then borrow
     * the cached handle for {@code operation}. Materialization happens at most once; later calls
     * borrow the same handle and do not rebind the engine to a different path.
     */
    default <R> R withMaterializedHandle(
            String tablePath, Function<Pointer, R> operation) {
        return withMaterializedHandle(tablePath, PathEncoding.DECODED_PATH, operation);
    }

    /**
     * Materialize this engine for {@code tablePath} if it has no native handle yet, then borrow
     * the cached handle for {@code operation}. The operation must not return or retain the
     * pointer.
     *
     * @throws IllegalStateException if the engine is closed
     */
    <R> R withMaterializedHandle(
        String tablePath, PathEncoding pathEncoding, Function<Pointer, R> operation);

    /**
     * Borrow the existing native handle without materializing the engine. The operation must not
     * return or retain the pointer. This fails if the engine has not been materialized or is
     * closed; concrete lazy wrappers preserve their existing public exception types.
     */
    @Override
    <R> R withHandle(Function<Pointer, R> operation);

    @Override
    void close();

    /**
     * Consume the calling thread's error from this engine's persistent error allocator.
     * For kernel calls with no per-call allocator (e.g. {@code commit},
     * {@code snapshot_builder_build}). Read immediately after a failed call.
     * Thread-safe across callers: each thread consumes only its own error, once. Call on the
     * downcall's thread before another call or engine close. An empty result means no pending
     * error on this thread, including when it was already consumed.
     *
     * @param operation failing kernel operation name woven into the exception when needed
     */
    default Optional<RustException> lastEngineError(String operation) {
        return Optional.empty();
    }
}
