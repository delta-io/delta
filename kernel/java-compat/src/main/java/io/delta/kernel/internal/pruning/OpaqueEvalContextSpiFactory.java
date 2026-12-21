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

import io.delta.kernel.pruning.OpaqueEvalHandler;

import io.delta.kernel.spi.KernelBackend;

import java.util.Map;

import org.apache.arrow.memory.BufferAllocator;
import io.delta.unified_kernel.AllocatorSet;

/**
 * Service provider interface backing {@link io.delta.kernel.pruning.OpaqueEvalContext}.
 *
 * <p>Lets the public API construct FFI-backed eval contexts without
 * compile-time references to {@code io.delta.kernel.internal.ffi.*}. The jar
 * registers providers via
 * {@code META-INF/services/io.delta.kernel.internal.pruning.OpaqueEvalContextSpiFactory};
 * {@link io.delta.kernel.pruning.OpaqueEvalContext.Builder#build} picks the
 * provider whose {@link #backend()} matches the resolved
 * {@link KernelBackend}.
 */
public interface OpaqueEvalContextSpiFactory {

    /** Identifies which {@link KernelBackend} this provider backs. */
    KernelBackend backend();

    /** Create a backend-specific eval context registered with {@code handlers}. */
    OpaqueEvalContextSpi create(Map<String, OpaqueEvalHandler> handlers);

    /** Creates a context borrowing the allocator until all scans and exports are released. */
    default OpaqueEvalContextSpi create(
            Map<String, OpaqueEvalHandler> handlers, BufferAllocator allocator) {
        throw new UnsupportedOperationException("Allocator selection is not supported");
    }

    /** Creates a context borrowing explicit Java and foreign allocator branches. */
    default OpaqueEvalContextSpi createWithAllocators(
            Map<String, OpaqueEvalHandler> handlers, AllocatorSet allocators) {
        throw new UnsupportedOperationException("Allocator branch selection is not supported");
    }
}
