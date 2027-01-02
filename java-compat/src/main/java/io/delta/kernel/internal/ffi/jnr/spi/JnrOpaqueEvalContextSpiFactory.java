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

package io.delta.kernel.internal.ffi.jnr.spi;

import io.delta.kernel.internal.ffi.jnr.pruning.JnrOpaqueEvalContext;
import io.delta.kernel.internal.pruning.OpaqueEvalContextSpi;
import io.delta.kernel.internal.pruning.OpaqueEvalContextSpiFactory;
import io.delta.kernel.pruning.OpaqueEvalHandler;

import io.delta.kernel.spi.KernelBackend;

import java.util.Map;

import org.apache.arrow.memory.BufferAllocator;
import io.delta.unified_kernel.AllocatorSet;

/** JNR provider for {@link OpaqueEvalContextSpiFactory}. */
public final class JnrOpaqueEvalContextSpiFactory implements OpaqueEvalContextSpiFactory {

    @Override
    public KernelBackend backend() {
        return KernelBackend.JNR;
    }

    @Override
    public OpaqueEvalContextSpi create(Map<String, OpaqueEvalHandler> handlers) {
        return new JnrOpaqueEvalContext(handlers);
    }

    @Override
    public OpaqueEvalContextSpi create(
            Map<String, OpaqueEvalHandler> handlers, BufferAllocator allocator) {
        return new JnrOpaqueEvalContext(handlers, allocator);
    }

    @Override
    public OpaqueEvalContextSpi createWithAllocators(
            Map<String, OpaqueEvalHandler> handlers, AllocatorSet allocators) {
        return JnrOpaqueEvalContext.withAllocators(handlers, allocators);
    }
}
