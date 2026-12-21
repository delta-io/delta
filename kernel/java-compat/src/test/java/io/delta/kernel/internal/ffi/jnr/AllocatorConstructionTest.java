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

import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;
import java.util.function.Supplier;

import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.defaults.engine.DefaultEngine;
import jnr.ffi.Pointer;
import io.delta.kernel.nativeapi.plans.PlanExecutor;
import io.delta.unified_kernel.engine.Engine;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.unified_kernel.internal.ArrowAllocators;
import io.delta.unified_kernel.internal.ffi.PlanExecutorImpl;
import io.delta.unified_kernel.internal.ffi.EngineImpl;
import org.apache.arrow.memory.RootAllocator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class AllocatorConstructionTest {
    @Test
    void nullExecutorIsRejectedBeforeAllocatorDiscovery() {
        NullPointerException bridge = assertThrows(NullPointerException.class,
            () -> new PlanExecutorImpl(null));
        assertEquals("executor must not be null", bridge.getMessage());
        NullPointerException lazy = assertThrows(NullPointerException.class,
            () -> new JnrLazyPlanBasedEngine((PlanExecutor) null));
        assertEquals("executor must not be null", lazy.getMessage());
        AtomicInteger factoryCalls = new AtomicInteger();
        Supplier<JnrEngine> factory = () -> {
            factoryCalls.incrementAndGet();
            return new JnrDefaultEngine();
        };
        NullPointerException withFallback = assertThrows(NullPointerException.class,
            () -> new JnrLazyPlanBasedEngine(null, factory));
        assertEquals("executor must not be null", withFallback.getMessage());
        assertEquals(0, factoryCalls.get(), "a failed construction must not create a fallback");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void failedDiscoveryClosesFallback(boolean nullHook) {
        RuntimeException failure = new RuntimeException("discovery failed");
        // Throwing or null getters isolate cleanup before a native engine is constructed.
        PlanExecutor executor = new PlanExecutor() {
            @Override public Optional<AllocatorSet> getAllocators() {
                if (nullHook) return null;
                throw failure;
            }
        };
        CountingFallback fallback = new CountingFallback();
        RuntimeException direct = assertThrows(RuntimeException.class,
            () -> JnrPlanBasedEngine.create(executor, fallback, "file:///table",
                PathEncoding.ENCODED_URL));
        if (nullHook) assertEquals("executor getAllocators returned null", direct.getMessage());
        else assertSame(failure, direct);
        assertTrue(fallback.isClosed());
        assertEquals(1, fallback.closeCalls.get());

        AtomicInteger lazyFactoryCalls = new AtomicInteger();
        RuntimeException lazy = assertThrows(RuntimeException.class,
            () -> new JnrLazyPlanBasedEngine(executor, () -> {
                lazyFactoryCalls.incrementAndGet();
                return new JnrDefaultEngine();
            }));
        if (nullHook) assertEquals("executor getAllocators returned null", lazy.getMessage());
        else assertSame(failure, lazy);
        assertEquals(0, lazyFactoryCalls.get(), "a failed construction must not create a fallback");
    }

    @Test
    void explicitBranchesRemainBorrowedAfterBridgeClosure() {
        try (RootAllocator caller = new RootAllocator()) {
            try (AllocatorSet allocators = AllocatorSet.under(caller, "executor")) {
                PlanExecutor executor = new PlanExecutor() {
                    @Override public Optional<AllocatorSet> getAllocators() {
                        return Optional.of(allocators);
                    }
                };
                try (PlanExecutorImpl bridge = new PlanExecutorImpl(executor);
                     JnrLazyPlanBasedEngine lazy = new JnrLazyPlanBasedEngine(executor)) {
                    assertSame(allocators, bridge.getAllocators());
                    assertSame(allocators, lazy.getAllocators());
                }
                assertEquals(1, caller.getChildAllocators().size());
                assertEquals(2, allocators.rootAllocator().getChildAllocators().size());
                assertTrue(allocators.javaAllocator().getChildAllocators().isEmpty());
                assertTrue(allocators.foreignAllocator().getChildAllocators().isEmpty());
                try (var buffer = allocators.javaAllocator().buffer(8)) {
                    assertTrue(buffer.capacity() >= 8);
                }
            }
            assertEquals(0, caller.getAllocatedMemory());
            assertTrue(caller.getChildAllocators().isEmpty());
        }
    }

    @Test
    void absentAllocatorHookUsesProcessFallback() {
        PlanExecutor executor = new PlanExecutor() {};
        var expected = ArrowAllocators.fallbackAllocators();
        try (PlanExecutorImpl bridge = new PlanExecutorImpl(executor);
             JnrLazyPlanBasedEngine lazy = new JnrLazyPlanBasedEngine(executor);
             Engine engine = Engine.planBasedEngine(executor)) {
            assertSame(expected, bridge.getAllocators());
            assertSame(expected, lazy.getAllocators());
            assertSame(expected,
                ((EngineImpl) engine).getAllocators());
        }
        try (var buffer = expected.javaAllocator().buffer(8)) {
            assertTrue(buffer.capacity() >= 8);
        }
    }

    // Delegation keeps native fallback behavior real while counting deterministic cleanup calls.
    private static final class CountingFallback extends DefaultEngine implements JnrEngine {
        private final JnrDefaultEngine delegate = new JnrDefaultEngine();
        private final AtomicInteger closeCalls = new AtomicInteger();

        @Override
        public <R> R withMaterializedHandle(String tablePath, PathEncoding encoding,
                Function<Pointer, R> operation) {
            return delegate.withMaterializedHandle(tablePath, encoding, operation);
        }

        @Override
        public <R> R withHandle(Function<Pointer, R> operation) {
            return delegate.withHandle(operation);
        }

        @Override public boolean isClosed() { return delegate.isClosed(); }
        @Override public void close() {
            closeCalls.incrementAndGet();
            delegate.close();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void invalidArgumentsCloseOwnedFallback(boolean nullExecutor) {
        Engine fallback = Engine.defaultEngine(Map.of());
        assertThrows(NullPointerException.class, () -> {
            if (nullExecutor) Engine.planBasedEngine(null, fallback, "file:///table");
            else Engine.planBasedEngine(new PlanExecutor() {}, fallback, null);
        });
        assertTrue(fallback.isClosed());
    }
}
