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

package io.delta.kernel.internal.engine;

import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ParquetHandler;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/** Tests {@link LazyEngineState}. */
@BackendParameterized
class LazyEngineStateTest {

    @Test
    void initiallyNotMaterializedAndNotClosed() {
        LazyEngineState state = new LazyEngineState();
        assertNull(state.current());
        assertFalse(state.isClosed());
    }

    @Test
    void materializeReturnsBuilderResult() {
        LazyEngineState state = new LazyEngineState();
        StubEngine stub = new StubEngine();
        Engine got = state.materialize(() -> stub);
        assertSame(stub, got);
        assertSame(stub, state.current());
    }

    @Test
    void materializeIsIdempotent() {
        LazyEngineState state = new LazyEngineState();
        AtomicInteger calls = new AtomicInteger();
        Engine first = state.materialize(() -> {
            calls.incrementAndGet();
            return new StubEngine();
        });
        Engine second = state.materialize(() -> {
            calls.incrementAndGet();
            return new StubEngine();
        });
        assertSame(first, second);
        assertEquals(1, calls.get(),
            "builder should run exactly once across repeated materialize calls");
    }

    @Test
    void concurrentMaterializeRunsBuilderExactlyOnce() throws Exception {
        LazyEngineState state = new LazyEngineState();
        int threads = 16;
        AtomicInteger builderCalls = new AtomicInteger();

        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        ExecutorService pool = Executors.newFixedThreadPool(threads);

        try {
            for (int i = 0; i < threads; i++) {
                pool.submit(() -> {
                    try {
                        start.await();
                        state.materialize(() -> {
                            builderCalls.incrementAndGet();
                            return new StubEngine();
                        });
                    } catch (InterruptedException ie) {
                        Thread.currentThread().interrupt();
                    } finally {
                        done.countDown();
                    }
                });
            }
            start.countDown();
            assertTrue(done.await(5, TimeUnit.SECONDS), "threads did not finish in time");

            assertEquals(1, builderCalls.get());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void closeWaitsForMaterializationAndClosesPublishedEngine() throws Exception {
        LazyEngineState state = new LazyEngineState();
        StubEngine engine = new StubEngine();
        CountDownLatch builderEntered = new CountDownLatch(1);
        CountDownLatch closeStarted = new CountDownLatch(1);
        CountDownLatch finishBuilder = new CountDownLatch(1);
        ExecutorService pool = Executors.newFixedThreadPool(2);

        try {
            Future<Engine> materialize = pool.submit(() -> state.materialize(() -> {
                builderEntered.countDown();
                try {
                    assertTrue(finishBuilder.await(5, TimeUnit.SECONDS));
                } catch (InterruptedException error) {
                    Thread.currentThread().interrupt();
                    throw new AssertionError(error);
                }
                return engine;
            }));
            assertTrue(builderEntered.await(5, TimeUnit.SECONDS));
            Future<?> close = pool.submit(() -> {
                closeStarted.countDown();
                state.close();
            });
            assertTrue(closeStarted.await(5, TimeUnit.SECONDS));
            assertThrows(TimeoutException.class, () -> close.get(100, TimeUnit.MILLISECONDS));
            finishBuilder.countDown();

            assertSame(engine, materialize.get(5, TimeUnit.SECONDS));
            close.get(5, TimeUnit.SECONDS);
            assertTrue(state.isClosed());
            assertNull(state.current());
            assertEquals(1, engine.closeCalls());
        } finally {
            pool.shutdownNow();
        }
    }

    @Test
    void closeIsIdempotentAndClosesMaterializedEngine() {
        LazyEngineState state = new LazyEngineState();
        StubEngine stub = new StubEngine();
        state.materialize(() -> stub);
        state.close();
        state.close();  // must not throw
        assertTrue(state.isClosed());
        assertEquals(1, stub.closeCalls(), "close should propagate exactly once");
    }

    @Test
    void materializeAfterCloseThrows() {
        LazyEngineState state = new LazyEngineState();
        state.close();
        assertThrows(IllegalStateException.class,
            () -> state.materialize(() -> new StubEngine()));
    }

    @Test
    void closeBeforeMaterializeIsSafe() {
        LazyEngineState state = new LazyEngineState();
        assertDoesNotThrow(state::close);
        assertTrue(state.isClosed());
    }

    // === Test stubs =============================================================

    private static final class StubEngine implements Engine {
        private final AtomicInteger closeCount = new AtomicInteger();

        @Override public ParquetHandler getParquetHandler() {
            throw new UnsupportedOperationException("StubEngine.getParquetHandler");
        }

        @Override public void close() {
            closeCount.incrementAndGet();
        }

        int closeCalls() { return closeCount.get(); }
    }
}
