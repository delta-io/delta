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

import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;

import jnr.ffi.Pointer;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Function;

import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.nativeapi.plans.PlanBasedEngine;
import io.delta.kernel.nativeapi.plans.PlanExecutor;
import io.delta.kernel.util.JnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests that a failed materialization of {@link JnrLazyPlanBasedEngine} leaves the engine usable:
 * every retry gets a new fallback, surfaces the original error, and can succeed.
 *
 * <p>The fake fallback fails before the plan-based engine downcall, so the failure tests only
 * create and free a kernel plan executor.
 */
@JnrOnly
class JnrLazyPlanBasedEngineTest {

    private static final PlanExecutor DUMMY_EXECUTOR = new PlanExecutor() {};

    @Test
    void failedMaterializationRethrowsOriginalErrorOnRetry(@TempDir Path tempDir) {
        String tablePath = tempDir.resolve("table").toString();
        List<FailingFallback> fallbacks = new ArrayList<>();
        JnrLazyPlanBasedEngine engine = new JnrLazyPlanBasedEngine(DUMMY_EXECUTOR, () -> {
            FailingFallback fallback = new FailingFallback();
            fallbacks.add(fallback);
            return fallback;
        });
        try {
            for (int attempt = 0; attempt < 2; attempt++) {
                assertThrows(MaterializationFailure.class,
                    () -> engine.withMaterializedHandle(tablePath, Pointer::address),
                    "every attempt must surface the fallback's own error");
            }
            assertFalse(engine.isClosed(), "a failed materialization must not close the engine");
            assertEquals(2, fallbacks.size(), "each attempt must use a new fallback");
            for (FailingFallback fallback : fallbacks) {
                assertEquals(1, fallback.closeCalls(), "failed construction closes its fallback");
            }
        } finally {
            engine.close();
        }
        for (FailingFallback fallback : fallbacks) {
            assertEquals(1, fallback.closeCalls(), "close must not close a released fallback");
        }
    }

    @Test
    void retryAfterTransientFailureBuildsEngine(@TempDir Path tempDir) throws Exception {
        String tablePath = Files.createDirectory(tempDir.resolve("table")).toString();
        FailingFallback failing = new FailingFallback();
        JnrLazyHadoopDefaultEngine working =
            new JnrLazyHadoopDefaultEngine(new Configuration(false));
        Iterator<JnrEngine> fallbacks = List.<JnrEngine>of(failing, working).iterator();
        JnrLazyPlanBasedEngine engine = new JnrLazyPlanBasedEngine(DUMMY_EXECUTOR, fallbacks::next);
        try {
            assertThrows(MaterializationFailure.class,
                () -> engine.withMaterializedHandle(tablePath, Pointer::address));

            long materialized = engine.withMaterializedHandle(tablePath, Pointer::address);
            assertNotEquals(0L, materialized);
            assertEquals(materialized, engine.withHandle(Pointer::address));
            assertEquals(materialized, engine.withMaterializedHandle(tablePath, Pointer::address),
                "a materialized engine must be reused without calling the factory again");
            assertFalse(working.isClosed(), "the built engine must own an open fallback");
        } finally {
            engine.close();
        }
        assertTrue(working.isClosed(), "closing the engine must close its fallback");
        assertEquals(1, failing.closeCalls());
    }

    @Test
    void missingTableFailsWithSameErrorOnEveryLoad(@TempDir Path tempDir) {
        // A missing path fails when the fallback default engine is built, which is the first
        // step of plan-based engine construction.
        String missingTable = tempDir.resolve("missing-table").toString();
        Engine engine = PlanBasedEngine.createDefault(DUMMY_EXECUTOR, new Configuration(false));
        try {
            RuntimeException first = assertThrows(RuntimeException.class,
                () -> TableManager.loadSnapshot(engine, missingTable).close());
            RuntimeException second = assertThrows(RuntimeException.class,
                () -> TableManager.loadSnapshot(engine, missingTable).close());
            // Both loads failed while materializing, so nothing is cached and the engine is open.
            assertThrows(IllegalStateException.class,
                () -> ((JnrEngine) engine).withHandle(Pointer::address));
            assertFalse(((JnrEngine) engine).isClosed());
            assertFalse(first instanceof IllegalStateException, first.toString());
            assertFalse(second instanceof IllegalStateException, second.toString());
            assertEquals(first.getClass(), second.getClass(), second.toString());
            assertEquals(first.getMessage(), second.getMessage());
        } finally {
            engine.close();
        }
    }

    @Test
    void closeBeforeMaterializationNeverCallsFactory(@TempDir Path tempDir) {
        AtomicInteger calls = new AtomicInteger();
        JnrLazyPlanBasedEngine engine = new JnrLazyPlanBasedEngine(DUMMY_EXECUTOR, () -> {
            calls.incrementAndGet();
            return new FailingFallback();
        });
        engine.close();
        assertThrows(IllegalStateException.class,
            () -> engine.withMaterializedHandle(tempDir.toString(), Pointer::address));
        assertEquals(0, calls.get());
    }

    @Test
    void factoryFailureIsNotCached(@TempDir Path tempDir) {
        String tablePath = tempDir.toString();
        for (boolean returnNull : new boolean[] {true, false}) {
            AtomicInteger calls = new AtomicInteger();
            JnrLazyPlanBasedEngine engine = new JnrLazyPlanBasedEngine(DUMMY_EXECUTOR, () -> {
                calls.incrementAndGet();
                if (returnNull) {
                    return null;
                }
                throw new MaterializationFailure("factory failed");
            });
            try {
                Class<? extends RuntimeException> expected =
                    returnNull ? NullPointerException.class : MaterializationFailure.class;
                for (int attempt = 0; attempt < 2; attempt++) {
                    assertThrows(expected,
                        () -> engine.withMaterializedHandle(tablePath, Pointer::address));
                }
                assertEquals(2, calls.get(), "each attempt must call the factory again");
                assertFalse(engine.isClosed());
            } finally {
                engine.close();
            }
        }
    }

    /** Test error that only {@link FailingFallback} throws. */
    private static final class MaterializationFailure extends RuntimeException {
        MaterializationFailure(String message) {
            super(message);
        }
    }

    /**
     * Fallback that fails to materialize. Like {@link JnrLazyHadoopDefaultEngine}, it cannot
     * materialize after it is closed.
     */
    private static final class FailingFallback implements JnrEngine {
        private final AtomicInteger closeCount = new AtomicInteger();

        @Override
        public <R> R withMaterializedHandle(
                String tablePath, PathEncoding pathEncoding, Function<Pointer, R> operation) {
            if (isClosed()) {
                throw new IllegalStateException("Lazy engine has been closed; cannot materialize");
            }
            throw new MaterializationFailure("cannot materialize " + tablePath);
        }

        @Override
        public <R> R withHandle(Function<Pointer, R> operation) {
            throw new IllegalStateException("Engine has not been materialized for a table path");
        }

        @Override
        public boolean isClosed() {
            return closeCount.get() > 0;
        }

        @Override
        public void close() {
            closeCount.incrementAndGet();
        }

        int closeCalls() {
            return closeCount.get();
        }
    }
}
