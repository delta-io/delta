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

import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;

import jnr.ffi.Pointer;

import java.util.OptionalInt;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.internal.ffi.MultithreadedExecutorConfig;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Validates {@link JnrDefaultEngine}'s option-staging + lazy
 * kernel-handle materialization. The wrapper accumulates options before
 * the first FFI call, materializes the kernel engine on the first
 * path-aware
 * {@link JnrDefaultEngine#withMaterializedHandle(String, java.util.function.Function)} call, and
 * shares the cached handle
 * across subsequent JNR calls. Engine close releases the kernel handle.
 */
@JnrOnly
class JnrDefaultEngineTest {

    private static final String TABLE_PATH =
        TestResourceUtil.getResourcePath(JnrDefaultEngineTest.class, "/basic_append/delta");

    @Test
    void builderForwardsOptionsToEngine() {
        // Options that the kernel engine builder accepts cleanly. We can't
        // directly inspect what the kernel saw, but the build must succeed
        // and the snapshot load through the resulting engine must work.
        Engine engine = new JnrDefaultEngineSpi().builder(TABLE_PATH)
            .setOption("aws.region", "us-west-2")
            .setOption("aws.access_key_id", "test-key")
            .build();
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, TABLE_PATH)) {
            assertNotNull(snapshot);
        } finally {
            engine.close();
        }
    }

    @Test
    void materializationIsIdempotentAcrossTablePaths() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine()) {
            long first = engine.withMaterializedHandle(TABLE_PATH, Pointer::address);
            long second = engine.withMaterializedHandle("ignored-second-path", Pointer::address);
            long materialized = engine.withHandle(Pointer::address);
            // Same pointer (kernel handle materialized once and cached).
            assertEquals(first, second);
            assertEquals(first, materialized);
        }
    }

    @Test
    void pathlessHandleRequiresMaterialization() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine()) {
            IllegalStateException error = assertThrows(
                IllegalStateException.class, () -> engine.withHandle(pointer -> null));
            assertTrue(error.getMessage().contains("has not been materialized"));
        }
    }

    @Test
    void lazyHadoopEnginePathlessHandleFollowsMaterializationLifecycle() {
        JnrLazyHadoopDefaultEngine engine =
            new JnrLazyHadoopDefaultEngine(new Configuration(false));
        try {
            assertThrows(APIException.class, () -> engine.withHandle(pointer -> null));
            long materialized = engine.withMaterializedHandle(TABLE_PATH, Pointer::address);
            assertEquals(materialized, engine.withHandle(Pointer::address));
        } finally {
            engine.close();
        }
        assertThrows(APIException.class, () -> engine.withHandle(pointer -> null));
    }

    @Test
    void putOptionAfterMaterializeThrows() {
        JnrDefaultEngine engine = new JnrDefaultEngine();
        try {
            engine.withMaterializedHandle(TABLE_PATH, pointer -> null);
            IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> engine.putOption("aws.region", "us-east-1"));
            assertTrue(ex.getMessage().contains("after the engine has been materialized"),
                "expected materialize-guard message, got: " + ex.getMessage());
        } finally {
            engine.close();
        }
    }

    @Test
    void putOptionValidatesBeforeNativeBuilderAllocation() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine()) {
            assertThrows(NullPointerException.class, () -> engine.putOption(null, "value"));
            assertThrows(NullPointerException.class, () -> engine.putOption("key", null));
            assertThrows(IllegalArgumentException.class, () -> engine.putOption("", "value"));
        }
    }

    @Test
    void explicitExecutorKeepsLazyMaterializationAndStagedOptions() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine(
                new MultithreadedExecutorConfig(OptionalInt.of(1), OptionalInt.of(1)))) {
            assertThrows(IllegalStateException.class, () -> engine.withHandle(pointer -> null));
            engine.putOption("aws.region", "us-west-2");
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, TABLE_PATH)) {
                assertEquals(1L, snapshot.getVersion());
            }
            long first = engine.withMaterializedHandle(TABLE_PATH, Pointer::address);
            assertEquals(first, engine.withMaterializedHandle(TABLE_PATH, Pointer::address));
            assertThrows(IllegalStateException.class,
                () -> engine.putOption("aws.region", "us-east-1"));
        }
    }

    enum IteratorState {
        UNREAD,
        PARTIAL,
        DRAINED
    }

    /** Default-executor lifecycle coverage without process-global allocation attribution. */
    @ParameterizedTest
    @EnumSource(IteratorState.class)
    void defaultExecutorClosesAfterScan(IteratorState state) throws Exception {
        JnrDefaultEngine engine =
            (JnrDefaultEngine) new JnrDefaultEngineSpi().createForPath(TABLE_PATH);
        try (Engine owner = engine) {
            for (int i = 0; i < 3; i++) {
                try (Snapshot snapshot = TableManager.loadSnapshot(engine, TABLE_PATH);
                     Scan scan = snapshot.getScanBuilder().build();
                     CloseableIterator<FilteredColumnarBatch> files = scan.getScanFiles(engine)) {
                    assertEquals(1L, snapshot.getVersion());
                    if (state != IteratorState.UNREAD) {
                        assertTrue(files.hasNext());
                        files.next();
                    }
                    if (state == IteratorState.DRAINED) {
                        while (files.hasNext()) {
                            files.next();
                        }
                    }
                }
                assertFalse(engine.isClosed(), "snapshot/scan do not own the engine");
            }
        }
        assertTrue(engine.isClosed());
        engine.close();
        assertThrows(IllegalStateException.class, () -> engine.withHandle(handle -> null));
    }

    @Test
    void closeMakesHandleAndPutOptionThrow() {
        JnrDefaultEngine engine = new JnrDefaultEngine();
        engine.withMaterializedHandle(TABLE_PATH, pointer -> null);
        engine.close();
        // Second close is a no-op.
        engine.close();
        assertTrue(engine.isClosed());
        assertThrows(IllegalStateException.class,
            () -> engine.withMaterializedHandle(TABLE_PATH, pointer -> null));
        assertThrows(IllegalStateException.class,
            () -> engine.withHandle(pointer -> null));
        assertThrows(IllegalStateException.class,
            () -> engine.putOption("aws.region", "us-east-1"));
    }

    @Test
    void parquetHandlerIsNotImplemented() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine()) {
            assertThrows(UnsupportedOperationException.class, engine::getParquetHandler);
        }
    }

    @Test
    void builderConsumedTwiceThrows() {
        var builder = new JnrDefaultEngineSpi().builder(TABLE_PATH);
        Engine engine = builder.build();
        try {
            assertThrows(IllegalStateException.class, builder::build);
        } finally {
            engine.close();
        }
    }

    @Test
    void setOptionAfterBuildThrows() {
        var builder = new JnrDefaultEngineSpi().builder(TABLE_PATH);
        Engine engine = builder.build();
        try {
            assertThrows(IllegalStateException.class,
                () -> builder.setOption("k", "v"));
        } finally {
            engine.close();
        }
    }

    @Test
    void withMaterializedJnrEngineHandleRejectsWrongBackend() {
        Engine notJnr = new io.delta.kernel.engine.Engine() {
            @Override public io.delta.kernel.engine.ParquetHandler getParquetHandler() {
                throw new UnsupportedOperationException();
            }
            @Override public void close() {}
        };
        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
            () -> JnrEnv.withMaterializedJnrEngineHandle(
                notJnr, TABLE_PATH, pointer -> null));
        assertTrue(ex.getMessage().contains("requires a JNR-backed engine"),
            "expected wrong-backend message, got: " + ex.getMessage());
    }

    @Test
    void withMaterializedJnrEngineHandleUsesCachedHandle() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine()) {
            long h1 = JnrEnv.withMaterializedJnrEngineHandle(
                engine, TABLE_PATH, Pointer::address);
            long h2 = JnrEnv.withMaterializedJnrEngineHandle(
                engine, TABLE_PATH, Pointer::address);
            assertEquals(h1, h2);
        }
    }
}
