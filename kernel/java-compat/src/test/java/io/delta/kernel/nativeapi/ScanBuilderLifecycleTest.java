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

package io.delta.kernel.nativeapi;

import io.delta.unified_kernel.StatsOptions;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.AlwaysTrue;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Nested;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Lifecycle tests for {@link ScanBuilder} that mirror the
 * {@link SnapshotBuilderTest} shape: cover state-machine transitions
 * (build/close interleavings) and null-tolerance on the mutator API.
 */
@BackendParameterized
class ScanBuilderLifecycleTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(ScanBuilderLifecycleTest.class, "/basic_append/delta");

    private static Engine makeEngine() {
        return DefaultEngine.create(BASIC_APPEND_PATH);
    }

    // === close() lifecycle ====================================================

    @Test
    void doubleCloseIsSafe() {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            ScanBuilder builder = snap.getScanBuilder();
            builder.close();
            assertDoesNotThrow(builder::close);
        }
    }

    @Test
    void buildThenCloseIsSafe() {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             ScanBuilder builder = snap.getScanBuilder()) {
            try (Scan scan = builder.build()) {
                assertDoesNotThrow(() -> scan.getRemainingFilter());
            }
            // try-with-resources close() after build() must be a no-op; a
            // double-free would surface here.
        }
    }

    // === build() one-shot semantics ==========================================

    @Test
    void buildAfterBuildThrows() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             ScanBuilder builder = snap.getScanBuilder()) {
            try (Scan scan = builder.build()) {
            }
            IllegalStateException ex = assertThrows(IllegalStateException.class, builder::build);
            assertTrue(ex.getMessage().contains("already consumed"), ex.getMessage());
        }
    }

    @Test
    void buildAfterCloseThrows() {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            ScanBuilder builder = snap.getScanBuilder();
            builder.close();
            IllegalStateException ex = assertThrows(IllegalStateException.class, builder::build);
            assertTrue(ex.getMessage().contains("already consumed"), ex.getMessage());
        }
    }

    // === withFilter / withReadSchema after terminal state ====================

    @Test
    void withFilterAfterBuildThrows() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             ScanBuilder builder = snap.getScanBuilder()) {
            try (Scan scan = builder.build()) {
            }
            IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> builder.withFilter(AlwaysTrue.ALWAYS_TRUE));
            assertTrue(ex.getMessage().contains("called after build() or close()"),
                ex.getMessage());
        }
    }

    @Test
    void withReadSchemaAfterBuildThrows() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             ScanBuilder builder = snap.getScanBuilder()) {
            StructType schema = snap.getSchema();
            try (Scan scan = builder.build()) {
            }
            IllegalStateException ex = assertThrows(IllegalStateException.class,
                () -> builder.withReadSchema(schema));
            assertTrue(ex.getMessage().contains("called after build() or close()"),
                ex.getMessage());
        }
    }

    @Test
    void withFilterAfterCloseThrows() {
        Engine engine = makeEngine();
        ScanBuilder builder;
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            builder = snap.getScanBuilder();
        }
        builder.close();
        IllegalStateException ex = assertThrows(IllegalStateException.class,
            () -> builder.withFilter(AlwaysTrue.ALWAYS_TRUE));
        assertTrue(ex.getMessage().contains("called after build() or close()"),
            ex.getMessage());
    }

    @Test
    void withReadSchemaAfterCloseThrows() {
        Engine engine = makeEngine();
        StructType schema;
        ScanBuilder builder;
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            schema = snap.getSchema();
            builder = snap.getScanBuilder();
        }
        builder.close();
        IllegalStateException ex = assertThrows(IllegalStateException.class,
            () -> builder.withReadSchema(schema));
        assertTrue(ex.getMessage().contains("called after build() or close()"),
            ex.getMessage());
    }

    // === null-tolerance: documented no-op contract ==========================

    @Test
    void withFilterNullIsNoOp() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             ScanBuilder builder = snap.getScanBuilder()) {
            ScanBuilder ret = builder.withFilter((Predicate) null);
            assertDoesNotThrow(() -> {
                try (Scan scan = ret.build()) {
                }
            });
        }
    }

    @Test
    void withReadSchemaNullIsNoOp() throws Exception {
        Engine engine = makeEngine();
        try (Snapshot snap = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
             ScanBuilder builder = snap.getScanBuilder()) {
            ScanBuilder ret = builder.withReadSchema((StructType) null);
            assertDoesNotThrow(() -> {
                try (Scan scan = ret.build()) {
                }
            });
        }
    }

    @Nested
    @JnrOnly
    class NativeOptionSetters {

        // Each setter consumes the old kernel handle and installs a new one, so a
        // build() and close() after it would fault on a stale address.
        @Test
        void withStatsReturnsSameBuilderAndKeepsItUsable() {
            try (Engine engine = makeJnrEngine();
                 Snapshot snap = loadJnrSnapshot(engine)) {
                io.delta.kernel.nativeapi.ScanBuilder builder = nativeBuilder(snap);
                assertSame(builder, builder.withStats(StatsOptions.all()));
                assertDoesNotThrow(() -> {
                    try (Scan scan = builder.build()) {
                    }
                });
            }
        }

        @Test
        void withPartitionValuesReturnsSameBuilderAndKeepsItUsable() {
            try (Engine engine = makeJnrEngine();
                 Snapshot snap = loadJnrSnapshot(engine)) {
                io.delta.kernel.nativeapi.ScanBuilder builder = nativeBuilder(snap);
                assertSame(builder,
                    builder.withPartitionValues(PartitionValuesOptions.WITH_STRUCT));
                assertDoesNotThrow(builder::close);
            }
        }

        private Engine makeJnrEngine() {
            return new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
        }

        private Snapshot loadJnrSnapshot(Engine engine) {
            return new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH);
        }

        private io.delta.kernel.nativeapi.ScanBuilder nativeBuilder(Snapshot snap) {
            return (io.delta.kernel.nativeapi.ScanBuilder) snap.getScanBuilder();
        }
    }
}
