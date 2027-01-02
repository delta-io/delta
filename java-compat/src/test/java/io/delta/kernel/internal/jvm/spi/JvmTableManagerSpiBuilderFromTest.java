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

package io.delta.kernel.internal.jvm.spi;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.engine.Engine;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.TestResourceUtil;

/**
 * {@link JvmTableManagerSpi#builderFrom(Engine, Snapshot)} has no kerneljvm counterpart
 * (the FFI backend exposes it via the Rust kernel's {@code get_snapshot_builder_from}
 * symbol, which has no JVM analogue). Callers must get a clear
 * {@link UnsupportedOperationException} pointing at the FFI backend rather than a silent
 * null dispatch or a confusing NullPointerException from deeper in the stack.
 *
 * <p>This test locks that contract down: the day someone adds a partial implementation
 * that papers over the semantics, this will fail.
 */
@BackendParameterized
class JvmTableManagerSpiBuilderFromTest {

    @Test
    void builderFrom_throwsUnsupportedOperationWithBackendHint() {
        JvmTableManagerSpi spi = new JvmTableManagerSpi();

        // engine and existingSnapshot are irrelevant; the method must fail before dereferencing.
        UnsupportedOperationException ex = assertThrows(
            UnsupportedOperationException.class,
            () -> spi.builderFrom(null, null));

        String msg = ex.getMessage();
        assertTrue(msg.contains("JVM kernel backend"),
            "Message must name the active backend so the failure is self-diagnosing. Got: "
                + msg);
        assertTrue(msg.contains("builderFrom"),
            "Message must name the operation. Got: " + msg);
    }

    @Test
    void builderFrom_throwsBeforeTouchingArguments() {
        JvmTableManagerSpi spi = new JvmTableManagerSpi();

        // If the implementation ever starts dereferencing args before rejecting, this throws
        // NullPointerException instead of UnsupportedOperationException -- catches the drift.
        assertThrows(
            UnsupportedOperationException.class,
            () -> spi.builderFrom(null, null),
            "builderFrom must fail on unsupported semantics, not null inputs.");
    }

    @Test
    void correlationDoesNotChangeJvmSnapshotOrScanBehavior() {
        String table = TestResourceUtil.getResourcePath(
            JvmTableManagerSpiBuilderFromTest.class, "/basic_append/delta");
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table);
             SnapshotBuilder builder = new JvmTableManagerSpi().builder(engine, table)) {
            assertThrows(NullPointerException.class, () -> builder.withCorrelationId(null));
            assertSame(builder, builder.withCorrelationId("jvm-snapshot"));
            try (Snapshot snapshot = builder.atVersion(0).build();
                 ScanBuilder scanBuilder = snapshot.getScanBuilder()) {
                assertEquals(0, snapshot.getVersion());
                assertThrows(NullPointerException.class,
                    () -> scanBuilder.withCorrelationId(null));
                assertSame(scanBuilder, scanBuilder.withCorrelationId("jvm-scan"));
                try (Scan scan = scanBuilder.build()) {
                    assertTrue(scan.getRemainingFilter().isEmpty());
                }
            }
        }
    }

    @Test
    void backend_reportsJvm() {
        JvmTableManagerSpi spi = new JvmTableManagerSpi();
        // Locks the backend discriminator used by SpiLoader.loadFor(...) during dispatch.
        // If this returns "jnr" by mistake, cross-backend dispatch breaks silently.
        String backend = spi.backend();
        assertTrue("jvm".equalsIgnoreCase(backend),
            "JvmTableManagerSpi must report backend() = 'jvm'. Got: " + backend);
    }
}
