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

import java.util.ArrayList;
import java.util.List;
import java.util.function.Consumer;

import io.delta.kernel.SnapshotReader;

import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class JnrSnapshotExternalizationNativeMemoryTest {
    private static final String TABLE = TestResourceUtil.getResourcePath(
        JnrSnapshotExternalizationNativeMemoryTest.class, "/basic_partitioned/delta");

    @Test
    void nativeOperationsRetainSnapshotUntilExternalize() throws Throwable {
        List<SnapshotReader> readers = new ArrayList<>();
        List<io.delta.unified_kernel.SnapshotReader> unifiedReaders = new ArrayList<>();
        assertNoNativeMemoryRetained("snapshot residency cycle", snapshot -> {
            for (int i = 0; i < 20; i++) {
                readers.add(snapshot.reader().withCorrelationId("reader-" + i));
                unifiedReaders.add(
                    snapshot.unifiedSnapshot().reader().withCorrelationId("unified-" + i));
            }
            long version = snapshot.getVersion();
            snapshot.internalize();
            long address = snapshot.withNativeHandle(handle -> handle.address());
            assertEquals(version,
                snapshot.withNativeHandle(JnrEnv.lib()::version).longValue());
            snapshot.internalize();
            assertEquals(version,
                snapshot.withNativeHandle(JnrEnv.lib()::version).longValue());
            assertEquals(address,
                snapshot.withNativeHandle(handle -> handle.address()).longValue(),
                "native operations and repeated internalize must reuse the resident handle");
        });
        assertTrue(!readers.isEmpty() && !unifiedReaders.isEmpty());
    }

    @Test
    void failedNativeOperationRetainsSnapshotUntilExternalize() throws Throwable {
        assertNoNativeMemoryRetained("failed snapshot operation", snapshot -> {
            RuntimeException failure = new IllegalArgumentException("operation failed");
            snapshot.internalize();
            long address = snapshot.withNativeHandle(handle -> handle.address());
            assertSame(failure, assertThrows(IllegalArgumentException.class, () ->
                snapshot.withNativeHandle(handle -> { throw failure; })));
            assertEquals(snapshot.getVersion(),
                snapshot.withNativeHandle(JnrEnv.lib()::version).longValue());
            assertEquals(address,
                snapshot.withNativeHandle(handle -> handle.address()).longValue(),
                "a failed operation must retain the resident handle");
        });
    }

    @Test
    void scanCloseAndExternalizeRestoreIdleMemory() throws Throwable {
        assertNoNativeMemoryRetained("externalized snapshot scan", snapshot -> {
            snapshot.internalize();
            try (ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder();
                 Scan scan = builder.build()) {
                assertEquals(snapshot.getSchema(), scan.getLogicalSchema());
            }
        });
    }

    private static void assertNoNativeMemoryRetained(
            String name, Consumer<JnrSnapshot> operation) throws Throwable {
        List<JnrSnapshot> snapshots = new ArrayList<>();
        try {
            NativeMemoryAssertions.assertNoNativeMemoryLeak(name, () -> {
                try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine()) {
                    JnrSnapshot snapshot = JnrSnapshot.create(engine, TABLE);
                    snapshots.add(snapshot);
                    assertTrue(snapshot.externalize());
                    try {
                        operation.accept(snapshot);
                    } finally {
                        assertTrue(snapshot.externalize());
                    }
                }
                // Engine shutdown waits for worker cleanup. Keep snapshots open so their
                // close() cannot hide native state retained after externalize().
            });
        } finally {
            snapshots.forEach(JnrSnapshot::close);
        }
    }
}
