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

import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.Snapshot;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

@BackendParameterized
class SnapshotTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(SnapshotTest.class, "/basic_append/delta");

    // -- Helpers ----------------------------------------------------------------

    private static Engine makeEngine(String path) {
        return DefaultEngine.create(path);
    }

    // -- Tests ------------------------------------------------------------------

    @Test
    void testLatestSnapshot() {
        Engine engine = makeEngine(BASIC_APPEND_PATH);
        assertDoesNotThrow(() -> TableManager.loadSnapshot(engine, BASIC_APPEND_PATH));
    }

    @Test
    void testGetPath() {
        Engine engine = makeEngine(BASIC_APPEND_PATH);
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            String path = snapshot.getPath();
            assertNotNull(path);
            // The Rust engine normalizes the path (may add file:// scheme, trailing slash).
            // Assert it contains the original path's final component.
            assertTrue(path.contains("basic_append"),
                "expected path to contain 'basic_append', got: " + path);
        }
    }

    @Test
    void testGetDataPathIsDecodedAndResolvesToSameResource() {
        // getPath() is URL-decoded on the FFI backend (e.g. `file:/tmp/my table`, not
        // `file:/tmp/my%20table`) so callers can feed it straight to
        // `new org.apache.hadoop.fs.Path(String)`, which treats its input as already-decoded
        // (see the Snapshot#getDataPath javadoc). getDataPath() returns the same value -- the
        // interface default aliases getPath() -- so the two are equal. Verify the decoded
        // contract and that both resolve to the same underlying resource.
        Engine engine = makeEngine(BASIC_APPEND_PATH);
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            String path = snapshot.getPath();
            String dataPath = snapshot.getDataPath();
            assertFalse(dataPath.contains("%"),
                "expected getDataPath() to be URL-decoded, got: " + dataPath);
            assertEquals(
                java.net.URI.create(path).getPath(),
                java.net.URI.create(dataPath).getPath(),
                "expected getPath() and getDataPath() to resolve to the same filesystem path");
        }
    }

    @Test
    void testGetLogPathIsTableRootPlusDeltaLog() {
        Engine engine = makeEngine(BASIC_APPEND_PATH);
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            String logPath = snapshot.getLogPath();
            assertNotNull(logPath);
            assertTrue(logPath.endsWith("_delta_log"),
                "expected log path to end in '_delta_log', got: " + logPath);
            assertTrue(logPath.contains("basic_append"),
                "expected log path to contain 'basic_append', got: " + logPath);
            // Invariant: getLogPath() is getPath() + "/_delta_log", irrespective of any
            // trailing '/' on the table root.
            String tableRoot = snapshot.getPath();
            String expected = tableRoot.endsWith("/")
                ? tableRoot + "_delta_log"
                : tableRoot + "/_delta_log";
            assertEquals(expected, logPath);
        }
    }

    @Test
    void testGetTimestamp() {
        Engine engine = makeEngine(BASIC_APPEND_PATH);
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            long timestamp = snapshot.getTimestamp(engine);
            // Sanity check: timestamp is a positive value representing epoch millis.
            assertTrue(timestamp > 0, "expected positive timestamp, got: " + timestamp);
        }
    }

    @Test
    void testGetScanBuilderNoArgUsesCapturedEngine() {
        // The wrapper Snapshot.getScanBuilder() (no-arg) is backed by the engine
        // captured at TableManager.loadSnapshot time. Verifies the resulting scan
        // builder works without the caller threading an engine through.
        Engine engine = makeEngine(BASIC_APPEND_PATH);
        try (Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            io.delta.kernel.ScanBuilder builder = snapshot.getScanBuilder();
            assertNotNull(builder);
            try (io.delta.kernel.Scan scan = builder.build()) {
                assertNotNull(scan);
            }
        }
    }
}
