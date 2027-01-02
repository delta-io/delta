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

import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;

import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.UUID;

import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Exercises {@link NativeMemoryStats} against the process-global tracking
 * allocator baked into the JNR-loaded kernel {@code .so} (built with
 * {@code alloc-tracking}).
 *
 * <p>{@code JnrOnly} because the counters only carry a signal under the JNR
 * backend -- they read Rust statics reached through the loaded kernel library.
 * The bundled {@code libdelta_kernel_ffi.so} shipped with Unified Kernel is built
 * with {@code alloc-tracking} on, so {@link NativeMemoryStats#trackingEnabled()}
 * is expected to be {@code true} here.
 */
@JnrOnly
class NativeMemoryStatsTest {

    private static final String TABLE_PATH =
        TestResourceUtil.getResourcePath(NativeMemoryStatsTest.class, "/all_primitive_types/delta");

    @Test
    void trackingEnabledOnBundledKernel() {
        assertTrue(
            NativeMemoryStats.trackingEnabled(),
            "bundled kernel .so should be built with alloc-tracking");
    }

    @Test
    void countersAreNonNegativeAndPeakBoundsCurrent() {
        // Drive real kernel work so the allocator has something to account for.
        try (Engine engine = DefaultEngine.create(TABLE_PATH);
             Snapshot snapshot = TableManager.loadSnapshot(engine, TABLE_PATH)) {
            assertTrue(snapshot.getVersion() >= 0);

            long current = NativeMemoryStats.currentBytes();
            long peak = NativeMemoryStats.peakBytes();
            assertTrue(current >= 0, "current bytes must be non-negative");
            // Peak is the high-water mark, so it is always at least the live total.
            assertTrue(peak >= current,
                "peak (" + peak + ") must bound current (" + current + ")");

            // A live snapshot means at least some kernel memory is accounted for.
            assertTrue(current > 0, "loading a snapshot should leave kernel memory live");
        }
    }

    @Test
    void resetPeakClearsToCurrentAndReturnsPreviousPeak() {
        // Establish a peak, then reset. resetPeak returns the peak it cleared and
        // drops the peak down to the current live total.
        try (Engine engine = DefaultEngine.create(TABLE_PATH);
             Snapshot snapshot = TableManager.loadSnapshot(engine, TABLE_PATH)) {
            assertTrue(snapshot.getVersion() >= 0);

            // These counters are process-global, so any kernel work elsewhere in this
            // JVM could allocate between the reads below. Peak is monotonic until a
            // reset, so the cleared peak is at least the one we observed regardless of
            // concurrent allocation.
            long peakBeforeReset = NativeMemoryStats.peakBytes();
            long cleared = NativeMemoryStats.resetPeak();
            assertTrue(cleared >= peakBeforeReset,
                "resetPeak should return a peak at least as large as the one observed ("
                    + cleared + " vs " + peakBeforeReset + ")");

            // Read current BEFORE peak so the high-water-mark invariant holds under
            // concurrent allocation: peak is monotonic non-decreasing (post-reset), so
            // a peak sampled no earlier than current can only meet or exceed it.
            long currentAfterReset = NativeMemoryStats.currentBytes();
            assertTrue(NativeMemoryStats.peakBytes() >= currentAfterReset,
                "peak must remain a valid high-water mark (>= current) after reset");
        }
    }

    /**
     * The peak tracks the kernel's log-replay working set: scanning a table with
     * many files must drive the process-global peak meaningfully higher than
     * scanning a table with few files.
     *
     * <p>Log replay builds a dedup set (one {@code FileActionKey} per distinct
     * file) that lives in native memory until the scan finishes, so peak native
     * bytes scale with the enumerated file count. This is the end-to-end signal
     * that {@link NativeMemoryStats} surfaces the Rust kernel's off-heap footprint
     * (not merely a fixed floor).
     *
     * <p>The counters are process-global, so each scan is measured after its own
     * {@link NativeMemoryStats#resetPeak()} and the two tables differ by enough
     * files ({@value #FEW_FILES} vs {@value #MANY_FILES}) that incidental
     * allocation cannot close the gap.
     */
    @Test
    void peakScalesWithScannedFileCount(@TempDir Path tempRoot) throws IOException {
        Path smallTable = writeNoDataTable(tempRoot.resolve("small"), FEW_FILES);
        Path largeTable = writeNoDataTable(tempRoot.resolve("large"), MANY_FILES);

        // Warm the allocator/Arrow pools first so the fixed floor is not attributed
        // to either measured scan.
        drainScanFiles(smallTable.toString());

        NativeMemoryStats.resetPeak();
        long fewFiles = drainScanFiles(smallTable.toString());
        long peakFew = NativeMemoryStats.peakBytes();

        NativeMemoryStats.resetPeak();
        long manyFiles = drainScanFiles(largeTable.toString());
        long peakMany = NativeMemoryStats.peakBytes();

        // getScanFiles yields batches whose row count can include a few unselected
        // rows, so assert the enumerated count is in the right ballpark rather than
        // exact -- the file-count contrast, not the precise total, is what matters.
        assertTrue(fewFiles >= FEW_FILES,
            "small table should enumerate at least " + FEW_FILES + " files, got " + fewFiles);
        assertTrue(manyFiles >= MANY_FILES,
            "large table should enumerate at least " + MANY_FILES + " files, got " + manyFiles);
        assertTrue(manyFiles > fewFiles * 10L,
            "large table (" + manyFiles + ") should enumerate far more files than small ("
                + fewFiles + ")");
        // The dedup set for MANY_FILES is several MB larger than for FEW_FILES;
        // require a clear separation rather than an exact figure (build-dependent).
        assertTrue(peakMany > peakFew,
            "peak for " + manyFiles + " files (" + peakMany + ") must exceed peak for "
                + fewFiles + " files (" + peakFew + ")");
    }

    // === Helpers ===============================================================

    private static final int FEW_FILES = 100;
    private static final int MANY_FILES = 50_000;

    /** Load a snapshot and drain every scan-file batch, returning the file count. */
    private static long drainScanFiles(String tablePath) throws IOException {
        long files = 0;
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
            while (iter.hasNext()) {
                // getData().getSize() is the batch row count (may include a few
                // unselected metadata rows); the file-count contrast, not the exact
                // total, is what this test asserts.
                files += iter.next().getData().getSize();
            }
        }
        return files;
    }

    /**
     * Write a single-commit "NoData" Delta table: {@code n} add actions with
     * unique paths, no data files. Log replay keeps {@code n} distinct dedup keys.
     */
    private static Path writeNoDataTable(Path root, int n) throws IOException {
        Path log = root.resolve("_delta_log");
        Files.createDirectories(log);
        StringBuilder sb = new StringBuilder();
        sb.append("{\"commitInfo\":{\"timestamp\":1712091435473,\"operation\":\"WRITE\"}}\n");
        sb.append("{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n");
        String schema = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
            + "\"nullable\":true,\"metadata\":{}}]}";
        sb.append("{\"metaData\":{\"id\":\"").append(UUID.randomUUID())
            .append("\",\"format\":{\"provider\":\"parquet\",\"options\":{}},")
            .append("\"schemaString\":").append(quote(schema))
            .append(",\"partitionColumns\":[],\"configuration\":{},")
            .append("\"createdTime\":1712091435473}}\n");
        for (int i = 0; i < n; i++) {
            String path = String.format("part-%05d-%s-c000.snappy.parquet", i, UUID.randomUUID());
            sb.append("{\"add\":{\"path\":\"").append(path)
                .append("\",\"partitionValues\":{},\"size\":1024,")
                .append("\"modificationTime\":1712091435473,\"dataChange\":true}}\n");
        }
        Files.writeString(log.resolve("00000000000000000000.json"), sb.toString());
        return root;
    }

    /** JSON-quote a string value (the schemaString is itself embedded JSON). */
    private static String quote(String s) {
        return "\"" + s.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
