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

import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.unified_kernel.logging.KernelLogs;
import io.delta.unified_kernel.logging.Level;
import io.delta.unified_kernel.logging.LogEvent;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.internal.DeltaHistoryManager;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end coverage for Rust event filtering and the JNR log-event trampoline. */
@JnrOnly
class JnrTraceReportingTest {
    private static final String TABLE_PATH = TestResourceUtil.getResourcePath(
        JnrTraceReportingTest.class, "/basic_append/delta");
    // Each threshold variant runs in a fresh JVM: subscriptions cannot be replaced.
    private static final Level MAX_LEVEL = Level.valueOf(
        System.getProperty("delta.kernel.test.traceLevel", "TRACE"));
    private static final List<LogEvent> EVENTS = new CopyOnWriteArrayList<>();
    private static final AtomicBoolean FAIL_NEXT_EVENT = new AtomicBoolean();

    @BeforeAll
    static void bind() {
        assertThrows(NullPointerException.class, () -> KernelLogs.bind(MAX_LEVEL, null));
        assertThrows(IllegalArgumentException.class,
            () -> KernelLogs.bind(Level.UNRECOGNIZED, event -> {}));
        assertTrue(KernelLogs.bind(MAX_LEVEL, event -> {
            if (FAIL_NEXT_EVENT.getAndSet(false)) {
                throw new LinkageError("test-only trace consumer failure");
            }
            EVENTS.add(event);
        }));
    }

    @Test
    void reportsRustEventsAtConfiguredSeverity(@TempDir Path directory) throws Exception {
        EVENTS.clear();
        loadHistoryWithEqualCommitTimestamps(directory.resolve("history"));
        loadWithOversizedCheckpointHint(directory.resolve("oversized-hint"));
        loadInvalidSnapshot(directory.resolve("invalid"));
        List<LogEvent> events = List.copyOf(EVENTS);

        LogEvent failure = events.stream()
            .filter(event -> event.message().equals(
                "failed to construct snapshot from log segment"))
            .findFirst().orElseThrow(() -> new AssertionError(events.toString()));
        assertEquals(Level.ERROR, failure.level());
        assertEquals("delta_kernel::snapshot", failure.target());
        assertTrue(failure.file().endsWith("kernel/src/snapshot/mod.rs"), failure.toString());
        assertTrue(failure.line() > 0, failure.toString());

        assertEquals(includes(Level.WARN), events.stream()
            .anyMatch(event -> event.level() == Level.WARN
                && event.message().startsWith("invalid _last_checkpoint JSON:")),
            events.toString());
        assertEquals(includes(Level.INFO), events.stream()
            .anyMatch(event -> event.level() == Level.INFO
                && event.message().equals("Created snapshot")), events.toString());
        assertEquals(includes(Level.DEBUG), events.stream()
            .anyMatch(event -> event.level() == Level.DEBUG
                && event.message().startsWith(
                    "dropping _last_checkpoint sidecarFiles above threshold")),
            events.toString());
        assertEquals(includes(Level.TRACE), events.stream()
            .anyMatch(event -> event.level() == Level.TRACE
                && event.message().equals("Dropping snapshot")), events.toString());
        assertEquals(includes(Level.TRACE), events.stream()
            .anyMatch(event -> event.level() == Level.TRACE
                && event.message().equals("Adjusted non-monotonic timestamp")), events.toString());
        assertTrue(events.stream().allMatch(event ->
            event.level() != Level.UNRECOGNIZED && includes(event.level())), events.toString());
    }

    @Test
    void rejectedReplacementKeepsOriginalConsumer(@TempDir Path invalidTable) throws Exception {
        AtomicInteger replacementCalls = new AtomicInteger();
        assertFalse(KernelLogs.bind(Level.TRACE, event -> replacementCalls.incrementAndGet()));
        EVENTS.clear();
        loadInvalidSnapshot(invalidTable);
        assertTrue(EVENTS.stream().anyMatch(event -> event.level() == Level.ERROR));
        assertEquals(0, replacementCalls.get());
    }

    @Test
    void consumerFailureDoesNotPreventLaterDelivery(@TempDir Path invalidTable) throws Exception {
        FAIL_NEXT_EVENT.set(true);
        loadInvalidSnapshot(invalidTable);
        assertFalse(FAIL_NEXT_EVENT.get(), "a real Rust event must invoke the failing consumer");

        EVENTS.clear();
        loadInvalidSnapshot(invalidTable);
        assertTrue(EVENTS.stream().anyMatch(event -> event.level() == Level.ERROR),
            "events must still reach Java after the consumer throws");
    }

    private static boolean includes(Level level) {
        return level.discriminant() <= MAX_LEVEL.discriminant();
    }

    private static void loadHistoryWithEqualCommitTimestamps(Path table) throws Exception {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        // Rust warns about the invalid hint, then falls back to listing the commit files.
        Files.writeString(log.resolve("_last_checkpoint"), "invalid checkpoint hint");
        long timestamp = 1700000000000L;
        for (int version = 0; version < 3; version++) {
            String name = String.format("%020d.json", version);
            Path commit = log.resolve(name);
            String sourceName = String.format("%020d.json", Math.min(version, 1));
            Files.copy(Path.of(TABLE_PATH, "_delta_log", sourceName), commit);
            long modified = version == 2 ? timestamp + 1000 : timestamp;
            Files.setLastModifiedTime(commit, FileTime.fromMillis(modified));
        }

        String path = table.toString();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(path);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, path)) {
            // Keep the query below the latest timestamp so Rust searches the earlier commits,
            // adjusts their equal timestamps, and emits a TRACE event.
            DeltaHistoryManager.Commit commit =
                JnrHistory.latestVersionAsOf(snapshot, timestamp + 1, false);
            assertEquals(1L, commit.getVersion());
            assertEquals(timestamp + 1, commit.getTimestamp());
        }
    }

    private static void loadWithOversizedCheckpointHint(Path table) throws Exception {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        Files.copy(Path.of(TABLE_PATH, "_delta_log", "00000000000000000000.json"),
            log.resolve("00000000000000000000.json"));
        // Rust drops a V2 hint's sidecar list above its threshold and emits a DEBUG event while
        // parsing the hint. The hinted checkpoint does not exist, so Rust replays the commit.
        StringBuilder sidecars = new StringBuilder();
        for (int index = 0; index < 64; index++) {
            if (index > 0) sidecars.append(',');
            sidecars.append("{\"path\":\"sidecar-").append(index).append(".parquet\",")
                .append("\"sizeInBytes\":1,\"modificationTime\":1}");
        }
        Files.writeString(log.resolve("_last_checkpoint"),
            "{\"version\":0,\"size\":1,\"v2Checkpoint\":{\"path\":"
                + "\"00000000000000000000.checkpoint.11111111-1111-1111-1111-111111111111.json\","
                + "\"sidecarFiles\":[" + sidecars + "]}}");

        String path = table.toString();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(path);
                Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, path)) {
            assertEquals(0L, snapshot.getVersion());
        }
    }

    private static void loadInvalidSnapshot(Path table) throws Exception {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        // A protocol without metadata reaches Rust snapshot construction and emits an ERROR.
        Files.writeString(log.resolve("00000000000000000000.json"),
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n");
        String path = table.toString();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(path)) {
            assertThrows(InvalidTableException.class, () -> {
                try (Snapshot ignored = new JnrTableManagerSpi().loadSnapshot(engine, path)) {
                    throw new AssertionError("snapshot without metadata must fail");
                }
            });
        }
    }
}
