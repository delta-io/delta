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
import java.util.List;
import java.util.Map;
import java.util.function.Consumer;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.SnapshotTestUtils;
import io.delta.kernel.internal.checkpoints.CheckpointSpec;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotReader;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.internal.ScanImpl;
import io.delta.kernel.metrics.KernelMetricEvent;
import io.delta.kernel.metrics.KernelMetrics;
import io.delta.kernel.utils.CloseableIterator;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** End-to-end coverage for Rust metric reporting through the JNR metric-event trampoline. */
@JnrOnly
class JnrMetricReportingTest {
    private static final String TABLE_PATH = TestResourceUtil.getResourcePath(
        JnrMetricReportingTest.class, "/basic_append/delta");
    private static final List<KernelMetricEvent> EVENTS = new CopyOnWriteArrayList<>();
    private static final AtomicBoolean FAIL_NEXT_EVENT = new AtomicBoolean();

    @BeforeAll
    static void bind() {
        assertThrows(NullPointerException.class, () -> KernelMetrics.bind(null));
        KernelMetrics.bind(event -> {
            if (FAIL_NEXT_EVENT.getAndSet(false)) {
                throw new LinkageError("test-only metric consumer failure");
            }
            EVENTS.add(event);
        });
    }

    @Test
    void reportsSnapshotMetricPayloads() {
        EVENTS.clear();
        loadSnapshot();
        KernelMetricEvent.LogSegmentLoadSuccess logSegment =
            onlyEvent(KernelMetricEvent.LogSegmentLoadSuccess.class);
        assertEquals(KernelMetricEvent.TableType.PATH_BASED, logSegment.tableType());
        assertEquals(KernelMetricEvent.LoadType.FULL, logSegment.loadType());
        assertEquals(2L, logSegment.numCommitFiles());
        assertEquals(0L, logSegment.numCheckpointFiles());
        assertEquals(0L, logSegment.numCompactionFiles());
        assertFalse(logSegment.hasCrc());
        assertTrue(logSegment.durationNs() >= 0);

        KernelMetricEvent.ProtocolMetadataLoadSuccess metadata =
            onlyEvent(KernelMetricEvent.ProtocolMetadataLoadSuccess.class);
        assertEquals(KernelMetricEvent.TableType.PATH_BASED, metadata.tableType());
        assertEquals(KernelMetricEvent.LoadType.FULL, metadata.loadType());
        assertEquals(KernelMetricEvent.ProtocolMetadataSource.FULL_REPLAY, metadata.source());
        assertTrue(metadata.durationNs() >= 0);

        KernelMetricEvent.SnapshotBuildSuccess snapshot =
            onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class);
        assertEquals(KernelMetricEvent.TableType.PATH_BASED, snapshot.tableType());
        assertEquals(KernelMetricEvent.LoadType.FULL, snapshot.loadType());
        assertTrue(snapshot.durationNs() >= 0);
        assertEquals(1L, snapshot.version());
        assertEquals(logSegment.operationId(), snapshot.operationId());
        assertEquals(metadata.operationId(), snapshot.operationId());
        assertNativeOperationContext(snapshot.operationId(), snapshot.correlationId());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void correlatedCompatBuildersReachNativeSnapshotAndScanReports(
            boolean publicWrapper, @TempDir Path temp) throws Exception {
        String table = SnapshotTestUtils.createTwoVersionTable(temp);
        SnapshotTestUtils.enableClusteringAndDomainMetadata(table);
        SnapshotTestUtils.enableInCommitTimestamps(table);
        EVENTS.clear();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table);
             SnapshotBuilder snapshotBuilder = TableManager.loadSnapshot(table);
             Snapshot owner = snapshotBuilder.withCorrelationId("compat-snapshot").build(engine)) {
            Snapshot snapshot = publicWrapper ? owner : JnrSnapshot.require(owner);
            var loaded = onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class);
            assertEquals(Optional.of("compat-snapshot"), loaded.correlationId());
            assertTrue(snapshot.externalize("compat-export"));
            assertReconstruction("compat-domain", id ->
                snapshot.reader().withCorrelationId(id).getActiveDomainMetadataMap());
            assertReconstruction("compat-clustering", id ->
                snapshot.reader().withCorrelationId(id).getClusteringColumnInfos());
            assertReconstruction("compat-watermark", id ->
                snapshot.reader().withCorrelationId(id).getRowTrackingHighWaterMark(engine));
            assertReconstruction("compat-timestamp", id ->
                assertEquals(12345L, snapshot.reader().withCorrelationId(id).getTimestamp(engine)));
            assertReconstruction("compat-checkpoint", id ->
                assertTrue(snapshot.reader().withCorrelationId(id)
                    .getCheckpointInfoOpt().isEmpty()));
            assertEquals(2L, snapshot.reader().withCorrelationId("compat-count")
                .getNumDeltaFilesOpt().orElseThrow());
            assertTrue(snapshot.reader().withCorrelationId("compat-bytes")
                .getTotalDeltaFilesByteSizeOpt().orElseThrow() > 0);
            assertEquals(CheckpointSpec.NONE,
                snapshot.reader().withCorrelationId("compat-type").getSelectedCheckpointSpec());
            EVENTS.clear();
            try (ScanBuilder scanBuilder =
                     snapshot.reader().withCorrelationId("compat-scan").getScanBuilder();
                 Scan scan = scanBuilder.build();
                 CloseableIterator<FilteredColumnarBatch> files = scan.getScanFiles(engine)) {
                while (files.hasNext()) files.next();
                if (publicWrapper) assertTrue(scan instanceof ScanImpl);
                assertTrue(scan.getScanPlan(engine).isPresent());
            }
            var rebuilt = onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class);
            var scan = onlyEvent(KernelMetricEvent.ScanMetadataCompleted.class);
            assertEquals(Optional.of("compat-scan"), rebuilt.correlationId());
            assertEquals(Optional.of("compat-scan"), scan.correlationId());
            assertNotEquals(rebuilt.operationId(), scan.operationId());
            var plan = onlyEvent(KernelMetricEvent.ScanPlanGenerationCompleted.class);
            assertEquals(Optional.of("compat-scan"), plan.correlationId());

            EVENTS.clear();
            SnapshotReader first = snapshot.reader().withCorrelationId("reader-a");
            SnapshotReader second = first.withCorrelationId("reader-b");
            Map<String, SnapshotReader> readers = Map.of("reader-a", first, "reader-b", second);
            assertTrue(EVENTS.isEmpty(), "configuring readers must not load native state");
            assertThrows(NullPointerException.class, () -> first.withCorrelationId(null));
            var pool = Executors.newFixedThreadPool(2);
            try {
                for (boolean externalized : List.of(false, true)) {
                    if (externalized) assertTrue(snapshot.externalize());
                    else snapshot.internalize();
                    EVENTS.clear();
                    CyclicBarrier barrier = new CyclicBarrier(2);
                    var reads = readers.values().stream().map(reader ->
                        CompletableFuture.runAsync(() -> {
                            try {
                                barrier.await(10, TimeUnit.SECONDS);
                                reader.getActiveDomainMetadataMap();
                                reader.getRowTrackingHighWaterMark(engine);
                                try (ScanBuilder builderForQuery = reader.getScanBuilder();
                                     Scan scanForQuery = builderForQuery.build()) {
                                    if (publicWrapper) assertTrue(scanForQuery instanceof ScanImpl);
                                    assertTrue(scanForQuery.getScanPlan(engine).isPresent());
                                }
                            } catch (Exception error) {
                                throw new RuntimeException(error);
                            }
                        }, pool)).toList();
                    reads.forEach(read -> read.orTimeout(30, TimeUnit.SECONDS).join());
                    var domains = eventsOf(KernelMetricEvent.DomainMetadataLoadSuccess.class);
                    var plans = eventsOf(KernelMetricEvent.ScanPlanGenerationCompleted.class);
                    var rebuilds = eventsOf(KernelMetricEvent.SnapshotBuildSuccess.class);
                    assertEquals(4, domains.size());
                    assertEquals(2, plans.size());
                    assertEquals(externalized ? 6 : 0, rebuilds.size());
                    readers.keySet().forEach(id -> {
                        assertEquals(2, domains.stream()
                            .filter(e -> e.correlationId().equals(Optional.of(id))).count());
                        assertEquals(1, plans.stream()
                            .filter(e -> e.correlationId().equals(Optional.of(id))).count());
                        assertEquals(externalized ? 3 : 0, rebuilds.stream()
                            .filter(e -> e.correlationId().equals(Optional.of(id))).count());
                    });
                }
            } finally {
                pool.shutdownNow();
            }
            EVENTS.clear();
            first.withCorrelationId("").getActiveDomainMetadataMap();
            assertTrue(onlyEvent(KernelMetricEvent.DomainMetadataLoadSuccess.class)
                .correlationId().isEmpty());
            EVENTS.clear();
            first.getActiveDomainMetadataMap();
            assertEquals(Optional.of("reader-a"),
                onlyEvent(KernelMetricEvent.DomainMetadataLoadSuccess.class).correlationId());
            snapshot.close();
            assertThrows(IllegalStateException.class, first::getScanBuilder);
            assertThrows(IllegalStateException.class, second::getActiveDomainMetadataMap);
        }
    }

    private static void assertReconstruction(String id, Consumer<String> read) {
        EVENTS.clear();
        read.accept(id);
        assertEquals(Optional.of(id),
            onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class).correlationId());
    }

    @Test
    void reportsScanContextAndActionTransformTiming() throws Exception {
        EVENTS.clear();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(TABLE_PATH);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH);
             ScanBuilder builder = snapshot.getScanBuilder();
             Scan scan = builder.build();
             CloseableIterator<FilteredColumnarBatch> files = scan.getScanFiles(engine)) {
            while (files.hasNext()) {
                files.next();
            }
        }
        KernelMetricEvent.SnapshotBuildSuccess snapshot =
                onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class);
        KernelMetricEvent.ScanMetadataCompleted scan =
                onlyEvent(KernelMetricEvent.ScanMetadataCompleted.class);
        assertNotEquals(snapshot.operationId(), scan.operationId());
        assertNativeOperationContext(scan.operationId(), scan.correlationId());
        assertTrue(scan.actionTransformTimeNs() >= 0);
        assertEquals(2, scan.numSelectedAddFiles());
    }

    @Test
    void reportsSnapshotFailure(@TempDir Path table) throws Exception {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        Files.writeString(log.resolve("00000000000000000000.json"),
            "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}\n");
        String path = table.toString();
        EVENTS.clear();
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(path)) {
            assertThrows(InvalidTableException.class, () -> {
                try (Snapshot ignored = new JnrTableManagerSpi().loadSnapshot(engine, path)) {
                    throw new AssertionError("snapshot without metadata must fail");
                }
            });
        }
        KernelMetricEvent.SnapshotBuildFailure failure =
            onlyEvent(KernelMetricEvent.SnapshotBuildFailure.class);
        assertEquals(KernelMetricEvent.TableType.PATH_BASED, failure.tableType());
        assertEquals(KernelMetricEvent.LoadType.FULL, failure.loadType());
        assertNativeOperationContext(failure.operationId(), failure.correlationId());
        assertEquals(onlyEvent(KernelMetricEvent.ProtocolMetadataLoadFailure.class)
                .operationId(), failure.operationId());
        assertTrue(EVENTS.stream().noneMatch(
            KernelMetricEvent.SnapshotBuildSuccess.class::isInstance));
    }

    @Test
    void rejectedReplacementKeepsOriginalConsumer() {
        AtomicInteger replacementCalls = new AtomicInteger();
        assertThrows(IllegalStateException.class,
            () -> KernelMetrics.bind(event -> replacementCalls.incrementAndGet()));
        EVENTS.clear();
        loadSnapshot();
        onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class);
        assertEquals(0, replacementCalls.get());
    }

    @Test
    void consumerFailureDoesNotPreventLaterDelivery() {
        FAIL_NEXT_EVENT.set(true);
        loadSnapshot();
        assertFalse(FAIL_NEXT_EVENT.get(), "a real Rust metric must invoke the failing consumer");

        EVENTS.clear();
        loadSnapshot();
        onlyEvent(KernelMetricEvent.SnapshotBuildSuccess.class);
    }

    private static void assertNativeOperationContext(
            UUID operationId, Optional<String> correlationId) {
        assertEquals(4, operationId.version(), operationId::toString);
        assertEquals(2, operationId.variant(), operationId::toString);
        assertEquals(Optional.empty(), correlationId);
    }

    private static <T extends KernelMetricEvent> List<T> eventsOf(Class<T> type) {
        return EVENTS.stream().filter(type::isInstance).map(type::cast).toList();
    }

    private static <T extends KernelMetricEvent> T onlyEvent(Class<T> type) {
        List<T> events = EVENTS.stream().filter(type::isInstance).map(type::cast).toList();
        assertEquals(1, events.size(), EVENTS.toString());
        return events.get(0);
    }

    private static void loadSnapshot() {
        try (Engine engine = new JnrDefaultEngineSpi().createForPath(TABLE_PATH);
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, TABLE_PATH)) {
            assertEquals(1L, snapshot.getVersion());
        }
    }
}
