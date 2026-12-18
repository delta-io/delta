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

import com.fasterxml.jackson.databind.ObjectMapper;

import io.delta.unified_kernel.internal.ffi.ErrorCallback;

import io.delta.kernel.util.JnrOnly;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.internal.stats.FileSizeHistogram;
import io.delta.kernel.metrics.FileSizeHistogramResult;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import io.delta.kernel.metrics.KernelMetricEvent;
import io.delta.kernel.metrics.KernelMetrics;

import io.delta.unified_kernel.exceptions.DeltaException;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardCopyOption;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end smoke test for the JNR backend's {@code loadSnapshot} path.
 *
 * <p>Bypasses {@code TableManager} and {@code KernelBackend.resolve()} (which caches
 * a single backend per JVM via a lazy holder, making it awkward to flip between
 * backends in the same Surefire fork) and dispatches directly through the JNR SPI
 * provider. That is sufficient to validate:
 *
 * <ul>
 *   <li>{@code libdelta_kernel_ffi.so} is found and loaded by JNR's {@code LibraryLoader}.
 *   <li>{@link io.delta.unified_kernel.internal.ffi.bindings.KernelStringSlice} marshals UTF-8 path
 * bytes
 *       across the FFI boundary.
 *   <li>The error callback ({@link ErrorCallback}) is reachable from the kernel.
 *   <li>{@link io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedSnapshot}'s
 *       tag-and-body shape matches the cbindgen layout.
 *   <li>{@code version} returns through the FFI on a non-trivial table.
 * </ul>
 */
@JnrOnly
class JnrSnapshotSmokeTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(JnrSnapshotSmokeTest.class, "/basic_append/delta");
    private static final String CRC_FULL_PATH =
        TestResourceUtil.getResourcePath(JnrSnapshotSmokeTest.class, "/crc_full/delta");
    private static final String ADAPTIVE_METADATA_PATH =
        TestResourceUtil.getResourcePath(JnrSnapshotSmokeTest.class, "/adaptive_metadata/delta");
    private static final String CHECKPOINT_ONLY_PATH =
        TestResourceUtil.getResourcePath(JnrSnapshotSmokeTest.class, "/extra-struct-stats");
    private static final String GEOSPATIAL_PROTOCOL =
        "{\"minReaderVersion\":3,\"minWriterVersion\":7,"
            + "\"readerFeatures\":[\"geospatial\"],\"writerFeatures\":[\"geospatial\"]}";

    @Test
    void concurrentMetricsBindSelectsOneSnapshotConsumer() throws Exception {
        AtomicInteger firstEventCount = new AtomicInteger();
        AtomicInteger secondEventCount = new AtomicInteger();
        AtomicReference<KernelMetricEvent.LogSegmentLoadSuccess> firstLogSegmentSuccess =
            new AtomicReference<>();
        AtomicReference<KernelMetricEvent.LogSegmentLoadSuccess> secondLogSegmentSuccess =
            new AtomicReference<>();
        Consumer<KernelMetricEvent> firstConsumer = event -> {
            firstEventCount.incrementAndGet();
            if (event instanceof KernelMetricEvent.LogSegmentLoadSuccess success) {
                firstLogSegmentSuccess.compareAndSet(null, success);
            }
        };
        Consumer<KernelMetricEvent> secondConsumer = event -> {
            secondEventCount.incrementAndGet();
            if (event instanceof KernelMetricEvent.LogSegmentLoadSuccess success) {
                secondLogSegmentSuccess.compareAndSet(null, success);
            }
        };
        CyclicBarrier startBarrier = new CyclicBarrier(2);
        ExecutorService executor = Executors.newFixedThreadPool(2);
        Throwable firstResult;
        Throwable secondResult;
        try {
            List<Future<Throwable>> results = executor.invokeAll(List.of(
                () -> bindAfterBarrier(startBarrier, firstConsumer),
                () -> bindAfterBarrier(startBarrier, secondConsumer)));
            firstResult = results.get(0).get();
            secondResult = results.get(1).get();
        } finally {
            executor.shutdownNow();
        }

        assertTrue(
            (firstResult == null) ^ (secondResult == null),
            "exactly one concurrent bind must succeed");
        Throwable failure = firstResult == null ? secondResult : firstResult;
        assertInstanceOf(IllegalStateException.class, failure);
        AtomicInteger winningEventCount =
            firstResult == null ? firstEventCount : secondEventCount;
        AtomicInteger losingEventCount =
            firstResult == null ? secondEventCount : firstEventCount;
        AtomicReference<KernelMetricEvent.LogSegmentLoadSuccess> winningLogSegmentSuccess =
            firstResult == null ? firstLogSegmentSuccess : secondLogSegmentSuccess;

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            assertEquals(1L, snapshot.getVersion());
        }
        assertTrue(
            winningEventCount.get() > 0, "snapshot loading must emit Kernel metric events");
        assertEquals(0, losingEventCount.get(), "the rejected consumer must receive no events");
        KernelMetricEvent.LogSegmentLoadSuccess event = winningLogSegmentSuccess.get();
        assertNotNull(event, "snapshot loading must emit a log-segment success event");
        assertEquals(KernelMetricEvent.TableType.PATH_BASED, event.tableType());
        assertEquals(KernelMetricEvent.LoadType.FULL, event.loadType());
        assertFalse(event.hasCrc(), "basic_append has no CRC");
        assertTrue(event.durationNs() >= 0, "duration must be a non-negative Rust u64");
        assertEquals(2, event.numCommitFiles(), "basic_append has two commit JSON files");
        assertEquals(0, event.numCheckpointFiles(), "basic_append has no checkpoint files");
        assertEquals(0, event.numCompactionFiles(), "basic_append has no compaction files");
    }

    private static Throwable bindAfterBarrier(
            CyclicBarrier startBarrier, Consumer<KernelMetricEvent> consumer) throws Exception {
        startBarrier.await();
        try {
            KernelMetrics.bind(consumer);
            return null;
        } catch (RuntimeException | Error error) {
            return error;
        }
    }

    @Test
    void loadSnapshot_returnsLatestVersion() {
        // basic_append fixture has _delta_log/00000000000000000000.json and ...001.json,
        // so the latest snapshot is at version 1.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            assertEquals(1L, snapshot.getVersion(),
                "basic_append has two commits, expected latest version 1");
        }
    }

    @Test
    void loadSnapshot_readsCrcFileSizeHistogram() {
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, CRC_FULL_PATH)) {
            assertEquals(10L, snapshot.getNumOfFilesOpt().orElseThrow());
            assertEquals(5259L, snapshot.getTableSizeBytesOpt().orElseThrow());

            FileSizeHistogram fileSizeHistogram = snapshot.getFileSizeHistogramOpt()
                .orElseThrow(() -> new AssertionError("crc_full must contain a histogram"));
            FileSizeHistogramResult histogram =
                fileSizeHistogram.captureFileSizeHistogramResult();
            assertEquals(95, histogram.getSortedBinBoundaries().length);
            assertArrayEquals(
                new long[] {0L, 8192L, 16384L},
                Arrays.copyOf(histogram.getSortedBinBoundaries(), 3));

            long[] expectedFileCounts = new long[95];
            expectedFileCounts[0] = 10L;
            assertArrayEquals(expectedFileCounts, histogram.getFileCounts());
            long[] expectedTotalBytes = new long[95];
            expectedTotalBytes[0] = 5259L;
            assertArrayEquals(expectedTotalBytes, histogram.getTotalBytes());

            assertEquals(fileSizeHistogram, snapshot.getFileSizeHistogramOpt().orElseThrow());
        }
    }

    @Test
    void loadSnapshot_withoutCrcHistogramReturnsEmpty() {
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            assertTrue(snapshot.getFileSizeHistogramOpt().isEmpty());
        }
    }

    @Test
    void loadSnapshot_pathRoundtrips() {
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            String path = snapshot.getPath();
            assertNotNull(path);
            assertTrue(path.contains("basic_append"),
                "expected snapshot path to contain 'basic_append', got: " + path);
        }
    }

    @Test
    void getLogPath_isTableRootPlusDeltaLog() {
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            // getPath() returns the kernel-resolved root, which carries a trailing
            // slash (Rust Url directory form). getLogPath() must join "_delta_log"
            // with exactly one separator -- never the "delta//_delta_log" a naive
            // concatenation would produce. Normalize the root's trailing slash, then
            // assert the single-slash join.
            String root = snapshot.getPath();
            String normalizedRoot =
                root.endsWith("/") ? root.substring(0, root.length() - 1) : root;
            assertEquals(normalizedRoot + "/_delta_log", snapshot.getLogPath());
        }
    }

    @Test
    void getMinReaderVersion_isOne() {
        // basic_append fixture ships at protocol minReader=1, minWriter=2 (the default
        // append-without-features tier).
        // The visit_protocol callback takes no struct-by-value params.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            assertEquals(1, snapshot.getMinReaderVersion());
            assertEquals(2, snapshot.getMinWriterVersion());
        }
    }

    @Test
    void getPartitionColumnNames_isEmpty() {
        // basic_append is unpartitioned; the kernel returns an empty iterator.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            List<String> cols = snapshot.getPartitionColumnNames();
            assertNotNull(cols);
            assertEquals(0, cols.size(),
                "basic_append is unpartitioned; expected 0 partition columns, got: " + cols);
        }
    }

    @Test
    void getReaderFeatures_isEmptyOnLegacyProtocol() {
        // basic_append uses legacy reader/writer versions (1/2) without the
        // feature-based protocol upgrade, so both feature sets are empty.
        // The visit_feature callback passes KernelStringSlice struct-by-value, flattened
        // to (Pointer, long) at the JNR boundary.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            Protocol protocol = snapshot.getProtocol();
            Set<String> readerFeatures = protocol.getReaderFeatures();
            Set<String> writerFeatures = protocol.getWriterFeatures();
            assertNotNull(readerFeatures);
            assertNotNull(writerFeatures);
            assertEquals(0, readerFeatures.size(),
                "basic_append protocol min reader = 1; expected no reader features, got: "
                    + readerFeatures);
            assertEquals(0, writerFeatures.size(),
                "basic_append protocol min writer = 2; expected no writer features, got: "
                    + writerFeatures);
        }
    }

    @Test
    void getTableProperties_returnsKernelMap() {
        // basic_append's metadata.configuration is empty (no table properties set).
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            Map<String, String> props = snapshot.getTableProperties();
            assertNotNull(props);
            assertEquals(0, props.size(),
                "basic_append has no metadata.configuration entries; got: " + props);
        }
    }

    @Test
    void getScanBuilder_buildsScan() {
        // ScanBuilder.build() consumes the kernel exclusive-builder handle and
        // produces a shared scan.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            ScanBuilder scanBuilder = snapshot.getScanBuilder();
            try (Scan scan = scanBuilder.build()) {
                assertNotNull(scan);
                String tableRoot = ((io.delta.kernel.nativeapi.Scan) scan).scanTableRoot();
                assertNotNull(tableRoot, "scan_table_root must round-trip via AllocateStringFn");
                assertTrue(tableRoot.contains("basic_append"),
                    "expected scan table root to mention basic_append, got: " + tableRoot);
            }
        }
    }

    @Test
    void getSchema_basicAppend() {
        // basic_append fixture has schema (id LONG, arr1 INT).
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            StructType schema = snapshot.getSchema();
            assertNotNull(schema);
            assertNotNull(schema.toJson(), "schema must be JSON-serializable");
            assertTrue(schema.length() >= 1,
                "basic_append schema has at least one field; got: " + schema.toJson());
        }
    }

    @Test
    void getSchema_preservesGeometryAndGeography(@TempDir Path tempDir) throws Exception {
        Path table = writeVersionZero(
            tempDir.resolve("geo-schema-table"),
            GEOSPATIAL_PROTOCOL,
            "{}",
            "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"geom\",\"type\":\"geometry(OGC:CRS84)\","
                + "\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"geog\",\"type\":\"geography(OGC:CRS84, spherical)\","
                + "\"nullable\":true,\"metadata\":{}}]}");

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(table.toString()).build();
             Snapshot snapshot = spi.loadSnapshot(engine, table.toString())) {
            StructType schema = snapshot.getSchema();

            GeometryType geometry =
                assertInstanceOf(GeometryType.class, schema.at(0).getDataType());
            assertEquals("OGC:CRS84", geometry.getCRS());
            GeographyType geography =
                assertInstanceOf(GeographyType.class, schema.at(1).getDataType());
            assertEquals("OGC:CRS84", geography.getCRS());
            assertEquals("spherical", geography.getAlgorithm());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"UnsupportedType", "time(6)"})
    void loadSnapshotReturnsArgumentErrorForUnsupportedSchema(
            String dataType, @TempDir Path tempDir) throws Exception {
        Path table = writeVersionZero(
            tempDir.resolve("unsupported-schema-table"),
            "{\"minReaderVersion\":1,\"minWriterVersion\":2}",
            "{}",
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"payload\",\"type\":\"" + dataType + "\","
                + "\"nullable\":true,\"metadata\":{}}]}");

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(table.toString()).build()) {
            IllegalArgumentException error = assertThrows(IllegalArgumentException.class, () -> {
                try (Snapshot ignored = spi.loadSnapshot(engine, table.toString())) {
                    // A successful load must close its snapshot before the assertion fails.
                }
            });
            assertEquals(IllegalArgumentException.class, error.getClass());
            assertEquals("Delta Kernel cannot represent the schema of the table at " + table,
                error.getMessage());
            DeltaException cause = assertInstanceOf(DeltaException.class, error.getCause());
            assertEquals("DELTA_PARSING_UNSUPPORTED_DATA_TYPE", cause.condition());
            assertEquals("KD009", cause.sqlState().orElseThrow());
            assertEquals(Map.of("dataType", dataType), cause.parameters());
            assertEquals("DataType " + dataType + " is not supported.", cause.getMessage());
        }
    }

    @Test
    void loadSnapshotReturnsInvalidTableForAdaptiveMetadataWithoutIdColumnMapping(
            @TempDir Path tempDir) throws Exception {
        String commitName = "00000000000000000000.json";
        String commit = Files.readString(
            Path.of(ADAPTIVE_METADATA_PATH, "_delta_log", commitName));
        String idMode = "\"delta.columnMapping.mode\":\"id\"";
        assertTrue(commit.contains(idMode), "fixture must enable id column mapping");
        Path table = tempDir.resolve("adaptive-metadata-name-mode");
        Path logDir = Files.createDirectories(table.resolve("_delta_log"));
        Files.writeString(logDir.resolve(commitName),
            commit.replace(idMode, "\"delta.columnMapping.mode\":\"name\""));

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(table.toString()).build()) {
            InvalidTableException error = assertThrows(InvalidTableException.class, () -> {
                try (Snapshot ignored = spi.loadSnapshot(engine, table.toString())) {
                    // A successful load must close its snapshot before the assertion fails.
                }
            });
            assertTrue(error.getMessage().contains(table.toString()), error.getMessage());
            DeltaException delta = assertInstanceOf(DeltaException.class, error.getCause());
            assertEquals(
                "DELTA_ADAPTIVE_METADATA_REQUIRES_COLUMN_MAPPING_ID_MODE", delta.condition());
            assertEquals(Optional.of("42000"), delta.sqlState());
            assertEquals(Map.of(
                    "feature", "adaptiveMetadata-preview",
                    "prop", "delta.columnMapping.mode",
                    "mode", "name"),
                delta.parameters());
        }
    }

    @Test
    void buildReturnsTableNotFoundWhenCheckpointReplayCommitIsMissing(@TempDir Path tempDir)
            throws Exception {
        // The table has only a version 0 checkpoint. The supplied tail names a published version 1
        // commit that is absent, so protocol/metadata replay over the checkpoint fails on it.
        Path table = tempDir.resolve("checkpoint-table");
        Path logDir = Files.createDirectories(table.resolve("_delta_log"));
        String checkpointName = "00000000000000000000.checkpoint.parquet";
        Files.copy(Path.of(CHECKPOINT_ONLY_PATH, "_delta_log", checkpointName),
            logDir.resolve(checkpointName), StandardCopyOption.REPLACE_EXISTING);
        Path missingCommit = logDir.resolve("00000000000000000001.json");
        ParsedLogData tail = ParsedLogData.forFileStatus(
            FileStatus.of(missingCommit.toUri().toString(), 100L, 0L));

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(table.toString()).build()) {
            try (Snapshot checkpointOnly = spi.loadSnapshot(engine, table.toString())) {
                assertEquals(0L, checkpointOnly.getVersion());
            }
            TableNotFoundException error = assertThrows(TableNotFoundException.class, () -> {
                try (Snapshot ignored = spi.builder(engine, table.toString())
                        .withLogData(List.of(tail))
                        .build()) {
                    // A successful load must close its snapshot before the assertion fails.
                }
            });
            assertEquals(table.toString(), error.getTablePath());
            // The table exists; TableNotFoundException keeps parity with the legacy FileNotFound
            // mapping.
            DeltaException delta = assertInstanceOf(DeltaException.class, error.getCause());
            assertEquals("DELTA_LOG_FILE_NOT_FOUND", delta.condition());
            assertEquals(Optional.of("42K03"), delta.sqlState());
            assertEquals(Map.of(
                    "version", "1",
                    "checkpointVersion", "0",
                    "logPath", logDir.toUri().toString()),
                delta.parameters());
        }
    }

    @Test
    void withReadSchema_pushesGeometryAndGeography(@TempDir Path tempDir) throws Exception {
        // Non-default CRS, algorithm, and geography nullability, plus field metadata, so a dropped,
        // defaulted, or misordered argument fails the comparison.
        Path table = writeVersionZero(
            tempDir.resolve("geo-read-schema-table"),
            GEOSPATIAL_PROTOCOL,
            "{}",
            "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"id\",\"type\":\"long\",\"nullable\":false,\"metadata\":{}},"
                + "{\"name\":\"geom\",\"type\":\"geometry(EPSG:4326)\","
                + "\"nullable\":true,\"metadata\":{\"comment\":\"location\"}},"
                + "{\"name\":\"geog\",\"type\":\"geography(EPSG:4326, vincenty)\","
                + "\"nullable\":false,\"metadata\":{\"comment\":\"area\"}}]}");

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(table.toString()).build();
             Snapshot snapshot = spi.loadSnapshot(engine, table.toString())) {
            StructType tableSchema = snapshot.getSchema();
            StructType geographyOnly = new StructType().add(tableSchema.get("geog"));
            for (StructType readSchema : List.of(tableSchema, geographyOnly)) {
                try (ScanBuilder scanBuilder = snapshot.getScanBuilder()) {
                    scanBuilder.withReadSchema(readSchema);
                    try (Scan scan = scanBuilder.build()) {
                        // The kernel returns the pushed schema as the scan's logical schema.
                        io.delta.kernel.nativeapi.Scan nativeScan =
                            assertInstanceOf(io.delta.kernel.nativeapi.Scan.class, scan);
                        assertEquals(readSchema, nativeScan.getLogicalSchema());
                    }
                }
            }
        }
    }

    @ParameterizedTest(name = "{1}")
    @MethodSource("invalidCrsReadSchemas")
    void withReadSchema_surfacesKernelGeoValidationError(
            StructType readSchema, String expectedOp, @TempDir Path tempDir) throws Exception {
        Path table = writeVersionZero(
            tempDir.resolve("geo-invalid-crs-table"),
            GEOSPATIAL_PROTOCOL,
            "{}",
            "{\"type\":\"struct\",\"fields\":["
                + "{\"name\":\"geom\",\"type\":\"geometry(OGC:CRS84)\","
                + "\"nullable\":true,\"metadata\":{}},"
                + "{\"name\":\"geog\",\"type\":\"geography(OGC:CRS84, spherical)\","
                + "\"nullable\":true,\"metadata\":{}}]}");

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(table.toString()).build();
             Snapshot snapshot = spi.loadSnapshot(engine, table.toString());
             ScanBuilder scanBuilder = snapshot.getScanBuilder()) {
            KernelException error =
                assertThrows(KernelException.class, () -> scanBuilder.withReadSchema(readSchema));
            RustKernelException cause =
                assertInstanceOf(RustKernelException.class, error.getCause());
            assertEquals(expectedOp, cause.op());
            assertEquals("InvalidGeoParamsError", JnrErrors.etypeName(cause.etype()));
        }
    }

    // The Java geo types only require a non-empty CRS; the kernel also requires AUTHORITY:CODE.
    private static Stream<Arguments> invalidCrsReadSchemas() {
        return Stream.of(
            Arguments.of(
                new StructType().add("geom", GeometryType.ofCRS("4326"), true),
                "visit_field_geometry"),
            Arguments.of(
                new StructType().add("geog", GeographyType.ofCRS("4326"), true),
                "visit_field_geography"));
    }

    @Test
    void getMetadata_composesDropinObject() {
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            Metadata md = snapshot.getMetadata();
            assertNotNull(md);
            assertNotNull(md.getId());
            assertEquals(36, md.getId().length(), "metadata id should be a UUID");
            assertNotNull(md.getSchema());
            assertTrue(md.getSchema().length() >= 1);
            assertNotNull(md.getPartitionColumns());
            assertTrue(md.getFormat().getOptions().isEmpty());
        }
    }

    @Test
    void getMetadata_exposesFormatOptions(@TempDir Path tempDir) throws Exception {
        writeVersionZero(
            tempDir,
            "{\"minReaderVersion\":1,\"minWriterVersion\":2}",
            "{\"compression\":\"zstd\",\"custom.option\":\"arbitrary value\"}",
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}");

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(tempDir.toString()).build();
             Snapshot snapshot = spi.loadSnapshot(engine, tempDir.toString())) {
            assertEquals(
                Map.of(
                    "compression", "zstd",
                    "custom.option", "arbitrary value"),
                snapshot.getMetadata().getFormat().getOptions());
        }
    }

    @Test
    void getProtocol_composesDropinObject() {
        // Composition: JnrSnapshot builds dropin Protocol from kernel primitives.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            Protocol p = snapshot.getProtocol();
            assertNotNull(p);
            assertEquals(1, p.getMinReaderVersion());
            assertEquals(2, p.getMinWriterVersion());
        }
    }

    @ParameterizedTest
    @MethodSource("protocolFeatureOrders")
    void getProtocol_preservesFeatureIterationOrder(
            List<String> readers, List<String> writers, @TempDir Path tempDir) throws Exception {
        String protocolJson = new ObjectMapper().writeValueAsString(Map.of(
            "minReaderVersion", 3,
            "minWriterVersion", 7,
            "readerFeatures", readers,
            "writerFeatures", writers));
        writeVersionZero(
            tempDir,
            protocolJson,
            "{}",
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}");

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new JnrDefaultEngineSpi().builder(tempDir.toString()).build();
             Snapshot snapshot = spi.loadSnapshot(engine, tempDir.toString())) {
            Protocol protocol = snapshot.getProtocol();
            assertIterableEquals(readers, protocol.getReaderFeatures());
            assertIterableEquals(writers, protocol.getWriterFeatures());
        }
    }

    @Test
    void getScanState_composesRow() throws java.io.IOException {
        // Composition: JnrScan.getScanState calls kerneljvm.ScanStateRow.of
        // with metadata/protocol/schemas from kernel primitives. Validates the
        // entire kernel-driven snapshot+scan pipeline produces a non-null Row.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new io.delta.kernel.internal.ffi.jnr.JnrDefaultEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH);
             Scan scan = snapshot.getScanBuilder().build()) {
            Row state = scan.getScanState(engine);
            assertNotNull(state, "getScanState must return a non-null Row");
            assertNotNull(state.getSchema(), "ScanStateRow must have a schema");
        }
    }

    @Test
    void getScanFiles_iteratesBasicAppend() throws java.io.IOException {
        // basic_append has data files; scan_metadata_iter_init + scan_metadata_next_arrow
        // through Arrow C Data Interface should yield at least one batch.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = new io.delta.kernel.internal.ffi.jnr.JnrDefaultEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH);
             Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
            int batchCount = 0;
            int rowCount = 0;
            while (iter.hasNext()) {
                FilteredColumnarBatch batch = iter.next();
                batchCount++;
                rowCount += batch.getData().getSize();
            }
            assertTrue(batchCount >= 1,
                "basic_append must produce at least one scan file batch; got " + batchCount);
            assertTrue(rowCount >= 1,
                "basic_append must list at least one data file; got " + rowCount + " rows");
        }
    }

    @Test
    void scanIteratorRemainsUsableAfterSourceScanCloses() throws java.io.IOException {
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            Scan scan = snapshot.getScanBuilder().build();
            CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine);
            scan.close();
            try (iter) {
                assertTrue(iter.hasNext(),
                    "the native iterator and its allocator must outlive the source scan");
            }
        }
    }

    @Test
    void getMetadataId_isUuid() {
        // basic_append's metadata id is a stable Delta-generated UUID.
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = spi.loadSnapshot(engine, BASIC_APPEND_PATH)) {
            String id = snapshot.getMetadataId();
            assertNotNull(id, "metadata id must not be null");
            assertEquals(36, id.length(),
                "Delta metadata id is a UUID (36 chars including dashes), got: " + id);
            // Loose UUID shape check (8-4-4-4-12 hex with dashes at positions 8,13,18,23).
            assertEquals('-', id.charAt(8), "uuid dash at 8");
            assertEquals('-', id.charAt(13), "uuid dash at 13");
            assertEquals('-', id.charAt(18), "uuid dash at 18");
            assertEquals('-', id.charAt(23), "uuid dash at 23");
        }
    }

    /**
     * Construct a JNR-backed engine bound to the test fixture path. Callers
     * must {@link Engine#close} the returned engine (typically via
     * try-with-resources after the snapshot) to release the kernel handle.
     */
    private static Engine newJnrEngine() {
        return new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
    }

    private static Stream<Arguments> protocolFeatureOrders() {
        return Stream.of(
            Arguments.of(
                List.of("deletionVectors", "timestampNtz"),
                List.of("appendOnly", "invariants", "deletionVectors", "timestampNtz")),
            Arguments.of(
                List.of("timestampNtz", "deletionVectors"),
                List.of("timestampNtz", "deletionVectors", "invariants", "appendOnly")));
    }

    private static String quoteJson(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }

    /**
     * Writes a one-commit table at {@code table}. {@code protocol} and {@code formatOptions} are
     * JSON objects.
     */
    private static Path writeVersionZero(
            Path table, String protocol, String formatOptions, String schemaString)
            throws IOException {
        Path logDir = Files.createDirectories(table.resolve("_delta_log"));
        String commit =
            "{\"protocol\":" + protocol + "}\n"
                + "{\"metaData\":{\"id\":\"00000000-0000-0000-0000-000000000001\","
                + "\"format\":{\"provider\":\"parquet\",\"options\":" + formatOptions + "},"
                + "\"schemaString\":" + quoteJson(schemaString) + ","
                + "\"partitionColumns\":[],\"configuration\":{},\"createdTime\":0}}\n";
        Files.writeString(logDir.resolve("00000000000000000000.json"), commit);
        return table;
    }
}
