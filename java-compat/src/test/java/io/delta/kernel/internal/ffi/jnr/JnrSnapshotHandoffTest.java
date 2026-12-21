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

import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.data.ScanStateRow;
import io.delta.kernel.internal.Snapshots;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.types.StructType;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.function.Consumer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import io.delta.kernel.nativeapi.PartitionValuesOptions;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.unified_kernel.StatsOptions;
import io.delta.kernel.util.SnapshotTestUtils;
import io.delta.kernel.nativeapi.plans.PlanBasedEngine;
import io.delta.kernel.nativeapi.plans.PlanExecutor;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
class JnrSnapshotHandoffTest {
    private static final String TABLE =
        TestResourceUtil.getResourcePath(JnrSnapshotHandoffTest.class, "/basic_partitioned/delta");

    @Test
    void externalizedSnapshotCanBuildTransactionWithDifferentEngineAfterLoadingEngineCloses() {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             JnrDefaultEngine execution = new JnrDefaultEngine();
             JnrSnapshot snapshot = JnrSnapshot.create(loading, TABLE)) {
            assertTrue(snapshot.externalize());
            var hint = snapshot.toSnapshotHint(loading).toKernel();
            loading.close();
            try (var builder = snapshot.newUpdateTransactionBuilder(
                    execution, "test", io.delta.kernel.Operation.WRITE, true)) {
                try (var transaction = builder.build()) {
                    assertNotNull(transaction);
                }
            }
            SnapshotTestUtils.assertHintFieldsEqual(
                hint, snapshot.toSnapshotHint(execution).toKernel());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void internalizeCallbackProtectsCompatibilityWrapper(boolean wrap) {
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, TABLE)) {
            Snapshot snapshot = wrap ? Snapshots.wrap(source) : source;
            StructType schema = snapshot.getSchema();
            assertTrue(snapshot.externalize());
            try (var builder = snapshot.internalize(resident -> {
                assertSame(snapshot, resident);
                assertFalse(CompletableFuture.supplyAsync(resident::externalize)
                    .orTimeout(5, TimeUnit.SECONDS).join());
                assertFalse(resident.externalize());
                return resident.getScanBuilder();
            })) {
                // The builder retains its own native Snapshot after the callback.
                assertTrue(snapshot.externalize());
                try (var scan = builder.build()) {
                    assertEquals(schema, ScanStateRow.getLogicalSchema(scan.getScanState(engine)));
                }
            }
            assertTrue(snapshot.externalize());
            var failure = new IllegalArgumentException("operation failed");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> snapshot.internalize(resident -> { throw failure; })));
            assertEquals(schema, snapshot.getSchema());
            assertTrue(CompletableFuture.supplyAsync(snapshot::externalize)
                .orTimeout(5, TimeUnit.SECONDS).join());
            assertThrows(NullPointerException.class, () -> snapshot.internalize(null));
            var hint = snapshot.toSnapshotHint(engine).toKernel();
            try (var builder = snapshot.getScanBuilder()) {
                assertNotNull(builder);
                SnapshotTestUtils.assertHintFieldsEqual(
                    hint, snapshot.toSnapshotHint(engine).toKernel());
            }
        }
    }

    @ParameterizedTest
    @MethodSource("statsOptions")
    void externalizedSnapshotPreservesOptionsAndCanPlanRepeatedly(StatsOptions stats) {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            StructType schema = source.getSchema();
            StructType projection = new StructType().add(schema.at(1));
            String metadata = source.getMetadata().getSchemaString();
            long version = source.getVersion();
            Consumer<ScanBuilder> options = builder -> builder
                .withReadSchema(projection)
                .withFilter(new Predicate("=", new Column("letter"), Literal.ofString("a")))
                .withStats(stats)
                .withPartitionValues(PartitionValuesOptions.WITH_STRUCT);
            ScanExpectation expected = inspectScan(source, planning, options);
            assertEquals(Optional.empty(), expected.remainingFilter());
            source.externalize();
            source.externalize();
            assertFalse(source.isClosed());
            assertEquals(version, source.getVersion());
            source.internalize();
            assertEquals(schema, source.getSchema());
            assertEquals(metadata, source.getMetadata().getSchemaString());
            try (Scan scan = openScan(source, options)) {
                for (int i = 0; i < 3; i++) {
                    assertEquals(expected.plan(), scan.getScanPlan(planning));
                }
                assertEquals(projection, scan.getLogicalSchema());
                assertScanStateEquals(expected.state(), scan.getScanState(planning));
                assertEquals(expected.remainingFilter(), scan.getRemainingFilter());
            }
        }
    }

    private static List<StatsOptions> statsOptions() {
        List<List<String>> columns = List.of(List.of("number"));
        return List.of(StatsOptions.jsonOnly(), StatsOptions.allStruct(), StatsOptions.all(),
            StatsOptions.none(), StatsOptions.structColumns(columns),
            StatsOptions.allStructWithExtraIndexed(columns));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void externalizedSnapshotPreservesDataPredicates(boolean includePartitionPredicate) {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            StructType projection = new StructType().add(source.getSchema().at(1));
            Predicate data = new Predicate(">", new Column("number"), Literal.ofLong(1));
            Predicate filter = includePartitionPredicate
                ? new Predicate("AND", data,
                    new Predicate("=", new Column("letter"), Literal.ofString("a")))
                : data;
            Consumer<ScanBuilder> options = builder ->
                builder.withReadSchema(projection).withFilter(filter);
            ScanExpectation expected = inspectScan(source, planning, options);
            assertEquals(Optional.of(data), expected.remainingFilter());
            source.externalize();
            source.internalize();
            try (Scan scan = openScan(source, options)) {
                assertEquals(expected.plan(), scan.getScanPlan(planning));
                assertScanStateEquals(expected.state(), scan.getScanState(planning));
                assertEquals(Optional.of(data), scan.getRemainingFilter());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void externalizedSnapshotPreservesStaticPredicates(boolean scanAll) {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            Predicate predicate =
                new Predicate(scanAll ? "ALWAYS_TRUE" : "ALWAYS_FALSE", List.of());
            Consumer<ScanBuilder> options = builder -> builder.withFilter(predicate);
            Optional<Plan> expected = plan(source, planning, options);
            assertEquals(scanAll, expected.isPresent());
            source.externalize();
            source.internalize();
            try (Scan scan = openScan(source, options)) {
                assertEquals(expected, scan.getScanPlan(planning));
                assertEquals(expected, scan.getScanPlan(planning));
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void scanAndSnapshotHaveIndependentLifetimes(boolean closeSnapshotFirst) {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            source.externalize();
            source.internalize();
            StructType schema = source.getSchema();
            try (Scan scan = openScan(source, builder -> {})) {
                Plan expected = scan.getScanPlan(planning).orElseThrow();
                if (closeSnapshotFirst) {
                    source.close();
                    assertEquals(expected, scan.getScanPlan(planning).orElseThrow());
                    scan.getScanState(planning);
                    assertThrows(IllegalStateException.class, source::getScanBuilder);
                } else {
                    scan.close();
                    assertEquals(schema, source.getSchema());
                    try (Scan next = openScan(source, builder -> {})) {
                        assertEquals(expected, next.getScanPlan(planning).orElseThrow());
                    }
                }
                scan.close();
                scan.close();
                assertThrows(IllegalStateException.class, () -> scan.getScanPlan(planning));
            }
        }
    }

    @Test
    void failedConfigurationLeavesSnapshotUsable() {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            source.externalize();
            source.internalize();
            RuntimeException failure = new IllegalArgumentException("invalid scan options");
            assertSame(failure, assertThrows(IllegalArgumentException.class,
                () -> openScan(source, builder -> { throw failure; })));
            try (Scan scan = openScan(source, builder -> {})) {
                assertTrue(scan.getScanPlan(planning).isPresent());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void builderOutlivesSnapshot(boolean externalizeFirst) {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            if (externalizeFirst) {
                source.externalize();
                source.internalize();
            }
            try (Scan scan = openScan(source, builder -> {
                assertTrue(source.externalize());
                source.close();
            })) {
                assertTrue(scan.getScanPlan(planning).isPresent());
                scan.getScanState(planning);
                scan.getRemainingFilter();
            }
        }
    }

    @Test
    void closingOneScanDoesNotCloseAnother() {
        try (JnrDefaultEngine loading = new JnrDefaultEngine();
             Engine planning = planningEngine();
             JnrSnapshot source = JnrSnapshot.create(loading, TABLE)) {
            source.externalize();
            source.internalize();
            try (Scan first = openScan(source, builder -> {});
                 Scan second = openScan(source, builder -> {})) {
                Plan expected = first.getScanPlan(planning).orElseThrow();
                first.close();
                assertEquals(expected, second.getScanPlan(planning).orElseThrow());
            }
        }
    }

    @ParameterizedTest
    @CsvSource({"basic_partitioned/delta", "crc_full/delta"})
    void nonPlanningOperationsPreserveExternalizedState(String resource) {
        String path = TestResourceUtil.getResourcePath(getClass(), "/" + resource);
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, path)) {
            long timestamp = source.getTimestamp(engine);
            var transactions = source.getLatestTransactionVersion(engine, "spark-app-1");
            var domain = source.getDomainMetadata("myApp.metadata");
            var domains = source.getActiveDomainMetadataMap();
            if (resource.equals("crc_full/delta")) {
                assertEquals(Optional.of(42L), transactions);
                assertTrue(domains.containsKey("myApp.metadata"));
            }
            var rowTracking = source.getRowTrackingHighWaterMark(engine);
            var numFiles = source.getNumOfFilesOpt();
            var tableSize = source.getTableSizeBytesOpt();
            var histogram = source.getFileSizeHistogramOpt();
            SnapshotHint hint = source.toSnapshotHint(engine);
            source.externalize();
            var retained = source.toSnapshotHint(engine).toKernel();
            assertEquals(timestamp, source.getTimestamp(engine));
            assertEquals(transactions, source.getLatestTransactionVersion(engine, "spark-app-1"));
            assertEquals(domain, source.getDomainMetadata("myApp.metadata"));
            assertEquals(domains, source.getActiveDomainMetadataMap());
            assertEquals(rowTracking, source.getRowTrackingHighWaterMark(engine));
            assertEquals(numFiles, source.getNumOfFilesOpt());
            assertEquals(tableSize, source.getTableSizeBytesOpt());
            assertEquals(histogram, source.getFileSizeHistogramOpt());
            assertEquals(hint.getPublicationWatermark(),
                source.toSnapshotHint(engine).getPublicationWatermark());
            SnapshotTestUtils.assertHintFieldsEqual(
                retained, source.toSnapshotHint(engine).toKernel());
            assertSame(source, source.publish(engine));
            try (SnapshotBuilder builder = JnrSnapshotBuilder.createFrom(engine, source)) {
                source.close();
                try (Snapshot next = builder.build()) {
                    assertEquals(hint.getVersion(), next.getVersion());
                    assertEquals(hint.getMetadata().getSchema(), next.getSchema());
                }
            }
        } catch (io.delta.kernel.commit.PublishFailedException failure) {
            throw new AssertionError(failure);
        }
    }

    @Test
    void publicSnapshotWrapperExternalizesWithoutClosing() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             Snapshot source = TableManager.loadSnapshot(engine, TABLE)) {
            StructType schema = source.getSchema();
            source.externalize();
            var retained = source.toSnapshotHint(engine).toKernel();
            assertEquals(schema, source.getSchema());
            SnapshotTestUtils.assertHintFieldsEqual(
                retained, source.toSnapshotHint(engine).toKernel());
            try (io.delta.kernel.ScanBuilder builder = source.getScanBuilder();
                 io.delta.kernel.Scan scan = builder.build()) {
                assertEquals(schema, ScanStateRow.getLogicalSchema(scan.getScanState(engine)));
            }
            source.close();
            assertThrows(IllegalStateException.class, source::externalize);
            assertThrows(IllegalStateException.class, source::getSchema);
        }
    }

    @Test
    void failedExportLeavesNativeSnapshotOpen() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, TABLE)) {
            long version = source.getVersion();
            engine.close();
            assertThrows(IllegalStateException.class, source::externalize);
            source.internalize();
            assertFalse(source.isClosed());
            assertEquals(version, source.getVersion());
        }
    }

    @Test
    void hintBackedAccessorsDoNotRequireAnOpenEngineAfterExternalization() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, TABLE)) {
            SnapshotHint hint = source.toSnapshotHint(engine);
            var schema = source.getSchema();
            var timestamp = source.getTimestamp(engine);
            source.externalize();
            engine.close();
            assertThrows(IllegalStateException.class, source::internalize);
            assertFalse(source.isClosed());
            assertEquals(hint.getVersion(), source.getVersion());
            assertEquals(schema, source.getSchema());
            assertEquals(hint.getMetadata(), source.getMetadata());
            assertEquals(hint.getProtocol(), source.getProtocol());
            assertEquals(hint.getMetadata().getConfiguration(), source.getTableProperties());
            assertEquals(VectorUtils.toJavaList(hint.getMetadata().getPartitionColumns()),
                source.getPartitionColumnNames());
            assertEquals(hint.getMetadata().getId(), source.getMetadataId());
            assertEquals(hint.getVersion(), source.toSnapshotHint(engine).getVersion());
            assertEquals(timestamp, source.getTimestamp(engine));
            source.externalize();
            assertEquals(hint.getVersion(), source.getVersion());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void convertedAccessorValuesRemainStable(boolean externalize) {
        String path = TestResourceUtil.getResourcePath(getClass(), "/crc_full/delta");
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, path)) {
            var properties = source.getTableProperties();
            var domains = source.getActiveDomainMetadataMap();
            var histogram = source.getFileSizeHistogramOpt().orElseThrow();
            if (externalize) {
                source.externalize();
                assertEquals(properties, source.getTableProperties());
                source.internalize();
            }
            assertEquals(properties, source.getTableProperties());
            assertEquals(domains, source.getActiveDomainMetadataMap());
            assertNotSame(domains, source.getActiveDomainMetadataMap());
            var secondHistogram = source.getFileSizeHistogramOpt().orElseThrow();
            assertEquals(histogram.captureFileSizeHistogramResult(),
                secondHistogram.captureFileSizeHistogramResult());
            assertThrows(UnsupportedOperationException.class,
                () -> source.getActiveDomainMetadataMap().clear());
            source.close();
            assertThrows(IllegalStateException.class, source::getTableProperties);
            assertThrows(IllegalStateException.class, source::getActiveDomainMetadataMap);
            assertThrows(IllegalStateException.class, source::getClusteringColumnInfos);
            assertThrows(IllegalStateException.class, source::getFileSizeHistogramOpt);
        }
    }

    @ParameterizedTest
    @CsvSource({"basic_clustered/delta", "basic_clustered_column_mapping/delta"})
    void clusteringAccessorsConvertValuesWithoutRetainingThem(String resource) {
        String path = TestResourceUtil.getResourcePath(getClass(), "/" + resource);
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, path)) {
            var expected = source.getClusteringColumnInfos().orElseThrow();
            assertFalse(expected.isEmpty());
            assertEquals(expected, source.getClusteringColumnInfos().orElseThrow());
            assertNotSame(expected, source.getClusteringColumnInfos().orElseThrow());
            source.externalize();
            var retained = source.toSnapshotHint(engine).toKernel();
            assertEquals(expected, source.getClusteringColumnInfos().orElseThrow());
            SnapshotTestUtils.assertHintFieldsEqual(
                retained, source.toSnapshotHint(engine).toKernel());
            source.close();
            assertThrows(IllegalStateException.class, source::getClusteringColumnInfos);
        }
    }

    @Test
    void externalizedCrcHistogramRemainsAvailableAfterEngineCloses() {
        String path = TestResourceUtil.getResourcePath(getClass(), "/crc_full/delta");
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, path)) {
            source.externalize();
            engine.close();
            var histogram = source.getFileSizeHistogramOpt().orElseThrow()
                .captureFileSizeHistogramResult();
            assertEquals(10L, histogram.getFileCounts()[0]);
            assertEquals(5259L, histogram.getTotalBytes()[0]);
        }
    }

    @Test
    void failedNativeAccessorPreservesSnapshotAndError() {
        try (JnrDefaultEngine engine = new JnrDefaultEngine();
             JnrSnapshot source = JnrSnapshot.create(engine, TABLE)) {
            // Internal domains are rejected by the ordinary by-name accessor.
            KernelException expected = assertThrows(KernelException.class,
                () -> source.getDomainMetadata("delta.rowTracking"));
            long timestamp = source.getTimestamp(engine);
            source.externalize();
            source.internalize();
            KernelException actual = assertThrows(KernelException.class,
                () -> source.getDomainMetadata("delta.rowTracking"));
            assertEquals(expected.getClass(), actual.getClass());
            assertEquals(expected.getMessage(), actual.getMessage());
            assertFalse(source.isClosed());
            assertEquals(timestamp, source.getTimestamp(engine));
        }
    }

    private static Scan openScan(Snapshot snapshot, Consumer<ScanBuilder> configure) {
        try (ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder()) {
            configure.accept(builder);
            return builder.build();
        }
    }

    private static Engine planningEngine() {
        return PlanBasedEngine.createReadOnly(new PlanExecutor() {});
    }

    private static Optional<Plan> plan(
            JnrSnapshot snapshot, Engine engine, Consumer<ScanBuilder> configure) {
        return inspectScan(snapshot, engine, configure).plan();
    }

    private static ScanExpectation inspectScan(
            JnrSnapshot snapshot, Engine engine, Consumer<ScanBuilder> configure) {
        try (ScanBuilder builder = (ScanBuilder) snapshot.getScanBuilder()) {
            configure.accept(builder);
            try (Scan scan = builder.build()) {
                return new ScanExpectation(
                    scan.getScanPlan(engine), scan.getScanState(engine), scan.getRemainingFilter());
            }
        }
    }

    private record ScanExpectation(
        Optional<Plan> plan, Row state, Optional<Predicate> remainingFilter) {}

    private static void assertScanStateEquals(Row expected, Row actual) {
        assertEquals(expected.getSchema(), actual.getSchema());
        assertEquals(
            ScanStateRow.getLogicalSchema(expected), ScanStateRow.getLogicalSchema(actual));
        assertEquals(ScanStateRow.getPhysicalDataReadSchema(expected),
            ScanStateRow.getPhysicalDataReadSchema(actual));
        assertEquals(ScanStateRow.getPartitionColumns(expected),
            ScanStateRow.getPartitionColumns(actual));
        assertEquals(
            ScanStateRow.getConfiguration(expected), ScanStateRow.getConfiguration(actual));
        assertEquals(ScanStateRow.getTableRoot(expected), ScanStateRow.getTableRoot(actual));
        for (String field : List.of("minReaderVersion", "minWriterVersion")) {
            assertEquals(
                expected.getInt(expected.getSchema().indexOf(field)),
                actual.getInt(actual.getSchema().indexOf(field)));
        }
    }
}
