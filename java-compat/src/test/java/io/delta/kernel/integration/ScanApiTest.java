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

package io.delta.kernel.integration;

import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.And;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Comparator;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Engine-agnostic Scan API tests. Exercises the public dropin API (no-arg
 * {@link Snapshot#getScanBuilder()}, {@link Scan#scanTableRoot},
 * {@link Scan#getRemainingFilter}); the same coverage runs under both the
 * JVM and JNR backends.
 */
@BackendParameterized
class ScanApiTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(ScanApiTest.class, "/basic_append/delta");

    private static final String BASIC_PARTITIONED_PATH =
        TestResourceUtil.getResourcePath(ScanApiTest.class, "/basic_partitioned/delta");

    private static Engine makeEngine() {
        return DefaultEngine.create(BASIC_APPEND_PATH);
    }

    private static Engine makePartitionedEngine() {
        return DefaultEngine.create(BASIC_PARTITIONED_PATH);
    }

    private static Snapshot makeSnapshot(Engine engine) {
        return TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
    }

    private static Scan makeScan(Engine engine) {
        return makeSnapshot(engine).getScanBuilder().build();
    }

    @Test
    void testScanCreation() {
        Engine engine = makeEngine();
        // Let the snapshot go out of scope to verify scan lifecycle is independent of snapshot.
        Scan scan = makeSnapshot(engine).getScanBuilder().build();
        assertNotNull(scan);
        // Scan must remain usable after the snapshot reference is gone.
        // (scanTableRoot is exposed on the dropin Scan via getScanState; instead call something
        //  cheap that confirms the handle is still live.)
        assertNotNull(scan.getScanState(engine));
    }

    @Test
    void testMultipleScansFromSameSnapshot() {
        Engine engine = makeEngine();
        Snapshot snapshot = makeSnapshot(engine);

        Scan longLivedScan = snapshot.getScanBuilder().build();
        for (int i = 0; i < 10; i++) {
            Scan tempScan = snapshot.getScanBuilder().build();
            assertNotNull(tempScan);
            assertNotNull(tempScan.getScanState(engine));
        }
        assertNotNull(longLivedScan.getScanState(engine));
    }

    // === getRemainingFilter (residual split, shared across backends) ===========
    //
    // The split runs Java-side in ScanImpl.getRemainingFilter via
    // io.delta.kernel.internal.util.PartitionUtils.splitDataPredicate. Every
    // backend shares the impl: the wrapper Predicate is captured at withFilter
    // time by ScanBuilderImpl and threaded into ScanImpl.
    // Whether a backend pushes the predicate into the kernel for file-level
    // pruning is independent -- the residual returned to callers is identical.

    private static Scan makeScanWithFilter(Predicate filter) {
        Engine engine = makePartitionedEngine();
        Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_PARTITIONED_PATH);
        return snapshot.getScanBuilder().withFilter(filter).build();
    }

    @Test
    void testGetRemainingFilterNoPushdown() {
        Engine engine = makePartitionedEngine();
        Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_PARTITIONED_PATH);
        Scan scan = snapshot.getScanBuilder().build();
        assertEquals(Optional.empty(), scan.getRemainingFilter());
    }

    @Test
    void testGetRemainingFilterPartitionOnlyPredicate() {
        // letter = 'a' is a partition predicate; the partition-only conjuncts
        // drop out of the residual.
        Predicate partitionOnly = new Predicate("=",
            new Column("letter"), Literal.ofString("a"));
        Optional<Predicate> remaining = makeScanWithFilter(partitionOnly).getRemainingFilter();
        assertEquals(Optional.empty(), remaining,
            "Partition-only predicate should produce no remaining filter");
    }

    @Test
    void testGetRemainingFilterDataColumnOnly() {
        Predicate dataOnly = new Predicate(">", new Column("number"), Literal.ofLong(5L));
        Optional<Predicate> remaining = makeScanWithFilter(dataOnly).getRemainingFilter();
        assertTrue(remaining.isPresent(), "Data-only predicate must produce a remaining filter");
        assertEquals(">", remaining.get().getName());
    }

    @Test
    void testGetRemainingFilterMixedPredicate() {
        Predicate partitionPart = new Predicate("=",
            new Column("letter"), Literal.ofString("a"));
        Predicate dataPart = new Predicate(">", new Column("number"), Literal.ofLong(5L));
        Predicate mixed = new And(partitionPart, dataPart);
        Optional<Predicate> remaining = makeScanWithFilter(mixed).getRemainingFilter();
        assertTrue(remaining.isPresent(), "Mixed predicate must produce a remaining filter");
        assertEquals(">", remaining.get().getName(),
            "Remaining filter should be only the data-column portion");
    }

    // JNR-only: the JVM backend hands the predicate to the shaded kernel delegate and does not
    // route it through KernelExpressionVisitor, so it does not reject an unknown operator here.
    // The NULL-error-body path being regression-tested is specific to the JNR FFI push.
    @JnrOnly
    @Test
    void testWithFilterUnsupportedPredicateSurfacesVisitorException() {
        // An operator the default KernelExpressionVisitor has no handler for is rejected during
        // the push, and the JNR kernel returns ERR with a NULL body. The rejection surfaces as
        // the visitor's UnsupportedOperationException; a regression here re-reads the empty body
        // and throws NullPointerException instead.
        Predicate unsupported = new Predicate("UNSUPPORTED_OP",
            new Column("number"), Literal.ofLong(5L));
        Engine engine = makePartitionedEngine();
        Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_PARTITIONED_PATH);
        RuntimeException ex = assertThrows(RuntimeException.class,
            () -> snapshot.getScanBuilder().withFilter(unsupported).build());
        assertTrue(hasCause(ex, UnsupportedOperationException.class),
            "withFilter of an unsupported predicate must surface an "
                + "UnsupportedOperationException, got: " + ex);
    }

    private static boolean hasCause(Throwable t, Class<? extends Throwable> type) {
        for (Throwable cur = t; cur != null; cur = cur.getCause()) {
            if (type.isInstance(cur)) {
                return true;
            }
        }
        return false;
    }

    // === getScanFiles (shared batch scan-files API) ============================

    @Test
    void testGetScanFilesBasicAppendRows() throws Exception {
        List<ScanFileInfo> rows = collectScanFiles(BASIC_APPEND_PATH, null);
        rows.sort(Comparator.comparing(ScanFileInfo::path));

        assertEquals(2, rows.size(), "basic_append should expose two live add rows");
        assertEquals(
            "part-00000-a9daef62-5a40-43c5-ac63-3ad4a7d749ae-c000.snappy.parquet",
            rows.get(0).path());
        assertEquals(984L, rows.get(0).size());
        assertEquals(
            "part-00000-c9f44819-b06d-45dd-b33d-ae9aa1b96909-c000.snappy.parquet",
            rows.get(1).path());
        assertEquals(996L, rows.get(1).size());

        for (ScanFileInfo row : rows) {
            assertTrue(row.partitionValues().isEmpty(),
                "basic_append is unpartitioned; got " + row.partitionValues());
            assertFalse(row.hasDeletionVector(),
                "basic_append should not attach deletion vectors to add rows");
            assertTrue(row.tableRoot().contains("basic_append"),
                "tableRoot should identify the table path, got: " + row.tableRoot());
        }
    }

    @Test
    void testGetScanFilesPartitionValues() throws Exception {
        List<ScanFileInfo> rows = collectScanFiles(BASIC_PARTITIONED_PATH, null);
        Map<String, Integer> countsByLetter = new HashMap<>();

        for (ScanFileInfo row : rows) {
            assertEquals(1, row.partitionValues().size(),
                "partitioned fixture should expose exactly one partition value");
            String letter = row.partitionValues().get("letter");
            assertNotNull(letter, "partition value 'letter' should be present");
            countsByLetter.merge(letter, 1, Integer::sum);
        }

        assertEquals(6, rows.size(), "basic_partitioned should expose six live add rows");
        // The fixture intentionally skips letter=d to keep partition cardinalities uneven.
        assertEquals(Map.of("a", 2, "b", 1, "c", 1, "e", 1, "f", 1), countsByLetter);
    }

    static Stream<Arguments> partitionPredicates() {
        Column letter = new Column("letter");
        Predicate eqA = new Predicate("=", letter, Literal.ofString("a"));
        Predicate eqB = new Predicate("=", letter, Literal.ofString("b"));
        Predicate gtA = new Predicate(">", letter, Literal.ofString("a"));
        Predicate ltC = new Predicate("<", letter, Literal.ofString("c"));
        return Stream.of(
            Arguments.of("letter = a", eqA, List.of("letter=a"), 2),
            Arguments.of("letter <= b",
                new Predicate("<=", letter, Literal.ofString("b")),
                List.of("letter=a", "letter=b"), 3),
            Arguments.of("letter = a OR letter = b",
                new Predicate("OR", eqA, eqB),
                List.of("letter=a", "letter=b"), 3),
            Arguments.of("letter > a AND letter < c",
                new Predicate("AND", gtA, ltC),
                List.of("letter=b"), 1)
        );
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("partitionPredicates")
    void testGetScanFilesRespectsPartitionPredicatePushdown(
            String name,
            Predicate predicate,
            List<String> expectedPrefixes,
            int expectedRowCount) throws Exception {
        List<ScanFileInfo> rows = collectScanFiles(BASIC_PARTITIONED_PATH, predicate);

        assertEquals(expectedRowCount, rows.size(), name);
        for (ScanFileInfo row : rows) {
            assertTrue(expectedPrefixes.stream().anyMatch(row.path()::startsWith),
                "unexpected path for " + name + ": " + row.path());
        }
    }

    @Test
    void testGetScanFilesDeletionVectorDescriptor() throws Exception {
        List<ScanFileInfo> rows = collectScanFiles(
            TestResourceUtil.getResourcePath(getClass(), "/table_with_dv_small"),
            null);

        assertFalse(rows.isEmpty(), "DV fixture should expose at least one live add row");
        assertTrue(rows.stream().anyMatch(ScanFileInfo::hasDeletionVector),
            "DV fixture should expose a deletionVector descriptor on at least one add row");
        for (ScanFileInfo row : rows) {
            if (row.hasDeletionVector()) {
                assertEquals("u", row.deletionVectorStorageType(),
                    "DV storageType should match the table_with_dv_small fixture");
            }
        }
    }

    @Test
    void testGetScanFilesReportsStoredDataChange() throws Exception {
        // Synthetic log: replay reads the version 1 checkpoint and the version 2 commit. Each
        // stores one add with dataChange=true and one with dataChange=false; no removes back the
        // false adds.
        List<ScanFileInfo> rows = collectScanFiles(
            TestResourceUtil.getResourcePath(getClass(), "/data_change_flags/delta"),
            null);

        // toMap rejects a path that replay emits twice.
        Map<String, Boolean> dataChangeByPath = rows.stream()
            .collect(Collectors.toMap(ScanFileInfo::path, ScanFileInfo::dataChange));
        assertEquals(
            Map.of(
                "checkpoint_true.parquet", true,
                "checkpoint_false.parquet", false,
                "commit_true.parquet", true,
                "commit_false.parquet", false),
            dataChangeByPath);
    }

    @Test
    void testGetScanFilesNextAfterExhaustionThrows() throws Exception {
        try (Engine engine = makeEngine();
             Snapshot snapshot = makeSnapshot(engine);
             Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
            while (iter.hasNext()) {
                iter.next();
            }
            assertThrows(NoSuchElementException.class, iter::next,
                "next() past the last scan-files batch must throw");
        }
    }

    private static List<ScanFileInfo> collectScanFiles(
            String tablePath,
            Predicate predicate) throws Exception {
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            io.delta.kernel.ScanBuilder builder = snapshot.getScanBuilder();
            if (predicate != null) {
                builder = builder.withFilter(predicate);
            }
            try (Scan scan = builder.build();
                 CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
                List<ScanFileInfo> rows = new ArrayList<>();
                while (iter.hasNext()) {
                    appendSelectedRows(iter.next(), rows);
                }
                return rows;
            }
        }
    }

    private static void appendSelectedRows(
            FilteredColumnarBatch batch,
            List<ScanFileInfo> rows) {
        ColumnarBatch data = batch.getData();
        StructType schema = data.getSchema();
        int addOrd = schema.indexOf("add");
        int tableRootOrd = schema.indexOf("tableRoot");

        ColumnVector addColumn = data.getColumnVector(addOrd);
        ColumnVector tableRootColumn = data.getColumnVector(tableRootOrd);
        StructType addType = (StructType) schema.at(addOrd).getDataType();

        int pathOrd = addType.indexOf("path");
        int partitionValuesOrd = addType.indexOf("partitionValues");
        int sizeOrd = addType.indexOf("size");
        int dataChangeOrd = addType.indexOf("dataChange");
        int deletionVectorOrd = addType.indexOf("deletionVector");

        Optional<ColumnVector> selectionVector = batch.getSelectionVector();
        for (int row = 0; row < data.getSize(); row++) {
            if (selectionVector.isPresent() && !selectionVector.get().getBoolean(row)) {
                continue;
            }

            assertFalse(addColumn.isNullAt(row), "selected scan-file row should contain add data");
            String path = addColumn.getChild(pathOrd).getString(row);
            long size = addColumn.getChild(sizeOrd).getLong(row);
            assertFalse(addColumn.getChild(dataChangeOrd).isNullAt(row), "add.dataChange is null");
            boolean dataChange = addColumn.getChild(dataChangeOrd).getBoolean(row);
            Map<String, String> partitionValues =
                toStringMap(addColumn.getChild(partitionValuesOrd).getMap(row));
            String tableRoot = tableRootColumn.getString(row);
            assertNotNull(tableRoot, "selected scan-file row should contain a tableRoot");

            ColumnVector deletionVector = addColumn.getChild(deletionVectorOrd);
            boolean hasDeletionVector = !deletionVector.isNullAt(row);
            String deletionVectorStorageType = null;
            if (hasDeletionVector) {
                io.delta.kernel.types.DataType deletionVectorType =
                    addType.at(deletionVectorOrd).getDataType();
                assertTrue(deletionVectorType instanceof StructType,
                    "add.deletionVector should be a struct");
                int storageTypeOrd = ((StructType) deletionVectorType).indexOf("storageType");
                deletionVectorStorageType = deletionVector.getChild(storageTypeOrd).getString(row);
            }

            rows.add(new ScanFileInfo(
                path, size, dataChange, partitionValues, tableRoot, hasDeletionVector,
                deletionVectorStorageType));
        }
    }

    private static Map<String, String> toStringMap(MapValue map) {
        if (map.getSize() == 0) {
            return Collections.emptyMap();
        }

        Map<String, String> result = new LinkedHashMap<>();
        for (int i = 0; i < map.getSize(); i++) {
            result.put(map.getKeys().getString(i), map.getValues().getString(i));
        }
        return result;
    }

    private record ScanFileInfo(
            String path,
            long size,
            boolean dataChange,
            Map<String, String> partitionValues,
            String tableRoot,
            boolean hasDeletionVector,
            String deletionVectorStorageType) {}
}
