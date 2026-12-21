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

import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;

import org.junit.jupiter.api.BeforeAll;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.util.SnapshotTestUtils;
import io.delta.unified_kernel.metrics.KernelMetrics;
import io.delta.unified_kernel.metrics.MetricEvent;
import io.delta.kernel.internal.jvm.data.MapValueAdapter;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.FfiOrJnrOnly;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import io.delta.kernel.exceptions.APIException;

/**
 * Round-trip tests for {@link Transaction#updateDeletionVectors}. Runs under
 * {@code -Ddelta.kernel.engine=jnr}; the JVM backend has no DV-update path.
 *
 * <p>The test seeds a fresh copy of the {@code table_with_dv_small} fixture (DV-enabled,
 * one Add with a persisted-relative DV), then re-stamps the file with a new DV via the
 * transaction API and verifies the commit produced the expected matched Remove + Add pair.
 */
@BackendParameterized
@FfiOrJnrOnly
class TransactionUpdateDeletionVectorsTest {
    private static final AtomicInteger INTERNALIZATIONS = new AtomicInteger();

    @BeforeAll
    static void bindLifecycleMetrics() {
        KernelMetrics.bind(event -> {
            if (event instanceof MetricEvent.SnapshotInternalized) {
                INTERNALIZATIONS.incrementAndGet();
            }
        });
    }


    private static String seedDvTable(Path tempDir) throws IOException {
        String src = TestResourceUtil.getResourcePath(
            TransactionUpdateDeletionVectorsTest.class, "/table_with_dv_small");
        return FixtureSeeder.copyDirectory(java.nio.file.Paths.get(src), tempDir.resolve("dv"));
    }

    /** Locate the (single) Add file path the kernel exposes for a snapshot. */
    private static String singleAddFilePath(Engine engine, Snapshot snapshot) throws Exception {
        try (Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
            while (iter.hasNext()) {
                FilteredColumnarBatch batch = iter.next();
                ColumnarBatch data = batch.getData();
                StructType schema = data.getSchema();
                int addOrd = schema.indexOf("add");
                ColumnVector addColumn = data.getColumnVector(addOrd);
                StructType addType = (StructType) schema.at(addOrd).getDataType();
                int pathOrd = addType.indexOf("path");
                Optional<ColumnVector> sv = batch.getSelectionVector();
                for (int row = 0; row < data.getSize(); row++) {
                    if (sv.isPresent() && !sv.get().getBoolean(row)) continue;
                    return addColumn.getChild(pathOrd).getString(row);
                }
            }
        }
        fail("expected one Add file in scan metadata");
        return null;
    }

    /** Pull (storageType, pathOrInlineDv, sizeInBytes, cardinality) for the single Add row. */
    private static AddDvInfo singleAddDv(Engine engine, Snapshot snapshot) throws Exception {
        try (Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> iter = scan.getScanFiles(engine)) {
            while (iter.hasNext()) {
                FilteredColumnarBatch batch = iter.next();
                ColumnarBatch data = batch.getData();
                StructType schema = data.getSchema();
                int addOrd = schema.indexOf("add");
                ColumnVector addColumn = data.getColumnVector(addOrd);
                StructType addType = (StructType) schema.at(addOrd).getDataType();
                int dvOrd = addType.indexOf("deletionVector");
                StructType dvType = (StructType) addType.at(dvOrd).getDataType();
                int storageTypeOrd = dvType.indexOf("storageType");
                int pathOrd = dvType.indexOf("pathOrInlineDv");
                int sizeOrd = dvType.indexOf("sizeInBytes");
                int cardinalityOrd = dvType.indexOf("cardinality");

                ColumnVector dvColumn = addColumn.getChild(dvOrd);
                Optional<ColumnVector> sv = batch.getSelectionVector();
                for (int row = 0; row < data.getSize(); row++) {
                    if (sv.isPresent() && !sv.get().getBoolean(row)) continue;
                    if (dvColumn.isNullAt(row)) {
                        return null;
                    }
                    return new AddDvInfo(
                        dvColumn.getChild(storageTypeOrd).getString(row),
                        dvColumn.getChild(pathOrd).getString(row),
                        dvColumn.getChild(sizeOrd).getInt(row),
                        dvColumn.getChild(cardinalityOrd).getLong(row));
                }
            }
        }
        return null;
    }

    private record AddDvInfo(
            String storageType, String pathOrInlineDv, int sizeInBytes, long cardinality) {}

    // === Tests ============================================================

    @Test
    void testUpdateRoundTripsNewPersistedAbsoluteDescriptor(@TempDir Path tempDir) throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath)) {
            Snapshot baseline = TableManager.loadSnapshot(engine, tablePath);
            String addPath = singleAddFilePath(engine, baseline);
            AddDvInfo before = singleAddDv(engine, baseline);
            assertEquals("u", before.storageType(),
                "fixture must start at storageType=u");

            DeletionVectorDescriptor replacement = new DeletionVectorDescriptor(
                "p",
                "file:///tmp/dv-replacement.bin",
                Optional.of(1),
                /* sizeInBytes */ 64,
                /* cardinality */ 5L);

            Map<String, DeletionVectorDescriptor> updates = new LinkedHashMap<>();
            updates.put(addPath, replacement);

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                 Scan scan = snapshot.getScanBuilder().build();
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                     .build(engine)) {
                txn.updateDeletionVectors(engine, updates, scan);
                long newVersion = txn.commit(engine);
                assertEquals(baseline.getVersion() + 1, newVersion);
            }

            Snapshot after = TableManager.loadSnapshot(engine, tablePath);
            AddDvInfo updated = singleAddDv(engine, after);
            assertEquals("p", updated.storageType(),
                "post-commit DV must reflect the new descriptor");
            assertEquals("file:///tmp/dv-replacement.bin", updated.pathOrInlineDv());
            assertEquals(64, updated.sizeInBytes());
            assertEquals(5, updated.cardinality());
        }
    }

    @Test
    void testEmptyUpdatesIsNoop(@TempDir Path tempDir) throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath)) {
            long startVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                 Scan scan = snapshot.getScanBuilder().build();
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                     .build(engine)) {
                txn.updateDeletionVectors(engine, Collections.emptyMap(), scan);
                long newVersion = txn.commit(engine);
                assertEquals(startVersion + 1, newVersion,
                    "empty DV update still produces a commit (just no remove/add actions)");
            }

            AddDvInfo after = singleAddDv(engine, TableManager.loadSnapshot(engine, tablePath));
            assertEquals("u", after.storageType(),
                "no-op DV update must leave the existing DV alone");
        }
    }

    @Test
    void testUnknownDataFilePathRejected(@TempDir Path tempDir) throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath)) {
            Map<String, DeletionVectorDescriptor> updates = new HashMap<>();
            updates.put(
                "part-99999-does-not-exist.snappy.parquet",
                new DeletionVectorDescriptor(
                    "p", "file:///tmp/dv-unused.bin", Optional.of(1), 16, 1L));

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                 Scan scan = snapshot.getScanBuilder().build();
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                     .build(engine)) {
                // No typed Java equivalent -> generic KernelException with the low-level
                // RustKernelException as its cause.
                KernelException error = assertThrows(KernelException.class,
                    () -> txn.updateDeletionVectors(engine, updates, scan),
                    "kernel must reject a DV update referencing an unknown data file path");
                assertInstanceOf(RustKernelException.class, error.getCause());
            }
        }
    }

    @Test
    void testNullDvUpdatesRejected(@TempDir Path tempDir) throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             Scan scan = snapshot.getScanBuilder().build();
             Transaction txn = snapshot
                 .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                 .build(engine)) {
            NullPointerException e = assertThrows(NullPointerException.class,
                () -> txn.updateDeletionVectors(engine, null, scan));
            assertTrue(e.getMessage().contains("dvUpdates"),
                () -> "NPE must name the dvUpdates arg; got: " + e.getMessage());
        }
    }

    @Test
    void testNullScanRejected(@TempDir Path tempDir) throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             Transaction txn = snapshot
                 .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                 .build(engine)) {
            NullPointerException e = assertThrows(NullPointerException.class,
                () -> txn.updateDeletionVectors(engine, Collections.emptyMap(), null));
            assertTrue(e.getMessage().contains("scan"),
                () -> "NPE must name the scan arg; got: " + e.getMessage());
        }
    }

    @Test
    void testForeignScanRejected(@TempDir Path tempDir) throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             Transaction txn = snapshot
                 .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                 .build(engine)) {
            Scan foreign = new Scan() {
                @Override public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine e) {
                    throw new UnsupportedOperationException();
                }
                @Override public io.delta.kernel.data.Row getScanState(Engine e) {
                    throw new UnsupportedOperationException();
                }
                @Override public void close() {}
            };
            APIException e = assertThrows(APIException.class,
                () -> txn.updateDeletionVectors(engine, Collections.emptyMap(), foreign));
            assertTrue(e.getMessage().contains("Scan"),
                () -> "error must name the rejected Scan; got: " + e.getMessage());
        }
    }

    // === Translator-routing round-trip ====================================
    // The commit(Engine, CloseableIterable<Row>) overload pulls (remove, add-with-new-DV)
    // pairs out of the action stream and re-routes them through the kernel's
    // update_deletion_vectors primitive. These tests cover that path end to end.

    @Test
    void testCommitPairRoutingInternalizesExternalizedSnapshot(@TempDir Path tempDir)
            throws Exception {
        String tablePath = seedDvTable(tempDir);
        try (Engine engine = DefaultEngine.create(tablePath)) {
            Snapshot baseline = TableManager.loadSnapshot(engine, tablePath);
            String addPath = singleAddFilePath(engine, baseline);
            AddDvInfo before = singleAddDv(engine, baseline);
            assertEquals("u", before.storageType(),
                "fixture must start at storageType=u");

            DeletionVectorDescriptor replacement = new DeletionVectorDescriptor(
                "p",
                "file:///tmp/dv-via-commit.bin",
                Optional.of(2),
                /* sizeInBytes */ 96,
                /* cardinality */ 7L);

            // Build a SingleAction Remove + SingleAction Add (carrying the new DV) for the
            // same data-file path. The translator sees a pair and pulls it into
            // updateDeletionVectors; nothing reaches add_files / remove_files.
            Row removeAction = buildRemoveSingleAction(addPath);
            Row addAction = buildAddSingleActionWithDv(addPath, replacement);

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                     .build(engine)) {
                assertTrue(snapshot.externalize());
                var hint = snapshot.toSnapshotHint(engine).toKernel();
                int beforeCommit = INTERNALIZATIONS.get();
                try (TransactionCommitResult result = txn.commit(
                    engine, toCloseableIterable(Arrays.asList(removeAction, addAction)))) {
                    assertEquals(baseline.getVersion() + 1, result.getVersion());
                    assertEquals(beforeCommit + 1, INTERNALIZATIONS.get());
                    SnapshotTestUtils.assertHintFieldsEqual(
                        hint, snapshot.toSnapshotHint(engine).toKernel());
                    try (var builder = snapshot.getScanBuilder()) {
                        assertEquals(beforeCommit + 2, INTERNALIZATIONS.get());
                    }
                }
            }

            AddDvInfo updated = singleAddDv(engine, TableManager.loadSnapshot(engine, tablePath));
            assertEquals("p", updated.storageType(),
                "post-commit DV must reflect the new descriptor from the Add row");
            assertEquals("file:///tmp/dv-via-commit.bin", updated.pathOrInlineDv());
            assertEquals(96, updated.sizeInBytes());
            assertEquals(7L, updated.cardinality());
        }
    }

    @Test
    void testCommitPairRoutingMatchesDirectUpdateDeletionVectors(@TempDir Path tempDir)
            throws Exception {
        // Two parallel fixtures get the SAME logical DV update via two different paths:
        // (a) commit(Engine, CloseableIterable<Row>) with a Remove+Add pair, and
        // (b) updateDeletionVectors(...) + commit(Engine). Post-commit DV state must
        // match across both, proving the translator's routing is equivalent to the
        // direct API call.
        String tablePathA = seedDvTable(tempDir.resolve("a"));
        String tablePathB = seedDvTable(tempDir.resolve("b"));
        DeletionVectorDescriptor replacement = new DeletionVectorDescriptor(
            "p", "file:///tmp/dv-equiv.bin", Optional.of(3), 128, 11L);

        try (Engine engine = DefaultEngine.create(tablePathA)) {
            String addPathA = singleAddFilePath(
                engine, TableManager.loadSnapshot(engine, tablePathA));
            Row removeAction = buildRemoveSingleAction(addPathA);
            Row addAction = buildAddSingleActionWithDv(addPathA, replacement);
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePathA);
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                     .build(engine)) {
                txn.commit(engine, toCloseableIterable(Arrays.asList(removeAction, addAction)))
                    .close();
            }
        }

        try (Engine engine = DefaultEngine.create(tablePathB)) {
            String addPathB = singleAddFilePath(
                engine, TableManager.loadSnapshot(engine, tablePathB));
            Map<String, DeletionVectorDescriptor> updates = new LinkedHashMap<>();
            updates.put(addPathB, replacement);
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePathB);
                 Scan scan = snapshot.getScanBuilder().build();
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                     .build(engine)) {
                txn.updateDeletionVectors(engine, updates, scan);
                txn.commit(engine);
            }
        }

        try (Engine engineA = DefaultEngine.create(tablePathA);
             Engine engineB = DefaultEngine.create(tablePathB)) {
            AddDvInfo viaPair = singleAddDv(engineA, TableManager.loadSnapshot(engineA, tablePathA));
            AddDvInfo viaDirect = singleAddDv(engineB, TableManager.loadSnapshot(engineB, tablePathB));
            // Baseline anchor: both paths must produce the replacement DV. Without
            // this, two independently broken paths producing the same wrong DV
            // would still pass the cross-equivalence checks below.
            assertEquals("p", viaPair.storageType(),
                "routed path must produce the replacement DV");
            assertEquals("file:///tmp/dv-equiv.bin", viaPair.pathOrInlineDv());
            assertEquals(128, viaPair.sizeInBytes());
            assertEquals(11L, viaPair.cardinality());
            // Cross-equivalence: the direct API produces the same DV as the routed pair.
            assertEquals(viaDirect.storageType(), viaPair.storageType());
            assertEquals(viaDirect.pathOrInlineDv(), viaPair.pathOrInlineDv());
            assertEquals(viaDirect.sizeInBytes(), viaPair.sizeInBytes());
            assertEquals(viaDirect.cardinality(), viaPair.cardinality());
        }
    }

    // === Synthetic SingleAction row helpers ===============================
    //
    // The helpers below lean on the shaded JVM kernel (kerneljvm.*) plus the
    // RowAdapter/MapValueAdapter wrappers purely to FABRICATE wrapper-typed
    // SingleAction rows -- the commit path under test consumes them through the
    // backend-agnostic Row surface, so this does not exercise the JVM backend.

    /**
     * Build a {@code SingleAction} {@link Row} whose nested {@code add} struct carries
     * {@code path} + {@code deletionVector}. Other Add fields are filler (unused by
     * {@code updateDeletionVectors}, which keys only on path + DV from the routed pair).
     */
    private static Row buildAddSingleActionWithDv(
            String path, DeletionVectorDescriptor newDv) {
        StructType addSchema =
            (StructType) SingleAction.FULL_SCHEMA.at(SingleAction.ADD_FILE_ORDINAL).getDataType();
        MapValue emptyPartitionValues = MapValueAdapter.wrap(
            kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                Collections.emptyMap()));
        Row addRow = AddFile.createAddFileRow(
            addSchema,
            path,
            emptyPartitionValues,
            /* size */ 1L,
            /* modificationTime */ 1L,
            /* dataChange */ true,
            Optional.of(newDv),
            /* tags */ Optional.empty(),
            /* baseRowId */ Optional.empty(),
            /* defaultRowCommitVersion */ Optional.empty(),
            /* stats */ Optional.empty());
        return SingleAction.createAddFileSingleAction(addRow);
    }

    /**
     * Build a {@code SingleAction} {@link Row} whose nested {@code remove} struct carries
     * only {@code path}. The translator pairs this with the matching Add row by path; the
     * kernel re-stamps {@code dataChange} + {@code deletionTimestamp} at commit time, so
     * those fields are intentionally omitted.
     */
    private static Row buildRemoveSingleAction(String path) {
        kerneljvm.io.delta.kernel.types.StructType removeSchema =
            (kerneljvm.io.delta.kernel.types.StructType)
                kerneljvm.io.delta.kernel.internal.actions.SingleAction.FULL_SCHEMA
                    .at(kerneljvm.io.delta.kernel.internal.actions.SingleAction.REMOVE_FILE_ORDINAL)
                    .getDataType();
        Map<Integer, Object> removeFields = new HashMap<>();
        removeFields.put(removeSchema.indexOf("path"), path);
        kerneljvm.io.delta.kernel.data.Row removeRow =
            new kerneljvm.io.delta.kernel.internal.data.GenericRow(removeSchema, removeFields);
        return SingleAction.createRemoveFileSingleAction(RowAdapter.wrap(removeRow));
    }

    /** Build a {@link CloseableIterable} backed by an in-memory list. */
    private static <T> CloseableIterable<T> toCloseableIterable(List<T> items) {
        return new CloseableIterable<T>() {
            @Override public CloseableIterator<T> iterator() {
                java.util.Iterator<T> it = items.iterator();
                return new CloseableIterator<T>() {
                    @Override public boolean hasNext() { return it.hasNext(); }
                    @Override public T next() { return it.next(); }
                    @Override public void close() {}
                };
            }
            @Override public void close() {}
        };
    }
}
