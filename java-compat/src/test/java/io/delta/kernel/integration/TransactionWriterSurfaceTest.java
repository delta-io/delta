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


import io.delta.kernel.nativeapi.CreateTableTransaction;
import io.delta.kernel.nativeapi.CreateTableTransactionBuilder;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.FfiOrJnrOnly;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.SyntheticFiles;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.Operation;
import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import io.delta.kernel.exceptions.APIException;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Disabled;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;

/**
 * End-to-end tests for the action-row writer surface added to
 * {@link Transaction}: {@link Transaction#getTransactionState(Engine)},
 * {@link Transaction#getWriteContext(Engine, Row, java.util.Map)},
 * {@link Transaction#generateAppendActions(Engine, Row, CloseableIterator, DataWriteContext)},
 * and {@link Transaction#commit(Engine, CloseableIterable)}.
 *
 * <p>Tests against the existing {@code basic_partitioned} fixture; commits use synthetic
 * file paths (no parquet on disk -- the kernel doesn't validate file existence at commit
 * time).
 */
@BackendParameterized
class TransactionWriterSurfaceTest {

    /** Source fixture path; never written to. Copied into a fresh temp dir per test. */
    private static final String PARTITIONED_FIXTURE =
        TestResourceUtil.getResourcePath(
            TransactionWriterSurfaceTest.class, "/basic_partitioned/delta");

    /** Partition values for the {@code basic_partitioned} fixture, which has one partition
     *  column {@code letter} of type STRING. */
    private static Map<String, Literal> partitionValues(String letter) {
        return Collections.singletonMap("letter", Literal.ofString(letter));
    }

    // === Per-test fixture isolation ==============================================

    /**
     * Per-test isolated copy of the {@code basic_partitioned} table. Each test commits to its
     * own copy so JUnit's TempDir teardown trivially undoes any state. Eliminates cross-test
     * pollution that would otherwise leave the shared checked-in fixture at non-zero versions
     * when a test fails between commit and cleanup, or across repeated test runs.
     */
    @TempDir Path tempDir;
    private String tablePath;

    @BeforeEach
    void copyFixtureToTempDir() throws IOException {
        tablePath = FixtureSeeder.copyDirectory(
            PARTITIONED_FIXTURE, tempDir.resolve("basic_partitioned/delta"));
    }

    /**
     * Engine-agnostic factory: opens an existing-table transaction via the
     * public {@link Snapshot#buildUpdateTableTransaction} API. The SPI dispatch
     * routes to the JNR backend under {@code -Ddelta.kernel.engine=jnr}.
     */
    private static Transaction openTransaction(Engine engine, String tablePath) {
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        return snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);
    }


    /** Build a CloseableIterable from a list (for commit's dataActions argument). */
    private static <T> CloseableIterable<T> toCloseableIterable(List<T> items) {
        return new CloseableIterable<T>() {
            @Override
            public CloseableIterator<T> iterator() {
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

    // === getTransactionState =====================================================

    @Test
    void getTransactionStateReturnsRowWithKnownTablePath() {
        // Verify getTransactionState returns a non-null wrapper Row whose unwrapped shaded
        // delegate carries the expected tablePath under the shaded TransactionStateRow schema.
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            assertNotNull(txnState);

            kerneljvm.io.delta.kernel.data.Row shadedRow = RowAdapter.unwrap(txnState);
            assertNotNull(shadedRow);

            String tablePath =
                kerneljvm.io.delta.kernel.internal.data.TransactionStateRow
                    .getTablePath(shadedRow);
            // Snapshot.getPath() is normalized to absolute file:// URL; just check it ends
            // with the resource path's last segment to avoid hard-coding the absolute path.
            assertTrue(
                tablePath.endsWith("/basic_partitioned/delta") || tablePath.endsWith("/basic_partitioned/delta/"),
                "Unexpected tablePath: " + tablePath);
        } finally {
            txn.close();
        }
    }

    @Test
    void getTransactionStateReturnsRowWithExpectedSchemaFields() {
        // Sanity-check the txnState is in the shaded TransactionStateRow schema by reading
        // back the standard fields the kernel exposes.
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            kerneljvm.io.delta.kernel.data.Row shadedRow = RowAdapter.unwrap(txnState);

            assertNotNull(
                kerneljvm.io.delta.kernel.internal.data.TransactionStateRow
                    .getLogicalSchema(shadedRow),
                "logicalSchema should be present");
            assertNotNull(
                kerneljvm.io.delta.kernel.internal.data.TransactionStateRow
                    .getPhysicalSchema(shadedRow),
                "physicalSchema should be present");
            assertNotNull(
                kerneljvm.io.delta.kernel.internal.data.TransactionStateRow
                    .getPartitionColumnsList(shadedRow),
                "partitionColumns should be present");
        } finally {
            txn.close();
        }
    }

    @Test
    @FfiOrJnrOnly
    void getTransactionStateThrowsAfterClose() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        txn.close();
        assertThrows(APIException.class, () -> txn.getTransactionState(engine));
    }

    // === getWriteContext =========================================================

    @Test
    void getWriteContextSucceedsForNameModeColumnMappingTable(@TempDir Path tempDir)
            throws IOException {
        String tableUrl = createColumnMappingTable(tempDir, "name_cm", "name");
        Engine engine = DefaultEngine.create(tableUrl);
        Transaction txn = openTransaction(engine, tableUrl.substring("file://".length()));
        try {
            Row txnState = txn.getTransactionState(engine);
            DataWriteContext ctx =
                Transaction.getWriteContext(engine, txnState, Collections.emptyMap());
            assertNotNull(ctx);
            assertNotNull(ctx.getTargetDirectory());
            assertTrue(
                ctx.getTargetDirectory().endsWith("/name_cm"),
                "Unexpected targetDirectory: " + ctx.getTargetDirectory());
        } finally {
            txn.close();
        }
    }

    @Test
    void getWriteContextSucceedsForIdModeColumnMappingTable(@TempDir Path tempDir)
            throws IOException {
        String tableUrl = createColumnMappingTable(tempDir, "id_cm", "id");
        Engine engine = DefaultEngine.create(tableUrl);
        Transaction txn = openTransaction(engine, tableUrl.substring("file://".length()));
        try {
            Row txnState = txn.getTransactionState(engine);
            DataWriteContext ctx =
                Transaction.getWriteContext(engine, txnState, Collections.emptyMap());
            assertNotNull(ctx);
            assertNotNull(ctx.getTargetDirectory());
        } finally {
            txn.close();
        }
    }

    @Test
    void getWriteContextEncodesHiveStylePartitionPath() {
        // For the partitioned fixture (`letter` STRING column), passing letter=a should
        // produce a target dir under <tableRoot>/letter=a/ (Hive-style encoding).
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            DataWriteContext ctx = Transaction.getWriteContext(
                engine, txnState, partitionValues("a"));
            assertNotNull(ctx);
            assertNotNull(ctx.getTargetDirectory());
            assertTrue(
                ctx.getTargetDirectory().endsWith("/letter=a"),
                "Unexpected targetDirectory: " + ctx.getTargetDirectory());
        } finally {
            txn.close();
        }
    }

    @Test
    void partitionKeyTypeWrapUnwrapRoundTrips() {
        assertEquals(
            kerneljvm.io.delta.kernel.PartitionKeyType.LOGICAL,
            PartitionKeyType.LOGICAL.unwrap());
        assertEquals(
            kerneljvm.io.delta.kernel.PartitionKeyType.PHYSICAL,
            PartitionKeyType.PHYSICAL.unwrap());
        assertEquals(
            PartitionKeyType.PHYSICAL,
            PartitionKeyType.wrap(kerneljvm.io.delta.kernel.PartitionKeyType.PHYSICAL));
        assertNull(PartitionKeyType.wrap(null));
    }

    @Test
    void getWriteContextWithLogicalKeyTypeMatchesThreeArgOverload() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            DataWriteContext threeArg =
                Transaction.getWriteContext(engine, txnState, partitionValues("a"));
            DataWriteContext fourArg = Transaction.getWriteContext(
                engine, txnState, partitionValues("a"), PartitionKeyType.LOGICAL);
            assertEquals(threeArg.getTargetDirectory(), fourArg.getTargetDirectory());
        } finally {
            txn.close();
        }
    }

    @Test
    void getWriteContextWithPhysicalKeyTypeEncodesPartitionPath() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            DataWriteContext ctx = Transaction.getWriteContext(
                engine, txnState, partitionValues("a"), PartitionKeyType.PHYSICAL);
            assertNotNull(ctx);
            assertTrue(
                ctx.getTargetDirectory().endsWith("/letter=a"),
                "Unexpected targetDirectory: " + ctx.getTargetDirectory());
        } finally {
            txn.close();
        }
    }

    @Test
    void getWriteContextWithUnknownPartitionKeyThrows() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            assertThrows(
                IllegalArgumentException.class,
                () -> Transaction.getWriteContext(
                    engine,
                    txnState,
                    Collections.singletonMap("nonexistent", Literal.ofString("a")),
                    PartitionKeyType.PHYSICAL));
        } finally {
            txn.close();
        }
    }

    // === generateAppendActions ===================================================

    @Test
    void generateAppendActionsProducesAddRowsForEachInputFile() {
        // Three DataFileStatus inputs -> three add-action Rows out, in order.
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        try {
            Row txnState = txn.getTransactionState(engine);
            DataWriteContext ctx = Transaction.getWriteContext(
                engine, txnState, partitionValues("a"));

            List<DataFileStatus> files = Arrays.asList(
                SyntheticFiles.withNumRecords("part-00000.parquet", 100L, 10L),
                SyntheticFiles.withNumRecords("part-00001.parquet", 200L, 20L),
                SyntheticFiles.withNumRecords("part-00002.parquet", 300L, 30L));

            CloseableIterator<Row> actions = Transaction.generateAppendActions(
                engine, txnState, toCloseableIterable(files).iterator(), ctx);

            int count = 0;
            try {
                while (actions.hasNext()) {
                    Row row = actions.next();
                    assertNotNull(row);
                    kerneljvm.io.delta.kernel.data.Row shadedRow = RowAdapter.unwrap(row);
                    // The action row should be a SingleAction with the `add` field populated.
                    assertFalse(
                        shadedRow.isNullAt(
                            kerneljvm.io.delta.kernel.internal.actions.SingleAction
                                .ADD_FILE_ORDINAL),
                        "Row " + count + " should have add field set");
                    count++;
                }
            } finally {
                actions.close();
            }
            assertEquals(3, count);
        } catch (IOException e) {
            throw new RuntimeException(e);
        } finally {
            txn.close();
        }
    }

    // === commit(Engine, CloseableIterable<Row>) ==================================

    @Test
    @FfiOrJnrOnly
    void commitWithRowsRoundTripsThroughGenerateAppendActions() {
        // The full executor -> driver flow: build txnState, generateAppendActions on the
        // synthetic files, commit the resulting Row stream.
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        Row txnState = txn.getTransactionState(engine);
        DataWriteContext ctx = Transaction.getWriteContext(
            engine, txnState, partitionValues("a"));

        List<DataFileStatus> files = Arrays.asList(
            SyntheticFiles.withNumRecords("part-00000.parquet", 1024L, 100L),
            SyntheticFiles.withNumRecords("part-00001.parquet", 2048L, 200L));

        // Drain the action iterator into memory (simulates driver-side action collection
        // after executor -> driver action shipping).
        List<Row> actionRows = new ArrayList<>();
        try (CloseableIterator<Row> actions = Transaction.generateAppendActions(
                engine, txnState, toCloseableIterable(files).iterator(), ctx)) {
            while (actions.hasNext()) actionRows.add(actions.next());
        } catch (IOException e) {
            throw new RuntimeException(e);
        }

        try (TransactionCommitResult result = txn.commit(engine, toCloseableIterable(actionRows))) {
            assertNotNull(result);
            assertEquals(oldVersion + 1, result.getVersion());
        }
    }

    @Test
    void commitWithEmptyDataActionsCommitsMetadataOnly() {
        // Empty iterable should still commit (version bumps, no add files staged).
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        try (TransactionCommitResult result = txn.commit(
            engine, toCloseableIterable(Collections.<Row>emptyList()))) {
            assertEquals(oldVersion + 1, result.getVersion());
        }
    }

    @Test
    @FfiOrJnrOnly
    void commitWithRemoveRowDispatchesToRemoveFiles() {
        // The translator should dispatch a `remove` SingleAction Row through RemoveActionConverter
        // + EngineData.removeFiles + FFI remove_files. We can't easily verify the on-disk log
        // without a real scan-produced remove, but we can verify the commit version bumps.
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        Transaction txn = openTransaction(engine, tablePath);
        // Synthetic remove of a file in partition letter=a.
        kerneljvm.io.delta.kernel.data.Row removeRow =
            buildSyntheticRemoveSingleAction("part-stale.parquet", "a");
        Row wrapperRow = RowAdapter.wrap(removeRow);
        CloseableIterable<Row> actions = toCloseableIterable(Arrays.asList(wrapperRow));
        try (TransactionCommitResult result = txn.commit(engine, actions)) {
            assertEquals(oldVersion + 1, result.getVersion());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    @FfiOrJnrOnly
    void commitWithMixedAddAndRemoveRows(boolean dataChange) throws IOException {
        // Mixed add + remove in a single commit (e.g. INSERT OVERWRITE pattern).
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();

        try (engine;
                Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
                var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE)) {
            builder.withDataChange(dataChange);
            try (Transaction txn = builder.build(engine)) {
                Row txnState = txn.getTransactionState(engine);
                DataWriteContext ctx =
                    Transaction.getWriteContext(engine, txnState, partitionValues("a"));

                List<DataFileStatus> newFiles = Arrays.asList(
                    SyntheticFiles.withNumRecords("part-new.parquet", 1024L, 50L));
                List<Row> actionRows = new ArrayList<>();
                try (CloseableIterator<Row> addActions = Transaction.generateAppendActions(
                        engine, txnState, toCloseableIterable(newFiles).iterator(), ctx)) {
                    while (addActions.hasNext()) actionRows.add(addActions.next());
                } catch (IOException e) { throw new RuntimeException(e); }

                // Append a synthetic remove of an existing-looking file.
                actionRows.add(RowAdapter.wrap(
                    buildSyntheticRemoveSingleAction("part-stale.parquet", "a")));

                try (TransactionCommitResult result =
                        txn.commit(engine, toCloseableIterable(actionRows))) {
                    assertEquals(oldVersion + 1, result.getVersion());
                    ObjectMapper mapper = new ObjectMapper();
                    int addCount = 0;
                    int removeCount = 0;
                    Path commit = Path.of(tablePath, "_delta_log",
                            String.format("%020d.json", result.getVersion()));
                    for (String line : Files.readAllLines(commit)) {
                        JsonNode action = mapper.readTree(line);
                        JsonNode add = action.get("add");
                        JsonNode remove = action.get("remove");
                        if (add != null) {
                            assertEquals(dataChange, add.get("dataChange").booleanValue());
                            addCount++;
                        }
                        if (remove != null) {
                            assertEquals(dataChange, remove.get("dataChange").booleanValue());
                            removeCount++;
                        }
                    }
                    assertEquals(1, addCount);
                    assertEquals(1, removeCount);
                }
            }
        }
    }

    @Test
    @FfiOrJnrOnly
    void commitWithRowsThrowsAfterClose() {
        Engine engine = DefaultEngine.create(tablePath);
        Transaction txn = openTransaction(engine, tablePath);
        txn.close();
        assertThrows(APIException.class, () ->
            txn.commit(engine, toCloseableIterable(Collections.<Row>emptyList())));
    }

    // === Translator error-path tests (guarded by the committed-CAS rollback) =====

    @Test
    @FfiOrJnrOnly
    void commitWithNonAddNonRemoveRowThrowsAndRemainsRetryable() {
        // SingleAction row with no `add` or `remove` populated -- the translator must throw
        // UnsupportedOperationException before reaching the native commit. After the throw,
        // the transaction must still be committable (the `reachedInvokeCommit` sentinel
        // flips `committed` back to false) so the caller can repair and retry.
        Engine engine = DefaultEngine.create(tablePath);
        long oldVersion = TableManager.loadSnapshot(engine, tablePath).getVersion();
        Transaction txn = openTransaction(engine, tablePath);
        // Build an empty SingleAction row (no add, no remove, no cdc).
        kerneljvm.io.delta.kernel.data.Row empty =
            new kerneljvm.io.delta.kernel.internal.data.GenericRow(
                kerneljvm.io.delta.kernel.internal.actions.SingleAction.FULL_SCHEMA,
                new java.util.HashMap<>());
        Row wrapped = RowAdapter.wrap(empty);

        UnsupportedOperationException ex = assertThrows(
            UnsupportedOperationException.class,
            () -> txn.commit(engine, toCloseableIterable(Arrays.asList(wrapped))));
        assertTrue(ex.getMessage().contains("Only `add` and `remove`"),
            "expected translator rejection message, got: " + ex.getMessage());

        // Retry succeeds only if `committed` was rolled back after the translator error.
        try (TransactionCommitResult result =
            txn.commit(engine, toCloseableIterable(Collections.<Row>emptyList()))) {
            assertEquals(oldVersion + 1, result.getVersion());
            try { txn.close(); } catch (Throwable ignore) { /* best-effort */ }
        }
    }

    // The selection-vector remove test was @Disabled (kernel divergence:
    // commit() consumes the txn handle on Err but the transaction impl rolled
    // committed=false and double-freed on close -> SIGSEGV). It exercised
    // backend-internal engine-data plumbing that has no public-API equivalent
    // yet; reintroduce here once a public selection-vector API lands and the
    // kernel issue is fixed.

    private static String createColumnMappingTable(Path tempDir, String name, String mode)
            throws IOException {
        String tablePath = Files.createDirectory(tempDir.resolve(name)).toString();
        String tableUrl = "file://" + tablePath + "/";
        Engine engine = DefaultEngine.create(tableUrl);
        StructType schema =
            new StructType()
                .add("id", IntegerType.INTEGER, true)
                .add("value", StringType.STRING, true);
        try (CreateTableTransactionBuilder builder =
                CreateTableTransactionBuilder.create(engine, tableUrl, schema)) {
            builder
                .withTableProperty("delta.feature.columnMapping", "supported")
                .withTableProperty("delta.columnMapping.mode", mode);
            try (CreateTableTransaction createTxn = builder.build(engine)) {
                assertEquals(0, createTxn.commit(engine));
            }
        }
        return tableUrl;
    }

    // === Synthetic action-row helpers ============================================

    /**
     * Build a SingleAction Row with only the {@code remove} field populated, in the schema the
     * shaded kernel's commit translator expects. Carries path + partitionValues + a
     * dataChange flag (kernel re-stamps this anyway). Used to drive the commit translator's
     * remove-row dispatch path through to FFI {@code remove_files}.
     */
    private static kerneljvm.io.delta.kernel.data.Row buildSyntheticRemoveSingleAction(
            String path, String letterPartitionValue) {
        // Use the canonical shaded RemoveFile FULL_SCHEMA so the SingleAction row's nested
        // remove field has the field ordinals the translator's `removeRow.getStruct(...)`
        // helper code reads (path, partitionValues, deletionTimestamp, etc.).
        kerneljvm.io.delta.kernel.types.StructType removeSchema =
            kerneljvm.io.delta.kernel.internal.actions.SingleAction.FULL_SCHEMA
                .at(kerneljvm.io.delta.kernel.internal.actions.SingleAction.REMOVE_FILE_ORDINAL)
                .getDataType() instanceof kerneljvm.io.delta.kernel.types.StructType
                ? (kerneljvm.io.delta.kernel.types.StructType)
                    kerneljvm.io.delta.kernel.internal.actions.SingleAction.FULL_SCHEMA
                        .at(kerneljvm.io.delta.kernel.internal.actions.SingleAction
                            .REMOVE_FILE_ORDINAL)
                        .getDataType()
                : null;
        if (removeSchema == null) {
            throw new IllegalStateException("SingleAction.FULL_SCHEMA[REMOVE_FILE_ORDINAL] is not a struct");
        }
        Map<Integer, Object> removeFields = new java.util.HashMap<>();
        int pathIdx = removeSchema.indexOf("path");
        int dataChangeIdx = removeSchema.indexOf("dataChange");
        int pvIdx = removeSchema.indexOf("partitionValues");
        int sizeIdx = removeSchema.indexOf("size");
        int modTimeIdx = removeSchema.indexOf("deletionTimestamp");
        if (pathIdx >= 0) removeFields.put(pathIdx, path);
        if (dataChangeIdx >= 0) removeFields.put(dataChangeIdx, true);
        if (sizeIdx >= 0) removeFields.put(sizeIdx, 1024L);
        if (modTimeIdx >= 0) removeFields.put(modTimeIdx, System.currentTimeMillis());
        if (pvIdx >= 0) {
            removeFields.put(
                pvIdx,
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                    Collections.singletonMap("letter", letterPartitionValue)));
        }
        kerneljvm.io.delta.kernel.data.Row removeRow =
            new kerneljvm.io.delta.kernel.internal.data.GenericRow(
                removeSchema, removeFields);

        Map<Integer, Object> singleActionFields = new java.util.HashMap<>();
        singleActionFields.put(
            kerneljvm.io.delta.kernel.internal.actions.SingleAction.REMOVE_FILE_ORDINAL,
            removeRow);
        return new kerneljvm.io.delta.kernel.internal.data.GenericRow(
            kerneljvm.io.delta.kernel.internal.actions.SingleAction.FULL_SCHEMA,
            singleActionFields);
    }

}
