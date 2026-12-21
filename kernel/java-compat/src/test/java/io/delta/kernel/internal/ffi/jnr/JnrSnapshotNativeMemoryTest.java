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

import io.delta.unified_kernel.internal.ffi.EngineDataImpl;

import io.delta.unified_kernel.internal.ffi.ExternResult;

import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitFileStatus;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Operation;
import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;

import jnr.ffi.Pointer;

import java.util.concurrent.atomic.AtomicInteger;
import java.nio.file.Path;
import java.util.Map;
import java.util.Set;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.internal.ffi.FfiRuntime;
import io.delta.unified_kernel.internal.ffi.KernelErrors;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;
import io.delta.unified_kernel.internal.ffi.SnapshotBuilderFFI;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableFfiSnapshotBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultUsize;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.unified_kernel.exceptions.DeltaException;
import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;
import io.delta.kernel.internal.arrow.ArrowTestSupport;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class JnrSnapshotNativeMemoryTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(
            JnrSnapshotNativeMemoryTest.class, "/basic_append/delta");

    @Test
    void loadSnapshotRestoresNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("load snapshot", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot =
                     new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
                assertEquals(1L, snapshot.getVersion());
            }
        });
    }

    @Test
    void snapshotHintExportAndRebuildRestoresNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("snapshot hint round trip", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
                 SnapshotBuilder builder = TableManager.builder(engine, BASIC_APPEND_PATH);
                 Snapshot rebuilt =
                     builder.withSnapshotHint(snapshot.toSnapshotHint(engine)).build()) {
                assertEquals(snapshot.getVersion(), rebuilt.getVersion());
            }
        });
    }

    @Test
    void failedSnapshotBuildConsumesBuilderWithoutLeak() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("failed snapshot build", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 SnapshotBuilder builder =
                     TableManager.builder(engine, BASIC_APPEND_PATH)
                         .withCorrelationId("failed-build").atVersion(99)) {
                assertThrows(KernelException.class, builder::build);
            }
        });
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectedCorrelationIdConsumesBuilderWithoutLeak(boolean invalidUtf8) throws Throwable {
        String tableUrl = Path.of(BASIC_APPEND_PATH).toUri().toString();
        NativeMemoryAssertions.assertNoNativeMemoryLeak("snapshot correlation ID", () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 FfiScope scope = FfiScope.confined();
                 OwnedHandle<Pointer> builder = OwnedHandle.acquire(
                     engine.unifiedEngine().withMaterializedHandle(
                         tableUrl, pointer -> SnapshotBuilderFFI.create(
                             tableUrl, pointer, engine.unifiedEngine())),
                     JnrEnv.lib()::free_snapshot_builder, "test correlation snapshot builder")) {
                var bytes = scope.allocBytes(new byte[] {(byte) 0xff});
                var result = new ExternResultHandleMutableFfiSnapshotBuilder(JnrEnv.runtime());
                RustKernelException failure = assertThrows(RustKernelException.class,
                    () -> engine.withHandle(engineHandle -> {
                        builder.replace(pointer -> {
                            JnrEnv.lib().kernel_snapshot_builder_with_correlation_id(
                                pointer, invalidUtf8 ? bytes.pointer() : null, 1, result);
                            return result;
                        }, raw -> KernelErrors.unwrapEngineHandleResult(
                            "snapshot_builder_with_correlation_id", engine.unifiedEngine(), raw));
                        return null;
                    }));
                assertEquals(invalidUtf8 ? KernelError.Utf8Error : KernelError.GenericError,
                    failure.kind());
                assertEquals(invalidUtf8 ? 1 : 0, failure.sourceMessages().size());
                assertFalse(builder.ownsPointer());
                assertThrows(IllegalStateException.class, () -> builder.borrow(pointer -> pointer));
                assertDoesNotThrow(builder::close);
            }
        });
    }

    @Test
    void repeatedDeltaErrorsRestoreNativeMemoryBaseline(@TempDir Path tempDir) throws Throwable {
        // An existing directory without a Delta log reaches the structured-error allocator.
        String missingTable = tempDir.toString();
        // Measure after engine close; the live runtime can allocate between errors.
        NativeMemoryAssertions.assertNoNativeMemoryLeak("structured Delta errors", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine()) {
                for (int i = 0; i < 32; i++) {
                    TableNotFoundException error = assertThrows(TableNotFoundException.class,
                        () -> TableManager.loadSnapshot(engine, missingTable));
                    DeltaException cause = assertInstanceOf(
                        DeltaException.class, rustCause(error));
                    assertEquals("DELTA_PATH_DOES_NOT_EXIST", cause.condition());
                    assertEquals("42K03", cause.sqlState().orElseThrow());
                    assertEquals(Map.of("path", tempDir.toUri().toString()), cause.parameters());
                }
            }
        });
    }

    @Test
    void abandonedBuildersRestoreNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("abandoned builders", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 SnapshotBuilder unused =
                     TableManager.builder(engine, BASIC_APPEND_PATH)
                         .withCorrelationId("replaced").withCorrelationId("")
                         .withCorrelationId("abandoned-snapshot").atVersion(0);
                 Snapshot snapshot = TableManager.loadSnapshot(engine, BASIC_APPEND_PATH);
                 ScanBuilder scan = snapshot.getScanBuilder()
                     .withCorrelationId("replaced").withCorrelationId("")
                     .withCorrelationId("abandoned-scan")
                     .withReadSchema(snapshot.getSchema())) {
                assertEquals(1, snapshot.getVersion());
            }
        });
    }

    enum EarlyClose {
        UNREAD, PREFETCHED, RETURNED, RETURNED_AND_PREFETCHED
    }

    @ParameterizedTest
    @EnumSource(EarlyClose.class)
    void scanEarlyCloseRestoresBaseline(EarlyClose state, @TempDir Path tempDir) throws Throwable {
        String path = JnrMemoryTestTables.writeMultiBatchTable(tempDir.resolve("scan"));
        try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
             Snapshot snapshot = TableManager.loadSnapshot(engine, path);
             Scan scan = snapshot.getScanBuilder().build();
             CloseableIterator<FilteredColumnarBatch> files = scan.getScanFiles(engine)) {
            int batches = 0;
            while (files.hasNext()) {
                files.next();
                batches++;
            }
            assertTrue(batches > 1, "early-close fixture must produce multiple scan batches");
        }
        NativeMemoryAssertions.assertNoNativeMemoryLeak("scan early close " + state, () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot = TableManager.loadSnapshot(engine, path);
                 Scan scan = snapshot.getScanBuilder().build();
                 CloseableIterator<FilteredColumnarBatch> files = scan.getScanFiles(engine)) {
                advance(files, state);
            }
        });
    }

    @ParameterizedTest
    @EnumSource(EarlyClose.class)
    void commitEarlyCloseRestoresBaseline(EarlyClose state) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("commit early close " + state, () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 JnrCommitRange range = commitRange(engine, BASIC_APPEND_PATH);
                 CloseableIterator<CommitActions> commits = range.commits(
                     Set.of(io.delta.unified_kernel.CommitRange.DeltaAction.ADD))) {
                if (state == EarlyClose.PREFETCHED) {
                    assertTrue(commits.hasNext());
                } else if (state != EarlyClose.UNREAD) {
                    // A returned commit owner is independent of the iterator's prefetched owner.
                    try (CommitActions returned = commits.next()) {
                        assertEquals(0, returned.getVersion());
                        if (state == EarlyClose.RETURNED_AND_PREFETCHED) {
                            assertTrue(commits.hasNext(), "fixture must have a second commit");
                        }
                    }
                }
            }
        });
    }

    @ParameterizedTest
    @EnumSource(EarlyClose.class)
    void commitFileEarlyCloseRestoresBaseline(EarlyClose state) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("commit file early close " + state, () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 var files = openCommitFiles(engine, BASIC_APPEND_PATH, 0L, 1L)) {
                advance(files, state);
            }
        });
    }

    @Test
    void commitFileErrorRestoresBaseline(@TempDir Path tempDir) throws Throwable {
        // Versions {0, 2}: the listed version 2 proves that version 1 is missing.
        String tablePath = JnrCommitRangeSmokeTest.copyBasicAppendWithMidGap(tempDir).toString();
        NativeMemoryAssertions.assertNoNativeMemoryLeak("commit file error", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 var files = openCommitFiles(engine, tablePath, 0L, 2L)) {
                assertEquals(0L, files.next().getVersion());
                InvalidTableException error = assertThrows(
                    InvalidTableException.class, files::hasNext);
                assertTrue(error.getMessage().contains(tablePath));
                RustKernelException cause = assertInstanceOf(
                    RustKernelException.class, rustCause(error));
                assertEquals(15, cause.etype());
                assertFalse(files.hasNext(), "the iterator must be fused after its error");
            }
        });
    }

    @ParameterizedTest
    @EnumSource(EarlyClose.class)
    void actionBatchEarlyCloseRestoresBaseline(EarlyClose state, @TempDir Path tempDir)
            throws Throwable {
        String path = JnrMemoryTestTables.writeMultiBatchTable(tempDir.resolve("actions"));
        try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
             JnrCommitRange range = commitRange(engine, path);
             CloseableIterator<CommitActions> commits = range.commits(
                 Set.of(io.delta.unified_kernel.CommitRange.DeltaAction.ADD));
             CommitActions commit = commits.next();
             CloseableIterator<ColumnarBatch> actions = commit.getActions()) {
            int batches = 0;
            while (actions.hasNext()) {
                actions.next();
                batches++;
            }
            assertTrue(batches > 1, "early-close fixture must produce multiple action batches");
        }
        NativeMemoryAssertions.assertNoNativeMemoryLeak("action early close " + state, () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 JnrCommitRange range = commitRange(engine, path);
                 CloseableIterator<CommitActions> commits = range.commits(
                     Set.of(io.delta.unified_kernel.CommitRange.DeltaAction.ADD));
                 CommitActions commit = commits.next();
                 CloseableIterator<ColumnarBatch> actions = commit.getActions()) {
                advance(actions, state);
            }
        });
    }

    @Test
    void actionBatchDrainRestoresBaseline(@TempDir Path tempDir) throws Throwable {
        String path = JnrMemoryTestTables.writeMultiBatchTable(tempDir.resolve("action-drain"));
        NativeMemoryAssertions.assertNoNativeMemoryLeak("drain action batches", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 JnrCommitRange range = commitRange(engine, path);
                 CloseableIterator<CommitActions> commits = range.commits(
                     Set.of(io.delta.unified_kernel.CommitRange.DeltaAction.ADD));
                 CommitActions commit = commits.next();
                 CloseableIterator<ColumnarBatch> actions = commit.getActions()) {
                int batches = 0;
                while (actions.hasNext()) {
                    assertTrue(actions.next().getSize() > 0);
                    batches++;
                }
                assertTrue(batches > 1, "drain fixture must advance past a returned action batch");
            }
        });
    }

    private static JnrCommitRange commitRange(Engine engine, String path) {
        return (JnrCommitRange) TableManager.loadCommitRange(
                path, CommitRangeBuilder.CommitBoundary.atVersion(0))
            .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(1))
            .build(engine);
    }

    private static CloseableIterator<CommitFileStatus> openCommitFiles(
            Engine engine, String path, long startVersion, long endVersion) {
        return TableManager.loadCommitRange(
                path, CommitRangeBuilder.CommitBoundary.atVersion(startVersion))
            .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(endVersion))
            .withCommitRangeValidation(false)
            .build(engine).getCommitFiles();
    }

    private static RustException rustCause(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current instanceof RustException) {
                return (RustException) current;
            }
            if (current.getCause() == current) {
                break;
            }
        }
        throw new AssertionError(
            "expected a RustException in the cause chain of " + error, error);
    }

    private static void advance(CloseableIterator<?> iterator, EarlyClose state) {
        if (state != EarlyClose.UNREAD) {
            assertTrue(iterator.hasNext());
        }
        if (state == EarlyClose.RETURNED || state == EarlyClose.RETURNED_AND_PREFETCHED) {
            iterator.next();
        }
        if (state == EarlyClose.RETURNED_AND_PREFETCHED) {
            assertTrue(iterator.hasNext(), "fixture must have a second batch");
        }
    }

    @Test
    void scanRestoresNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("scan files", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot =
                     new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH);
                 Scan scan = snapshot.getScanBuilder().build();
                 CloseableIterator<FilteredColumnarBatch> files = scan.getScanFiles(engine)) {
                while (files.hasNext()) {
                    files.next();
                }
            }
        });
    }

    @Test
    void commitRangeRestoresNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("commit range", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 JnrCommitRange range = (JnrCommitRange) TableManager
                     .loadCommitRange(
                         BASIC_APPEND_PATH,
                         CommitRangeBuilder.CommitBoundary.atVersion(0L))
                     .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(1L))
                     .build(engine);
                 CloseableIterator<CommitActions> commits = range.commits(
                     Set.of(io.delta.unified_kernel.CommitRange.DeltaAction.ADD))) {
                while (commits.hasNext()) {
                    ((JnrCommitActions) commits.next()).close();
                }
            }
        });
    }

    @Test
    void openTransactionRestoresNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("open transaction", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 Snapshot snapshot =
                     new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH);
                 Transaction transaction = snapshot
                     .buildUpdateTableTransaction("native-memory-test", Operation.WRITE)
                     .build(engine)) {
                assertEquals(JnrTransaction.class, transaction.getClass());
            }
        });
    }

    @Test
    void engineDataFfiCloseFailureRestoresNativeMemoryBaseline() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("engine data FFI close failure", () -> {
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine()) {
                ArrowFFIData exported =
                    ArrowTestSupport.createFileMetadata("file.parquet", 1L, 10L);
                AtomicInteger closes = new AtomicInteger();
                ArrowFFIData closeFailure = new ArrowFFIData(
                        exported.getArray(), exported.getSchema()) {
                    @Override
                    public void close() {
                        closes.incrementAndGet();
                        super.close();
                        throw new IllegalStateException("injected FFI close failure");
                    }
                };

                IllegalStateException failure = assertThrows(
                    IllegalStateException.class,
                    () -> ((JnrEngine) engine).withMaterializedHandle(
                        BASIC_APPEND_PATH,
                        handle -> EngineDataImpl.getEngineData(handle, closeFailure)));
                assertEquals("injected FFI close failure", failure.getMessage());
                assertEquals(1, closes.get());
            }
        });
    }

    @Test
    void engineDataNativeErrorClosesJavaWrapperExactlyOnce() {
        ArrowFFIData exported =
            ArrowTestSupport.createFileMetadata("file.parquet", 1L, 10L);
        AtomicInteger closes = new AtomicInteger();
        AtomicInteger destructorCalls = new AtomicInteger();
        ArrowFFIData tracked = new ArrowFFIData(exported.getArray(), exported.getSchema()) {
            @Override
            public void close() {
                closes.incrementAndGet();
                super.close();
            }
        };

        assertThrows(RustKernelException.class, () ->
            EngineDataImpl.getEngineData(
                null,
                tracked,
                (array, schema, errorCallback, result) -> {
                    // The kernel consumes the array even on error.
                    exported.getArray().release();
                    ExternResultUsize invalid = new ExternResultUsize(FfiRuntime.runtime());
                    FfiRuntime.lib().kernel_visit_field_primitive(
                        null, -1, null, 0, true, null, null, errorCallback.allocators(), invalid);
                    Pointer error = Pointer.wrap(FfiRuntime.runtime(), invalid.errorAddress());
                    result.tag.set(ExternResult.TAG_ERR);
                    result.body.set(error);
                },
                ignored -> destructorCalls.incrementAndGet()));

        assertEquals(1, closes.get());
        assertEquals(0, destructorCalls.get());
    }

    @Test
    void engineDataPreDowncallFailureClosesJavaWrapperExactlyOnce() {
        ArrowFFIData exported =
            ArrowTestSupport.createFileMetadata("file.parquet", 1L, 10L);
        AtomicInteger closes = new AtomicInteger();
        AtomicInteger destructorCalls = new AtomicInteger();
        ArrowFFIData tracked = new ArrowFFIData(exported.getArray(), exported.getSchema()) {
            @Override
            public void close() {
                closes.incrementAndGet();
                super.close();
            }
        };

        IllegalStateException failure = assertThrows(IllegalStateException.class, () ->
            EngineDataImpl.getEngineData(
                null,
                tracked,
                (array, schema, errorCallback, result) -> {
                    throw new IllegalStateException("injected pre-downcall failure");
                },
                ignored -> destructorCalls.incrementAndGet()));

        assertEquals("injected pre-downcall failure", failure.getMessage());
        assertEquals(1, closes.get());
        assertEquals(0, destructorCalls.get());
    }
}
