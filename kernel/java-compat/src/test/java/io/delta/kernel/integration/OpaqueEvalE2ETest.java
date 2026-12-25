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

import io.delta.kernel.internal.ffi.jnr.JnrSnapshot;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.nativeapi.ScanBuilder;
import io.delta.kernel.pruning.EvalMode;
import io.delta.kernel.pruning.OpaqueEvalContext;
import io.delta.kernel.pruning.OpaqueEvalContexts;
import io.delta.kernel.pruning.OpaqueEvalHandler;
import io.delta.unified_kernel.UnifiedKernelNativeMemory;
import io.delta.unified_kernel.internal.ArrowAllocators;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.visitor.expressions.KernelExpressionVisitor;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.Snapshots;
import io.delta.kernel.utils.CloseableIterator;

import org.apache.arrow.memory.AllocationListener;
import org.apache.arrow.memory.AllocationOutcome;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.ForeignAllocation;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.VectorSchemaRoot;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.List;
import java.util.Optional;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end check that an {@link OpaqueEvalContext} routes kernel-side
 * opaque-predicate evaluation back through to the registered handler. Runs
 * under the Rust kernel (JNR) via {@link BackendParameterized}.
 *
 * <p>Reaches the visitor overload of {@link ScanBuilder#withFilter} by
 * unwrapping the dropin snapshot to the concrete {@link JnrSnapshot}
 * (which builds a {@code nativeapi.ScanBuilder}). The cast is internal-test
 * plumbing only.
 *
 * <p>The predicate targets the {@code number} <b>data</b> column (which has min/max
 * stats), not the partition column: opaque predicates on partition columns abstain
 * from the engine callback (kernel evaluates partition pruning natively), so only the
 * data-skipping path exercises the callback. The handlers are op-agnostic stubs
 * returning a constant verdict, so the op name and arg type are immaterial.
 */
@BackendParameterized
class OpaqueEvalE2ETest {

    private static final String BASIC_PARTITIONED =
        TestResourceUtil.getResourcePath(OpaqueEvalE2ETest.class, "/basic_partitioned/delta");

    @Test
    void contextLifecycleIsIdempotent() {
        OpaqueEvalContext ctx = OpaqueEvalContext.builder()
            .register("OPAQUE_STATS_TEST", new RecordingHandler())
            .build();
        assertNotNull(OpaqueEvalContexts.spi(ctx).evalRowsCallback());
        ctx.close();
        ctx.close();
    }

    @Test
    void engineCallbackFiresDuringStatsPruning() {
        RecordingHandler handler = new RecordingHandler();
        try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
                .register("OPAQUE_STATS_TEST", handler)
                .build()) {
            Predicate pred = new Predicate("OPAQUE_STATS_TEST",
                new Column("number"), Literal.ofLong(5L));
            int fileCount = countScanFiles(BASIC_PARTITIONED, pred, ctx);
            assertTrue(fileCount > 0,
                "keep-all handler should leave at least one scan file");
            assertTrue(handler.invocations.get() > 0,
                "expected the handler to fire during stats pruning");
            assertEquals(EvalMode.STATS, handler.modeAt(0));
        }
    }

    @Test
    void borrowedAllocatorTracksEvaluationAndRemainsOpen() {
        RecordingHandler handler = new RecordingHandler();
        try (RootAllocator allocator = new RootAllocator()) {
            try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
                    .withAllocator(allocator)
                    .register("OPAQUE_STATS_TEST", handler)
                    .build()) {
                Predicate predicate = new Predicate("OPAQUE_STATS_TEST",
                    new Column("number"), Literal.ofLong(5L));
                assertTrue(countScanFiles(BASIC_PARTITIONED, predicate, ctx) > 0);
                assertTrue(handler.invocations.get() > 0);
                assertTrue(allocator.getPeakMemoryAllocation() > 0);
            }
            assertEquals(0, allocator.getAllocatedMemory());
            try (var buffer = allocator.buffer(8)) {
                assertTrue(buffer.capacity() >= 8);
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void kernelCountersIncludeVerdictsAndImportedArguments(boolean borrowed) {
        long fallbackBaseline = UnifiedKernelNativeMemory.getCurrentArrowBytes();
        AtomicInteger invocations = new AtomicInteger();
        try (RootAllocator allocator = new RootAllocator();
             var unrelated = allocator.buffer(4096);
             var owned = AllocatorSet.under(allocator, "opaque-test")) {
            AllocatorSet selected = borrowed ? owned : ArrowAllocators.fallbackAllocators();
            long baseline = UnifiedKernelNativeMemory.getCurrentArrowBytes(selected);
            long javaBaseline = UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected);
            OpaqueEvalHandler handler = (args, mode, inverted, contextAllocator) -> {
                invocations.incrementAndGet();
                assertTrue(args.getRowCount() > 0);
                long imported = selected.foreignAllocator().getAllocatedMemory();
                assertTrue(imported > 0, "Imported arguments must charge the foreign branch");
                assertEquals(javaBaseline,
                    UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected),
                    "Imported arguments must not enter the Java admission component");
                long before = contextAllocator.getAllocatedMemory();
                long allBefore = UnifiedKernelNativeMemory.getCurrentArrowBytes(selected);
                BitVector verdict = constantBitVector(args.getRowCount(), 1, contextAllocator);
                try {
                    long verdictBytes = contextAllocator.getAllocatedMemory() - before;
                    assertTrue(verdictBytes > 0);
                    assertEquals(allBefore + verdictBytes,
                        UnifiedKernelNativeMemory.getCurrentArrowBytes(selected));
                    assertEquals(javaBaseline + verdictBytes,
                        UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected));
                    assertEquals(imported, selected.foreignAllocator().getAllocatedMemory());
                    return verdict;
                } catch (RuntimeException | Error failure) {
                    verdict.close();
                    throw failure;
                }
            };
            OpaqueEvalContext.Builder builder = OpaqueEvalContext.builder()
                .register("OPAQUE_STATS_TEST", handler);
            if (borrowed) builder.withAllocators(selected);
            try (OpaqueEvalContext ctx = builder.build()) {
                Predicate predicate = new Predicate("OPAQUE_STATS_TEST",
                    new Column("number"), Literal.ofLong(5L));
                assertTrue(countScanFiles(BASIC_PARTITIONED, predicate, ctx) > 0);
                assertTrue(invocations.get() > 0);
                assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes(selected));
                assertEquals(javaBaseline,
                    UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected));
            }
            assertTrue(selected.javaAllocator().getChildAllocators().isEmpty());
            assertTrue(selected.foreignAllocator().getChildAllocators().isEmpty());
            assertEquals(unrelated.capacity(), allocator.getAllocatedMemory());
            try (var buffer = allocator.buffer(8)) {
                assertTrue(buffer.capacity() >= 8);
            }
        }
        assertEquals(fallbackBaseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void callerVerdictsRemainInTheirSharedAllocatorTreeUntilNativeRelease(boolean borrowed) {
        long fallbackBaseline = UnifiedKernelNativeMemory.getCurrentArrowBytes();
        AtomicInteger invocations = new AtomicInteger();
        AtomicReference<BufferAllocator> exportAllocator = new AtomicReference<>();
        try (RootAllocator contextParent = new RootAllocator();
             var owned = AllocatorSet.under(contextParent, "opaque-test")) {
            AllocatorSet selected = borrowed ? owned : ArrowAllocators.fallbackAllocators();
            try (BufferAllocator caller = selected.rootAllocator()
                    .newChildAllocator("caller", 0, Long.MAX_VALUE);
                 var unrelated = caller.buffer(4096)) {
                long baseline = UnifiedKernelNativeMemory.getCurrentArrowBytes(selected);
                long javaBaseline = UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected);
                OpaqueEvalHandler handler = (args, mode, inverted, allocator) -> {
                    invocations.incrementAndGet();
                    exportAllocator.set(allocator);
                    assertTrue(args.getRowCount() > 0);
                    assertTrue(selected.foreignAllocator().getAllocatedMemory() > 0);
                    BitVector verdict = constantBitVector(args.getRowCount(), 1, caller);
                    try {
                        assertTrue(caller.getAllocatedMemory() > unrelated.capacity());
                        assertEquals(javaBaseline,
                            UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected),
                            "Caller-owned verdicts must stay outside the Java branch");
                        return verdict;
                    } catch (RuntimeException | Error failure) {
                        verdict.close();
                        throw failure;
                    }
                };
                OpaqueEvalContext.Builder builder = OpaqueEvalContext.builder()
                    .register("OPAQUE_STATS_TEST", handler);
                if (borrowed) builder.withAllocators(selected);
                try (OpaqueEvalContext ctx = builder.build()) {
                    Predicate predicate = new Predicate("OPAQUE_STATS_TEST",
                        new Column("number"), Literal.ofLong(5L));
                    assertTrue(countScanFiles(BASIC_PARTITIONED, predicate, ctx) > 0);
                    assertTrue(invocations.get() > 0);
                    assertEquals(baseline,
                        UnifiedKernelNativeMemory.getCurrentArrowBytes(selected));
                    assertEquals(javaBaseline,
                        UnifiedKernelNativeMemory.getCurrentJavaArrowBytes(selected));
                    assertEquals(0, selected.foreignAllocator().getAllocatedMemory());
                    assertEquals(unrelated.capacity(), caller.getAllocatedMemory(),
                        "Rust must release every retained verdict buffer after consuming it");
                    assertEquals(0, exportAllocator.get().getAllocatedMemory());
                }
                assertFalse(selected.javaAllocator().getChildAllocators()
                    .contains(exportAllocator.get()));
                assertTrue(caller.getChildAllocators().isEmpty());
                assertEquals(unrelated.capacity(), caller.getAllocatedMemory());
            }
            assertEquals(0, contextParent.getAllocatedMemory());
            assertTrue(owned.javaAllocator().getChildAllocators().isEmpty());
            assertTrue(owned.foreignAllocator().getChildAllocators().isEmpty());
        }
        assertEquals(fallbackBaseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
    }

    @Test
    void contextCloseDefersOutstandingAllocatorBuffersUntilTheirRelease() {
        long baseline = UnifiedKernelNativeMemory.getCurrentArrowBytes();
        try (RootAllocator allocator = new RootAllocator();
             OpaqueEvalContext ctx = OpaqueEvalContext.builder().withAllocator(allocator).build()) {
            BufferAllocator owned = allocator.getChildAllocators().iterator().next();
            // An accounting-only allocation exercises deferred close without native memory to leak.
            try (var outstanding = owned.wrapForeignAllocation(new ForeignAllocation(8, 0) {
                    @Override protected void release0() {}
                })) {
                assertDoesNotThrow(ctx::close);
                assertEquals(outstanding.capacity(),
                    UnifiedKernelNativeMemory.getCurrentArrowBytes(allocator));
                assertTrue(allocator.getChildAllocators().contains(owned));
            }
            assertEquals(0, UnifiedKernelNativeMemory.getCurrentArrowBytes(allocator));
            assertTrue(allocator.getChildAllocators().isEmpty());
            assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
            try (var buffer = allocator.buffer(8)) {
                assertTrue(buffer.capacity() >= 8);
            }
        }
        assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
    }

    @Test
    void borrowedAllocatorOomDoesNotLeakImportedArguments() {
        RecordingHandler handler = new RecordingHandler();
        AtomicInteger failedAllocations = new AtomicInteger();
        AllocationListener listener = new AllocationListener() {
            @Override
            public boolean onFailedAllocation(long size, AllocationOutcome outcome) {
                failedAllocations.incrementAndGet();
                return false;
            }
        };
        try (RootAllocator allocator = new RootAllocator(listener, 1)) {
            try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
                    .withAllocator(allocator)
                    .register("OPAQUE_STATS_TEST", handler)
                    .build()) {
                Predicate predicate = new Predicate("OPAQUE_STATS_TEST",
                    new Column("number"), Literal.ofLong(5L));
                KernelException error = assertThrowsExactly(KernelException.class,
                    () -> countScanFiles(BASIC_PARTITIONED, predicate, ctx));
                assertEquals("Generic delta kernel error: engine opaque-eval callback for "
                    + "`OPAQUE_STATS_TEST` returned without writing a result", error.getMessage());
                assertTrue(failedAllocations.get() > 0);
                assertEquals(0, handler.invocations.get());
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void partialVerdictExportOomReleasesExportedSchema() {
        // Fail at every allocation boundary inside Data.exportVector (schema export followed by
        // array export) until export completes, verifying 0 leaked bytes at every failure point.
        int oomBoundariesTested = 0;
        for (int threshold = 1; threshold <= 20; threshold++) {
            int capAfterAlloc = threshold;
            AtomicInteger failedAllocations = new AtomicInteger();
            AtomicInteger allocationsDuringExport = new AtomicInteger();
            AtomicBoolean inExport = new AtomicBoolean();
            RootAllocator[] allocatorRef = new RootAllocator[1];
            AllocationListener listener = new AllocationListener() {
                @Override
                public void onAllocation(long size) {
                    if (inExport.get()
                            && allocationsDuringExport.incrementAndGet() == capAfterAlloc) {
                        allocatorRef[0].setLimit(allocatorRef[0].getAllocatedMemory());
                    }
                }

                @Override
                public boolean onFailedAllocation(long size, AllocationOutcome outcome) {
                    failedAllocations.incrementAndGet();
                    return false;
                }
            };
            RecordingHandler handler = new RecordingHandler();
            OpaqueEvalHandler failingExportHandler = (args, mode, inverted, alloc) -> {
                BitVector verdict = handler.evaluate(args, mode, inverted, alloc);
                inExport.set(true);
                return verdict;
            };
            boolean failedWithOom = false;
            try (RootAllocator allocator = new RootAllocator(listener, Long.MAX_VALUE)) {
                allocatorRef[0] = allocator;
                try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
                        .withAllocator(allocator)
                        .register("OPAQUE_STATS_TEST", failingExportHandler)
                        .build()) {
                    Predicate predicate = new Predicate("OPAQUE_STATS_TEST",
                        new Column("number"), Literal.ofLong(5L));
                    try {
                        countScanFiles(BASIC_PARTITIONED, predicate, ctx);
                    } catch (KernelException error) {
                        assertEquals("Generic delta kernel error: engine opaque-eval "
                            + "callback for `OPAQUE_STATS_TEST` returned without writing a "
                            + "result", error.getMessage());
                        assertTrue(failedAllocations.get() > 0,
                            "expected OOM during verdict export at threshold " + capAfterAlloc);
                        failedWithOom = true;
                        oomBoundariesTested++;
                    }
                    assertTrue(handler.invocations.get() > 0);
                }
                assertEquals(0, allocator.getAllocatedMemory(),
                    "leaked bytes after partial export OOM at threshold " + capAfterAlloc);
            }
            if (!failedWithOom) {
                break;
            }
        }
        assertTrue(oomBoundariesTested >= 2,
            "expected at least schema + array export OOM boundaries, got " + oomBoundariesTested);
    }

    @Test
    void skipVerdictPrunesMoreFilesThanKeepVerdict() {
        // Run the SAME predicate twice -- once with a keep-all handler, once
        // with a skip-all handler -- and assert the file count decreases when
        // the handler abandons files. Comparing against a no-filter baseline
        // alone could mask the bug where kernel applies its own predicate
        // logic (partition pruning, etc.) and ignores the engine's verdict;
        // the keep-vs-skip differential isolates the handler's effect.
        Predicate pred = new Predicate("OPAQUE_STATS_TEST",
            new Column("number"), Literal.ofLong(5L));

        int keptAll;
        try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
                .register("OPAQUE_STATS_TEST", new RecordingHandler())
                .build()) {
            keptAll = countScanFiles(BASIC_PARTITIONED, pred, ctx);
        }

        SkipAllHandler skipAll = new SkipAllHandler();
        int skipped;
        try (OpaqueEvalContext ctx = OpaqueEvalContext.builder()
                .register("OPAQUE_STATS_TEST", skipAll)
                .build()) {
            skipped = countScanFiles(BASIC_PARTITIONED, pred, ctx);
        }

        assertTrue(skipAll.invocations.get() > 0, "skip-all handler must fire");
        assertTrue(skipped < keptAll,
            "kernel must honor the engine's skip verdict; "
                + "skipped=" + skipped + " keptAll=" + keptAll);
    }

    /** Keep-everything handler; records every invocation. */
    private static final class RecordingHandler implements OpaqueEvalHandler {
        final AtomicInteger invocations = new AtomicInteger();
        final List<EvalMode> modes = new CopyOnWriteArrayList<>();

        EvalMode modeAt(int idx) { return modes.get(idx); }

        @Override
        public BitVector evaluate(
                VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator) {
            modes.add(mode);
            invocations.incrementAndGet();
            return constantBitVector(args.getRowCount(), /* keep = */ 1, allocator);
        }
    }

    /** Skip-everything handler; verifies kernel honors a false verdict. */
    private static final class SkipAllHandler implements OpaqueEvalHandler {
        final AtomicInteger invocations = new AtomicInteger();

        @Override
        public BitVector evaluate(
                VectorSchemaRoot args, EvalMode mode, boolean inverted, BufferAllocator allocator) {
            invocations.incrementAndGet();
            return constantBitVector(args.getRowCount(), /* keep = */ 0, allocator);
        }
    }

    private static BitVector constantBitVector(int rows, int value, BufferAllocator allocator) {
        BitVector v = new BitVector("verdicts", allocator);
        v.allocateNew(rows);
        for (int i = 0; i < rows; i++) {
            v.set(i, value);
        }
        v.setValueCount(rows);
        return v;
    }

    /**
     * Build a scan against the concrete {@link JnrSnapshot} so
     * we can reach the visitor overload of
     * {@link ScanBuilder#withFilter}. Engines normally
     * construct their visitor via the public dropin {@code withFilter(Predicate)}
     * overload; this test bypasses that to exercise the eval-context wire.
     */
    private static int countScanFiles(String tablePath, Predicate filter, OpaqueEvalContext ctx) {
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot dropinSnapshot = TableManager.loadSnapshot(engine, tablePath);
             ScanBuilder nativeSb =
                 (ScanBuilder) ((JnrSnapshot) Snapshots.unwrap(dropinSnapshot)).getScanBuilder()) {
            if (filter != null) {
                KernelExpressionVisitor visitor = ctx == null
                    ? KernelExpressionVisitor.permissive()
                    : KernelExpressionVisitor.withEvalContext(ctx);
                nativeSb.withFilter(filter, visitor);
            }
            try (Scan scan = nativeSb.build();
                 CloseableIterator<FilteredColumnarBatch> batches = scan.getScanFiles(engine)) {
                int count = 0;
                while (batches.hasNext()) {
                    FilteredColumnarBatch batch = batches.next();
                    ColumnarBatch data = batch.getData();
                    Optional<ColumnVector> sv = batch.getSelectionVector();
                    for (int i = 0; i < data.getSize(); i++) {
                        if (sv.isEmpty() || sv.get().getBoolean(i)) {
                            count++;
                        }
                    }
                }
                return count;
            } catch (java.io.IOException e) {
                throw new RuntimeException("draining scan files failed", e);
            }
        }
    }
}
