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
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;

import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Callable;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.CyclicBarrier;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.fail;

/**
 * JNR-only concurrency probe modeling AQE's PlanAdaptiveSubqueries path, where a
 * subquery scan is compiled on a separate thread while the outer scan drives the
 * same table. Both share ONE materialized engine handle (as the connector's
 * DeltaV2Table.kernelEngine is materialized once per table and threaded into
 * every JnrScan). This exercises whether concurrent getScanState/getScanFiles on
 * that shared engine handle is safe.
 */
@JnrOnly
class JnrConcurrentScanPlanningTest {

    private static final String PARTITIONED_PATH =
        TestResourceUtil.getResourcePath(
            JnrConcurrentScanPlanningTest.class, "/basic_partitioned/delta");

    /** Drain a scan-files iterator fully; return the number of AddFile rows seen. */
    private static int drain(Scan scan, Engine engine) throws Exception {
        int rows = 0;
        try (CloseableIterator<FilteredColumnarBatch> batches = scan.getScanFiles(engine)) {
            while (batches.hasNext()) {
                FilteredColumnarBatch batch = batches.next();
                try (CloseableIterator<Row> it = batch.getRows()) {
                    while (it.hasNext()) {
                        it.next();
                        rows++;
                    }
                }
            }
        }
        return rows;
    }

    /**
     * One shared engine (as in the connector), many concurrent scans each doing
     * getScanState + getScanFiles, mirroring subquery-compile racing outer planning.
     */
    @Test
    void concurrentScanPlanningOnSharedEngine() throws Exception {
        Engine engine = DefaultEngine.create(PARTITIONED_PATH);
        Snapshot snapshot = TableManager.loadSnapshot(engine, PARTITIONED_PATH);

        final int threads = 8;
        final int iterationsPerThread = 25;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CyclicBarrier startLine = new CyclicBarrier(threads);
        AtomicInteger sharedRowExpectation = new AtomicInteger(-1);

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            tasks.add(() -> {
                startLine.await();
                for (int i = 0; i < iterationsPerThread; i++) {
                    // Fresh scan per iteration, but all share the same engine handle.
                    Scan scan = snapshot.getScanBuilder().build();
                    // getScanState reads schema via FFI schema-walk upcalls (the
                    // subquery-compile path calls this for tableRoot/scanState).
                    Row state = scan.getScanState(engine);
                    if (state == null) {
                        throw new IllegalStateException("null scan state");
                    }
                    int rows = drain(scan, engine);
                    sharedRowExpectation.compareAndSet(-1, rows);
                    assertEquals(sharedRowExpectation.get(), rows,
                        "row count diverged under concurrency");
                }
                return null;
            });
        }

        collect(pool.invokeAll(tasks), pool, "shared engine, fresh scans");
    }

    /**
     * One shared SCAN (hence shared scanHandle + shared Arrow rootAllocator),
     * driven by many threads. Models copy()/withPrunedColumns sharing a single
     * kernelScan across DeltaV2Scan instances that plan on different threads
     * (outer plan thread vs. AQE subquery-compile thread).
     */
    @Test
    void concurrentDriveOfSharedScan() throws Exception {
        Engine engine = DefaultEngine.create(PARTITIONED_PATH);
        Snapshot snapshot = TableManager.loadSnapshot(engine, PARTITIONED_PATH);
        Scan sharedScan = snapshot.getScanBuilder().build();

        final int threads = 8;
        final int iterationsPerThread = 25;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CyclicBarrier startLine = new CyclicBarrier(threads);
        AtomicInteger expected = new AtomicInteger(-1);

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            tasks.add(() -> {
                startLine.await();
                for (int i = 0; i < iterationsPerThread; i++) {
                    Row state = sharedScan.getScanState(engine);
                    if (state == null) {
                        throw new IllegalStateException("null scan state");
                    }
                    int rows = drain(sharedScan, engine);
                    expected.compareAndSet(-1, rows);
                    assertEquals(expected.get(), rows,
                        "row count diverged under concurrency");
                }
                return null;
            });
        }
        collect(pool.invokeAll(tasks), pool, "shared scan, concurrent drive");
    }

    /**
     * Decisive probe: DISTINCT scan per thread (no shared scanHandle/allocator), but a tight
     * schema-walk-only loop maximizing concurrent JNR closure allocation. If this fails, the
     * cause is the JNR closure pool, not shared JnrScan mutable state.
     */
    @Test
    void concurrentSchemaWalkDistinctScans() throws Exception {
        Engine engine = DefaultEngine.create(PARTITIONED_PATH);
        Snapshot snapshot = TableManager.loadSnapshot(engine, PARTITIONED_PATH);

        final int threads = 8;
        final int iterationsPerThread = 400;
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CyclicBarrier startLine = new CyclicBarrier(threads);

        List<Callable<Void>> tasks = new ArrayList<>();
        for (int t = 0; t < threads; t++) {
            // Each thread owns its own scan -> its own scanHandle + rootAllocator.
            Scan ownScan = snapshot.getScanBuilder().build();
            tasks.add(() -> {
                startLine.await();
                for (int i = 0; i < iterationsPerThread; i++) {
                    // getScanState drives walkSchema (logical + physical) => closure allocation.
                    if (ownScan.getScanState(engine) == null) {
                        throw new IllegalStateException("null scan state");
                    }
                }
                return null;
            });
        }
        collect(pool.invokeAll(tasks), pool, "distinct scans, tight schema-walk loop");
    }

    private static void collect(List<Future<Void>> futures, ExecutorService pool, String label)
            throws Exception {
        pool.shutdown();
        List<Throwable> failures = new ArrayList<>();
        for (Future<Void> f : futures) {
            try {
                f.get();
            } catch (Exception e) {
                failures.add(e.getCause() != null ? e.getCause() : e);
            }
        }
        if (!failures.isEmpty()) {
            StringBuilder sb = new StringBuilder(
                "Concurrent JNR planning [" + label + "] failed with "
                    + failures.size() + " error(s):\n");
            for (Throwable th : failures) {
                java.io.StringWriter sw = new java.io.StringWriter();
                th.printStackTrace(new java.io.PrintWriter(sw));
                sb.append("=== ").append(th).append(" ===\n").append(sw).append('\n');
            }
            fail(sb.toString());
        }
    }
}
