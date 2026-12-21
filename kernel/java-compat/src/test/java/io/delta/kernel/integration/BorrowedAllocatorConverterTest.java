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

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.kernel.internal.ffi.jnr.JnrTransaction;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.internal.write.ActionRowConverter;
import io.delta.kernel.internal.write.RemoveActionConverter;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.nativeapi.plans.FileIOPlanExecutor;
import io.delta.kernel.nativeapi.plans.PlanBasedEngine;
import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;
import io.delta.unified_kernel.UnifiedKernelNativeMemory;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.SyntheticFiles;
import io.delta.kernel.util.TestResourceUtil;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultJsonHandler;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultParquetHandler;
import kerneljvm.io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO;
import org.apache.arrow.memory.AllocationListener;
import org.apache.arrow.memory.RootAllocator;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

class BorrowedAllocatorConverterTest {
    @Test
    @SuppressWarnings("unchecked")
    void addExportLivesUntilReleased() {
        long baseline = UnifiedKernelNativeMemory.getCurrentArrowBytes();
        try (RootAllocator allocator = new RootAllocator()) {
            try (ArrowFFIData data = ActionRowConverter.buildArrowBatch(
                    new String[]{"part.parquet"}, new long[]{1}, new long[]{2},
                    new Map[]{Map.of()}, new Long[]{1L}, allocator)) {
                assertTrue(allocator.getAllocatedMemory() > 0);
                assertEquals(allocator.getAllocatedMemory(),
                    UnifiedKernelNativeMemory.getCurrentArrowBytes(allocator));
                assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
            }
            assertEquals(0, allocator.getAllocatedMemory());
            assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
            try (var buffer = allocator.buffer(8)) {
                assertTrue(buffer.capacity() >= 8);
            }
        }
    }

    @JnrOnly
    @Test
    void transactionStagesAddsAndRemovesUsingBorrowedAllocator(@TempDir Path tempDir)
            throws IOException {
        long baseline = UnifiedKernelNativeMemory.getCurrentArrowBytes();
        String fixture = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        String table = FixtureSeeder.copyDirectory(fixture, tempDir.resolve("table"));
        String removed = "part-00000-c9f44819-b06d-45dd-b33d-ae9aa1b96909-c000.snappy.parquet";
        String added = "part-borrowed.parquet";
        AtomicInteger allocations = new AtomicInteger();
        AllocationListener listener = new AllocationListener() {
            @Override public void onAllocation(long size) { allocations.incrementAndGet(); }
        };
        var conf = new Configuration();
        var fileIO = new HadoopFileIO(conf);
        try (RootAllocator borrowed = new RootAllocator(listener, Long.MAX_VALUE);
             var allocators = AllocatorSet.under(borrowed, "write-test")) {
            var executor = new FileIOPlanExecutor(
                JsonHandler.wrap(new DefaultJsonHandler(fileIO)),
                ParquetHandler.wrap(new DefaultParquetHandler(fileIO)),
                FileIO.wrap(fileIO), allocators);
            try (Engine engine = PlanBasedEngine.createDefault(executor, conf);
                 Snapshot snapshot = TableManager.loadSnapshot(engine, table);
                 Transaction txn = snapshot.buildUpdateTableTransaction("test", Operation.WRITE)
                     .build(engine)) {
                assertInstanceOf(JnrTransaction.class, txn);
                allocations.set(0);
                txn.addFiles(engine, List.of(SyntheticFiles.withNumRecords(added, 100, 5)));
                assertTrue(allocations.get() > 0);
                allocations.set(0);
                Row remove = removeAction(removed);
                try (var result = txn.commit(
                        engine, CloseableIterable.fromCollection(List.of(remove)))) {
                    assertEquals(snapshot.getVersion() + 1, result.getVersion());
                    assertTrue(allocations.get() > 0);
                }
            }
            assertTrue(borrowed.getPeakMemoryAllocation() > 0);
            assertEquals(0, borrowed.getAllocatedMemory());
            assertTrue(allocators.javaAllocator().getChildAllocators().isEmpty());
            assertTrue(allocators.foreignAllocator().getChildAllocators().isEmpty());
            assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
            String log = Files.readString(
                Path.of(table, "_delta_log", "00000000000000000002.json"));
            assertTrue(log.contains("\"add\""));
            assertTrue(log.contains(added));
            assertTrue(log.contains("\"remove\""));
            assertTrue(log.contains(removed));
        }
    }

    private static Row removeAction(String path) {
        var schema = (kerneljvm.io.delta.kernel.types.StructType)
            kerneljvm.io.delta.kernel.internal.actions.SingleAction.FULL_SCHEMA
                .at(kerneljvm.io.delta.kernel.internal.actions.SingleAction.REMOVE_FILE_ORDINAL)
                .getDataType();
        var row = new kerneljvm.io.delta.kernel.internal.data.GenericRow(
            schema, Map.of(schema.indexOf("path"), path, schema.indexOf("size"), 996L));
        return SingleAction.createRemoveFileSingleAction(RowAdapter.wrap(row));
    }

    @Test
    void removeExportLivesUntilReleased() {
        long baseline = UnifiedKernelNativeMemory.getCurrentArrowBytes();
        try (RootAllocator allocator = new RootAllocator()) {
            var remove = RemoveActionConverter.RemoveFile.of(
                "part.parquet", 1, 2, null, Map.of());
            try (ArrowFFIData data =
                    RemoveActionConverter.buildArrowBatch(List.of(remove), allocator)) {
                assertTrue(allocator.getAllocatedMemory() > 0);
                assertEquals(allocator.getAllocatedMemory(),
                    UnifiedKernelNativeMemory.getCurrentArrowBytes(allocator));
                assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
            }
            assertEquals(0, allocator.getAllocatedMemory());
            assertEquals(baseline, UnifiedKernelNativeMemory.getCurrentArrowBytes());
            try (var buffer = allocator.buffer(8)) {
                assertTrue(buffer.capacity() >= 8);
            }
        }
    }
}
