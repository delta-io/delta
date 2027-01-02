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

package io.delta.kernel.nativeapi.plans;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.List;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;

import io.delta.unified_kernel.AllocatorSet;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanParquetNode;
import io.delta.kernel.proto.schema.Schema;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.StructVector;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultParquetHandler;
import kerneljvm.io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static io.delta.kernel.util.TestColumnarBatches.decoded;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class GroupedParquetCompatTest {
    @TempDir Path tempDir;
    @Test
    void handlerReceivesGroupAndStreamsSourceTaggedBatches() throws Exception {
        var calls = new AtomicInteger();
        var pulls = new AtomicInteger();
        var closes = new AtomicInteger();
        // Supply decoded batches to inspect grouping and lazy handoff at the handler boundary.
        ParquetHandler handler = new ParquetHandler() {
            @Override
            public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                calls.incrementAndGet();
                List<FileStatus> inputs = List.of(files.next(), files.next());
                assertFalse(files.hasNext());
                return new CloseableIterator<>() {
                    private int index;
                    @Override public boolean hasNext() { return index < inputs.size(); }
                    @Override public FileReadResult next() {
                        if (!hasNext()) throw new NoSuchElementException();
                        pulls.incrementAndGet();
                        int value = index++;
                        return new FileReadResult(decoded(schema, new Object[] {value}),
                            inputs.get(value).getPath());
                    }
                    @Override public void close() { closes.incrementAndGet(); }
                };
            }
        };
        var value = field("value", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER);
        var source = field("source", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING)
            .toBuilder().putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString("_file").build()).build();
        var schema = Schema.StructType.newBuilder().addFields(value).addFields(source).build();
        var first = scanFile("file:///table/a%20b.parquet");
        var second = scanFile("file:///table/c.parquet");
        var scan = ScanParquetNode.newBuilder().setSchema(schema).addFiles(first).addFiles(second);
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanParquet(scan))).build();
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(plan)) {
                assertEquals(0, calls.get());
                assertTrue(batches.hasNext());
                assertEquals(1, calls.get());
                assertEquals(0, pulls.get());
                try (var batch = batches.next()) {
                    assertEquals(0, ((IntVector) batch.getVector(0)).get(0));
                    assertEquals(first.getMeta().getLocation(),
                        ((VarCharVector) batch.getVector(1)).getObject(0).toString());
                }
                assertEquals(1, pulls.get());
                try (var batch = batches.next()) {
                    assertEquals(1, ((IntVector) batch.getVector(0)).get(0));
                    assertEquals(second.getMeta().getLocation(),
                        ((VarCharVector) batch.getVector(1)).getObject(0).toString());
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void groupedHandlerCanStartBothReadsBeforeReturningFirstBatch() throws Exception {
        var workers = Executors.newFixedThreadPool(2);
        var secondStarted = new CountDownLatch(1);
        var releaseSecond = new CountDownLatch(1);
        var secondFuture = new AtomicReference<Future<FileReadResult>>();
        var closes = new AtomicInteger();
        // Simulate a parallel handler to observe dispatch without relying on storage timing.
        ParquetHandler handler = new ParquetHandler() {
            @Override
            public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                FileStatus first = files.next();
                FileStatus second = files.next();
                assertFalse(files.hasNext());
                Future<FileReadResult> a = workers.submit(() -> {
                    if (!secondStarted.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("second read did not start");
                    }
                    return new FileReadResult(decoded(schema, new Object[] {1}), first.getPath());
                });
                Future<FileReadResult> b = workers.submit(() -> {
                    secondStarted.countDown();
                    if (!releaseSecond.await(5, TimeUnit.SECONDS)) {
                        throw new IllegalStateException("second read was not released");
                    }
                    return new FileReadResult(decoded(schema, new Object[] {2}), second.getPath());
                });
                secondFuture.set(b);
                return new CloseableIterator<>() {
                    private int index;
                    @Override public boolean hasNext() { return index < 2; }
                    @Override public FileReadResult next() {
                        if (!hasNext()) throw new NoSuchElementException();
                        try {
                            return (index++ == 0 ? a : b).get(5, TimeUnit.SECONDS);
                        } catch (Exception e) {
                            throw new IllegalStateException(e);
                        }
                    }
                    @Override public void close() {
                        closes.incrementAndGet();
                        a.cancel(true);
                        b.cancel(true);
                    }
                };
            }
        };
        var schema = Schema.StructType.newBuilder().addFields(
            field("value", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER)).build();
        var scan = ScanParquetNode.newBuilder().setSchema(schema)
            .addFiles(scanFile("file:///table/a.parquet"))
            .addFiles(scanFile("file:///table/b.parquet"));
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanParquet(scan))).build();
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(plan)) {
                try (var first = batches.next()) {
                    assertEquals(1, ((IntVector) first.getVector(0)).get(0));
                    assertFalse(secondFuture.get().isDone());
                }
                releaseSecond.countDown();
                try (var second = batches.next()) {
                    assertEquals(2, ((IntVector) second.getVector(0)).get(0));
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        } finally {
            releaseSecond.countDown();
            workers.shutdownNow();
            assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void originalConstructorReadsOneFilePerHandlerCall() throws Exception {
        var calls = new AtomicInteger();
        // A synthetic reader verifies the compatibility constructor's per-file handoff.
        ParquetHandler handler = new ParquetHandler() {
            @Override
            public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                int value = calls.incrementAndGet();
                String path = files.next().getPath();
                assertFalse(files.hasNext());
                return io.delta.kernel.nativeapi.CloseableIterator.fromList(
                    List.of(new FileReadResult(decoded(schema, new Object[] {value}), path)));
            }
        };
        var schema = Schema.StructType.newBuilder().addFields(
            field("value", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER)).build();
        var scan = ScanParquetNode.newBuilder().setSchema(schema)
            .addFiles(scanFile("file:///table/a.parquet"))
            .addFiles(scanFile("file:///table/b.parquet"));
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanParquet(scan))).build();
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(plan)) {
                try (var first = batches.next()) {
                    assertEquals(1, ((IntVector) first.getVector(0)).get(0));
                }
                assertEquals(1, calls.get());
                try (var second = batches.next()) {
                    assertEquals(2, ((IntVector) second.getVector(0)).get(0));
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(2, calls.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void duplicatePathsWithDifferentMetadataUseSingletonReads() throws Exception {
        var calls = new AtomicInteger();
        // Capture the actual file metadata supplied to the handler for each invocation.
        ParquetHandler handler = new ParquetHandler() {
            @Override public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                int value = calls.incrementAndGet();
                FileStatus file = files.next();
                assertEquals(value, file.getSize());
                assertFalse(files.hasNext());
                return io.delta.kernel.nativeapi.CloseableIterator.fromList(
                    List.of(new FileReadResult(
                        decoded(schema, new Object[] {value}), file.getPath())));
            }
        };
        var first = ScanFile.newBuilder().setMeta(FileMeta.newBuilder()
            .setLocation("file:///table/repeated.parquet").setSize(1)).build();
        var second = first.toBuilder().setMeta(first.getMeta().toBuilder().setSize(2)).build();
        try (var fs = localFs(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(valuePlan(first, second))) {
                for (int expected = 1; expected <= 2; expected++) {
                    try (var batch = batches.next()) {
                        assertEquals(expected, ((IntVector) batch.getVector(0)).get(0));
                    }
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(2, calls.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void unknownPathFailsAndClosesHandler() throws Exception {
        var closes = new AtomicInteger();
        // Return a foreign path to exercise provenance validation before Arrow conversion.
        ParquetHandler handler = new ParquetHandler() {
            @Override public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                return tracked(List.of(new FileReadResult(decoded(schema, new Object[] {1}),
                    "file:/table/foreign.parquet")), closes);
            }
        };
        try (var fs = localFs(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(
                    valuePlan(scanFile("file:///table/a.parquet")))) {
                var failure = assertThrows(IllegalStateException.class, batches::next);
                assertEquals("Parquet reader returned an unknown file", failure.getMessage());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void repeatedBatchesPreserveSourcesAndCloseEarly() throws Exception {
        var closes = new AtomicInteger();
        var pulls = new AtomicInteger();
        // Return two batches per file to test provenance and early resource release.
        ParquetHandler handler = new ParquetHandler() {
            @Override public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                var first = files.next().getPath();
                var second = files.next().getPath();
                return new CloseableIterator<>() {
                    private int index;
                    @Override public boolean hasNext() { return index < 4; }
                    @Override public FileReadResult next() {
                        int current = index++;
                        pulls.incrementAndGet();
                        return new FileReadResult(decoded(schema, new Object[] {current}),
                            current < 2 ? first : second);
                    }
                    @Override public void close() { closes.incrementAndGet(); }
                };
            }
        };
        var first = scanFile("file:///table/a.parquet");
        var second = scanFile("file:///table/b.parquet");
        try (var fs = localFs(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(valueAndPathPlan(first, second))) {
                for (int index = 0; index < 4; index++) {
                    try (var batch = batches.next()) {
                        assertEquals(index, ((IntVector) batch.getVector("value")).get(0));
                        assertEquals((index < 2 ? first : second).getMeta().getLocation(),
                            ((VarCharVector) batch.getVector("source")).getObject(0).toString());
                    }
                }
                assertFalse(batches.hasNext());
            }
            try (var batches = executor.executeQuery(valueAndPathPlan(first, second))) {
                try (var batch = batches.next()) {
                    assertEquals(0, ((IntVector) batch.getVector("value")).get(0));
                }
            }
            assertEquals(5, pulls.get());
            assertEquals(2, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void handlerFailurePreservesSuppressedCloseFailure() throws Exception {
        var closes = new AtomicInteger();
        var readFailure = new IllegalStateException("read failed");
        var closeFailure = new IOException("close failed");
        // Inject both failures to check error and cleanup propagation across the adapter.
        ParquetHandler handler = new ParquetHandler() {
            @Override public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files, StructType schema,
                    Optional<Predicate> predicate) {
                return new CloseableIterator<>() {
                    @Override public boolean hasNext() { return true; }
                    @Override public FileReadResult next() { throw readFailure; }
                    @Override public void close() throws IOException {
                        closes.incrementAndGet();
                        throw closeFailure;
                    }
                };
            }
        };
        try (var fs = localFs(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            try (var batches = executor.executeQuery(
                    valuePlan(scanFile("file:///table/a.parquet")))) {
                var failure = assertThrows(IllegalStateException.class, batches::next);
                assertSame(readFailure, failure);
                assertEquals(1, failure.getSuppressed().length);
                assertSame(closeFailure,
                    ((UncheckedIOException) failure.getSuppressed()[0]).getCause());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void realCheckpointReaderPreservesFilePathsIncludingSpaces() throws Exception {
        String fixture = TestResourceUtil.getResourcePath(getClass(),
            "/extra-struct-stats/_delta_log/00000000000000000000.checkpoint.parquet");
        Path first = Files.copy(Path.of(fixture), tempDir.resolve("first file.parquet"));
        Path second = Files.copy(Path.of(fixture), tempDir.resolve("second.parquet"));
        var conf = new Configuration();
        try (var fs = localFs(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var handler = ParquetHandler.wrap(new DefaultParquetHandler(new HadoopFileIO(conf)));
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            var file1 = ScanFile.newBuilder()
                .setMeta(executor.headFile(first.toUri().toString())).build();
            var file2 = ScanFile.newBuilder()
                .setMeta(executor.headFile(second.toUri().toString())).build();
            var foundPaths = new HashMap<String, Integer>();
            try (var batches = executor.executeQuery(checkpointAndPathPlan(file1, file2))) {
                while (batches.hasNext()) {
                    try (var batch = batches.next()) {
                        var add = (StructVector) batch.getVector("add");
                        for (int row = 0; row < batch.getRowCount(); row++) {
                            if (!add.isNull(row) && add.getChild("path").getObject(row) != null) {
                                String source = batch.getVector("source").getObject(row).toString();
                                foundPaths.merge(source, 1, Integer::sum);
                            }
                        }
                    }
                }
            }
            assertEquals(2, foundPaths.size());
            assertTrue(foundPaths.containsKey(file1.getMeta().getLocation()));
            assertTrue(foundPaths.containsKey(file2.getMeta().getLocation()));
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static CloseableIterator<FileReadResult> tracked(
            List<FileReadResult> values, AtomicInteger closes) {
        var iter = values.iterator();
        return new CloseableIterator<>() {
            @Override public boolean hasNext() { return iter.hasNext(); }
            @Override public FileReadResult next() { return iter.next(); }
            @Override public void close() { closes.incrementAndGet(); }
        };
    }

    private static RawLocalFileSystem localFs() throws IOException {
        var fs = new RawLocalFileSystem();
        fs.initialize(URI.create("file:///"), new Configuration());
        return fs;
    }

    private static Plan valuePlan(ScanFile... files) {
        var schema = Schema.StructType.newBuilder().addFields(
            field("value", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER)).build();
        return scanPlan(schema, files);
    }

    private static Plan valueAndPathPlan(ScanFile... files) {
        return scanPlan(Schema.StructType.newBuilder().addFields(
            field("value", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER))
            .addFields(sourceField()).build(), files);
    }

    private static Plan checkpointAndPathPlan(ScanFile... files) {
        var add = Schema.StructField.newBuilder().setName("add").setNullable(true)
            .setDataType(Schema.DataType.newBuilder().setStruct(Schema.StructType.newBuilder()
                .addFields(field("path",
                    Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING))));
        return scanPlan(Schema.StructType.newBuilder().addFields(add)
            .addFields(sourceField()).build(), files);
    }

    private static Schema.StructField sourceField() {
        return field("source", Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING)
            .toBuilder().putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString("_file").build()).build();
    }

    private static Plan scanPlan(Schema.StructType schema, ScanFile... files) {
        var scan = ScanParquetNode.newBuilder().setSchema(schema).addAllFiles(List.of(files));
        return Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanParquet(scan))).build();
    }

    private static ScanFile scanFile(String path) {
        return ScanFile.newBuilder().setMeta(FileMeta.newBuilder().setLocation(path)).build();
    }

    private static Schema.StructField field(String name, Schema.SimplePrimitiveType type) {
        return Schema.StructField.newBuilder().setName(name).setNullable(true)
            .setDataType(Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
                .setSimple(type))).build();
    }
}
