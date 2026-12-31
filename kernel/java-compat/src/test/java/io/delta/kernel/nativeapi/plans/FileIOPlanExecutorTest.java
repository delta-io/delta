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

import java.io.ByteArrayOutputStream;
import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;

import io.delta.kernel.internal.ffi.jnr.JnrEngine;
import io.delta.kernel.internal.ffi.jnr.JnrPlanBasedEngine;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.unified_kernel.engine.PlanExecutorCapabilities;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.defaults.engine.fileio.InputFile;
import io.delta.kernel.defaults.engine.fileio.SeekableInputStream;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanJsonNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanParquetNode;
import io.delta.kernel.proto.schema.Schema;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultJsonHandler;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultParquetHandler;
import kerneljvm.io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static io.delta.kernel.util.TestColumnarBatches.decoded;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileIOPlanExecutorTest {
    @TempDir Path tempDir;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void endToEndSnapshotAndScanThroughWrappedFileIO(boolean orderedParquet) throws Exception {
        String table = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        var conf = new Configuration();
        var rawFileIO = new HadoopFileIO(conf);
        var wrapped = FileIO.wrap(rawFileIO);
        var listCalls = new AtomicInteger();
        FileIO trackingFileIO = new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) throws IOException {
                listCalls.incrementAndGet();
                return wrapped.listFrom(filePath);
            }

            @Override
            public FileStatus getFileStatus(String path) throws IOException {
                return wrapped.getFileStatus(path);
            }

            @Override
            public String resolvePath(String path) throws IOException {
                return wrapped.resolvePath(path);
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                return wrapped.newInputFile(path, fileSize);
            }
        };

        try (var allocator = new RootAllocator();
             var allocators = AllocatorSet.under(allocator, "file-io")) {
            var jsonHandler = JsonHandler.wrap(new DefaultJsonHandler(rawFileIO));
            var parquetHandler = ParquetHandler.wrap(new DefaultParquetHandler(rawFileIO));
            var executor = orderedParquet
                ? FileIOPlanExecutor.withOrderedParquetReads(
                    jsonHandler, parquetHandler, trackingFileIO, allocators)
                : new FileIOPlanExecutor(
                    jsonHandler, parquetHandler, trackingFileIO, allocators);
            assertEquals(PlanExecutorCapabilities.IoOnly, executor.capabilities());
            assertSame(allocators, executor.getAllocators().orElseThrow());

            try (var engine = PlanBasedEngine.createReadOnly(executor)) {
                var snapshot = TableManager.loadSnapshot(table).build(engine);
                assertEquals(1, snapshot.getVersion());
                assertEquals(List.of("letter", "number", "a_float"),
                    snapshot.getSchema().fieldNames());
                var scan = snapshot.getScanBuilder().build();
                int fileCount = 0;
                try (var scanFiles = scan.getScanFiles(engine)) {
                    while (scanFiles.hasNext()) {
                        var batch = scanFiles.next();
                        var selected = batch.getSelectionVector();
                        for (int row = 0; row < batch.getData().getSize(); row++) {
                            if (selected.isEmpty() || selected.get().getBoolean(row)) {
                                fileCount++;
                            }
                        }
                    }
                }
                assertEquals(2, fileCount);
                assertTrue(listCalls.get() > 0, "expected listFrom to be called on FileIO");
            }
            try (var second = PlanBasedEngine.createReadOnly(executor)) {
                assertSame(allocators, ((JnrEngine) second).getAllocators());
                var snapshot = TableManager.loadSnapshot(table).build(second);
                assertEquals(1, snapshot.getVersion(),
                    "Closing the first engine must leave its shared executor set usable");
            }
            assertEquals(0, allocator.getAllocatedMemory());
            assertTrue(allocators.javaAllocator().getChildAllocators().isEmpty());
            assertTrue(allocators.foreignAllocator().getChildAllocators().isEmpty());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void engineBorrowsSelectedExecutorAllocators(boolean alternateRoot) throws Exception {
        String table = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        var fileIO = new HadoopFileIO(new Configuration());
        try (var executorAllocator = new RootAllocator();
             var otherAllocator = new RootAllocator();
             var selected = AllocatorSet.under(
                 alternateRoot ? otherAllocator : executorAllocator, "file-io")) {
            var executor = new FileIOPlanExecutor(
                JsonHandler.wrap(new DefaultJsonHandler(fileIO)),
                ParquetHandler.wrap(new DefaultParquetHandler(fileIO)),
                FileIO.wrap(fileIO), selected);
            var expected = alternateRoot ? otherAllocator : executorAllocator;
            try (var engine = PlanBasedEngine.createReadOnly(executor)) {
                var snapshot = TableManager.loadSnapshot(table).build(engine);
                assertSame(selected, ((JnrEngine) engine).getAllocators());
                var scan = snapshot.getScanBuilder().build();
                try (var files = scan.getScanFiles(engine)) {
                    assertTrue(files.hasNext());
                    files.next();
                }
                assertTrue(expected.getPeakMemoryAllocation() > 0);
            }
            assertEquals(0, executorAllocator.getAllocatedMemory());
            assertEquals(0, otherAllocator.getAllocatedMemory());
            assertTrue(selected.javaAllocator().getChildAllocators().isEmpty());
            assertTrue(selected.foreignAllocator().getChildAllocators().isEmpty());
            try (var buffer = selected.javaAllocator().buffer(8)) {
                assertTrue(buffer.capacity() >= 8);
            }
        }
    }

    @Test
    void endToEndMultiBatchFileListingAcrossFfi() throws Exception {
        String table = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        var rawFileIO = new HadoopFileIO(new Configuration());
        var wrapped = FileIO.wrap(rawFileIO);
        int fillerCount = 12_000;
        String padding = "x".repeat(64);
        var totalYielded = new AtomicInteger();
        var maxListingPathBytes = new AtomicLong();
        var crossedBatchBoundary = new AtomicInteger();
        FileIO largeListingFileIO = new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) throws IOException {
                int slash = filePath.lastIndexOf('/');
                String logDir = filePath.substring(0, slash + 1);
                var real = wrapped.listFrom(filePath);
                return new CloseableIterator<>() {
                    private int fillersYielded;
                    private int pulls;
                    private long pathBytes;

                    @Override
                    public boolean hasNext() {
                        return fillersYielded < fillerCount || real.hasNext();
                    }

                    @Override
                    public FileStatus next() {
                        FileStatus result;
                        if (fillersYielded < fillerCount) {
                            result = FileStatus.of(logDir + String.format(
                                "00000000000000000000.filler-%05d", fillersYielded++) + padding,
                                1L, 1L);
                        } else {
                            result = real.next();
                        }
                        totalYielded.incrementAndGet();
                        pathBytes += result.getPath().getBytes(StandardCharsets.UTF_8).length;
                        maxListingPathBytes.accumulateAndGet(pathBytes, Math::max);
                        if (++pulls == 1001) crossedBatchBoundary.incrementAndGet();
                        return result;
                    }

                    @Override
                    public void close() throws IOException {
                        real.close();
                    }
                };
            }

            @Override
            public FileStatus getFileStatus(String path) throws IOException {
                return wrapped.getFileStatus(path);
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                return wrapped.newInputFile(path, fileSize);
            }
        };

        // Isolate listing exports from the executor's JSON batch allocations.
        try (var allocator = new RootAllocator(1024 * 1024);
             var executorAllocator = new RootAllocator();
             var listingAllocators = AllocatorSet.under(allocator, "listing");
             var executorAllocators = AllocatorSet.under(executorAllocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                JsonHandler.wrap(new DefaultJsonHandler(rawFileIO)),
                ParquetHandler.wrap(new DefaultParquetHandler(rawFileIO)),
                largeListingFileIO,
                executorAllocators);
            try (var engine = JnrPlanBasedEngine.createWithoutFallbackWithAllocators(
                    executor, listingAllocators)) {
                var snapshot = TableManager.loadSnapshot(table).build(engine);
                assertEquals(1, snapshot.getVersion());
                assertTrue(totalYielded.get() > fillerCount);
                assertTrue(crossedBatchBoundary.get() > 0);
                // The full listing's path bytes exceed the limit, so an unchunked export would OOM.
                assertTrue(maxListingPathBytes.get() > allocator.getLimit());
                assertTrue(allocator.getPeakMemoryAllocation() > 0);
            }
            assertEquals(0, allocator.getAllocatedMemory());
            assertEquals(0, executorAllocator.getAllocatedMemory());
        }
    }

    @Test
    void endToEndCheckpointTableWithOrderedParquetReads() throws Exception {
        String table = TestResourceUtil.getResourcePath(getClass(), "/extra-struct-stats");
        var conf = new Configuration();
        var rawFileIO = new HadoopFileIO(conf);
        var listCalls = new AtomicInteger();
        var checkpointFooterOpens = new AtomicInteger();
        var wrapped = FileIO.wrap(rawFileIO);
        FileIO trackingFileIO = new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) throws IOException {
                listCalls.incrementAndGet();
                return wrapped.listFrom(filePath);
            }

            @Override
            public FileStatus getFileStatus(String path) throws IOException {
                return wrapped.getFileStatus(path);
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                if (path.endsWith(".checkpoint.parquet")) {
                    checkpointFooterOpens.incrementAndGet();
                }
                return wrapped.newInputFile(path, fileSize);
            }
        };

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                JsonHandler.wrap(new DefaultJsonHandler(rawFileIO)),
                ParquetHandler.wrap(new DefaultParquetHandler(rawFileIO)),
                trackingFileIO,
                kernelAllocators);
            try (var engine = PlanBasedEngine.createReadOnly(executor)) {
                var snapshot = TableManager.loadSnapshot(table).build(engine);
                assertEquals(0, snapshot.getVersion());
                assertTrue(snapshot.getSchema().fieldNames().contains("cs_net_profit"));
                var scan = snapshot.getScanBuilder().build();
                int fileCount = 0;
                try (var scanFiles = scan.getScanFiles(engine)) {
                    while (scanFiles.hasNext()) {
                        var batch = scanFiles.next();
                        var selected = batch.getSelectionVector();
                        for (int row = 0; row < batch.getData().getSize(); row++) {
                            if (selected.isEmpty() || selected.get().getBoolean(row)) {
                                fileCount++;
                            }
                        }
                    }
                }
                assertEquals(3, fileCount);
                assertTrue(listCalls.get() > 0);
                assertTrue(checkpointFooterOpens.get() > 0,
                    "expected checkpoint footer read to go through FileIO.newInputFile");
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void wrapHandlesNullDelegates() {
        assertNull(FileIO.wrap(null));
        assertNull(InputFile.wrap(null));
        assertNull(SeekableInputStream.wrap(null));
    }

    @Test
    void listFilesClosesUnderlyingIteratorOnExhaustionEarlyCloseAndFailure() throws Exception {
        var closedOnExhaustion = new AtomicBoolean();
        var closedOnEarlyClose = new AtomicBoolean();
        var closedOnFailure = new AtomicBoolean();
        var boom = new RuntimeException("boom");

        var mode = new AtomicInteger();
        FileIO fileIO = new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) {
                int currentMode = mode.get();
                if (currentMode == 0) {
                    return new CloseableIterator<>() {
                        private boolean yielded;
                        @Override public boolean hasNext() { return !yielded; }
                        @Override public FileStatus next() {
                            if (yielded) throw new NoSuchElementException();
                            yielded = true;
                            return FileStatus.of("file:///tmp/a.json", 10, 100);
                        }
                        @Override public void close() { closedOnExhaustion.set(true); }
                    };
                }
                if (currentMode == 1) {
                    return new CloseableIterator<>() {
                        @Override public boolean hasNext() { return true; }
                        @Override public FileStatus next() {
                            return FileStatus.of("file:///tmp/a.json", 10, 100);
                        }
                        @Override public void close() { closedOnEarlyClose.set(true); }
                    };
                }
                return new CloseableIterator<>() {
                    @Override public boolean hasNext() { return true; }
                    @Override public FileStatus next() { throw boom; }
                    @Override public void close() { closedOnFailure.set(true); }
                };
            }

            @Override
            public FileStatus getFileStatus(String path) {
                throw new AssertionError("unexpected getFileStatus");
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                throw new AssertionError("unexpected newInputFile");
            }
        };

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, new ParquetHandler() {}, fileIO, kernelAllocators);

            mode.set(0);
            try (var files = executor.listFiles("file:/tmp/0.json")) {
                assertTrue(files.hasNext());
                assertEquals("file:/tmp/a.json", files.next().getLocation());
                assertFalse(files.hasNext());
                assertTrue(closedOnExhaustion.get());
            }

            mode.set(1);
            var early = executor.listFiles("file:/tmp/0.json");
            assertTrue(early.hasNext());
            early.close();
            assertTrue(closedOnEarlyClose.get());
            assertFalse(early.hasNext());

            mode.set(2);
            try (var failing = executor.listFiles("file:/tmp/0.json")) {
                assertSame(boom, assertThrows(RuntimeException.class, failing::next));
                assertTrue(closedOnFailure.get());
            }
        }
    }

    @Test
    void preservesSpecialCharactersUnicodeAndCustomAuthoritylessSchemes() throws Exception {
        var receivedPaths = new ArrayList<String>();
        FileIO fileIO = new FileIO() {
            @Override
            public FileStatus getFileStatus(String path) {
                receivedPaths.add(path);
                return FileStatus.of(path, 42, 1234);
            }

            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) {
                receivedPaths.add(filePath);
                return closeableIterator(List.of(
                    FileStatus.of("file:///tmp/dir/bytes %2F+a.bin", 4, 10),
                    FileStatus.of("file:/tmp/dir/q?h#1.json", 4, 15),
                    FileStatus.of("file:/tmp/dir/\uE000.json", 5, 20),
                    FileStatus.of("file:/tmp/dir/\uD800\uDC00.json", 6, 30),
                    FileStatus.of("s3a://my-bucket/dir/a b.parquet", 8, 35),
                    FileStatus.of("dbfs:/mnt/my table/0000.json", 7, 40)
                ));
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                throw new AssertionError("unexpected newInputFile");
            }
        };

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, new ParquetHandler() {}, fileIO, kernelAllocators);

            // Authority-less custom scheme (e.g., DBFS / Files API) does not call fs.makeQualified.
            FileMeta dbfsMeta = executor.headFile("dbfs:/mnt/my%20table/a%20%252F+b.json");
            assertEquals("dbfs:/mnt/my table/a %2F+b.json", receivedPaths.get(0));
            assertEquals("dbfs:/mnt/my%20table/a%20%252F+b.json", dbfsMeta.getLocation());
            assertEquals(42, dbfsMeta.getSize());
            assertEquals(1234, dbfsMeta.getLastModified());

            var listed = new ArrayList<String>();
            try (var iter = executor.listFiles("file:///tmp/dir/0000.json")) {
                while (iter.hasNext()) {
                    listed.add(iter.next().getLocation());
                }
            }
            assertEquals("file:/tmp/dir/0000.json", receivedPaths.get(1));
            assertEquals(List.of(
                "file:/tmp/dir/bytes%20%252F+a.bin",
                "file:/tmp/dir/q%3Fh%231.json",
                "file:/tmp/dir/%EE%80%80.json",
                "file:/tmp/dir/%F0%90%80%80.json",
                "s3a://my-bucket/dir/a%20b.parquet",
                "dbfs:/mnt/my%20table/0000.json"),
                listed);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "/no/scheme/a.json",
        "/tmp/a:b.json",
        "rel/a:b.json",
        "1abc:/x"
    })
    void rejectsSchemelessFileStatusPaths(String badPath) throws Exception {
        FileIO schemeless = new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) {
                return closeableIterator(List.of());
            }

            @Override
            public FileStatus getFileStatus(String path) {
                return FileStatus.of(badPath, 1, 0);
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                throw new AssertionError("unexpected newInputFile");
            }
        };
        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, new ParquetHandler() {}, schemeless, kernelAllocators);
            assertThrows(IllegalArgumentException.class, () -> executor.headFile("file:/a.json"));
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "relative/path.json",
        "mailto:user@example.com",
        "file:/tmp/a.json?query=1",
        "file:/tmp/a.json#frag"
    })
    void rejectsInvalidKernelUrls(String url) throws Exception {
        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, new ParquetHandler() {}, unusedFileIO(), kernelAllocators);
            assertThrows(IllegalArgumentException.class, () -> executor.headFile(url));
            assertThrows(IllegalArgumentException.class, () -> executor.listFiles(url));
        }
    }

    @Test
    void readBytesWorksThroughWrappedHadoopFileIO() throws Exception {
        var conf = new Configuration();
        var wrapped = FileIO.wrap(new HadoopFileIO(conf));

        Path binFile = Files.write(tempDir.resolve("bytes %2F+test.bin"), new byte[] {0, 1, 2, 3, 4});
        String binUrl = normalizeUrl(binFile);

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, new ParquetHandler() {}, wrapped, kernelAllocators);

            var whole = FileSlice.newBuilder().setUrl(binUrl).build();
            var range = whole.toBuilder().setRangeStart(1).setRangeEnd(4).build();
            var empty = whole.toBuilder().setRangeStart(5).setRangeEnd(5).build();
            try (var reads = executor.readBytes(List.of(range, whole, empty))) {
                assertArrayEquals(new byte[] {1, 2, 3}, reads.next());
                assertArrayEquals(new byte[] {0, 1, 2, 3, 4}, reads.next());
                assertArrayEquals(new byte[0], reads.next());
                assertFalse(reads.hasNext());
            }

            var missing = FileSlice.newBuilder()
                .setUrl(normalizeUrl(tempDir.resolve("missing.bin"))).build();
            try (var reads = executor.readBytes(List.of(missing))) {
                var error = assertThrows(UncheckedIOException.class, reads::next);
                assertInstanceOf(FileNotFoundException.class, error.getCause());
            }
        }
    }

    @Test
    void parquetFooterWorksThroughWrappedHadoopFileIO() throws Exception {
        var conf = new Configuration();
        var wrapped = FileIO.wrap(new HadoopFileIO(conf));

        Path parquet = parquetFile("""
            message test {
              required int32 id = 7;
              optional binary name (UTF8);
              optional fixed_len_byte_array(8) amount (DECIMAL(18,2));
            }
            """);
        String parquetUrl = normalizeUrl(parquet);

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, new ParquetHandler() {}, wrapped, kernelAllocators);

            Schema.StructType schema = executor.parquetFooter(FileMeta.newBuilder()
                .setLocation(parquetUrl).setSize(Files.size(parquet)).build());
            assertEquals(3, schema.getFieldsCount());
            assertEquals("id", schema.getFields(0).getName());
            assertEquals(7L, schema.getFields(0).getMetadataMap().get("parquet.field.id").getNumber());
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING,
                schema.getFields(1).getDataType().getPrimitive().getSimple());
            assertEquals(18, schema.getFields(2).getDataType().getPrimitive().getDecimal().getPrecision());
            assertEquals(2, schema.getFields(2).getDataType().getPrimitive().getDecimal().getScale());

            assertThrows(IllegalArgumentException.class, () -> executor.parquetFooter(
                FileMeta.newBuilder().setLocation(parquetUrl).setSize(-1).build()));
        }
    }

    @Test
    void orderedParquetReadsGroupFilesAndAttachFileMetadataColumn() throws Exception {
        var calls = new AtomicInteger();
        ParquetHandler handler = new ParquetHandler() {
            @Override
            public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<FileStatus> files,
                    StructType schema,
                    Optional<Predicate> predicate) {
                calls.incrementAndGet();
                List<FileStatus> inputs = List.of(files.next(), files.next());
                assertFalse(files.hasNext());
                return closeableIterator(List.of(
                    new FileReadResult(decoded(schema, new Object[] {10}), inputs.get(0).getPath()),
                    new FileReadResult(decoded(schema, new Object[] {20}), inputs.get(1).getPath())
                ));
            }
        };

        var value = Schema.StructField.newBuilder().setName("value").setNullable(false)
            .setDataType(Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
                .setSimple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER))).build();
        var source = Schema.StructField.newBuilder().setName("source").setNullable(false)
            .setDataType(Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
                .setSimple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING)))
            .putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString("_file").build()).build();
        var schema = Schema.StructType.newBuilder().addFields(value).addFields(source).build();
        var first = ScanFile.newBuilder().setMeta(
            FileMeta.newBuilder().setLocation("dbfs:/table/a%20b.parquet").setSize(10)).build();
        var second = ScanFile.newBuilder().setMeta(
            FileMeta.newBuilder().setLocation("dbfs:/table/c.parquet").setSize(20)).build();
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanParquet(
                ScanParquetNode.newBuilder().setSchema(schema).addFiles(first).addFiles(second))))
            .build();

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = FileIOPlanExecutor.withOrderedParquetReads(
                new JsonHandler() {}, handler, unusedFileIO(), kernelAllocators);
            try (var batches = executor.executeQuery(plan)) {
                try (var batch1 = batches.next()) {
                    assertEquals(10, ((IntVector) batch1.getVector(0)).get(0));
                    assertEquals("dbfs:/table/a%20b.parquet",
                        ((VarCharVector) batch1.getVector(1)).getObject(0).toString());
                }
                try (var batch2 = batches.next()) {
                    assertEquals(20, ((IntVector) batch2.getVector(0)).get(0));
                    assertEquals("dbfs:/table/c.parquet",
                        ((VarCharVector) batch2.getVector(1)).getObject(0).toString());
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(1, calls.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void jsonExecuteQueryReadsThroughWrappedDefaultJsonHandler() throws Exception {
        Path file = Files.writeString(tempDir.resolve("commit.json"), "{\"id\":42}\n");
        var conf = new Configuration();
        var rawFileIO = new HadoopFileIO(conf);
        var idField = Schema.StructField.newBuilder().setName("id").setNullable(false)
            .setDataType(Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
                .setSimple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER))).build();
        var schema = Schema.StructType.newBuilder().addFields(idField).build();
        var scanFile = ScanFile.newBuilder().setMeta(
            FileMeta.newBuilder().setLocation(normalizeUrl(file)).setSize(Files.size(file))).build();
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanJson(
                ScanJsonNode.newBuilder().setSchema(schema).addFiles(scanFile)))).build();

        try (var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = new FileIOPlanExecutor(
                JsonHandler.wrap(new DefaultJsonHandler(rawFileIO)),
                new ParquetHandler() {},
                FileIO.wrap(rawFileIO),
                kernelAllocators);
            try (var batches = executor.executeQuery(plan); var batch = batches.next()) {
                assertEquals(1, batch.getRowCount());
                assertEquals(42, ((IntVector) batch.getVector(0)).get(0));
                assertFalse(batches.hasNext());
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static FileIO unusedFileIO() {
        return new FileIO() {
            @Override
            public CloseableIterator<FileStatus> listFrom(String filePath) {
                throw new AssertionError("unexpected listFrom");
            }

            @Override
            public FileStatus getFileStatus(String path) {
                throw new AssertionError("unexpected getFileStatus");
            }

            @Override
            public InputFile newInputFile(String path, long fileSize) {
                throw new AssertionError("unexpected newInputFile");
            }
        };
    }

    private static <T> CloseableIterator<T> closeableIterator(List<T> items) {
        var iter = items.iterator();
        return new CloseableIterator<>() {
            @Override public boolean hasNext() { return iter.hasNext(); }
            @Override public T next() { return iter.next(); }
            @Override public void close() {}
        };
    }

    private Path parquetFile(String schema) throws Exception {
        Path file = Files.createTempFile(tempDir, "footer-", ".parquet");
        var metadata = new ParquetMetadata(new FileMetaData(
            MessageTypeParser.parseMessageType(schema), Map.of(), "test"), List.of());
        var footer = new ByteArrayOutputStream();
        Util.writeFileMetaData(
            new ParquetMetadataConverter().toParquetMetadata(1, metadata), footer);
        try (var output = Files.newOutputStream(file)) {
            output.write(new byte[] {'P', 'A', 'R', '1'});
            footer.writeTo(output);
            output.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(footer.size()).array());
            output.write(new byte[] {'P', 'A', 'R', '1'});
        }
        return file;
    }

    private static String normalizeUrl(Path path) {
        String url = path.toUri().toASCIIString();
        return url.startsWith("file:///")
            ? "file:/" + url.substring("file:///".length())
            : url;
    }
}
