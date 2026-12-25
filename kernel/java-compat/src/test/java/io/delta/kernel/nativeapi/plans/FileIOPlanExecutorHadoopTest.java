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
import java.math.BigDecimal;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Optional;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.stream.Stream;

import io.delta.unified_kernel.AllocatorSet;
import io.delta.unified_kernel.engine.PlanExecutorCapabilities;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.proto.expressions.Expressions.Scalar;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanJsonNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanParquetNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ValuesNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ValuesRow;
import io.delta.kernel.proto.schema.Schema;
import io.delta.kernel.types.IntervalDayTimeType;
import io.delta.kernel.types.IntervalYearMonthType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultJsonHandler;
import kerneljvm.io.delta.kernel.defaults.engine.DefaultParquetHandler;
import kerneljvm.io.delta.kernel.defaults.engine.hadoopio.HadoopFileIO;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.TimeStampVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataInputStream;
import org.apache.hadoop.fs.FileStatus;
import org.apache.hadoop.fs.RawLocalFileSystem;
import org.apache.parquet.format.Util;
import org.apache.parquet.format.converter.ParquetMetadataConverter;
import org.apache.parquet.hadoop.metadata.FileMetaData;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.ParquetDecodingException;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static io.delta.kernel.util.TestColumnarBatches.decoded;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class FileIOPlanExecutorHadoopTest {
    @TempDir Path tempDir;

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void listingPropagatesFileSystemErrors(boolean missing) throws Exception {
        IOException failure = missing ? new FileNotFoundException("listing failed")
            : new IOException("listing failed");
        // Inject a storage failure to verify that the executor preserves the filesystem error.
        try (var fs = new RawLocalFileSystem() {
            @Override
            public FileStatus[] listStatus(org.apache.hadoop.fs.Path path) throws IOException {
                throw failure;
            }
        }; var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = defaultExecutor(fs, kernelAllocators);
            var thrown = assertThrows(IOException.class,
                () -> executor.listFiles(tempDir.toUri().toString()));
            assertSame(failure, thrown);
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"5", "12.3", "12.30"})
    void jsonDecimalsUseDeclaredScale(String value) throws Exception {
        Path file = Files.writeString(tempDir.resolve("decimal.json"),
            "{\"amount\":" + value + "}\n");
        var decimal = Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
            .setDecimal(Schema.DecimalType.newBuilder().setPrecision(10).setScale(2))).build();
        var schema = Schema.StructType.newBuilder()
            .addFields(field("amount", decimal, false)).build();
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var selected = AllocatorSet.under(allocator, "hadoop")) {
            var conf = new Configuration();
            fs.initialize(URI.create("file:///"), conf);
            var fileIO = new HadoopFileIO(conf);
            var executor = new FileIOPlanExecutor(JsonHandler.wrap(new DefaultJsonHandler(fileIO)),
                ParquetHandler.wrap(new DefaultParquetHandler(fileIO)), fs, selected);
            assertSame(selected, executor.getAllocators().orElseThrow());
            try (var batches = executor.executeQuery(jsonPlan(executor, schema, file));
                 var root = batches.next()) {
                assertSame(selected.javaAllocator(), root.getVector(0).getAllocator());
                assertEquals(new BigDecimal(value).setScale(2),
                    ((DecimalVector) root.getVector(0)).getObject(0));
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static FileIOPlanExecutor defaultExecutor(
            org.apache.hadoop.fs.FileSystem fs, AllocatorSet kernelAllocators) throws IOException {
        var conf = new Configuration();
        fs.initialize(URI.create("file:///"), conf);
        var fileIO = new HadoopFileIO(conf);
        return new FileIOPlanExecutor(JsonHandler.wrap(new DefaultJsonHandler(fileIO)),
            ParquetHandler.wrap(new DefaultParquetHandler(fileIO)), fs, kernelAllocators);
    }

    @ParameterizedTest
    @ValueSource(strings = {"row_index", "row_id", "row_commit_version", "future"})
    void rejectsUnsupportedMetadataBeforeOpeningReader(String spec) throws Exception {
        var metadata = field("metadata",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG), false).toBuilder()
            .putMetadata("delta.metadataSpec", Schema.MetadataValue.newBuilder()
                .setString(spec).build()).build();
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            for (var schema : List.of(
                    Schema.StructType.newBuilder().addFields(metadata).build(),
                    Schema.StructType.newBuilder().addFields(field("nested",
                        Schema.DataType.newBuilder().setStruct(Schema.StructType.newBuilder()
                            .addFields(metadata)).build(), true)).build())) {
                var scan = ScanJsonNode.newBuilder().setSchema(schema);
                var error = assertThrows(UnsupportedOperationException.class,
                    () -> executor.executeQuery(plan(Operator.newBuilder().setScanJson(scan))));
                assertTrue(error.getMessage().contains("Unsupported metadata column"));
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void rejectsPlansOutsideIoOnlyContract() throws Exception {
        var leaf = PlanNode.newBuilder().setOp(Operator.newBuilder()
            .setScanJson(ScanJsonNode.getDefaultInstance())).build();
        var plans = List.of(
            Plan.getDefaultInstance(),
            Plan.newBuilder().addNodes(leaf).addNodes(leaf).build(),
            Plan.newBuilder().addNodes(leaf.toBuilder().addInputs(1)).build(),
            plan(Operator.newBuilder()),
            plan(Operator.newBuilder().setValues(ValuesNode.newBuilder()
                .addRows(ValuesRow.newBuilder().addValues(Scalar.newBuilder().setLong(7))))),
            plan(Operator.newBuilder().setScanJson(ScanJsonNode.newBuilder()
                .addFileConstantColumns("partition"))),
            plan(Operator.newBuilder().setScanParquet(ScanParquetNode.newBuilder()
                .addFileConstantColumns("partition"))),
            plan(Operator.newBuilder().setScanJson(ScanJsonNode.newBuilder()
                .addFiles(ScanFile.newBuilder().addFileConstants(Scalar.newBuilder().setLong(7))))),
            plan(Operator.newBuilder().setScanParquet(ScanParquetNode.newBuilder()
                .addFiles(ScanFile.newBuilder()
                    .addFileConstants(Scalar.newBuilder().setLong(7))))));
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            for (var invalid : plans) {
                assertThrows(UnsupportedOperationException.class,
                    () -> executor.executeQuery(invalid));
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static Plan plan(Operator.Builder operator) {
        return Plan.newBuilder().addNodes(PlanNode.newBuilder().setOp(operator)).build();
    }

    @Test
    void jsonScanConvertsNestedValuesAndNullsWithoutLeaking() throws Exception {
        Path file = Files.writeString(tempDir.resolve("actions.json"), """
            {"nested":{"id":7},"tags":["a",null],"props":{"k":10}}
            {"nested":null,"tags":[],"props":{}}
            """);
        var string = simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING);
        var number = simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG);
        var schema = Schema.StructType.newBuilder()
            .addFields(field("nested", Schema.DataType.newBuilder().setStruct(
                Schema.StructType.newBuilder().addFields(field("id", number, false)))
                .build(), true))
            .addFields(field("tags", Schema.DataType.newBuilder().setArray(
                Schema.ArrayType.newBuilder().setElementType(string).setContainsNull(true))
                .build(), true))
            .addFields(field("props", Schema.DataType.newBuilder().setMap(
                Schema.MapType.newBuilder().setKeyType(string).setValueType(number)
                    .setValueContainsNull(true)).build(), true))
            .build();
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = defaultExecutor(fs, kernelAllocators);
            assertEquals(PlanExecutorCapabilities.IoOnly, executor.capabilities());
            try (var batches = executor.executeQuery(jsonPlan(executor, schema, file));
                 var root = batches.next()) {
                assertEquals(2, root.getRowCount());
                var nested = (StructVector) root.getVector("nested");
                assertEquals(7, ((BigIntVector) nested.getChild("id")).get(0));
                assertTrue(nested.isNull(1));
                var tags = (ListVector) root.getVector("tags");
                assertEquals("a", tags.getObject(0).get(0).toString());
                assertNull(tags.getObject(0).get(1));
                assertEquals(List.of(), tags.getObject(1));
                var entries = (StructVector) ((MapVector) root.getVector("props")).getDataVector();
                assertEquals("k", entries.getChild("key").getObject(0).toString());
                assertEquals(10L, entries.getChild("value").getObject(0));
                assertFalse(batches.hasNext());
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static Schema.DataType simple(Schema.SimplePrimitiveType type) {
        return Schema.DataType.newBuilder().setPrimitive(
            Schema.PrimitiveType.newBuilder().setSimple(type)).build();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void jsonScanPopulatesFilePathMetadataForEachFile(boolean metadataOnly) throws Exception {
        Path first = Files.writeString(tempDir.resolve("first file.json"), """
            {"id":1,"origin":"forged"}
            {"id":2}
            """);
        Path second = Files.writeString(tempDir.resolve("second.json"), "{\"id\":3}\n");
        Path empty = Files.writeString(tempDir.resolve("empty.json"), "");
        var origin = field("origin",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING), false)
            .toBuilder().putMetadata("delta.metadataSpec",
                Schema.MetadataValue.newBuilder().setString("_file").build()).build();
        var schemaBuilder = Schema.StructType.newBuilder().addFields(origin);
        if (!metadataOnly) {
            schemaBuilder.addFields(field("id",
                simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG), false));
        }
        var schema = schemaBuilder.addFields(origin.toBuilder().setName("source")).build();
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = defaultExecutor(fs, kernelAllocators);
            long expectedId = 1;
            try (var batches = executor.executeQuery(
                    jsonPlan(executor, schema, first, empty, second))) {
                for (Path file : List.of(first, second)) {
                    try (var root = batches.next()) {
                        assertTrue(root.getRowCount() > 0);
                        String expectedPath = executor.headFile(file.toUri().toString())
                            .getLocation();
                        for (int row = 0; row < root.getRowCount(); row++) {
                            assertEquals(expectedPath, root.getVector("origin").getObject(row)
                                .toString());
                            assertEquals(expectedPath, root.getVector("source").getObject(row)
                                .toString());
                            assertEquals("_file", root.getVector("origin").getField()
                                .getMetadata().get("delta.metadataSpec"));
                            if (!metadataOnly) {
                                assertEquals(expectedId, root.getVector("id").getObject(row));
                            }
                            expectedId++;
                        }
                    }
                }
                assertFalse(batches.hasNext());
            }
            assertEquals(4, expectedId);
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void loadSnapshotUsesHadoopExecutorWithoutFallback() throws Exception {
        String table = TestResourceUtil.getResourcePath(getClass(), "/basic_append/delta");
        var storageListings = new AtomicInteger();
        var storageCloses = new AtomicInteger();
        // Record actual use and closure; RawLocalFileSystem remains usable after close().
        try (var fs = new RawLocalFileSystem() {
            @Override
            public FileStatus[] listStatus(org.apache.hadoop.fs.Path path) throws IOException {
                storageListings.incrementAndGet();
                return super.listStatus(path);
            }

            @Override
            public void close() throws IOException {
                storageCloses.incrementAndGet();
                super.close();
            }
        }; var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = defaultExecutor(fs, kernelAllocators);
            try (var engine = PlanBasedEngine.createReadOnly(executor);
                 var snapshot = TableManager.loadSnapshot(engine, table)) {
                assertEquals(1, snapshot.getVersion());
                assertEquals(List.of("letter", "number", "a_float"),
                    snapshot.getSchema().fieldNames());
            }
            assertTrue(storageListings.get() > 0);
            assertEquals(0, storageCloses.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void loadSnapshotAndScanReadRealCheckpointWithoutFallback() throws Exception {
        String table = TestResourceUtil.getResourcePath(getClass(), "/extra-struct-stats");
        var checkpointReads = new AtomicInteger();
        try (var fs = new RawLocalFileSystem() {
            @Override
            public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize)
                    throws IOException {
                if (path.getName().endsWith(".checkpoint.parquet")) {
                    checkpointReads.incrementAndGet();
                }
                return super.open(path, bufferSize);
            }
        }; var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = defaultExecutor(fs, kernelAllocators);
            try (var engine = PlanBasedEngine.createReadOnly(executor);
                 var snapshot = TableManager.loadSnapshot(engine, table);
                 var builder = snapshot.getScanBuilder();
                 var scan = builder.build();
                 var batches = scan.getScanFiles(engine)) {
                assertEquals(0, snapshot.getVersion());
                assertTrue(snapshot.getSchema().fieldNames().contains("cs_net_profit"));
                int files = 0;
                while (batches.hasNext()) {
                    var batch = batches.next();
                    var selected = batch.getSelectionVector();
                    for (int row = 0; row < batch.getData().getSize(); row++) {
                        if (selected.isEmpty() || selected.get().getBoolean(row)) {
                            files++;
                        }
                    }
                }
                assertEquals(3, files);
            }
            assertTrue(checkpointReads.get() > 0, "scan must read the checkpoint footer");
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void parquetScanPreservesDecimalAndTimestampValues() throws Exception {
        var decimal = Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
            .setDecimal(Schema.DecimalType.newBuilder().setPrecision(10).setScale(2))).build();
        var schema = Schema.StructType.newBuilder()
            .addFields(field("amount", decimal, true))
            .addFields(field("utc",
                simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP), true))
            .addFields(field("local",
                simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ), true))
            .build();
        var closes = new AtomicInteger();
        // The caller owns Parquet decoding. Supply its output to isolate dispatch and Arrow copy.
        ParquetHandler handler = new ParquetHandler() {
            @Override
            public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<io.delta.kernel.utils.FileStatus> files,
                    StructType physicalSchema, Optional<Predicate> predicate) {
                String path = files.next().getPath();
                var data = decoded(physicalSchema,
                    new Object[] {new BigDecimal("12.34"), null},
                    new Object[] {123456789L, null}, new Object[] {-987654L, null});
                return tracked(io.delta.kernel.nativeapi.CloseableIterator.fromList(
                    List.of(new FileReadResult(data, path))), closes);
            }
        };
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.writeString(tempDir.resolve("reader-output.parquet"), "fixture");
            var executor = new FileIOPlanExecutor(
                new JsonHandler() {}, handler, fs, kernelAllocators);
            var scan = ScanParquetNode.newBuilder().setSchema(schema).addFiles(ScanFile.newBuilder()
                .setMeta(executor.headFile(url(file))));
            var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder()
                .setOp(Operator.newBuilder().setScanParquet(scan))).build();
            try (var batches = executor.executeQuery(plan); var root = batches.next()) {
                assertEquals(2, root.getRowCount());
                assertEquals(new BigDecimal("12.34"),
                    ((DecimalVector) root.getVector("amount")).getObject(0));
                assertEquals(123456789L, ((TimeStampVector) root.getVector("utc")).get(0));
                assertEquals(-987654L, ((TimeStampVector) root.getVector("local")).get(0));
                assertEquals(new ArrowType.Timestamp(
                    org.apache.arrow.vector.types.TimeUnit.MICROSECOND, "UTC"),
                    root.getSchema().findField("utc").getType());
                assertEquals(new ArrowType.Timestamp(
                    org.apache.arrow.vector.types.TimeUnit.MICROSECOND, null),
                    root.getSchema().findField("local").getType());
                assertTrue(root.getVector("amount").isNull(1));
                assertTrue(root.getVector("utc").isNull(1));
                assertTrue(root.getVector("local").isNull(1));
                assertFalse(batches.hasNext());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @ParameterizedTest
    @CsvSource({
        "15,1234567890",
        "-25,-1234567890",
        "0,0",
        "-2147483648,-9223372036854775808",
        "2147483647,9223372036854775807"
    })
    void jsonScanPreservesIntervalValues(int months, long microseconds) throws Exception {
        var schema = Schema.StructType.newBuilder()
            .addFields(field("months", simple(
                Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTERVAL_YEAR_MONTH), true))
            .addFields(field("microseconds", simple(
                Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTERVAL_DAY_TIME), true))
            .build();
        var closes = new AtomicInteger();
        // Supply decoded data because the default JVM reader does not support interval types.
        JsonHandler handler = new JsonHandler() {
            @Override
            public CloseableIterator<ColumnarBatch> readJsonFiles(
                    CloseableIterator<io.delta.kernel.utils.FileStatus> files,
                    StructType physicalSchema, Optional<Predicate> predicate) {
                assertEquals(IntervalYearMonthType.INTERVAL_YEAR_MONTH,
                    physicalSchema.at(0).getDataType());
                assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME,
                    physicalSchema.at(1).getDataType());
                var data = decoded(physicalSchema, new Object[] {months, null},
                    new Object[] {microseconds, null});
                return tracked(io.delta.kernel.nativeapi.CloseableIterator.fromList(List.of(data)),
                    closes);
            }
        };
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            Path file = Files.writeString(tempDir.resolve("intervals.json"), "fixture");
            var executor = new FileIOPlanExecutor(
                handler, new ParquetHandler() {}, fs, kernelAllocators);
            try (var batches = executor.executeQuery(jsonPlan(executor, schema, file));
                 var root = batches.next()) {
                assertEquals(2, root.getRowCount());
                var yearMonth = (IntVector) root.getVector("months");
                var dayTime = (BigIntVector) root.getVector("microseconds");
                assertEquals(months, yearMonth.get(0));
                assertEquals(microseconds, dayTime.get(0));
                assertTrue(yearMonth.isNull(1));
                assertTrue(dayTime.isNull(1));
                assertFalse(batches.hasNext());
            }
            assertEquals(1, closes.get());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void jsonReaderClosesOnceAfterEarlyStopOrReadFailure() throws Exception {
        var schema = Schema.StructType.newBuilder().addFields(field("id",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG), false)).build();
        for (boolean invalid : List.of(false, true)) {
            Path file = Files.writeString(tempDir.resolve("required.json"),
                invalid ? "{}\n" : "{\"id\":7}\n");
            var closes = new AtomicInteger();
            try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
                 var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
                fs.initialize(URI.create("file:///"), new Configuration());
                var fileIO = new HadoopFileIO(new Configuration());
                var json = JsonHandler.wrap(new DefaultJsonHandler(fileIO));
                JsonHandler handler = new JsonHandler() {
                    @Override
                    public CloseableIterator<ColumnarBatch> readJsonFiles(
                            CloseableIterator<io.delta.kernel.utils.FileStatus> files,
                            StructType physicalSchema, Optional<Predicate> predicate) {
                        return tracked(json.readJsonFiles(
                            files, physicalSchema, predicate), closes);
                    }
                };
                var executor = new FileIOPlanExecutor(handler,
                    ParquetHandler.wrap(new DefaultParquetHandler(fileIO)), fs, kernelAllocators);
                try (var batches = executor.executeQuery(jsonPlan(executor, schema, file))) {
                    if (invalid) {
                        var failure = assertThrows(RuntimeException.class, batches::next);
                        assertTrue(failure.getMessage()
                            .contains("id is null but field isn't nullable"));
                    } else {
                        try (var root = batches.next()) {
                            assertEquals(7L, root.getVector("id").getObject(0));
                        }
                    }
                    batches.close();
                }
                assertEquals(1, closes.get());
                assertEquals(0, allocator.getAllocatedMemory());
            }
        }
    }

    @Test
    void reusesConvertedReadSchemaAcrossFiles() throws Exception {
        var schema = Schema.StructType.newBuilder().addFields(field("id",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER), false)).build();
        var convertedSchemas = new ArrayList<StructType>();
        var rowsRead = new AtomicInteger();
        // Capture reader schemas while returning decoded batches to isolate cache behavior.
        JsonHandler handler = new JsonHandler() {
            @Override
            public CloseableIterator<ColumnarBatch> readJsonFiles(
                    CloseableIterator<io.delta.kernel.utils.FileStatus> files,
                    StructType physicalSchema, Optional<Predicate> predicate) {
                files.next();
                convertedSchemas.add(physicalSchema);
                var batch = decoded(physicalSchema,
                    new Object[] {rowsRead.incrementAndGet()});
                return io.delta.kernel.nativeapi.CloseableIterator.fromList(List.of(batch));
            }
        };
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            Path first = Files.writeString(tempDir.resolve("first.json"), "fixture");
            Path second = Files.writeString(tempDir.resolve("second.json"), "fixture");
            var executor = new FileIOPlanExecutor(
                handler, new ParquetHandler() {}, fs, kernelAllocators);
            try (var batches = executor.executeQuery(jsonPlan(executor, schema, first, second))) {
                var values = new ArrayList<Object>();
                while (batches.hasNext()) {
                    try (var root = batches.next()) {
                        values.add(root.getVector(0).getObject(0));
                    }
                }
                assertEquals(List.of(1, 2), values);
            }
            assertEquals(2, convertedSchemas.size());
            assertSame(convertedSchemas.get(0), convertedSchemas.get(1));
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void concurrentScansKeepConvertedSchemasMatchedToEachRequest() throws Exception {
        var leftSchema = Schema.StructType.newBuilder().addFields(field("left",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER), false)).build();
        var rightSchema = Schema.StructType.newBuilder().addFields(field("right",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG), false)).build();
        var readerCalls = new ConcurrentLinkedQueue<String>();
        var rowsRead = new AtomicInteger();
        var leftReaderEntered = new CountDownLatch(1);
        var rightReaderEntered = new CountDownLatch(1);
        // Assert request-to-schema matching in the reader under a forced concurrent interleaving.
        JsonHandler handler = new JsonHandler() {
            @Override
            public CloseableIterator<ColumnarBatch> readJsonFiles(
                    CloseableIterator<io.delta.kernel.utils.FileStatus> files,
                    StructType physicalSchema, Optional<Predicate> predicate) {
                String filePath = files.next().getPath();
                String expectedName = filePath.contains("left") ? "left" : "right";
                String readName = physicalSchema.at(0).getName();
                assertEquals(expectedName, readName);
                readerCalls.add(expectedName + ":" + readName);
                if (filePath.contains("concurrent-left-first")) {
                    leftReaderEntered.countDown();
                    try {
                        if (!rightReaderEntered.await(10, TimeUnit.SECONDS)) {
                            throw new IllegalStateException("right scan did not reach the reader");
                        }
                    } catch (InterruptedException failure) {
                        Thread.currentThread().interrupt();
                        throw new IllegalStateException("interrupted while coordinating scans",
                            failure);
                    }
                } else if (filePath.contains("concurrent-right-first")) {
                    rightReaderEntered.countDown();
                }
                Object value = "left".equals(expectedName)
                    ? rowsRead.incrementAndGet()
                    : (long) rowsRead.incrementAndGet();
                var batch = decoded(physicalSchema, new Object[] {value});
                return io.delta.kernel.nativeapi.CloseableIterator.fromList(List.of(batch));
            }
        };
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            Path leftFirst = Files.writeString(
                tempDir.resolve("concurrent-left-first.json"), "fixture");
            Path leftSecond = Files.writeString(
                tempDir.resolve("concurrent-left-second.json"), "fixture");
            Path rightFirst = Files.writeString(
                tempDir.resolve("concurrent-right-first.json"), "fixture");
            Path rightSecond = Files.writeString(
                tempDir.resolve("concurrent-right-second.json"), "fixture");
            var executor = new FileIOPlanExecutor(
                handler, new ParquetHandler() {}, fs, kernelAllocators);
            var leftPlan = jsonPlan(executor, leftSchema, leftFirst, leftSecond);
            var rightPlan = jsonPlan(executor, rightSchema, rightFirst, rightSecond);
            var readers = Executors.newFixedThreadPool(2);
            try {
                var left = readers.submit(() -> readValues(executor, leftPlan));
                assertTrue(leftReaderEntered.await(10, TimeUnit.SECONDS),
                    "left scan should reach the reader first");
                var right = readers.submit(() -> readValues(executor, rightPlan));
                assertTrue(rightReaderEntered.await(10, TimeUnit.SECONDS),
                    "right scan should reach the reader while left is paused");
                var leftValues = left.get();
                var rightValues = right.get();
                assertEquals(2, leftValues.size());
                assertEquals(2, rightValues.size());
                assertTrue(leftValues.stream().allMatch(Integer.class::isInstance));
                assertTrue(rightValues.stream().allMatch(Long.class::isInstance));
            } finally {
                readers.shutdownNow();
            }
            assertEquals(List.of("left:left", "left:left", "right:right", "right:right"),
                readerCalls.stream().sorted().toList());
            assertEquals(4, readerCalls.size());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void failedSchemaConversionDoesNotPoisonCachedReadSchema() throws Exception {
        var validSchema = Schema.StructType.newBuilder().addFields(field("id",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER), false)).build();
        var unsupportedType = Schema.DataType.newBuilder()
            .setUserDefined(Schema.UserDefinedType.newBuilder()
                .setSqlType(simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG)))
            .build();
        var unsupportedSchema = Schema.StructType.newBuilder().addFields(field("id",
            unsupportedType, false)).build();
        var readSchemas = new ArrayList<StructType>();
        var readerCalls = new AtomicInteger();
        // Count calls to prove an unconvertible schema fails before reaching the reader.
        JsonHandler handler = new JsonHandler() {
            @Override
            public CloseableIterator<ColumnarBatch> readJsonFiles(
                    CloseableIterator<io.delta.kernel.utils.FileStatus> files,
                    StructType physicalSchema, Optional<Predicate> predicate) {
                files.next();
                readerCalls.incrementAndGet();
                readSchemas.add(physicalSchema);
                return io.delta.kernel.nativeapi.CloseableIterator.fromList(List.of(
                    decoded(physicalSchema, new Object[] {9})));
            }
        };
        try (var fs = new RawLocalFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            fs.initialize(URI.create("file:///"), new Configuration());
            Path validFile = Files.writeString(tempDir.resolve("valid-schema.json"), "fixture");
            Path unsupportedFile = Files.writeString(
                tempDir.resolve("unsupported-schema.json"), "fixture");
            var executor = new FileIOPlanExecutor(
                handler, new ParquetHandler() {}, fs, kernelAllocators);
            var validPlan = jsonPlan(executor, validSchema, validFile);
            var unsupportedPlan = jsonPlan(executor, unsupportedSchema, unsupportedFile);

            assertEquals(List.of(9), readValues(executor, validPlan));
            for (int attempt = 0; attempt < 2; attempt++) {
                try (var batches = executor.executeQuery(unsupportedPlan)) {
                    var failure = assertThrows(UnsupportedOperationException.class,
                        batches::hasNext);
                    assertEquals("User-defined types are not supported by the proto schema "
                        + "converter", failure.getMessage());
                }
            }
            assertEquals(1, readerCalls.get());
            assertEquals(List.of(9), readValues(executor, validPlan));
            assertEquals(2, readerCalls.get());
            assertSame(readSchemas.get(0), readSchemas.get(1));
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static List<Object> readValues(FileIOPlanExecutor executor, Plan plan)
            throws Exception {
        var values = new ArrayList<Object>();
        try (var batches = executor.executeQuery(plan)) {
            while (batches.hasNext()) {
                try (var root = batches.next()) {
                    values.add(root.getVector(0).getObject(0));
                }
            }
        }
        return values;
    }

    @Test
    void emptyValuesScanDoesNotCallHandlers() throws Exception {
        var operator = Operator.newBuilder();
        operator.getValuesBuilder();
        var plan = Plan.newBuilder().addNodes(PlanNode.newBuilder().setOp(operator)).build();
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor");
             var batches = executor(fs, kernelAllocators).executeQuery(plan)) {
            assertFalse(batches.hasNext());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static <T> CloseableIterator<T> tracked(
            CloseableIterator<T> delegate, AtomicInteger closes) {
        return new CloseableIterator<>() {
            @Override public boolean hasNext() { return delegate.hasNext(); }
            @Override public T next() { return delegate.next(); }
            @Override public void close() throws IOException {
                closes.incrementAndGet();
                delegate.close();
            }
        };
    }

    private static Schema.StructField field(String name, Schema.DataType type, boolean nullable) {
        return Schema.StructField.newBuilder().setName(name).setDataType(type)
            .setNullable(nullable).build();
    }

    private static Plan jsonPlan(FileIOPlanExecutor executor, Schema.StructType schema,
            Path... files) throws IOException {
        var scan = ScanJsonNode.newBuilder().setSchema(schema);
        for (Path file : files) {
            scan.addFiles(ScanFile.newBuilder()
                .setMeta(executor.headFile(file.toUri().toString())));
        }
        return Plan.newBuilder().addNodes(PlanNode.newBuilder()
            .setOp(Operator.newBuilder().setScanJson(scan))).build();
    }

    @Test
    void headUsesBorrowedFileSystemAndPreservesEncodedNames() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.writeString(tempDir.resolve("a %2F + #.json"), "data");
            var executor = executor(fs, kernelAllocators);
            var metadata = executor.headFile(url(file));
            assertEquals(url(file), metadata.getLocation());
            assertEquals(4, metadata.getSize());
            assertEquals(Files.getLastModifiedTime(file).toMillis(), metadata.getLastModified());
            assertThrows(FileNotFoundException.class, () -> executor.headFile(url(tempDir)));
            assertThrows(FileNotFoundException.class,
                () -> executor.headFile(url(tempDir.resolve("missing"))));
        }
    }

    @Test
    void listingUsesInclusiveFilenameMarker() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var names = List.of("c.json", "b/0.json", "a.json", "0.json",
                "\ue000.json", "\ud800\udc00.json");
            for (String name : names) {
                Path file = tempDir.resolve(name);
                Files.createDirectories(file.getParent());
                Files.writeString(file, "data");
            }
            var executor = executor(fs, kernelAllocators);
            var expected = List.of("a.json", "b", "c.json", "\ue000.json", "\ud800\udc00.json")
                .stream().map(name -> url(tempDir.resolve(name)).replaceFirst("/$", "")).toList();
            assertEquals(expected, locations(executor, url(tempDir.resolve("a.json"))));
            assertFalse(fs.closed);
        }
    }

    @Test
    void listingFiltersByUtf8FilenameOrder() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path ascii = Files.writeString(tempDir.resolve("a.json"), "data");
            Path bmp = Files.writeString(tempDir.resolve("\ue000.json"), "data");
            Path supplementary = Files.writeString(tempDir.resolve("\ud800\udc00.json"), "data");
            var executor = executor(fs, kernelAllocators);
            // UTF-8 orders the BMP name before the supplementary name; UTF-16 reverses them.
            assertEquals(List.of(url(bmp), url(supplementary)), locations(executor, url(bmp)));
            assertEquals(List.of(url(supplementary)), locations(executor, url(supplementary)));
            assertEquals(List.of(url(supplementary)),
                locations(executor, url(tempDir.resolve("\uf000.json"))));
            assertEquals(List.of(url(ascii), url(bmp), url(supplementary)),
                locations(executor, url(ascii)));
        }
    }

    @Test
    void listingWithTrailingSlashIsNonRecursive() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path directory = Files.createDirectory(tempDir.resolve("b"));
            Path child = Files.writeString(directory.resolve("child.json"), "data");
            Path nested = Files.createDirectory(directory.resolve("nested"));
            Files.writeString(nested.resolve("grandchild.json"), "data");
            Files.writeString(tempDir.resolve("c.json"), "data");
            var executor = executor(fs, kernelAllocators);
            assertEquals(List.of(url(child), url(nested).replaceFirst("/$", "")),
                locations(executor, url(directory)));
        }
    }

    @Test
    void listingRejectsMissingParent() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            assertThrows(FileNotFoundException.class,
                () -> executor.listFiles(url(tempDir.resolve("missing/marker.json"))));
        }
    }

    private static List<String> locations(FileIOPlanExecutor executor, String url)
            throws Exception {
        var result = new ArrayList<String>();
        try (var files = executor.listFiles(url)) {
            while (files.hasNext()) {
                result.add(files.next().getLocation());
            }
        }
        return result;
    }

    @Test
    void byteReadsAreLazyOrderedAndCloseStreams() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.write(tempDir.resolve("bytes %2F.bin"), new byte[] {0, 1, 2, 3});
            var whole = FileSlice.newBuilder().setUrl(url(file)).build();
            var range = whole.toBuilder().setRangeStart(1).setRangeEnd(3).build();
            var empty = whole.toBuilder().setRangeStart(4).setRangeEnd(4).build();
            var requests = new ArrayList<>(List.of(range, whole, empty));
            var reads = executor(fs, kernelAllocators).readBytes(requests);
            requests.clear();
            assertTrue(reads.hasNext());
            assertEquals(0, fs.totalOpens);
            assertEquals(0, fs.openStreams);
            assertArrayEquals(new byte[] {1, 2}, reads.next());
            assertEquals(1, fs.totalOpens);
            assertEquals(0, fs.openStreams);
            assertArrayEquals(new byte[] {0, 1, 2, 3}, reads.next());
            assertEquals(2, fs.totalOpens);
            assertArrayEquals(new byte[0], reads.next());
            assertEquals(3, fs.totalOpens);
            assertFalse(reads.hasNext());
            assertThrows(NoSuchElementException.class, reads::next);
            reads.close();
            assertFalse(fs.closed);

            var earlyClose = executor(fs, kernelAllocators).readBytes(List.of(whole));
            earlyClose.close();
            assertFalse(earlyClose.hasNext());
            assertThrows(NoSuchElementException.class, earlyClose::next);
            assertEquals(3, fs.totalOpens);
            assertEquals(0, fs.openStreams);
        }
    }

    @Test
    void byteReadsRejectInvalidRanges() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.writeString(tempDir.resolve("bytes.bin"), "data");
            var whole = FileSlice.newBuilder().setUrl(url(file)).build();
            var invalid = List.of(
                whole.toBuilder().setRangeStart(-1).build(),
                whole.toBuilder().setRangeStart(5).build(),
                whole.toBuilder().setRangeEnd(-1).build(),
                whole.toBuilder().setRangeEnd(5).build(),
                whole.toBuilder().setRangeStart(-1).setRangeEnd(1).build(),
                whole.toBuilder().setRangeStart(3).setRangeEnd(2).build(),
                whole.toBuilder().setRangeStart(0).setRangeEnd(5).build());
            for (var slice : invalid) {
                try (var reads = executor(fs, kernelAllocators).readBytes(List.of(slice))) {
                    assertThrows(IllegalArgumentException.class, reads::next);
                }
            }
            assertEquals(0, fs.totalOpens);
        }
    }

    @ParameterizedTest
    @MethodSource("openByteRanges")
    void byteReadsSupportOneSidedRanges(Long start, Long end, byte[] expected) throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.write(tempDir.resolve("bytes.bin"), new byte[] {0, 1, 2, 3});
            var slice = FileSlice.newBuilder().setUrl(url(file));
            if (start != null) {
                slice.setRangeStart(start);
            }
            if (end != null) {
                slice.setRangeEnd(end);
            }
            try (var reads = executor(fs, kernelAllocators).readBytes(List.of(slice.build()))) {
                assertArrayEquals(expected, reads.next());
                assertFalse(reads.hasNext());
            }
            assertEquals(0, fs.openStreams);
        }
    }

    private static Stream<Arguments> openByteRanges() {
        return Stream.of(
            Arguments.of(2L, null, new byte[] {2, 3}),
            Arguments.of(null, 2L, new byte[] {0, 1}),
            Arguments.of(0L, null, new byte[] {0, 1, 2, 3}),
            Arguments.of(null, 4L, new byte[] {0, 1, 2, 3}),
            Arguments.of(4L, null, new byte[0]),
            Arguments.of(null, 0L, new byte[0]));
    }

    @Test
    void byteReadsPropagateMissingFiles() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var missing = FileSlice.newBuilder().setUrl(url(tempDir.resolve("missing"))).build();
            try (var reads = executor(fs, kernelAllocators).readBytes(List.of(missing))) {
                var error = assertThrows(UncheckedIOException.class, reads::next);
                assertEquals(FileNotFoundException.class, error.getCause().getClass());
            }
            assertEquals(0, fs.openStreams);
        }
    }

    @Test
    void footerPreservesNestedLogicalTypesAndFieldIds() throws Exception {
        Path file = parquetFile("""
            message test {
              required int32 id = 7;
              optional binary name (UTF8);
              optional fixed_len_byte_array(8) amount (DECIMAL(18,2));
              optional int64 utc (TIMESTAMP(MICROS,true));
              optional int64 local (TIMESTAMP(MILLIS,false));
              optional group items (LIST) {
                repeated group list { optional binary element (UTF8); }
              }
              optional group lookup (MAP) {
                repeated group key_value { required binary key (UTF8); optional int64 value; }
              }
              optional group nested { required boolean flag; }
            }
            """);
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            var schema = executor.parquetFooter(executor.headFile(url(file)));
            assertEquals(8, schema.getFieldsCount());
            assertFalse(schema.getFields(0).getNullable());
            assertEquals(7, schema.getFields(0).getMetadataOrThrow("parquet.field.id").getNumber());
            assertEquals(18,
                schema.getFields(2).getDataType().getPrimitive().getDecimal().getPrecision());
            assertEquals(2,
                schema.getFields(2).getDataType().getPrimitive().getDecimal().getScale());
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP,
                schema.getFields(3).getDataType().getPrimitive().getSimple());
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ,
                schema.getFields(4).getDataType().getPrimitive().getSimple());
            var array = schema.getFields(5).getDataType().getArray();
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING,
                array.getElementType().getPrimitive().getSimple());
            assertTrue(array.getContainsNull());
            var map = schema.getFields(6).getDataType().getMap();
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING,
                map.getKeyType().getPrimitive().getSimple());
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG,
                map.getValueType().getPrimitive().getSimple());
            assertTrue(map.getValueContainsNull());
            assertFalse(schema.getFields(7).getDataType().getStruct().getFields(0).getNullable());
            assertEquals(0, fs.openStreams);
            assertFalse(fs.closed);
        }
    }

    @Test
    void footerRejectsUnsupportedLogicalTypesAndCorruptFiles() throws Exception {
        Path corrupt = Files.writeString(tempDir.resolve("corrupt.parquet"), "this is not parquet");
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            for (String schema : List.of(
                    "message test { optional int32 value (UINT_32); }",
                    "message test { optional int64 value (TIME_MICROS); }",
                    "message test { optional fixed_len_byte_array(17) value (DECIMAL(39,2)); }",
                    "message test { optional group value (MAP) { repeated group key_value {"
                        + " optional binary key (UTF8); optional int64 value; } } }",
                    "message test { optional group value (LIST) { optional int32 item; } }")) {
                Path unsupported = parquetFile(schema);
                assertThrows(UnsupportedOperationException.class,
                    () -> executor.parquetFooter(executor.headFile(url(unsupported))));
            }
            assertThrows(IOException.class,
                () -> executor.parquetFooter(executor.headFile(url(corrupt))));
            assertEquals(0, fs.openStreams);
            assertFalse(fs.closed);
        }
    }

    @Test
    void footerRejectsTruncatedInvalidLengthAndNegativeSize() throws Exception {
        Path tiny = Files.write(tempDir.resolve("tiny.parquet"), new byte[8]);
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            assertThrows(IOException.class,
                () -> executor.parquetFooter(executor.headFile(url(tiny))));
            for (int size : new int[] {-1, 0, 9999}) {
                byte[] contents = ByteBuffer.allocate(16).order(ByteOrder.LITTLE_ENDIAN)
                    .put(new byte[] {'P', 'A', 'R', '1'}).putInt(0).putInt(size)
                    .put(new byte[] {'P', 'A', 'R', '1'}).array();
                Path invalid = Files.write(tempDir.resolve("length-" + size + ".parquet"),
                    contents);
                var error = assertThrows(IOException.class,
                    () -> executor.parquetFooter(executor.headFile(url(invalid))));
                assertTrue(error.getMessage().contains(invalid.toString()));
                assertTrue(error.getCause() instanceof ParquetDecodingException);
                assertTrue(error.getCause().getMessage().contains("footer"));
            }
            var negative = executor.headFile(url(tiny)).toBuilder().setSize(-1).build();
            assertThrows(IllegalArgumentException.class, () -> executor.parquetFooter(negative));
            assertEquals(0, fs.openStreams);
        }
    }

    @Test
    void footerConvertsPhysicalPrimitivesAndLegacyLists() throws Exception {
        Path file = parquetFile("""
            message test {
              optional boolean bool;
              optional int32 int;
              optional int64 long;
              optional int96 timestamp;
              optional float float;
              optional double double;
              optional binary binary;
              optional fixed_len_byte_array(4) fixed;
              optional int32 byte (INT_8);
              optional int32 short (INT_16);
              optional int32 date (DATE);
              repeated int64 repeated;
              optional group legacy (LIST) { repeated int32 element; }
              optional group records (LIST) { repeated group array { required int32 id; } }
            }
            """);
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            var fields = executor.parquetFooter(executor.headFile(url(file))).getFieldsList();
            var expected = List.of("BOOLEAN", "INTEGER", "LONG", "TIMESTAMP", "FLOAT",
                "DOUBLE", "BINARY", "BINARY", "BYTE", "SHORT", "DATE");
            for (int index = 0; index < expected.size(); index++) {
                assertEquals(Schema.SimplePrimitiveType.valueOf(
                    "SIMPLE_PRIMITIVE_TYPE_" + expected.get(index)),
                    fields.get(index).getDataType().getPrimitive().getSimple());
            }
            assertFalse(fields.get(11).getDataType().getArray().getContainsNull());
            assertEquals(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER,
                fields.get(12).getDataType().getArray().getElementType()
                    .getPrimitive().getSimple());
            assertEquals("id", fields.get(13).getDataType().getArray().getElementType()
                .getStruct().getFields(0).getName());
            assertEquals(0, fs.openStreams);
        }
    }

    @Test
    void invalidUrlsAreRejectedByStorageCallbacks() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            var executor = executor(fs, kernelAllocators);
            for (String invalid : List.of("relative", "borrowed:opaque",
                    "borrowed:/path?query", "borrowed:/path#fragment")) {
                assertThrows(IllegalArgumentException.class, () -> executor.headFile(invalid));
                assertThrows(IllegalArgumentException.class, () -> executor.listFiles(invalid));
                try (var reads = executor.readBytes(
                        List.of(FileSlice.newBuilder().setUrl(invalid).build()))) {
                    assertThrows(IllegalArgumentException.class, reads::next);
                }
            }
            assertEquals(0, fs.openStreams);
        }
    }

    @Test
    void oversizedByteReadFailsBeforeOpeningStream() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.writeString(tempDir.resolve("bytes.bin"), "data");
            var whole = FileSlice.newBuilder().setUrl(url(file)).build();
            fs.reportedLength = (long) Integer.MAX_VALUE + 1;
            try (var reads = executor(fs, kernelAllocators).readBytes(List.of(whole))) {
                var error = assertThrows(IllegalArgumentException.class, reads::next);
                assertEquals("Byte range size 2147483648 exceeds maximum single read size of "
                    + "2147483647 bytes", error.getMessage());
                assertFalse(reads.hasNext());
            }
            assertEquals(0, fs.totalOpens);
            assertEquals(0, fs.openStreams);
        }
    }

    @Test
    void truncatedByteReadClosesStreamAndIterator() throws Exception {
        try (var fs = new BorrowedFileSystem(); var allocator = new RootAllocator();
             var kernelAllocators = AllocatorSet.under(allocator, "executor")) {
            Path file = Files.writeString(tempDir.resolve("bytes.bin"), "data");
            var whole = FileSlice.newBuilder().setUrl(url(file)).build();
            fs.truncateOnOpen = true;
            try (var reads = executor(fs, kernelAllocators).readBytes(List.of(whole))) {
                assertThrows(UncheckedIOException.class, reads::next);
                assertFalse(reads.hasNext());
            }
            assertEquals(0, fs.openStreams);
            assertFalse(fs.closed);
        }
    }

    private Path parquetFile(String schema) throws Exception {
        Path file = Files.createTempFile(tempDir, "footer-", ".parquet");
        var metadata = new ParquetMetadata(new FileMetaData(
            MessageTypeParser.parseMessageType(schema), Map.of(), "test"), List.of());
        var footer = new ByteArrayOutputStream();
        Util.writeFileMetaData(
            new ParquetMetadataConverter().toParquetMetadata(1, metadata), footer);
        // A real empty Parquet file: magic, Thrift footer, little-endian footer length, magic.
        try (var output = Files.newOutputStream(file)) {
            output.write(new byte[] {'P', 'A', 'R', '1'});
            footer.writeTo(output);
            output.write(ByteBuffer.allocate(4).order(ByteOrder.LITTLE_ENDIAN)
                .putInt(footer.size()).array());
            output.write(new byte[] {'P', 'A', 'R', '1'});
        }
        return file;
    }

    private static FileIOPlanExecutor executor(
            BorrowedFileSystem fs, AllocatorSet kernelAllocators) {
        return new FileIOPlanExecutor(
            new JsonHandler() {}, new ParquetHandler() {}, fs, kernelAllocators);
    }

    private static String url(Path path) {
        return "borrowed://" + path.toUri().getRawPath();
    }

    // An unregistered scheme proves the executor uses the supplied client instead of resolving one.
    private static final class BorrowedFileSystem extends RawLocalFileSystem {
        boolean closed;
        int openStreams;
        int totalOpens;
        long reportedLength = -1;
        boolean truncateOnOpen;
        BorrowedFileSystem() throws Exception {
            initialize(getUri(), new Configuration());
        }

        @Override
        public URI getUri() {
            return URI.create("borrowed:///");
        }

        @Override
        public FileStatus getFileStatus(org.apache.hadoop.fs.Path path) throws IOException {
            FileStatus status = super.getFileStatus(path);
            // RawLocalFileStatus lazily reads permissions using java.io.File's file-only URI API.
            return new FileStatus(reportedLength >= 0 ? reportedLength : status.getLen(),
                status.isDirectory(), status.getReplication(), status.getBlockSize(),
                status.getModificationTime(), status.getPath());
        }

        @Override
        public FSDataInputStream open(org.apache.hadoop.fs.Path path, int bufferSize)
                throws IOException {
            if (truncateOnOpen) {
                // Simulate a file truncated between stat and read.
                try (var output = super.create(path, true)) {
                    output.write(new byte[0]);
                }
            }
            var input = super.open(path, bufferSize);
            totalOpens++;
            openStreams++;
            return new FSDataInputStream(input) {
                @Override
                public void close() throws IOException {
                    try {
                        super.close();
                    } finally {
                        openStreams--;
                    }
                }
            };
        }

        @Override
        public void close() throws IOException {
            closed = true;
            super.close();
        }
    }
}
