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

import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;
import io.delta.unified_kernel.internal.ffi.EngineDataImpl;
import io.delta.unified_kernel.internal.ffi.ExternResult;
import io.delta.unified_kernel.internal.ffi.FfiRuntime;
import io.delta.kernel.util.JnrOnly;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.OutOfMemoryException;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Every Arrow C-data export handed to {@code get_engine_data} must be released exactly once.
 *
 * <p>The shim moves the {@code FFI_ArrowArray} into the kernel, and the kernel only borrows the
 * {@code FFI_ArrowSchema}, so the Java side must call the schema's release callback. A missed
 * release keeps each schema node's private data alive through a JNI global reference, and its
 * format/name buffers stay allocated. That memory belongs to Arrow Java, so the Rust allocator
 * gauge in {@link NativeMemoryAssertions} cannot see it: each test also builds the vectors in one
 * allocator and the exports in a child of it, then checks both are empty, which holds only if
 * every release callback ran. Cases that call into the kernel also run under
 * {@link NativeMemoryAssertions#assertNoNativeMemoryLeak}, which checks that the kernel frees the
 * engine data or error it allocated.
 */
@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class EngineDataArrowReleaseNativeMemoryTest {

    /** Five schema nodes: the root struct, two leaves, one nested struct and its leaf. */
    private static final Schema SCHEMA = new Schema(List.of(
        new Field("path", FieldType.notNullable(new ArrowType.Utf8()), null),
        new Field("size", FieldType.notNullable(new ArrowType.Int(64, true)), null),
        new Field("stats", FieldType.nullable(new ArrowType.Struct()), List.of(
            new Field("numRecords", FieldType.nullable(new ArrowType.Int(64, true)), null)))));

    @Test
    void successfulHandoffReleasesTheBorrowedSchema() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("successful engine-data handoff", () -> {
            try (BufferAllocator vectors = new RootAllocator();
                 BufferAllocator exports = exportAllocator(vectors)) {
                try (VectorSchemaRoot root = batch(vectors)) {
                    ArrowFFIData ffiData = ArrowFFIData.exportFfiBatch(exports, root);
                    EngineDataImpl.getEngineData(null, ffiData).close();
                }
                assertNothingAllocated(vectors, exports);
            }
        });
    }

    @Test
    void theShimMovesTheArrayAndOnlyBorrowsTheSchema() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("shim handoff", () -> {
            try (BufferAllocator vectors = new RootAllocator();
                 BufferAllocator exports = exportAllocator(vectors)) {
                long[] releaseAfterCall = new long[2];
                try (VectorSchemaRoot root = batch(vectors)) {
                    ArrowFFIData ffiData = ArrowFFIData.exportFfiBatch(exports, root);
                    handOffToTheKernel(ffiData, releaseAfterCall).close();
                }
                assertEquals(0, releaseAfterCall[0], "the shim left the moved array armed");
                assertNotEquals(0, releaseAfterCall[1], "the schema was released during the call");
                assertNothingAllocated(vectors, exports);
            }
        });
    }

    @Test
    void kernelErrorReleasesTheArrayAndTheSchema() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("engine-data kernel error", () -> {
            try (BufferAllocator vectors = new RootAllocator();
                 BufferAllocator exports = exportAllocator(vectors)) {
                long[] releaseAfterCall = new long[2];
                try (VectorSchemaRoot root = batch(vectors);
                     ArrowBuf unsupported = unsupportedFormat(vectors)) {
                    ArrowFFIData ffiData = ArrowFFIData.exportFfiBatch(exports, root);
                    setRootFormat(ffiData.getSchema(), unsupported);
                    RustKernelException failure = assertThrows(RustKernelException.class,
                        () -> handOffToTheKernel(ffiData, releaseAfterCall));
                    assertTrue(failure.getMessage().contains("not supported"),
                        failure.getMessage());
                }
                assertEquals(0, releaseAfterCall[0], "the shim left the moved array armed");
                assertNothingAllocated(vectors, exports);
            }
        });
    }

    @Test
    void cleanupFailureIsSuppressedUnderTheKernelError() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("engine-data cleanup failure", () -> {
            try (BufferAllocator vectors = new RootAllocator();
                 BufferAllocator exports = exportAllocator(vectors)) {
                IllegalStateException closeFailure =
                    new IllegalStateException("injected close failure");
                try (VectorSchemaRoot root = batch(vectors);
                     ArrowBuf unsupported = unsupportedFormat(vectors)) {
                    ArrowFFIData exported = ArrowFFIData.exportFfiBatch(exports, root);
                    setRootFormat(exported.getSchema(), unsupported);
                    ArrowFFIData failingClose =
                        new ArrowFFIData(exported.getArray(), exported.getSchema()) {
                            @Override
                            public void close() {
                                super.close();
                                throw closeFailure;
                            }
                        };
                    RustKernelException failure = assertThrows(RustKernelException.class,
                        () -> EngineDataImpl.getEngineData(null, failingClose));
                    assertArrayEquals(new Throwable[] {closeFailure}, failure.getSuppressed());
                }
                assertNothingAllocated(vectors, exports);
            }
        });
    }

    @Test
    void failureBeforeHandoffReleasesTheArrayAndTheSchema() {
        try (BufferAllocator vectors = new RootAllocator();
             BufferAllocator exports = exportAllocator(vectors)) {
            IllegalStateException injected =
                new IllegalStateException("injected pre-downcall failure");
            try (VectorSchemaRoot root = batch(vectors)) {
                ArrowFFIData ffiData = ArrowFFIData.exportFfiBatch(exports, root);
                IllegalStateException failure = assertThrows(IllegalStateException.class, () ->
                    EngineDataImpl.getEngineData(
                        null,
                        ffiData,
                        (array, schema, errorCallback, result) -> {
                            throw injected;
                        },
                        ignored -> { }));
                assertSame(injected, failure);
            }
            assertNothingAllocated(vectors, exports);
        }
    }

    @Test
    void nullHandleAfterTheMoveReleasesOnlyTheSchema() {
        try (BufferAllocator vectors = new RootAllocator();
             BufferAllocator exports = exportAllocator(vectors)) {
            AtomicInteger destructorCalls = new AtomicInteger();
            try (VectorSchemaRoot root = batch(vectors);
                 ArrowArray kernelCopy = ArrowArray.allocateNew(vectors)) {
                ArrowFFIData ffiData = ArrowFFIData.exportFfiBatch(exports, root);
                NullPointerException failure = assertThrows(NullPointerException.class, () ->
                    EngineDataImpl.getEngineData(
                        null,
                        ffiData,
                        (array, schema, errorCallback, result) -> {
                            // Move the array as the shim does, then return OK with no handle.
                            kernelCopy.save(ffiData.getArray().snapshot());
                            ffiData.getArray().markReleased();
                            result.tag.set(ExternResult.TAG_OK);
                        },
                        ignored -> destructorCalls.incrementAndGet()));
                assertEquals("get_engine_data returned a null handle", failure.getMessage());
                assertEquals(0, destructorCalls.get());
                assertNotEquals(0, exports.getAllocatedMemory(),
                    "the moved array was released before its new owner dropped it");
                kernelCopy.release();
            }
            assertNothingAllocated(vectors, exports);
        }
    }

    @Test
    void exportFailureAfterTheSchemaExportReleasesIt() {
        try (BufferAllocator vectors = new RootAllocator();
             VectorSchemaRoot root = batch(vectors)) {
            // Measure what the schema export alone takes, then cap an export allocator at exactly
            // that, so the schema export succeeds and allocating the FFI array struct fails.
            long schemaExportBytes;
            try (BufferAllocator probe = vectors.newChildAllocator("probe", 0, Long.MAX_VALUE)) {
                ArrowSchema schema = ArrowSchema.allocateNew(probe);
                Data.exportSchema(probe, root.getSchema(), null, schema);
                schemaExportBytes = probe.getAllocatedMemory();
                schema.release();
                schema.close();
            }
            try (BufferAllocator export =
                     vectors.newChildAllocator("export", 0, schemaExportBytes)) {
                assertThrows(OutOfMemoryException.class,
                    () -> ArrowFFIData.exportFfiBatch(export, root));
                assertEquals(0, export.getAllocatedMemory(),
                    "schema export buffers still allocated after a failed exportFfiBatch");
            }
        }
    }

    /**
     * Hand {@code ffiData} to the real {@code get_engine_data} and record the release callbacks
     * the shim left in the caller's array and schema structs (0 means marked released).
     */
    private static EngineDataImpl handOffToTheKernel(
            ArrowFFIData ffiData, long[] releaseAfterCall) {
        return EngineDataImpl.getEngineData(
            null,
            ffiData,
            (array, schema, errorCallback, result) -> {
                FfiRuntime.lib().kernel_get_engine_data(
                    array, schema, errorCallback.allocators(), result);
                releaseAfterCall[0] = ffiData.getArray().snapshot().release;
                releaseAfterCall[1] = ffiData.getSchema().snapshot().release;
                // If the shim stopped moving the array, close() would release it a second time
                // and crash the JVM; disarm it so the caller's assertion reports the regression.
                ffiData.getArray().markReleased();
            },
            handle -> FfiRuntime.lib().free_engine_data(handle));
    }

    /** A NUL-terminated format string that arrow-rs rejects, so {@code from_ffi} fails. */
    private static ArrowBuf unsupportedFormat(BufferAllocator allocator) {
        byte[] format = {'?', 0};
        ArrowBuf buffer = allocator.buffer(format.length);
        buffer.setBytes(0, format);
        return buffer;
    }

    /**
     * Point the exported root schema at {@code format}. The release callback frees the schema's
     * private data and never reads the struct's format pointer, so the export stays releasable.
     */
    private static void setRootFormat(ArrowSchema schema, ArrowBuf format) {
        ArrowSchema.Snapshot snapshot = schema.snapshot();
        snapshot.format = format.memoryAddress();
        schema.save(snapshot);
    }

    private static BufferAllocator exportAllocator(BufferAllocator vectors) {
        return vectors.newChildAllocator("exports", 0, Long.MAX_VALUE);
    }

    private static void assertNothingAllocated(BufferAllocator vectors, BufferAllocator exports) {
        assertEquals(0, exports.getAllocatedMemory(), "Arrow exports leaked");
        assertEquals(0, vectors.getAllocatedMemory(), "Arrow vector buffers leaked");
    }

    private static VectorSchemaRoot batch(BufferAllocator allocator) {
        VectorSchemaRoot root = VectorSchemaRoot.create(SCHEMA, allocator);
        root.allocateNew();
        VarCharVector path = (VarCharVector) root.getVector("path");
        BigIntVector size = (BigIntVector) root.getVector("size");
        StructVector stats = (StructVector) root.getVector("stats");
        BigIntVector numRecords = (BigIntVector) stats.getChild("numRecords");
        for (int i = 0; i < 3; i++) {
            path.setSafe(i, ("part-" + i + ".parquet").getBytes(StandardCharsets.UTF_8));
            size.setSafe(i, 100L + i);
            stats.setIndexDefined(i);
            numRecords.setSafe(i, 10L * i);
        }
        root.setRowCount(3);
        return root;
    }
}
