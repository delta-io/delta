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

import java.nio.file.Path;
import java.util.List;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.nativeapi.CreateTableTransactionBuilder;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.internal.ffi.CreateTableFFI;
import io.delta.unified_kernel.internal.ffi.KernelErrors;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransactionBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.unified_kernel.internal.ffi.bindings.KernelStringSlice;
import io.delta.unified_kernel.internal.schema.StructTypeVisitor;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.visitor.schema.KernelSchemaVisitor;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import jnr.ffi.Pointer;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Rust-allocation regression tests for CREATE TABLE layout setters and ownership transfer. */
@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class JnrCreateTableLayoutNativeMemoryTest {
    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true)
        .add("parent", new StructType()
            .add("id", IntegerType.INTEGER, true)
            .add("name", StringType.STRING, true), true);

    @TempDir Path tempDir;

    @ParameterizedTest(name = "clustering={0}")
    @ValueSource(booleans = {false, true})
    void layoutReplacementAndBuildRestoreNativeMemoryBaseline(boolean clustering) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("layout replacement " + clustering, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    CreateTableTransactionBuilder builder = newBuilder(engine)) {
                setColumns(builder, "id", !clustering);
                setColumns(builder, "name", clustering);
                try (var transaction = builder.build(engine)) {
                    assertThrows(APIException.class,
                        () -> setColumns(builder, "name", clustering));
                }
            }
        });
    }

    @ParameterizedTest(name = "clustering={0}")
    @ValueSource(booleans = {false, true})
    void abandonedLayoutRestoresNativeMemoryBaseline(boolean clustering) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("abandoned layout " + clustering, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    CreateTableTransactionBuilder builder = newBuilder(engine)) {
                setColumns(builder, "name", clustering);
            }
        });
    }

    @ParameterizedTest(name = "clustering={0}")
    @ValueSource(booleans = {false, true})
    void failedLayoutBuildRestoresNativeMemoryBaseline(boolean clustering) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak("failed layout build " + clustering, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    CreateTableTransactionBuilder builder = newBuilder(engine)) {
                setColumns(builder, "missing", clustering);
                assertThrows(KernelException.class, () -> builder.build(engine));
                assertThrows(APIException.class,
                    () -> setColumns(builder, "name", clustering));
                assertDoesNotThrow(builder::close);
            }
        });
    }

    @ParameterizedTest(name = "clustering={0}")
    @ValueSource(booleans = {false, true})
    void rejectedLayoutSliceRestoresNativeMemoryBaseline(boolean clustering) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "rejected layout slice " + clustering, () -> {
            try (JnrDefaultEngine engine = NativeMemoryAssertions.newMemoryTestEngine();
                    FfiScope scope = FfiScope.confined()) {
                String url = tempDir.toUri().toString();
                var schema = SchemaValueVisitor.convert(SCHEMA, KernelSchemaVisitor.INSTANCE);
                try (OwnedHandle<Pointer> builder = OwnedHandle.acquire(
                        engine.unifiedEngine().withMaterializedHandle(url, handle ->
                            CreateTableFFI.createBuilder(url, schema, StructTypeVisitor.INSTANCE,
                                "layout-memory-test", false, handle)),
                        CreateTableFFI::freeBuilder, "test layout builder")) {
                    // Java strings cannot express invalid UTF-8. Exercise the consuming ABI.
                    var columns = KernelStringSlice.allocArray(scope, new String[] {"name"});
                    columns.pointer().getPointer(0).putByte(0, (byte) 0xff);
                    Pointer columnPaths = clustering
                        ? scope.alloc(FfiScope.SLICE_BYTES).pointer() : null;
                    if (clustering) {
                        columnPaths.putPointer(0, columns.pointer());
                        columnPaths.putLong(Long.BYTES, 1);
                    }
                    var result = new ExternResultHandleExclusiveCreateTableTransactionBuilder(
                        JnrEnv.runtime());
                    var failure = assertThrows(RustKernelException.class,
                        () -> engine.withHandle(engineHandle -> {
                            builder.replace(pointer -> {
                                if (clustering) {
                                    JnrEnv.lib()
                                        .kernel_create_table_txn_builder_with_clustering_columns(
                                            pointer, columnPaths, 1, engineHandle, result);
                                } else {
                                    JnrEnv.lib()
                                        .kernel_create_table_txn_builder_with_partition_columns(
                                            pointer, columns.pointer(), 1, engineHandle, result);
                                }
                                return result;
                            }, raw -> KernelErrors.unwrapEngineHandleResult(
                                "layout setter", engine.unifiedEngine(), raw));
                            return null;
                        }));
                    assertEquals(KernelError.Utf8Error, failure.kind());
                    assertFalse(builder.ownsPointer());
                    assertThrows(IllegalStateException.class,
                        () -> builder.borrow(pointer -> pointer));
                    assertDoesNotThrow(builder::close);
                }
            }
        });
    }

    private CreateTableTransactionBuilder newBuilder(JnrDefaultEngine engine) {
        return JnrCreateTableTransactionBuilder.create(
            engine, tempDir.toString(), SCHEMA, "layout-memory-test");
    }

    private static void setColumns(
            CreateTableTransactionBuilder builder, String column, boolean clustering) {
        if (clustering) {
            builder.withClusteringColumns(List.of(new Column(new String[] {"parent", column})));
        } else {
            builder.withPartitionColumns(List.of(column));
        }
    }
}
