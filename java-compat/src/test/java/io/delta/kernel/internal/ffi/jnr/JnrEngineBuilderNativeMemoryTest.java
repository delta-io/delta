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

import io.delta.unified_kernel.internal.ffi.ErrorCallback;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;

import io.delta.kernel.defaults.engine.RestEndpointConfig;
import io.delta.kernel.defaults.engine.RestEngineConfig;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.lang.reflect.Field;

import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.internal.ffi.bindings.DeltaKernelLib;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleMutableFfiEngineBuilder;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.unified_kernel.internal.ffi.bindings.ScopedPointer;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertThrows;

/** Native-allocation regression tests for engine-builder failure cleanup. */
@JnrOnly
class JnrEngineBuilderNativeMemoryTest {

    private static final String TABLE_PATH = TestResourceUtil.getResourcePath(
        JnrEngineBuilderNativeMemoryTest.class, "/basic_append/delta");

    @Test
    void javaExceptionBeforeBuildDoesNotLeakBuilder() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "engine-builder Java failure before build", () -> {
                Runtime runtime = JnrEnv.runtime();
                DeltaKernelLib lib = JnrEnv.lib();
                try (FfiScope callbackScope = FfiScope.shared();
                        FfiScope localScope = FfiScope.confined()) {
                    ErrorCallback callback = new ErrorCallback(callbackScope, runtime);
                    ScopedPointer path = (ScopedPointer) localScope.allocUtf8(
                        FileUris.toKernelUrl(TABLE_PATH, PathEncoding.DECODED_PATH));
                    ExternResultHandleMutableFfiEngineBuilder builderResult =
                        new ExternResultHandleMutableFfiEngineBuilder(runtime);
                    lib.kernel_get_engine_builder(
                        path.pointer(), path.size(), callback.allocators(), builderResult);
                    Pointer builderPointer =
                        JnrErrors.unwrap("get_engine_builder", builderResult, callback);

                    assertThrows(IllegalStateException.class, () -> {
                        try (OwnedHandle<Pointer> ignored = OwnedHandle.acquire(
                                builderPointer, lib::free_engine_builder,
                                "test engine-builder handle")) {
                            throw new IllegalStateException("Java failure before build");
                        }
                    });
                }
            });
    }

    @Test
    void optionSetterFailureDoesNotLeakBuilder() throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "engine-builder option setter failure", () -> {
                Runtime runtime = JnrEnv.runtime();
                DeltaKernelLib lib = JnrEnv.lib();
                try (FfiScope callbackScope = FfiScope.shared();
                        FfiScope localScope = FfiScope.confined()) {
                    ErrorCallback callback = new ErrorCallback(callbackScope, runtime);
                    ScopedPointer path = (ScopedPointer) localScope.allocUtf8(
                        FileUris.toKernelUrl(TABLE_PATH, PathEncoding.DECODED_PATH));
                    ScopedPointer invalidKey = localScope.allocBytes(
                        new byte[] {(byte) 0xff});
                    ScopedPointer value = localScope.allocUtf8("value");
                    ExternResultHandleMutableFfiEngineBuilder builderResult =
                        new ExternResultHandleMutableFfiEngineBuilder(runtime);
                    lib.kernel_get_engine_builder(
                        path.pointer(), path.size(), callback.allocators(), builderResult);
                    Pointer builderPointer =
                        JnrErrors.unwrap("get_engine_builder", builderResult, callback);

                    try (OwnedHandle<Pointer> builderHandle = OwnedHandle.acquire(
                            builderPointer, lib::free_engine_builder,
                            "test engine-builder handle")) {
                        ExternResultHandleMutableFfiEngineBuilder optionResult =
                            new ExternResultHandleMutableFfiEngineBuilder(runtime);
                        assertThrows(RustKernelException.class, () ->
                            builderHandle.replace(
                                builder -> {
                                    lib.kernel_set_builder_option(
                                        builder,
                                        invalidKey.pointer(), invalidKey.size(),
                                        value.pointer(), value.size(),
                                        optionResult);
                                    return optionResult;
                                },
                                raw -> JnrErrors.unwrap(
                                    "builder_with_option", raw, callback)));
                    }
                }
            });
    }

    @Test
    void restSetterFailureDoesNotLeakBuilder() throws Throwable {
        RestEndpointConfig endpoint = endpointWithEmptyRequiredField();
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "engine-builder REST setter failure", () ->
                assertThrows(RustKernelException.class, () -> {
                    try (JnrRestEngine ignored = new JnrRestEngine(
                            "http://127.0.0.1:1", endpoint, RestEngineConfig.defaults())) {
                        // The intentionally invalid endpoint must fail in the native setter.
                    }
                }));
    }

    @Test
    void buildFailureConsumesBuilderWithoutLeak() throws Throwable {
        RestEngineConfig invalidHeader = RestEngineConfig.builder()
            .header("X-Invalid", "line one\nline two")
            .build();
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "engine-builder build failure", () ->
                assertThrows(RustKernelException.class, () -> {
                    try (JnrRestEngine ignored = new JnrRestEngine(
                            "http://127.0.0.1:1", validEndpoint(), invalidHeader)) {
                        // The invalid header must fail after builder_build consumes the builder.
                    }
                }));
    }

    private static RestEndpointConfig endpointWithEmptyRequiredField()
            throws ReflectiveOperationException {
        RestEndpointConfig endpoint = validEndpoint();
        Field field = RestEndpointConfig.class.getDeclaredField("pageTokenParam");
        field.setAccessible(true);
        field.set(endpoint, "");
        return endpoint;
    }

    private static RestEndpointConfig validEndpoint() {
        return RestEndpointConfig.builder()
            .filesPrefix("files")
            .directoriesPrefix("directories")
            .pageTokenParam("page_token")
            .startFromParam("start_from")
            .recursiveParam("recursive")
            .overwriteParam("overwrite")
            .contentsField("contents")
            .nextPageTokenField("nextPageToken")
            .entryPathField("path")
            .entrySizeField("fileSize")
            .entryIsDirectoryField("isDirectory")
            .entryLastModifiedField("lastModified")
            .build();
    }
}
