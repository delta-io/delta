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

import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;

import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Engine-builder lifecycle tests that exercise the public dropin API only,
 * so the same coverage runs under both the JVM and JNR backends.
 */
@BackendParameterized
class EngineBuilderLifecycleTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(EngineBuilderLifecycleTest.class, "/basic_append/delta");

    /** A {@link DefaultEngine.Builder} flips its consumed flag after a successful build. */
    @Test
    void testBuilderConsumedAfterBuild() throws Exception {
        DefaultEngine.Builder builder = DefaultEngine.builder(BASIC_APPEND_PATH);
        Engine engine = builder.build();
        ((AutoCloseable) engine).close();

        IllegalStateException ex = assertThrows(IllegalStateException.class, builder::build);
        assertTrue(ex.getMessage().contains("already been consumed"));
    }

    /**
     * The built engine survives an error returned by a later native call. Originally a
     * regression test for a use-after-free on the per-call error-allocator stub;
     * the contract holds for any backend: a kernel error after build() must surface
     * as a typed exception (here {@link TableNotFoundException} carrying the
     * {@link RustKernelException} cause), not crash the JVM.
     */
    @Test
    void testBuiltEngineSurvivesPostBuildErrorPath() throws Exception {
        DefaultEngine.Builder builder = DefaultEngine.builder(BASIC_APPEND_PATH);
        try (Engine engine = (Engine) builder.build()) {
            TableNotFoundException ex = assertThrows(TableNotFoundException.class, () ->
                TableManager.loadSnapshot(engine, "/this/path/does/not/exist"));
            assertNotNull(ex.getMessage(), "expected error message from kernel");
            assertInstanceOf(RustKernelException.class, ex.getCause());
        }
    }
}
