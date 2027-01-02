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

import io.delta.unified_kernel.internal.ffi.PlanExecutorImpl;

import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.MockFilesystemPlanExecutor;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Verifies that {@link PlanExecutorImpl}'s handle is freed by {@code close()} or transferred
 * to the kernel, never both.
 */
@JnrOnly
class JnrPlanExecutorLifecycleTest {

    @Test
    void secondCloseIsANoOp() {
        PlanExecutorImpl executor = new PlanExecutorImpl(new MockFilesystemPlanExecutor());
        executor.close();
        // A second free of the same handle would be a double drop on the Rust side.
        assertDoesNotThrow(executor::close);
    }

    @Test
    void handleAfterCloseThrows() {
        PlanExecutorImpl executor = new PlanExecutorImpl(new MockFilesystemPlanExecutor());
        executor.close();
        assertThrows(
            IllegalStateException.class, () -> executor.consumeHandle(handle -> null));
    }

    @Test
    void consumeFailureBeforeNativeEntryLeavesExecutorOwned() {
        try (PlanExecutorImpl executor =
                new PlanExecutorImpl(new MockFilesystemPlanExecutor())) {
            assertThrows(IllegalStateException.class,
                () -> executor.consumeHandle(handle -> {
                    throw new IllegalStateException("failed before native entry");
                }));
            assertDoesNotThrow(() -> executor.consumeHandle(handle -> null));
        }
    }
}
