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

package io.delta.kernel.exceptions;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class KernelExceptionTest {

    @Test
    void wrapperKernelExceptionIsASubclassOfShaded() {
        KernelException ex = new KernelException("boom");
        assertTrue(
                ex instanceof kerneljvm.io.delta.kernel.exceptions.KernelException,
                "wrapper KernelException must be assignable to shaded KernelException so"
                        + " catch (shaded.KernelException) still matches wrapper throws");
        assertEquals("boom", ex.getMessage());
    }

    @Test
    void wrapperKernelExceptionConstructorsAllWork() {
        assertNotNull(new KernelException());
        assertNotNull(new KernelException("boom"));
        assertNotNull(new KernelException(new RuntimeException("cause")));
        assertNotNull(new KernelException("boom", new RuntimeException("cause")));
    }

    @Test
    void tableNotFoundChainsThroughShaded() {
        TableNotFoundException ex = new TableNotFoundException("/table");
        // Matches shaded TableNotFoundException (direct parent).
        assertTrue(
                ex
                        instanceof
                        kerneljvm.io.delta.kernel.exceptions.TableNotFoundException);
        // Transitively matches shaded KernelException.
        assertTrue(
                ex instanceof kerneljvm.io.delta.kernel.exceptions.KernelException);
        assertTrue(ex.getMessage().contains("/table"));
    }

    @Test
    void tableNotFoundWithContextMentionsContext() {
        TableNotFoundException ex = new TableNotFoundException("/table", "from CHECK constraint");
        assertTrue(ex.getMessage().contains("from CHECK constraint"));

        RuntimeException cause = new RuntimeException("missing log");
        assertEquals(
            cause,
            new TableNotFoundException("/table", "snapshot load", cause).getCause());
    }

    @Test
    void unsupportedTableFeatureExposesShadedAccessors() {
        UnsupportedTableFeatureException ex =
                new UnsupportedTableFeatureException(
                        "/tbl", Collections.singleton("variantType"), "boom");
        assertTrue(
                ex
                        instanceof
                        kerneljvm.io.delta.kernel.exceptions
                                .UnsupportedTableFeatureException);
        assertEquals("/tbl", ex.getTablePath());
        assertEquals(Collections.singleton("variantType"), ex.getUnsupportedFeatures());
    }

  @Test
  void invalidTableExceptionChainsThroughShaded() {
    InvalidTableException ex = new InvalidTableException("/tbl", "missing _delta_log");
    assertTrue(ex instanceof kerneljvm.io.delta.kernel.exceptions.InvalidTableException);
    assertTrue(ex instanceof kerneljvm.io.delta.kernel.exceptions.KernelException);
    assertTrue(ex.getMessage().contains("/tbl"));
    assertTrue(ex.getMessage().contains("missing _delta_log"));

    RuntimeException cause = new RuntimeException("kernel failure");
    assertEquals(cause, new InvalidTableException("/tbl", "invalid", cause).getCause());
  }

    @Test
    void startVersionNotFoundChainsThroughShaded() {
        StartVersionNotFoundException ex = new StartVersionNotFoundException(
                "/table", 5L, Optional.of(10L));
        assertTrue(
                ex
                        instanceof
                        kerneljvm.io.delta.kernel.exceptions
                                .StartVersionNotFoundException);
        assertTrue(
                ex instanceof kerneljvm.io.delta.kernel.exceptions.KernelException);
        assertEquals("/table", ex.getTablePath());
        assertEquals(5L, ex.getStartVersionRequested());
        assertEquals(Optional.of(10L), ex.getEarliestAvailableVersion());
    }

    @Test
    void kernelEngineExceptionChainsThroughShaded() {
        KernelEngineException ex =
                new KernelEngineException("read manifest", new RuntimeException("io"));
        Object asObject = ex;
        assertTrue(
                asObject
                        instanceof
                        kerneljvm.io.delta.kernel.exceptions.KernelEngineException);
        // Not a KernelException (different root in the kernel hierarchy).
        assertFalse(
                asObject instanceof kerneljvm.io.delta.kernel.exceptions.KernelException);
        assertTrue(ex.getMessage().contains("read manifest"));
    }
}
