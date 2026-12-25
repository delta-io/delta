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

package io.delta.kernel.spi;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Validates {@link KernelBackend#resolveOnce()} precedence rules. The tests use the
 * pure-function form so they can run from a single test JVM without colliding with the
 * cached {@link KernelBackend#resolve()} holder.
 */
@BackendParameterized
class KernelBackendSelectionTest {

    private String savedProperty;

    @BeforeEach
    void saveProperty() {
        savedProperty = System.getProperty(KernelBackend.SYSTEM_PROPERTY);
    }

    @AfterEach
    void restoreProperty() {
        if (savedProperty == null) {
            System.clearProperty(KernelBackend.SYSTEM_PROPERTY);
        } else {
            System.setProperty(KernelBackend.SYSTEM_PROPERTY, savedProperty);
        }
    }

    @Test
    void defaultsToJnrWhenUnset() {
        // No system property and no env var -> JNR (the Rust kernel) is the default.
        // The pure-JVM backend is opt-in via -Ddelta.kernel.engine=jvm.
        System.clearProperty(KernelBackend.SYSTEM_PROPERTY);
        assertEquals(KernelBackend.JNR, KernelBackend.resolveOnce());
    }

    @Test
    void systemPropertyJvmIsHonored() {
        System.setProperty(KernelBackend.SYSTEM_PROPERTY, "jvm");
        assertEquals(KernelBackend.JVM, KernelBackend.resolveOnce());
    }

    @Test
    void systemPropertyJnrOptsIn() {
        System.setProperty(KernelBackend.SYSTEM_PROPERTY, "jnr");
        assertEquals(KernelBackend.JNR, KernelBackend.resolveOnce());
    }

    @Test
    void legacyFfmFfiValuesAreRejected() {
        // "ffm"/"ffi" are rejected, not aliased to JNR: stale callers fail loud rather
        // than silently re-routing.
        for (String legacy : new String[] {"ffm", "ffi", "  FFM  "}) {
            System.setProperty(KernelBackend.SYSTEM_PROPERTY, legacy);
            assertThrows(IllegalStateException.class, KernelBackend::resolveOnce,
                "legacy value '" + legacy + "' must be rejected, not aliased to JNR");
        }
    }

    @Test
    void unknownBackendThrows() {
        System.setProperty(KernelBackend.SYSTEM_PROPERTY, "rust2");
        IllegalStateException ex = assertThrows(IllegalStateException.class,
            KernelBackend::resolveOnce);
        // The message must enumerate the known backends so misconfigurations are easy to
        // diagnose without grepping the source. (Use JUnit assertTrue, not Java `assert`,
        // so this is checked even when -ea is not on the command line.)
        String msg = ex.getMessage();
        assertTrue(msg.contains("rust2"), "message should echo the bad value: " + msg);
        assertTrue(msg.contains("jvm"), "message should list jvm: " + msg);
        assertTrue(msg.contains("jnr"), "message should list jnr: " + msg);
    }

    @Test
    void backendIdsAreStable() {
        // The id is the contract with consumers' system property values; treat it as
        // public API and pin the values explicitly.
        assertEquals("jvm", KernelBackend.JVM.id());
        assertEquals("jnr", KernelBackend.JNR.id());
    }

    @Test
    void spiLoaderResolvesJnrBackendToJnrTableManager() {
        // Round-trip the META-INF/services registration: SpiLoader keyed on the
        // resolved backend id must hand back JnrTableManagerSpi specifically.
        // Guards against a renamed class or a missing service line silently
        // re-routing -Ddelta.kernel.engine=jnr to the wrong implementation.
        TableManagerSpi spi = SpiLoader.loadFor(
            TableManagerSpi.class, TableManagerSpi::backend, "jnr");
        assertEquals("jnr", spi.backend(),
            "JNR TableManagerSpi must self-tag with backend=jnr");
        assertEquals(
            "io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi",
            spi.getClass().getName(),
            "META-INF/services should map backend=jnr to JnrTableManagerSpi");
    }

    @Test
    void spiLoaderResolvesJnrBackendToJnrUCCatalogManagedClient() {
        // Round-trip the UCCatalogManagedClientSpi registration for the native backend.
        UCCatalogManagedClientSpi spi = SpiLoader.loadFor(
            UCCatalogManagedClientSpi.class, UCCatalogManagedClientSpi::backend, "jnr");
        assertEquals("jnr", spi.backend(),
            "JNR UCCatalogManagedClientSpi must self-tag with backend=jnr");
        assertEquals(
            "io.delta.kernel.internal.ffi.jnr.spi.JnrUCCatalogManagedClientSpi",
            spi.getClass().getName(),
            "META-INF/services should map backend=jnr to JnrUCCatalogManagedClientSpi");
    }

    @Test
    void spiLoaderResolvesJvmBackendToJvmUCCatalogManagedClient() {
        // The JVM service line is otherwise unexercised by the parameterized suites; pin it
        // so a renamed/missing JVM provider fails loud.
        UCCatalogManagedClientSpi spi = SpiLoader.loadFor(
            UCCatalogManagedClientSpi.class, UCCatalogManagedClientSpi::backend, "jvm");
        assertEquals("jvm", spi.backend(),
            "JVM UCCatalogManagedClientSpi must self-tag with backend=jvm");
        assertEquals(
            "io.delta.kernel.internal.jvm.spi.JvmUCCatalogManagedClientSpi",
            spi.getClass().getName(),
            "META-INF/services should map backend=jvm to JvmUCCatalogManagedClientSpi");
    }
}
