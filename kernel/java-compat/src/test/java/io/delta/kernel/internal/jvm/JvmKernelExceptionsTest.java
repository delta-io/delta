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

package io.delta.kernel.internal.jvm;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link JvmKernelExceptions#translate}, the single mapping every JVM-backend
 * kernel-facing boundary (snapshot load, commit range, transaction build/commit) uses to re-throw
 * a thrown {@code kerneljvm.io.delta.kernel.exceptions.*} as its drop-in wrapper so callers
 * catching {@code io.delta.kernel.exceptions.*} match it at runtime.
 *
 * <p>Subtypes whose kerneljvm form exposes the needed accessors are reconstructed as their specific
 * wrapper (type preserved); the rest fold to the wrapper base with message + cause preserved.
 *
 * <p>Pure-logic test -- no engine, no native lib.
 */
@BackendParameterized
class JvmKernelExceptionsTest {

    @Test
    void translate_unsupportedProtocol_reconstructsWrapperWithFields() {
        kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException raised =
            new kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException(
                "/table", 4, 7,
                kerneljvm.io.delta.kernel.exceptions.UnsupportedProtocolVersionException
                    .ProtocolVersionType.READER);

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(
            translated instanceof io.delta.kernel.exceptions.UnsupportedProtocolVersionException);
        io.delta.kernel.exceptions.UnsupportedProtocolVersionException wrapper =
            (io.delta.kernel.exceptions.UnsupportedProtocolVersionException) translated;
        assertEquals(4, wrapper.getVersion());
        assertEquals(
            io.delta.kernel.exceptions.UnsupportedProtocolVersionException
                .ProtocolVersionType.READER,
            wrapper.getVersionType());
        assertSame(raised, wrapper.getCause(),
            "the original kerneljvm exception must be chained as cause so consumers that walk the "
                + "cause chain for the kerneljvm type (e.g. DeltaV2MicroBatchStream) find it");
    }

    @Test
    void translate_unsupportedTableFeature_reconstructsWrapperWithFields() {
        kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException raised =
            new kerneljvm.io.delta.kernel.exceptions.UnsupportedTableFeatureException(
                "/tbl", Collections.singleton("variantType"), "unsupported");

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(
            translated instanceof io.delta.kernel.exceptions.UnsupportedTableFeatureException);
        io.delta.kernel.exceptions.UnsupportedTableFeatureException wrapper =
            (io.delta.kernel.exceptions.UnsupportedTableFeatureException) translated;
        assertEquals("/tbl", wrapper.getTablePath());
        assertEquals(Collections.singleton("variantType"), wrapper.getUnsupportedFeatures());
    }

    @Test
    void translate_futureVersion_preservesTypeMessageAndCause() {
        kerneljvm.io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException raised =
            new kerneljvm.io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException(
                "requested version 5 exceeds catalog version 4");

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertEquals(io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException.class,
            translated.getClass());
        assertTrue(translated instanceof io.delta.kernel.exceptions.KernelException);
        assertEquals(raised.getMessage(), translated.getMessage());
        assertSame(raised, translated.getCause());
    }

    @Test
    void translate_startVersionNotFound_reconstructsWrapperWithFields() {
        kerneljvm.io.delta.kernel.exceptions.StartVersionNotFoundException raised =
            new kerneljvm.io.delta.kernel.exceptions.StartVersionNotFoundException(
                "/tbl", 5L, Optional.of(10L));

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(
            translated instanceof io.delta.kernel.exceptions.StartVersionNotFoundException);
        io.delta.kernel.exceptions.StartVersionNotFoundException wrapper =
            (io.delta.kernel.exceptions.StartVersionNotFoundException) translated;
        assertEquals("/tbl", wrapper.getTablePath());
        assertEquals(5L, wrapper.getStartVersionRequested());
        assertEquals(Optional.of(10L), wrapper.getEarliestAvailableVersion());
    }

    @Test
    void translate_tableNotFound_reconstructsWrapperWithTablePath() {
        kerneljvm.io.delta.kernel.exceptions.TableNotFoundException raised =
            new kerneljvm.io.delta.kernel.exceptions.TableNotFoundException("/tbl");

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(translated instanceof io.delta.kernel.exceptions.TableNotFoundException,
            "TableNotFoundException must be preserved as its wrapper type, not folded to base");
        assertEquals("/tbl",
            ((io.delta.kernel.exceptions.TableNotFoundException) translated).getTablePath());
    }

    @Test
    void translate_concurrentTransaction_reconstructsWrapperWithCause() {
        kerneljvm.io.delta.kernel.exceptions.ConcurrentTransactionException raised =
            new kerneljvm.io.delta.kernel.exceptions.ConcurrentTransactionException("app-1", 3L, 0L);

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(
            translated instanceof io.delta.kernel.exceptions.ConcurrentTransactionException,
            "ConcurrentTransactionException must be preserved as its wrapper type");
        assertSame(raised, translated.getCause(),
            "the kerneljvm form has no getters, so the original is chained as cause");
    }

    @Test
    void translate_concurrentWrite_reconstructsWrapperWithCause() {
        kerneljvm.io.delta.kernel.exceptions.ConcurrentWriteException raised =
            new kerneljvm.io.delta.kernel.exceptions.ConcurrentWriteException("conflict");

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(translated instanceof io.delta.kernel.exceptions.ConcurrentWriteException);
        assertSame(raised, translated.getCause());
        assertEquals("conflict", translated.getMessage());
    }

    @Test
    void translate_maxCatalogVersion_preservesWrapperTypeMessageAndCause() {
        kerneljvm.io.delta.kernel.exceptions.MaxCatalogVersionException raised =
            new kerneljvm.io.delta.kernel.exceptions.MaxCatalogVersionException("catalog mismatch");
        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertEquals(io.delta.kernel.exceptions.MaxCatalogVersionException.class,
            translated.getClass());
        assertTrue(translated instanceof io.delta.kernel.exceptions.KernelException);
        assertEquals(raised.getMessage(), translated.getMessage());
        assertSame(raised, translated.getCause());
    }

    @Test
    void translate_baseKernelException_toWrapperBase_chainsCause() {
        kerneljvm.io.delta.kernel.exceptions.KernelException raised =
            new kerneljvm.io.delta.kernel.exceptions.KernelException(
                "Must provide maxCatalogVersion for catalogManaged tables");

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(translated instanceof io.delta.kernel.exceptions.KernelException,
            "must be re-typed to the wrapper base so catch (io.delta...KernelException) matches");
        assertSame(raised, translated.getCause(),
            "the wrapper base must chain the original kerneljvm exception as its cause");
        assertEquals(raised.getMessage(), translated.getMessage());
        assertEquals(io.delta.kernel.exceptions.KernelException.class, translated.getClass());
    }

    @Test
    void translate_unreconstructableSubtype_foldsToWrapperBaseWithCause() {
        // InvalidTableException stores nothing and exposes no accessors, so it cannot be rebuilt as
        // its specific wrapper; it folds to the wrapper base with message + cause preserved.
        kerneljvm.io.delta.kernel.exceptions.InvalidTableException raised =
            new kerneljvm.io.delta.kernel.exceptions.InvalidTableException(
                "/tbl", "corrupt _delta_log");

        kerneljvm.io.delta.kernel.exceptions.KernelException translated =
            JvmKernelExceptions.translate(raised);

        assertTrue(translated instanceof io.delta.kernel.exceptions.KernelException);
        assertFalse(translated instanceof io.delta.kernel.exceptions.InvalidTableException);
        assertSame(raised, translated.getCause(), "the original must be chained as cause");
        assertEquals(raised.getMessage(), translated.getMessage());
    }
}
