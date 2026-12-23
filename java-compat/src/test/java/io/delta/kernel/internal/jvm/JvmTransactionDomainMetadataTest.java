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

import io.delta.kernel.engine.Engine;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link JvmTransaction}'s domain-metadata delegation. The wrapper must forward
 * {@link JvmTransaction#withDomainMetadataAdded(String, String)} / {@link
 * JvmTransaction#withDomainMetadataRemoved(String)} to the backing {@code kerneljvm.Transaction}
 * verbatim, and translate any {@code kerneljvm}
 * {@link kerneljvm.io.delta.kernel.exceptions.KernelException} into its wrapper equivalent (same
 * contract as {@code commit}) so callers catching the wrapper type still match.
 *
 * <p>Pure-logic test against stub delegates -- no engine, no native lib.
 */
@BackendParameterized
class JvmTransactionDomainMetadataTest {

    @Test
    void withDomainMetadataAdded_delegatesArgsVerbatim() {
        RecordingDelegate delegate = new RecordingDelegate();
        JvmTransaction txn = new JvmTransaction(delegate, new StubEngine());

        txn.withDomainMetadataAdded("delta.rowTracking", "{\"rowIdHighWaterMark\":7}");

        assertEquals("delta.rowTracking", delegate.addedDomain);
        assertEquals("{\"rowIdHighWaterMark\":7}", delegate.addedConfig);
        assertFalse(delegate.removeCalled, "removeDomainMetadata must not be called");
    }

    @Test
    void withDomainMetadataRemoved_delegatesDomainVerbatim() {
        RecordingDelegate delegate = new RecordingDelegate();
        JvmTransaction txn = new JvmTransaction(delegate, new StubEngine());

        txn.withDomainMetadataRemoved("delta.rowTracking");

        assertEquals("delta.rowTracking", delegate.removedDomain);
        assertFalse(delegate.addCalled, "addDomainMetadata must not be called");
    }

    @Test
    void withDomainMetadataAdded_translatesKerneljvmExceptionToWrapper() {
        kerneljvm.io.delta.kernel.exceptions.KernelException raised =
            new kerneljvm.io.delta.kernel.exceptions.KernelException("boom");
        JvmTransaction txn = new JvmTransaction(new ThrowingDelegate(raised), new StubEngine());

        io.delta.kernel.exceptions.KernelException thrown = assertThrows(
            io.delta.kernel.exceptions.KernelException.class,
            () -> txn.withDomainMetadataAdded("d", "c"));

        assertSame(raised, thrown.getCause(),
            "the wrapper must preserve the original kerneljvm exception as its cause");
    }

    @Test
    void withDomainMetadataRemoved_translatesKerneljvmExceptionToWrapper() {
        kerneljvm.io.delta.kernel.exceptions.KernelException raised =
            new kerneljvm.io.delta.kernel.exceptions.KernelException("boom");
        JvmTransaction txn = new JvmTransaction(new ThrowingDelegate(raised), new StubEngine());

        io.delta.kernel.exceptions.KernelException thrown = assertThrows(
            io.delta.kernel.exceptions.KernelException.class,
            () -> txn.withDomainMetadataRemoved("d"));

        assertSame(raised, thrown.getCause(),
            "the wrapper must preserve the original kerneljvm exception as its cause");
    }

    // === Stubs ==================================================================

    /** Wrapper engine implementing the JVM-backend side-channel; its delegate is unused here. */
    private static final class StubEngine implements Engine, JvmEngineDelegateAccess {
        @Override public kerneljvm.io.delta.kernel.engine.Engine kerneljvmDelegate() {
            return null; // the domain-metadata delegate methods ignore the engine arg.
        }
        @Override public void close() {}
    }

    /** kerneljvm Transaction stub that records the domain-metadata calls it receives. */
    private static final class RecordingDelegate extends AbstractStubTransaction {
        String addedDomain;
        String addedConfig;
        String removedDomain;
        boolean addCalled;
        boolean removeCalled;

        @Override
        public void addDomainMetadata(String domain, String config) {
            addCalled = true;
            addedDomain = domain;
            addedConfig = config;
        }

        @Override
        public void removeDomainMetadata(String domain) {
            removeCalled = true;
            removedDomain = domain;
        }
    }

    /** kerneljvm Transaction stub whose domain-metadata methods throw a supplied exception. */
    private static final class ThrowingDelegate extends AbstractStubTransaction {
        private final RuntimeException toThrow;

        ThrowingDelegate(RuntimeException toThrow) {
            this.toThrow = toThrow;
        }

        @Override
        public void addDomainMetadata(String domain, String config) {
            throw toThrow;
        }

        @Override
        public void removeDomainMetadata(String domain) {
            throw toThrow;
        }
    }

    /**
     * Base kerneljvm Transaction stub: every method other than the domain-metadata pair fails
     * loudly if exercised, since these tests only drive the domain-metadata path.
     */
    private abstract static class AbstractStubTransaction
            implements kerneljvm.io.delta.kernel.Transaction {

        @Override
        public kerneljvm.io.delta.kernel.TransactionCommitResult commit(
                kerneljvm.io.delta.kernel.engine.Engine engine,
                kerneljvm.io.delta.kernel.utils.CloseableIterable<
                        kerneljvm.io.delta.kernel.data.Row> dataActions) {
            throw new AssertionError("commit should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.types.StructType getSchema(
                kerneljvm.io.delta.kernel.engine.Engine engine) {
            throw new AssertionError("getSchema should not be called");
        }

        @Override
        public java.util.List<String> getPartitionColumns(
                kerneljvm.io.delta.kernel.engine.Engine engine) {
            throw new AssertionError("getPartitionColumns should not be called");
        }

        @Override
        public long getReadTableVersion() {
            throw new AssertionError("getReadTableVersion should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.data.Row getTransactionState(
                kerneljvm.io.delta.kernel.engine.Engine engine) {
            throw new AssertionError("getTransactionState should not be called");
        }

        @Override
        public kerneljvm.io.delta.kernel.commit.Committer getCommitter() {
            throw new AssertionError("getCommitter should not be called");
        }

        @Override
        public void withCommitterProperties(
                java.util.function.Supplier<java.util.Map<String, String>> properties) {
            throw new AssertionError("withCommitterProperties should not be called");
        }

        @Override
        public void addDomainMetadata(String domain, String config) {
            throw new AssertionError("addDomainMetadata should not be called");
        }

        @Override
        public void removeDomainMetadata(String domain) {
            throw new AssertionError("removeDomainMetadata should not be called");
        }
    }
}
