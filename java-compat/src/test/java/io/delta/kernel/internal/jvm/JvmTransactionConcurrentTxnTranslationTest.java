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
import io.delta.kernel.utils.CloseableIterable;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link JvmTransaction#commit}'s exception translation. The kerneljvm commit raises
 * {@code kerneljvm.io.delta.kernel.exceptions.ConcurrentTransactionException} for a replayed
 * idempotent transaction id; the wrapper must re-throw it as the wrapper type {@link
 * io.delta.kernel.exceptions.ConcurrentTransactionException} so callers (e.g. the idempotent
 * streaming commit) catch it. A raw kerneljvm throw is a separate type and would not be caught.
 *
 * <p>Pure-logic test against stub delegates -- no engine, no native lib.
 */
@BackendParameterized
class JvmTransactionConcurrentTxnTranslationTest {

    @Test
    void commit_translatesKerneljvmConcurrentTransactionExceptionToWrapper() {
        kerneljvm.io.delta.kernel.exceptions.ConcurrentTransactionException raised =
            new kerneljvm.io.delta.kernel.exceptions.ConcurrentTransactionException("app-1", 3L, 0L);
        JvmTransaction txn = new JvmTransaction(new ThrowingDelegate(raised), new StubEngine());

        io.delta.kernel.exceptions.ConcurrentTransactionException thrown = assertThrows(
            io.delta.kernel.exceptions.ConcurrentTransactionException.class,
            () -> txn.commit(new StubEngine(), CloseableIterable.emptyIterable()));

        assertSame(raised, thrown.getCause(),
            "the wrapper must preserve the original kerneljvm exception as its cause");
    }

    @Test
    void commit_doesNotMislabelUnrelatedKernelExceptions() {
        // commit routes every kerneljvm KernelException through JvmKernelExceptions.translate, so an
        // unrelated throw surfaces as the wrapper base KernelException (message + cause preserved) --
        // never mislabeled as a concurrent-transaction idempotent skip.
        kerneljvm.io.delta.kernel.exceptions.KernelException unrelated =
            new kerneljvm.io.delta.kernel.exceptions.KernelException("boom");
        JvmTransaction txn = new JvmTransaction(new ThrowingDelegate(unrelated), new StubEngine());

        io.delta.kernel.exceptions.KernelException thrown = assertThrows(
            io.delta.kernel.exceptions.KernelException.class,
            () -> txn.commit(new StubEngine(), CloseableIterable.emptyIterable()));

        assertFalse(thrown instanceof io.delta.kernel.exceptions.ConcurrentTransactionException,
            "unrelated exceptions must not be re-typed as ConcurrentTransactionException");
        assertSame(unrelated, thrown.getCause(),
            "the original kerneljvm exception must be chained as cause");
    }

    // === Stubs ==================================================================

    /** Wrapper engine implementing the JVM-backend side-channel; its delegate is unused here. */
    private static final class StubEngine implements Engine, JvmEngineDelegateAccess {
        @Override public kerneljvm.io.delta.kernel.engine.Engine kerneljvmDelegate() {
            return null; // ThrowingDelegate.commit ignores the engine arg.
        }
        @Override public void close() {}
    }

    /**
     * kerneljvm Transaction stub whose {@code commit} throws a caller-supplied exception. Every
     * other method fails loudly if exercised, since this test only drives the commit path.
     */
    private static final class ThrowingDelegate
            implements kerneljvm.io.delta.kernel.Transaction {

        private final RuntimeException toThrow;

        ThrowingDelegate(RuntimeException toThrow) {
            this.toThrow = toThrow;
        }

        @Override
        public kerneljvm.io.delta.kernel.TransactionCommitResult commit(
                kerneljvm.io.delta.kernel.engine.Engine engine,
                kerneljvm.io.delta.kernel.utils.CloseableIterable<
                        kerneljvm.io.delta.kernel.data.Row> dataActions) {
            throw toThrow;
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
