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

import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.DataFileStatus;

import java.util.Iterator;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/**
 * JVM-kernel-backed {@link Transaction} wrapping a {@code kerneljvm.Transaction}.
 *
 * <p>Bridges:
 * <ul>
 *   <li>{@link #commit(Engine, CloseableIterable)} unwraps the wrapper iterable to a
 *       kerneljvm iterable (lazy mapping; no batch copy) and wraps the result in
 *       {@link JvmTransactionCommitResult} so callers can reach the post-commit snapshot
 *       via the wrapper namespace.
 *   <li>{@link #getTransactionState(Engine)} bridges the kerneljvm scan-state row through
 *       {@link RowAdapter#wrap}.
 *   <li>{@link #commit(Engine)} (the native-only narrow signature) is unsupported on the
 *       JVM backend -- kerneljvm has no equivalent that takes no data actions; callers
 *       should use {@link #commit(Engine, CloseableIterable)} (or the native backend if
 *       the no-data-actions signature is needed).
 * </ul>
 */
public final class JvmTransaction implements Transaction {

    private final kerneljvm.io.delta.kernel.Transaction delegate;
    private final Engine wrapperEngine;

    public JvmTransaction(
            kerneljvm.io.delta.kernel.Transaction delegate, Engine wrapperEngine) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.wrapperEngine = Objects.requireNonNull(wrapperEngine, "wrapperEngine");
    }

    public kerneljvm.io.delta.kernel.Transaction kerneljvmDelegate() {
        return delegate;
    }

    @Override
    public void setDataChange(boolean dataChange) {
        // kerneljvm carries data-change semantics inside each action (AppendAction etc.),
        // so the wrapper-level toggle has no kerneljvm equivalent. setDataChange(true) is
        // implicitly the default and accepted as a no-op. setDataChange(false) -- the
        // metadata-only/optimize signal that streaming readers honor -- silently being
        // dropped would be a correctness divergence between backends, so fail-fast with
        // a clear diagnostic instead.
        if (!dataChange) {
            throw new UnsupportedOperationException(
                "JVM kernel backend does not support setDataChange(false). All "
                    + "JVM-backend commits are recorded as data changes. Opt into the "
                    + "native backend (-Ddelta.kernel.engine=jnr) for metadata-only / "
                    + "optimize commits that streaming readers should skip.");
        }
    }

    @Override
    public long commit(Engine engine) {
        // Wrapper-narrow signature: returns just the version. Delegate to commit(...) with
        // an empty data-action iterable, then return the version. This matches the FFI
        // wrapper behavior of "commit metadata-only" but on JVM backend.
        TransactionCommitResult result = commit(engine, CloseableIterable.emptyIterable());
        return result.getVersion();
    }

    @Override
    public void addFiles(
            Engine engine,
            List<DataFileStatus> files,
            List<Map<String, String>> partitionValuesPerFile) {
        // The JVM kernel exposes writes through the action-row pipeline
        // (generateAppendActions + commit(Engine, CloseableIterable<Row>)) and has no
        // typed addFiles primitive. The wrapper Transaction.addFiles is a delta-kernel-java-compat
        // FFI extension; engines targeting the JVM backend must use the action-row
        // commit(Engine, CloseableIterable<Row>) entry point instead.
        throw new UnsupportedOperationException(
            "JVM kernel backend does not support Transaction.addFiles(...). Use "
                + "Transaction.generateAppendActions(...) followed by "
                + "Transaction.commit(Engine, CloseableIterable<Row>) instead, or switch "
                + "to the native backend (-Ddelta.kernel.engine=jnr) for the "
                + "typed addFiles entry point.");
    }

    @Override
    public TransactionCommitResult commit(
            Engine engine, CloseableIterable<Row> dataActions) {
        kerneljvm.io.delta.kernel.engine.Engine kjvmEngine =
            JvmEngineDelegateAccess.require(engine);
        kerneljvm.io.delta.kernel.utils.CloseableIterable<kerneljvm.io.delta.kernel.data.Row>
            shadedIter = unwrapIterable(dataActions);
        try {
            return new JvmTransactionCommitResult(delegate.commit(kjvmEngine, shadedIter), engine);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public void withDomainMetadataAdded(String domain, String configuration) {
        try {
            delegate.addDomainMetadata(domain, configuration);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public void withDomainMetadataRemoved(String domain) {
        try {
            delegate.removeDomainMetadata(domain);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public Row getTransactionState(Engine engine) {
        return RowAdapter.wrap(delegate.getTransactionState(JvmEngineDelegateAccess.require(engine)));
    }

    @Override
    public void close() {
        // kerneljvm.Transaction is not AutoCloseable; nothing to release.
    }

    /** Wrap a wrapper {@link CloseableIterable} as a kerneljvm one, mapping each row. */
    private static kerneljvm.io.delta.kernel.utils.CloseableIterable<kerneljvm.io.delta.kernel.data.Row>
            unwrapIterable(CloseableIterable<Row> wrapper) {
        return new kerneljvm.io.delta.kernel.utils.CloseableIterable<
                kerneljvm.io.delta.kernel.data.Row>() {
            @Override
            public kerneljvm.io.delta.kernel.utils.CloseableIterator<kerneljvm.io.delta.kernel.data.Row>
                    iterator() {
                Iterator<Row> wIter = wrapper.iterator();
                return new kerneljvm.io.delta.kernel.utils.CloseableIterator<
                        kerneljvm.io.delta.kernel.data.Row>() {
                    @Override public boolean hasNext() { return wIter.hasNext(); }
                    @Override public kerneljvm.io.delta.kernel.data.Row next() {
                        return RowAdapter.unwrap(wIter.next());
                    }
                    @Override public void close() throws java.io.IOException {
                        if (wIter instanceof java.io.Closeable) {
                            ((java.io.Closeable) wIter).close();
                        }
                    }
                };
            }

            @Override
            public void close() throws java.io.IOException {
                try { wrapper.close(); }
                catch (java.io.IOException e) { throw e; }
                catch (Exception e) { throw new java.io.IOException(e); }
            }
        };
    }
}
