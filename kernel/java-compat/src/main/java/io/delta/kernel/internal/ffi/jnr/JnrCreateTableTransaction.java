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

import io.delta.kernel.Scan;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;

import jnr.ffi.Pointer;

import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.function.Function;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;
import io.delta.kernel.nativeapi.CreateTableTransaction;

/**
 * JNR implementation of the CREATE TABLE transaction. Wraps a Rust
 * {@code ExclusiveCreateTableTransaction} handle obtained from
 * {@code create_table_txn_builder_build}; the handle is consumed by
 * {@link #commit(Engine)} or freed by {@link #close}.
 *
 * <p>CREATE TABLE is metadata-only on this backend, so the
 * {@link CloseableIterable}-flavored commit accepts only empty
 * data-action iterables. {@link #addFiles}, {@link #getTransactionState},
 * {@link #updateDeletionVectors}, and {@link #setDataChange}{@code (false)} all
 * throw. User-controlled domain metadata can be staged through
 * {@link #withDomainMetadataAdded(String, String)}.
 */
public final class JnrCreateTableTransaction
        implements CreateTableTransaction, Transaction {

    private final io.delta.unified_kernel.CreateTableTransaction delegate;
    private final io.delta.kernel.commit.Committer committer;

    JnrCreateTableTransaction(io.delta.unified_kernel.CreateTableTransaction delegate) {
        this(delegate, null);
    }

    JnrCreateTableTransaction(io.delta.unified_kernel.CreateTableTransaction delegate,
            io.delta.kernel.commit.Committer committer) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.committer = committer;
    }

    @Override
    public void withOperationMetrics(Map<String, String> metrics) {
        call(() -> { delegate.withOperationMetrics(metrics); return null; });
    }

    @Override
    public void withDomainMetadataAdded(String domain, String configuration) {
        call(() -> { delegate.withDomainMetadataAdded(domain, configuration); return null; });
    }

    @Override
    public long commit(Engine engine) {
        Objects.requireNonNull(engine, "engine");
        return call(delegate::commit);
    }

    void replaceTxnForTest(
            String operation,
            Function<Pointer, ExternResultHandleExclusiveCreateTableTransaction> downcall) {
        call(() -> {
            delegateImpl().replaceTxnForTest(operation, downcall);
            return null;
        });
    }

    private io.delta.unified_kernel.internal.ffi.CreateTableTransactionImpl delegateImpl() {
        return (io.delta.unified_kernel.internal.ffi.CreateTableTransactionImpl) delegate;
    }

    @Override
    public TransactionCommitResult commit(
            Engine engine, CloseableIterable<Row> dataActions) {
        boolean empty;
        JnrEngine nativeEngine;
        try {
            Objects.requireNonNull(engine, "engine");
            nativeEngine = (JnrEngine) engine;
            empty = isEmptyIterable(dataActions);
        } catch (RuntimeException | Error e) {
            closeIterableQuietly(dataActions, e);
            throw e;
        }
        if (!empty) {
            UnsupportedOperationException uoe = new UnsupportedOperationException(
                "CREATE TABLE on the JNR backend is metadata-only; "
                    + "non-empty data actions are not supported.");
            closeIterableQuietly(dataActions, uoe);
            throw uoe;
        }
        closeIterableQuietly(dataActions, null);
        return call(() -> {
            var result = delegate.commitWithResult();
            return DelegateCleanup.wrapOwned(result,
                () -> new JnrTransactionCommitResult(result, nativeEngine, committer));
        });
    }

    @Override
    public void addFiles(
            Engine engine,
            List<DataFileStatus> files,
            List<Map<String, String>> partitionValuesPerFile) {
        throw new UnsupportedOperationException(
            "JnrCreateTableTransaction.addFiles(...) is not supported. "
                + "CREATE TABLE on the JNR backend is metadata-only.");
    }

    @Override
    public Row getTransactionState(Engine engine) {
        throw new UnsupportedOperationException(
            "getTransactionState is not supported on CREATE TABLE: "
                + "no read snapshot to derive state from.");
    }

    @Override
    public void updateDeletionVectors(
            Engine engine,
            Map<String, DeletionVectorDescriptor> dvUpdates,
            Scan scan) {
        throw new UnsupportedOperationException(
            "updateDeletionVectors is not supported on CREATE TABLE: "
                + "no existing files to re-stamp.");
    }

    @Override
    public void setDataChange(boolean dataChange) {
        if (!dataChange) {
            throw new UnsupportedOperationException(
                "setDataChange(false) is not supported: CREATE TABLE on the JNR backend "
                    + "is metadata-only.");
        }
    }

    @Override public void close() { delegate.close(); }

    private <T> T call(java.util.function.Supplier<T> operation) {
        try {
            return operation.get();
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        } catch (io.delta.unified_kernel.exceptions.APIException error) {
            throw new APIException(error.getMessage(), error);
        }
    }

    private static boolean isEmptyIterable(CloseableIterable<Row> iterable) {
        if (iterable == null) {
            return true;
        }
        try (CloseableIterator<Row> it = iterable.iterator()) {
            return !it.hasNext();
        } catch (RuntimeException | Error e) {
            throw e;
        } catch (Exception e) {
            throw new APIException(
                "JnrCreateTableTransaction.commit: failed to inspect data-actions iterable",
                e);
        }
    }

    private static void closeIterableQuietly(
            CloseableIterable<Row> iterable, Throwable primary) {
        if (iterable == null) {
            return;
        }
        try {
            iterable.close();
        } catch (RuntimeException | Error e) {
            if (primary != null) {
                primary.addSuppressed(e);
            } else {
                throw e;
            }
        } catch (Exception e) {
            if (primary != null) {
                primary.addSuppressed(e);
            } else {
                throw new APIException(
                    "JnrCreateTableTransaction.commit: failed to close data-actions iterable",
                    e);
            }
        }
    }
}
