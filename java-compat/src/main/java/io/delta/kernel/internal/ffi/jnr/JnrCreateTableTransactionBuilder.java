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

import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.StructType;
import io.delta.kernel.commit.Committer;

import jnr.ffi.Pointer;

import java.util.List;
import java.util.Objects;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.expressions.Expression;
import io.delta.kernel.nativeapi.CreateTableTransaction;
import io.delta.kernel.nativeapi.CreateTableTransactionBuilder;

/** Java schema, committer, and error adaptation for the kernel create-table builder. */
public final class JnrCreateTableTransactionBuilder implements CreateTableTransactionBuilder {
    private final io.delta.unified_kernel.CreateTableTransactionBuilder delegate;

    JnrCreateTableTransactionBuilder(
            io.delta.unified_kernel.CreateTableTransactionBuilder delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    public static CreateTableTransactionBuilder create(
            Engine engine, String path, StructType schema, String engineInfo) {
        try {
            String url = io.delta.kernel.internal.util.FileUris.toKernelUrl(
                path, io.delta.kernel.internal.util.FileUris.PathEncoding.DECODED_PATH);
            var unifiedSchema = SchemaValueVisitor.convert(
                schema, io.delta.kernel.visitor.schema.KernelSchemaVisitor.INSTANCE);
            var builder = io.delta.unified_kernel.CreateTableTransactionBuilder.create(
                ((JnrEngine) engine).unifiedEngine(), url, unifiedSchema, engineInfo, false);
            return DelegateCleanup.wrapOwned(builder,
                () -> new JnrCreateTableTransactionBuilder(builder));
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public CreateTableTransactionBuilder withTableProperty(String key, String value) {
        call(() -> delegate.withTableProperty(key, value));
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withPartitionColumns(List<String> columns) {
        call(() -> delegate.withPartitionColumns(columns));
        return this;
    }

    @Override
    public CreateTableTransactionBuilder withClusteringColumns(List<Column> columns) {
        call(() -> delegate.withClusteringColumns(columns.stream()
            .map(column -> new Expression.Column(List.of(column.getNames()))).toList()));
        return this;
    }

    @Override
    public CreateTableTransaction build(Engine engine) {
        if (engine == null) throw new APIException("engine must not be null");
        return call(() -> wrap(delegate.build()));
    }

    @Override
    public CreateTableTransaction buildWithCommitter(Engine engine, Committer committer) {
        Objects.requireNonNull(committer, "committer");
        if (!(committer instanceof JnrCallbackCatalogCommitter catalogCommitter)) {
            throw new IllegalArgumentException(
                "Create table with a committer requires a JnrCallbackCatalogCommitter");
        }
        if (engine == null) throw new APIException("engine must not be null");
        return call(() -> {
            try (var handle = catalogCommitter.newCommitter()) {
                var transaction = delegate.buildWithCommitter(handle);
                return DelegateCleanup.wrapOwned(transaction,
                    () -> new JnrCreateTableTransaction(transaction, committer));
            }
        });
    }

    CreateTableTransaction buildForTest(Engine engine,
            io.delta.unified_kernel.internal.ffi.CreateTableTransactionBuilderImpl.BuildCall call,
            io.delta.unified_kernel.internal.ffi.CreateTableTransactionBuilderImpl
                .BuildResultDecoder
                decoder) {
        if (engine == null) throw new APIException("engine must not be null");
        return call(() -> wrap(delegateImpl().buildForTest(call, decoder)));
    }

    private static JnrCreateTableTransaction wrap(
            io.delta.unified_kernel.CreateTableTransaction transaction) {
        return DelegateCleanup.wrapOwned(
            transaction, () -> new JnrCreateTableTransaction(transaction));
    }

    private io.delta.unified_kernel.internal.ffi.CreateTableTransactionBuilderImpl delegateImpl() {
        return (io.delta.unified_kernel.internal.ffi.CreateTableTransactionBuilderImpl) delegate;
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
}
