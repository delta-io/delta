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

package io.delta.kernel.internal.jvm.spi;

import io.delta.kernel.DataWriteContext;
import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.TransactionStaticsSpi;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;
import io.delta.kernel.utils.DataFileStatus;

import io.delta.kernel.internal.jvm.JvmEngineDelegateAccess;

import java.util.HashMap;
import java.util.Map;

/**
 * JVM-kernel-backed implementation of {@link TransactionStaticsSpi}. Delegates static
 * factories on {@code Transaction} to the kerneljvm {@code Transaction.getWriteContext}
 * + {@code generateAppendActions}.
 */
public final class JvmTransactionStaticsSpi implements TransactionStaticsSpi {

    public JvmTransactionStaticsSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JVM.id();
    }

    @Override
    public DataWriteContext getWriteContext(
            Engine engine,
            Row transactionState,
            Map<String, ?> partitionValues,
            PartitionKeyType partitionKeyType) {
        return DataWriteContext.wrap(
            kerneljvm.io.delta.kernel.Transaction.getWriteContext(
                JvmEngineDelegateAccess.require(engine),
                RowAdapter.unwrap(transactionState),
                unwrapLiteralMap(partitionValues),
                partitionKeyType.unwrap()));
    }

    @Override
    public CloseableIterator<Row> generateAppendActions(
            Engine engine,
            Row transactionState,
            CloseableIterator<DataFileStatus> dataFiles,
            DataWriteContext writeContext) {
        if (writeContext == null) {
            throw new IllegalArgumentException("writeContext must not be null");
        }
        kerneljvm.io.delta.kernel.engine.Engine kjvmEngine =
            JvmEngineDelegateAccess.require(engine);
        kerneljvm.io.delta.kernel.utils.CloseableIterator<kerneljvm.io.delta.kernel.utils.DataFileStatus>
            shadedFiles = unwrapDataFileIter(dataFiles);
        return CloseableIteratorAdapter.wrap(
            kerneljvm.io.delta.kernel.Transaction.generateAppendActions(
                kjvmEngine,
                RowAdapter.unwrap(transactionState),
                shadedFiles,
                writeContext.unwrap()))
            .map(RowAdapter::wrap);
    }

    private static Map<String, kerneljvm.io.delta.kernel.expressions.Literal> unwrapLiteralMap(
            Map<String, ?> wrapper) {
        Map<String, kerneljvm.io.delta.kernel.expressions.Literal> shaded = new HashMap<>();
        if (wrapper == null) {
            return shaded;
        }
        for (Map.Entry<String, ?> e : wrapper.entrySet()) {
            Object v = e.getValue();
            if (v instanceof Literal) {
                shaded.put(
                    e.getKey(),
                    (kerneljvm.io.delta.kernel.expressions.Literal)
                        DropinExpressionWrappers.toJavaKernel((Literal) v));
            } else {
                throw new IllegalArgumentException(
                    "Expected wrapper Literal value for partition '" + e.getKey()
                        + "', got: " + (v == null ? "null" : v.getClass().getName()));
            }
        }
        return shaded;
    }

    private static kerneljvm.io.delta.kernel.utils.CloseableIterator<kerneljvm.io.delta.kernel.utils.DataFileStatus>
            unwrapDataFileIter(CloseableIterator<DataFileStatus> wrapper) {
        return new kerneljvm.io.delta.kernel.utils.CloseableIterator<
                kerneljvm.io.delta.kernel.utils.DataFileStatus>() {
            @Override public boolean hasNext() { return wrapper.hasNext(); }
            @Override public kerneljvm.io.delta.kernel.utils.DataFileStatus next() {
                DataFileStatus dfs = wrapper.next();
                return dfs == null ? null : dfs.toJavaKernel();
            }
            @Override public void close() throws java.io.IOException {
                wrapper.close();
            }
        };
    }
}
