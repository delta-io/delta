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

package io.delta.kernel.internal;

import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;
import io.delta.kernel.DataWriteContext;
import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.data.Row;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;

import java.util.HashMap;
import java.util.Map;

/** Internal bridge from local wrapper types to the shaded kernel's write helper statics. */
public final class TransactionWriteBridge {

    private TransactionWriteBridge() {}

    public static DataWriteContext getWriteContext(
            Row txnState, Map<String, ?> partitionValues, PartitionKeyType partitionKeyType) {
        kerneljvm.io.delta.kernel.data.Row shadedTxnState = RowAdapter.unwrap(txnState);
        Map<String, kerneljvm.io.delta.kernel.expressions.Literal> shadedPartVals =
                unwrapLiteralMap(partitionValues);
        kerneljvm.io.delta.kernel.DataWriteContext shadedCtx =
                kerneljvm.io.delta.kernel.Transaction.getWriteContext(
                        /* engine = */ null, shadedTxnState, shadedPartVals,
                        partitionKeyType.unwrap());
        return DataWriteContext.wrap(shadedCtx);
    }

    public static CloseableIterator<Row> generateAppendActions(
            Row txnState,
            CloseableIterator<DataFileStatus> dataFiles,
            DataWriteContext writeContext) {
        kerneljvm.io.delta.kernel.data.Row shadedTxnState = RowAdapter.unwrap(txnState);
        kerneljvm.io.delta.kernel.utils.CloseableIterator<
                        kerneljvm.io.delta.kernel.utils.DataFileStatus>
                shadedDataFiles =
                        CloseableIteratorAdapter.unwrap(dataFiles)
                            .map(DataFileStatus::toJavaKernel);
        kerneljvm.io.delta.kernel.DataWriteContext shadedCtx = writeContext.unwrap();

        kerneljvm.io.delta.kernel.utils.CloseableIterator<
                        kerneljvm.io.delta.kernel.data.Row>
                shadedActions =
                        kerneljvm.io.delta.kernel.Transaction.generateAppendActions(
                                /* engine = */ null, shadedTxnState, shadedDataFiles, shadedCtx);

        return CloseableIteratorAdapter.wrap(shadedActions.map(RowAdapter::wrap));
    }

    private static Map<String, kerneljvm.io.delta.kernel.expressions.Literal>
            unwrapLiteralMap(Map<String, ?> partitionValues) {
        Map<String, kerneljvm.io.delta.kernel.expressions.Literal> shaded =
                new HashMap<>(partitionValues.size());
        for (Map.Entry<String, ?> entry : partitionValues.entrySet()) {
            Object value = entry.getValue();
            if (value == null) {
                shaded.put(entry.getKey(), null);
            } else if (value instanceof Literal) {
                shaded.put(
                    entry.getKey(),
                    (kerneljvm.io.delta.kernel.expressions.Literal)
                        DropinExpressionWrappers.toJavaKernel((Literal) value));
            } else {
                throw new IllegalArgumentException(
                    "partitionValues['" + entry.getKey() + "'] must be an "
                        + "io.delta.kernel.expressions.Literal; got "
                        + value.getClass().getName());
            }
        }
        return shaded;
    }
}
