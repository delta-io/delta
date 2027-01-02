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

package io.delta.kernel.internal.ffi.jnr.spi;

import io.delta.kernel.DataWriteContext;
import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.TransactionStaticsSpi;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;

import java.util.Map;

import io.delta.kernel.internal.write.WriteHelpers;

/**
 * JNR-backend provider for {@link TransactionStaticsSpi}. Both static helpers
 * ({@link #getWriteContext}, {@link #generateAppendActions}) delegate to the
 * shared {@link WriteHelpers}. The helpers are stateless and do not consult
 * the {@link Engine} parameter, so the JNR backend can use them directly.
 */
public final class JnrTransactionStaticsSpi implements TransactionStaticsSpi {

    public JnrTransactionStaticsSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JNR.id();
    }

    @Override
    public DataWriteContext getWriteContext(
            Engine engine,
            Row transactionState,
            Map<String, ?> partitionValues,
            PartitionKeyType partitionKeyType) {
        return WriteHelpers.getWriteContext(
            engine, transactionState, partitionValues, partitionKeyType);
    }

    @Override
    public CloseableIterator<Row> generateAppendActions(
            Engine engine,
            Row transactionState,
            CloseableIterator<DataFileStatus> dataFiles,
            DataWriteContext writeContext) {
        return WriteHelpers.generateAppendActions(
            engine, transactionState, dataFiles, writeContext);
    }
}
