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

import io.delta.kernel.DataWriteContext;
import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;

import java.util.Map;

/**
 * Service provider interface backing the static factories on
 * {@link io.delta.kernel.Transaction} ({@code getWriteContext}, {@code generateAppendActions}).
 *
 * <p>These statics live on the wrapper {@code Transaction} interface and dispatch through
 * this SPI so each backend supplies its own implementation. The native backend delegates to
 * {@code io.delta.kernel.internal.write.WriteHelpers} (which bridges through the privately shaded
 * kernel); the JVM backend wires its native implementations directly.
 *
 * <p>The default method bodies below exist as a safety net for third-party providers that
 * do not implement every method; both built-in providers override them.
 *
 * <p>Same selector / lookup mechanics as {@link TableManagerSpi}: provider chosen by
 * {@link KernelBackend#resolve()} from {@code META-INF/services/io.delta.kernel.spi.TransactionStaticsSpi}.
 */
public interface TransactionStaticsSpi {

    /** Identifies which {@link KernelBackend} this SPI provides. Defaults to the native (JNR) backend. */
    default String backend() {
        return KernelBackend.JNR.id();
    }

    /**
     * Compute a {@link DataWriteContext} for staged data files, with {@code partitionValues}
     * keyed per {@code partitionKeyType}. Both built-in providers (JNR and JVM) override this
     * default; the default body is retained as a safety net for third-party
     * {@link TransactionStaticsSpi} implementations.
     */
    default DataWriteContext getWriteContext(
            Engine engine,
            Row transactionState,
            Map<String, ?> partitionValues,
            PartitionKeyType partitionKeyType) {
        throw new UnsupportedOperationException(
            "Transaction.getWriteContext is not implemented in the "
                + backend() + " TransactionStaticsSpi provider.");
    }

    /**
     * Generate AppendActions from staged data files. Both built-in providers (FFI and
     * JVM) override this default; the default body is retained as a safety net for
     * third-party {@link TransactionStaticsSpi} implementations.
     */
    default CloseableIterator<Row> generateAppendActions(
            Engine engine,
            Row transactionState,
            CloseableIterator<DataFileStatus> dataFiles,
            DataWriteContext writeContext) {
        throw new UnsupportedOperationException(
            "Transaction.generateAppendActions is not implemented in the "
                + backend() + " TransactionStaticsSpi provider.");
    }
}
