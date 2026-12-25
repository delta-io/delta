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

package io.delta.kernel.internal.write;

import io.delta.kernel.DataWriteContext;
import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.TransactionWriteBridge;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.DataFileStatus;

import java.util.Map;

/**
 * Engine-agnostic write helpers used by the JNR transaction-statics SPI
 * provider
 * ({@link io.delta.kernel.internal.ffi.jnr.spi.JnrTransactionStaticsSpi}). Implements
 * {@link io.delta.kernel.spi.TransactionStaticsSpi#getWriteContext} and
 * {@code generateAppendActions} through the local wrapper bridge.
 *
 * <p>The underlying implementations inspect only the {@code txnState} Row
 * and {@code dataFiles} stream -- they do not use the {@link Engine}
 * parameter, so the choice of native backend is irrelevant and {@code null} is
 * accepted.
 */
public final class WriteHelpers {

    private WriteHelpers() {} // utility class

    /**
     * Implementation of {@link io.delta.kernel.spi.TransactionStaticsSpi#getWriteContext}.
     *
     * <p>Delegates through {@link TransactionWriteBridge}, which keeps shaded kernel helper
     * static calls behind local wrapper types.
     *
     * <p>The implementation reads {@code tablePath}, {@code partitionColumns}, and
     * {@code logicalSchema} from the Row, validates the supplied partition values against the
     * schema, encodes the Hive-style sub-directory, and returns a {@code DataWriteContextImpl}
     * containing the target directory plus the columns the engine should collect statistics
     * for. {@code partitionKeyType} selects whether {@code partitionValues} is keyed by logical
     * or physical partition column names. The {@code engine} argument is unused.
     */
    public static DataWriteContext getWriteContext(
            Engine engine,
            Row txnState,
            Map<String, ?> partitionValues,
            PartitionKeyType partitionKeyType) {
        return TransactionWriteBridge.getWriteContext(txnState, partitionValues, partitionKeyType);
    }

    /**
     * Implementation of
     * {@link io.delta.kernel.spi.TransactionStaticsSpi#generateAppendActions}.
     *
     * <p>Delegates through {@link TransactionWriteBridge}, which wraps the resulting iterator
     * back into a wrapper {@link CloseableIterator}.
     *
     * <p>The implementation produces {@code add} action Rows in the
     * {@code SingleAction.FULL_SCHEMA} shape (with only the {@code add} field populated). The
     * downstream {@link io.delta.kernel.Transaction#commit(Engine, io.delta.kernel.utils.CloseableIterable)}
     * translator reads these rows back through the same shape.
     */
    public static CloseableIterator<Row> generateAppendActions(
            Engine engine,
            Row txnState,
            CloseableIterator<DataFileStatus> dataFiles,
            DataWriteContext writeContext) {
        return TransactionWriteBridge.generateAppendActions(txnState, dataFiles, writeContext);
    }
}
