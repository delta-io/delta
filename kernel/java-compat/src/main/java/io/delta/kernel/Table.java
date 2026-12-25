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

package io.delta.kernel;

import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.TransactionBuilder;

import java.util.Objects;

/**
 * Drop-in wrapper interface for {@code io.delta.kernel.Table}.
 *
 * <p>A path-bound handle into the Delta kernel. Read-path accessors
 * ({@link #forPath}, {@link #getLatestSnapshot}) delegate to
 * {@link TableManager#loadSnapshot}; {@link #createTransactionBuilder} dispatches through
 * {@link io.delta.kernel.spi.TableManagerSpi#createTransactionBuilder} and supports
 * {@link Operation#CREATE_TABLE} on both backends. Other operations are served by the JVM
 * backend; on the FFI backend INSERT/UPDATE/MERGE throw {@link UnsupportedOperationException}
 * at {@code build()}.
 *
 * <p>Read-path and write-path accessors are exposed here.
 * TODO: Surface the time-travel accessors ({@code getSnapshotAsOfVersion},
 * {@code getSnapshotAsOfTimestamp}).
 */
public interface Table {

    static Table forPath(Engine engine, String tablePath) {
        return new TableImpl(tablePath);
    }

    /**
     * Load the latest {@link Snapshot} of this table using {@code engine}. Delegates to
     * {@link TableManager#loadSnapshot(Engine, String)} which in turn invokes the FFI
     * snapshot-builder path. Caller owns the returned {@link Snapshot} and must
     * {@link Snapshot#close()} it.
     */
    Snapshot getLatestSnapshot(Engine engine);

    default TransactionBuilder createTransactionBuilder(
            Engine engine, String engineInfo, Operation operation) {
        // Default impl unused; TableImpl overrides via SPI dispatch. Custom Table impls
        // must override this method.
        throw new UnsupportedOperationException(
            "Table.createTransactionBuilder is only implemented by the path-bound "
                + "TableImpl returned from Table.forPath(...). Custom Table impls must "
                + "override.");
    }

    /**
     * Path-bound {@link Table} that defers all engine work to {@link TableManager}.
     * Holds only the table path; engine binding happens per-call so the same
     * {@code Table} can be used with different engines.
     */
    final class TableImpl implements Table {
        private final String tablePath;

        private TableImpl(String tablePath) {
            this.tablePath = Objects.requireNonNull(tablePath, "tablePath");
        }

        @Override
        public Snapshot getLatestSnapshot(Engine engine) {
            return TableManager.loadSnapshot(engine, tablePath);
        }

        @Override
        public TransactionBuilder createTransactionBuilder(
                Engine engine, String engineInfo, Operation operation) {
            return TableManager.spi().createTransactionBuilder(
                engine, tablePath, engineInfo, operation);
        }
    }
}
