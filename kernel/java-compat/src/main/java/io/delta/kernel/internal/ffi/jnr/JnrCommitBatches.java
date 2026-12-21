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

import io.delta.kernel.CommitActions;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import java.io.IOException;
import java.util.ArrayList;
import java.util.List;

/**
 * Flattens per-commit actions into Java Kernel's {@code CommitRange.getActions} layout: each
 * batch is prefixed with its commit's {@code version} and {@code timestamp} columns.
 *
 * <p>Like Java Kernel, this uses {@link CloseableIterator#flatMap}, which closes a finished
 * commit inside {@code hasNext()}. Returned batches are views of native memory owned by their
 * commit, so a batch is readable only until the next {@code hasNext()} or {@code next()} call.
 */
final class JnrCommitBatches {
    private static final StructField VERSION_FIELD =
        new StructField("version", LongType.LONG, false);
    private static final StructField TIMESTAMP_FIELD =
        new StructField("timestamp", LongType.LONG, false);

    private JnrCommitBatches() {}

    static CloseableIterator<ColumnarBatch> flatten(CloseableIterator<CommitActions> commits) {
        return commits.flatMap(JnrCommitBatches::commitBatches);
    }

    /** One commit's batches with version/timestamp prepended; closing it closes the commit. */
    private static CloseableIterator<ColumnarBatch> commitBatches(CommitActions commit) {
        long version;
        long timestamp;
        CloseableIterator<ColumnarBatch> batches;
        try {
            version = commit.getVersion();
            timestamp = commit.getTimestamp();
            batches = commit.getActions();
        } catch (RuntimeException | Error failure) {
            try {
                commit.close();
            } catch (Exception cleanupFailure) {
                failure.addSuppressed(cleanupFailure);
            }
            throw failure;
        }
        return new CloseableIterator<ColumnarBatch>() {
            @Override public boolean hasNext() { return batches.hasNext(); }

            @Override
            public ColumnarBatch next() {
                return new CommitBatch(batches.next(), version, timestamp);
            }

            @Override
            @SuppressWarnings("try")
            public void close() throws IOException {
                try (CommitActions ownedCommit = commit;
                        CloseableIterator<ColumnarBatch> ownedBatches = batches) {
                    // Closes the batches, then the commit, keeping a later failure suppressed.
                } catch (IOException | RuntimeException failure) {
                    throw failure;
                } catch (Exception failure) {
                    throw new IOException(failure);
                }
            }
        };
    }

    /**
     * One commit's action batch with constant version/timestamp columns prepended.
     *
     * <p>TODO: Java Kernel parity gaps shared with other JNR batches. Nested action fields follow
     * the kernel-rs schema order (an {@code add}'s {@code deletionVector} is child 7, not Java
     * Kernel's 5), so readers must look fields up by name. {@code getRows()} still throws the
     * drop-in {@code ColumnarBatch} default {@code UnsupportedOperationException}.
     */
    @SuppressWarnings("try")
    private static final class CommitBatch implements ColumnarBatch, AutoCloseable {
        private final ColumnarBatch actions;
        private final StructType schema;
        private final ColumnVector version;
        private final ColumnVector timestamp;

        CommitBatch(ColumnarBatch actions, long version, long timestamp) {
            this.actions = actions;
            List<StructField> fields = new ArrayList<>();
            fields.add(VERSION_FIELD);
            fields.add(TIMESTAMP_FIELD);
            fields.addAll(actions.getSchema().fields());
            this.schema = new StructType(fields);
            this.version = new ConstantLongVector(version, actions.getSize());
            this.timestamp = new ConstantLongVector(timestamp, actions.getSize());
        }

        @Override public StructType getSchema() { return schema; }
        @Override public int getSize() { return actions.getSize(); }

        @Override
        public ColumnVector getColumnVector(int ordinal) {
            if (ordinal == 0) return version;
            if (ordinal == 1) return timestamp;
            return actions.getColumnVector(ordinal - 2);
        }

        @Override
        public void close() throws Exception {
            if (actions instanceof AutoCloseable) ((AutoCloseable) actions).close();
        }
    }

    private static final class ConstantLongVector implements ColumnVector {
        private final long value;
        private final int size;

        ConstantLongVector(long value, int size) {
            this.value = value;
            this.size = size;
        }

        @Override public DataType getDataType() { return LongType.LONG; }
        @Override public int getSize() { return size; }
        @Override public void close() {}

        @Override
        public boolean isNullAt(int rowId) {
            checkRowId(rowId);
            return false;
        }

        @Override
        public long getLong(int rowId) {
            checkRowId(rowId);
            return value;
        }

        private void checkRowId(int rowId) {
            if (rowId < 0 || rowId >= size) {
                throw new IndexOutOfBoundsException("rowId " + rowId + " out of range [0, "
                    + size + ")");
            }
        }
    }
}
