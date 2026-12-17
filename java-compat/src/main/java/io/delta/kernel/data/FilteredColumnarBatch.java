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

package io.delta.kernel.data;

import io.delta.kernel.utils.CloseableIterator;

import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

/**
 * Drop-in standalone class for {@code io.delta.kernel.data.FilteredColumnarBatch}.
 *
 * <p>Carries the same components as the kernel: a {@link ColumnarBatch} plus an optional
 * boolean selection vector and optional file-path / pre-computed selected count.
 * {@link #getRows()} returns surviving rows.
 *
 * <p>This class is standalone (no shaded delegate) because the wrapper {@link ColumnarBatch} and
 * {@link ColumnVector} interfaces are themselves standalone -- a delegating implementation would
 * require an adapter for every shaded value, defeating the purpose of the standalone interface
 * boundary.
 */
public class FilteredColumnarBatch {
    private final ColumnarBatch data;
    private final Optional<ColumnVector> selectionVector;
    private final Optional<String> filePath;
    private final Optional<Integer> preComputedNumSelectedRows;

    public FilteredColumnarBatch(ColumnarBatch data, Optional<ColumnVector> selectionVector) {
        this.data = Objects.requireNonNull(data, "data");
        this.selectionVector = Objects.requireNonNull(selectionVector, "selectionVector");
        this.filePath = Optional.empty();
        this.preComputedNumSelectedRows =
                selectionVector.isPresent() ? Optional.empty() : Optional.of(data.getSize());
    }

    public FilteredColumnarBatch(
            ColumnarBatch data,
            Optional<ColumnVector> selectionVector,
            String filePath,
            int preComputedNumSelectedRows) {
        this.data = Objects.requireNonNull(data, "data");
        this.selectionVector = Objects.requireNonNull(selectionVector, "selectionVector");
        if (!selectionVector.isPresent() && preComputedNumSelectedRows != data.getSize()) {
            throw new IllegalArgumentException(
                    "Invalid precomputedNumSelectedRows: must be equal to batch size "
                            + "when selectionVector is empty.");
        }
        if (preComputedNumSelectedRows < 0 || preComputedNumSelectedRows > data.getSize()) {
            throw new IllegalArgumentException(
                    "Invalid precomputedNumSelectedRows: "
                            + "must be no less than 0 and no larger than batch size.");
        }
        this.filePath = Optional.of(filePath);
        this.preComputedNumSelectedRows = Optional.of(preComputedNumSelectedRows);
    }

    /** @return the underlying batch; not all rows are necessarily selected. */
    public ColumnarBatch getData() {
        return data;
    }

    /** @return the file path the batch was read from, if provided. */
    public Optional<String> getFilePath() {
        return filePath;
    }

    /** @return the optional selection vector; absent means all rows are selected. */
    public Optional<ColumnVector> getSelectionVector() {
        return selectionVector;
    }

    /**
     * @return the number of selected rows, if pre-computed. Empty means the caller must walk the
     *     selection vector.
     */
    public Optional<Integer> getPreComputedNumSelectedRows() {
        return preComputedNumSelectedRows;
    }

    /**
     * @return iterator of rows that survived the filter. The caller is responsible for closing.
     *     <p>If no selection vector is present, this defers to {@link ColumnarBatch#getRows()};
     *     when the underlying batch's {@code getRows()} throws {@link UnsupportedOperationException}
     *     this iterator does too. With a selection vector present, walks rows directly via the
     *     batch's {@link ColumnarBatch#getColumnVector(int)} accessors and would only fail if the
     *     consumer's {@link Row} consumer throws.
     */
    public CloseableIterator<Row> getRows() {
        if (!selectionVector.isPresent()) {
            return data.getRows();
        }
        ColumnVector sv = selectionVector.get();
        return new CloseableIterator<Row>() {
            private int rowId = 0;
            private final int maxRowId = data.getSize();
            private int nextRowId = -1;

            @Override
            public boolean hasNext() {
                for (; rowId < maxRowId && nextRowId == -1; rowId++) {
                    if (!sv.isNullAt(rowId) && sv.getBoolean(rowId)) {
                        nextRowId = rowId;
                        rowId++;
                        break;
                    }
                }
                return nextRowId != -1;
            }

            @Override
            public Row next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                int hit = nextRowId;
                nextRowId = -1;
                // Project the underlying batch row at `hit`. Defers per-column access to the
                // batch's column vectors, mirroring the kernel's ColumnarBatchRow projection.
                return new BatchRowProjection(data, hit);
            }

            @Override
            public void close() {}
        };
    }
}
