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

import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

/**
 * Drop-in interface for {@code io.delta.kernel.data.ColumnarBatch}.
 *
 * <p>Declared standalone (no {@code extends shaded...ColumnarBatch}) so the public FQCN is owned
 * by this wrapper layer. Required methods ({@link #getSchema}, {@link #getColumnVector},
 * {@link #getSize}) plus optional defaults that throw {@link UnsupportedOperationException} unless
 * overridden by a concrete implementation.
 */
public interface ColumnarBatch {

    /** @return the schema of the data in this batch. */
    StructType getSchema();

    /**
     * @return the {@link ColumnVector} at {@code ordinal}.
     * @throws RuntimeException if the ordinal is out of range
     */
    ColumnVector getColumnVector(int ordinal);

    /** @return the number of rows in the columnar batch. */
    int getSize();

    /** Insert {@code columnVector} at {@code ordinal}, returning a new batch. */
    default ColumnarBatch withNewColumn(
            int ordinal, StructField columnSchema, ColumnVector columnVector) {
        throw new UnsupportedOperationException("Not yet implemented");
    }

    /** Remove the column at {@code ordinal}, returning a new batch. */
    default ColumnarBatch withDeletedColumnAt(int ordinal) {
        throw new UnsupportedOperationException("Not yet implemented");
    }

    /**
     * Return a copy of this batch with {@code newSchema}. Element data types must match the
     * existing schema; only field names / metadata may differ.
     */
    default ColumnarBatch withNewSchema(StructType newSchema) {
        throw new UnsupportedOperationException("Not yet implemented");
    }

    /**
     * @return iterator of {@link Row}s in this batch.
     *     <p>Default throws {@link UnsupportedOperationException}; concrete implementations should
     *     override. This is consistent with {@code ColumnarBatch} being primarily produced by
     *     engine code that ships its own row projection.
     */
    default CloseableIterator<Row> getRows() {
        throw new UnsupportedOperationException("Not yet implemented");
    }
}
