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

import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StructType;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;

/**
 * Package-private projection of a {@link ColumnarBatch} as a single {@link Row} at a fixed
 * row id. Same role as the kernel's internal {@code ColumnarBatchRow}; lives in this layer
 * so it never reaches into shaded internals. Used by {@link FilteredColumnarBatch#getRows()}.
 */
final class BatchRowProjection implements Row {
    private final ColumnarBatch batch;
    private final int rowId;

    BatchRowProjection(ColumnarBatch batch, int rowId) {
        this.batch = batch;
        this.rowId = rowId;
    }

    @Override
    public StructType getSchema() {
        return batch.getSchema();
    }

    @Override
    public boolean isNullAt(int ordinal) {
        return batch.getColumnVector(ordinal).isNullAt(rowId);
    }

    @Override
    public boolean getBoolean(int ordinal) {
        return batch.getColumnVector(ordinal).getBoolean(rowId);
    }

    @Override
    public byte getByte(int ordinal) {
        return batch.getColumnVector(ordinal).getByte(rowId);
    }

    @Override
    public short getShort(int ordinal) {
        return batch.getColumnVector(ordinal).getShort(rowId);
    }

    @Override
    public int getInt(int ordinal) {
        return batch.getColumnVector(ordinal).getInt(rowId);
    }

    @Override
    public long getLong(int ordinal) {
        return batch.getColumnVector(ordinal).getLong(rowId);
    }

    @Override
    public float getFloat(int ordinal) {
        return batch.getColumnVector(ordinal).getFloat(rowId);
    }

    @Override
    public double getDouble(int ordinal) {
        return batch.getColumnVector(ordinal).getDouble(rowId);
    }

    @Override
    public String getString(int ordinal) {
        return batch.getColumnVector(ordinal).getString(rowId);
    }

    @Override
    public BigDecimal getDecimal(int ordinal) {
        return batch.getColumnVector(ordinal).getDecimal(rowId);
    }

    @Override
    public byte[] getBinary(int ordinal) {
        return batch.getColumnVector(ordinal).getBinary(rowId);
    }

    @Override
    public Row getStruct(int ordinal) {
        // A null struct at this row must surface as a null Row, not a non-null projection
        // over null fields.
        ColumnVector structVector = batch.getColumnVector(ordinal);
        DataType dt = structVector.getDataType();
        if (!(dt instanceof StructType)) {
            throw new UnsupportedOperationException(
                    "getStruct(" + ordinal + ") on non-struct column of type " + dt);
        }
        if (structVector.isNullAt(rowId)) {
            return null;
        }
        StructType structSchema = (StructType) dt;
        return new BatchRowProjection(new StructChildBatch(structSchema, structVector), rowId);
    }

    @Override
    public ArrayValue getArray(int ordinal) {
        return batch.getColumnVector(ordinal).getArray(rowId);
    }

    @Override
    public MapValue getMap(int ordinal) {
        return batch.getColumnVector(ordinal).getMap(rowId);
    }

    /**
     * Synthetic {@link ColumnarBatch} that exposes a struct column's children as the top-level
     * columns. Used to project a nested struct as a fresh batch so that {@link BatchRowProjection}
     * can recursively descend.
     */
    private static final class StructChildBatch implements ColumnarBatch {
        private final StructType schema;
        private final ColumnVector parentStruct;
        private final List<ColumnVector> children;

        StructChildBatch(StructType schema, ColumnVector parentStruct) {
            this.schema = schema;
            this.parentStruct = parentStruct;
            this.children = new ArrayList<>(schema.length());
            for (int i = 0; i < schema.length(); i++) {
                children.add(parentStruct.getChild(i));
            }
        }

        @Override
        public StructType getSchema() {
            return schema;
        }

        @Override
        public ColumnVector getColumnVector(int ordinal) {
            return children.get(ordinal);
        }

        @Override
        public int getSize() {
            return parentStruct.getSize();
        }
    }
}
