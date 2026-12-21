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

package io.delta.kernel.util;

import java.math.BigDecimal;

import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StructType;

/** Decoded handler output for conversion tests. */
public final class TestColumnarBatches {
    private TestColumnarBatches() {}

    // Supply decoded reader output to exercise conversion independently of JSON/Parquet parsing.
    public static ColumnarBatch decoded(StructType schema, Object[]... columns) {
        return new ColumnarBatch() {
            @Override public StructType getSchema() { return schema; }
            @Override public int getSize() { return columns[0].length; }
            @Override public ColumnVector getColumnVector(int ordinal) {
                var values = columns[ordinal];
                return new ColumnVector() {
                    @Override public DataType getDataType() {
                        return schema.at(ordinal).getDataType();
                    }
                    @Override public int getSize() { return values.length; }
                    @Override public boolean isNullAt(int row) { return values[row] == null; }
                    @Override public boolean getBoolean(int row) { return (Boolean) values[row]; }
                    @Override public byte getByte(int row) { return (Byte) values[row]; }
                    @Override public short getShort(int row) { return (Short) values[row]; }
                    @Override public int getInt(int row) {
                        return ((Number) values[row]).intValue();
                    }
                    @Override public long getLong(int row) {
                        return ((Number) values[row]).longValue();
                    }
                    @Override public float getFloat(int row) { return (Float) values[row]; }
                    @Override public double getDouble(int row) { return (Double) values[row]; }
                    @Override public String getString(int row) { return (String) values[row]; }
                    @Override public byte[] getBinary(int row) { return (byte[]) values[row]; }
                    @Override public BigDecimal getDecimal(int row) {
                        return (BigDecimal) values[row];
                    }
                    @Override public void close() {}
                };
            }
        };
    }
}
