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

import io.delta.kernel.types.IntegerType;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Verifies that the wrapper data interfaces ({@link Row}, {@link ColumnVector}, {@link
 * ColumnarBatch}, {@link ArrayValue}, {@link MapValue}) are standalone -- they do not extend the
 * shaded kernel counterparts. This protects the shade boundary: a wrapper instance must never be
 * accidentally assignable to a shaded-typed reference.
 */
@BackendParameterized
public class DataInterfaceShadeBoundaryTest {

    @Test
    void rowDoesNotExtendShadedRow() {
        Row row =
                new Row() {
                    @Override
                    public io.delta.kernel.types.StructType getSchema() {
                        return null;
                    }

                    @Override
                    public boolean isNullAt(int ordinal) {
                        return true;
                    }

                    @Override
                    public boolean getBoolean(int ordinal) {
                        return false;
                    }

                    @Override
                    public byte getByte(int ordinal) {
                        return 0;
                    }

                    @Override
                    public short getShort(int ordinal) {
                        return 0;
                    }

                    @Override
                    public int getInt(int ordinal) {
                        return 0;
                    }

                    @Override
                    public long getLong(int ordinal) {
                        return 0;
                    }

                    @Override
                    public float getFloat(int ordinal) {
                        return 0;
                    }

                    @Override
                    public double getDouble(int ordinal) {
                        return 0;
                    }

                    @Override
                    public String getString(int ordinal) {
                        return null;
                    }

                    @Override
                    public java.math.BigDecimal getDecimal(int ordinal) {
                        return null;
                    }

                    @Override
                    public byte[] getBinary(int ordinal) {
                        return new byte[0];
                    }

                    @Override
                    public Row getStruct(int ordinal) {
                        return null;
                    }

                    @Override
                    public ArrayValue getArray(int ordinal) {
                        return null;
                    }

                    @Override
                    public MapValue getMap(int ordinal) {
                        return null;
                    }
                };
        // Cast to Object to bypass static type analysis; assert at runtime that the wrapper Row is
        // not assignable to the shaded Row class.
        Object asObject = row;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.data.Row);
    }

    @Test
    void columnVectorDoesNotExtendShadedColumnVector() {
        ColumnVector cv =
                new ColumnVector() {
                    @Override
                    public io.delta.kernel.types.DataType getDataType() {
                        return IntegerType.INTEGER;
                    }

                    @Override
                    public int getSize() {
                        return 0;
                    }

                    @Override
                    public boolean isNullAt(int rowId) {
                        return true;
                    }

                    @Override
                    public void close() {}
                };
        Object asObject = cv;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.data.ColumnVector);
    }

    @Test
    void arrayValueDoesNotExtendShadedArrayValue() {
        ArrayValue av =
                new ArrayValue() {
                    @Override
                    public int getSize() {
                        return 0;
                    }

                    @Override
                    public ColumnVector getElements() {
                        return null;
                    }
                };
        Object asObject = av;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.data.ArrayValue);
    }

    @Test
    void mapValueDoesNotExtendShadedMapValue() {
        MapValue mv =
                new MapValue() {
                    @Override
                    public int getSize() {
                        return 0;
                    }

                    @Override
                    public ColumnVector getKeys() {
                        return null;
                    }

                    @Override
                    public ColumnVector getValues() {
                        return null;
                    }
                };
        Object asObject = mv;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.data.MapValue);
    }

    @Test
    void columnarBatchDoesNotExtendShadedColumnarBatch() {
        ColumnarBatch batch =
                new ColumnarBatch() {
                    @Override
                    public io.delta.kernel.types.StructType getSchema() {
                        return null;
                    }

                    @Override
                    public ColumnVector getColumnVector(int ordinal) {
                        return null;
                    }

                    @Override
                    public int getSize() {
                        return 0;
                    }
                };
        Object asObject = batch;
        assertFalse(asObject instanceof kerneljvm.io.delta.kernel.data.ColumnarBatch);
    }

    @Test
    void columnarBatchDefaultMutatorsThrow() {
        ColumnarBatch batch =
                new ColumnarBatch() {
                    @Override
                    public io.delta.kernel.types.StructType getSchema() {
                        return null;
                    }

                    @Override
                    public ColumnVector getColumnVector(int ordinal) {
                        return null;
                    }

                    @Override
                    public int getSize() {
                        return 0;
                    }
                };
        assertNotNull(batch);
        assertThrows(UnsupportedOperationException.class, () -> batch.withDeletedColumnAt(0));
        assertThrows(UnsupportedOperationException.class, () -> batch.withNewSchema(null));
        assertThrows(UnsupportedOperationException.class, batch::getRows);
    }

    @Test
    void columnVectorDefaultAccessorsThrow() {
        ColumnVector cv =
                new ColumnVector() {
                    @Override
                    public io.delta.kernel.types.DataType getDataType() {
                        return IntegerType.INTEGER;
                    }

                    @Override
                    public int getSize() {
                        return 1;
                    }

                    @Override
                    public boolean isNullAt(int rowId) {
                        return false;
                    }

                    @Override
                    public void close() {}
                };
        assertThrows(UnsupportedOperationException.class, () -> cv.getString(0));
        assertThrows(UnsupportedOperationException.class, () -> cv.getDecimal(0));
        assertThrows(UnsupportedOperationException.class, () -> cv.getArray(0));
        assertThrows(UnsupportedOperationException.class, () -> cv.getMap(0));
        assertThrows(UnsupportedOperationException.class, () -> cv.getChild(0));
        // The override path: ints work because we provided no override on this anonymous class,
        // so default for getInt should also throw.
        assertThrows(UnsupportedOperationException.class, () -> cv.getInt(0));
        assertTrue(true);
    }
}
