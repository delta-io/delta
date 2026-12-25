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

package io.delta.kernel.internal.jvm.data;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class RowAdapterTest {

    private static kerneljvm.io.delta.kernel.data.Row buildShadedRow() {
        kerneljvm.io.delta.kernel.types.StructType schema =
                new kerneljvm.io.delta.kernel.types.StructType()
                        .add(
                                "name",
                                kerneljvm.io.delta.kernel.types.StringType.STRING,
                                false)
                        .add(
                                "age",
                                kerneljvm.io.delta.kernel.types.IntegerType.INTEGER,
                                false);
        Map<Integer, Object> fields = new HashMap<>();
        fields.put(0, "alice");
        fields.put(1, 42);
        return new kerneljvm.io.delta.kernel.internal.data.GenericRow(schema, fields);
    }

    @Test
    void wrapPresentsShadedRowAsWrapperRow() {
        kerneljvm.io.delta.kernel.data.Row shaded = buildShadedRow();
        Row wrapper = RowAdapter.wrap(shaded);
        assertNotNull(wrapper);
        assertEquals("alice", wrapper.getString(0));
        assertEquals(42, wrapper.getInt(1));
        assertFalse(wrapper.isNullAt(0));
        // Schema accessor returns a wrapper StructType.
        StructType schema = wrapper.getSchema();
        assertNotNull(schema);
        assertEquals(2, schema.length());
        assertTrue(schema.at(0).getDataType() instanceof StringType);
        assertTrue(schema.at(1).getDataType() instanceof IntegerType);
    }

    @Test
    void unwrapPresentsWrapperRowAsShadedRow() {
        Row wrapperRow =
                new Row() {
                    @Override
                    public StructType getSchema() {
                        return new StructType()
                                .add("name", StringType.STRING, false)
                                .add("age", IntegerType.INTEGER, false);
                    }

                    @Override public boolean isNullAt(int ordinal) { return false; }
                    @Override public boolean getBoolean(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public byte getByte(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public short getShort(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public int getInt(int ordinal) { return ordinal == 1 ? 42 : 0; }
                    @Override public long getLong(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public float getFloat(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public double getDouble(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public String getString(int ordinal) { return ordinal == 0 ? "alice" : null; }
                    @Override public java.math.BigDecimal getDecimal(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public byte[] getBinary(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public Row getStruct(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public ArrayValue getArray(int ordinal) { throw new UnsupportedOperationException(); }
                    @Override public MapValue getMap(int ordinal) { throw new UnsupportedOperationException(); }
                };
        kerneljvm.io.delta.kernel.data.Row shaded = RowAdapter.unwrap(wrapperRow);
        assertNotNull(shaded);
        assertEquals("alice", shaded.getString(0));
        assertEquals(42, shaded.getInt(1));
        assertNotNull(shaded.getSchema());
    }

    @Test
    void wrapAndUnwrapHandleNull() {
        assertNull(RowAdapter.wrap(null));
        assertNull(RowAdapter.unwrap(null));
    }

    @Test
    void roundTripPreservesValues() {
        kerneljvm.io.delta.kernel.data.Row original = buildShadedRow();
        Row wrapper = RowAdapter.wrap(original);
        kerneljvm.io.delta.kernel.data.Row roundTripped = RowAdapter.unwrap(wrapper);
        assertEquals("alice", roundTripped.getString(0));
        assertEquals(42, roundTripped.getInt(1));
    }
}
