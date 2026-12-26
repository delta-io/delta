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

package io.delta.kernel.internal.data;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import io.delta.kernel.util.BackendParameterized;
import org.junit.jupiter.api.Test;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@BackendParameterized
public class GenericRowTest {

    @Test
    void copyOfReadsScalarValuesAndNulls() {
        StructType schema =
                new StructType()
                        .add("enabled", BooleanType.BOOLEAN)
                        .add("byteValue", ByteType.BYTE)
                        .add("shortValue", ShortType.SHORT)
                        .add("count", IntegerType.INTEGER)
                        .add("longValue", LongType.LONG)
                        .add("floatValue", FloatType.FLOAT)
                        .add("doubleValue", DoubleType.DOUBLE)
                        .add("name", StringType.STRING)
                        .add("decimalValue", new DecimalType(4, 2))
                        .add("payload", BinaryType.BINARY)
                        .add("missing", StringType.STRING);
        Map<Integer, Object> values = new HashMap<>();
        values.put(0, true);
        values.put(1, (byte) 1);
        values.put(2, (short) 2);
        values.put(3, 42);
        values.put(4, 100L);
        values.put(5, 1.5f);
        values.put(6, 2.5d);
        values.put(7, "delta");
        values.put(8, new BigDecimal("3.25"));
        values.put(9, new byte[] {1, 2, 3});

        Row row = GenericRow.copyOf(new GenericRow(schema, values));

        assertSame(schema, row.getSchema());
        assertTrue(row.getBoolean(0));
        assertEquals((byte) 1, row.getByte(1));
        assertEquals((short) 2, row.getShort(2));
        assertEquals(42, row.getInt(3));
        assertEquals(100L, row.getLong(4));
        assertEquals(1.5f, row.getFloat(5));
        assertEquals(2.5d, row.getDouble(6));
        assertEquals("delta", row.getString(7));
        assertEquals(new BigDecimal("3.25"), row.getDecimal(8));
        assertArrayEquals(new byte[] {1, 2, 3}, row.getBinary(9));
        assertTrue(row.isNullAt(10));
    }

    @Test
    void returnsSameNestedValueInstances() {
        StructType childSchema = new StructType().add("value", IntegerType.INTEGER);
        GenericRow child = new GenericRow(childSchema, java.util.Collections.singletonMap(0, 7));
        ArrayValue array =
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
        MapValue map =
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
        StructType schema =
                new StructType()
                        .add("child", childSchema)
                        .add("items", new ArrayType(IntegerType.INTEGER, false))
                        .add(
                                "attributes",
                                new MapType(StringType.STRING, StringType.STRING, true));
        Map<Integer, Object> values = new HashMap<>();
        values.put(0, child);
        values.put(1, array);
        values.put(2, map);

        GenericRow row = new GenericRow(schema, values);

        assertSame(child, row.getStruct(0));
        assertSame(array, row.getArray(1));
        assertSame(map, row.getMap(2));
    }

    @Test
    void copyOfMaterializesNestedValues() {
        StructType childSchema = new StructType().add("value", IntegerType.INTEGER);
        GenericRow child = new GenericRow(childSchema, java.util.Collections.singletonMap(0, 7));
        Map<String, String> attributes = new HashMap<>();
        attributes.put("year", "2026");
        attributes.put("month", null);
        List<String> items = Arrays.asList("a", "b");
        StructType schema =
                new StructType()
                        .add("child", childSchema)
                        .add("items", new ArrayType(StringType.STRING, false))
                        .add(
                                "attributes",
                                new MapType(StringType.STRING, StringType.STRING, false));
        Map<Integer, Object> values = new HashMap<>();
        values.put(0, child);
        values.put(1, VectorUtils.buildArrayValue(items, StringType.STRING));
        values.put(2, VectorUtils.stringStringMapValue(attributes));
        AtomicBoolean released = new AtomicBoolean();
        Row source = releaseAware(Row.class, new GenericRow(schema, values), released);

        Row copy = GenericRow.copyOf(source);
        released.set(true);

        assertNotSame(source, copy);
        assertNotSame(child, copy.getStruct(0));
        assertEquals(7, copy.getStruct(0).getInt(0));
        assertEquals(items, VectorUtils.toJavaList(copy.getArray(1)));
        assertEquals(attributes, VectorUtils.toJavaMap(copy.getMap(2)));
        assertThrows(IllegalStateException.class, () -> source.getStruct(0));
    }

    @Test
    void copyOfPreservesNulls() {
        StructType schema =
                new StructType()
                        .add("present", StringType.STRING)
                        .add("missing", StringType.STRING);
        GenericRow source =
                new GenericRow(schema, java.util.Collections.singletonMap(0, "value"));

        Row copy = GenericRow.copyOf(source);

        assertFalse(copy.isNullAt(0));
        assertTrue(copy.isNullAt(1));
    }

    @Test
    void copyOfRejectsUnsupportedTypes() {
        StructType schema = new StructType().add("date", DateType.DATE);
        GenericRow source =
                new GenericRow(schema, java.util.Collections.<Integer, Object>singletonMap(0, 1));

        assertThrows(UnsupportedOperationException.class, () -> GenericRow.copyOf(source));
    }

    @Test
    void rejectsInvalidAccess() {
        StructType schema = new StructType().add("value", IntegerType.INTEGER);
        GenericRow row =
                new GenericRow(schema, java.util.Collections.<Integer, Object>singletonMap(0, 1));

        assertThrows(UnsupportedOperationException.class, () -> row.getString(0));
        assertThrows(IndexOutOfBoundsException.class, () -> row.getInt(-1));
        assertThrows(IllegalArgumentException.class, () -> row.getInt(1));
        assertThrows(NullPointerException.class, () -> new GenericRow(null, new HashMap<>()));
        assertThrows(NullPointerException.class, () -> new GenericRow(schema, null));
    }

    private static <T> T releaseAware(
            Class<T> interfaceClass, T delegate, AtomicBoolean released) {
        return interfaceClass.cast(
                Proxy.newProxyInstance(
                        interfaceClass.getClassLoader(),
                        new Class<?>[] {interfaceClass},
                        (proxy, method, args) -> {
                            if (released.get()) {
                                throw new IllegalStateException("source released");
                            }
                            try {
                                return wrapReleasedValue(method.invoke(delegate, args), released);
                            } catch (InvocationTargetException e) {
                                throw e.getCause();
                            }
                        }));
    }

    private static Object wrapReleasedValue(Object value, AtomicBoolean released) {
        if (value instanceof Row) {
            return releaseAware(Row.class, (Row) value, released);
        } else if (value instanceof ArrayValue) {
            return releaseAware(ArrayValue.class, (ArrayValue) value, released);
        } else if (value instanceof MapValue) {
            return releaseAware(MapValue.class, (MapValue) value, released);
        } else if (value instanceof ColumnVector) {
            return releaseAware(ColumnVector.class, (ColumnVector) value, released);
        }
        return value;
    }
}
