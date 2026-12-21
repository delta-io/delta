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

package io.delta.kernel.internal.util;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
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
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.util.VectorUtilsSuite} (Scala), pinning the standalone
 * {@link VectorUtils} / {@code GenericColumnVector} behavior to exactly match the reference:
 * every primitive element type plus nested array-of-struct / array-of-map / array-of-array.
 */
@BackendParameterized
public class VectorUtilsParityTest {

    @Test
    void byteArrayHandledCorrectly() {
        List<Byte> values = Arrays.asList((byte) 1, (byte) 2, (byte) 3, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, ByteType.BYTE);
        assertEquals(4, cv.getSize());
        assertEquals((byte) 1, cv.getByte(0));
        assertEquals((byte) 2, cv.getByte(1));
        assertEquals((byte) 3, cv.getByte(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void shortArrayHandledCorrectly() {
        List<Short> values = Arrays.asList((short) 1, (short) 2, (short) 3, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, ShortType.SHORT);
        assertEquals(4, cv.getSize());
        assertEquals((short) 1, cv.getShort(0));
        assertEquals((short) 2, cv.getShort(1));
        assertEquals((short) 3, cv.getShort(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void intArrayHandledCorrectly() {
        List<Integer> values = Arrays.asList(1, 2, 3, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, IntegerType.INTEGER);
        assertEquals(4, cv.getSize());
        assertEquals(1, cv.getInt(0));
        assertEquals(2, cv.getInt(1));
        assertEquals(3, cv.getInt(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void longArrayHandledCorrectly() {
        List<Long> values = Arrays.asList(1L, 2L, 3L, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, LongType.LONG);
        assertEquals(4, cv.getSize());
        assertEquals(1L, cv.getLong(0));
        assertEquals(2L, cv.getLong(1));
        assertEquals(3L, cv.getLong(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void floatArrayHandledCorrectly() {
        List<Float> values = Arrays.asList(1.0f, 2.0f, 3.0f, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, FloatType.FLOAT);
        assertEquals(4, cv.getSize());
        assertEquals(1.0f, cv.getFloat(0));
        assertEquals(2.0f, cv.getFloat(1));
        assertEquals(3.0f, cv.getFloat(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void doubleArrayHandledCorrectly() {
        List<Double> values = Arrays.asList(1.0, 2.0, 3.0, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, DoubleType.DOUBLE);
        assertEquals(4, cv.getSize());
        assertEquals(1.0, cv.getDouble(0));
        assertEquals(2.0, cv.getDouble(1));
        assertEquals(3.0, cv.getDouble(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void booleanArrayHandledCorrectly() {
        List<Boolean> values = Arrays.asList(true, false, false, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, BooleanType.BOOLEAN);
        assertEquals(4, cv.getSize());
        assertTrue(cv.getBoolean(0));
        assertFalse(cv.getBoolean(1));
        assertFalse(cv.getBoolean(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void decimalArrayHandledCorrectly() {
        List<BigDecimal> values =
            Arrays.asList(
                new BigDecimal("1"), new BigDecimal("2"), new BigDecimal("3"), null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, new DecimalType(10, 2));
        assertEquals(4, cv.getSize());
        assertEquals(new BigDecimal("1"), cv.getDecimal(0));
        assertEquals(new BigDecimal("2"), cv.getDecimal(1));
        assertEquals(new BigDecimal("3"), cv.getDecimal(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void stringArrayHandledCorrectly() {
        List<String> values = Arrays.asList("one", "two", "three", null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, StringType.STRING);
        assertEquals(4, cv.getSize());
        assertEquals("one", cv.getString(0));
        assertEquals("two", cv.getString(1));
        assertEquals("three", cv.getString(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void binaryArrayHandledCorrectly() {
        List<byte[]> values =
            Arrays.asList("one".getBytes(), "two".getBytes(), "three".getBytes(), null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, BinaryType.BINARY);
        assertEquals(4, cv.getSize());
        assertArrayEquals("one".getBytes(), cv.getBinary(0));
        assertArrayEquals("two".getBytes(), cv.getBinary(1));
        assertArrayEquals("three".getBytes(), cv.getBinary(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void dateArrayHandledCorrectly() {
        List<Integer> values = Arrays.asList(10, 20, 30, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, DateType.DATE);
        assertEquals(4, cv.getSize());
        assertEquals(10, cv.getInt(0));
        assertEquals(20, cv.getInt(1));
        assertEquals(30, cv.getInt(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void timestampArrayHandledCorrectly() {
        List<Long> values = Arrays.asList(100L, 200L, 300L, null);
        ColumnVector cv = VectorUtils.buildColumnVector(values, TimestampType.TIMESTAMP);
        assertEquals(4, cv.getSize());
        assertEquals(100L, cv.getLong(0));
        assertEquals(200L, cv.getLong(1));
        assertEquals(300L, cv.getLong(2));
        assertTrue(cv.isNullAt(3));
    }

    @Test
    void timestampNtzArrayHandledCorrectly() {
        List<Long> values = Arrays.asList(100L, 200L, 300L, null);
        ColumnVector cv =
            VectorUtils.buildColumnVector(values, TimestampNTZType.TIMESTAMP_NTZ);
        assertEquals(4, cv.getSize());
        assertEquals(100L, cv.getLong(0));
        assertEquals(200L, cv.getLong(1));
        assertEquals(300L, cv.getLong(2));
        assertTrue(cv.isNullAt(3));
    }

    // === Nested types ===

    private static Row structRow(StructType schema, String name, Integer value) {
        Map<Integer, Object> map = new HashMap<>();
        map.put(0, name);
        map.put(1, value);
        return new GenericRow(schema, map);
    }

    private static ArrayValue arrayOf(List<?> elements, DataType elementType) {
        return new ArrayValue() {
            @Override
            public int getSize() {
                return elements.size();
            }

            @Override
            public ColumnVector getElements() {
                return VectorUtils.buildColumnVector(elements, elementType);
            }
        };
    }

    private static MapValue mapOf(
            List<String> keys, List<Integer> values) {
        return new MapValue() {
            @Override
            public int getSize() {
                return keys.size();
            }

            @Override
            public ColumnVector getKeys() {
                return VectorUtils.buildColumnVector(keys, StringType.STRING);
            }

            @Override
            public ColumnVector getValues() {
                return VectorUtils.buildColumnVector(values, IntegerType.INTEGER);
            }
        };
    }

    @Test
    void arrayOfStructHandledCorrectly() {
        StructType structType =
            new StructType()
                .add("name", StringType.STRING)
                .add("value", IntegerType.INTEGER);
        ArrayType arrayType = new ArrayType(structType, true);

        List<ArrayValue> values =
            Arrays.asList(
                arrayOf(
                    Arrays.asList(structRow(structType, "a1", 1), structRow(structType, "a2", 2)),
                    structType),
                arrayOf(
                    Arrays.asList(structRow(structType, "b1", 3), structRow(structType, "b2", 4)),
                    structType),
                arrayOf(
                    Arrays.asList(structRow(structType, "c1", 5), structRow(structType, "c2", 6)),
                    structType),
                null);

        ColumnVector cv = VectorUtils.buildColumnVector(values, arrayType);
        assertEquals(4, cv.getSize());

        ColumnVector struct0 = cv.getArray(0).getElements();
        assertEquals(2, struct0.getSize());
        assertEquals("a1", struct0.getChild(0).getString(0));
        assertEquals(1, struct0.getChild(1).getInt(0));
        assertEquals("a2", struct0.getChild(0).getString(1));
        assertEquals(2, struct0.getChild(1).getInt(1));

        ColumnVector struct1 = cv.getArray(1).getElements();
        assertEquals("b1", struct1.getChild(0).getString(0));
        assertEquals(3, struct1.getChild(1).getInt(0));
        assertEquals("b2", struct1.getChild(0).getString(1));
        assertEquals(4, struct1.getChild(1).getInt(1));

        ColumnVector struct2 = cv.getArray(2).getElements();
        assertEquals("c1", struct2.getChild(0).getString(0));
        assertEquals(5, struct2.getChild(1).getInt(0));
        assertEquals("c2", struct2.getChild(0).getString(1));
        assertEquals(6, struct2.getChild(1).getInt(1));

        assertTrue(cv.isNullAt(3));
    }

    @Test
    void arrayOfMapHandledCorrectly() {
        MapType mapType = new MapType(StringType.STRING, IntegerType.INTEGER, true);
        ArrayType arrayType = new ArrayType(mapType, true);

        List<ArrayValue> values =
            Arrays.asList(
                arrayOf(
                    Arrays.asList(
                        mapOf(Arrays.asList("a1", "a2"), Arrays.asList(1, 2)),
                        mapOf(Arrays.asList("a3", "a4"), Arrays.asList(3, 4))),
                    mapType),
                arrayOf(
                    Arrays.asList(
                        mapOf(Arrays.asList("b1", "b2"), Arrays.asList(5, 6)),
                        mapOf(Arrays.asList("b3", "b4"), Arrays.asList(7, 8))),
                    mapType),
                null);

        ColumnVector cv = VectorUtils.buildColumnVector(values, arrayType);
        assertEquals(3, cv.getSize());

        ColumnVector firstMaps = cv.getArray(0).getElements();
        assertEquals(2, firstMaps.getSize());
        MapValue m00 = firstMaps.getMap(0);
        assertEquals("a1", m00.getKeys().getString(0));
        assertEquals("a2", m00.getKeys().getString(1));
        assertEquals(1, m00.getValues().getInt(0));
        assertEquals(2, m00.getValues().getInt(1));
        MapValue m01 = firstMaps.getMap(1);
        assertEquals("a3", m01.getKeys().getString(0));
        assertEquals(4, m01.getValues().getInt(1));

        ColumnVector secondMaps = cv.getArray(1).getElements();
        MapValue m10 = secondMaps.getMap(0);
        assertEquals("b1", m10.getKeys().getString(0));
        assertEquals(6, m10.getValues().getInt(1));

        assertTrue(cv.isNullAt(2));
    }

    @Test
    void arrayOfArrayHandledCorrectly() {
        ArrayType innerArrayType = new ArrayType(IntegerType.INTEGER, true);
        ArrayType outerArrayType = new ArrayType(innerArrayType, true);

        List<ArrayValue> values =
            Arrays.asList(
                arrayOf(
                    Arrays.asList(
                        arrayOf(Arrays.asList(1, 2), IntegerType.INTEGER),
                        arrayOf(Arrays.asList(3, 4), IntegerType.INTEGER)),
                    innerArrayType),
                arrayOf(
                    Arrays.asList(
                        arrayOf(Arrays.asList(5, 6), IntegerType.INTEGER),
                        arrayOf(Arrays.asList(7, 8), IntegerType.INTEGER)),
                    innerArrayType),
                null);

        ColumnVector cv = VectorUtils.buildColumnVector(values, outerArrayType);
        assertEquals(3, cv.getSize());

        ColumnVector firstOuter = cv.getArray(0).getElements();
        assertEquals(2, firstOuter.getSize());
        assertEquals(1, firstOuter.getArray(0).getElements().getInt(0));
        assertEquals(2, firstOuter.getArray(0).getElements().getInt(1));
        assertEquals(3, firstOuter.getArray(1).getElements().getInt(0));
        assertEquals(4, firstOuter.getArray(1).getElements().getInt(1));

        ColumnVector secondOuter = cv.getArray(1).getElements();
        assertEquals(5, secondOuter.getArray(0).getElements().getInt(0));
        assertEquals(8, secondOuter.getArray(1).getElements().getInt(1));

        assertTrue(cv.isNullAt(2));
    }

    @Test
    void toJavaListRoundTripsPrimitives() {
        List<Integer> input = new ArrayList<>(Arrays.asList(1, 2, 3));
        ArrayValue array = VectorUtils.buildArrayValue(input, IntegerType.INTEGER);
        assertEquals(input, VectorUtils.toJavaList(array));
    }

    @Test
    void stringStringMapValueRoundTripsThroughToJavaMap() {
        Map<String, String> input = new HashMap<>();
        input.put("k1", "v1");
        input.put("k2", "v2");
        MapValue mv = VectorUtils.stringStringMapValue(input);
        assertEquals(input, VectorUtils.toJavaMap(mv));
    }
}
