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
import io.delta.kernel.internal.data.GenericColumnVector;
import io.delta.kernel.internal.data.StructRow;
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
import io.delta.kernel.types.TimestampType;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Utilities for converting between kernel vector/value types and Java collections.
 *
 * <p>Standalone port of the Java kernel's {@code io.delta.kernel.internal.util.VectorUtils},
 * operating on the standalone {@code io.delta.kernel} data/type surface.
 */
public final class VectorUtils {

    private VectorUtils() {}

    /**
     * Converts an {@link ArrayValue} to a Java list. Any nested complex types are also converted to
     * their Java type.
     */
    public static <T> List<T> toJavaList(ArrayValue arrayValue) {
        final ColumnVector elementVector = arrayValue.getElements();
        final DataType dataType = elementVector.getDataType();

        List<T> elements = new ArrayList<>();
        for (int i = 0; i < arrayValue.getSize(); i++) {
            elements.add((T) getValueAsObject(elementVector, dataType, i));
        }
        return elements;
    }

    /**
     * Converts a {@link MapValue} to a Java map. Any nested complex types are also converted to
     * their Java type.
     *
     * <p>Please note not all key types override hashCode/equals. Be careful when using with keys
     * of: - Struct type at any nesting level (i.e. ArrayType(StructType) does not) - Binary type
     */
    public static <K, V> Map<K, V> toJavaMap(MapValue mapValue) {
        final ColumnVector keyVector = mapValue.getKeys();
        final DataType keyDataType = keyVector.getDataType();
        final ColumnVector valueVector = mapValue.getValues();
        final DataType valueDataType = valueVector.getDataType();

        Map<K, V> values = new HashMap<>();

        for (int i = 0; i < mapValue.getSize(); i++) {
            Object key = getValueAsObject(keyVector, keyDataType, i);
            Object value = getValueAsObject(valueVector, valueDataType, i);
            values.put((K) key, (V) value);
        }
        return values;
    }

    /**
     * Creates a {@link MapValue} from map of string keys and string values. The type {@code
     * map(string -> string)} is a common occurrence in Delta Log schema.
     */
    public static MapValue stringStringMapValue(Map<String, String> keyValues) {
        List<String> keys = new ArrayList<>();
        List<String> values = new ArrayList<>();
        for (Map.Entry<String, String> entry : keyValues.entrySet()) {
            keys.add(entry.getKey());
            values.add(entry.getValue());
        }
        return new MapValue() {
            @Override
            public int getSize() {
                return values.size();
            }

            @Override
            public ColumnVector getKeys() {
                return buildColumnVector(keys, StringType.STRING);
            }

            @Override
            public ColumnVector getValues() {
                return buildColumnVector(values, StringType.STRING);
            }
        };
    }

    /** Creates an {@link ArrayValue} from list of objects. */
    public static ArrayValue buildArrayValue(List<?> values, DataType dataType) {
        if (values == null) {
            return null;
        }
        return new ArrayValue() {
            @Override
            public int getSize() {
                return values.size();
            }

            @Override
            public ColumnVector getElements() {
                return buildColumnVector(values, dataType);
            }
        };
    }

    /**
     * Utility method to create a {@link ColumnVector} for given list of object, the object should
     * be primitive type or an Row instance.
     */
    public static ColumnVector buildColumnVector(List<?> values, DataType dataType) {
        return new GenericColumnVector(values, dataType);
    }

    /**
     * Gets the value at {@code rowId} from the column vector. The type of the Object returned
     * depends on the data type of the column vector. For complex types array and map, returns the
     * value as Java list or Java map. For struct type, returns an {@link Row}.
     */
    public static Object getValueAsObject(
            ColumnVector columnVector, DataType dataType, int rowId) {
        if (columnVector.isNullAt(rowId)) {
            return null;
        } else if (dataType instanceof BooleanType) {
            return columnVector.getBoolean(rowId);
        } else if (dataType instanceof ByteType) {
            return columnVector.getByte(rowId);
        } else if (dataType instanceof ShortType) {
            return columnVector.getShort(rowId);
        } else if (dataType instanceof IntegerType || dataType instanceof DateType) {
            // DateType data is stored internally as the number of days since 1970-01-01
            return columnVector.getInt(rowId);
        } else if (dataType instanceof LongType || dataType instanceof TimestampType) {
            // TimestampType data is stored internally as the number of microseconds since the unix
            // epoch
            return columnVector.getLong(rowId);
        } else if (dataType instanceof FloatType) {
            return columnVector.getFloat(rowId);
        } else if (dataType instanceof DoubleType) {
            return columnVector.getDouble(rowId);
        } else if (dataType instanceof StringType) {
            return columnVector.getString(rowId);
        } else if (dataType instanceof BinaryType) {
            return columnVector.getBinary(rowId);
        } else if (dataType instanceof StructType) {
            return StructRow.fromStructVector(columnVector, rowId);
        } else if (dataType instanceof DecimalType) {
            return columnVector.getDecimal(rowId);
        } else if (dataType instanceof ArrayType) {
            return toJavaList(columnVector.getArray(rowId));
        } else if (dataType instanceof MapType) {
            return toJavaMap(columnVector.getMap(rowId));
        } else {
            throw new UnsupportedOperationException("unsupported data type");
        }
    }
}
