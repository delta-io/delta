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
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import java.math.BigDecimal;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Exposes a map of values as a {@link Row}. */
public final class GenericRow implements Row {

    private final StructType schema;
    private final Map<Integer, Object> ordinalToValue;

    /**
     * @param schema the schema of the row
     * @param ordinalToValue a mapping from column ordinals to values of the corresponding
     *     {@link Row} getter's return type
     */
    public GenericRow(StructType schema, Map<Integer, Object> ordinalToValue) {
        this.schema = Objects.requireNonNull(schema, "schema is null");
        this.ordinalToValue =
                Objects.requireNonNull(ordinalToValue, "ordinalToValue is null");
    }

    /**
     * Deep-copies {@code row} onto the JVM heap so it survives past the columnar batch it views.
     *
     * <p>Scan rows are lazy views over column vectors; under the native backend those buffers are
     * freed when the producing iterator closes.
     */
    public static Row copyOf(Row row) {
        StructType schema = row.getSchema();
        Map<Integer, Object> values = new HashMap<>();
        for (int ordinal = 0; ordinal < schema.length(); ordinal++) {
            values.put(
                    ordinal,
                    row.isNullAt(ordinal)
                            ? null
                            : copyValue(row, ordinal, schema.at(ordinal).getDataType()));
        }
        return new GenericRow(schema, values);
    }

    private static Object copyValue(Row row, int ordinal, DataType dataType) {
        if (dataType instanceof BooleanType) {
            return row.getBoolean(ordinal);
        } else if (dataType instanceof ByteType) {
            return row.getByte(ordinal);
        } else if (dataType instanceof ShortType) {
            return row.getShort(ordinal);
        } else if (dataType instanceof IntegerType) {
            return row.getInt(ordinal);
        } else if (dataType instanceof LongType) {
            return row.getLong(ordinal);
        } else if (dataType instanceof FloatType) {
            return row.getFloat(ordinal);
        } else if (dataType instanceof DoubleType) {
            return row.getDouble(ordinal);
        } else if (dataType instanceof StringType) {
            return row.getString(ordinal);
        } else if (dataType instanceof DecimalType) {
            return row.getDecimal(ordinal);
        } else if (dataType instanceof BinaryType) {
            return row.getBinary(ordinal);
        } else if (dataType instanceof StructType) {
            return copyOf(row.getStruct(ordinal));
        } else if (dataType instanceof MapType) {
            Map<String, String> javaMap = VectorUtils.toJavaMap(row.getMap(ordinal));
            return VectorUtils.stringStringMapValue(javaMap);
        } else if (dataType instanceof ArrayType) {
            ArrayType arrayType = (ArrayType) dataType;
            List<?> javaList = VectorUtils.toJavaList(row.getArray(ordinal));
            return VectorUtils.buildArrayValue(javaList, arrayType.getElementType());
        }
        throw new UnsupportedOperationException("Unsupported DataType for copyOf: " + dataType);
    }

    @Override
    public StructType getSchema() {
        return schema;
    }

    @Override
    public boolean isNullAt(int ordinal) {
        return getValue(ordinal) == null;
    }

    @Override
    public boolean getBoolean(int ordinal) {
        throwIfUnsafeAccess(ordinal, BooleanType.class, "boolean");
        return (boolean) getValue(ordinal);
    }

    @Override
    public byte getByte(int ordinal) {
        throwIfUnsafeAccess(ordinal, ByteType.class, "byte");
        return (byte) getValue(ordinal);
    }

    @Override
    public short getShort(int ordinal) {
        throwIfUnsafeAccess(ordinal, ShortType.class, "short");
        return (short) getValue(ordinal);
    }

    @Override
    public int getInt(int ordinal) {
        throwIfUnsafeAccess(ordinal, IntegerType.class, "integer");
        return (int) getValue(ordinal);
    }

    @Override
    public long getLong(int ordinal) {
        throwIfUnsafeAccess(ordinal, LongType.class, "long");
        return (long) getValue(ordinal);
    }

    @Override
    public float getFloat(int ordinal) {
        throwIfUnsafeAccess(ordinal, FloatType.class, "float");
        return (float) getValue(ordinal);
    }

    @Override
    public double getDouble(int ordinal) {
        throwIfUnsafeAccess(ordinal, DoubleType.class, "double");
        return (double) getValue(ordinal);
    }

    @Override
    public String getString(int ordinal) {
        throwIfUnsafeAccess(ordinal, StringType.class, "string");
        return (String) getValue(ordinal);
    }

    @Override
    public BigDecimal getDecimal(int ordinal) {
        throwIfUnsafeAccess(ordinal, DecimalType.class, "decimal");
        return (BigDecimal) getValue(ordinal);
    }

    @Override
    public byte[] getBinary(int ordinal) {
        throwIfUnsafeAccess(ordinal, BinaryType.class, "binary");
        return (byte[]) getValue(ordinal);
    }

    @Override
    public Row getStruct(int ordinal) {
        throwIfUnsafeAccess(ordinal, StructType.class, "struct");
        return (Row) getValue(ordinal);
    }

    @Override
    public ArrayValue getArray(int ordinal) {
        throwIfUnsafeAccess(ordinal, ArrayType.class, "array");
        return (ArrayValue) getValue(ordinal);
    }

    @Override
    public MapValue getMap(int ordinal) {
        throwIfUnsafeAccess(ordinal, MapType.class, "map");
        return (MapValue) getValue(ordinal);
    }

    private Object getValue(int ordinal) {
        return ordinalToValue.get(ordinal);
    }

    private void throwIfUnsafeAccess(
            int ordinal, Class<? extends DataType> expectedDataType, String accessType) {
        DataType actualDataType = dataType(ordinal);
        if (!expectedDataType.isAssignableFrom(actualDataType.getClass())) {
            throw new UnsupportedOperationException(
                    String.format(
                            "Trying to access a `%s` value from vector of type `%s`",
                            accessType, actualDataType));
        }
    }

    private DataType dataType(int ordinal) {
        if (schema.length() <= ordinal) {
            throw new IllegalArgumentException("invalid ordinal: " + ordinal);
        }
        return schema.at(ordinal).getDataType();
    }
}
