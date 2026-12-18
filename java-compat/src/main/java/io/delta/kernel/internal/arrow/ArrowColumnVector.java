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

package io.delta.kernel.internal.arrow;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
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
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;

import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.LargeVarBinaryVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampMicroTZVector;
import org.apache.arrow.vector.TimeStampMicroVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.complex.LargeListVector;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

/**
 * Implements {@link ColumnVector} backed by an Arrow {@link FieldVector}, optionally
 * exposing a contiguous slice of it.
 *
 * <p>Handles the Arrow vector types present in the scan row schema: Utf8 (string), integers
 * (Int8/16/32/64 -> byte/short/int/long), FloatingPoint (single/double), Bool, Date, Timestamp
 * (with-zone -> TIMESTAMP, without -> TIMESTAMP_NTZ), Binary, Decimal, Struct, and Map.
 *
 * <p><b>Two modes of operation:</b>
 * <ul>
 *   <li><b>Full view</b> -- {@link #ArrowColumnVector(FieldVector)}: exposes every row
 *       of the underlying vector.
 *   <li><b>Sliced view</b> -- {@link #ArrowColumnVector(FieldVector, int, int)}: exposes
 *       only rows {@code [offset, offset + size)} of the underlying vector. Used to
 *       surface individual map entries from the flat entries array in a {@code MapVector}.
 * </ul>
 *
 * <p><b>Lifecycle:</b> this class is a non-owning view over {@code vector}. Its
 * {@link #close()} is a no-op; the backing Arrow vector is owned by the enclosing
 * {@link ArrowColumnarBatch} and released when that batch is closed. Accessing any
 * method on this vector after the owning batch is closed is undefined behavior.
 */
class ArrowColumnVector implements ColumnVector {

    private final FieldVector vector;
    private final DataType dataType;
    private final int offset;
    private final int size;

    /** Constructs a full view over {@code vector}. */
    ArrowColumnVector(FieldVector vector) {
        this(vector, 0, vector.getValueCount());
    }

    /** Constructs a view over rows {@code [offset, offset + size)} of {@code vector}. */
    ArrowColumnVector(FieldVector vector, int offset, int size) {
        this.vector = vector;
        this.offset = offset;
        this.size = size;
        this.dataType = arrowFieldToKernelType(vector.getField());
    }

    @Override
    public DataType getDataType() {
        return dataType;
    }

    @Override
    public int getSize() {
        return size;
    }

    @Override
    public boolean isNullAt(int rowId) {
        return vector.isNull(offset + rowId);
    }

    @Override
    public boolean getBoolean(int rowId) {
        return requireVectorType(vector, BitVector.class, "getBoolean").get(offset + rowId) != 0;
    }

    @Override
    public byte getByte(int rowId) {
        return requireVectorType(vector, TinyIntVector.class, "getByte").get(offset + rowId);
    }

    @Override
    public short getShort(int rowId) {
        return requireVectorType(vector, SmallIntVector.class, "getShort").get(offset + rowId);
    }

    @Override
    public int getInt(int rowId) {
        int absRow = offset + rowId;
        // Delta DATE is days-since-epoch, surfaced through getInt; its Arrow backing is a
        // DateDayVector (int32 days) rather than a plain IntVector.
        if (vector instanceof DateDayVector dateVec) {
            return dateVec.get(absRow);
        }
        return requireVectorType(vector, IntVector.class, "getInt").get(absRow);
    }

    @Override
    public long getLong(int rowId) {
        int absRow = offset + rowId;
        // Delta TIMESTAMP / TIMESTAMP_NTZ are micros-since-epoch, surfaced through getLong; the
        // Arrow backing is a TimeStampMicro(TZ)Vector rather than a plain BigIntVector.
        if (vector instanceof TimeStampMicroTZVector tsTzVec) {
            return tsTzVec.get(absRow);
        }
        if (vector instanceof TimeStampMicroVector tsVec) {
            return tsVec.get(absRow);
        }
        return requireVectorType(vector, BigIntVector.class, "getLong").get(absRow);
    }

    @Override
    public float getFloat(int rowId) {
        return requireVectorType(vector, Float4Vector.class, "getFloat").get(offset + rowId);
    }

    @Override
    public double getDouble(int rowId) {
        return requireVectorType(vector, Float8Vector.class, "getDouble").get(offset + rowId);
    }

    @Override
    public byte[] getBinary(int rowId) {
        int absRow = offset + rowId;
        if (vector instanceof LargeVarBinaryVector largeVec) {
            return largeVec.get(absRow);
        }
        if (vector instanceof VarBinaryVector binVec) {
            return binVec.get(absRow);
        }
        throw typeMismatch("getBinary", vector, VarBinaryVector.class, LargeVarBinaryVector.class);
    }

    @Override
    public String getString(int rowId) {
        int absRow = offset + rowId;
        if (vector instanceof LargeVarCharVector largeVec) {
            return new String(largeVec.get(absRow), StandardCharsets.UTF_8);
        }
        if (vector instanceof VarCharVector varCharVec) {
            return new String(varCharVec.get(absRow), StandardCharsets.UTF_8);
        }
        throw typeMismatch("getString", vector, LargeVarCharVector.class, VarCharVector.class);
    }

    @Override
    public java.math.BigDecimal getDecimal(int rowId) {
        return requireVectorType(vector, DecimalVector.class, "getDecimal").getObject(offset + rowId);
    }

    @Override
    public ColumnVector getChild(int ordinal) {
        StructVector structVector = requireVectorType(vector, StructVector.class, "getChild");
        // Propagate the slice so struct children are viewed over the same [offset, size) window.
        return new ArrowColumnVector(
            structVector.getChildrenFromFields().get(ordinal), offset, size);
    }

    @Override
    public MapValue getMap(int rowId) {
        MapVector mapVector = requireVectorType(vector, MapVector.class, "getMap");
        // MapVector stores entries as a list of structs. Each row's map spans a
        // range in the underlying data vector. We extract that range to build
        // key and value column vectors.
        int absRow = offset + rowId;
        int startOffset = mapVector.getOffsetBuffer().getInt((long) absRow * Integer.BYTES);
        int endOffset = mapVector.getOffsetBuffer().getInt((long) (absRow + 1) * Integer.BYTES);
        int entrySize = endOffset - startOffset;

        StructVector entriesVector = requireVectorType(
            mapVector.getDataVector(), StructVector.class, "getMap(entries)");
        FieldVector keyVector = entriesVector.getChildrenFromFields().get(0);
        FieldVector valueVector = entriesVector.getChildrenFromFields().get(1);

        return new ArrowMapValue(keyVector, valueVector, startOffset, entrySize);
    }

    @Override
    public ArrayValue getArray(int rowId) {
        // ListVector / LargeListVector store entries as a flat values vector. Each row's array
        // spans a range in that vector; we extract the offsets and build an ArrayValue over the
        // slice. Mirrors the getMap(int) approach.
        int absRow = offset + rowId;
        // MapVector extends ListVector in Arrow; exclude it so getArray on a map column raises a
        // clean type error instead of handing back the map's entries struct as an array.
        if (vector instanceof ListVector listVector && !(vector instanceof MapVector)) {
            int startOffset =
                listVector.getOffsetBuffer().getInt((long) absRow * Integer.BYTES);
            int endOffset =
                listVector.getOffsetBuffer().getInt((long) (absRow + 1) * Integer.BYTES);
            return new ArrowArrayValue(
                listVector.getDataVector(), startOffset, endOffset - startOffset);
        }
        if (vector instanceof LargeListVector largeListVector) {
            long startOffset =
                largeListVector.getOffsetBuffer().getLong((long) absRow * Long.BYTES);
            long endOffset =
                largeListVector.getOffsetBuffer().getLong((long) (absRow + 1) * Long.BYTES);
            long longCount = endOffset - startOffset;
            if (longCount > Integer.MAX_VALUE) {
                throw new APIException(
                    "LargeListVector slice at row " + rowId + " has " + longCount
                        + " elements; ColumnVector views are bounded to int.");
            }
            return new ArrowArrayValue(
                largeListVector.getDataVector(),
                Math.toIntExact(startOffset),
                (int) longCount);
        }
        throw typeMismatch("getArray", vector, ListVector.class, LargeListVector.class);
    }

    @Override
    public void close() {
        // No-op: lifecycle managed by VectorSchemaRoot / ArrowColumnarBatch
    }

    // === Arrow-to-kernel type conversion ===

    static DataType arrowFieldToKernelType(Field field) {
        return arrowTypeToKernelType(field.getType(), field);
    }

    private static DataType arrowTypeToKernelType(ArrowType arrowType, Field field) {
        if (arrowType instanceof ArrowType.Utf8 || arrowType instanceof ArrowType.LargeUtf8) {
            return StringType.STRING;
        } else if (arrowType instanceof ArrowType.Int intType) {
            if (intType.getBitWidth() == 64) {
                return LongType.LONG;
            } else if (intType.getBitWidth() == 32) {
                return IntegerType.INTEGER;
            } else if (intType.getBitWidth() == 16) {
                return ShortType.SHORT;
            } else if (intType.getBitWidth() == 8) {
                return ByteType.BYTE;
            }
        } else if (arrowType instanceof ArrowType.FloatingPoint floatType) {
            switch (floatType.getPrecision()) {
                case SINGLE:
                    return FloatType.FLOAT;
                case DOUBLE:
                    return DoubleType.DOUBLE;
                default:
                    // HALF precision has no kernel equivalent; fall through to the throw below.
                    break;
            }
        } else if (arrowType instanceof ArrowType.Bool) {
            return BooleanType.BOOLEAN;
        } else if (arrowType instanceof ArrowType.Date) {
            // Delta DATE only uses the DAY unit (Date32). getInt handles only DateDayVector, so a
            // non-DAY date throws typeMismatch rather than misreading the unit.
            return DateType.DATE;
        } else if (arrowType instanceof ArrowType.Timestamp timestampType) {
            // A zone means TIMESTAMP (adjusted to UTC); no zone means TIMESTAMP_NTZ.
            return timestampType.getTimezone() == null
                ? TimestampNTZType.TIMESTAMP_NTZ
                : TimestampType.TIMESTAMP;
        } else if (arrowType instanceof ArrowType.Binary
                || arrowType instanceof ArrowType.LargeBinary) {
            return BinaryType.BINARY;
        } else if (arrowType instanceof ArrowType.Struct) {
            List<StructField> fields = new ArrayList<>();
            for (Field child : field.getChildren()) {
                fields.add(
                    new StructField(
                        child.getName(),
                        arrowFieldToKernelType(child),
                        child.isNullable()));
            }
            return new StructType(fields);
        } else if (arrowType instanceof ArrowType.Map) {
            // Arrow Map's single child is a struct with (key, value) fields
            Field entriesField = field.getChildren().get(0);
            List<Field> entryChildren = entriesField.getChildren();
            DataType keyType = arrowFieldToKernelType(entryChildren.get(0));
            DataType valueType = arrowFieldToKernelType(entryChildren.get(1));
            boolean valueContainsNull = entryChildren.get(1).isNullable();
            return new MapType(keyType, valueType, valueContainsNull);
        } else if (arrowType instanceof ArrowType.List || arrowType instanceof ArrowType.LargeList) {
            // Arrow List's single child describes the element type. Delta action schemas use this
            // for partitionColumns (List<String>), Protocol.readerFeatures / writerFeatures, etc.
            Field elementField = field.getChildren().get(0);
            DataType elementType = arrowFieldToKernelType(elementField);
            return new ArrayType(elementType, elementField.isNullable());
        } else if (arrowType instanceof ArrowType.Decimal decimal) {
            return new DecimalType(decimal.getPrecision(), decimal.getScale());
        }
        throw new UnsupportedOperationException(
            "Unsupported Arrow type for kernel conversion: " + arrowType);
    }

    private static <T extends FieldVector> T requireVectorType(
            FieldVector vector,
            Class<T> expectedType,
            String accessor) {
        if (expectedType.isInstance(vector)) {
            return expectedType.cast(vector);
        }
        throw typeMismatch(accessor, vector, expectedType);
    }

    @SafeVarargs
    private static APIException typeMismatch(
            String accessor,
            FieldVector vector,
            Class<? extends FieldVector>... expectedTypes) {
        StringBuilder expected = new StringBuilder();
        for (int i = 0; i < expectedTypes.length; i++) {
            if (i > 0) {
                expected.append(", ");
            }
            expected.append(expectedTypes[i].getSimpleName());
        }
        return new APIException(
            "ArrowColumnVector."
                + accessor
                + " expected vector type ["
                + expected
                + "] for field '"
                + vector.getField().getName()
                + "', got "
                + vector.getClass().getSimpleName());
    }

    // === MapValue backed by a slice of Arrow map entries ===

    private static class ArrowMapValue implements MapValue {
        private final ColumnVector keys;
        private final ColumnVector values;
        private final int size;

        ArrowMapValue(
                FieldVector keyVector,
                FieldVector valueVector,
                int startOffset,
                int size) {
            this.keys = new ArrowColumnVector(keyVector, startOffset, size);
            this.values = new ArrowColumnVector(valueVector, startOffset, size);
            this.size = size;
        }

        @Override
        public int getSize() {
            return size;
        }

        @Override
        public ColumnVector getKeys() {
            return keys;
        }

        @Override
        public ColumnVector getValues() {
            return values;
        }
    }

    // === ArrayValue backed by a slice of an Arrow list values vector ===

    private static class ArrowArrayValue implements ArrayValue {
        private final ColumnVector elements;
        private final int size;

        ArrowArrayValue(FieldVector elementVector, int startOffset, int size) {
            this.elements = new ArrowColumnVector(elementVector, startOffset, size);
            this.size = size;
        }

        @Override
        public int getSize() {
            return size;
        }

        @Override
        public ColumnVector getElements() {
            return elements;
        }
    }
}
