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

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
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

import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TinyIntVector;
import org.apache.arrow.vector.VarBinaryVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.ListVector;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.DateUnit;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.TimeUnit;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

/**
 * Utilities for converting kernel schema and Row data into Arrow.
 *
 * The primary entry points are {@code toArrowSchema} and {@code toArrowFFIData}.
 */
public final class ArrowConversionUtils {

    /**
     * Root allocator to be used when exporting converted ArrowFFIData
     */
    private static final RootAllocator ROOT_ALLOCATOR = new RootAllocator();

    /** Arrow-Java's conventional inner field name for a {@code ListVector}'s elements. */
    private static final String LIST_ELEMENT_NAME = "$data$";
    /** Arrow-Java's conventional inner field name for a {@code MapVector}'s entries struct. */
    private static final String MAP_ENTRIES_NAME = "entries";
    private static final String MAP_KEY_NAME = "key";
    private static final String MAP_VALUE_NAME = "value";

    private ArrowConversionUtils() {} // utility class

    /**
     * Converts a kernel {@link StructType} into an Arrow {@link Schema}.
     */
    public static Schema toArrowSchema(StructType kernelSchema) {
        return new Schema(toArrowFields(kernelSchema), new HashMap<>());
    }

    /**
     * Build and FFI-export an Arrow batch holding {@code rows}, shaped by {@code kernelSchema}.
     *
     * <p>Derives the Arrow schema from {@code kernelSchema} on each call. When exporting multiple
     * batches that share a schema, prefer {@link #toArrowFFIData(StructType, Schema, List)} to
     * convert the schema once and reuse it.
     */
    public static ArrowFFIData toArrowFFIData(StructType kernelSchema, List<Row> rows) {
        return toArrowFFIData(kernelSchema, toArrowSchema(kernelSchema), rows);
    }

    /**
     * Build and FFI-export an Arrow batch holding {@code rows}, using a precomputed
     * {@code arrowSchema} that must correspond to {@code kernelSchema} (see {@link #toArrowSchema}).
     *
     * This overload avoids re-deriving the Arrow schema and is intended for callers that export
     * many batches sharing the same schema.
     */
    public static ArrowFFIData toArrowFFIData(
            StructType kernelSchema, Schema arrowSchema, List<Row> rows) {
        try (VectorSchemaRoot root = toVectorSchemaRoot(kernelSchema, arrowSchema, rows)) {
            return ArrowFFIData.exportFfiBatch(ROOT_ALLOCATOR, root);
        }
    }

    /**
     * Build an Arrow batch holding {@code rows}, shaped by {@code kernelSchema}, and return it as a
     * {@link VectorSchemaRoot}.
     *
     * <p>The returned root is allocated from a process-lifetime allocator; the caller owns it and
     * must {@link VectorSchemaRoot#close() close} it once done (e.g. after handing it to the kernel
     * via the JNR converter).
     */
    public static VectorSchemaRoot toVectorSchemaRoot(StructType kernelSchema, List<Row> rows) {
        return toVectorSchemaRoot(kernelSchema, toArrowSchema(kernelSchema), rows);
    }

    private static VectorSchemaRoot toVectorSchemaRoot(
            StructType kernelSchema, Schema arrowSchema, List<Row> rows) {
        VectorSchemaRoot root = VectorSchemaRoot.create(arrowSchema, ROOT_ALLOCATOR);
        try {
            root.allocateNew();
            List<StructField> fields = kernelSchema.fields();
            for (int col = 0; col < fields.size(); col++) {
                FieldVector vector = root.getVector(col);
                DataType type = fields.get(col).getDataType();
                for (int row = 0; row < rows.size(); row++) {
                    writeElemFromRow(vector, row, type, rows.get(row), col);
                }
            }
            // setRowCount propagates the number of rows through every (nested) vector
            root.setRowCount(rows.size());
            return root;
        } catch (RuntimeException e) {
            root.close();
            throw e;
        }
    }

    // === Schema conversion helpers ============================================

    private static List<Field> toArrowFields(StructType struct) {
        List<Field> fields = new ArrayList<>(struct.length());
        for (StructField field : struct.fields()) {
            fields.add(toArrowField(field.getName(), field.getDataType(), field.isNullable()));
        }
        return fields;
    }

    private static Field toArrowField(String name, DataType type, boolean nullable) {
        if (type instanceof StructType struct) {
            return new Field(
                name, fieldType(ArrowType.Struct.INSTANCE, nullable), toArrowFields(struct));
        } else if (type instanceof ArrayType array) {
            Field element = toArrowField(
                LIST_ELEMENT_NAME, array.getElementType(), array.containsNull());
            return new Field(name, fieldType(ArrowType.List.INSTANCE, nullable), List.of(element));
        } else if (type instanceof MapType map) {
            Field key = toArrowField(MAP_KEY_NAME, map.getKeyType(), false);
            Field value = toArrowField(
                MAP_VALUE_NAME, map.getValueType(), map.isValueContainsNull());
            Field entries = new Field(MAP_ENTRIES_NAME,
                FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(key, value));
            return new Field(name, fieldType(new ArrowType.Map(false), nullable), List.of(entries));
        } else {
            return new Field(name, fieldType(arrowPrimitive(type), nullable), null);
        }
    }

    private static ArrowType arrowPrimitive(DataType type) {
        if (type instanceof StringType) {
            return ArrowType.Utf8.INSTANCE;
        } else if (type instanceof LongType) {
            return new ArrowType.Int(64, true);
        } else if (type instanceof IntegerType) {
            return new ArrowType.Int(32, true);
        } else if (type instanceof ShortType) {
            return new ArrowType.Int(16, true);
        } else if (type instanceof ByteType) {
            return new ArrowType.Int(8, true);
        } else if (type instanceof FloatType) {
            return new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
        } else if (type instanceof DoubleType) {
            return new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
        } else if (type instanceof BooleanType) {
            return ArrowType.Bool.INSTANCE;
        } else if (type instanceof BinaryType) {
            return ArrowType.Binary.INSTANCE;
        } else if (type instanceof DateType) {
            return new ArrowType.Date(DateUnit.DAY);
        } else if (type instanceof TimestampType) {
            return new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
        } else if (type instanceof TimestampNTZType) {
            return new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
        } else if (type instanceof DecimalType decimal) {
            return new ArrowType.Decimal(decimal.getPrecision(), decimal.getScale(), 128);
        } else {
            throw new IllegalArgumentException(
                "Unsupported type for Arrow schema conversion: " + type);
        }
    }

    private static FieldType fieldType(ArrowType type, boolean nullable) {
        return nullable ? FieldType.nullable(type) : FieldType.notNullable(type);
    }


    // === Arrow data writers ===============================================================
    // Note: there is duplicated code for writing elements and scalars from rows vs arrays. This is because
    // they are structurally the same but have different interfaces for accessing typed elements.
    // We could abstract this away but it did not seem worth the extra complexity.

    /** Writes a single element from a {@code row} at {@code colIndex} into {@code vector} at {@code rowIndex}. */
    private static void writeElemFromRow(
            FieldVector vector, int rowIndex, DataType type, Row row, int colIndex) {
        if (row.isNullAt(colIndex)) {
            return; // leave the slot null
        }
        if (type instanceof StructType structType) {
            StructVector structVector = (StructVector) vector;
            structVector.setIndexDefined(rowIndex);
            Row child = row.getStruct(colIndex);
            List<StructField> childFields = structType.fields();
            for (int i = 0; i < childFields.size(); i++) {
                writeElemFromRow(structVector.getChild(childFields.get(i).getName()), rowIndex,
                    childFields.get(i).getDataType(), child, i);
            }
        } else if (type instanceof ArrayType arrayType) {
            writeList((ListVector) vector, rowIndex, arrayType, row.getArray(colIndex));
        } else if (type instanceof MapType mapType) {
            writeMap((MapVector) vector, rowIndex, mapType, row.getMap(colIndex));
        } else {
            writeScalarFromRow(vector, rowIndex, type, row, colIndex);
        }
    }

    /** Writes a single scalar from a {@code row} at {@code colIndex} into {@code vector} at {@code rowIndex}. */
    private static void writeScalarFromRow(
            FieldVector vector, int rowIndex, DataType type, Row row, int colIndex) {
        if (type instanceof BooleanType) {
            ((BitVector) vector).setSafe(rowIndex, row.getBoolean(colIndex) ? 1 : 0);
        } else if (type instanceof ByteType) {
            ((TinyIntVector) vector).setSafe(rowIndex, row.getByte(colIndex));
        } else if (type instanceof ShortType) {
            ((SmallIntVector) vector).setSafe(rowIndex, row.getShort(colIndex));
        } else if (type instanceof IntegerType) {
            ((IntVector) vector).setSafe(rowIndex, row.getInt(colIndex));
        } else if (type instanceof LongType) {
            ((BigIntVector) vector).setSafe(rowIndex, row.getLong(colIndex));
        } else if (type instanceof FloatType) {
            ((Float4Vector) vector).setSafe(rowIndex, row.getFloat(colIndex));
        } else if (type instanceof DoubleType) {
            ((Float8Vector) vector).setSafe(rowIndex, row.getDouble(colIndex));
        } else if (type instanceof StringType) {
            ((VarCharVector) vector).setSafe(rowIndex,
                row.getString(colIndex).getBytes(StandardCharsets.UTF_8));
        } else if (type instanceof BinaryType) {
            ((VarBinaryVector) vector).setSafe(rowIndex, row.getBinary(colIndex));
        } else if (type instanceof DateType) {
            ((DateDayVector) vector).setSafe(rowIndex, row.getInt(colIndex));
        } else if (type instanceof DecimalType) {
            ((DecimalVector) vector).setSafe(rowIndex, row.getDecimal(colIndex));
        } else {
            throw new UnsupportedOperationException(
                "Unsupported leaf type for Row->Arrow conversion: " + type);
        }
    }

    /** Writes a single value from {@code arrayElems} at {@code arrayIdx} into {@code vector} at {@code index}. */
    private static void writeElemFromArray(
            FieldVector vector, int index, DataType type, ColumnVector arrayElems, int arrayIdx) {
        if (arrayElems.isNullAt(arrayIdx)) {
            return; // leave the slot null
        }
        if (type instanceof StructType structType) {
            StructVector structVector = (StructVector) vector;
            structVector.setIndexDefined(index);
            List<StructField> childFields = structType.fields();
            for (int i = 0; i < childFields.size(); i++) {
                writeElemFromArray(structVector.getChild(childFields.get(i).getName()), index,
                    childFields.get(i).getDataType(), arrayElems.getChild(i), arrayIdx);
            }
        } else if (type instanceof ArrayType arrayType) {
            writeList((ListVector) vector, index, arrayType, arrayElems.getArray(arrayIdx));
        } else if (type instanceof MapType mapType) {
            writeMap((MapVector) vector, index, mapType, arrayElems.getMap(arrayIdx));
        } else {
            writeScalarFromArray(vector, index, type, arrayElems, arrayIdx);
        }
    }

    /** Writes a single scalar from a {@code arrayElems} at {@code arrayIdx} into {@code vector} at {@code index}. */
    private static void writeScalarFromArray(
            FieldVector vector, int index, DataType type, ColumnVector arrayElems, int arrayIdx) {
        if (type instanceof BooleanType) {
            ((BitVector) vector).setSafe(index, arrayElems.getBoolean(arrayIdx) ? 1 : 0);
        } else if (type instanceof ByteType) {
            ((TinyIntVector) vector).setSafe(index, arrayElems.getByte(arrayIdx));
        } else if (type instanceof ShortType) {
            ((SmallIntVector) vector).setSafe(index, arrayElems.getShort(arrayIdx));
        } else if (type instanceof IntegerType) {
            ((IntVector) vector).setSafe(index, arrayElems.getInt(arrayIdx));
        } else if (type instanceof LongType) {
            ((BigIntVector) vector).setSafe(index, arrayElems.getLong(arrayIdx));
        } else if (type instanceof FloatType) {
            ((Float4Vector) vector).setSafe(index, arrayElems.getFloat(arrayIdx));
        } else if (type instanceof DoubleType) {
            ((Float8Vector) vector).setSafe(index, arrayElems.getDouble(arrayIdx));
        } else if (type instanceof StringType) {
            ((VarCharVector) vector).setSafe(index,
                arrayElems.getString(arrayIdx).getBytes(StandardCharsets.UTF_8));
        } else if (type instanceof BinaryType) {
            ((VarBinaryVector) vector).setSafe(index, arrayElems.getBinary(arrayIdx));
        } else if (type instanceof DateType) {
            ((DateDayVector) vector).setSafe(index, arrayElems.getInt(arrayIdx));
        } else if (type instanceof DecimalType) {
            ((DecimalVector) vector).setSafe(index, arrayElems.getDecimal(arrayIdx));
        } else {
            throw new UnsupportedOperationException(
                "Unsupported leaf type for Row->Arrow conversion: " + type);
        }
    }

    private static void writeList(
            ListVector vector, int index, ArrayType type, ArrayValue array) {
        DataType elementType = type.getElementType();
        ColumnVector elements = array.getElements();
        FieldVector dataVector = vector.getDataVector();
        int start = vector.startNewValue(index);
        int size = array.getSize();
        for (int i = 0; i < size; i++) {
            writeElemFromArray(dataVector, start + i, elementType, elements, i);
        }
        vector.endValue(index, size);
    }

    private static void writeMap(MapVector vector, int index, MapType type, MapValue map) {
        DataType keyType = type.getKeyType();
        DataType valueType = type.getValueType();
        ColumnVector keys = map.getKeys();
        ColumnVector values = map.getValues();
        StructVector entries = (StructVector) vector.getDataVector();
        FieldVector keyVector = entries.getChild(MAP_KEY_NAME);
        FieldVector valueVector = entries.getChild(MAP_VALUE_NAME);
        int start = vector.startNewValue(index);
        int size = map.getSize();
        for (int i = 0; i < size; i++) {
            int entry = start + i;
            entries.setIndexDefined(entry);
            writeElemFromArray(keyVector, entry, keyType, keys, i);
            writeElemFromArray(valueVector, entry, valueType, values, i);
        }
        vector.endValue(index, size);
    }
}
