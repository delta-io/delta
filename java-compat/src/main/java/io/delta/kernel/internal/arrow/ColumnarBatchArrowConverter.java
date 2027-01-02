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

import java.io.IOException;
import java.math.RoundingMode;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.proto.schema.Schema;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.DateDayVector;
import org.apache.arrow.vector.DecimalVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.Float4Vector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.SmallIntVector;
import org.apache.arrow.vector.TimeStampVector;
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

/** Copies public Delta Kernel column vectors into Arrow vectors. */
public final class ColumnarBatchArrowConverter {

    private ColumnarBatchArrowConverter() {}

    /** Copies batch columns in order into a new Arrow root owned by the caller. */
    public static VectorSchemaRoot toArrow(
            ColumnarBatch input, Schema.StructType schema, BufferAllocator allocator)
            throws IOException {
        VectorSchemaRoot output = VectorSchemaRoot.create(arrowSchema(schema), allocator);
        try {
            output.allocateNew();
            for (int column = 0; column < schema.getFieldsCount(); column++) {
                Schema.StructField field = schema.getFields(column);
                ColumnVector source = input.getColumnVector(column);
                for (int row = 0; row < input.getSize(); row++) {
                    copy(output.getVector(column), row, field.getDataType(), field.getNullable(),
                        source, row);
                }
            }
            output.setRowCount(input.getSize());
            return output;
        } catch (IOException | RuntimeException | Error failure) {
            output.close();
            throw failure;
        }
    }

    /** Converts a Kernel schema into an Arrow schema, preserving field metadata. */
    public static org.apache.arrow.vector.types.pojo.Schema arrowSchema(
            Schema.StructType schema) {
        return new org.apache.arrow.vector.types.pojo.Schema(arrowFields(schema));
    }

    private static List<Field> arrowFields(Schema.StructType schema) {
        List<Field> fields = new ArrayList<>(schema.getFieldsCount());
        for (Schema.StructField field : schema.getFieldsList()) {
            Map<String, String> metadata = new HashMap<>();
            field.getMetadataMap().forEach((key, value) -> metadata.put(key,
                switch (value.getValueCase()) {
                    case NUMBER -> Long.toString(value.getNumber());
                    case STRING -> value.getString();
                    case BOOLEAN -> Boolean.toString(value.getBoolean());
                    case OTHER_JSON -> value.getOtherJson();
                    case VALUE_NOT_SET -> "null";
                }));
            fields.add(arrowField(field.getName(), field.getDataType(), field.getNullable(),
                metadata));
        }
        return fields;
    }

    private static Field arrowField(
            String name, Schema.DataType type, boolean nullable, Map<String, String> metadata) {
        ArrowType arrowType;
        List<Field> children = List.of();
        switch (type.getKindCase()) {
            case STRUCT -> {
                arrowType = ArrowType.Struct.INSTANCE;
                children = arrowFields(type.getStruct());
            }
            case ARRAY -> {
                arrowType = ArrowType.List.INSTANCE;
                children = List.of(arrowField("element", type.getArray().getElementType(),
                    type.getArray().getContainsNull(), Map.of()));
            }
            case MAP -> {
                arrowType = new ArrowType.Map(false);
                Schema.MapType map = type.getMap();
                children = List.of(new Field("entries",
                    FieldType.notNullable(ArrowType.Struct.INSTANCE), List.of(
                        arrowField("key", map.getKeyType(), false, Map.of()),
                        arrowField("value", map.getValueType(), map.getValueContainsNull(),
                            Map.of()))));
            }
            case PRIMITIVE -> arrowType = arrowPrimitive(type.getPrimitive());
            default -> throw unsupported(type);
        }
        return new Field(name, new FieldType(nullable, arrowType, null, metadata), children);
    }

    private static ArrowType arrowPrimitive(Schema.PrimitiveType type) {
        rejectGeo(type);
        if (type.hasDecimal()) {
            return new ArrowType.Decimal(type.getDecimal().getPrecision(),
                type.getDecimal().getScale(), 128);
        }
        return switch (type.getSimple()) {
            case SIMPLE_PRIMITIVE_TYPE_STRING -> ArrowType.Utf8.INSTANCE;
            case SIMPLE_PRIMITIVE_TYPE_BINARY -> ArrowType.Binary.INSTANCE;
            case SIMPLE_PRIMITIVE_TYPE_BOOLEAN -> ArrowType.Bool.INSTANCE;
            case SIMPLE_PRIMITIVE_TYPE_BYTE -> new ArrowType.Int(8, true);
            case SIMPLE_PRIMITIVE_TYPE_SHORT -> new ArrowType.Int(16, true);
            case SIMPLE_PRIMITIVE_TYPE_INTEGER, SIMPLE_PRIMITIVE_TYPE_INTERVAL_YEAR_MONTH ->
                new ArrowType.Int(32, true);
            case SIMPLE_PRIMITIVE_TYPE_LONG, SIMPLE_PRIMITIVE_TYPE_INTERVAL_DAY_TIME ->
                new ArrowType.Int(64, true);
            case SIMPLE_PRIMITIVE_TYPE_FLOAT ->
                new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE);
            case SIMPLE_PRIMITIVE_TYPE_DOUBLE ->
                new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE);
            case SIMPLE_PRIMITIVE_TYPE_DATE -> new ArrowType.Date(DateUnit.DAY);
            case SIMPLE_PRIMITIVE_TYPE_TIMESTAMP ->
                new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC");
            case SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ ->
                new ArrowType.Timestamp(TimeUnit.MICROSECOND, null);
            case SIMPLE_PRIMITIVE_TYPE_VOID -> ArrowType.Null.INSTANCE;
            default -> throw new UnsupportedOperationException("Unsupported type: " + type);
        };
    }

    private static void copy(
            FieldVector output,
            int outputIndex,
            Schema.DataType type,
            boolean nullable,
            ColumnVector input,
            int inputIndex) throws IOException {
        if (input.isNullAt(inputIndex)) {
            if (!nullable) {
                throw new IOException("Missing non-nullable field: " + output.getName());
            }
            output.setNull(outputIndex);
            return;
        }
        switch (type.getKindCase()) {
            case STRUCT -> copyStruct(output, outputIndex, type.getStruct(), input, inputIndex);
            case ARRAY -> copyArray(output, outputIndex, type.getArray(), input, inputIndex);
            case MAP -> copyMap(output, outputIndex, type.getMap(), input, inputIndex);
            case PRIMITIVE -> copyPrimitive(
                output, outputIndex, type.getPrimitive(), input, inputIndex);
            default -> throw unsupported(type);
        }
    }

    private static void copyStruct(FieldVector output, int outputIndex, Schema.StructType type,
            ColumnVector input, int inputIndex) throws IOException {
        StructVector struct = (StructVector) output;
        struct.setIndexDefined(outputIndex);
        for (int childIndex = 0; childIndex < type.getFieldsCount(); childIndex++) {
            Schema.StructField child = type.getFields(childIndex);
            copy(struct.getChild(child.getName()), outputIndex, child.getDataType(),
                child.getNullable(), input.getChild(childIndex), inputIndex);
        }
    }

    private static void copyArray(FieldVector output, int outputIndex, Schema.ArrayType type,
            ColumnVector input, int inputIndex) throws IOException {
        var value = input.getArray(inputIndex);
        ListVector list = (ListVector) output;
        int start = list.startNewValue(outputIndex);
        for (int index = 0; index < value.getSize(); index++) {
            copy(list.getDataVector(), start + index, type.getElementType(),
                type.getContainsNull(), value.getElements(), index);
        }
        list.endValue(outputIndex, value.getSize());
    }

    private static void copyMap(FieldVector output, int outputIndex, Schema.MapType type,
            ColumnVector input, int inputIndex) throws IOException {
        var value = input.getMap(inputIndex);
        MapVector map = (MapVector) output;
        StructVector entries = (StructVector) map.getDataVector();
        int start = map.startNewValue(outputIndex);
        for (int index = 0; index < value.getSize(); index++) {
            entries.setIndexDefined(start + index);
            copy(entries.getChild("key"), start + index, type.getKeyType(), false,
                value.getKeys(), index);
            copy(entries.getChild("value"), start + index, type.getValueType(),
                type.getValueContainsNull(), value.getValues(), index);
        }
        map.endValue(outputIndex, value.getSize());
    }

    private static void copyPrimitive(FieldVector output, int outputIndex,
            Schema.PrimitiveType type, ColumnVector input, int inputIndex) {
        if (type.hasDecimal()) {
            var value = input.getDecimal(inputIndex)
                .setScale(type.getDecimal().getScale(), RoundingMode.UNNECESSARY);
            ((DecimalVector) output).setSafe(outputIndex, value);
            return;
        }
        switch (type.getSimple()) {
            case SIMPLE_PRIMITIVE_TYPE_STRING -> ((VarCharVector) output).setSafe(
                outputIndex, input.getString(inputIndex).getBytes(StandardCharsets.UTF_8));
            case SIMPLE_PRIMITIVE_TYPE_BINARY ->
                ((VarBinaryVector) output).setSafe(outputIndex, input.getBinary(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_BOOLEAN ->
                ((BitVector) output).setSafe(outputIndex, input.getBoolean(inputIndex) ? 1 : 0);
            case SIMPLE_PRIMITIVE_TYPE_BYTE ->
                ((TinyIntVector) output).setSafe(outputIndex, input.getByte(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_SHORT ->
                ((SmallIntVector) output).setSafe(outputIndex, input.getShort(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_INTEGER, SIMPLE_PRIMITIVE_TYPE_INTERVAL_YEAR_MONTH ->
                ((IntVector) output).setSafe(outputIndex, input.getInt(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_LONG, SIMPLE_PRIMITIVE_TYPE_INTERVAL_DAY_TIME ->
                ((BigIntVector) output).setSafe(outputIndex, input.getLong(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_FLOAT ->
                ((Float4Vector) output).setSafe(outputIndex, input.getFloat(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_DOUBLE ->
                ((Float8Vector) output).setSafe(outputIndex, input.getDouble(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_DATE ->
                ((DateDayVector) output).setSafe(outputIndex, input.getInt(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_TIMESTAMP, SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ ->
                ((TimeStampVector) output).setSafe(outputIndex, input.getLong(inputIndex));
            case SIMPLE_PRIMITIVE_TYPE_VOID -> output.setNull(outputIndex);
            default -> throw new UnsupportedOperationException("Unsupported type: " + type);
        }
    }

    private static void rejectGeo(Schema.PrimitiveType type) {
        if (type.hasGeometry() || type.hasGeography()) {
            throw new UnsupportedOperationException(
                "Geometry/Geography Arrow conversion is not supported: " + type.getKindCase());
        }
    }

    private static UnsupportedOperationException unsupported(Schema.DataType type) {
        return new UnsupportedOperationException("Unsupported scan field type: " + type);
    }
}
