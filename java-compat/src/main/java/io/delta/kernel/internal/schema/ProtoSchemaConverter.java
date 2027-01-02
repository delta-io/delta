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

package io.delta.kernel.internal.schema;

import java.util.ArrayList;
import java.util.List;
import java.util.Map;

import io.delta.kernel.proto.schema.Schema;
import io.delta.kernel.proto.schema.Schema.MetadataValue;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.IntervalDayTimeType;
import io.delta.kernel.types.IntervalYearMonthType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.types.VoidType;

/**
 * Converts a Kernel proto schema ({@link Schema.StructType}) into {@link StructType}.
 */
public final class ProtoSchemaConverter {

    private ProtoSchemaConverter() {}

    public static StructType toKernelSchema(Schema.StructType proto) {
        List<StructField> fields = new ArrayList<>(proto.getFieldsCount());
        for (Schema.StructField field : proto.getFieldsList()) {
            fields.add(new StructField(
                field.getName(),
                toKernelType(field.getDataType()),
                field.getNullable(),
                toFieldMetadata(field.getMetadataMap())));
        }
        return new StructType(fields);
    }

    private static DataType toKernelType(Schema.DataType dataType) {
        return switch (dataType.getKindCase()) {
            case PRIMITIVE -> toKernelPrimitive(dataType.getPrimitive());
            case ARRAY -> new ArrayType(
                toKernelType(dataType.getArray().getElementType()),
                dataType.getArray().getContainsNull());
            case MAP -> new MapType(
                toKernelType(dataType.getMap().getKeyType()),
                toKernelType(dataType.getMap().getValueType()),
                dataType.getMap().getValueContainsNull());
            case STRUCT -> toKernelSchema(dataType.getStruct());
            case VARIANT -> VariantType.VARIANT;
            case FILE -> throw new UnsupportedOperationException(
                "File types are not supported by the proto schema converter");
            case USER_DEFINED -> throw new UnsupportedOperationException(
                "User-defined types are not supported by the proto schema converter");
            case KIND_NOT_SET -> throw new IllegalArgumentException("DataType.kind is not set");
        };
    }

    private static DataType toKernelPrimitive(Schema.PrimitiveType primitive) {
        return switch (primitive.getKindCase()) {
            case SIMPLE -> switch (primitive.getSimple()) {
                case SIMPLE_PRIMITIVE_TYPE_STRING -> StringType.STRING;
                case SIMPLE_PRIMITIVE_TYPE_LONG -> LongType.LONG;
                case SIMPLE_PRIMITIVE_TYPE_INTEGER -> IntegerType.INTEGER;
                case SIMPLE_PRIMITIVE_TYPE_SHORT -> ShortType.SHORT;
                case SIMPLE_PRIMITIVE_TYPE_BYTE -> ByteType.BYTE;
                case SIMPLE_PRIMITIVE_TYPE_FLOAT -> FloatType.FLOAT;
                case SIMPLE_PRIMITIVE_TYPE_DOUBLE -> DoubleType.DOUBLE;
                case SIMPLE_PRIMITIVE_TYPE_BOOLEAN -> BooleanType.BOOLEAN;
                case SIMPLE_PRIMITIVE_TYPE_BINARY -> BinaryType.BINARY;
                case SIMPLE_PRIMITIVE_TYPE_DATE -> DateType.DATE;
                case SIMPLE_PRIMITIVE_TYPE_TIMESTAMP -> TimestampType.TIMESTAMP;
                case SIMPLE_PRIMITIVE_TYPE_VOID -> VoidType.VOID;
                case SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ -> TimestampNTZType.TIMESTAMP_NTZ;
                case SIMPLE_PRIMITIVE_TYPE_INTERVAL_YEAR_MONTH ->
                    IntervalYearMonthType.INTERVAL_YEAR_MONTH;
                case SIMPLE_PRIMITIVE_TYPE_INTERVAL_DAY_TIME ->
                    IntervalDayTimeType.INTERVAL_DAY_TIME;
                default -> throw new IllegalArgumentException(
                    "Unsupported simple primitive type: " + primitive.getSimple());
            };
            case DECIMAL -> new DecimalType(
                primitive.getDecimal().getPrecision(), primitive.getDecimal().getScale());
            case GEOMETRY, GEOGRAPHY -> throw new UnsupportedOperationException(
                "Geometry/Geography types are not supported: " + primitive.getKindCase());
            case KIND_NOT_SET ->
                throw new IllegalArgumentException("PrimitiveType.kind is not set");
        };
    }

    private static FieldMetadata toFieldMetadata(Map<String, MetadataValue> metadata) {
        if (metadata.isEmpty()) {
            return FieldMetadata.empty();
        }
        FieldMetadata.Builder builder = FieldMetadata.builder();
        metadata.forEach((key, value) -> {
            switch (value.getValueCase()) {
                case NUMBER -> builder.putLong(key, value.getNumber());
                case STRING -> builder.putString(key, value.getString());
                case BOOLEAN -> builder.putBoolean(key, value.getBoolean());
                case OTHER_JSON -> builder.putString(key, value.getOtherJson());
                case VALUE_NOT_SET -> builder.putNull(key);
            }
        });
        return builder.build();
    }
}
