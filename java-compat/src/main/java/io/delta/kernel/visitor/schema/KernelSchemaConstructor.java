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

package io.delta.kernel.visitor.schema;

import io.delta.kernel.visitor.schema.DataType;
import io.delta.kernel.visitor.schema.SchemaConstructor;

import io.delta.kernel.internal.schema.FieldMetadataConversions;
import io.delta.kernel.nativeapi.Scan;
import io.delta.kernel.Snapshot;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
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

import java.util.List;
import java.util.Map;

/**
 * A {@link SchemaConstructor} that builds {@code io.delta.kernel.types} {@link StructType} /
 * {@link StructField} from the Rust FFI schema visitor callbacks.
 *
 * <p>This bridges the FFI -> {@code io.delta.kernel.types} direction: the Rust kernel sends
 * schema data via callbacks ({@link io.delta.kernel.visitor.schema.SchemaConstructor}), and this class
 * materializes it as {@code io.delta.kernel.types} types that callers can use directly.
 *
 * <p>Used internally by the convenience overloads on {@link Snapshot} and {@link Scan}:
 * <pre>{@code
 * // returns StructType directly
 * StructType schema = snapshot.getSchema();
 * StructType logical = scan.getLogicalSchema();
 * }</pre>
 *
 * <p>Field metadata is delivered as {@code Map<String, Object>} and converted to
 * {@link FieldMetadata}, dispatched by each value's Java runtime type. The FFI delivery
 * path types values from the kernel's {@code CMetadataValueKind} tag, so numbers already
 * arrive as {@link Long} and booleans as {@link Boolean}.
 *
 * @see KernelSchemaVisitor
 */
public class KernelSchemaConstructor implements SchemaConstructor<StructType, StructField> {

    /** Shared instance -- this constructor is stateless. */
    public static final KernelSchemaConstructor INSTANCE = new KernelSchemaConstructor();

    private KernelSchemaConstructor() {}

    @Override
    public StructField constructField(String name, DataType dataType, boolean isNullable,
                                      Map<String, Object> metadata) {
        return new StructField(
            name, toKernelType(dataType), isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructField constructDecimal(String name, short precision, short scale,
                                        boolean isNullable, Map<String, Object> metadata) {
        return new StructField(name, new DecimalType(precision, scale), isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructField constructStruct(String name, List<StructField> fields,
                                       boolean isNullable, Map<String, Object> metadata) {
        return new StructField(name, new StructType(fields), isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructField constructArray(String name, StructField elementTypeField,
                                      boolean isNullable, Map<String, Object> metadata) {
        // ArrayType(elementType, containsNull) -- use the element's nullability
        return new StructField(name,
            new ArrayType(
                elementTypeField.getDataType(), elementTypeField.isNullable()),
            isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructField constructMap(String name, StructField keyTypeField,
                                    StructField valueField, boolean isNullable,
                                    Map<String, Object> metadata) {
        return new StructField(name,
            new MapType(
                keyTypeField.getDataType(), valueField.getDataType(), valueField.isNullable()),
            isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructField constructGeometry(String name, String crs, boolean isNullable,
                                         Map<String, Object> metadata) {
        return new StructField(name, GeometryType.ofCRS(crs), isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructField constructGeography(String name, String crs, String algorithm,
                                          boolean isNullable, Map<String, Object> metadata) {
        return new StructField(name, new GeographyType(crs, algorithm), isNullable,
            FieldMetadataConversions.fromVisitorMetadata(metadata));
    }

    @Override
    public StructType constructSchema(List<StructField> fields) {
        return new StructType(fields);
    }

    private static io.delta.kernel.types.DataType toKernelType(DataType dt) {
        return switch (dt) {
            case BOOLEAN -> BooleanType.BOOLEAN;
            case BYTE -> ByteType.BYTE;
            case SHORT -> ShortType.SHORT;
            case INTEGER -> IntegerType.INTEGER;
            case LONG -> LongType.LONG;
            case FLOAT -> FloatType.FLOAT;
            case DOUBLE -> DoubleType.DOUBLE;
            case STRING -> StringType.STRING;
            case BINARY -> BinaryType.BINARY;
            case DATE -> DateType.DATE;
            case TIMESTAMP -> TimestampType.TIMESTAMP;
            case TIMESTAMP_NTZ -> TimestampNTZType.TIMESTAMP_NTZ;
            case VARIANT -> VariantType.VARIANT;
            case INTERVAL_YEAR_MONTH -> IntervalYearMonthType.INTERVAL_YEAR_MONTH;
            case INTERVAL_DAY_TIME -> IntervalDayTimeType.INTERVAL_DAY_TIME;
            case VOID -> VoidType.VOID;
            // DECIMAL, STRUCT, MAP, ARRAY are handled by dedicated construct* methods
            case DECIMAL, STRUCT, MAP, ARRAY, GEOMETRY, GEOGRAPHY ->
                throw new IllegalArgumentException(
                    dt + " should be handled by a dedicated construct method, not constructField");
        };
    }

}
