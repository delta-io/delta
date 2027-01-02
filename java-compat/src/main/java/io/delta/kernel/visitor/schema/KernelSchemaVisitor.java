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


import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.FieldMetadata;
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

/**
 * A {@link SchemaVisitor} that walks an {@code io.delta.kernel.types.*} {@link StructType} and
 * translates it into {@link SchemaItemVisitor} callbacks for the Rust FFI layer.
 *
 * <p>This bridges the two schema models: the {@code io.delta.kernel.types.*} model uses
 * concrete types ({@link StructType}, {@link StructField}, {@link DataType}), while the Rust
 * kernel uses a visitor callback pattern. Callers who already have those schema types
 * can use this visitor directly:
 *
 * <pre>{@code
 * StructType schema = new StructType()
 *     .add("id", IntegerType.INTEGER)
 *     .add("name", StringType.STRING);
 * Scan scan = snapshot.getScanBuilder()
 *     .withReadSchema(schema, KernelSchemaVisitor.INSTANCE)
 *     .build();
 * }</pre>
 *
 * <p>Complex types: {@link io.delta.kernel.types.ArrayType} is encoded as an array over a
 * synthetic element field (name {@code "element"}) so element nullability matches
 * {@code containsNull}. {@link io.delta.kernel.types.MapType} uses synthetic {@code "key"} and
 * {@code "value"} fields (keys are non-nullable; value nullability follows
 * {@code valueContainsNull}). {@link io.delta.kernel.types.VariantType} is encoded as
 * {@code visitVariant} over a struct with required binary fields {@code "value"} and
 * {@code "metadata"}.
 *
 * @see SchemaVisitor
 * @see SchemaItemVisitor
 */
public class KernelSchemaVisitor implements SchemaVisitor<StructType> {

    /** Shared instance -- this visitor is stateless. */
    public static final KernelSchemaVisitor INSTANCE = new KernelSchemaVisitor();

    private KernelSchemaVisitor() {}

    @Override
    public long visit(StructType schema, SchemaItemVisitor v) {
        long[] fieldIds = new long[schema.length()];
        for (int i = 0; i < schema.length(); i++) {
            fieldIds[i] = visitField(schema.at(i), v);
        }
        return v.visitStruct("", fieldIds, false, FieldMetadata.empty());
    }

    private long visitField(StructField field, SchemaItemVisitor v) {
        String name = field.getName();
        boolean nullable = field.isNullable();
        DataType dt = field.getDataType();
        FieldMetadata metadata = field.getMetadata();

        if (dt instanceof StructType nested) {
            long[] childIds = new long[nested.length()];
            for (int i = 0; i < nested.length(); i++) {
                childIds[i] = visitField(nested.at(i), v);
            }
            return v.visitStruct(name, childIds, nullable, metadata);
        } else if (dt instanceof BooleanType) {
            return v.visitBoolean(name, nullable, metadata);
        } else if (dt instanceof ByteType) {
            return v.visitByte(name, nullable, metadata);
        } else if (dt instanceof ShortType) {
            return v.visitShort(name, nullable, metadata);
        } else if (dt instanceof IntegerType) {
            return v.visitInteger(name, nullable, metadata);
        } else if (dt instanceof LongType) {
            return v.visitLong(name, nullable, metadata);
        } else if (dt instanceof FloatType) {
            return v.visitFloat(name, nullable, metadata);
        } else if (dt instanceof DoubleType) {
            return v.visitDouble(name, nullable, metadata);
        } else if (dt instanceof StringType) {
            return v.visitString(name, nullable, metadata);
        } else if (dt instanceof BinaryType) {
            return v.visitBinary(name, nullable, metadata);
        } else if (dt instanceof DateType) {
            return v.visitDate(name, nullable, metadata);
        } else if (dt instanceof TimestampType) {
            return v.visitTimestamp(name, nullable, metadata);
        } else if (dt instanceof TimestampNTZType) {
            return v.visitTimestampNtz(name, nullable, metadata);
        } else if (dt instanceof DecimalType dec) {
            int p = dec.getPrecision();
            int s = dec.getScale();
            // Delta spec: 0 <= scale <= precision <= 38
            if (p < 1 || p > 38 || s < 0 || s > p) {
                throw new IllegalArgumentException(
                    "Decimal precision/scale out of range: precision=" + p + ", scale=" + s);
            }
            return v.visitDecimal(name, (byte) p, (byte) s, nullable, metadata);
        } else if (dt instanceof ArrayType arr) {
            // Element nullability is encoded in the element field itself, not in the array.
            // Create a synthetic element field to carry the element type + containsNull.
            long elemId = visitField(
                new StructField("element", arr.getElementType(), arr.containsNull()), v);
            return v.visitArray(name, elemId, nullable, metadata);
        } else if (dt instanceof MapType map) {
            // Keys are never nullable; value nullability comes from valueContainsNull.
            long keyId = visitField(
                new StructField("key", map.getKeyType(), false), v);
            long valueId = visitField(
                new StructField("value", map.getValueType(), map.isValueContainsNull()), v);
            return v.visitMap(name, keyId, valueId, nullable, metadata);
        } else if (dt instanceof VariantType) {
            // Variant is backed by a struct with {value: binary, metadata: binary}.
            // Build the required struct so the Rust side can validate it.
            long valueId = v.visitBinary("value", false, FieldMetadata.empty());
            long metadataId = v.visitBinary("metadata", false, FieldMetadata.empty());
            long variantStructId = v.visitStruct("variant",
                new long[]{valueId, metadataId}, false, FieldMetadata.empty());
            return v.visitVariant(name, variantStructId, nullable, metadata);
        } else if (dt instanceof GeometryType geometry) {
            return v.visitGeometry(name, nullable, geometry.getCRS(), metadata);
        } else if (dt instanceof GeographyType geography) {
            return v.visitGeography(
                name, nullable, geography.getCRS(), geography.getAlgorithm(), metadata);
        } else if (dt instanceof IntervalYearMonthType) {
            return v.visitIntervalYearMonth(name, nullable, metadata);
        } else if (dt instanceof IntervalDayTimeType) {
            return v.visitIntervalDayTime(name, nullable, metadata);
        } else if (dt instanceof VoidType) {
            return v.visitVoid(name, nullable, metadata);
        }
        throw new UnsupportedOperationException(
            "Unsupported data type: " + dt.getClass().getSimpleName());
    }
}
