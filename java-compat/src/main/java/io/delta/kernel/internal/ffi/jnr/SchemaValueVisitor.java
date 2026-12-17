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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.internal.schema.FieldMetadataConversions;
import io.delta.unified_kernel.schema.DataType;
import io.delta.unified_kernel.schema.StructField;
import io.delta.unified_kernel.schema.StructType;
import io.delta.kernel.visitor.schema.SchemaItemVisitor;
import io.delta.kernel.visitor.schema.SchemaVisitor;
import io.delta.kernel.types.FieldMetadata;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

/** Materializes legacy schema visitors as independent unified values. */
final class SchemaValueVisitor implements SchemaItemVisitor {
    private final List<StructField> fields = new ArrayList<>();

    static <S> StructType convert(S schema, SchemaVisitor<S> visitor) {
        SchemaValueVisitor values = new SchemaValueVisitor();
        long root = visitor.visit(schema, values);
        return (StructType) values.field(root).dataType();
    }

    private StructField field(long id) {
        return fields.get(Math.toIntExact(id));
    }

    private long add(String name, DataType type, boolean nullable, FieldMetadata metadata) {
        fields.add(new StructField(name, type, nullable,
                FieldMetadataConversions.toVisitorMetadata(metadata)));
        return fields.size() - 1L;
    }

    @Override
    public long visitString(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.STRING, nullable, metadata);
    }

    @Override
    public long visitLong(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.LONG, nullable, metadata);
    }

    @Override
    public long visitInteger(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.INTEGER, nullable, metadata);
    }

    @Override
    public long visitShort(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.SHORT, nullable, metadata);
    }

    @Override
    public long visitByte(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.BYTE, nullable, metadata);
    }

    @Override
    public long visitFloat(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.FLOAT, nullable, metadata);
    }

    @Override
    public long visitDouble(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.DOUBLE, nullable, metadata);
    }

    @Override
    public long visitBoolean(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.BOOLEAN, nullable, metadata);
    }

    @Override
    public long visitBinary(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.BINARY, nullable, metadata);
    }

    @Override
    public long visitDate(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.DATE, nullable, metadata);
    }

    @Override
    public long visitTimestamp(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.TIMESTAMP, nullable, metadata);
    }

    @Override
    public long visitTimestampNtz(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.TIMESTAMP_NTZ, nullable, metadata);
    }

    @Override
    public long visitIntervalYearMonth(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.INTERVAL_YEAR_MONTH, nullable, metadata);
    }

    @Override
    public long visitIntervalDayTime(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.INTERVAL_DAY_TIME, nullable, metadata);
    }

    @Override
    public long visitVoid(String name, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.VOID, nullable, metadata);
    }

    @Override
    public long visitDecimal(String name, byte precision, byte scale, boolean nullable,
            FieldMetadata metadata) {
        return add(name, new DataType.Decimal(precision, scale), nullable, metadata);
    }

    @Override
    public long visitStruct(
            String name, long[] children, boolean nullable, FieldMetadata metadata) {
        return add(name, new StructType(Arrays.stream(children).mapToObj(this::field).toList()),
                nullable, metadata);
    }

    @Override
    public long visitArray(String name, long element, boolean nullable, FieldMetadata metadata) {
        StructField value = field(element);
        return add(name, new DataType.Array(value.dataType(), value.nullable()),
                nullable, metadata);
    }

    @Override
    public long visitMap(
            String name, long key, long value, boolean nullable, FieldMetadata metadata) {
        return add(name, new DataType.Map(field(key).dataType(), field(value).dataType(),
                field(value).nullable()), nullable, metadata);
    }

    @Override
    public long visitVariant(String name, long struct, boolean nullable, FieldMetadata metadata) {
        return add(name, DataType.Primitive.VARIANT, nullable, metadata);
    }

    @Override
    public long visitGeometry(String name, boolean nullable, String crs, FieldMetadata metadata) {
        return add(name, new DataType.Geometry(crs), nullable, metadata);
    }

    @Override
    public long visitGeography(String name, boolean nullable, String crs, String algorithm,
            FieldMetadata metadata) {
        return add(name, new DataType.Geography(crs, algorithm), nullable, metadata);
    }
}
