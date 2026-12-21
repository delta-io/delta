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
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.types.VoidType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link KernelSchemaVisitor}. Uses a recording
 * {@link SchemaItemVisitor} to verify the visitor produces the correct
 * callback sequence for {@code io.delta.kernel.types} schema types.
 */
@BackendParameterized
class KernelSchemaVisitorTest {

    private final KernelSchemaVisitor visitor = KernelSchemaVisitor.INSTANCE;

    @Test
    void testSingleIntColumn() {
        StructType schema = new StructType().add("id", IntegerType.INTEGER);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of("integer(id,true)", "struct(,[1],false)"), rec.calls);
    }

    @Test
    void testIntervalColumnsAreTranslatedOutbound() {
        RecordingVisitor ym = new RecordingVisitor();
        visitor.visit(new StructType().add("i", IntervalYearMonthType.INTERVAL_YEAR_MONTH), ym);
        assertEquals(List.of("intervalYearMonth(i,true)", "struct(,[1],false)"), ym.calls);

        RecordingVisitor dt = new RecordingVisitor();
        visitor.visit(new StructType().add("i", IntervalDayTimeType.INTERVAL_DAY_TIME), dt);
        assertEquals(List.of("intervalDayTime(i,true)", "struct(,[1],false)"), dt.calls);
    }

    @Test
    void testMultipleColumns() {
        StructType schema = new StructType()
            .add("id", IntegerType.INTEGER)
            .add("name", StringType.STRING)
            .add("active", BooleanType.BOOLEAN);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "integer(id,true)",
            "string(name,true)",
            "boolean(active,true)",
            "struct(,[1, 2, 3],false)"
        ), rec.calls);
    }

    @Test
    void testAllPrimitiveTypes() {
        StructType schema = new StructType()
            .add("a", BooleanType.BOOLEAN)
            .add("b", ByteType.BYTE)
            .add("c", ShortType.SHORT)
            .add("d", IntegerType.INTEGER)
            .add("e", LongType.LONG)
            .add("f", FloatType.FLOAT)
            .add("g", DoubleType.DOUBLE)
            .add("h", StringType.STRING)
            .add("i", BinaryType.BINARY)
            .add("j", DateType.DATE)
            .add("k", TimestampType.TIMESTAMP)
            .add("l", TimestampNTZType.TIMESTAMP_NTZ);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "boolean(a,true)", "byte(b,true)", "short(c,true)", "integer(d,true)",
            "long(e,true)", "float(f,true)", "double(g,true)", "string(h,true)",
            "binary(i,true)", "date(j,true)", "timestamp(k,true)", "timestampNtz(l,true)",
            "struct(,[1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12],false)"
        ), rec.calls);
    }

    @Test
    void testDecimalType() {
        StructType schema = new StructType()
            .add("amount", new DecimalType(10, 2));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of("decimal(amount,10,2,true)", "struct(,[1],false)"), rec.calls);
    }

    @Test
    void testNestedStruct() {
        StructType inner = new StructType()
            .add("city", StringType.STRING)
            .add("zip", IntegerType.INTEGER);
        StructType schema = new StructType()
            .add("id", IntegerType.INTEGER)
            .add("address", inner, true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "integer(id,true)",
            "string(city,true)", "integer(zip,true)", "struct(address,[2, 3],true)",
            "struct(,[1, 4],false)"
        ), rec.calls);
    }

    @Test
    void testNonNullableField() {
        StructType schema = new StructType()
            .add("id", IntegerType.INTEGER, false);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of("integer(id,false)", "struct(,[1],false)"), rec.calls);
    }

    @Test
    void testEmptySchema() {
        StructType schema = new StructType();
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of("struct(,[],false)"), rec.calls);
    }

    @Test
    void testDeeplyNestedStruct() {
        StructType level2 = new StructType().add("value", StringType.STRING);
        StructType level1 = new StructType().add("inner", level2, true);
        StructType schema = new StructType().add("outer", level1, true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "string(value,true)",
            "struct(inner,[1],true)",
            "struct(outer,[2],true)",
            "struct(,[3],false)"
        ), rec.calls);
    }

    @Test
    void testArrayType() {
        StructType schema = new StructType()
            .add("tags", new ArrayType(StringType.STRING, true), true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "string(element,true)",
            "array(tags,1,true)",
            "struct(,[2],false)"
        ), rec.calls);
    }

    @Test
    void testMapType() {
        StructType schema = new StructType()
            .add("props", new MapType(StringType.STRING, StringType.STRING, true), true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "string(key,false)",
            "string(value,true)",
            "map(props,1,2,true)",
            "struct(,[3],false)"
        ), rec.calls);
    }

    @Test
    void testVariantType() {
        StructType schema = new StructType()
            .add("v", VariantType.VARIANT, true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        // Variant encodes as: binary(value) + binary(metadata) -> struct(variant) -> variant(v)
        assertEquals(List.of(
            "binary(value,false)",
            "binary(metadata,false)",
            "struct(variant,[1, 2],false)",
            "variant(v,3,true)",
            "struct(,[4],false)"
        ), rec.calls);
    }

    @Test
    void testVoidType() {
        StructType schema = new StructType().add("v", VoidType.VOID, true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of("void(v,true)", "struct(,[1],false)"), rec.calls);
    }

    @Test
    void testGeometryType() {
        StructType schema = new StructType().add("g", GeometryType.ofCRS("OGC:CRS84"), true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "geometry(g,true,OGC:CRS84)",
            "struct(,[1],false)"
        ), rec.calls);
    }

    @Test
    void testGeographyType() {
        StructType schema =
            new StructType().add("g", new GeographyType("OGC:CRS84", "spherical"), true);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(schema, rec);

        assertEquals(List.of(
            "geography(g,true,OGC:CRS84,spherical)",
            "struct(,[1],false)"
        ), rec.calls);
    }

    // === Recording visitor ========================================================

    private static class RecordingVisitor implements SchemaItemVisitor {
        final List<String> calls = new ArrayList<>();
        private long nextId = 1;

        private long record(String call) {
            calls.add(call);
            return nextId++;
        }

        @Override
        public long visitString(String n, boolean nl, FieldMetadata metadata) {
            return record("string(" + n + "," + nl + ")");
        }
        @Override
        public long visitLong(String n, boolean nl, FieldMetadata metadata) {
            return record("long(" + n + "," + nl + ")");
        }
        @Override
        public long visitInteger(String n, boolean nl, FieldMetadata metadata) {
            return record("integer(" + n + "," + nl + ")");
        }
        @Override
        public long visitShort(String n, boolean nl, FieldMetadata metadata) {
            return record("short(" + n + "," + nl + ")");
        }
        @Override
        public long visitByte(String n, boolean nl, FieldMetadata metadata) {
            return record("byte(" + n + "," + nl + ")");
        }
        @Override
        public long visitFloat(String n, boolean nl, FieldMetadata metadata) {
            return record("float(" + n + "," + nl + ")");
        }
        @Override
        public long visitDouble(String n, boolean nl, FieldMetadata metadata) {
            return record("double(" + n + "," + nl + ")");
        }
        @Override
        public long visitBoolean(String n, boolean nl, FieldMetadata metadata) {
            return record("boolean(" + n + "," + nl + ")");
        }
        @Override
        public long visitBinary(String n, boolean nl, FieldMetadata metadata) {
            return record("binary(" + n + "," + nl + ")");
        }
        @Override
        public long visitDate(String n, boolean nl, FieldMetadata metadata) {
            return record("date(" + n + "," + nl + ")");
        }
        @Override
        public long visitTimestamp(String n, boolean nl, FieldMetadata metadata) {
            return record("timestamp(" + n + "," + nl + ")");
        }
        @Override
        public long visitTimestampNtz(String n, boolean nl, FieldMetadata metadata) {
            return record("timestampNtz(" + n + "," + nl + ")");
        }
        @Override
        public long visitIntervalYearMonth(String n, boolean nl, FieldMetadata metadata) {
            return record("intervalYearMonth(" + n + "," + nl + ")");
        }
        @Override
        public long visitIntervalDayTime(String n, boolean nl, FieldMetadata metadata) {
            return record("intervalDayTime(" + n + "," + nl + ")");
        }
        @Override
        public long visitVoid(String n, boolean nl, FieldMetadata metadata) {
            return record("void(" + n + "," + nl + ")");
        }
        @Override
        public long visitDecimal(
                String n, byte p, byte s, boolean nl, FieldMetadata metadata) {
            return record("decimal(" + n + "," + p + "," + s + "," + nl + ")");
        }
        @Override
        public long visitStruct(
                String n, long[] ids, boolean nl, FieldMetadata metadata) {
            return record("struct(" + n + "," + Arrays.toString(ids) + "," + nl + ")");
        }
        @Override
        public long visitArray(
                String n, long elemId, boolean nl, FieldMetadata metadata) {
            return record("array(" + n + "," + elemId + "," + nl + ")");
        }
        @Override
        public long visitMap(
                String n,
                long keyId,
                long valId,
                boolean nl,
                FieldMetadata metadata) {
            return record("map(" + n + "," + keyId + "," + valId + "," + nl + ")");
        }
        @Override
        public long visitVariant(
                String n, long structId, boolean nl, FieldMetadata metadata) {
            return record("variant(" + n + "," + structId + "," + nl + ")");
        }
        @Override
        public long visitGeometry(
                String n, boolean nl, String crs, FieldMetadata metadata) {
            return record("geometry(" + n + "," + nl + "," + crs + ")");
        }
        @Override
        public long visitGeography(
                String n,
                boolean nl,
                String crs,
                String algorithm,
                FieldMetadata metadata) {
            return record("geography(" + n + "," + nl + "," + crs + "," + algorithm + ")");
        }
    }
}
