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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.List;

import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.json.JsonUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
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
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;

import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.Float8Vector;
import org.apache.arrow.vector.IntVector;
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
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;

/** Unit tests for {@link ArrowConversionUtils}: kernel -> Arrow schema and Row -> Arrow export. */
class ArrowConversionUtilsTest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true)
        .add("score", DoubleType.DOUBLE, true)
        .add("active", BooleanType.BOOLEAN, true)
        .add("tags", new ArrayType(StringType.STRING, true), true)
        .add("nested", new StructType().add("x", IntegerType.INTEGER, true), true)
        .add("props", new MapType(StringType.STRING, LongType.LONG, true), true);

    // === kernel StructType -> Arrow Schema =====================================

    @Test
    void toArrowSchema_mapsPrimitivesAndNullability() {
        StructType kernel = new StructType()
            .add("string", StringType.STRING, true)
            .add("long", LongType.LONG, false)
            .add("int", IntegerType.INTEGER, true)
            .add("short", ShortType.SHORT, true)
            .add("byte", ByteType.BYTE, true)
            .add("float", FloatType.FLOAT, true)
            .add("double", DoubleType.DOUBLE, true)
            .add("bool", BooleanType.BOOLEAN, true)
            .add("binary", BinaryType.BINARY, true)
            .add("date", DateType.DATE, true)
            .add("ts", TimestampType.TIMESTAMP, true)
            .add("tsNtz", TimestampNTZType.TIMESTAMP_NTZ, true);

        Schema arrow = ArrowConversionUtils.toArrowSchema(kernel);

        assertEquals(ArrowType.Utf8.INSTANCE, arrowType(arrow, "string"));
        assertEquals(new ArrowType.Int(64, true), arrowType(arrow, "long"));
        assertEquals(new ArrowType.Int(32, true), arrowType(arrow, "int"));
        assertEquals(new ArrowType.Int(16, true), arrowType(arrow, "short"));
        assertEquals(new ArrowType.Int(8, true), arrowType(arrow, "byte"));
        assertEquals(new ArrowType.FloatingPoint(FloatingPointPrecision.SINGLE),
            arrowType(arrow, "float"));
        assertEquals(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE),
            arrowType(arrow, "double"));
        assertEquals(ArrowType.Bool.INSTANCE, arrowType(arrow, "bool"));
        assertEquals(ArrowType.Binary.INSTANCE, arrowType(arrow, "binary"));
        assertEquals(new ArrowType.Date(DateUnit.DAY), arrowType(arrow, "date"));
        assertEquals(new ArrowType.Timestamp(TimeUnit.MICROSECOND, "UTC"), arrowType(arrow, "ts"));
        assertEquals(new ArrowType.Timestamp(TimeUnit.MICROSECOND, null),
            arrowType(arrow, "tsNtz"));

        // Nullability is preserved per-field.
        assertTrue(arrow.findField("string").isNullable());
        assertFalse(arrow.findField("long").isNullable());
    }

    @Test
    void toArrowSchema_mapsDecimal() {
        StructType kernel = new StructType().add("amount", new DecimalType(20, 4), true);
        Schema arrow = ArrowConversionUtils.toArrowSchema(kernel);
        assertEquals(new ArrowType.Decimal(20, 4, 128), arrowType(arrow, "amount"));
    }

    @Test
    void toArrowSchema_shapesNestedStructArrayMap() {
        StructType kernel = new StructType()
            .add("nested", new StructType().add("x", IntegerType.INTEGER, true), true)
            .add("tags", new ArrayType(StringType.STRING, true), true)
            .add("props", new MapType(StringType.STRING, LongType.LONG, true), false);
        Schema arrow = ArrowConversionUtils.toArrowSchema(kernel);

        // struct
        Field nested = arrow.findField("nested");
        assertEquals(ArrowType.Struct.INSTANCE, nested.getType());
        assertEquals(List.of("x"), childNames(nested));

        // array: single child named "$data$"
        Field tags = arrow.findField("tags");
        assertEquals(ArrowType.List.INSTANCE, tags.getType());
        assertEquals(List.of("$data$"), childNames(tags));
        assertEquals(ArrowType.Utf8.INSTANCE, tags.getChildren().get(0).getType());

        // map: List/Map -> "entries" struct -> [key, value]
        Field props = arrow.findField("props");
        assertEquals(new ArrowType.Map(false), props.getType());
        assertFalse(props.isNullable());
        Field entries = props.getChildren().get(0);
        assertEquals("entries", entries.getName());
        assertEquals(ArrowType.Struct.INSTANCE, entries.getType());
        assertFalse(entries.isNullable());
        assertEquals(List.of("key", "value"), childNames(entries));
        // map key is never nullable; value nullability follows valueContainsNull.
        assertFalse(entries.getChildren().get(0).isNullable());
        assertTrue(entries.getChildren().get(1).isNullable());
    }

    @Test
    void toArrowSchema_unsupportedTypeThrows() {
        StructType kernel = new StructType().add("v", VariantType.VARIANT, true);
        assertThrows(IllegalArgumentException.class,
            () -> ArrowConversionUtils.toArrowSchema(kernel));
    }

    // === kernel Rows -> FFI-exported Arrow batch ===============================

    @Test
    void toArrowFFIData_roundTripsScalarsNullsAndNestedTypes() {
        List<Row> rows = rowsFromJson(
            "{\"id\":1,\"name\":\"alice\",\"score\":1.5,\"active\":true,"
                + "\"tags\":[\"x\",\"y\"],\"nested\":{\"x\":7},\"props\":{\"k\":10}}",
            "{\"id\":2,\"name\":null,\"score\":2.5,\"active\":false,"
                + "\"tags\":[],\"nested\":null,\"props\":{}}");

        // importVectorSchemaRoot takes ownership of the exported C data, released via root.close();
        // the source ArrowFFIData must not be closed again afterward.
        ArrowFFIData ffi = ArrowConversionUtils.toArrowFFIData(SCHEMA, rows);
        try (BufferAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = importBatch(allocator, ffi)) {

            assertEquals(2, root.getRowCount());

            // The imported schema matches what ArrowConversionUtils derives from the kernel schema.
            assertEquals(ArrowConversionUtils.toArrowSchema(SCHEMA), root.getSchema());

            IntVector id = (IntVector) root.getVector("id");
            assertEquals(1, id.get(0));
            assertEquals(2, id.get(1));

            VarCharVector name = (VarCharVector) root.getVector("name");
            assertEquals("alice", new String(name.get(0), StandardCharsets.UTF_8));
            assertTrue(name.isNull(1), "row 1 name should be null");

            Float8Vector score = (Float8Vector) root.getVector("score");
            assertEquals(1.5, score.get(0));
            assertEquals(2.5, score.get(1));

            BitVector active = (BitVector) root.getVector("active");
            assertEquals(1, active.get(0));
            assertEquals(0, active.get(1));

            ListVector tags = (ListVector) root.getVector("tags");
            List<?> tags0 = (List<?>) tags.getObject(0);
            assertEquals(2, tags0.size());
            assertEquals("x", tags0.get(0).toString());
            assertEquals("y", tags0.get(1).toString());
            assertEquals(0, ((List<?>) tags.getObject(1)).size());

            StructVector nested = (StructVector) root.getVector("nested");
            IntVector nestedX = (IntVector) nested.getChild("x");
            assertEquals(7, nestedX.get(0));
            assertTrue(nested.isNull(1), "row 1 nested struct should be null");

            MapVector props = (MapVector) root.getVector("props");
            assertEquals(1, ((List<?>) props.getObject(0)).size());
            assertEquals(0, ((List<?>) props.getObject(1)).size());
        }
    }

    @Test
    void toArrowFFIData_handlesEmptyRowList() {
        ArrowFFIData ffi = ArrowConversionUtils.toArrowFFIData(SCHEMA, List.of());
        try (BufferAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = importBatch(allocator, ffi)) {
            assertEquals(0, root.getRowCount());
            assertEquals(ArrowConversionUtils.toArrowSchema(SCHEMA), root.getSchema());
            assertFalse(root.getSchema().getFields().isEmpty());
        }
    }

    @Test
    void toArrowFFIData_precomputedArrowSchemaMatches() {
        List<Row> rows = rowsFromJson(
            "{\"id\":1,\"name\":\"alice\",\"score\":1.5,\"active\":true,"
                + "\"tags\":[\"x\"],\"nested\":{\"x\":7},\"props\":{\"k\":10}}");
        Schema arrowSchema = ArrowConversionUtils.toArrowSchema(SCHEMA);

        // The precomputed-schema overload (for reusing a schema across batches) produces an
        // equivalent batch to the convenience overload that derives the schema internally.
        ArrowFFIData ffi = ArrowConversionUtils.toArrowFFIData(SCHEMA, arrowSchema, rows);
        try (BufferAllocator allocator = new RootAllocator();
             VectorSchemaRoot root = importBatch(allocator, ffi)) {
            assertEquals(1, root.getRowCount());
            assertEquals(arrowSchema, root.getSchema());
            IntVector id = (IntVector) root.getVector("id");
            assertEquals(1, id.get(0));
            VarCharVector name = (VarCharVector) root.getVector("name");
            assertEquals("alice", new String(name.get(0), StandardCharsets.UTF_8));
        }
    }

    // === helpers ===============================================================

    private static ArrowType arrowType(Schema schema, String name) {
        return schema.findField(name).getType();
    }

    private static List<String> childNames(Field field) {
        return field.getChildren().stream().map(Field::getName).toList();
    }

    private static List<Row> rowsFromJson(String... jsonRows) {
        List<Row> rows = new ArrayList<>(jsonRows.length);
        for (String json : jsonRows) {
            rows.add(JsonUtils.rowFromJson(json, SCHEMA));
        }
        return rows;
    }

    private static VectorSchemaRoot importBatch(BufferAllocator allocator, ArrowFFIData ffi) {
        return org.apache.arrow.c.Data.importVectorSchemaRoot(
            allocator, ffi.getArray(), ffi.getSchema(), null);
    }
}
