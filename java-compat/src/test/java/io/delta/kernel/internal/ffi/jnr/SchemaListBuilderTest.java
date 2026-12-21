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

import io.delta.kernel.util.JnrOnly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.params.provider.Arguments.arguments;

/**
 * Exhaustive unit tests for {@link SchemaListBuilder}: list allocation, every field kind
 * (primitives, decimal, and the struct/array/map composites), nested composites, field
 * attributes, metadata coercion, and the builder's error paths.
 */
@JnrOnly
class SchemaListBuilderTest {

    private static final Map<String, Object> EMPTY = SchemaListBuilder.emptyMetadata();
    private static final String NO_CRS = "";
    private static final String NO_ALGORITHM = "";

    // == List allocation ========================================================

    @Test
    void allocateList_returnsMonotonicIdsStartingAtZero() {
        SchemaListBuilder builder = new SchemaListBuilder();
        assertEquals(0L, builder.allocateList(0));
        assertEquals(1L, builder.allocateList(4));
        assertEquals(2L, builder.allocateList(-1));
        assertEquals(3L, builder.allocateList(Long.MAX_VALUE));
    }

    // == Primitive kinds ========================================================

    static Stream<Arguments> primitiveKinds() {
        return Stream.of(
            arguments(SchemaListBuilder.KIND_STRING, StringType.class),
            arguments(SchemaListBuilder.KIND_LONG, LongType.class),
            arguments(SchemaListBuilder.KIND_INTEGER, IntegerType.class),
            arguments(SchemaListBuilder.KIND_SHORT, ShortType.class),
            arguments(SchemaListBuilder.KIND_BYTE, ByteType.class),
            arguments(SchemaListBuilder.KIND_FLOAT, FloatType.class),
            arguments(SchemaListBuilder.KIND_DOUBLE, DoubleType.class),
            arguments(SchemaListBuilder.KIND_BOOLEAN, BooleanType.class),
            arguments(SchemaListBuilder.KIND_BINARY, BinaryType.class),
            arguments(SchemaListBuilder.KIND_DATE, DateType.class),
            arguments(SchemaListBuilder.KIND_TIMESTAMP, TimestampType.class),
            arguments(SchemaListBuilder.KIND_TIMESTAMP_NTZ, TimestampNTZType.class),
            arguments(SchemaListBuilder.KIND_VARIANT, VariantType.class),
            arguments(
                SchemaListBuilder.KIND_INTERVAL_YEAR_MONTH, IntervalYearMonthType.class),
            arguments(SchemaListBuilder.KIND_INTERVAL_DAY_TIME, IntervalDayTimeType.class),
            arguments(SchemaListBuilder.KIND_VOID, VoidType.class));
    }

    @ParameterizedTest(name = "kind {0} -> {1}")
    @MethodSource("primitiveKinds")
    void addField_primitiveKind_mapsToExpectedType(int kind, Class<? extends DataType> expected) {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(kind, listId, "f", true, EMPTY, -1, 0, 0, NO_CRS, NO_ALGORITHM);

        StructType result = builder.buildResult(listId);
        assertEquals(1, result.length());
        assertInstanceOf(expected, result.at(0).getDataType());
    }

    @Test
    void addField_decimal_preservesPrecisionAndScale() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_DECIMAL,
            listId,
            "d",
            true,
            EMPTY,
            -1,
            12,
            4,
            NO_CRS,
            NO_ALGORITHM
        );

        DataType type = builder.buildResult(listId).at(0).getDataType();
        DecimalType decimal = assertInstanceOf(DecimalType.class, type);
        assertEquals(12, decimal.getPrecision());
        assertEquals(4, decimal.getScale());
    }

    @Test
    void addField_geometry_preservesCrs() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_GEOMETRY,
            listId,
            "g",
            true,
            EMPTY,
            -1,
            0,
            0,
            "OGC:CRS84",
            ""
        );

        DataType type = builder.buildResult(listId).at(0).getDataType();
        GeometryType geometry = assertInstanceOf(GeometryType.class, type);
        assertEquals("OGC:CRS84", geometry.getCRS());
    }

    @Test
    void addField_geography_preservesCrsAndAlgorithm() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_GEOGRAPHY,
            listId,
            "g",
            true,
            EMPTY,
            -1,
            0,
            0,
            "OGC:CRS84",
            "spherical"
        );

        DataType type = builder.buildResult(listId).at(0).getDataType();
        GeographyType geography = assertInstanceOf(GeographyType.class, type);
        assertEquals("OGC:CRS84", geography.getCRS());
        assertEquals("spherical", geography.getAlgorithm());
    }

    @Test
    void addField_userDefined_rejectsWithoutAppendingPhysicalType() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        assertThrows(UnsupportedOperationException.class, () -> builder.addField(
            SchemaListBuilder.KIND_USER_DEFINED, listId, "udt", true, EMPTY, -1, 0, 0,
            NO_CRS, NO_ALGORITHM));
        assertEquals(0, builder.buildResult(listId).length());
    }

    // == Field attributes =======================================================

    @Test
    void addField_preservesName() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listId,
            "my_col",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        assertEquals("my_col", builder.buildResult(listId).at(0).getName());
    }

    @ParameterizedTest(name = "nullable={0}")
    @ValueSource(booleans = {true, false})
    void addField_preservesNullableFlag(boolean nullable) {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            listId,
            "f",
            nullable,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        assertEquals(nullable, builder.buildResult(listId).at(0).isNullable());
    }

    // == Struct composite =======================================================

    @Test
    void addField_struct_buildsNestedStructFromChildList() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long child = builder.allocateList(2);
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            child,
            "a",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            child,
            "b",
            false,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        long root = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRUCT,
            root,
            "s",
            true,
            EMPTY,
            child,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        StructType result = builder.buildResult(root);
        assertEquals(1, result.length());
        StructType nested = assertInstanceOf(StructType.class, result.at(0).getDataType());
        assertEquals(2, nested.length());
        assertEquals("a", nested.at(0).getName());
        assertInstanceOf(IntegerType.class, nested.at(0).getDataType());
        assertTrue(nested.at(0).isNullable());
        assertEquals("b", nested.at(1).getName());
        assertInstanceOf(StringType.class, nested.at(1).getDataType());
        assertFalse(nested.at(1).isNullable());
    }

    @Test
    void addField_emptyStruct_buildsEmptyNestedStruct() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long child = builder.allocateList(0);
        long root = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRUCT,
            root,
            "s",
            true,
            EMPTY,
            child,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        StructType nested =
            assertInstanceOf(StructType.class, builder.buildResult(root).at(0).getDataType());
        assertEquals(0, nested.length());
    }

    // == Array composite ========================================================

    @ParameterizedTest(name = "containsNull={0}")
    @ValueSource(booleans = {true, false})
    void addField_array_usesElementTypeAndNullability(boolean elementNullable) {
        SchemaListBuilder builder = new SchemaListBuilder();
        long child = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_LONG,
            child,
            "element",
            elementNullable,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        long root = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_ARRAY,
            root,
            "arr",
            true,
            EMPTY,
            child,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        ArrayType array =
            assertInstanceOf(ArrayType.class, builder.buildResult(root).at(0).getDataType());
        assertInstanceOf(LongType.class, array.getElementType());
        assertEquals(elementNullable, array.containsNull());
    }

    @Test
    void addField_arrayWithEmptyChildList_throws() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long child = builder.allocateList(0);
        long root = builder.allocateList(1);
        IllegalStateException e = assertThrows(
            IllegalStateException.class,
            () -> builder.addField(
                      SchemaListBuilder.KIND_ARRAY,
                      root,
                      "arr",
                      true,
                      EMPTY,
                      child,
                      0,
                      0,
                      NO_CRS,
                      NO_ALGORITHM
                  ));
        assertTrue(e.getMessage().contains("ARRAY"), () -> "unexpected: " + e.getMessage());
    }

    // == Map composite ==========================================================

    @ParameterizedTest(name = "valueContainsNull={0}")
    @ValueSource(booleans = {true, false})
    void addField_map_usesKeyValueTypesAndValueNullability(boolean valueNullable) {
        SchemaListBuilder builder = new SchemaListBuilder();
        long child = builder.allocateList(2);
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            child,
            "key",
            false,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            child,
            "value",
            valueNullable,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        long root = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_MAP,
            root,
            "m",
            true,
            EMPTY,
            child,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        MapType map =
            assertInstanceOf(MapType.class, builder.buildResult(root).at(0).getDataType());
        assertInstanceOf(StringType.class, map.getKeyType());
        assertInstanceOf(IntegerType.class, map.getValueType());
        assertEquals(valueNullable, map.isValueContainsNull());
    }

    @ParameterizedTest(name = "childListSize={0}")
    @ValueSource(ints = {1, 3})
    void addField_mapWithWrongChildListSize_throws(int childCount) {
        SchemaListBuilder builder = new SchemaListBuilder();
        long child = builder.allocateList(childCount);
        for (int i = 0; i < childCount; i++) {
            builder.addField(
                SchemaListBuilder.KIND_STRING,
                child,
                "e" + i,
                false,
                EMPTY,
                -1,
                0,
                0,
                NO_CRS,
                NO_ALGORITHM
            );
        }
        long root = builder.allocateList(1);
        IllegalStateException e = assertThrows(
            IllegalStateException.class,
            () -> builder.addField(
                      SchemaListBuilder.KIND_MAP,
                      root,
                      "m",
                      true,
                      EMPTY,
                      child,
                      0,
                      0,
                      NO_CRS,
                      NO_ALGORITHM
                  ));
        assertTrue(e.getMessage().contains("MAP"), () -> "unexpected: " + e.getMessage());
    }

    // == Deeply nested composite ================================================

    @Test
    void addField_deeplyNestedComposite_roundTrips() {
        // Target shape: struct<s: struct<arr: array<struct<x: int>>>>.
        // Children are populated before parents, matching the kernel's post-order walk.
        SchemaListBuilder builder = new SchemaListBuilder();

        long innerStruct = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            innerStruct,
            "x",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        long arrayElement = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRUCT,
            arrayElement,
            "element",
            true,
            EMPTY,
            innerStruct,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        long outerStruct = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_ARRAY,
            outerStruct,
            "arr",
            true,
            EMPTY,
            arrayElement,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        long root = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRUCT,
            root,
            "s",
            true,
            EMPTY,
            outerStruct,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        StructType top = builder.buildResult(root);
        StructType s = assertInstanceOf(StructType.class, top.at(0).getDataType());
        ArrayType arr = assertInstanceOf(ArrayType.class, s.at(0).getDataType());
        StructType element = assertInstanceOf(StructType.class, arr.getElementType());
        assertEquals("x", element.at(0).getName());
        assertInstanceOf(IntegerType.class, element.at(0).getDataType());
    }

    // == buildResult / sibling grouping =========================================

    @Test
    void buildResult_unknownTopListId_returnsEmptyStruct() {
        SchemaListBuilder builder = new SchemaListBuilder();
        assertEquals(0, builder.buildResult(999L).length());
    }

    @Test
    void buildResult_preservesFieldOrder() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(3);
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            listId,
            "first",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listId,
            "second",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        builder.addField(
            SchemaListBuilder.KIND_BOOLEAN,
            listId,
            "third",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        List<String> names = builder.buildResult(listId).fields().stream()
            .map(StructField::getName)
            .collect(Collectors.toList());
        assertEquals(List.of("first", "second", "third"), names);
    }

    @Test
    void addField_groupsFieldsBySiblingListId() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listA = builder.allocateList(1);
        long listB = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            listA,
            "a",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listB,
            "b",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        assertEquals("a", builder.buildResult(listA).at(0).getName());
        assertEquals("b", builder.buildResult(listB).at(0).getName());
    }

    @Test
    void addField_toUnallocatedSiblingList_createsItLazily() {
        SchemaListBuilder builder = new SchemaListBuilder();
        builder.addField(
            SchemaListBuilder.KIND_INTEGER,
            42L,
            "x",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        StructType result = builder.buildResult(42L);
        assertEquals(1, result.length());
        assertEquals("x", result.at(0).getName());
    }

    // == Metadata coercion ======================================================

    @Test
    void addField_emptyMetadata_yieldsEmptyMetadata() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listId,
            "f",
            true,
            EMPTY,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        assertTrue(builder.buildResult(listId).at(0).getMetadata().getEntries().isEmpty());
    }

    @Test
    void addField_nullMetadata_yieldsEmptyMetadata() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listId,
            "f",
            true,
            null,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );
        assertTrue(builder.buildResult(listId).at(0).getMetadata().getEntries().isEmpty());
    }

    @Test
    void addField_metadataValueTypesRoundTrip() {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("str", "hello");
        metadata.put("long", 7L);
        metadata.put("double", 3.5);
        metadata.put("bool", true);
        metadata.put("null", null);

        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listId,
            "f",
            true,
            metadata,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        FieldMetadata fm = builder.buildResult(listId).at(0).getMetadata();
        assertEquals("hello", fm.getString("str"));
        assertEquals(7L, fm.getLong("long").longValue());
        assertEquals(3.5, fm.getDouble("double").doubleValue());
        assertTrue(fm.getBoolean("bool"));
        assertTrue(fm.contains("null"));
        assertNull(fm.get("null"));
    }

    @Test
    void addField_typedLongValue_isStoredAsLong() {
        // The FFI delivery path hands already-typed values to addField; a column-mapping
        // id arrives as a Long and must round-trip through FieldMetadata.getLong.
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("delta.columnMapping.id", 42L);

        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_STRING,
            listId,
            "f",
            true,
            metadata,
            -1,
            0,
            0,
            NO_CRS,
            NO_ALGORITHM
        );

        assertEquals(42L, builder.buildResult(listId).at(0).getMetadata()
            .getLong("delta.columnMapping.id").longValue());
    }

    @Test
    void addField_unsupportedMetadataValueType_throws() {
        Map<String, Object> metadata = new HashMap<>();
        metadata.put("bad", 7); // Integer is not a supported metadata value type.

        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        IllegalArgumentException e = assertThrows(
            IllegalArgumentException.class,
            () -> builder.addField(
                      SchemaListBuilder.KIND_STRING,
                      listId,
                      "f",
                      true,
                      metadata,
                      -1,
                      0,
                      0,
                      NO_CRS,
                      NO_ALGORITHM
                  ));
        assertTrue(e.getMessage().contains("bad"), () -> "unexpected: " + e.getMessage());
    }

    // == Error paths ============================================================

    @Test
    void addField_voidKind_mapsToVoidSingleton() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        builder.addField(
            SchemaListBuilder.KIND_VOID, listId, "n", true, EMPTY, -1, 0, 0, NO_CRS, NO_ALGORITHM);

        StructType result = builder.buildResult(listId);
        assertEquals(1, result.length());
        assertSame(VoidType.VOID, result.at(0).getDataType());
    }

    @Test
    void addField_unknownKind_throwsIllegalState() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long listId = builder.allocateList(1);
        int unknownKind = 999;
        IllegalStateException e = assertThrows(
            IllegalStateException.class,
            () -> builder.addField(
                      unknownKind,
                      listId,
                      "x",
                      true,
                      EMPTY,
                      -1,
                      0,
                      0,
                      NO_CRS,
                      NO_ALGORITHM
                  ));
        assertTrue(
            e.getMessage().contains(Integer.toString(unknownKind)),
            () -> "message should name the offending kind; got: " + e.getMessage());
    }

    @Test
    void addField_complexTypeWithMissingChildList_throws() {
        SchemaListBuilder builder = new SchemaListBuilder();
        long root = builder.allocateList(1);
        long missingChildId = 12345L;
        IllegalStateException e = assertThrows(
            IllegalStateException.class,
            () -> builder.addField(
                      SchemaListBuilder.KIND_STRUCT,
                      root,
                      "s",
                      true,
                      EMPTY,
                      missingChildId,
                      0,
                      0,
                      NO_CRS,
                      NO_ALGORITHM
                  ));
        assertTrue(
            e.getMessage().contains("missing child list"),
            () -> "unexpected: " + e.getMessage());
    }
}
