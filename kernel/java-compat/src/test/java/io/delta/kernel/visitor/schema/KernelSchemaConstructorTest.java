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
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.FfiOrJnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import io.delta.kernel.nativeapi.Scan;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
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

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.*;

/**
 * Tests for {@link KernelSchemaConstructor}. Verifies direct constructor behavior and
 * visitor-driven schema construction through the FFI/JNR scan API.
 */
@BackendParameterized
class KernelSchemaConstructorTest {

    private final KernelSchemaConstructor ctor = KernelSchemaConstructor.INSTANCE;

    private static final Map<String, Object> NO_METADATA = Map.of();

    // === Primitive types ==========================================================

    @Test
    void testAllPrimitiveTypes() {
        assertFieldType(DataType.BOOLEAN, BooleanType.BOOLEAN);
        assertFieldType(DataType.BYTE, ByteType.BYTE);
        assertFieldType(DataType.SHORT, ShortType.SHORT);
        assertFieldType(DataType.INTEGER, IntegerType.INTEGER);
        assertFieldType(DataType.LONG, LongType.LONG);
        assertFieldType(DataType.FLOAT, FloatType.FLOAT);
        assertFieldType(DataType.DOUBLE, DoubleType.DOUBLE);
        assertFieldType(DataType.STRING, StringType.STRING);
        assertFieldType(DataType.BINARY, BinaryType.BINARY);
        assertFieldType(DataType.DATE, DateType.DATE);
        assertFieldType(DataType.TIMESTAMP, TimestampType.TIMESTAMP);
        assertFieldType(DataType.TIMESTAMP_NTZ, TimestampNTZType.TIMESTAMP_NTZ);
        assertFieldType(DataType.VARIANT, VariantType.VARIANT);
        assertFieldType(
            DataType.INTERVAL_YEAR_MONTH, IntervalYearMonthType.INTERVAL_YEAR_MONTH);
        assertFieldType(DataType.INTERVAL_DAY_TIME, IntervalDayTimeType.INTERVAL_DAY_TIME);
        assertFieldType(DataType.VOID, VoidType.VOID);
    }

    private void assertFieldType(DataType input, io.delta.kernel.types.DataType expected) {
        StructField field = ctor.constructField("col", input, true, NO_METADATA);
        assertEquals("col", field.getName());
        assertTrue(field.isNullable());
        assertEquals(expected, field.getDataType());
        assertTrue(field.getMetadata().getEntries().isEmpty(),
            "empty metadata input should yield empty FieldMetadata");
    }

    @Test
    void testNonNullableField() {
        StructField field = ctor.constructField("id", DataType.INTEGER, false, NO_METADATA);
        assertFalse(field.isNullable());
    }

    // === Decimal ==================================================================

    @Test
    void testDecimal() {
        StructField field = ctor.constructDecimal("amount", (short) 10, (short) 2, true, NO_METADATA);
        assertEquals("amount", field.getName());
        assertTrue(field.getDataType() instanceof DecimalType);
        DecimalType dt = (DecimalType) field.getDataType();
        assertEquals(10, dt.getPrecision());
        assertEquals(2, dt.getScale());
    }

    @Test
    void testGeometry() {
        StructField field = ctor.constructGeometry("geom", "OGC:CRS84", true, NO_METADATA);

        GeometryType geometry = assertInstanceOf(GeometryType.class, field.getDataType());
        assertEquals("OGC:CRS84", geometry.getCRS());
    }

    @Test
    void testGeography() {
        StructField field =
            ctor.constructGeography("geog", "OGC:CRS84", "spherical", true, NO_METADATA);

        GeographyType geography = assertInstanceOf(GeographyType.class, field.getDataType());
        assertEquals("OGC:CRS84", geography.getCRS());
        assertEquals("spherical", geography.getAlgorithm());
    }

    // === Nested struct ============================================================

    @Test
    void testNestedStruct() {
        StructField city = ctor.constructField("city", DataType.STRING, true, NO_METADATA);
        StructField zip = ctor.constructField("zip", DataType.INTEGER, true, NO_METADATA);
        StructField address = ctor.constructStruct("address", List.of(city, zip), true, NO_METADATA);

        assertEquals("address", address.getName());
        assertTrue(address.getDataType() instanceof StructType);
        StructType nested = (StructType) address.getDataType();
        assertEquals(2, nested.length());
        assertEquals("city", nested.at(0).getName());
        assertEquals("zip", nested.at(1).getName());
    }

    // === Array ====================================================================

    @Test
    void testArray() {
        StructField element = ctor.constructField("element", DataType.STRING, true, NO_METADATA);
        StructField tags = ctor.constructArray("tags", element, false, NO_METADATA);

        assertEquals("tags", tags.getName());
        assertFalse(tags.isNullable());
        assertTrue(tags.getDataType() instanceof ArrayType);
        ArrayType at = (ArrayType) tags.getDataType();
        assertEquals(StringType.STRING, at.getElementType());
        assertTrue(at.containsNull());
    }

    // === Map ======================================================================

    @Test
    void testMap() {
        StructField key = ctor.constructField("key", DataType.STRING, false, NO_METADATA);
        StructField value = ctor.constructField("value", DataType.INTEGER, true, NO_METADATA);
        StructField props = ctor.constructMap("props", key, value, true, NO_METADATA);

        assertEquals("props", props.getName());
        assertTrue(props.getDataType() instanceof MapType);
        MapType mt = (MapType) props.getDataType();
        assertEquals(StringType.STRING, mt.getKeyType());
        assertEquals(IntegerType.INTEGER, mt.getValueType());
        assertTrue(mt.isValueContainsNull());
    }

    // === Full schema ==============================================================

    @Test
    void testConstructSchema() {
        StructField id = ctor.constructField("id", DataType.INTEGER, false, NO_METADATA);
        StructField name = ctor.constructField("name", DataType.STRING, true, NO_METADATA);
        StructType schema = ctor.constructSchema(List.of(id, name));

        assertEquals(2, schema.length());
        assertEquals("id", schema.at(0).getName());
        assertEquals(IntegerType.INTEGER, schema.at(0).getDataType());
        assertFalse(schema.at(0).isNullable());
        assertEquals("name", schema.at(1).getName());
        assertEquals(StringType.STRING, schema.at(1).getDataType());
    }

    // === Field metadata ===========================================================

    @Test
    void testColumnMappingMetadataIsTyped() {
        // The FFI delivery path (JnrSchemaConstructorAdapter) types each value from the
        // kernel's CMetadataValueKind tag, so delta.columnMapping.id reaches the
        // constructor already as a Long and physicalName as a String. The constructor
        // just dispatches by runtime type. End-to-end FFI coverage lives in downstream
        // integration suites.
        Map<String, Object> metadata = Map.of(
            "delta.columnMapping.id", 1L,
            "delta.columnMapping.physicalName", "col-abc123"
        );
        StructField field = ctor.constructField("id", DataType.INTEGER, true, metadata);

        FieldMetadata fm = field.getMetadata();
        assertEquals(Long.valueOf(1L), fm.getLong("delta.columnMapping.id"),
            "delta.columnMapping.id must stay a Long");
        assertEquals("col-abc123", fm.getString("delta.columnMapping.physicalName"));
    }

    @Test
    void testFieldMetadataDispatchesByJavaType() {
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("aLong", 42L);
        metadata.put("aDouble", 3.14);
        metadata.put("aBoolean", true);
        metadata.put("aString", "hello");
        metadata.put("aNull", null);

        StructField field = ctor.constructField("col", DataType.STRING, true, metadata);
        FieldMetadata fm = field.getMetadata();

        assertEquals(Long.valueOf(42L), fm.getLong("aLong"));
        assertEquals(Double.valueOf(3.14), fm.getDouble("aDouble"));
        assertEquals(Boolean.TRUE, fm.getBoolean("aBoolean"));
        assertEquals("hello", fm.getString("aString"));
        assertTrue(fm.contains("aNull"));
        assertNull(fm.get("aNull"));
    }

    @Test
    void testJsonObjectMetadataBecomesNestedFieldMetadata() {
        // __COLLATIONS: the protocol shape is an object keyed by field path, and the kernel
        // reads it back with getMetadata.
        Map<String, Object> metadata = Map.of(
            "__COLLATIONS", Map.of("a.element", "icu.UTF8_LCASE"));

        StructField field = ctor.constructField("a", DataType.STRING, true, metadata);

        FieldMetadata collations = field.getMetadata().getMetadata("__COLLATIONS");
        assertNotNull(collations, "__COLLATIONS must be a nested FieldMetadata");
        assertEquals("icu.UTF8_LCASE", collations.getString("a.element"));
    }

    @Test
    void testJsonArrayMetadataBecomesFieldMetadataArray() {
        // delta.typeChanges: the protocol shape is an array of objects, and both the kernel
        // (getMetadataArray) and V1 Delta read it back as an array.
        Map<String, Object> typeChange = new LinkedHashMap<>();
        typeChange.put("fromType", "integer");
        typeChange.put("toType", "string");
        typeChange.put("tableVersion", 2L);
        Map<String, Object> metadata = Map.of("delta.typeChanges", List.of(typeChange));

        StructField field = ctor.constructField("a", DataType.STRING, true, metadata);

        FieldMetadata[] typeChanges = field.getMetadata().getMetadataArray("delta.typeChanges");
        assertEquals(1, typeChanges.length);
        assertEquals("integer", typeChanges[0].getString("fromType"));
        assertEquals("string", typeChanges[0].getString("toType"));
        assertEquals(Long.valueOf(2L), typeChanges[0].getLong("tableVersion"));
    }

    @Test
    void testScalarJsonArraysBecomeTypedArrays() {
        Map<String, Object> metadata = new LinkedHashMap<>();
        metadata.put("longs", List.of(1L, 2L));
        metadata.put("doubles", List.of(1.5d));
        metadata.put("booleans", List.of(true, false));
        metadata.put("strings", List.of("a", "b"));

        FieldMetadata fm =
            ctor.constructField("col", DataType.STRING, true, metadata).getMetadata();

        assertArrayEquals(new Long[] {1L, 2L}, fm.getLongArray("longs"));
        assertArrayEquals(new Double[] {1.5d}, fm.getDoubleArray("doubles"));
        assertArrayEquals(new Boolean[] {true, false}, fm.getBooleanArray("booleans"));
        assertArrayEquals(new String[] {"a", "b"}, fm.getStringArray("strings"));
    }

    @Test
    void testEmptyJsonArrayMatchesJvmPathElementType() {
        // An empty array carries no element type, and the typed getters cast-check, so the choice
        // is observable. DataTypeJsonSerDe.parseFieldMetadata puts Long[0] for the same input;
        // diverging here would make getLongArray work on one backend and throw on the other.
        Map<String, Object> metadata = Map.of("delta.typeChanges", List.of());

        FieldMetadata fm =
            ctor.constructField("col", DataType.STRING, true, metadata).getMetadata();

        assertEquals(0, fm.getLongArray("delta.typeChanges").length);
    }

    /**
     * Values FieldMetadata cannot represent. The dispatch covers the scalars, plus Map/List for a
     * JSON-tagged value; anything else is a bridge bug, so it fails fast naming the offending key
     * and its own diagnostic rather than coercing via toString.
     */
    @ParameterizedTest(name = "{0}")
    @MethodSource("unrepresentableMetadataValues")
    void testUnrepresentableMetadataValueFailsFast(
            String description, Object value, String expectedDiagnostic) {
        Map<String, Object> metadata = Collections.singletonMap("k", value);

        IllegalArgumentException ex = assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("col", DataType.STRING, true, metadata));
        assertTrue(ex.getMessage().contains("'k'"),
            "exception message should name the offending key, got: " + ex.getMessage());
        assertTrue(ex.getMessage().contains(expectedDiagnostic),
            "exception message should explain the cause, got: " + ex.getMessage());
    }

    private static Stream<Arguments> unrepresentableMetadataValues() {
        return Stream.of(
            Arguments.of("array of mixed element types", List.of(1L, "two"), "share one type"),
            Arguments.of("array holding a null element", Arrays.asList(1L, null),
                "share one type"),
            Arguments.of("array of arrays", List.of(List.of(1L)), "share one type"),
            Arguments.of("object with a non-string key", Map.of(1L, "v"),
                "Non-string metadata key"),
            Arguments.of("value of an unhandled Java type", new java.math.BigInteger("123"),
                "BigInteger"));
    }

    @Test
    void testFieldMetadataNullAndEmpty() {
        // Null and empty metadata inputs both produce empty FieldMetadata.
        StructField a = ctor.constructField("a", DataType.STRING, true, null);
        assertTrue(a.getMetadata().getEntries().isEmpty(),
            "null metadata input should produce empty FieldMetadata");

        StructField b = ctor.constructField("b", DataType.STRING, true, Map.of());
        assertTrue(b.getMetadata().getEntries().isEmpty(),
            "empty metadata input should produce empty FieldMetadata");
    }

    @Test
    void testFieldMetadataPropagatesAcrossComplexTypes() {
        // Mix String and Long values to exercise the full dispatch on every complex type,
        // not just String. Past regressions have specialized dispatch per construct*
        // method; this guards against that recurrence.
        Map<String, Object> arrayMeta = Map.of("k1", "vArray", "k2", 1L);
        Map<String, Object> mapMeta = Map.of("k1", "vMap", "k2", 2L);
        Map<String, Object> structMeta = Map.of("k1", "vStruct", "k2", 3L);
        Map<String, Object> decimalMeta = Map.of("k1", "vDecimal", "k2", 4L);

        StructField element = ctor.constructField("element", DataType.STRING, true, NO_METADATA);
        StructField key = ctor.constructField("key", DataType.STRING, false, NO_METADATA);
        StructField value = ctor.constructField("value", DataType.STRING, true, NO_METADATA);
        StructField inner = ctor.constructField("inner", DataType.STRING, true, NO_METADATA);

        FieldMetadata arrFm =
            ctor.constructArray("arr", element, true, arrayMeta).getMetadata();
        assertEquals("vArray", arrFm.getString("k1"));
        assertEquals(Long.valueOf(1L), arrFm.getLong("k2"));

        FieldMetadata mapFm =
            ctor.constructMap("mp", key, value, true, mapMeta).getMetadata();
        assertEquals("vMap", mapFm.getString("k1"));
        assertEquals(Long.valueOf(2L), mapFm.getLong("k2"));

        FieldMetadata stFm =
            ctor.constructStruct("st", List.of(inner), true, structMeta).getMetadata();
        assertEquals("vStruct", stFm.getString("k1"));
        assertEquals(Long.valueOf(3L), stFm.getLong("k2"));

        FieldMetadata decFm =
            ctor.constructDecimal("dec", (short) 5, (short) 2, true, decimalMeta).getMetadata();
        assertEquals("vDecimal", decFm.getString("k1"));
        assertEquals(Long.valueOf(4L), decFm.getLong("k2"));
    }

    // === Backend visitor integration ============================================

    @Test
    @FfiOrJnrOnly
    void testScanLogicalAndPhysicalSchemasMatchWithoutColumnMapping() throws Exception {
        String tablePath =
            TestResourceUtil.getResourcePath(getClass(), "/all_primitive_types/delta");
        List<FieldNode> logical = logicalSchema(tablePath);
        List<FieldNode> physical = physicalSchema(tablePath);

        assertEquals(logical, physical,
            "logical and physical schemas should match when column mapping is disabled");
        assertEquals(List.of(
            DataType.STRING,
            DataType.LONG,
            DataType.INTEGER,
            DataType.SHORT,
            DataType.BYTE,
            DataType.FLOAT,
            DataType.DOUBLE,
            DataType.BOOLEAN,
            DataType.BINARY,
            DataType.DECIMAL,
            DataType.DATE,
            DataType.TIMESTAMP), logical.stream().map(FieldNode::type).toList());
        FieldNode decimal = logical.stream()
            .filter(field -> field.type() == DataType.DECIMAL)
            .findFirst()
            .orElseThrow();
        assertEquals(5, decimal.precision());
        assertEquals(3, decimal.scale());
        assertAllMetadataEmpty(logical);
    }

    @Test
    @FfiOrJnrOnly
    void testScanSchemaConstructorVisitsNestedTypes() throws Exception {
        List<FieldNode> fields = logicalSchema(
            TestResourceUtil.getResourcePath(getClass(), "/nested_types/delta"));

        assertEquals(List.of("pk", "struct", "array", "map"),
            fields.stream().map(FieldNode::name).toList());
        assertEquals(DataType.INTEGER, fields.get(0).type());

        FieldNode struct = fields.get(1);
        assertEquals(DataType.STRUCT, struct.type());
        assertEquals(List.of("float64", "bool"),
            struct.children().stream().map(FieldNode::name).toList());
        assertEquals(List.of(DataType.DOUBLE, DataType.BOOLEAN),
            struct.children().stream().map(FieldNode::type).toList());

        FieldNode array = fields.get(2);
        assertEquals(DataType.ARRAY, array.type());
        assertEquals(1, array.children().size());
        assertEquals(DataType.SHORT, array.children().get(0).type());

        FieldNode map = fields.get(3);
        assertEquals(DataType.MAP, map.type());
        assertEquals(2, map.children().size());
        assertEquals(DataType.STRING, map.children().get(0).type());
        assertFalse(map.children().get(0).nullable(), "map keys are non-nullable");
        assertEquals(DataType.INTEGER, map.children().get(1).type());
        assertTrue(map.children().get(1).nullable(), "map values are nullable in the fixture");

        assertAllMetadataEmpty(fields);
    }

    private static List<FieldNode> logicalSchema(String tablePath) throws Exception {
        return schema(tablePath, true);
    }

    private static List<FieldNode> physicalSchema(String tablePath) throws Exception {
        return schema(tablePath, false);
    }

    private static List<FieldNode> schema(String tablePath, boolean logical) throws Exception {
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             Scan scan = visitorScan(snapshot.getScanBuilder().build())) {
            RecordingSchemaConstructor constructor = new RecordingSchemaConstructor();
            return logical
                ? scan.getLogicalSchema(constructor)
                : scan.getPhysicalSchema(constructor);
        }
    }

    private static Scan visitorScan(io.delta.kernel.Scan scan) {
        Object candidate = scan;
        if (scan instanceof io.delta.kernel.internal.ScanImpl scanImpl) {
            // The drop-in ScanImpl wraps the backend scan; the visitor schema
            // methods live on the FFI/JNR delegate.
            candidate = scanImpl.getDelegate();
        }
        assertTrue(candidate instanceof Scan,
            "expected visitor-capable io.delta.kernel.nativeapi.Scan, got " + candidate.getClass());
        return (Scan) candidate;
    }

    private static void assertAllMetadataEmpty(List<FieldNode> fields) {
        for (FieldNode field : fields) {
            assertTrue(field.metadata().isEmpty(),
                "field '" + field.name() + "' expected empty metadata, got "
                    + field.metadata());
            assertAllMetadataEmpty(field.children());
        }
    }

    private static Map<String, Object> copyMetadata(Map<String, Object> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return Map.of();
        }
        return new LinkedHashMap<>(metadata);
    }

    private static final class RecordingSchemaConstructor
            implements SchemaConstructor<List<FieldNode>, FieldNode> {

        @Override
        public FieldNode constructField(
                String name,
                DataType dataType,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, dataType, isNullable, List.of(), copyMetadata(metadata), (short) 0,
                (short) 0);
        }

        @Override
        public FieldNode constructDecimal(
                String name,
                short precision,
                short scale,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, DataType.DECIMAL, isNullable, List.of(), copyMetadata(metadata),
                precision, scale);
        }

        @Override
        public FieldNode constructStruct(
                String name,
                List<FieldNode> fields,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, DataType.STRUCT, isNullable, List.copyOf(fields), copyMetadata(metadata),
                (short) 0, (short) 0);
        }

        @Override
        public FieldNode constructArray(
                String name,
                FieldNode elementTypeField,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, DataType.ARRAY, isNullable, List.of(elementTypeField),
                copyMetadata(metadata), (short) 0, (short) 0);
        }

        @Override
        public FieldNode constructMap(
                String name,
                FieldNode keyTypeField,
                FieldNode valueField,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, DataType.MAP, isNullable, List.of(keyTypeField, valueField),
                copyMetadata(metadata), (short) 0, (short) 0);
        }

        @Override
        public FieldNode constructGeometry(
                String name,
                String crs,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, DataType.GEOMETRY, isNullable, List.of(), copyMetadata(metadata),
                (short) 0, (short) 0);
        }

        @Override
        public FieldNode constructGeography(
                String name,
                String crs,
                String algorithm,
                boolean isNullable,
                Map<String, Object> metadata) {
            return new FieldNode(
                name, DataType.GEOGRAPHY, isNullable, List.of(), copyMetadata(metadata),
                (short) 0, (short) 0);
        }

        @Override
        public List<FieldNode> constructSchema(List<FieldNode> fields) {
            return new ArrayList<>(fields);
        }
    }

    private record FieldNode(
            String name,
            DataType type,
            boolean nullable,
            List<FieldNode> children,
            Map<String, Object> metadata,
            short precision,
            short scale) {}

    // === Error cases ==============================================================

    @Test
    void testComplexTypeInConstructFieldThrows() {
        assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("bad", DataType.STRUCT, true, NO_METADATA));
        assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("bad", DataType.ARRAY, true, NO_METADATA));
        assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("bad", DataType.MAP, true, NO_METADATA));
        assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("bad", DataType.DECIMAL, true, NO_METADATA));
        assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("bad", DataType.GEOMETRY, true, NO_METADATA));
        assertThrows(IllegalArgumentException.class,
            () -> ctor.constructField("bad", DataType.GEOGRAPHY, true, NO_METADATA));
    }
}
