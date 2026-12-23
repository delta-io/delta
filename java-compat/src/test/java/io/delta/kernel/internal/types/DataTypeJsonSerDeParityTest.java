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

package io.delta.kernel.internal.types;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.util.BackendParameterized;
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
import io.delta.kernel.types.TypeChange;
import io.delta.kernel.types.VariantType;
import io.delta.kernel.types.VoidType;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import org.junit.jupiter.api.Test;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.types.DataTypeJsonSerDeSuite} (Scala), pinning the standalone
 * {@link DataTypeJsonSerDe} schema JSON (de)serialization behavior to exactly match the
 * reference: every primitive/complex/collated/type-change case plus error handling.
 */
@BackendParameterized
public class DataTypeJsonSerDeParityTest {

    private static final ObjectMapper objectMapper = new ObjectMapper();

    private static final String COLLATIONS_METADATA_KEY = StructField.COLLATIONS_METADATA_KEY;

    private DataType parse(String json) {
        try {
            return DataTypeJsonSerDe.parseDataType(objectMapper.readTree(json));
        } catch (Exception e) {
            if (e instanceof RuntimeException) {
                throw (RuntimeException) e;
            }
            throw new RuntimeException(e);
        }
    }

    private String serialize(DataType dataType) {
        return DataTypeJsonSerDe.serializeDataType(dataType);
    }

    private void testRoundTrip(String dataTypeJsonString, DataType dataType) {
        // test deserialization
        assertEquals(dataType, parse(dataTypeJsonString));

        // test serialization
        String serializedJson = serialize(dataType);
        assertEquals(dataType, parse(serializedJson));
    }

    private void checkError(String json, String expectedErrorContains) {
        IllegalArgumentException e =
            assertThrows(IllegalArgumentException.class, () -> parse(json));
        assertTrue(e.getMessage().contains(expectedErrorContains));
    }

    private static Object[] c(String json, DataType dataType) {
        return new Object[] {json, dataType};
    }

    /* --------------- Primitive data types (stored as a string) ----------------- */

    @Test
    void serializeDeserializePrimitives() {
        List<Object[]> cases =
            Arrays.asList(
                c("\"string\"", StringType.STRING),
                c("\"long\"", LongType.LONG),
                c("\"short\"", ShortType.SHORT),
                c("\"integer\"", IntegerType.INTEGER),
                c("\"boolean\"", BooleanType.BOOLEAN),
                c("\"byte\"", ByteType.BYTE),
                c("\"float\"", FloatType.FLOAT),
                c("\"double\"", DoubleType.DOUBLE),
                c("\"binary\"", BinaryType.BINARY),
                c("\"date\"", DateType.DATE),
                c("\"timestamp\"", TimestampType.TIMESTAMP),
                c("\"decimal\"", DecimalType.USER_DEFAULT),
                c("\"decimal(10, 5)\"", new DecimalType(10, 5)),
                c("\"variant\"", VariantType.VARIANT),
                c("\"interval year to month\"", IntervalYearMonthType.INTERVAL_YEAR_MONTH),
                c("\"interval day to second\"", IntervalDayTimeType.INTERVAL_DAY_TIME),
                c("\"void\"", VoidType.VOID),
                c("\"geometry\"", GeometryType.ofDefault()),
                c("\"geometry(EPSG:0)\"", GeometryType.ofCRS("EPSG:0")),
                c("\"geography\"", GeographyType.ofDefault()),
                c("\"geography(EPSG:4326)\"", new GeographyType("EPSG:4326", "spherical")),
                c("\"geography(vincenty)\"", new GeographyType("OGC:CRS84", "vincenty")),
                c(
                    "\"geography(EPSG:3857, vincenty)\"",
                    new GeographyType("EPSG:3857", "vincenty")));
        for (Object[] pair : cases) {
            testRoundTrip((String) pair[0], (DataType) pair[1]);
        }
    }

    @Test
    void deserializeSparkStyleYearMonthIntervalAliases() {
        assertEquals(
            IntervalYearMonthType.INTERVAL_YEAR_MONTH, parse("\"interval year to month\""));
        assertEquals(IntervalYearMonthType.INTERVAL_YEAR_MONTH, parse("\"interval year\""));
        assertEquals(IntervalYearMonthType.INTERVAL_YEAR_MONTH, parse("\"interval month\""));
    }

    @Test
    void deserializeSparkStyleDayTimeIntervalAliases() {
        assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval day to second\""));
        assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval day\""));
        assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval hour\""));
        assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval minute\""));
        assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval second\""));
        assertEquals(IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval day to hour\""));
        assertEquals(
            IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval day to minute\""));
        assertEquals(
            IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval hour to minute\""));
        assertEquals(
            IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval hour to second\""));
        assertEquals(
            IntervalDayTimeType.INTERVAL_DAY_TIME, parse("\"interval minute to second\""));
    }

    @Test
    void parseReversedIntervalNamesAreInvalid() {
        checkError(
            "\"interval month to year\"",
            "interval month to year is not a supported delta data type");
        checkError(
            "\"interval hour to day\"",
            "interval hour to day is not a supported delta data type");
        checkError(
            "\"interval second to minute\"",
            "interval second to minute is not a supported delta data type");
        checkError(
            "\"interval second to day\"",
            "interval second to day is not a supported delta data type");
    }

    @Test
    void serializeIntervalUsesCanonicalKernelName() {
        assertEquals(
            "\"interval year to month\"", serialize(IntervalYearMonthType.INTERVAL_YEAR_MONTH));
        assertEquals(
            "\"interval day to second\"", serialize(IntervalDayTimeType.INTERVAL_DAY_TIME));
    }

    @Test
    void deserializeAndSerializeVoid() {
        assertEquals(VoidType.VOID, parse("\"void\""));
        assertEquals("\"void\"", serialize(VoidType.VOID));
    }

    @Test
    void voidParsesNestedInArrayAndStruct() {
        testRoundTrip(
            "{\"type\":\"array\",\"elementType\":\"void\",\"containsNull\":true}",
            new ArrayType(VoidType.VOID, true));
        testRoundTrip(
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"n\",\"type\":\"void\","
                + "\"nullable\":true,\"metadata\":{}}]}",
            new StructType().add("n", VoidType.VOID, true));
    }

    @Test
    void parseUppercaseVoidIsInvalid() {
        // Type names are parsed exact-lowercase; "VOID" is not the canonical primitive name.
        checkError("\"VOID\"", "VOID is not a supported delta data type");
    }

    @Test
    void parseDataTypeInvalidPrimitiveStringDataType() {
        checkError("\"foo\"", "foo is not a supported delta data type");
    }

    @Test
    void parseDataTypeMisFormattedDecimalDataType() {
        checkError("\"decimal(1)\"", "decimal(1) is not a supported delta data type");
    }

    @Test
    void deserializeGeometryWithDefaultCrs() {
        // Parsing "geometry" should use default CRS (OGC:CRS84)
        assertEquals(GeometryType.ofDefault(), parse("\"geometry\""));
        // But serialization always writes full form
        assertEquals("\"geometry(OGC:CRS84)\"", serialize(GeometryType.ofDefault()));
    }

    @Test
    void serializeDeserializeGeometryWithVariousCrsFormats() {
        // Kernel accepts any CRS format; engine validates compatibility
        testRoundTrip("\"geometry(OGC:CRS84)\"", GeometryType.ofCRS("OGC:CRS84"));
        testRoundTrip("\"geometry(EPSG:4326)\"", GeometryType.ofCRS("EPSG:4326"));
        testRoundTrip("\"geometry(EPSG:0)\"", GeometryType.ofCRS("EPSG:0"));
        testRoundTrip("\"geometry(epsg:4326)\"", GeometryType.ofCRS("epsg:4326"));
    }

    @Test
    void deserializeGeographyWithDefaultCrsAndAlgorithm() {
        // Parsing "geography" should use defaults (OGC:CRS84, spherical)
        assertEquals(GeographyType.ofDefault(), parse("\"geography\""));
        // But serialization always writes full form
        assertEquals("\"geography(OGC:CRS84, spherical)\"", serialize(GeographyType.ofDefault()));
    }

    @Test
    void deserializeGeographyWithCrsAndDefaultAlgorithm() {
        // Parsing "geography(<crs>)" should use default algorithm (spherical)
        assertEquals(GeographyType.ofCRS("EPSG:4326"), parse("\"geography(EPSG:4326)\""));
        assertEquals(GeographyType.ofCRS("EPSG:3857"), parse("\"geography(EPSG:3857)\""));
        assertEquals(GeographyType.ofCRS("OGC:CRS84"), parse("\"geography(OGC:CRS84)\""));
        // But serialization always writes full form
        assertEquals(
            "\"geography(EPSG:4326, spherical)\"", serialize(GeographyType.ofCRS("EPSG:4326")));
    }

    @Test
    void deserializeGeographyWithDefaultCrsAndSpecifiedAlgorithm() {
        // Parsing "geography(<algorithm>)" should use default CRS (OGC:CRS84)
        assertEquals(GeographyType.ofAlgorithm("spherical"), parse("\"geography(spherical)\""));
        assertEquals(GeographyType.ofAlgorithm("vincenty"), parse("\"geography(vincenty)\""));
        assertEquals(GeographyType.ofAlgorithm("andoyer"), parse("\"geography(andoyer)\""));
        // But serialization always writes full form
        assertEquals(
            "\"geography(OGC:CRS84, vincenty)\"", serialize(GeographyType.ofAlgorithm("vincenty")));
    }

    @Test
    void serializeDeserializeGeographyWithBothCrsAndAlgorithm() {
        // Both CRS and algorithm specified - round trips correctly
        testRoundTrip(
            "\"geography(EPSG:4326, spherical)\"", new GeographyType("EPSG:4326", "spherical"));
        testRoundTrip(
            "\"geography(EPSG:3857, vincenty)\"", new GeographyType("EPSG:3857", "vincenty"));
        testRoundTrip(
            "\"geography(OGC:CRS84, andoyer)\"", new GeographyType("OGC:CRS84", "andoyer"));
        assertEquals(
            "\"geography(EPSG:4326, vincenty)\"",
            serialize(new GeographyType("EPSG:4326", "vincenty")));
    }

    @Test
    void parseDataTypeInvalidGeometryFormats() {
        // Missing CRS parameter
        checkError("\"geometry()\"", "geometry() is not a supported delta data type");
        // Invalid format with multiple parameters
        checkError(
            "\"geometry(EPSG:4326, extra)\"",
            "geometry(EPSG:4326, extra) is not a supported delta data type");
        checkError(
            "\"geometry(noCollon)\"", "geometry(noCollon) is not a supported delta data type");
    }

    @Test
    void parseDataTypeInvalidGeographyFormats() {
        // Empty parameters
        checkError("\"geography()\"", "geography() is not a supported delta data type");
        // Too many parameters
        checkError(
            "\"geography(EPSG:4326, spherical, extra)\"",
            "geography(EPSG:4326, spherical, extra) is not a supported delta data type");
        // Invalid format
        checkError(
            "\"geography(EPSG:4326,)\"",
            "geography(EPSG:4326,) is not a supported delta data type");
    }

    @Test
    void parseDataTypeInvalidGeographyAlgorithm() {
        String expectedMsg =
            "Algorithm must be one of: spherical, vincenty, thomas, andoyer, karney";
        checkError("\"geography(EPSG:4326, planar)\"", expectedMsg + ", got: planar");
        checkError("\"geography(OGC:CRS84, BoGuS)\"", expectedMsg + ", got: BoGuS");
        checkError("\"geography(haversine)\"", expectedMsg + ", got: haversine");
    }

    @Test
    void parseDataTypeGeographyAcceptsCaseInsensitiveAlgorithm() {
        // Uppercase algorithm input is accepted.
        assertEquals(
            new GeographyType("OGC:CRS84", "SPHERICAL"),
            parse("\"geography(OGC:CRS84, SPHERICAL)\""));
        assertEquals(new GeographyType("OGC:CRS84", "ViNcEnTy"), parse("\"geography(ViNcEnTy)\""));
        assertEquals(
            new GeographyType("OGC:CRS84", "Spherical"),
            parse("\"geography(OGC:CRS84, Spherical)\""));
    }

    /* ---------------  Complex types ----------------- */

    @Test
    void serializeDeserializeArrayType() {
        for (boolean containsNull : new boolean[] {true, false}) {
            for (Object[] element : SAMPLE_JSON_TO_TYPES) {
                String elementJson = (String) element[0];
                DataType elementType = (DataType) element[1];
                // test deserialization
                String json = arrayTypeJson(elementJson, containsNull);
                DataType expectedType = new ArrayType(elementType, containsNull);

                testRoundTrip(json, expectedType);
            }
        }
    }

    @Test
    void serializeDeserializeMapType() {
        for (boolean valueContainsNull : new boolean[] {true, false}) {
            for (Object[] key : SAMPLE_JSON_TO_TYPES) {
                for (Object[] value : SAMPLE_JSON_TO_TYPES) {
                    String keyJson = (String) key[0];
                    DataType keyType = (DataType) key[1];
                    String valueJson = (String) value[0];
                    DataType valueType = (DataType) value[1];
                    String json = mapTypeJson(keyJson, valueJson, valueContainsNull);
                    DataType expectedType = new MapType(keyType, valueType, valueContainsNull);

                    testRoundTrip(json, expectedType);
                }
            }
        }
    }

    @Test
    void serializeDeserializeStructType() {
        for (Object[] col1 : SAMPLE_JSON_TO_TYPES) {
            for (Object[] col2 : SAMPLE_JSON_TO_TYPES) {
                String col1Json = (String) col1[0];
                DataType col1Type = (DataType) col1[1];
                String col2Json = (String) col2[0];
                DataType col2Type = (DataType) col2[1];
                List<String> fieldsJson =
                    Arrays.asList(
                        structFieldJson("col1", col1Json, false),
                        structFieldJson("col2", col2Json, true, "{ \"int\" : 0 }"));

                String json = structTypeJson(fieldsJson);
                DataType expectedType =
                    new StructType()
                        .add("col1", col1Type, false)
                        .add(
                            "col2",
                            col2Type,
                            true,
                            FieldMetadata.builder().putLong("int", 0).build());

                testRoundTrip(json, expectedType);
            }
        }
    }

    @Test
    void serializeDeserializeComplexTypes() {
        for (Object[] pair : SAMPLE_COMPLEX_JSON_TO_TYPES) {
            testRoundTrip((String) pair[0], (DataType) pair[1]);
        }
    }

    @Test
    void serializeDeserializeTypesWithCollatedStrings() {
        for (Object[] pair : SAMPLE_JSON_TO_TYPES_WITH_COLLATION) {
            testRoundTrip((String) pair[0], (DataType) pair[1]);
        }
    }

    @Test
    void deserializeSchemaWithCollatedMapKeyThrowsIllegalArgumentException() {
        // A JSON schema encoding a MapType with a collated StringType key should fail
        // deserialization because MapType rejects collated keys.
        String json =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "m",
                        mapTypeJson("\"string\"", "\"integer\"", false),
                        true,
                        "{\"" + COLLATIONS_METADATA_KEY
                            + "\" : {\"m.key\" : \"ICU.UNICODE_CI\"}}")));

        assertThrows(IllegalArgumentException.class, () -> parse(json));
    }

    @Test
    void serializeDeserializeParsedAndOriginalStructDifferingJustInStringTypeCollation() {
        String json =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "a1",
                        "\"string\"",
                        true,
                        "{\"" + COLLATIONS_METADATA_KEY
                            + "\" : {\"a1\" : \"SPARK.UTF8_LCASE\"}}")));
        DataType dataType = new StructType().add("a1", new StringType("ICU.UNICODE"), true);

        assertNotEquals(dataType, parse(json));
    }

    @Test
    void serializeDeserializeRoundTripTypeChangesMetadata() {
        // Test cases for various type changes based on Delta Protocol specification

        // Case 1: Simple type widening (short -> integer -> long)
        String simpleTypeChangeJson =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "e",
                        "\"long\"",
                        true,
                        "{\"delta.typeChanges\": ["
                            + "{ \"fromType\": \"short\", \"toType\": \"integer\" },"
                            + "{ \"fromType\": \"integer\", \"toType\": \"long\" }"
                            + "]}")));

        DataType simpleTypeChangeDataType =
            new StructType()
                .add(
                    new StructField("e", LongType.LONG, true)
                        .withTypeChanges(
                            Arrays.asList(
                                new TypeChange(ShortType.SHORT, IntegerType.INTEGER),
                                new TypeChange(IntegerType.INTEGER, LongType.LONG))));

        testRoundTrip(simpleTypeChangeJson, simpleTypeChangeDataType);

        // Case 2: Map key type change (float -> double)
        String mapKeyTypeChangeJson =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "e",
                        mapTypeJson("\"double\"", "\"integer\"", true),
                        true,
                        "{\"delta.typeChanges\": ["
                            + "{ \"fromType\": \"float\", \"toType\": \"double\","
                            + " \"fieldPath\": \"key\" }"
                            + "]}")));

        DataType mapKeyTypeChangeDataType =
            new StructType()
                .add(
                    new StructField(
                        "e",
                        new MapType(
                            new StructField("key", DoubleType.DOUBLE, false)
                                .withTypeChanges(
                                    Arrays.asList(
                                        new TypeChange(FloatType.FLOAT, DoubleType.DOUBLE))),
                            new StructField("value", IntegerType.INTEGER, true)),
                        true));

        testRoundTrip(mapKeyTypeChangeJson, mapKeyTypeChangeDataType);

        // Case 3: Nested map value in array type change (decimal scale change)
        String nestedTypeChangeJson =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "e",
                        arrayTypeJson(
                            mapTypeJson("\"string\"", "\"decimal(10,4)\"", true), true),
                        true,
                        "{\"delta.typeChanges\": ["
                            + "{ \"fromType\": \"decimal(6,2)\", \"toType\": \"decimal(10,4)\","
                            + " \"fieldPath\": \"element.value\" }"
                            + "]}")));

        DataType nestedTypeChangeDataType =
            new StructType()
                .add(
                    "e",
                    new ArrayType(
                        new MapType(
                            new StructField("key", StringType.STRING, false),
                            new StructField("value", new DecimalType(10, 4), true)
                                .withTypeChanges(
                                    Arrays.asList(
                                        new TypeChange(
                                            new DecimalType(6, 2), new DecimalType(10, 4))))),
                        true),
                    true);

        testRoundTrip(nestedTypeChangeJson, nestedTypeChangeDataType);

        // Case 4: Combined type changes and collations
        String combinedJson =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "tags",
                        mapTypeJson("\"string\"", "\"string\"", false),
                        true,
                        "{\"" + COLLATIONS_METADATA_KEY + "\": {"
                            + "\"tags.value\": \"ICU.UNICODE\""
                            + "},"
                            + "\"delta.typeChanges\": ["
                            + "{ \"fromType\": \"binary\", \"toType\": \"string\","
                            + " \"fieldPath\": \"value\" }"
                            + "]}")));

        DataType combinedDataType =
            new StructType()
                .add(
                    "tags",
                    new MapType(
                        new StructField("key", StringType.STRING, false),
                        new StructField("value", new StringType("ICU.UNICODE"), false)
                            .withTypeChanges(
                                Arrays.asList(
                                    new TypeChange(BinaryType.BINARY, StringType.STRING)))),
                    true);

        testRoundTrip(combinedJson, combinedDataType);

        // Case 5: Deeply nested maps
        String deeplyNestedMapJson =
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "tags",
                        mapTypeJson(
                            /* key= */ mapTypeJson("\"integer\"", "\"integer\"", false),
                            /* value= */ mapTypeJson("\"long\"", "\"long\"", false),
                            false),
                        true,
                        "{\"delta.typeChanges\": ["
                            + "{ \"fromType\": \"byte\", \"toType\": \"integer\","
                            + " \"fieldPath\": \"key.key\" },"
                            + "{ \"fromType\": \"byte\", \"toType\": \"short\","
                            + " \"fieldPath\": \"key.value\" },"
                            + "{ \"fromType\": \"short\", \"toType\": \"integer\","
                            + " \"fieldPath\": \"key.value\" },"
                            + "{ \"fromType\": \"short\", \"toType\": \"long\","
                            + " \"fieldPath\": \"value.key\" },"
                            + "{ \"fromType\": \"byte\", \"toType\": \"long\","
                            + " \"fieldPath\": \"value.value\" }]}")));

        DataType deeplyNestedMapType =
            new StructType()
                .add(
                    "tags",
                    new MapType(
                        new StructField(
                            "key",
                            new MapType(
                                new StructField("key", IntegerType.INTEGER, false)
                                    .withTypeChanges(
                                        Arrays.asList(
                                            new TypeChange(
                                                ByteType.BYTE, IntegerType.INTEGER))),
                                new StructField("value", IntegerType.INTEGER, false)
                                    .withTypeChanges(
                                        Arrays.asList(
                                            new TypeChange(ByteType.BYTE, ShortType.SHORT),
                                            new TypeChange(
                                                ShortType.SHORT, IntegerType.INTEGER)))),
                            false),
                        new StructField(
                            "value",
                            new MapType(
                                new StructField("key", LongType.LONG, false)
                                    .withTypeChanges(
                                        Arrays.asList(
                                            new TypeChange(ShortType.SHORT, LongType.LONG))),
                                new StructField("value", LongType.LONG, false)
                                    .withTypeChanges(
                                        Arrays.asList(
                                            new TypeChange(ByteType.BYTE, LongType.LONG)))),
                            false)),
                    true);

        testRoundTrip(deeplyNestedMapJson, deeplyNestedMapType);
    }

    @Test
    void serializeDeserializeGeometryAndGeographyAsNestedTypes() {
        // Array of geometry
        testRoundTrip(
            arrayTypeJson("\"geometry(OGC:CRS84)\"", false),
            new ArrayType(GeometryType.ofDefault(), false));

        // Array of geography with non-default CRS and algorithm
        testRoundTrip(
            arrayTypeJson("\"geography(EPSG:4326, vincenty)\"", true),
            new ArrayType(new GeographyType("EPSG:4326", "vincenty"), true));

        // Struct with geometry and geography fields
        testRoundTrip(
            structTypeJson(
                Arrays.asList(
                    structFieldJson("geom", "\"geometry(EPSG:4326)\"", false),
                    structFieldJson("geog", "\"geography(EPSG:3857, spherical)\"", true))),
            new StructType()
                .add("geom", GeometryType.ofCRS("EPSG:4326"), false)
                .add("geog", new GeographyType("EPSG:3857", "spherical"), true));

        // Struct containing arrays of geometry and geography
        testRoundTrip(
            structTypeJson(
                Arrays.asList(
                    structFieldJson(
                        "geoms", arrayTypeJson("\"geometry(OGC:CRS84)\"", false), true),
                    structFieldJson(
                        "geogs",
                        arrayTypeJson("\"geography(OGC:CRS84, vincenty)\"", true),
                        false))),
            new StructType()
                .add("geoms", new ArrayType(GeometryType.ofDefault(), false), true)
                .add(
                    "geogs",
                    new ArrayType(new GeographyType("OGC:CRS84", "vincenty"), true),
                    false));
    }

    @Test
    void serializeDeserializeSpecialCharactersForColumnName() {
        String json =
            structTypeJson(Arrays.asList(structFieldJson("@_! *c", "\"string\"", true)));
        DataType expectedType = new StructType().add("@_! *c", StringType.STRING, true);

        testRoundTrip(json, expectedType);
    }

    @Test
    void serializeDeserializeEmptyStructType() {
        String str = "{ \"type\" : \"struct\", \"fields\": [] }";
        testRoundTrip(str, new StructType());
    }

    @Test
    void serializeDeserializeParsingFieldMetadata() {
        String fieldMetadataAllTypesJson =
            "{"
                + "  \"null\" : null,"
                + "  \"int\" : 10,"
                + "  \"long-1\" : -16070400023423400,"
                + "  \"long-2\" : 16070400023423400,"
                + "  \"double\" : 2.22,"
                + "  \"boolean\" : true,"
                + "  \"string\" : \"10\\\"@\","
                + "  \"metadata\" : { \"nestedInt\" : 200 },"
                + "  \"empty_arr\" : [],"
                + "  \"int_arr\" : [1, 2, 0],"
                + "  \"double_arr\" : [1.0, 2.0, 3.0],"
                + "  \"boolean_arr\" : [true],"
                + "  \"string_arr\" : [\"one\", \"two\"],"
                + "  \"metadata_arr\" : [{ \"one\" : 1, \"two\" : true }, {}]"
                + "}";
        FieldMetadata expectedFieldMetadataAllTypes =
            FieldMetadata.builder()
                .putNull("null")
                .putLong("int", 10)
                .putLong("long-1", -16070400023423400L)
                .putLong("long-2", 16070400023423400L)
                .putDouble("double", 2.22)
                .putBoolean("boolean", true)
                .putString("string", "10\"@") // special characters
                .putFieldMetadata(
                    "metadata", FieldMetadata.builder().putLong("nestedInt", 200).build())
                .putLongArray("empty_arr", new Long[] {})
                .putLongArray("int_arr", new Long[] {1L, 2L, 0L})
                .putDoubleArray("double_arr", new Double[] {1.0, 2.0, 3.0})
                .putBooleanArray("boolean_arr", new Boolean[] {true})
                .putStringArray("string_arr", new String[] {"one", "two"})
                .putFieldMetadataArray(
                    "metadata_arr",
                    new FieldMetadata[] {
                        FieldMetadata.builder().putLong("one", 1).putBoolean("two", true).build(),
                        FieldMetadata.empty()
                    })
                .build();

        testFieldMetadata(fieldMetadataAllTypesJson, expectedFieldMetadataAllTypes);
        testFieldMetadata("{}", FieldMetadata.empty());
    }

    private void testFieldMetadata(String fieldMetadataJson, FieldMetadata expectedFieldMetadata) {
        String json =
            structTypeJson(
                Arrays.asList(
                    structFieldJson("testCol", "\"string\"", true, fieldMetadataJson)));

        DataType dataType =
            new StructType().add("testCol", StringType.STRING, true, expectedFieldMetadata);

        testRoundTrip(json, dataType);
    }

    @Test
    void parseDataTypeInvalidFieldForType() {
        checkError(
            "{ \"type\" : \"foo\", \"two\" : \"val2\" }",
            "Could not parse the following JSON as a valid Delta data type");
    }

    @Test
    void parseDataTypeNotAValidJsonNode() {
        checkError("0", "Could not parse the following JSON as a valid Delta data type");
    }

    // serializeStructField must emit the full per-field object ({name, type, nullable, metadata}).
    // Assert the object shape and a round-trip through deserializeStructType.
    @Test
    void serializeStructFieldEmitsPerFieldObject() throws Exception {
        List<Object[]> cases =
            Arrays.asList(
                c("primitive", IntegerType.INTEGER),
                c("decimal", new DecimalType(10, 2)),
                c("array", new ArrayType(IntegerType.INTEGER, true)),
                c("map", new MapType(StringType.STRING, IntegerType.INTEGER, true)),
                c("struct", new StructType().add("x", IntegerType.INTEGER, true)));
        for (Object[] pair : cases) {
            DataType dataType = (DataType) pair[1];
            StructField field = new StructField("c", dataType, false);
            JsonNode node = objectMapper.readTree(DataTypeJsonSerDe.serializeStructField(field));

            assertTrue(node.has("name") && node.get("name").asText().equals("c"));
            assertTrue(node.has("nullable") && !node.get("nullable").asBoolean());
            assertTrue(node.has("metadata"));
            assertTrue(node.has("type") && parse(node.get("type").toString()).equals(dataType));

            StructType roundTripped =
                DataTypeJsonSerDe.deserializeStructType(
                    structTypeJson(
                        Arrays.asList(DataTypeJsonSerDe.serializeStructField(field))));
            assertEquals(new StructType().add(field), roundTripped);
        }
    }

    @Test
    void serializeStructFieldPreservesFieldMetadata() throws Exception {
        StructField field =
            new StructField(
                "c",
                IntegerType.INTEGER,
                true,
                FieldMetadata.builder().putLong("int", 0).build());
        JsonNode node = objectMapper.readTree(DataTypeJsonSerDe.serializeStructField(field));

        assertEquals(0L, node.get("metadata").get("int").asLong());
        assertEquals(
            new StructType().add(field),
            DataTypeJsonSerDe.deserializeStructType(
                structTypeJson(Arrays.asList(DataTypeJsonSerDe.serializeStructField(field)))));
    }

    // ============ Companion object: JSON-string builder helpers + fixtures ============

    private static final List<Object[]> SAMPLE_JSON_TO_TYPES =
        Arrays.asList(
            c("\"string\"", StringType.STRING),
            c("\"integer\"", IntegerType.INTEGER),
            c("\"variant\"", VariantType.VARIANT),
            c(arrayTypeJson("\"string\"", true), new ArrayType(StringType.STRING, true)),
            c(
                mapTypeJson("\"integer\"", "\"string\"", true),
                new MapType(IntegerType.INTEGER, StringType.STRING, true)),
            c(
                structTypeJson(
                    Arrays.asList(
                        structFieldJson("col1", "\"string\"", true),
                        structFieldJson("col2", "\"string\"", false, "{ \"int\" : 0 }"),
                        structFieldJson("col3", "\"variant\"", false))),
                new StructType()
                    .add("col1", StringType.STRING, true)
                    .add(
                        "col2",
                        StringType.STRING,
                        false,
                        FieldMetadata.builder().putLong("int", 0).build())
                    .add("col3", VariantType.VARIANT, false)));

    private static final List<Object[]> SAMPLE_COMPLEX_JSON_TO_TYPES =
        Arrays.asList(
            c(
                structTypeJson(
                    Arrays.asList(
                        structFieldJson("c1", "\"binary\"", true),
                        structFieldJson("c2", "\"boolean\"", false),
                        structFieldJson("c3", "\"byte\"", false),
                        structFieldJson("c4", "\"date\"", true),
                        structFieldJson("c5", "\"decimal(10,0)\"", false),
                        structFieldJson("c6", "\"double\"", false),
                        structFieldJson("c7", "\"float\"", false),
                        structFieldJson("c8", "\"integer\"", true),
                        structFieldJson("c9", "\"long\"", true),
                        structFieldJson("c10", "\"short\"", true),
                        structFieldJson("c11", "\"string\"", true),
                        structFieldJson("c12", "\"timestamp_ntz\"", false),
                        structFieldJson("c13", "\"timestamp\"", false),
                        structFieldJson("c14", "\"variant\"", false))),
                new StructType()
                    .add("c1", BinaryType.BINARY, true)
                    .add("c2", BooleanType.BOOLEAN, false)
                    .add("c3", ByteType.BYTE, false)
                    .add("c4", DateType.DATE, true)
                    .add("c5", DecimalType.USER_DEFAULT, false)
                    .add("c6", DoubleType.DOUBLE, false)
                    .add("c7", FloatType.FLOAT, false)
                    .add("c8", IntegerType.INTEGER, true)
                    .add("c9", LongType.LONG, true)
                    .add("c10", ShortType.SHORT, true)
                    .add("c11", StringType.STRING, true)
                    .add("c12", TimestampNTZType.TIMESTAMP_NTZ, false)
                    .add("c13", TimestampType.TIMESTAMP, false)
                    .add("c14", VariantType.VARIANT, false)),
            c(
                structTypeJson(
                    Arrays.asList(
                        structFieldJson("a1", "\"string\"", true),
                        structFieldJson(
                            "a2",
                            structTypeJson(
                                Arrays.asList(
                                    structFieldJson(
                                        "b1",
                                        mapTypeJson(
                                            arrayTypeJson(
                                                arrayTypeJson("\"string\"", true), true),
                                            structTypeJson(
                                                Arrays.asList(
                                                    structFieldJson("c1", "\"string\"", false),
                                                    structFieldJson("c2", "\"string\"", true))),
                                            true),
                                        true),
                                    structFieldJson("b2", "\"long\"", true))),
                            true),
                        structFieldJson(
                            "a3",
                            arrayTypeJson(
                                mapTypeJson(
                                    "\"string\"",
                                    structTypeJson(
                                        Arrays.asList(
                                            structFieldJson("b1", "\"date\"", false))),
                                    false),
                                false),
                            true))),
                new StructType()
                    .add("a1", StringType.STRING, true)
                    .add(
                        "a2",
                        new StructType()
                            .add(
                                "b1",
                                new MapType(
                                    new ArrayType(
                                        new ArrayType(StringType.STRING, true), true),
                                    new StructType()
                                        .add("c1", StringType.STRING, false)
                                        .add("c2", StringType.STRING, true),
                                    true))
                            .add("b2", LongType.LONG),
                        true)
                    .add(
                        "a3",
                        new ArrayType(
                            new MapType(
                                StringType.STRING,
                                new StructType().add("b1", DateType.DATE, false),
                                false),
                            false),
                        true)));

    private static final List<Object[]> SAMPLE_JSON_TO_TYPES_WITH_COLLATION =
        Arrays.asList(
            c(
                structTypeJson(
                    Arrays.asList(
                        structFieldJson(
                            "a1",
                            "\"string\"",
                            true,
                            "{\"" + COLLATIONS_METADATA_KEY + "\" : {\"a1\" : \"ICU.UNICODE\"}}"),
                        structFieldJson("a2", "\"integer\"", false),
                        structFieldJson(
                            "a3",
                            "\"string\"",
                            false,
                            "{\"" + COLLATIONS_METADATA_KEY
                                + "\" : {\"a3\" : \"SPARK.UTF8_LCASE\"}}"),
                        structFieldJson("a4", "\"string\"", true))),
                new StructType()
                    .add("a1", new StringType("ICU.UNICODE"), true)
                    .add("a2", IntegerType.INTEGER, false)
                    .add("a3", new StringType("SPARK.UTF8_LCASE"), false)
                    .add("a4", StringType.STRING, true)),
            c(
                structTypeJson(
                    Arrays.asList(
                        structFieldJson(
                            "a1",
                            structTypeJson(
                                Arrays.asList(
                                    structFieldJson(
                                        "b1",
                                        "\"string\"",
                                        true,
                                        "{\"" + COLLATIONS_METADATA_KEY
                                            + "\" : {\"b1\" : \"ICU.UNICODE\"}}"))),
                            true),
                        structFieldJson(
                            "a2",
                            structTypeJson(
                                Arrays.asList(
                                    structFieldJson(
                                        "b1",
                                        arrayTypeJson("\"string\"", false),
                                        true,
                                        "{\"" + COLLATIONS_METADATA_KEY
                                            + "\" : {\"b1.element\" : \"SPARK.UTF8_LCASE\"}}"),
                                    structFieldJson(
                                        "b2",
                                        mapTypeJson("\"string\"", "\"string\"", true),
                                        false,
                                        "{\"" + COLLATIONS_METADATA_KEY
                                            + "\" : {\"b2.value\" : \"SPARK.UTF8_LCASE\"}}"),
                                    structFieldJson(
                                        "b3", arrayTypeJson("\"string\"", false), true),
                                    structFieldJson(
                                        "b4",
                                        mapTypeJson("\"string\"", "\"string\"", false),
                                        false))),
                            true),
                        structFieldJson(
                            "a3",
                            structTypeJson(
                                Arrays.asList(
                                    structFieldJson("b1", "\"string\"", false),
                                    structFieldJson(
                                        "b2", arrayTypeJson("\"integer\"", false), true))),
                            false,
                            "{\"" + COLLATIONS_METADATA_KEY
                                + "\" : {\"b1\" : \"SPARK.UTF8_LCASE\"}}"))),
                new StructType()
                    .add("a1", new StructType().add("b1", new StringType("ICU.UNICODE")), true)
                    .add(
                        "a2",
                        new StructType()
                            .add(
                                "b1",
                                new ArrayType(new StringType("SPARK.UTF8_LCASE"), false))
                            .add(
                                "b2",
                                new MapType(
                                    StringType.STRING,
                                    new StringType("SPARK.UTF8_LCASE"),
                                    true),
                                false)
                            .add("b3", new ArrayType(StringType.STRING, false))
                            .add(
                                "b4",
                                new MapType(StringType.STRING, StringType.STRING, false),
                                false),
                        true)
                    .add(
                        "a3",
                        new StructType()
                            .add("b1", StringType.STRING, false)
                            .add("b2", new ArrayType(IntegerType.INTEGER, false), true),
                        false)),
            c(
                structTypeJson(
                    Arrays.asList(
                        structFieldJson("a1", "\"string\"", true),
                        structFieldJson(
                            "a2",
                            structTypeJson(
                                Arrays.asList(
                                    structFieldJson(
                                        "b1",
                                        mapTypeJson(
                                            arrayTypeJson(
                                                arrayTypeJson("\"string\"", true), true),
                                            structTypeJson(
                                                Arrays.asList(
                                                    structFieldJson(
                                                        "c1",
                                                        "\"string\"",
                                                        false,
                                                        "{\"" + COLLATIONS_METADATA_KEY
                                                            + "\" : {\"c1\""
                                                            + " : \"SPARK.UTF8_LCASE\"}}"),
                                                    structFieldJson(
                                                        "c2",
                                                        "\"string\"",
                                                        true,
                                                        "{\"" + COLLATIONS_METADATA_KEY
                                                            + "\" : {\"c2\""
                                                            + " : \"ICU.UNICODE\"}}"),
                                                    structFieldJson("c3", "\"string\"", true))),
                                            true),
                                        true,
                                        "{\"" + COLLATIONS_METADATA_KEY
                                            + "\" : {\"b1.key.element.element\""
                                            + " : \"SPARK.UTF8_LCASE\"}}"),
                                    structFieldJson("b2", "\"long\"", true))),
                            true),
                        structFieldJson(
                            "a3",
                            arrayTypeJson(
                                mapTypeJson(
                                    "\"string\"",
                                    structTypeJson(
                                        Arrays.asList(
                                            structFieldJson(
                                                "b1",
                                                "\"string\"",
                                                false,
                                                "{\"" + COLLATIONS_METADATA_KEY
                                                    + "\" : {\"b1\""
                                                    + " : \"SPARK.UTF8_LCASE\"}}"))),
                                    false),
                                false),
                            true),
                        structFieldJson(
                            "a4",
                            arrayTypeJson(
                                structTypeJson(
                                    Arrays.asList(
                                        structFieldJson(
                                            "b1",
                                            "\"string\"",
                                            false,
                                            "{\"" + COLLATIONS_METADATA_KEY
                                                + "\" : {\"b1\" : \"SPARK.UTF8_LCASE\"}}"))),
                                false),
                            false),
                        structFieldJson(
                            "a5",
                            mapTypeJson(
                                structTypeJson(
                                    Arrays.asList(
                                        structFieldJson(
                                            "b1",
                                            "\"string\"",
                                            false,
                                            "{\"" + COLLATIONS_METADATA_KEY
                                                + "\" : {\"b1\" : \"SPARK.UTF8_LCASE\"}}"))),
                                "\"string\"",
                                false),
                            false))),
                new StructType()
                    .add("a1", StringType.STRING, true)
                    .add(
                        "a2",
                        new StructType()
                            .add(
                                "b1",
                                new MapType(
                                    new ArrayType(
                                        new ArrayType(
                                            new StringType("SPARK.UTF8_LCASE"), true),
                                        true),
                                    new StructType()
                                        .add("c1", new StringType("SPARK.UTF8_LCASE"), false)
                                        .add("c2", new StringType("ICU.UNICODE"), true)
                                        .add("c3", StringType.STRING),
                                    true))
                            .add("b2", LongType.LONG),
                        true)
                    .add(
                        "a3",
                        new ArrayType(
                            new MapType(
                                StringType.STRING,
                                new StructType()
                                    .add("b1", new StringType("SPARK.UTF8_LCASE"), false),
                                false),
                            false),
                        true)
                    .add(
                        "a4",
                        new ArrayType(
                            new StructType()
                                .add("b1", new StringType("SPARK.UTF8_LCASE"), false),
                            false),
                        false)
                    .add(
                        "a5",
                        new MapType(
                            new StructType()
                                .add("b1", new StringType("SPARK.UTF8_LCASE"), false),
                            StringType.STRING,
                            false),
                        false)));

    private static String arrayTypeJson(String elementJson, boolean containsNull) {
        return "{ \"type\" : \"array\", \"elementType\" : "
            + elementJson
            + ", \"containsNull\" : "
            + containsNull
            + " }";
    }

    private static String mapTypeJson(
            String keyJson, String valueJson, boolean valueContainsNull) {
        return "{ \"type\" : \"map\", \"keyType\" : "
            + keyJson
            + ", \"valueType\" : "
            + valueJson
            + ", \"valueContainsNull\" : "
            + valueContainsNull
            + " }";
    }

    private static String structFieldJson(String name, String typeJson, boolean nullable) {
        return structFieldJson(name, typeJson, nullable, null);
    }

    private static String structFieldJson(
            String name, String typeJson, boolean nullable, String metadataJson) {
        if (metadataJson != null) {
            return "{ \"name\" : \""
                + name
                + "\", \"type\" : "
                + typeJson
                + ", \"nullable\" : "
                + nullable
                + ", \"metadata\" : "
                + metadataJson
                + " }";
        } else {
            return "{ \"name\" : \""
                + name
                + "\", \"type\" : "
                + typeJson
                + ", \"nullable\" : "
                + nullable
                + " }";
        }
    }

    private static String structTypeJson(List<String> fieldsJsons) {
        List<String> fields = new ArrayList<>(fieldsJsons);
        return "{ \"type\" : \"struct\", \"fields\": [" + String.join(",\n", fields) + "] }";
    }
}
