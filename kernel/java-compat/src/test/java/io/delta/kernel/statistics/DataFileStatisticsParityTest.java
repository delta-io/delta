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

package io.delta.kernel.statistics;

import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.util.DataFileStatisticsSuite} (Scala), pinning the standalone
 * {@link DataFileStatistics} serialize/deserialize behavior to exactly match the reference across
 * every stat data type, the NaN/Infinity and null-literal edge cases, the type-mismatch and
 * unsupported/invalid-value error paths, and geometry/geography handling.
 */
@BackendParameterized
public class DataFileStatisticsParityTest {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    private static JsonNode jsonToNode(String json) {
        try {
            return OBJECT_MAPPER.readTree(json);
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }

    private static boolean areJsonNodesEqual(String json1, String json2) {
        return jsonToNode(json1).equals(jsonToNode(json2));
    }

    private static Column col(String name) {
        return new Column(name);
    }

    private static Column col(String... names) {
        return new Column(names);
    }

    @Test
    void serializationWithAllTypes() {
        StructType nestedStructType =
            new StructType()
                .add("aa", StringType.STRING)
                .add("ac", new StructType().add("aca", IntegerType.INTEGER))
                .add("nested_variant", VariantType.VARIANT);

        StructType schema =
            new StructType()
                .add("ByteType", ByteType.BYTE)
                .add("ShortType", ShortType.SHORT)
                .add("IntegerType", IntegerType.INTEGER)
                .add("LongType", LongType.LONG)
                .add("FloatType", FloatType.FLOAT)
                .add("DoubleType", DoubleType.DOUBLE)
                .add("DecimalType", new DecimalType(10, 2))
                .add("StringType", StringType.STRING)
                .add("DateType", DateType.DATE)
                .add("TimestampType", TimestampType.TIMESTAMP)
                .add("TimestampNTZType", TimestampNTZType.TIMESTAMP_NTZ)
                .add("BinaryType", BinaryType.BINARY)
                .add("NestedStruct", nestedStructType)
                .add("VariantType", VariantType.VARIANT);

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("ByteType"), Literal.ofByte((byte) 1));
        minValues.put(col("ShortType"), Literal.ofShort((short) 1));
        minValues.put(col("IntegerType"), Literal.ofInt(1));
        minValues.put(col("LongType"), Literal.ofLong(1L));
        minValues.put(col("FloatType"), Literal.ofFloat(0.1f));
        minValues.put(col("DoubleType"), Literal.ofDouble(0.1));
        minValues.put(col("DecimalType"), Literal.ofDecimal(new BigDecimal("123.45"), 10, 2));
        minValues.put(col("StringType"), Literal.ofString("a"));
        minValues.put(col("DateType"), Literal.ofDate(1));
        minValues.put(col("TimestampType"), Literal.ofTimestamp(1L));
        minValues.put(col("TimestampNTZType"), Literal.ofTimestampNtz(1L));
        minValues.put(col("BinaryType"), Literal.ofBinary("a".getBytes()));
        minValues.put(col("NestedStruct", "aa"), Literal.ofString("a"));
        minValues.put(col("NestedStruct", "ac", "aca"), Literal.ofInt(1));
        minValues.put(
            col("VariantType"),
            Literal.ofString("0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu"));
        minValues.put(
            col("NestedStruct", "nested_variant"),
            Literal.ofString("0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu"));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("ByteType"), Literal.ofByte((byte) 10));
        maxValues.put(col("ShortType"), Literal.ofShort((short) 10));
        maxValues.put(col("IntegerType"), Literal.ofInt(10));
        maxValues.put(col("LongType"), Literal.ofLong(10L));
        maxValues.put(col("FloatType"), Literal.ofFloat(10.1f));
        maxValues.put(col("DoubleType"), Literal.ofDouble(10.1));
        maxValues.put(col("DecimalType"), Literal.ofDecimal(new BigDecimal("456.78"), 10, 2));
        maxValues.put(col("StringType"), Literal.ofString("z"));
        maxValues.put(col("DateType"), Literal.ofDate(10));
        maxValues.put(col("TimestampType"), Literal.ofTimestamp(10L));
        maxValues.put(col("TimestampNTZType"), Literal.ofTimestampNtz(10L));
        maxValues.put(col("BinaryType"), Literal.ofBinary("z".getBytes()));
        maxValues.put(col("NestedStruct", "aa"), Literal.ofString("z"));
        maxValues.put(col("NestedStruct", "ac", "aca"), Literal.ofInt(10));
        maxValues.put(
            col("VariantType"),
            Literal.ofString("0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K"));
        maxValues.put(
            col("NestedStruct", "nested_variant"),
            Literal.ofString("0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K"));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("ByteType"), 1L);
        nullCount.put(col("ShortType"), 1L);
        nullCount.put(col("IntegerType"), 1L);
        nullCount.put(col("LongType"), 1L);
        nullCount.put(col("FloatType"), 1L);
        nullCount.put(col("DoubleType"), 1L);
        nullCount.put(col("DecimalType"), 1L);
        nullCount.put(col("StringType"), 1L);
        nullCount.put(col("DateType"), 1L);
        nullCount.put(col("TimestampType"), 1L);
        nullCount.put(col("TimestampNTZType"), 1L);
        nullCount.put(col("BinaryType"), 1L);
        nullCount.put(col("NestedStruct", "aa"), 1L);
        nullCount.put(col("NestedStruct", "ac", "aca"), 1L);
        nullCount.put(col("VariantType"), 1L);
        nullCount.put(col("NestedStruct", "nested_variant"), 1L);

        DataFileStatistics stats =
            new DataFileStatistics(100, minValues, maxValues, nullCount, Optional.of(false));

        String expectedJson =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": {"
                + "    \"ByteType\": 1,"
                + "    \"ShortType\": 1,"
                + "    \"IntegerType\": 1,"
                + "    \"LongType\": 1,"
                + "    \"FloatType\": 0.1,"
                + "    \"DoubleType\": 0.1,"
                + "    \"DecimalType\": 123.45,"
                + "    \"StringType\": \"a\","
                + "    \"DateType\": \"1970-01-02\","
                + "    \"TimestampType\": \"1970-01-01T00:00:00.000Z\","
                + "    \"TimestampNTZType\": \"1970-01-01T00:00:00\","
                + "    \"BinaryType\": \"a\","
                + "    \"NestedStruct\": {"
                + "      \"aa\": \"a\","
                + "      \"ac\": { \"aca\": 1 },"
                + "      \"nested_variant\":"
                + " \"0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu\""
                + "    },"
                + "    \"VariantType\": \"0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu\""
                + "  },"
                + "  \"maxValues\": {"
                + "    \"ByteType\": 10,"
                + "    \"ShortType\": 10,"
                + "    \"IntegerType\": 10,"
                + "    \"LongType\": 10,"
                + "    \"FloatType\": 10.1,"
                + "    \"DoubleType\": 10.1,"
                + "    \"DecimalType\": 456.78,"
                + "    \"StringType\": \"z\","
                + "    \"DateType\": \"1970-01-11\","
                + "    \"TimestampType\": \"1970-01-01T00:00:00.000Z\","
                + "    \"TimestampNTZType\": \"1970-01-01T00:00:00\","
                + "    \"BinaryType\": \"z\","
                + "    \"NestedStruct\": {"
                + "      \"aa\": \"z\","
                + "      \"ac\": { \"aca\": 10 },"
                + "      \"nested_variant\": \"0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K\""
                + "    },"
                + "    \"VariantType\": \"0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K\""
                + "  },"
                + "  \"nullCount\": {"
                + "    \"ByteType\": 1,"
                + "    \"ShortType\": 1,"
                + "    \"IntegerType\": 1,"
                + "    \"LongType\": 1,"
                + "    \"FloatType\": 1,"
                + "    \"DoubleType\": 1,"
                + "    \"DecimalType\": 1,"
                + "    \"StringType\": 1,"
                + "    \"DateType\": 1,"
                + "    \"TimestampType\": 1,"
                + "    \"TimestampNTZType\": 1,"
                + "    \"BinaryType\": 1,"
                + "    \"NestedStruct\": {"
                + "      \"aa\": 1,"
                + "      \"ac\": { \"aca\": 1 },"
                + "      \"nested_variant\": 1"
                + "    },"
                + "    \"VariantType\": 1"
                + "  },"
                + "  \"tightBounds\": false"
                + "}";

        String json = stats.serializeAsJson(schema);
        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void serializeAsJsonHandlesNaNAndInfinity() {
        StructType schema =
            new StructType().add("FloatType", FloatType.FLOAT).add("DoubleType", DoubleType.DOUBLE);

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("FloatType"), Literal.ofFloat(Float.NaN));
        minValues.put(col("DoubleType"), Literal.ofDouble(Double.NEGATIVE_INFINITY));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("FloatType"), Literal.ofFloat(Float.POSITIVE_INFINITY));
        maxValues.put(col("DoubleType"), Literal.ofDouble(Double.NaN));

        DataFileStatistics stats =
            new DataFileStatistics(
                1L, minValues, maxValues, Collections.emptyMap(), Optional.empty());

        String json = stats.serializeAsJson(schema);
        String expectedJson =
            "{"
                + "  \"numRecords\": 1,"
                + "  \"minValues\": { \"FloatType\": \"NaN\", \"DoubleType\": \"-Infinity\" },"
                + "  \"maxValues\": { \"FloatType\": \"Infinity\", \"DoubleType\": \"NaN\" },"
                + "  \"nullCount\": {}"
                + "}";
        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void serializeAsJsonHandlesNullValuesAndNullLiterals() {
        StructType schema =
            new StructType()
                .add("col1", IntegerType.INTEGER)
                .add("col2", StringType.STRING)
                .add("col3", DoubleType.DOUBLE)
                .add(
                    "nested",
                    new StructType()
                        .add("nestedCol1", IntegerType.INTEGER)
                        .add("nestedCol2", StringType.STRING));

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("col1"), Literal.ofInt(1));
        minValues.put(col("col2"), null);
        minValues.put(col("col3"), Literal.ofNull(DoubleType.DOUBLE));
        minValues.put(col("nested", "nestedCol1"), Literal.ofInt(5));
        minValues.put(col("nested", "nestedCol2"), Literal.ofNull(StringType.STRING));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("col2"), Literal.ofString("z"));
        maxValues.put(col("col3"), null);
        maxValues.put(col("nested", "nestedCol1"), null);
        maxValues.put(col("nested", "nestedCol2"), Literal.ofString("zzz"));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("col1"), 5L);
        nullCount.put(col("col2"), 0L);
        nullCount.put(col("nested", "nestedCol1"), 2L);

        DataFileStatistics stats =
            new DataFileStatistics(100, minValues, maxValues, nullCount, Optional.of(true));

        String expectedJson =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": {"
                + "    \"col1\": 1,"
                + "    \"col3\": null,"
                + "    \"nested\": { \"nestedCol1\": 5, \"nestedCol2\": null }"
                + "  },"
                + "  \"maxValues\": {"
                + "    \"col2\": \"z\","
                + "    \"nested\": { \"nestedCol2\": \"zzz\" }"
                + "  },"
                + "  \"nullCount\": {"
                + "    \"col1\": 5,"
                + "    \"col2\": 0,"
                + "    \"nested\": { \"nestedCol1\": 2 }"
                + "  },"
                + "  \"tightBounds\": true"
                + "}";

        String json = stats.serializeAsJson(schema);
        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void serializeAsJsonReturnsEmptyNestedObjectsWhenNestedMapEmpty() {
        StructType nestedSchema =
            new StructType().add("field1", IntegerType.INTEGER).add("field2", StringType.STRING);
        StructType schema = new StructType().add("nested", nestedSchema);
        DataFileStatistics stats =
            new DataFileStatistics(
                50L,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Optional.empty());
        String expectedJson =
            "{"
                + "  \"numRecords\": 50,"
                + "  \"minValues\": {\"nested\": {}},"
                + "  \"maxValues\": {\"nested\": {}},"
                + "  \"nullCount\": {\"nested\": {}}"
                + "}";
        String json = stats.serializeAsJson(schema);
        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void serializeAsJsonHandlesPartiallyPopulatedNestedValues() {
        StructType nestedSchema =
            new StructType().add("field1", IntegerType.INTEGER).add("field2", StringType.STRING);
        StructType schema = new StructType().add("nested", nestedSchema);
        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("nested", "field1"), Literal.ofInt(10));
        DataFileStatistics stats =
            new DataFileStatistics(
                75L, minValues, Collections.emptyMap(), Collections.emptyMap(), Optional.empty());
        String expectedJson =
            "{"
                + "  \"numRecords\": 75,"
                + "  \"minValues\": { \"nested\": { \"field1\": 10 } },"
                + "  \"maxValues\": {\"nested\":{}},"
                + "  \"nullCount\": {\"nested\":{}}"
                + "}";
        String json = stats.serializeAsJson(schema);
        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void deserializeInvalidJsonStructureThrowsKernelException() {
        String malformedJson = "{ \"numRecords\": \"invalid_value\", }";

        KernelException exception =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(malformedJson, null));
        assertTrue(exception.getMessage().contains("Failed to parse JSON string"));
    }

    @Test
    void serializationAndDeserializationOfStats() {
        long numRecords = 123L;
        StructType dataSchema = new StructType().add("a", IntegerType.INTEGER);
        DataFileStatistics stats =
            new DataFileStatistics(
                numRecords,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Optional.empty());

        String json = stats.serializeAsJson(dataSchema);
        Optional<DataFileStatistics> deserialized =
            DataFileStatistics.deserializeFromJson(json, null);

        assertEquals(stats.getNumRecords(), deserialized.get().getNumRecords());
    }

    @Test
    void equalsAndHashCodeWorkCorrectly() {
        Column col1 = col("col1");
        Column nestedField = col("nested", "field");

        Map<Column, Literal> min1 = new LinkedHashMap<>();
        min1.put(col1, Literal.ofInt(10));
        min1.put(nestedField, Literal.ofString("value"));
        Map<Column, Literal> max1 = new LinkedHashMap<>();
        max1.put(col1, Literal.ofInt(100));
        max1.put(nestedField, Literal.ofString("zzzz"));
        Map<Column, Long> nulls1 = new LinkedHashMap<>();
        nulls1.put(col1, 5L);
        nulls1.put(nestedField, 2L);

        Map<Column, Literal> min2 = new LinkedHashMap<>();
        min2.put(col1, Literal.ofInt(10));
        min2.put(nestedField, Literal.ofString("value"));
        Map<Column, Literal> max2 = new LinkedHashMap<>();
        max2.put(col1, Literal.ofInt(100));
        max2.put(nestedField, Literal.ofString("zzzz"));
        Map<Column, Long> nulls2 = new LinkedHashMap<>();
        nulls2.put(col1, 5L);
        nulls2.put(nestedField, 2L);

        DataFileStatistics stats1 =
            new DataFileStatistics(100L, min1, max1, nulls1, Optional.empty());
        DataFileStatistics stats2 =
            new DataFileStatistics(100L, min2, max2, nulls2, Optional.empty());

        Map<Column, Literal> differentMin = new LinkedHashMap<>();
        differentMin.put(col1, Literal.ofInt(20));
        differentMin.put(nestedField, Literal.ofString("value"));
        DataFileStatistics stats3 =
            new DataFileStatistics(100L, differentMin, max1, nulls1, Optional.empty());

        Column differentCol = col("col2");
        Map<Column, Literal> structureMaps = new LinkedHashMap<>();
        structureMaps.put(col1, Literal.ofInt(10));
        structureMaps.put(differentCol, Literal.ofString("new"));
        DataFileStatistics stats4 =
            new DataFileStatistics(100L, structureMaps, structureMaps, nulls1, Optional.empty());

        DataFileStatistics emptyStats1 =
            new DataFileStatistics(
                50L,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Optional.empty());
        DataFileStatistics emptyStats2 =
            new DataFileStatistics(
                50L,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Optional.empty());
        DataFileStatistics emptyStats3 =
            new DataFileStatistics(
                60L,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Optional.empty());

        assertEquals(stats1, stats2, "Identical stats should be equal");
        assertEquals(stats1.hashCode(), stats2.hashCode(), "Identical stats should have same hash");
        assertNotEquals(stats1, stats3, "Stats with different values should not be equal");
        assertNotEquals(stats1, stats4, "Stats with different structure should not be equal");
        assertNotEquals(stats1, null, "Stats should not equal null");
        assertNotEquals(stats1, "string", "Stats should not equal a different type");

        assertEquals(emptyStats1, emptyStats2, "Empty stats with same records should be equal");
        assertEquals(
            emptyStats1.hashCode(),
            emptyStats2.hashCode(),
            "Empty stats with same records should have same hash");
        assertNotEquals(
            emptyStats1, emptyStats3, "Empty stats with different records should not be equal");
    }

    @Test
    void serializeAsJsonThrowsWhenLiteralTypeDoesNotMatchSchema() {
        StructType schema =
            new StructType()
                .add("intCol", IntegerType.INTEGER)
                .add("doubleCol", DoubleType.DOUBLE)
                .add("nested", new StructType().add("stringCol", StringType.STRING));

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("intCol"), Literal.ofString("not an int"));
        minValues.put(col("doubleCol"), Literal.ofDouble(1.23));
        minValues.put(col("nested", "stringCol"), Literal.ofInt(42));

        DataFileStatistics stats =
            new DataFileStatistics(
                100, minValues, Collections.emptyMap(), Collections.emptyMap(), Optional.empty());

        KernelException exception =
            assertThrows(KernelException.class, () -> stats.serializeAsJson(schema));

        String expectedMessage =
            "Type mismatch for field 'intCol' when writing statistics"
                + ": expected integer, but found string";
        assertEquals(expectedMessage, exception.getMessage());
    }

    @Test
    void deserializeFromJsonHandlesAllDataTypes() {
        StructType schema =
            new StructType()
                .add("ByteType", ByteType.BYTE)
                .add("ShortType", ShortType.SHORT)
                .add("IntegerType", IntegerType.INTEGER)
                .add("LongType", LongType.LONG)
                .add("FloatType", FloatType.FLOAT)
                .add("DoubleType", DoubleType.DOUBLE)
                .add("DecimalType", new DecimalType(10, 2))
                .add("StringType", StringType.STRING)
                .add("DateType", DateType.DATE)
                .add("TimestampType", TimestampType.TIMESTAMP)
                .add("TimestampNTZType", TimestampNTZType.TIMESTAMP_NTZ)
                .add("BinaryType", BinaryType.BINARY)
                .add("BooleanType", BooleanType.BOOLEAN)
                .add("VariantType", VariantType.VARIANT);

        String json =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": {"
                + "    \"ByteType\": 1,"
                + "    \"ShortType\": 1,"
                + "    \"IntegerType\": 1,"
                + "    \"LongType\": 1,"
                + "    \"FloatType\": 0.1,"
                + "    \"DoubleType\": 0.1,"
                + "    \"DecimalType\": 123.45,"
                + "    \"StringType\": \"a\","
                + "    \"DateType\": \"1970-01-02\","
                + "    \"TimestampType\": \"1970-01-01T00:00:00.001Z\","
                + "    \"TimestampNTZType\": \"1970-01-01T00:00:00.001\","
                + "    \"BinaryType\": \"a\","
                + "    \"BooleanType\": true,"
                + "    \"VariantType\": \"0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu\""
                + "  },"
                + "  \"maxValues\": {"
                + "    \"ByteType\": 10,"
                + "    \"ShortType\": 10,"
                + "    \"IntegerType\": 10,"
                + "    \"LongType\": 10,"
                + "    \"FloatType\": 10.1,"
                + "    \"DoubleType\": 10.1,"
                + "    \"DecimalType\": 456.78,"
                + "    \"StringType\": \"z\","
                + "    \"DateType\": \"1970-01-11\","
                + "    \"TimestampType\": \"1970-01-01T00:00:00.010Z\","
                + "    \"TimestampNTZType\": \"1970-01-01T00:00:00.010\","
                + "    \"BinaryType\": \"z\","
                + "    \"BooleanType\": false,"
                + "    \"VariantType\": \"0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K\""
                + "  },"
                + "  \"nullCount\": {"
                + "    \"ByteType\": 1,"
                + "    \"StringType\": 2,"
                + "    \"DecimalType\": 0,"
                + "    \"BooleanType\": 5"
                + "  },"
                + "  \"tightBounds\": true"
                + "}";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());

        DataFileStatistics stats = result.get();
        assertEquals(100, stats.getNumRecords());

        Map<Column, Literal> minValues = stats.getMinValues();
        assertEquals((byte) 1, minValues.get(col("ByteType")).getValue());
        assertEquals(1, minValues.get(col("IntegerType")).getValue());
        assertEquals(0.1f, minValues.get(col("FloatType")).getValue());
        assertEquals("a", minValues.get(col("StringType")).getValue());
        assertEquals(true, minValues.get(col("BooleanType")).getValue());
        assertEquals(
            "0S&u501fk+ze0(tB98CpzF6vU0rJl95HpNdvjbtatpi(cu0wW^cTu",
            minValues.get(col("VariantType")).getValue());

        Map<Column, Literal> maxValues = stats.getMaxValues();
        assertEquals(10L, maxValues.get(col("LongType")).getValue());
        assertEquals(10.1, maxValues.get(col("DoubleType")).getValue());
        assertEquals(false, maxValues.get(col("BooleanType")).getValue());
        assertEquals(
            "0S&u500&]LC42A9vqZe}wb#-i1}-a+cT!xdbWhT9cTx}7v<+K",
            maxValues.get(col("VariantType")).getValue());

        Map<Column, Long> nullCount = stats.getNullCount();
        assertEquals(1L, nullCount.get(col("ByteType")));
        assertEquals(2L, nullCount.get(col("StringType")));
        assertEquals(0L, nullCount.get(col("DecimalType")));

        assertTrue(stats.getTightBounds().isPresent() && stats.getTightBounds().get());
    }

    @Test
    void deserializeFromJsonHandlesNestedStructures() {
        StructType schema =
            new StructType()
                .add("simple", StringType.STRING)
                .add(
                    "nested",
                    new StructType()
                        .add("field1", IntegerType.INTEGER)
                        .add(
                            "deep",
                            new StructType()
                                .add("field2", StringType.STRING)
                                .add(
                                    "deeper",
                                    new StructType().add("field3", IntegerType.INTEGER))));

        String json =
            "{"
                + "  \"numRecords\": 50,"
                + "  \"minValues\": {"
                + "    \"simple\": \"value1\","
                + "    \"nested\": {"
                + "      \"field1\": 10,"
                + "      \"deep\": {"
                + "        \"field2\": \"nested_value\","
                + "        \"deeper\": { \"field3\": 42 }"
                + "      }"
                + "    }"
                + "  },"
                + "  \"maxValues\": {"
                + "    \"simple\": \"value2\","
                + "    \"nested\": { \"field1\": 100, \"deep\": { \"field2\": \"zzz_value\" } }"
                + "  },"
                + "  \"nullCount\": {"
                + "    \"simple\": 0,"
                + "    \"nested\": {"
                + "      \"field1\": 5,"
                + "      \"deep\": { \"field2\": 2, \"deeper\": { \"field3\": 1 } }"
                + "    }"
                + "  },"
                + "  \"tightBounds\": true"
                + "}";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());

        DataFileStatistics stats = result.get();
        assertEquals(50, stats.getNumRecords());

        Map<Column, Literal> minValues = stats.getMinValues();
        assertEquals("value1", minValues.get(col("simple")).getValue());
        assertEquals(10, minValues.get(col("nested", "field1")).getValue());
        assertEquals("nested_value", minValues.get(col("nested", "deep", "field2")).getValue());
        assertEquals(42, minValues.get(col("nested", "deep", "deeper", "field3")).getValue());

        Map<Column, Literal> maxValues = stats.getMaxValues();
        assertEquals(100, maxValues.get(col("nested", "field1")).getValue());
        assertEquals("zzz_value", maxValues.get(col("nested", "deep", "field2")).getValue());

        Map<Column, Long> nullCount = stats.getNullCount();
        assertEquals(5L, nullCount.get(col("nested", "field1")));
        assertEquals(1L, nullCount.get(col("nested", "deep", "deeper", "field3")));

        assertTrue(stats.getTightBounds().isPresent() && stats.getTightBounds().get());
    }

    @Test
    void roundTripSerializationAndDeserializationConsistency() {
        StructType nestedStructType =
            new StructType()
                .add("aa", StringType.STRING)
                .add("ac", new StructType().add("aca", IntegerType.INTEGER));

        StructType schema =
            new StructType()
                .add("IntegerType", IntegerType.INTEGER)
                .add("StringType", StringType.STRING)
                .add("DoubleType", DoubleType.DOUBLE)
                .add("NestedStruct", nestedStructType);

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("IntegerType"), Literal.ofInt(1));
        minValues.put(col("StringType"), Literal.ofString("a"));
        minValues.put(col("DoubleType"), Literal.ofDouble(0.1));
        minValues.put(col("NestedStruct", "aa"), Literal.ofString("nested_a"));
        minValues.put(col("NestedStruct", "ac", "aca"), Literal.ofInt(5));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("IntegerType"), Literal.ofInt(100));
        maxValues.put(col("StringType"), Literal.ofString("z"));
        maxValues.put(col("DoubleType"), Literal.ofDouble(99.9));
        maxValues.put(col("NestedStruct", "aa"), Literal.ofString("nested_z"));
        maxValues.put(col("NestedStruct", "ac", "aca"), Literal.ofInt(50));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("IntegerType"), 2L);
        nullCount.put(col("StringType"), 0L);
        nullCount.put(col("NestedStruct", "aa"), 1L);

        DataFileStatistics originalStats =
            new DataFileStatistics(123L, minValues, maxValues, nullCount, Optional.of(false));

        String json = originalStats.serializeAsJson(schema);
        Optional<DataFileStatistics> deserializedOpt =
            DataFileStatistics.deserializeFromJson(json, schema);

        assertTrue(deserializedOpt.isPresent());
        DataFileStatistics deserializedStats = deserializedOpt.get();

        assertEquals(originalStats.getNumRecords(), deserializedStats.getNumRecords());
        assertEquals(originalStats.getMinValues().size(), deserializedStats.getMinValues().size());
        assertEquals(originalStats.getMaxValues().size(), deserializedStats.getMaxValues().size());
        assertEquals(originalStats.getNullCount().size(), deserializedStats.getNullCount().size());

        assertEquals(1, deserializedStats.getMinValues().get(col("IntegerType")).getValue());
        assertEquals(
            50, deserializedStats.getMaxValues().get(col("NestedStruct", "ac", "aca")).getValue());
        assertEquals(0L, deserializedStats.getNullCount().get(col("StringType")));

        assertEquals(originalStats.getTightBounds(), deserializedStats.getTightBounds());
    }

    @Test
    void deserializeFromJsonHandlesNaNAndInfinity() {
        StructType schema =
            new StructType().add("FloatType", FloatType.FLOAT).add("DoubleType", DoubleType.DOUBLE);

        String json =
            "{"
                + "  \"numRecords\": 10,"
                + "  \"minValues\": { \"FloatType\": \"NaN\", \"DoubleType\": \"-Infinity\" },"
                + "  \"maxValues\": { \"FloatType\": \"Infinity\", \"DoubleType\": \"NaN\" },"
                + "  \"nullCount\": { \"FloatType\": 1, \"DoubleType\": 2 },"
                + "  \"tightBounds\": true"
                + "}";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());

        DataFileStatistics stats = result.get();
        assertEquals(10, stats.getNumRecords());

        Map<Column, Literal> minValues = stats.getMinValues();
        Map<Column, Literal> maxValues = stats.getMaxValues();

        assertTrue(Float.isNaN((Float) minValues.get(col("FloatType")).getValue()));
        assertEquals(Double.NEGATIVE_INFINITY, minValues.get(col("DoubleType")).getValue());
        assertEquals(Float.POSITIVE_INFINITY, maxValues.get(col("FloatType")).getValue());
        assertTrue(Double.isNaN((Double) maxValues.get(col("DoubleType")).getValue()));

        Map<Column, Long> nullCount = stats.getNullCount();
        assertEquals(1L, nullCount.get(col("FloatType")));
        assertEquals(2L, nullCount.get(col("DoubleType")));

        assertTrue(stats.getTightBounds().isPresent() && stats.getTightBounds().get());
    }

    @Test
    void deserializeFromJsonHandlesEmptyStats() {
        StructType schema = new StructType();

        String json =
            "{ \"numRecords\": 42, \"minValues\": {}, \"maxValues\": {}, \"nullCount\": {} }";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());

        DataFileStatistics stats = result.get();
        assertEquals(42, stats.getNumRecords());
        assertTrue(stats.getMinValues().isEmpty());
        assertTrue(stats.getMaxValues().isEmpty());
        assertTrue(stats.getNullCount().isEmpty());
        assertFalse(stats.getTightBounds().isPresent());
    }

    @Test
    void deserializeFromJsonHandlesPartialNestedObjects() {
        StructType schema =
            new StructType()
                .add("simple", StringType.STRING)
                .add(
                    "nested",
                    new StructType()
                        .add("field1", IntegerType.INTEGER)
                        .add("field2", StringType.STRING))
                .add("other", IntegerType.INTEGER);

        String json =
            "{"
                + "  \"numRecords\": 25,"
                + "  \"minValues\": { \"simple\": \"value\", \"nested\": { \"field1\": 10 } },"
                + "  \"maxValues\": {"
                + "    \"nested\": { \"field2\": \"different_field\" }, \"other\": 99"
                + "  },"
                + "  \"nullCount\": {"
                + "    \"simple\": 1,"
                + "    \"nested\": { \"field1\": 0, \"field2\": 5 }"
                + "  },"
                + "  \"tightBounds\": true"
                + "}";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());

        DataFileStatistics stats = result.get();
        assertEquals(25, stats.getNumRecords());

        Map<Column, Literal> minValues = stats.getMinValues();
        Map<Column, Literal> maxValues = stats.getMaxValues();
        Map<Column, Long> nullCount = stats.getNullCount();

        assertEquals("value", minValues.get(col("simple")).getValue());
        assertEquals(10, minValues.get(col("nested", "field1")).getValue());
        assertNull(minValues.get(col("nested", "field2")));

        assertNull(maxValues.get(col("simple")));
        assertEquals("different_field", maxValues.get(col("nested", "field2")).getValue());
        assertEquals(99, maxValues.get(col("other")).getValue());

        assertEquals(1L, nullCount.get(col("simple")));
        assertEquals(0L, nullCount.get(col("nested", "field1")));
        assertEquals(5L, nullCount.get(col("nested", "field2")));

        assertTrue(stats.getTightBounds().isPresent() && stats.getTightBounds().get());
    }

    @Test
    void withoutTightBoundsRemovesTightBounds() {
        StructType schema =
            new StructType()
                .add("col1", IntegerType.INTEGER)
                .add("col2", StringType.STRING)
                .add(
                    "nested",
                    new StructType()
                        .add("field1", IntegerType.INTEGER)
                        .add("field2", StringType.STRING));

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("col1"), Literal.ofInt(1));
        minValues.put(col("col2"), Literal.ofString("a"));
        minValues.put(col("nested", "field1"), Literal.ofInt(10));
        minValues.put(col("nested", "field2"), Literal.ofString("nested_a"));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("col1"), Literal.ofInt(100));
        maxValues.put(col("col2"), Literal.ofString("z"));
        maxValues.put(col("nested", "field1"), Literal.ofInt(200));
        maxValues.put(col("nested", "field2"), Literal.ofString("nested_z"));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("col1"), 5L);
        nullCount.put(col("col2"), 0L);
        nullCount.put(col("nested", "field1"), 2L);
        nullCount.put(col("nested", "field2"), 3L);

        DataFileStatistics originalStats =
            new DataFileStatistics(100L, minValues, maxValues, nullCount, Optional.of(true));

        assertTrue(
            originalStats.getTightBounds().isPresent() && originalStats.getTightBounds().get());

        DataFileStatistics statsWithoutTightBounds = originalStats.withoutTightBounds();

        assertEquals(originalStats.getNumRecords(), statsWithoutTightBounds.getNumRecords());
        assertEquals(originalStats.getMinValues(), statsWithoutTightBounds.getMinValues());
        assertEquals(originalStats.getMaxValues(), statsWithoutTightBounds.getMaxValues());
        assertEquals(originalStats.getNullCount(), statsWithoutTightBounds.getNullCount());

        assertTrue(
            statsWithoutTightBounds.getTightBounds().isPresent()
                && !statsWithoutTightBounds.getTightBounds().get());

        String jsonAfter = statsWithoutTightBounds.serializeAsJson(schema);
        String expectedJsonWithFalseTightBounds =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": {"
                + "    \"col1\": 1,"
                + "    \"col2\": \"a\","
                + "    \"nested\": { \"field1\": 10, \"field2\": \"nested_a\" }"
                + "  },"
                + "  \"maxValues\": {"
                + "    \"col1\": 100,"
                + "    \"col2\": \"z\","
                + "    \"nested\": { \"field1\": 200, \"field2\": \"nested_z\" }"
                + "  },"
                + "  \"nullCount\": {"
                + "    \"col1\": 5,"
                + "    \"col2\": 0,"
                + "    \"nested\": { \"field1\": 2, \"field2\": 3 }"
                + "  },"
                + "  \"tightBounds\": false"
                + "}";

        assertTrue(areJsonNodesEqual(jsonAfter, expectedJsonWithFalseTightBounds));

        Map<Column, Literal> alreadyFalseMin = new LinkedHashMap<>();
        alreadyFalseMin.put(col("col1"), Literal.ofInt(1));
        Map<Column, Literal> alreadyFalseMax = new LinkedHashMap<>();
        alreadyFalseMax.put(col("col1"), Literal.ofInt(10));
        Map<Column, Long> alreadyFalseNulls = new LinkedHashMap<>();
        alreadyFalseNulls.put(col("col1"), 0L);
        DataFileStatistics statsAlreadyFalse =
            new DataFileStatistics(
                50L, alreadyFalseMin, alreadyFalseMax, alreadyFalseNulls, Optional.of(false));

        DataFileStatistics resultAlreadyFalse = statsAlreadyFalse.withoutTightBounds();
        assertTrue(
            resultAlreadyFalse.getTightBounds().isPresent()
                && !resultAlreadyFalse.getTightBounds().get());

        DataFileStatistics emptyTightBoundsStats =
            new DataFileStatistics(25L, minValues, maxValues, nullCount, Optional.empty());

        DataFileStatistics resultFromEmpty = emptyTightBoundsStats.withoutTightBounds();
        assertTrue(
            resultFromEmpty.getTightBounds().isPresent()
                && !resultFromEmpty.getTightBounds().get());
    }

    @Test
    void deserializingInvalidVariantStatsThrowsKernelException() {
        StructType schema = new StructType().add("VariantType", VariantType.VARIANT);
        String invalidVariantStats =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": { \"VariantType\": 1234 },"
                + "  \"maxValues\": { \"VariantType\": 5678 }"
                + "}";

        KernelException exception =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(invalidVariantStats, schema));

        assertTrue(exception.getMessage().contains("Expected variant as string value"));
    }

    @Test
    void serializeAsJsonThrowsWhenLiteralTypeForVariantIsNotString() {
        StructType schema = new StructType().add("variant", VariantType.VARIANT);

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("variant"), Literal.ofInt(1));

        DataFileStatistics stats =
            new DataFileStatistics(
                100, minValues, Collections.emptyMap(), Collections.emptyMap(), Optional.empty());

        KernelException exception =
            assertThrows(KernelException.class, () -> stats.serializeAsJson(schema));

        String expectedMessage =
            "Type mismatch for field 'variant' when writing statistics"
                + ": expected string, but found integer";
        assertEquals(expectedMessage, exception.getMessage());
    }

    @Test
    void serializationWithGeometryAndGeographyTypes() {
        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geog", GeographyType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(
            col("geom"), Literal.ofGeospatialWKT("POINT (1 2)", GeometryType.ofDefault()));
        minValues.put(
            col("geog"), Literal.ofGeospatialWKT("POINT (10 20)", GeographyType.ofDefault()));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(
            col("geom"), Literal.ofGeospatialWKT("POINT (3 4)", GeometryType.ofDefault()));
        maxValues.put(
            col("geog"), Literal.ofGeospatialWKT("POINT (30 40)", GeographyType.ofDefault()));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("geom"), 1L);
        nullCount.put(col("geog"), 2L);

        DataFileStatistics stats =
            new DataFileStatistics(100, minValues, maxValues, nullCount, Optional.of(true));

        String json = stats.serializeAsJson(schema);
        String expectedJson =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": { \"geom\": \"POINT (1 2)\", \"geog\": \"POINT (10 20)\" },"
                + "  \"maxValues\": { \"geom\": \"POINT (3 4)\", \"geog\": \"POINT (30 40)\" },"
                + "  \"nullCount\": { \"geom\": 1, \"geog\": 2 },"
                + "  \"tightBounds\": true"
                + "}";

        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void deserializationWithGeometryAndGeographyTypes() {
        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geog", GeographyType.ofDefault());

        String json =
            "{"
                + "  \"numRecords\": 50,"
                + "  \"minValues\": { \"geom\": \"POINT (1 2)\", \"geog\": \"POINT (10 20)\" },"
                + "  \"maxValues\": { \"geom\": \"POINT (3 4)\", \"geog\": \"POINT (30 40)\" },"
                + "  \"nullCount\": { \"geom\": 3, \"geog\": 0 },"
                + "  \"tightBounds\": false"
                + "}";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());

        DataFileStatistics stats = result.get();
        assertEquals(50, stats.getNumRecords());

        Map<Column, Literal> minValues = stats.getMinValues();
        assertEquals("POINT (1 2)", minValues.get(col("geom")).getValue());
        assertTrue(minValues.get(col("geom")).getDataType() instanceof GeometryType);
        assertEquals("POINT (10 20)", minValues.get(col("geog")).getValue());
        assertTrue(minValues.get(col("geog")).getDataType() instanceof GeographyType);

        Map<Column, Literal> maxValues = stats.getMaxValues();
        assertEquals("POINT (3 4)", maxValues.get(col("geom")).getValue());
        assertEquals("POINT (30 40)", maxValues.get(col("geog")).getValue());

        assertEquals(3L, stats.getNullCount().get(col("geom")));
        assertEquals(0L, stats.getNullCount().get(col("geog")));
        assertTrue(stats.getTightBounds().isPresent() && !stats.getTightBounds().get());
    }

    @Test
    void roundTripSerializationForGeometryAndGeographyTypes() {
        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geog", GeographyType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(
            col("geom"), Literal.ofGeospatialWKT("POINT (1.5 2.5)", GeometryType.ofDefault()));
        minValues.put(
            col("geog"), Literal.ofGeospatialWKT("POINT (10.5 20.5)", GeographyType.ofDefault()));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(
            col("geom"), Literal.ofGeospatialWKT("POINT (100 200)", GeometryType.ofDefault()));
        maxValues.put(
            col("geog"), Literal.ofGeospatialWKT("POINT (50 60)", GeographyType.ofDefault()));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("geom"), 0L);
        nullCount.put(col("geog"), 5L);

        DataFileStatistics originalStats =
            new DataFileStatistics(200, minValues, maxValues, nullCount, Optional.of(true));

        String json = originalStats.serializeAsJson(schema);
        Optional<DataFileStatistics> deserialized =
            DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(deserialized.isPresent());

        DataFileStatistics stats = deserialized.get();
        assertEquals(200, stats.getNumRecords());
        assertEquals("POINT (1.5 2.5)", stats.getMinValues().get(col("geom")).getValue());
        assertTrue(stats.getMinValues().get(col("geom")).getDataType() instanceof GeometryType);
        assertEquals("POINT (10.5 20.5)", stats.getMinValues().get(col("geog")).getValue());
        assertTrue(stats.getMinValues().get(col("geog")).getDataType() instanceof GeographyType);
        assertEquals("POINT (100 200)", stats.getMaxValues().get(col("geom")).getValue());
        assertEquals("POINT (50 60)", stats.getMaxValues().get(col("geog")).getValue());
        assertEquals(0L, stats.getNullCount().get(col("geom")));
        assertEquals(5L, stats.getNullCount().get(col("geog")));
    }

    @Test
    void serializationWithNullGeospatialStatsLiteral() {
        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geog", GeographyType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("geom"), Literal.ofNull(GeometryType.ofDefault()));
        minValues.put(
            col("geog"), Literal.ofGeospatialWKT("POINT (1 2)", GeographyType.ofDefault()));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(
            col("geom"), Literal.ofGeospatialWKT("POINT (5 6)", GeometryType.ofDefault()));
        maxValues.put(col("geog"), Literal.ofNull(GeographyType.ofDefault()));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("geom"), 10L);
        nullCount.put(col("geog"), 10L);

        DataFileStatistics stats =
            new DataFileStatistics(10, minValues, maxValues, nullCount, Optional.empty());

        String json = stats.serializeAsJson(schema);
        String expectedJson =
            "{"
                + "  \"numRecords\": 10,"
                + "  \"minValues\": { \"geom\": null, \"geog\": \"POINT (1 2)\" },"
                + "  \"maxValues\": { \"geom\": \"POINT (5 6)\", \"geog\": null },"
                + "  \"nullCount\": { \"geom\": 10, \"geog\": 10 }"
                + "}";
        assertTrue(areJsonNodesEqual(json, expectedJson));
    }

    @Test
    void roundTripWithPointZAndPointZmVariants() {
        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geog", GeographyType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(
            col("geom"),
            Literal.ofGeospatialWKT("POINT Z (1.0 2.0 3.0)", GeometryType.ofDefault()));
        minValues.put(
            col("geog"),
            Literal.ofGeospatialWKT(
                "POINT ZM (10.0 20.0 30.0 40.0)", GeographyType.ofDefault()));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(
            col("geom"),
            Literal.ofGeospatialWKT("POINT Z (4.0 5.0 6.0)", GeometryType.ofDefault()));
        maxValues.put(
            col("geog"),
            Literal.ofGeospatialWKT(
                "POINT ZM (40.0 50.0 60.0 70.0)", GeographyType.ofDefault()));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("geom"), 0L);
        nullCount.put(col("geog"), 0L);

        DataFileStatistics original =
            new DataFileStatistics(50, minValues, maxValues, nullCount, Optional.of(true));

        String json = original.serializeAsJson(schema);
        Optional<DataFileStatistics> deserialized =
            DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(deserialized.isPresent());

        DataFileStatistics stats = deserialized.get();
        assertEquals("POINT Z (1.0 2.0 3.0)", stats.getMinValues().get(col("geom")).getValue());
        assertEquals(
            "POINT ZM (10.0 20.0 30.0 40.0)", stats.getMinValues().get(col("geog")).getValue());
        assertEquals("POINT Z (4.0 5.0 6.0)", stats.getMaxValues().get(col("geom")).getValue());
        assertEquals(
            "POINT ZM (40.0 50.0 60.0 70.0)", stats.getMaxValues().get(col("geog")).getValue());
    }

    @Test
    void roundTripPreservesFullDoublePrecisionInPointWkt() {
        String minWkt = "POINT (-122.41941550123456 37.774929501234567)";
        String maxWkt = "POINT Z (179.99999999999997 89.999999999999986 12345.678901234567)";

        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geom3d", GeometryType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("geom"), Literal.ofGeospatialWKT(minWkt, GeometryType.ofDefault()));
        minValues.put(col("geom3d"), Literal.ofGeospatialWKT(maxWkt, GeometryType.ofDefault()));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("geom"), Literal.ofGeospatialWKT(minWkt, GeometryType.ofDefault()));
        maxValues.put(col("geom3d"), Literal.ofGeospatialWKT(maxWkt, GeometryType.ofDefault()));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("geom"), 0L);
        nullCount.put(col("geom3d"), 0L);

        DataFileStatistics original =
            new DataFileStatistics(1, minValues, maxValues, nullCount, Optional.of(true));

        String json = original.serializeAsJson(schema);
        Optional<DataFileStatistics> deserialized =
            DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(deserialized.isPresent());

        DataFileStatistics stats = deserialized.get();
        assertEquals(minWkt, stats.getMinValues().get(col("geom")).getValue());
        assertEquals(minWkt, stats.getMaxValues().get(col("geom")).getValue());
        assertEquals(maxWkt, stats.getMinValues().get(col("geom3d")).getValue());
        assertEquals(maxWkt, stats.getMaxValues().get(col("geom3d")).getValue());
    }

    @Test
    void deserializingInvalidGeospatialStatsThrowsKernelException() {
        StructType schema = new StructType().add("geom", GeometryType.ofDefault());

        String invalidJson =
            "{ \"numRecords\": 10, \"minValues\": { \"geom\": 1234 } }";

        KernelException exception =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(invalidJson, schema));
        assertTrue(exception.getMessage().contains("Expected geometry as WKT string but got"));
    }

    @Test
    void serializeThrowsWhenGeospatialLiteralTypeMismatchesSchema() {
        StructType schema = new StructType().add("geom", GeometryType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("geom"), Literal.ofString("POINT (1 2)"));

        DataFileStatistics stats =
            new DataFileStatistics(
                10, minValues, Collections.emptyMap(), Collections.emptyMap(), Optional.empty());

        KernelException exception =
            assertThrows(KernelException.class, () -> stats.serializeAsJson(schema));
        assertTrue(exception.getMessage().contains("Type mismatch"));
        assertTrue(exception.getMessage().contains("geom"));
    }

    @Test
    void deserializingNonPointGeospatialStatsThrowsKernelException() {
        StructType schema = new StructType().add("geom", GeometryType.ofDefault());

        String lineStringJson =
            "{ \"numRecords\": 10, \"minValues\": { \"geom\": \"LINESTRING (0 0, 1 1)\" } }";

        KernelException ex1 =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(lineStringJson, schema));
        assertTrue(ex1.getMessage().contains("Geospatial stats must be a valid POINT WKT"));

        String polygonJson =
            "{ \"numRecords\": 10,"
                + " \"minValues\": { \"geom\": \"POLYGON ((0 0, 1 0, 1 1, 0 0))\" } }";

        KernelException ex2 =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(polygonJson, schema));
        assertTrue(ex2.getMessage().contains("Geospatial stats must be a valid POINT WKT"));
    }

    @Test
    void serializingNonPointGeospatialLiteralThrowsKernelException() {
        StructType schema = new StructType().add("geog", GeographyType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(
            col("geog"),
            Literal.ofGeospatialWKT("LINESTRING (0 0, 1 1)", GeographyType.ofDefault()));

        DataFileStatistics stats =
            new DataFileStatistics(
                10, minValues, Collections.emptyMap(), Collections.emptyMap(), Optional.empty());

        KernelException exception =
            assertThrows(KernelException.class, () -> stats.serializeAsJson(schema));
        assertTrue(exception.getMessage().contains("Geospatial stats must be a valid POINT WKT"));
    }

    @Test
    void constructingGeospatialLiteralWithNullWktThrows() {
        assertThrows(
            NullPointerException.class,
            () -> Literal.ofGeospatialWKT(null, GeometryType.ofDefault()));
    }

    @Test
    void deserializingMalformedPointWktThrowsKernelException() {
        StructType schema = new StructType().add("geom", GeometryType.ofDefault());

        String wrongCoordCount =
            "{ \"numRecords\": 10, \"minValues\": { \"geom\": \"POINT (1 2 3)\" } }";
        KernelException ex1 =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(wrongCoordCount, schema));
        assertTrue(ex1.getMessage().contains("Geospatial stats must be a valid POINT WKT"));

        String nonNumeric =
            "{ \"numRecords\": 10, \"minValues\": { \"geom\": \"POINT (abc def)\" } }";
        KernelException ex2 =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(nonNumeric, schema));
        assertTrue(ex2.getMessage().contains("Geospatial stats must be a valid POINT WKT"));

        String missingParens =
            "{ \"numRecords\": 10, \"minValues\": { \"geom\": \"POINT 1 2\" } }";
        KernelException ex3 =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(missingParens, schema));
        assertTrue(ex3.getMessage().contains("Geospatial stats must be a valid POINT WKT"));
    }

    @Test
    void deserializationWithMissingGeospatialStatsInJson() {
        StructType schema =
            new StructType()
                .add("geom", GeometryType.ofDefault())
                .add("geog", GeographyType.ofDefault())
                .add("id", IntegerType.INTEGER);

        String json =
            "{"
                + "  \"numRecords\": 100,"
                + "  \"minValues\": { \"id\": 1 },"
                + "  \"maxValues\": { \"id\": 99 },"
                + "  \"nullCount\": { \"id\": 0 }"
                + "}";

        Optional<DataFileStatistics> result = DataFileStatistics.deserializeFromJson(json, schema);
        assertTrue(result.isPresent());
        DataFileStatistics stats = result.get();
        assertEquals(100, stats.getNumRecords());
        assertFalse(stats.getMinValues().containsKey(col("geom")));
        assertFalse(stats.getMinValues().containsKey(col("geog")));
        assertEquals(1, stats.getMinValues().get(col("id")).getValue());
    }

    @Test
    void geographyCoordinateRangeValidationOnDeserialization() {
        StructType schema = new StructType().add("geog", GeographyType.ofDefault());

        String outOfRange =
            "{ \"numRecords\": 10, \"minValues\": { \"geog\": \"POINT (200 0)\" } }";
        KernelException ex =
            assertThrows(
                KernelException.class,
                () -> DataFileStatistics.deserializeFromJson(outOfRange, schema));
        assertTrue(ex.getMessage().contains("out of range"));
    }

    @Test
    void geographyCoordinateRangeValidationOnSerialization() {
        StructType schema = new StructType().add("geog", GeographyType.ofDefault());

        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(
            col("geog"), Literal.ofGeospatialWKT("POINT (200 0)", GeographyType.ofDefault()));

        DataFileStatistics stats =
            new DataFileStatistics(
                10, minValues, Collections.emptyMap(), Collections.emptyMap(), Optional.empty());

        KernelException ex =
            assertThrows(KernelException.class, () -> stats.serializeAsJson(schema));
        assertTrue(ex.getMessage().contains("out of range"));
    }

    // === JVM-kernel seam ===
    // Not in the reference suite; exercises the standalone <-> shaded kerneljvm round-trip that the
    // sibling ParsedLogDataTest exercises for its own hierarchy.

    @Test
    void javaKernelSeamRoundTripsStats() {
        Map<Column, Literal> minValues = new LinkedHashMap<>();
        minValues.put(col("col1"), Literal.ofInt(1));
        minValues.put(col("nested", "field"), Literal.ofString("a"));

        Map<Column, Literal> maxValues = new LinkedHashMap<>();
        maxValues.put(col("col1"), Literal.ofInt(100));
        maxValues.put(col("nested", "field"), Literal.ofString("z"));

        Map<Column, Long> nullCount = new LinkedHashMap<>();
        nullCount.put(col("col1"), 5L);
        nullCount.put(col("nested", "field"), 2L);

        DataFileStatistics stats =
            new DataFileStatistics(100L, minValues, maxValues, nullCount, Optional.of(true));

        DataFileStatistics roundTripped =
            DataFileStatistics.fromJavaKernel(stats.toJavaKernel());

        assertEquals(stats, roundTripped);
        assertEquals(stats.hashCode(), roundTripped.hashCode());
        assertEquals(stats.getNumRecords(), roundTripped.getNumRecords());
        assertEquals(stats.getMinValues(), roundTripped.getMinValues());
        assertEquals(stats.getMaxValues(), roundTripped.getMaxValues());
        assertEquals(stats.getNullCount(), roundTripped.getNullCount());
        assertEquals(stats.getTightBounds(), roundTripped.getTightBounds());
    }
}
