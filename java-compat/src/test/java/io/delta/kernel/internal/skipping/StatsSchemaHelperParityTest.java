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

package io.delta.kernel.internal.skipping;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.CollationIdentifier;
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

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.LinkedHashSet;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.skipping.StatsSchemaHelperSuite} (Scala), pinning the standalone {@link
 * StatsSchemaHelper#getStatsSchema} output for every supported data type, mixed
 * supported/unsupported schemas, and collation-aware stats.
 */
@BackendParameterized
public class StatsSchemaHelperParityTest {

    private final CollationIdentifier utf8Lcase =
        CollationIdentifier.fromString("SPARK.UTF8_LCASE.74");
    private final CollationIdentifier unicode =
        CollationIdentifier.fromString("ICU.UNICODE.75.1");
    private final StringType utf8LcaseString = new StringType(utf8Lcase);
    private final StringType unicodeString = new StringType(unicode);

    private static Set<CollationIdentifier> collations(CollationIdentifier... ids) {
        // LinkedHashSet preserves insertion order, matching the reference suite's Scala Set(...)
        // iteration order that determines the statsWithCollation field ordering.
        return new LinkedHashSet<>(java.util.Arrays.asList(ids));
    }

    /** Builds the expected stats schema for a single supported-type field named {@code name}. */
    private static StructType supportedTypeStatsSchema(
            String name, io.delta.kernel.types.DataType type) {
        return new StructType()
            .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
            .add(StatsSchemaHelper.MIN, new StructType().add(name, type, true), true)
            .add(StatsSchemaHelper.MAX, new StructType().add(name, type, true), true)
            .add(
                StatsSchemaHelper.NULL_COUNT,
                new StructType().add(name, LongType.LONG, true),
                true)
            .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true);
    }

    @Test
    void checkGetStatsSchemaForSupportedDataTypes() {
        assertGetStatsSchema(
            new StructType().add("a", IntegerType.INTEGER),
            supportedTypeStatsSchema("a", IntegerType.INTEGER));
        assertGetStatsSchema(
            new StructType().add("b", StringType.STRING),
            supportedTypeStatsSchema("b", StringType.STRING));
        assertGetStatsSchema(
            new StructType().add("c", ByteType.BYTE),
            supportedTypeStatsSchema("c", ByteType.BYTE));
        assertGetStatsSchema(
            new StructType().add("d", ShortType.SHORT),
            supportedTypeStatsSchema("d", ShortType.SHORT));
        assertGetStatsSchema(
            new StructType().add("e", LongType.LONG),
            supportedTypeStatsSchema("e", LongType.LONG));
        assertGetStatsSchema(
            new StructType().add("f", FloatType.FLOAT),
            supportedTypeStatsSchema("f", FloatType.FLOAT));
        assertGetStatsSchema(
            new StructType().add("g", DoubleType.DOUBLE),
            supportedTypeStatsSchema("g", DoubleType.DOUBLE));
        assertGetStatsSchema(
            new StructType().add("h", DateType.DATE),
            supportedTypeStatsSchema("h", DateType.DATE));
        assertGetStatsSchema(
            new StructType().add("i", TimestampType.TIMESTAMP),
            supportedTypeStatsSchema("i", TimestampType.TIMESTAMP));
        assertGetStatsSchema(
            new StructType().add("j", TimestampNTZType.TIMESTAMP_NTZ),
            supportedTypeStatsSchema("j", TimestampNTZType.TIMESTAMP_NTZ));
        assertGetStatsSchema(
            new StructType().add("k", new DecimalType(20, 5)),
            supportedTypeStatsSchema("k", new DecimalType(20, 5)));
        assertGetStatsSchema(
            new StructType().add("l", utf8LcaseString),
            supportedTypeStatsSchema("l", utf8LcaseString));
    }

    private void assertGetStatsSchema(StructType dataSchema, StructType expectedStatsSchema) {
        StructType statsSchema =
            StatsSchemaHelper.getStatsSchema(
                dataSchema, Collections.<CollationIdentifier>emptySet());
        assertEquals(expectedStatsSchema, statsSchema);
    }

    @Test
    void checkGetStatsSchemaWithMixOfSupportedAndUnsupportedDataTypes() {
        StructType dataSchema1 =
            new StructType()
                .add("a", IntegerType.INTEGER)
                .add("b", BinaryType.BINARY)
                .add("c", new ArrayType(LongType.LONG, true));
        StructType expected1 =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(
                    StatsSchemaHelper.MIN,
                    new StructType().add("a", IntegerType.INTEGER, true),
                    true)
                .add(
                    StatsSchemaHelper.MAX,
                    new StructType().add("a", IntegerType.INTEGER, true),
                    true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add("a", LongType.LONG, true)
                        .add("b", LongType.LONG, true)
                        .add("c", LongType.LONG, true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true);
        assertGetStatsSchema(dataSchema1, expected1);

        StructType dataSchema2 =
            new StructType()
                .add(
                    "s",
                    new StructType()
                        .add("s1", StringType.STRING)
                        .add("s2", BooleanType.BOOLEAN));
        StructType expected2 =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(
                    StatsSchemaHelper.MIN,
                    new StructType()
                        .add("s", new StructType().add("s1", StringType.STRING, true), true),
                    true)
                .add(
                    StatsSchemaHelper.MAX,
                    new StructType()
                        .add("s", new StructType().add("s1", StringType.STRING, true), true),
                    true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add(
                            "s",
                            new StructType()
                                .add("s1", LongType.LONG, true)
                                .add("s2", LongType.LONG, true),
                            true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true);
        assertGetStatsSchema(dataSchema2, expected2);

        // Un-nested array/map alongside a supported type
        StructType dataSchema3 =
            new StructType()
                .add("arr", new ArrayType(IntegerType.INTEGER, true))
                .add("mp", new MapType(StringType.STRING, LongType.LONG, true))
                .add("z", DoubleType.DOUBLE);
        StructType expected3 =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(
                    StatsSchemaHelper.MIN,
                    new StructType().add("z", DoubleType.DOUBLE, true),
                    true)
                .add(
                    StatsSchemaHelper.MAX,
                    new StructType().add("z", DoubleType.DOUBLE, true),
                    true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add("arr", LongType.LONG, true)
                        .add("mp", LongType.LONG, true)
                        .add("z", LongType.LONG, true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true);
        assertGetStatsSchema(dataSchema3, expected3);

        // Nested array/map inside a struct; empty struct preserved in min/max
        StructType dataSchema4 =
            new StructType()
                .add(
                    "s",
                    new StructType()
                        .add("arr", new ArrayType(StringType.STRING, true))
                        .add("mp", new MapType(IntegerType.INTEGER, StringType.STRING, true)))
                .add("k", StringType.STRING);
        StructType expected4 =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(
                    StatsSchemaHelper.MIN,
                    new StructType()
                        .add("s", new StructType(), true)
                        .add("k", StringType.STRING, true),
                    true)
                .add(
                    StatsSchemaHelper.MAX,
                    new StructType()
                        .add("s", new StructType(), true)
                        .add("k", StringType.STRING, true),
                    true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add(
                            "s",
                            new StructType()
                                .add("arr", LongType.LONG, true)
                                .add("mp", LongType.LONG, true),
                            true)
                        .add("k", LongType.LONG, true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true);
        assertGetStatsSchema(dataSchema4, expected4);
    }

    @Test
    void checkGetStatsSchemaWithCollationsUnNestedMix() {
        StructType dataSchema =
            new StructType()
                .add("a", StringType.STRING)
                .add("b", IntegerType.INTEGER)
                .add("c", BinaryType.BINARY)
                .add("d", unicodeString);

        StructType skippableFields =
            new StructType()
                .add("a", StringType.STRING)
                .add("b", IntegerType.INTEGER)
                .add("d", unicodeString);

        Set<CollationIdentifier> collations =
            collations(utf8Lcase, unicode, CollationIdentifier.SPARK_UTF8_BINARY);

        StructType expectedCollatedMinMax =
            new StructType().add("a", StringType.STRING, true).add("d", unicodeString, true);

        StructType expectedStatsSchema =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(StatsSchemaHelper.MIN, skippableFields, true)
                .add(StatsSchemaHelper.MAX, skippableFields, true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add("a", LongType.LONG, true)
                        .add("b", LongType.LONG, true)
                        .add("c", LongType.LONG, true)
                        .add("d", LongType.LONG, true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true)
                .add(
                    StatsSchemaHelper.STATS_WITH_COLLATION,
                    new StructType()
                        .add(
                            utf8Lcase.toString(),
                            new StructType()
                                .add(StatsSchemaHelper.MIN, expectedCollatedMinMax, true)
                                .add(StatsSchemaHelper.MAX, expectedCollatedMinMax, true),
                            true)
                        .add(
                            unicode.toString(),
                            new StructType()
                                .add(StatsSchemaHelper.MIN, expectedCollatedMinMax, true)
                                .add(StatsSchemaHelper.MAX, expectedCollatedMinMax, true),
                            true),
                    true);

        StructType statsSchema = StatsSchemaHelper.getStatsSchema(dataSchema, collations);
        assertEquals(expectedStatsSchema, statsSchema);
    }

    @Test
    void checkGetStatsSchemaWithCollationsNestedMixAndMultipleCollations() {
        StructType dataSchema =
            new StructType()
                .add(
                    "s",
                    new StructType()
                        .add("x", StringType.STRING)
                        .add("y", IntegerType.INTEGER)
                        .add(
                            "z",
                            new StructType()
                                .add("p", StringType.STRING)
                                .add("q", DoubleType.DOUBLE)))
                .add("arr", new ArrayType(StringType.STRING, true))
                .add("mp", new MapType(StringType.STRING, StringType.STRING, true));

        StructType skippableFields =
            new StructType()
                .add(
                    "s",
                    new StructType()
                        .add("x", StringType.STRING)
                        .add("y", IntegerType.INTEGER)
                        .add(
                            "z",
                            new StructType()
                                .add("p", StringType.STRING)
                                .add("q", DoubleType.DOUBLE)));

        Set<CollationIdentifier> collations =
            collations(utf8Lcase, CollationIdentifier.SPARK_UTF8_BINARY);

        StructType expectedCollatedNested =
            new StructType()
                .add(
                    "s",
                    new StructType()
                        .add("x", StringType.STRING, true)
                        .add(
                            "z",
                            new StructType().add("p", StringType.STRING, true),
                            true),
                    true);

        StructType expectedStatsSchema =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(StatsSchemaHelper.MIN, skippableFields, true)
                .add(StatsSchemaHelper.MAX, skippableFields, true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add(
                            "s",
                            new StructType()
                                .add("x", LongType.LONG, true)
                                .add("y", LongType.LONG, true)
                                .add(
                                    "z",
                                    new StructType()
                                        .add("p", LongType.LONG, true)
                                        .add("q", LongType.LONG, true),
                                    true),
                            true)
                        .add("arr", LongType.LONG, true)
                        .add("mp", LongType.LONG, true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true)
                .add(
                    StatsSchemaHelper.STATS_WITH_COLLATION,
                    new StructType()
                        .add(
                            utf8Lcase.toString(),
                            new StructType()
                                .add(StatsSchemaHelper.MIN, expectedCollatedNested, true)
                                .add(StatsSchemaHelper.MAX, expectedCollatedNested, true),
                            true),
                    true);

        StructType statsSchema = StatsSchemaHelper.getStatsSchema(dataSchema, collations);
        assertEquals(expectedStatsSchema, statsSchema);
    }

    @Test
    void checkGetStatsSchemaWithCollationsNoEligibleStringColumns() {
        StructType dataSchema =
            new StructType()
                .add("a", IntegerType.INTEGER)
                .add("b", new ArrayType(StringType.STRING, true))
                .add("c", new MapType(StringType.STRING, LongType.LONG, true));

        StructType a = new StructType().add("a", IntegerType.INTEGER, true);

        Set<CollationIdentifier> collations =
            collations(utf8Lcase, unicode, CollationIdentifier.SPARK_UTF8_BINARY);

        StructType expectedStatsSchema =
            new StructType()
                .add(StatsSchemaHelper.NUM_RECORDS, LongType.LONG, true)
                .add(StatsSchemaHelper.MIN, a, true)
                .add(StatsSchemaHelper.MAX, a, true)
                .add(
                    StatsSchemaHelper.NULL_COUNT,
                    new StructType()
                        .add("a", LongType.LONG, true)
                        .add("b", LongType.LONG, true)
                        .add("c", LongType.LONG, true),
                    true)
                .add(StatsSchemaHelper.TIGHT_BOUNDS, BooleanType.BOOLEAN, true);

        StructType statsSchema = StatsSchemaHelper.getStatsSchema(dataSchema, collations);
        assertEquals(expectedStatsSchema, statsSchema);
    }
}
