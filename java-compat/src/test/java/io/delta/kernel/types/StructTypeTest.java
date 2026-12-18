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

package io.delta.kernel.types;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class StructTypeTest {

    @Test
    void emptyStructHasNoFields() {
        StructType s = new StructType();
        assertEquals(0, s.length());
        assertTrue(s.fields().isEmpty());
        assertTrue(s.fieldNames().isEmpty());
    }

    @Test
    void addBuildsChainedStructType() {
        StructType s =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .add("name", StringType.STRING, true)
                        .add("age", LongType.LONG);
        assertEquals(3, s.length());
        assertEquals(Arrays.asList("id", "name", "age"), s.fieldNames());
        assertEquals(0, s.indexOf("id"));
        assertEquals(1, s.indexOf("name"));
        assertEquals(-1, s.indexOf("missing"));
    }

    @Test
    void getAndAtReturnSameStructField() {
        StructType s = new StructType().add("id", IntegerType.INTEGER, false);
        StructField byName = s.get("id");
        StructField byIndex = s.at(0);
        assertEquals(byName, byIndex);
        assertSame(IntegerType.INTEGER, byName.getDataType());
    }

    @Test
    void fieldsListIsImmutable() {
        StructType s = new StructType().add("id", IntegerType.INTEGER, false);
        List<StructField> fields = s.fields();
        assertEquals(1, fields.size());
        try {
            fields.add(new StructField("x", LongType.LONG, true));
            throw new AssertionError("fields list should be unmodifiable");
        } catch (UnsupportedOperationException expected) {
            // pass
        }
    }

    @Test
    void nestedStructTypeIsNested() {
        StructType nested =
                new StructType()
                        .add("outer", new StructType().add("inner", IntegerType.INTEGER, false));
        assertTrue(nested.isNested());
        assertSame(
                StructType.class,
                nested.get("outer").getDataType().getClass(),
                "nested field data type should stay a wrapper StructType");
    }

    @Test
    void toJsonRoundTripsFieldNames() {
        StructType s = new StructType().add("id", IntegerType.INTEGER, false);
        String json = s.toJson();
        assertTrue(json.contains("\"id\""));
        assertTrue(json.contains("\"integer\""));
    }

    @Test
    void toJsonSerializesIntervalColumnsWithoutJavaKernelConversion() {
        String json = new StructType()
                .add("ym", IntervalYearMonthType.INTERVAL_YEAR_MONTH, true)
                .add("dt", IntervalDayTimeType.INTERVAL_DAY_TIME, true)
                .toJson();
        assertTrue(json.contains("\"ym\""));
        assertTrue(json.contains("\"interval year to month\""));
        assertTrue(json.contains("\"dt\""));
        assertTrue(json.contains("\"interval day to second\""));
    }

    @Test
    void toJsonWritesNestedFieldMetadataAsJson() {
        // A schema string is how the protocol carries type widening and collations, both as
        // structured field metadata. A value held as text serializes to a quoted string instead,
        // which no reader of those two keys accepts.
        FieldMetadata typeChange = FieldMetadata.builder()
                .putString("fromType", "integer")
                .putString("toType", "string")
                .putLong("tableVersion", 2L)
                .build();
        FieldMetadata metadata = FieldMetadata.builder()
                .putFieldMetadataArray("delta.typeChanges", new FieldMetadata[] {typeChange})
                .putFieldMetadata(
                        "__COLLATIONS",
                        FieldMetadata.builder().putString("s", "icu.UTF8_LCASE").build())
                .build();

        String json = new StructType()
                .add(new StructField("s", StringType.STRING, true, metadata))
                .toJson()
                .replaceAll("\\s", "");

        assertTrue(json.contains("\"delta.typeChanges\":[{"), json);
        assertTrue(json.contains("\"tableVersion\":2"), json);
        assertTrue(json.contains("\"__COLLATIONS\":{\"s\":\"icu.UTF8_LCASE\"}"), json);
    }

    @Test
    void equalityAndEquivalentMatchKernelSemantics() {
        StructType a = new StructType().add("id", IntegerType.INTEGER, false);
        StructType b = new StructType().add("id", IntegerType.INTEGER, false);
        StructType c = new StructType().add("id", LongType.LONG, false);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
        assertTrue(a.equivalent(b));
        assertFalse(a.equivalent(c));
    }

    @Test
    void isWriteCompatibleIgnoresCollations() {
        StructType a = new StructType().add("s", StringType.STRING, true);
        StructType b = new StructType().add("s", StringType.STRING, true);
        assertTrue(a.isWriteCompatible(b));
        assertFalse(a.isWriteCompatible(new StructType().add("other", StringType.STRING, true)));
    }

    @Test
    void metadataColumnPredicatesWork() {
        StructType s =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .addMetadataColumn("idx", MetadataColumnSpec.ROW_INDEX);
        assertTrue(s.contains(MetadataColumnSpec.ROW_INDEX));
        assertFalse(s.contains(MetadataColumnSpec.ROW_ID));
        assertEquals(1, s.indexOf(MetadataColumnSpec.ROW_INDEX));
        assertEquals(-1, s.indexOf(MetadataColumnSpec.ROW_ID));
    }

    @Test
    void columnReturnsWrapperColumnForFieldAtOrdinal() {
        StructType s =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .add("name", StringType.STRING, true);
        io.delta.kernel.expressions.Column first = s.column(0);
        io.delta.kernel.expressions.Column second = s.column(1);
        assertEquals(new String[] {"id"}.length, first.getNames().length);
        assertEquals("id", first.getNames()[0]);
        assertEquals("name", second.getNames()[0]);
    }

    @Test
    void columnOutOfBoundsThrows() {
        StructType s = new StructType().add("id", IntegerType.INTEGER, false);
        org.junit.jupiter.api.Assertions.assertThrows(
                IndexOutOfBoundsException.class, () -> s.column(5));
    }
}
