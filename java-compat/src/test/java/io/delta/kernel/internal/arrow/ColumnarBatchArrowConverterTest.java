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

package io.delta.kernel.internal.arrow;

import java.io.IOException;
import java.math.BigDecimal;

import io.delta.kernel.internal.schema.ProtoSchemaConverter;
import io.delta.kernel.proto.schema.Schema;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VarBinaryVector;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.ValueSource;

import static io.delta.kernel.util.TestColumnarBatches.decoded;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

class ColumnarBatchArrowConverterTest {
    @ParameterizedTest
    @CsvSource({"BOOLEAN,true", "BYTE,7", "SHORT,-3", "FLOAT,1.5", "DOUBLE,2.25",
        "DATE,19000", "BINARY,bytes", "VOID,null"})
    void copiesPrimitiveValuesAndNulls(String name, String text) throws Exception {
        var type = Schema.SimplePrimitiveType.valueOf("SIMPLE_PRIMITIVE_TYPE_" + name);
        Object value = switch (name) {
            case "BOOLEAN" -> Boolean.valueOf(text);
            case "BYTE" -> Byte.valueOf(text);
            case "SHORT" -> Short.valueOf(text);
            case "FLOAT" -> Float.valueOf(text);
            case "DOUBLE" -> Double.valueOf(text);
            case "DATE" -> Integer.valueOf(text);
            case "BINARY" -> new byte[] {0, -1, 7};
            default -> null;
        };
        var schema = schema(type, true);
        try (var allocator = new RootAllocator()) {
            try (var root = ColumnarBatchArrowConverter.toArrow(
                    decoded(ProtoSchemaConverter.toKernelSchema(schema),
                        new Object[] {value, null}), schema, allocator)) {
                assertEquals(2, root.getRowCount());
                if (value instanceof byte[] binary) {
                    assertArrayEquals(binary, ((VarBinaryVector) root.getVector(0)).get(0));
                } else {
                    assertEquals(value, root.getVector(0).getObject(0));
                }
                assertTrue(root.getVector(0).isNull(1));
            }
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @Test
    void requiredNullFailsInsideConverterAndClosesAllocatedVectors() {
        var schema = schema(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG, false);
        try (var allocator = new RootAllocator()) {
            var error = assertThrows(IOException.class, () ->
                ColumnarBatchArrowConverter.toArrow(
                    decoded(ProtoSchemaConverter.toKernelSchema(schema),
                        new Object[] {7L, null}), schema, allocator));
            assertEquals("Missing non-nullable field: value", error.getMessage());
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @ParameterizedTest
    @CsvSource({"12.345, java.lang.ArithmeticException",
        "123456789.01, java.lang.UnsupportedOperationException"})
    void decimalRescalingRejectsRoundingAndPrecisionOverflow(
            String value, Class<? extends RuntimeException> expectedException) {
        var type = Schema.DataType.newBuilder().setPrimitive(Schema.PrimitiveType.newBuilder()
            .setDecimal(Schema.DecimalType.newBuilder().setPrecision(10).setScale(2)));
        var schema = Schema.StructType.newBuilder().addFields(Schema.StructField.newBuilder()
            .setName("amount").setNullable(false).setDataType(type)).build();
        try (var allocator = new RootAllocator()) {
            assertThrows(expectedException, () -> ColumnarBatchArrowConverter.toArrow(
                decoded(ProtoSchemaConverter.toKernelSchema(schema),
                    new Object[] {new BigDecimal(value)}),
                schema, allocator));
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void rejectsGeoArrowSchema(boolean geography) {
        var type = Schema.PrimitiveType.newBuilder();
        if (geography) {
            type.setGeography(Schema.GeographyType.newBuilder().setCrs("EPSG:4326"));
        } else {
            type.setGeometry(Schema.GeometryType.newBuilder().setCrs("EPSG:4326"));
        }
        var schema = Schema.StructType.newBuilder().addFields(Schema.StructField.newBuilder()
            .setName("geo").setDataType(Schema.DataType.newBuilder().setPrimitive(type))).build();
        try (var allocator = new RootAllocator()) {
            var failure = assertThrows(UnsupportedOperationException.class, () ->
                ColumnarBatchArrowConverter.toArrow(decoded(new io.delta.kernel.types.StructType(),
                    new Object[] {null}), schema, allocator));
            assertTrue(failure.getMessage().contains("Geometry/Geography"));
            assertEquals(0, allocator.getAllocatedMemory());
        }
    }

    private static Schema.StructType schema(Schema.SimplePrimitiveType type, boolean nullable) {
        return Schema.StructType.newBuilder().addFields(Schema.StructField.newBuilder()
            .setName("value").setNullable(nullable).setDataType(Schema.DataType.newBuilder()
                .setPrimitive(Schema.PrimitiveType.newBuilder().setSimple(type)))).build();
    }
}
