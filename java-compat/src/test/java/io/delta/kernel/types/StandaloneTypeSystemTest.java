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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Covers the wrapper type system as a standalone (backend-independent) value model: schemas are
 * built and read back without ever crossing into the Java kernel, and {@code fromJavaKernelType}
 * / {@code toJavaKernelType} remain a lossless round trip for the JVM-backend glue.
 */
@BackendParameterized
public class StandaloneTypeSystemTest {

    @Test
    void schemaBuildsAndReadsWithoutUnwrapping() {
        StructType schema =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .add("name", StringType.STRING)
                        .add("scores", new ArrayType(DoubleType.DOUBLE, true))
                        .add("props", new MapType(StringType.STRING, LongType.LONG, true))
                        .add("amount", new DecimalType(12, 4), false);

        assertEquals(5, schema.length());
        assertEquals(
                Arrays.asList("id", "name", "scores", "props", "amount"), schema.fieldNames());

        // Every accessor hands back the wrapper instance that went in -- no shaded round trip.
        assertSame(IntegerType.INTEGER, schema.get("id").getDataType());
        assertFalse(schema.get("id").isNullable());
        assertTrue(schema.get("name").isNullable());

        ArrayType scores = (ArrayType) schema.get("scores").getDataType();
        assertSame(DoubleType.DOUBLE, scores.getElementType());
        assertTrue(scores.containsNull());

        MapType props = (MapType) schema.get("props").getDataType();
        assertSame(StringType.STRING, props.getKeyType());
        assertSame(LongType.LONG, props.getValueType());

        DecimalType amount = (DecimalType) schema.get("amount").getDataType();
        assertEquals(12, amount.getPrecision());
        assertEquals(4, amount.getScale());
    }

    @Test
    void primitiveNamesResolveToLocalSingletons() {
        assertSame(IntegerType.INTEGER, BasePrimitiveType.createPrimitive("integer"));
        assertSame(LongType.LONG, BasePrimitiveType.createPrimitive("long"));
        assertSame(StringType.STRING, BasePrimitiveType.createPrimitive("string"));
        assertTrue(BasePrimitiveType.isPrimitiveType("timestamp_ntz"));
        assertFalse(BasePrimitiveType.isPrimitiveType("struct"));
        assertTrue(BasePrimitiveType.getAllPrimitiveTypes().contains(BinaryType.BINARY));
    }

    @Test
    void fieldMetadataRoundTripsThroughShadedKernel() {
        FieldMetadata nested = FieldMetadata.builder().putString("unit", "usd").build();
        FieldMetadata metadata =
                FieldMetadata.builder()
                        .putLong("delta.columnMapping.id", 7L)
                        .putString("delta.columnMapping.physicalName", "col-7")
                        .putBoolean("flag", true)
                        .putDouble("ratio", 0.5)
                        .putStringArray("tags", new String[] {"a", "b"})
                        .putFieldMetadata("nested", nested)
                        .build();

        assertEquals(Long.valueOf(7L), metadata.getLong("delta.columnMapping.id"));
        assertEquals(nested, metadata.getMetadata("nested"));

        FieldMetadata roundTripped = FieldMetadata.fromJavaKernelType(metadata.toJavaKernelType());
        assertEquals(metadata, roundTripped);
        assertEquals(metadata.hashCode(), roundTripped.hashCode());
    }

    @Test
    void structTypeRoundTripsThroughShadedKernel() {
        StructType schema =
                new StructType()
                        .add("id", LongType.LONG, false)
                        .add(
                                "nested",
                                new StructType()
                                        .add("a", new ArrayType(IntegerType.INTEGER, false))
                                        .add("m", new MapType(StringType.STRING, DateType.DATE,
                                                true)))
                        .add(
                                "tagged",
                                BinaryType.BINARY,
                                true,
                                FieldMetadata.builder().putLong("v", 1L).build());

        assertEquals(schema, StructType.fromJavaKernelType(schema.toJavaKernelType()));
    }

    @Test
    void metadataColumnsStayStandalone() {
        StructType schema =
                new StructType()
                        .add("id", IntegerType.INTEGER, false)
                        .addMetadataColumn("idx", MetadataColumnSpec.ROW_INDEX);

        StructField idx = schema.get("idx");
        assertTrue(idx.isMetadataColumn());
        assertFalse(idx.isDataColumn());
        assertSame(MetadataColumnSpec.ROW_INDEX, idx.getMetadataColumnSpec());
        assertSame(LongType.LONG, idx.getDataType());
        assertEquals(schema, StructType.fromJavaKernelType(schema.toJavaKernelType()));
    }

    @Test
    void withersProduceIndependentCopies() {
        StructField field = new StructField("id", IntegerType.INTEGER, false);
        FieldMetadata metadata = FieldMetadata.builder().putLong("v", 1L).build();

        StructField withMetadata = field.withNewMetadata(metadata);
        StructField withType = field.withDataType(LongType.LONG);

        assertEquals(FieldMetadata.empty(), field.getMetadata());
        assertEquals(metadata, withMetadata.getMetadata());
        assertSame(IntegerType.INTEGER, withMetadata.getDataType());
        assertSame(LongType.LONG, withType.getDataType());
        assertEquals(FieldMetadata.empty(), withType.getMetadata());
    }
}
