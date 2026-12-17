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
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.kernel.internal.schema.ProtoSchemaConverter;
import io.delta.kernel.proto.schema.Schema;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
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
import org.junit.jupiter.params.provider.ValueSource;

/** Unit tests for {@link ProtoSchemaConverter}. */
class ProtoSchemaConverterTest {

    @Test
    void toKernelSchema_preservesVoid() {
        var schema = Schema.StructType.newBuilder().addFields(field("empty",
            simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_VOID), true)).build();
        assertEquals(new StructType().add("empty", VoidType.VOID, true),
            ProtoSchemaConverter.toKernelSchema(schema));
    }

    @Test
    void toKernelSchema_convertsEveryShape() {
        Schema.StructType proto = Schema.StructType.newBuilder()
            .addFields(field("id", simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER),
                false))
            .addFields(field("name", simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING),
                true))
            .addFields(field("amount", decimal(10, 2), true))
            .addFields(field("tags",
                array(simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING), true), true))
            .addFields(field("props",
                map(simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING),
                    simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG), true), true))
            .addFields(field("nested", struct(field("x",
                simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_DOUBLE), true)), true))
            .addFields(field("v", variant(), true))
            .build();

        StructType expected = new StructType()
            .add("id", IntegerType.INTEGER, false)
            .add("name", StringType.STRING, true)
            .add("amount", new DecimalType(10, 2), true)
            .add("tags", new ArrayType(StringType.STRING, true), true)
            .add("props", new MapType(StringType.STRING, LongType.LONG, true), true)
            .add("nested", new StructType().add("x", DoubleType.DOUBLE, true), true)
            .add("v", VariantType.VARIANT, true);

        assertEquals(expected, ProtoSchemaConverter.toKernelSchema(proto));
    }

    @Test
    void toKernelSchema_carriesFieldMetadata() {
        Schema.StructField protoField = Schema.StructField.newBuilder()
            .setName("c")
            .setDataType(simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG))
            .setNullable(true)
            .putMetadata("count", Schema.MetadataValue.newBuilder().setNumber(7).build())
            .putMetadata("label", Schema.MetadataValue.newBuilder().setString("hi").build())
            .putMetadata("flag", Schema.MetadataValue.newBuilder().setBoolean(true).build())
            .putMetadata("json", Schema.MetadataValue.newBuilder().setOtherJson("[1,2]").build())
            .build();
        Schema.StructType proto = Schema.StructType.newBuilder().addFields(protoField).build();

        FieldMetadata expectedMetadata = FieldMetadata.builder()
            .putLong("count", 7)
            .putString("label", "hi")
            .putBoolean("flag", true)
            .putString("json", "[1,2]")
            .build();
        StructType expected = new StructType().add("c", LongType.LONG, expectedMetadata);

        assertEquals(expected, ProtoSchemaConverter.toKernelSchema(proto));
    }

    @Test
    void toKernelSchema_allSimplePrimitives() {
        StructType expected = new StructType()
            .add("string", StringType.STRING, true)
            .add("long", LongType.LONG, true)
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

        Schema.StructType.Builder proto = Schema.StructType.newBuilder();
        for (StructField f : expected.fields()) {
            proto.addFields(field(f.getName(), simple(simpleProtoFor(f.getName())), true));
        }

        assertEquals(expected, ProtoSchemaConverter.toKernelSchema(proto.build()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void toKernelSchema_rejectsGeoUntilArrowRepresentationIsSupported(boolean geography) {
        var primitive = Schema.PrimitiveType.newBuilder();
        if (geography) {
            primitive.setGeography(Schema.GeographyType.newBuilder().setCrs("EPSG:4326")
                .setAlgorithm(Schema.EdgeInterpolationAlgorithm
                    .EDGE_INTERPOLATION_ALGORITHM_SPHERICAL));
        } else {
            primitive.setGeometry(Schema.GeometryType.newBuilder().setCrs("OGC:CRS84"));
        }
        var type = Schema.DataType.newBuilder().setPrimitive(primitive).build();
        var schema = Schema.StructType.newBuilder().addFields(field("shape", type, true)).build();
        assertThrows(UnsupportedOperationException.class,
            () -> ProtoSchemaConverter.toKernelSchema(schema));
    }

    @Test
    void toKernelSchema_kindNotSetThrows() {
        Schema.StructType proto = Schema.StructType.newBuilder()
            .addFields(Schema.StructField.newBuilder()
                .setName("broken")
                .setDataType(Schema.DataType.newBuilder().build()) // no kind set
                .setNullable(true))
            .build();
        assertThrows(IllegalArgumentException.class,
            () -> ProtoSchemaConverter.toKernelSchema(proto));
    }

    @Test
    void toKernelSchema_userDefinedTypeRejectsInsteadOfDroppingAnnotation() {
        Schema.DataType udt = Schema.DataType.newBuilder()
            .setUserDefined(Schema.UserDefinedType.newBuilder()
                .setSqlType(simple(Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG))
                .putAnnotation("class", Schema.UserDefinedAnnotationValue.newBuilder()
                    .setValue("example.Id").build()))
            .build();
        Schema.StructType proto = Schema.StructType.newBuilder()
            .addFields(field("id", udt, true))
            .build();
        assertThrows(UnsupportedOperationException.class,
            () -> ProtoSchemaConverter.toKernelSchema(proto));
    }

    // === helpers ===============================================================

    private static Schema.SimplePrimitiveType simpleProtoFor(String name) {
        return switch (name) {
            case "string" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_STRING;
            case "long" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_LONG;
            case "int" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_INTEGER;
            case "short" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_SHORT;
            case "byte" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_BYTE;
            case "float" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_FLOAT;
            case "double" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_DOUBLE;
            case "bool" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_BOOLEAN;
            case "binary" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_BINARY;
            case "date" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_DATE;
            case "ts" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP;
            case "tsNtz" -> Schema.SimplePrimitiveType.SIMPLE_PRIMITIVE_TYPE_TIMESTAMP_NTZ;
            default -> throw new IllegalArgumentException("no mapping for " + name);
        };
    }

    private static Schema.DataType simple(Schema.SimplePrimitiveType type) {
        return Schema.DataType.newBuilder()
            .setPrimitive(Schema.PrimitiveType.newBuilder().setSimple(type))
            .build();
    }

    private static Schema.DataType decimal(int precision, int scale) {
        return Schema.DataType.newBuilder()
            .setPrimitive(Schema.PrimitiveType.newBuilder()
                .setDecimal(Schema.DecimalType.newBuilder().setPrecision(precision).setScale(scale)))
            .build();
    }

    private static Schema.DataType array(Schema.DataType element, boolean containsNull) {
        return Schema.DataType.newBuilder()
            .setArray(Schema.ArrayType.newBuilder()
                .setElementType(element).setContainsNull(containsNull))
            .build();
    }

    private static Schema.DataType map(
            Schema.DataType key, Schema.DataType value, boolean valueContainsNull) {
        return Schema.DataType.newBuilder()
            .setMap(Schema.MapType.newBuilder()
                .setKeyType(key).setValueType(value).setValueContainsNull(valueContainsNull))
            .build();
    }

    private static Schema.DataType struct(Schema.StructField... fields) {
        Schema.StructType.Builder builder = Schema.StructType.newBuilder();
        for (Schema.StructField field : fields) {
            builder.addFields(field);
        }
        return Schema.DataType.newBuilder().setStruct(builder).build();
    }

    private static Schema.DataType variant() {
        return Schema.DataType.newBuilder()
            .setVariant(Schema.VariantType.newBuilder())
            .build();
    }

    private static Schema.StructField field(String name, Schema.DataType type, boolean nullable) {
        return Schema.StructField.newBuilder()
            .setName(name).setDataType(type).setNullable(nullable).build();
    }
}
