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

import java.util.Map;

import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.internal.schema.FieldMetadataConversions;
import io.delta.unified_kernel.schema.DataType.Primitive;
import io.delta.kernel.visitor.schema.SchemaConstructor;
import io.delta.kernel.visitor.schema.KernelSchemaConstructor;

/** Conversion policy between Rust-shaped schemas and the Java Kernel type hierarchy. */
final class SchemaConversions {
    private SchemaConversions() {}

    static StructType fromKernel(io.delta.unified_kernel.schema.StructType schema) {
        return new StructType(schema.fields().stream().map(field -> new StructField(
            field.name(), fromKernel(field.dataType()), field.nullable(),
            FieldMetadataConversions.fromVisitorMetadata(field.metadata()))).toList());
    }

    static ClusteringColumnInfo fromKernel(
        io.delta.unified_kernel.Snapshot.ClusteringColumn column) {
        return ClusteringColumnInfo.of(
            new Column(column.physicalName().toArray(new String[0])),
            new Column(column.logicalName().toArray(new String[0])),
            fromKernel(column.dataType()));
    }

    static <S, F> S construct(
            io.delta.unified_kernel.schema.StructType schema, SchemaConstructor<S, F> constructor) {
        return constructor.constructSchema(schema.fields().stream()
            .map(field -> constructField(field, constructor)).toList());
    }

    private static <S, F> F constructField(
            io.delta.unified_kernel.schema.StructField field, SchemaConstructor<S, F> constructor) {
        String name = field.name();
        boolean nullable = field.nullable();
        Map<String, Object> metadata = field.metadata();
        io.delta.unified_kernel.schema.DataType type = field.dataType();
        if (type instanceof io.delta.unified_kernel.schema.StructType struct) {
            return constructor.constructStruct(name, struct.fields().stream()
                .map(child -> constructField(child, constructor)).toList(), nullable, metadata);
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Decimal decimal) {
            return constructor.constructDecimal(name, (short) decimal.precision(),
                (short) decimal.scale(), nullable, metadata);
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Array array) {
            F element = constructField(new io.delta.unified_kernel.schema.StructField(
                "element", array.elementType(), array.containsNull(), Map.of()), constructor);
            return constructor.constructArray(name, element, nullable, metadata);
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Map map) {
            F key = constructField(new io.delta.unified_kernel.schema.StructField(
                "key", map.keyType(), false, Map.of()), constructor);
            F value = constructField(new io.delta.unified_kernel.schema.StructField(
                "value", map.valueType(), map.valueContainsNull(), Map.of()), constructor);
            return constructor.constructMap(name, key, value, nullable, metadata);
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Geometry geometry) {
            return constructor.constructGeometry(name, geometry.crs(), nullable, metadata);
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Geography geography) {
            return constructor.constructGeography(
                name, geography.crs(), geography.algorithm(), nullable, metadata);
        }
        return constructor.constructField(name,
            io.delta.kernel.visitor.schema.DataType.valueOf(((Primitive) type).name()),
            nullable, metadata);
    }

    static DataType fromKernel(io.delta.unified_kernel.schema.DataType type) {
        if (type instanceof Primitive primitive) {
            return KernelSchemaConstructor.INSTANCE.constructField("",
                io.delta.kernel.visitor.schema.DataType.valueOf(primitive.name()), true,
                java.util.Map.of()).getDataType();
        }
        if (type instanceof io.delta.unified_kernel.schema.StructType struct) {
            return fromKernel(struct);
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Decimal decimal) {
            return new io.delta.kernel.types.DecimalType(decimal.precision(), decimal.scale());
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Array array) {
            return new io.delta.kernel.types.ArrayType(
                fromKernel(array.elementType()), array.containsNull());
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Map map) {
            return new io.delta.kernel.types.MapType(fromKernel(map.keyType()),
                fromKernel(map.valueType()), map.valueContainsNull());
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Geometry geometry) {
            return io.delta.kernel.types.GeometryType.ofCRS(geometry.crs());
        }
        if (type instanceof io.delta.unified_kernel.schema.DataType.Geography geography) {
            return new io.delta.kernel.types.GeographyType(geography.crs(), geography.algorithm());
        }
        throw new IllegalArgumentException("Unsupported unified type: " + type);
    }
}
