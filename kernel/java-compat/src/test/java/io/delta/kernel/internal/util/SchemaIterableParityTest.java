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

package io.delta.kernel.internal.util;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FieldMetadata;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.util.SchemaIterableSuite} (Scala), pinning the standalone {@link
 * SchemaIterable} depth-first traversal order, path/ancestor accessors, mutable transform
 * semantics, and type-recursion skipping over deeply nested struct/array/map schemas.
 */
@BackendParameterized
public class SchemaIterableParityTest {

    private static String parentStructFieldAndPathToString(
            Optional<SchemaIterable.ParentStructFieldInfo> parent) {
        if (parent.isPresent()) {
            SchemaIterable.ParentStructFieldInfo parentInfo = parent.get();
            return "Some("
                + parentInfo.getParentField().getName()
                + ", "
                + parentInfo.getPathFromParent()
                + ")";
        }
        return "None";
    }

    @Test
    void depthFirstTraversalWorksWithDeeplyNestedTypes() {
        StructType schema = getDeeplyNestedSchema();
        SchemaIterable iterable = new SchemaIterable(schema);

        List<List<String>> fieldInfo = new ArrayList<>();
        for (SchemaIterable.SchemaElement element : iterable) {
            fieldInfo.add(
                Arrays.asList(
                    parentStructFieldAndPathToString(element.getParentStructFieldAndPath()),
                    element.getNamePath(),
                    element.getPathFromNearestStructFieldAncestor(
                        element.getNearestStructFieldAncestor().getName()),
                    element.getPathFromNearestStructFieldAncestor(""),
                    element.getField().getDataType().getClass().getSimpleName()));
        }

        List<List<String>> expectedOrder =
            Arrays.asList(
                // First branch: nested_array
                Arrays.asList(
                    "Some(nested_array, element)", "nested_array.element.id", "id", "",
                    "IntegerType"),
                Arrays.asList(
                    "Some(tags, )", "nested_array.element.tags.element", "tags.element", "element",
                    "StringType"),
                Arrays.asList(
                    "Some(nested_array, element)", "nested_array.element.tags", "tags", "",
                    "ArrayType"),
                Arrays.asList(
                    "Some(nested_array, )", "nested_array.element", "nested_array.element",
                    "element", "StructType"),
                Arrays.asList("None", "nested_array", "nested_array", "", "ArrayType"),

                // Second branch: nested_map
                Arrays.asList(
                    "Some(nested_map, key)", "nested_map.key.element", "nested_map.key.element",
                    "key.element", "StringType"),
                Arrays.asList(
                    "Some(nested_map, )", "nested_map.key", "nested_map.key", "key", "ArrayType"),
                Arrays.asList(
                    "Some(points, element)", "nested_map.value.points.element.x", "x", "",
                    "DoubleType"),
                Arrays.asList(
                    "Some(points, element)", "nested_map.value.points.element.y", "y", "",
                    "DoubleType"),
                Arrays.asList(
                    "Some(points, )", "nested_map.value.points.element", "points.element",
                    "element", "StructType"),
                Arrays.asList(
                    "Some(nested_map, value)", "nested_map.value.points", "points", "",
                    "ArrayType"),
                Arrays.asList(
                    "Some(metadata, )", "nested_map.value.metadata.key", "metadata.key", "key",
                    "StringType"),
                Arrays.asList(
                    "Some(metadata, )", "nested_map.value.metadata.value", "metadata.value",
                    "value", "IntegerType"),
                Arrays.asList(
                    "Some(nested_map, value)", "nested_map.value.metadata", "metadata", "",
                    "MapType"),
                Arrays.asList(
                    "Some(nested_map, )", "nested_map.value", "nested_map.value", "value",
                    "StructType"),
                Arrays.asList("None", "nested_map", "nested_map", "", "MapType"),

                // Third branch
                Arrays.asList(
                    "Some(double_nested, element.element.key.key)",
                    "double_nested.element.element.key.key.element",
                    "double_nested.element.element.key.key.element",
                    "element.element.key.key.element", "IntegerType"),
                Arrays.asList(
                    "Some(double_nested, element.element.key)",
                    "double_nested.element.element.key.key",
                    "double_nested.element.element.key.key", "element.element.key.key",
                    "ArrayType"),
                Arrays.asList(
                    "Some(double_nested, element.element.key)",
                    "double_nested.element.element.key.value",
                    "double_nested.element.element.key.value", "element.element.key.value",
                    "StringType"),
                Arrays.asList(
                    "Some(double_nested, element.element)", "double_nested.element.element.key",
                    "double_nested.element.element.key", "element.element.key", "MapType"),
                Arrays.asList(
                    "Some(double_nested, element.element.value)",
                    "double_nested.element.element.value.key",
                    "double_nested.element.element.value.key", "element.element.value.key",
                    "StringType"),
                Arrays.asList(
                    "Some(double_nested, element.element.value)",
                    "double_nested.element.element.value.value",
                    "double_nested.element.element.value.value", "element.element.value.value",
                    "StringType"),
                Arrays.asList(
                    "Some(double_nested, element.element)", "double_nested.element.element.value",
                    "double_nested.element.element.value", "element.element.value", "MapType"),
                Arrays.asList(
                    "Some(double_nested, element)", "double_nested.element.element",
                    "double_nested.element.element", "element.element", "MapType"),
                Arrays.asList(
                    "Some(double_nested, )", "double_nested.element", "double_nested.element",
                    "element", "ArrayType"),
                Arrays.asList("None", "double_nested", "double_nested", "", "ArrayType"),

                // fourth branch
                Arrays.asList("None", "empty_struct", "empty_struct", "", "StructType"),

                // fifth branch
                Arrays.asList(
                    "Some(empty_struct_array, )", "empty_struct_array.element",
                    "empty_struct_array.element", "element", "StructType"),
                Arrays.asList(
                    "None", "empty_struct_array", "empty_struct_array", "", "ArrayType"),

                // sixth branch
                Arrays.asList(
                    "Some(empty_map_struct, )", "empty_map_struct.key", "empty_map_struct.key",
                    "key", "StructType"),
                Arrays.asList(
                    "Some(empty_map_struct, )", "empty_map_struct.value", "empty_map_struct.value",
                    "value", "StructType"),
                Arrays.asList(
                    "None", "empty_map_struct", "empty_map_struct", "", "MapType"));

        for (int i = 0; i < Math.min(fieldInfo.size(), expectedOrder.size()); i++) {
            assertEquals(expectedOrder.get(i), fieldInfo.get(i));
        }
        assertEquals(expectedOrder, fieldInfo);
    }

    @Test
    void checkBasicIteration() {
        assertBasicIteration(new StructType(), Arrays.asList());
        assertBasicIteration(
            new StructType().add("empty", new StructType()), Arrays.asList("empty"));
        assertBasicIteration(
            new StructType().add("f1", new StructType().add("f2", IntegerType.INTEGER)),
            Arrays.asList("f1.f2", "f1"));
        assertBasicIteration(
            new StructType().add("f1", IntegerType.INTEGER).add("f2", IntegerType.INTEGER),
            Arrays.asList("f1", "f2"));
        assertBasicIteration(
            new StructType()
                .add("f1", IntegerType.INTEGER)
                .add(
                    "s1",
                    new StructType()
                        .add("f1", IntegerType.INTEGER)
                        .add("f2", IntegerType.INTEGER))
                .add("s2", new StructType())
                .add("f2", IntegerType.INTEGER),
            Arrays.asList("f1", "s1.f1", "s1.f2", "s1", "s2", "f2"));
    }

    private void assertBasicIteration(StructType schema, List<String> expected) {
        SchemaIterable iterable = new SchemaIterable(schema);
        List<String> fieldInfo = new ArrayList<>();
        for (SchemaIterable.SchemaElement field : iterable) {
            fieldInfo.add(field.getNamePath());
        }
        assertEquals(expected, fieldInfo);
    }

    @Test
    void updateSchema() {
        StructType schema = getDeeplyNestedSchema();
        SchemaIterable iterable = new SchemaIterable(schema);

        FieldMetadata fieldMetadata = FieldMetadata.builder().putString("k1", "v1").build();
        Map<String, DataType> newTypes = new LinkedHashMap<>();
        newTypes.put("nested_array.element.tags.element", IntegerType.INTEGER);
        newTypes.put("nested_map.value.metadata.value", StringType.STRING);
        newTypes.put(
            "nested_map.value.points.element",
            new StructType()
                .add("x", DoubleType.DOUBLE, false)
                .add("y", DoubleType.DOUBLE, false)
                .add("z", LongType.LONG, false));
        Map<String, FieldMetadata> newMetadata = new LinkedHashMap<>();
        newMetadata.put("nested_array", fieldMetadata);

        Iterator<SchemaIterable.MutableSchemaElement> mutableIterator =
            iterable.newMutableIterator();
        while (mutableIterator.hasNext()) {
            SchemaIterable.MutableSchemaElement element = mutableIterator.next();
            DataType t = newTypes.get(element.getNamePath());
            if (t != null) {
                element.updateField(element.getField().withDataType(t));
            }
            FieldMetadata fm = newMetadata.get(element.getNamePath());
            if (fm != null) {
                element.updateField(element.getField().withNewMetadata(fm));
            }
        }

        List<List<String>> fieldInfo = new ArrayList<>();
        for (SchemaIterable.SchemaElement element : iterable) {
            fieldInfo.add(
                Arrays.asList(
                    element.getNamePath(),
                    element.getField().getDataType().getClass().getSimpleName()));
        }

        List<List<String>> expectedOrder =
            Arrays.asList(
                Arrays.asList("nested_array.element.id", "IntegerType"),
                Arrays.asList("nested_array.element.tags.element", "IntegerType"),
                Arrays.asList("nested_array.element.tags", "ArrayType"),
                Arrays.asList("nested_array.element", "StructType"),
                Arrays.asList("nested_array", "ArrayType"),
                Arrays.asList("nested_map.key.element", "StringType"),
                Arrays.asList("nested_map.key", "ArrayType"),
                Arrays.asList("nested_map.value.points.element.x", "DoubleType"),
                Arrays.asList("nested_map.value.points.element.y", "DoubleType"),
                Arrays.asList("nested_map.value.points.element.z", "LongType"),
                Arrays.asList("nested_map.value.points.element", "StructType"),
                Arrays.asList("nested_map.value.points", "ArrayType"),
                Arrays.asList("nested_map.value.metadata.key", "StringType"),
                Arrays.asList("nested_map.value.metadata.value", "StringType"),
                Arrays.asList("nested_map.value.metadata", "MapType"),
                Arrays.asList("nested_map.value", "StructType"),
                Arrays.asList("nested_map", "MapType"),
                Arrays.asList("double_nested.element.element.key.key.element", "IntegerType"),
                Arrays.asList("double_nested.element.element.key.key", "ArrayType"),
                Arrays.asList("double_nested.element.element.key.value", "StringType"),
                Arrays.asList("double_nested.element.element.key", "MapType"),
                Arrays.asList("double_nested.element.element.value.key", "StringType"),
                Arrays.asList("double_nested.element.element.value.value", "StringType"),
                Arrays.asList("double_nested.element.element.value", "MapType"),
                Arrays.asList("double_nested.element.element", "MapType"),
                Arrays.asList("double_nested.element", "ArrayType"),
                Arrays.asList("double_nested", "ArrayType"),
                Arrays.asList("empty_struct", "StructType"),
                Arrays.asList("empty_struct_array.element", "StructType"),
                Arrays.asList("empty_struct_array", "ArrayType"),
                Arrays.asList("empty_map_struct.key", "StructType"),
                Arrays.asList("empty_map_struct.value", "StructType"),
                Arrays.asList("empty_map_struct", "MapType"));

        for (int i = 0; i < Math.min(fieldInfo.size(), expectedOrder.size()); i++) {
            assertEquals(expectedOrder.get(i), fieldInfo.get(i));
        }
        assertEquals(fieldMetadata, iterable.getSchema().get("nested_array").getMetadata());
    }

    @Test
    void setNearestAncestorFieldMetadata() {
        StructType schema = getDeeplyNestedSchema();
        SchemaIterable iterable = new SchemaIterable(schema);

        Map<String, FieldMetadata> newMetadata = new LinkedHashMap<>();
        newMetadata.put("nested_array.element.tags.element", newFieldMetadata("v1"));
        newMetadata.put("nested_map.value.metadata", newFieldMetadata("v2"));
        newMetadata.put("nested_map.value.metadata.value", newFieldMetadata("v3"));
        newMetadata.put("nested_array", newFieldMetadata("v4"));

        Map<String, FieldMetadata> expected = new LinkedHashMap<>();
        expected.put("nested_array.element.tags", newFieldMetadata("v1"));
        expected.put("nested_array.element.tags.element", FieldMetadata.empty());
        expected.put(
            "nested_map.value.metadata",
            FieldMetadata.builder()
                .fromMetadata(newFieldMetadata("v2"))
                .fromMetadata(newFieldMetadata("v3"))
                .build());
        expected.put("nested_map.value.metadata.value", FieldMetadata.empty());
        expected.put("nested_array", newFieldMetadata("v4"));

        int originalCount = 0;
        for (SchemaIterable.SchemaElement ignored : iterable) {
            originalCount++;
        }

        Iterator<SchemaIterable.MutableSchemaElement> mutableIterator =
            iterable.newMutableIterator();
        while (mutableIterator.hasNext()) {
            SchemaIterable.MutableSchemaElement element = mutableIterator.next();
            FieldMetadata fm = newMetadata.get(element.getNamePath());
            if (fm != null) {
                io.delta.kernel.types.StructField ancestorField =
                    element.getNearestStructFieldAncestor();
                FieldMetadata.Builder metadataBuilder =
                    FieldMetadata.builder()
                        .fromMetadata(ancestorField.getMetadata())
                        .fromMetadata(fm);
                element.setMetadataOnNearestStructFieldAncestor(metadataBuilder.build());
            }
        }

        for (SchemaIterable.SchemaElement element : iterable) {
            FieldMetadata fm = expected.get(element.getNamePath());
            if (fm != null) {
                assertEquals(
                    fm,
                    element.getField().getMetadata(),
                    "Path: " + element.getNamePath() + "  " + iterable.getSchema());
            }
        }

        int newCount = 0;
        for (SchemaIterable.SchemaElement ignored : iterable) {
            newCount++;
        }
        assertTrue(newCount > 0);
        assertEquals(originalCount, newCount);
    }

    @Test
    void skipRecursionForSpecifiedTypes() {
        assertSkipRecursion(
            new Class<?>[] {ArrayType.class},
            Arrays.asList(
                "nested_array",
                "nested_map.key",
                "nested_map.value.points",
                "nested_map.value.metadata.key",
                "nested_map.value.metadata.value",
                "nested_map.value.metadata",
                "nested_map.value",
                "nested_map",
                "double_nested",
                "empty_struct",
                "empty_struct_array",
                "empty_map_struct.key",
                "empty_map_struct.value",
                "empty_map_struct"));

        assertSkipRecursion(
            new Class<?>[] {MapType.class},
            Arrays.asList(
                "nested_array.element.id",
                "nested_array.element.tags.element",
                "nested_array.element.tags",
                "nested_array.element",
                "nested_array",
                "nested_map",
                "double_nested.element.element",
                "double_nested.element",
                "double_nested",
                "empty_struct",
                "empty_struct_array.element",
                "empty_struct_array",
                "empty_map_struct"));

        assertSkipRecursion(
            new Class<?>[] {StructType.class},
            Arrays.asList(
                "nested_array.element",
                "nested_array",
                "nested_map.key.element",
                "nested_map.key",
                "nested_map.value",
                "nested_map",
                "double_nested.element.element.key.key.element",
                "double_nested.element.element.key.key",
                "double_nested.element.element.key.value",
                "double_nested.element.element.key",
                "double_nested.element.element.value.key",
                "double_nested.element.element.value.value",
                "double_nested.element.element.value",
                "double_nested.element.element",
                "double_nested.element",
                "double_nested",
                "empty_struct",
                "empty_struct_array.element",
                "empty_struct_array",
                "empty_map_struct.key",
                "empty_map_struct.value",
                "empty_map_struct"));

        assertSkipRecursion(
            new Class<?>[] {ArrayType.class, MapType.class},
            Arrays.asList(
                "nested_array",
                "nested_map",
                "double_nested",
                "empty_struct",
                "empty_struct_array",
                "empty_map_struct"));
    }

    private void assertSkipRecursion(Class<?>[] typesToSkip, List<String> expectedFields) {
        StructType schema = getDeeplyNestedSchema();
        SchemaIterable iterable =
            SchemaIterable.newSchemaIterableWithIgnoredRecursion(schema, typesToSkip);
        List<String> visitedPaths = new ArrayList<>();
        for (SchemaIterable.SchemaElement element : iterable) {
            visitedPaths.add(element.getNamePath());
        }
        assertEquals(expectedFields, visitedPaths);
    }

    @Test
    void updateSchemaWithTypeRecursionSkipping() {
        StructType schema = getDeeplyNestedSchema();
        SchemaIterable iterable =
            SchemaIterable.newSchemaIterableWithIgnoredRecursion(
                schema, new Class<?>[] {ArrayType.class});

        Iterator<SchemaIterable.MutableSchemaElement> mutableIterator =
            iterable.newMutableIterator();
        while (mutableIterator.hasNext()) {
            SchemaIterable.MutableSchemaElement element = mutableIterator.next();
            if (element.getNamePath().contains("nested_array")) {
                FieldMetadata fieldMetadata =
                    FieldMetadata.builder().putString("array_skipped", "true").build();
                element.updateField(element.getField().withNewMetadata(fieldMetadata));
            }
        }

        assertEquals(
            "true",
            iterable.getSchema().get("nested_array").getMetadata().getString("array_skipped"));

        SchemaIterable newIterable = new SchemaIterable(iterable.getSchema());
        int visitedCount = 0;
        for (SchemaIterable.SchemaElement element : newIterable) {
            if (element.getNamePath().startsWith("nested_array.")) {
                visitedCount++;
                assertEquals(FieldMetadata.empty(), element.getField().getMetadata());
            }
        }
        assertTrue(visitedCount > 0);
    }

    private static FieldMetadata newFieldMetadata(String v) {
        return FieldMetadata.builder().putString(v, v).build();
    }

    private static StructType getDeeplyNestedSchema() {
        DataType intType = IntegerType.INTEGER;
        DataType stringType = StringType.STRING;
        DataType doubleType = DoubleType.DOUBLE;

        StructType pointStruct = new StructType().add("x", doubleType).add("y", doubleType);

        StructType innerStruct =
            new StructType().add("id", intType).add("tags", new ArrayType(stringType, true));

        StructType valueStruct =
            new StructType()
                .add("points", new ArrayType(pointStruct, false))
                .add("metadata", new MapType(stringType, intType, false));

        return new StructType()
            .add("nested_array", new ArrayType(innerStruct, false))
            .add(
                "nested_map",
                new MapType(new ArrayType(stringType, false), valueStruct, true))
            .add(
                "double_nested",
                new ArrayType(
                    new ArrayType(
                        new MapType(
                            new MapType(
                                new ArrayType(IntegerType.INTEGER, true),
                                StringType.STRING,
                                true),
                            new MapType(StringType.STRING, StringType.STRING, true),
                            true),
                        false),
                    false),
                false)
            .add("empty_struct", new StructType(), false)
            .add("empty_struct_array", new ArrayType(new StructType(), true), false)
            .add(
                "empty_map_struct",
                new MapType(new StructType(), new StructType(), true),
                false);
    }
}
