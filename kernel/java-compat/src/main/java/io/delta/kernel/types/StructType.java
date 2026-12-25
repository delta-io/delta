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

import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.types.DataTypeJsonSerDe;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Struct type which contains one or more columns.
 */
public final class StructType extends DataType {

    private final List<StructField> fields;
    private final List<String> fieldNames;
    private final Map<String, Integer> nameToOrdinal;

    public StructType() {
        this(new ArrayList<StructField>());
    }

    public StructType(List<StructField> fields) {
        Objects.requireNonNull(fields, "fields");

        // Metadata columns are only legal at the top level, so reject any nested one.
        validateNoMetadataColumns(
                fields.stream()
                        .filter(f -> !(f.getDataType() instanceof BasePrimitiveType))
                        .collect(Collectors.toList()));

        // Each metadata column type may appear at most once at the top level.
        Set<MetadataColumnSpec> seenMetadataCols = new HashSet<>();
        for (StructField field : fields) {
            if (field.isMetadataColumn()) {
                MetadataColumnSpec colType = field.getMetadataColumnSpec();
                if (seenMetadataCols.contains(colType)) {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Duplicate metadata column %s found in struct type", colType));
                }
                seenMetadataCols.add(colType);
            }
        }

        this.fields = Collections.unmodifiableList(new ArrayList<>(fields));
        List<String> names = new ArrayList<>(this.fields.size());
        Map<String, Integer> ordinals = new LinkedHashMap<>();
        for (int i = 0; i < this.fields.size(); i++) {
            String fieldName = this.fields.get(i).getName();
            names.add(fieldName);
            ordinals.put(fieldName, i);
        }
        this.fieldNames = Collections.unmodifiableList(names);
        this.nameToOrdinal = Collections.unmodifiableMap(ordinals);
    }

    public static StructType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.StructType javaKernelType) {
        if (javaKernelType == null) {
            return null;
        }
        List<StructField> standaloneFields = new ArrayList<>(javaKernelType.length());
        for (kerneljvm.io.delta.kernel.types.StructField field : javaKernelType.fields()) {
            standaloneFields.add(StructField.fromJavaKernelType(field));
        }
        return new StructType(standaloneFields);
    }

    @Override
    public kerneljvm.io.delta.kernel.types.StructType toJavaKernelType() {
        List<kerneljvm.io.delta.kernel.types.StructField> javaKernelFields =
                new ArrayList<>(fields.size());
        for (StructField field : fields) {
            javaKernelFields.add(field == null ? null : field.toJavaKernelType());
        }
        return new kerneljvm.io.delta.kernel.types.StructType(javaKernelFields);
    }

    // == Builder-style add =====================================================

    public StructType add(StructField field) {
        List<StructField> fieldsCopy = new ArrayList<>(fields);
        fieldsCopy.add(field);
        return new StructType(fieldsCopy);
    }

    public StructType add(String name, DataType dataType) {
        return add(new StructField(name, dataType, true /* nullable */));
    }

    public StructType add(String name, DataType dataType, boolean nullable) {
        return add(new StructField(name, dataType, nullable));
    }

    public StructType add(String name, DataType dataType, FieldMetadata metadata) {
        return add(new StructField(name, dataType, true /* nullable */, metadata));
    }

    public StructType add(
            String name, DataType dataType, boolean nullable, FieldMetadata metadata) {
        return add(new StructField(name, dataType, nullable, metadata));
    }

    /** Add a predefined metadata column of {@link MetadataColumnSpec} to the struct type. */
    public StructType addMetadataColumn(String name, MetadataColumnSpec colType) {
        return add(StructField.createMetadataColumn(name, colType));
    }

    // == Field access ==========================================================

    /** @return the fields of this struct type */
    public List<StructField> fields() {
        return fields;
    }

    /** @return the names of the fields of this struct type */
    public List<String> fieldNames() {
        return fieldNames;
    }

    /** @return the number of fields */
    public int length() {
        return fields.size();
    }

    /** @return the index of the field with the given name, or -1 if not found */
    public int indexOf(String fieldName) {
        Integer ordinal = nameToOrdinal.get(fieldName);
        return ordinal != null ? ordinal : -1;
    }

    /** @return the index of the metadata column of the given spec, or -1 if not found */
    public int indexOf(MetadataColumnSpec spec) {
        // Each metadata column type may appear at most once, and only at the top level.
        for (int i = 0; i < fields.size(); i++) {
            if (spec.equals(fields.get(i).getMetadataColumnSpec())) {
                return i;
            }
        }
        return -1;
    }

    /** @return true if the struct type contains a metadata column of the given spec */
    public boolean contains(MetadataColumnSpec spec) {
        return indexOf(spec) >= 0;
    }

    public StructField get(String fieldName) {
        return fields.get(nameToOrdinal.get(fieldName));
    }

    public StructField at(int index) {
        return fields.get(index);
    }

    /** Creates a {@link Column} expression for the field at the given {@code ordinal}. */
    public Column column(int ordinal) {
        return new Column(at(ordinal).getName());
    }

    // == Serialization and type predicates =====================================

    /**
     * Convert the struct type to the Delta protocol's serialization format.
     *
     * <p>Serialized through the local {@link DataTypeJsonSerDe} rather than delegating to the
     * shaded JVM kernel via {@link #toJavaKernelType()}, which throws for types that have no JVM
     * kernel counterpart such as {@link IntervalYearMonthType} / {@link IntervalDayTimeType}.
     *
     * @return serialized in JSON format.
     */
    public String toJson() {
        return DataTypeJsonSerDe.serializeStructType(this);
    }

    @Override
    public boolean equivalent(DataType dataType) {
        if (!(dataType instanceof StructType)) {
            return false;
        }
        StructType otherType = (StructType) dataType;
        if (otherType.length() != length()) {
            return false;
        }
        for (int i = 0; i < length(); i++) {
            if (!otherType.at(i).getDataType().equivalent(at(i).getDataType())) {
                return false;
            }
        }
        return true;
    }

    /**
     * Checks whether {@code dataType} is compatible with this type when writing data. Collation
     * differences are ignored.
     */
    @Override
    public boolean isWriteCompatible(DataType dataType) {
        if (this == dataType) {
            return true;
        }
        if (dataType == null || getClass() != dataType.getClass()) {
            return false;
        }
        StructType structType = (StructType) dataType;
        if (length() != structType.length() || !fieldNames.equals(structType.fieldNames)) {
            return false;
        }
        for (int i = 0; i < length(); i++) {
            StructField thisField = at(i);
            StructField otherField = structType.at(i);
            boolean compatible =
                    (thisField == null && otherField == null)
                            || (thisField != null && thisField.isWriteCompatible(otherField));
            if (!compatible) {
                return false;
            }
        }
        return true;
    }

    @Override
    public boolean isNested() {
        return true;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        StructType that = (StructType) o;
        return fields.equals(that.fields) && fieldNames.equals(that.fieldNames);
    }

    @Override
    public int hashCode() {
        return Objects.hash(fields, fieldNames);
    }

    @Override
    public String toString() {
        return String.format(
                "struct(%s)",
                fields.stream().map(StructField::toString).collect(Collectors.joining(", ")));
    }

    /**
     * Validates that none of the given fields -- or any of their nested fields -- is a metadata
     * column.
     *
     * @throws IllegalArgumentException if any nested metadata column is found
     */
    private static void validateNoMetadataColumns(List<StructField> fields) {
        for (StructField field : fields) {
            DataType dataType = field.getDataType();

            if (dataType instanceof StructType) {
                StructType structType = (StructType) dataType;
                // Nested StructTypes were already validated when they were constructed.
                validateNoMetadataColumns(
                        structType.fields().stream()
                                .filter(f -> !(f.getDataType() instanceof StructType))
                                .collect(Collectors.toList()));
            } else if (dataType instanceof MapType) {
                MapType mapType = (MapType) dataType;
                validateNoMetadataColumns(
                        Arrays.asList(mapType.getKeyField(), mapType.getValueField()));
            } else if (dataType instanceof ArrayType) {
                ArrayType arrayType = (ArrayType) dataType;
                validateNoMetadataColumns(
                        Collections.singletonList(arrayType.getElementField()));
            } else if (field.isMetadataColumn()) {
                throw new IllegalArgumentException(
                        "Metadata columns are only allowed at the top level of a schema.");
            }
        }
    }
}
