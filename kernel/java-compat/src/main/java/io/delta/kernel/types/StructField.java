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

import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.internal.util.SchemaIterable;

import io.delta.kernel.internal.jvm.types.DropinTypeWrappers;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * A subfield of a {@link StructType}, with its data type, nullability, and metadata.
 */
public class StructField {
    // == Static fields / methods ===============================================

    /**
     * The existence of this key indicates that a column is a metadata column; its value
     * indicates which {@link MetadataColumnSpec} it is.
     */
    public static final String METADATA_SPEC_KEY = "delta.metadataSpec";

    /**
     * Indicates that a column was requested for internal computations and should not be
     * returned to the user.
     */
    public static final String IS_INTERNAL_COLUMN_KEY = "delta.isInternalColumn";

    /** Metadata key for column collations. */
    public static final String COLLATIONS_METADATA_KEY = "__COLLATIONS";

    /** Metadata keys for type-change history. */
    public static final String FROM_TYPE_KEY = "fromType";

    public static final String TO_TYPE_KEY = "toType";

    public static final String FIELD_PATH_KEY = "fieldPath";

    public static final String DELTA_TYPE_CHANGES_KEY = "delta.typeChanges";

    /** The name of the default row index metadata column. */
    private static final String DEFAULT_ROW_INDEX_COLUMN_NAME = "_metadata.row_index";

    /**
     * The default row index metadata column used by Kernel. When present, this column must be
     * populated with the row index of each row when reading from Parquet.
     */
    public static final StructField DEFAULT_ROW_INDEX_COLUMN =
            createMetadataColumn(DEFAULT_ROW_INDEX_COLUMN_NAME, MetadataColumnSpec.ROW_INDEX);

    /** Creates a metadata column of the given {@code colSpec} with the given {@code name}. */
    public static StructField createMetadataColumn(String name, MetadataColumnSpec colSpec) {
        if (colSpec == null) {
            throw new IllegalArgumentException("Unknown MetadataColumnType: null");
        }
        return new StructField(
                name,
                colSpec.dataType,
                colSpec.nullable,
                FieldMetadata.builder().putMetadataColumnSpec(METADATA_SPEC_KEY, colSpec).build());
    }

    // == Instance ==============================================================

    private final String name;
    private final DataType dataType;
    private final boolean nullable;
    private final FieldMetadata metadata;
    private final List<TypeChange> typeChanges;

    public StructField(String name, DataType dataType, boolean nullable) {
        this(name, dataType, nullable, FieldMetadata.empty());
    }

    public StructField(String name, DataType dataType, boolean nullable, FieldMetadata metadata) {
        this(name, dataType, nullable, metadata, Collections.emptyList());
    }

    /*
     * N.B. Type changes should be entirely managed by the Delta Kernel, users are not expected to
     * maintain this field, and therefore should not be using this constructor.
     */
    StructField(
        String name,
        DataType dataType,
        boolean nullable,
        FieldMetadata metadata,
        List<TypeChange> typeChanges) {
        this.name = name;
        this.dataType = dataType;
        this.nullable = nullable;
        this.typeChanges = typeChanges == null ? Collections.emptyList() : typeChanges;

        FieldMetadata nestedMetadata = collectNestedMapArrayTypeMetadata();
        this.metadata =
            new FieldMetadata.Builder().fromMetadata(metadata).fromMetadata(nestedMetadata).build();
        if (!this.typeChanges.isEmpty()
            && (dataType instanceof MapType
                || dataType instanceof StructType
                || dataType instanceof ArrayType)) {
            throw new KernelException("Type changes are not supported on nested types.");
        }
    }

    // == JVM-backend boundary ===================================================
    // Type-change history crosses the boundary only via the `delta.typeChanges` metadata key
    // (folded in by the constructor), not as the {@code typeChanges} List: both directions build
    // the 4-arg form. A field carrying type changes therefore round-trips with the metadata blob
    // intact but an empty List, so it is metadata-equal but not List-equal to the original. No
    // caller outside this class reads {@link #getTypeChanges()}, so this asymmetry is currently
    // unobservable; revisit if the JVM backend ever needs the structured List preserved.

    public static StructField fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.StructField javaKernelField) {
        if (javaKernelField == null) {
            return null;
        }
        return new StructField(
                javaKernelField.getName(),
                DropinTypeWrappers.fromJavaKernelType(javaKernelField.getDataType()),
                javaKernelField.isNullable(),
                FieldMetadata.fromJavaKernelType(javaKernelField.getMetadata()));
    }

    public kerneljvm.io.delta.kernel.types.StructField toJavaKernelType() {
        return new kerneljvm.io.delta.kernel.types.StructField(
                name,
                dataType == null ? null : dataType.toJavaKernelType(),
                nullable,
                metadata.toJavaKernelType());
    }

    /** @return the name of this field */
    public String getName() {
        return name;
    }

    /** @return the data type of this field */
    public DataType getDataType() {
        return dataType;
    }

    /** @return the metadata for this field */
    public FieldMetadata getMetadata() {
        return metadata;
    }

    /** @return whether this field allows a {@code null} value. */
    public boolean isNullable() {
        return nullable;
    }

    /**
     * Returns the list of type changes for this field. A field can go through multiple type changes
     * (e.g. {@code int->long->decimal}). Changes are ordered from least recent to most recent in
     * the list (index 0 is the oldest change).
     *
     * <p>N.B. Type changes should be entirely managed by the Delta Kernel, users are not expected
     * to maintain this field.
     */
    private List<TypeChange> getTypeChanges() {
        return Collections.unmodifiableList(typeChanges);
    }

    public boolean isMetadataColumn() {
        return metadata != null && metadata.contains(METADATA_SPEC_KEY);
    }

    public boolean isDataColumn() {
        return !isMetadataColumn();
    }

    /** @return the spec of this metadata column, or {@code null} if this is a data column. */
    public MetadataColumnSpec getMetadataColumnSpec() {
        return metadata.getMetadataColumnSpec(METADATA_SPEC_KEY);
    }

    public boolean isInternalColumn() {
        return Optional.ofNullable(metadata.getBoolean(IS_INTERNAL_COLUMN_KEY)).orElse(false);
    }

    /**
     * Checks whether {@code other} is compatible with this field when writing data. Collation
     * differences are ignored.
     */
    public boolean isWriteCompatible(StructField other) {
        if (this == other) {
            return true;
        }
        if (other == null) {
            return false;
        }
        return nullable == other.nullable
                && name.equals(other.name)
                && dataType.isWriteCompatible(other.dataType)
                // Compare metadata while ignoring collation metadata differences
                && metadata.equalsIgnoreKeys(
                        other.metadata, Collections.singleton(COLLATIONS_METADATA_KEY))
                && Objects.equals(typeChanges, other.typeChanges);
    }

    public StructField withNewMetadata(FieldMetadata metadata) {
        return new StructField(name, dataType, nullable, metadata, typeChanges);
    }

    /**
     * Creates a copy of this StructField with the specified type changes.
     *
     * <p>N.B. Type changes should be entirely managed by the Delta Kernel, users are not expected
     * to maintain this field.
     *
     * @param typeChanges The list of type changes to set
     * @return A new StructField with the same properties but with the specified type changes
     */
    public StructField withTypeChanges(List<TypeChange> typeChanges) {
        return new StructField(name, dataType, nullable, metadata, typeChanges);
    }

    /**
     * Creates a copy of this StructField with the specified data type.
     *
     * <p>TypeChanges are NOT updated as part of this call.
     *
     * @param newType The new type to use in the StructField.
     * @return A new StructField with the same properties but with the specified data type.
     */
    public StructField withDataType(DataType newType) {
        return new StructField(name, newType, nullable, metadata, typeChanges);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        StructField that = (StructField) o;
        return nullable == that.nullable
                && name.equals(that.name)
                && dataType.equals(that.dataType)
                && metadata.equals(that.metadata)
                && Objects.equals(typeChanges, that.typeChanges);
    }

    @Override
    public int hashCode() {
        return Objects.hash(name, dataType, nullable, metadata, typeChanges);
    }

    @Override
    public String toString() {
        return String.format(
                "StructField(name=%s,type=%s,nullable=%s,metadata=%s,typeChanges=%s)",
                name, dataType, nullable, metadata, typeChanges);
    }

    /** Fetches collation and type changes metadata from nested fields. */
    private FieldMetadata collectNestedMapArrayTypeMetadata() {
        FieldMetadata.Builder collationBuilder = FieldMetadata.builder();
        List<FieldMetadata> typeChangesBuilder = new ArrayList<>();
        // This is a little risky since this isn't fully initialized but should be fine since all
        // fields we needed are initialized.
        // StructTypes children would already have their own collation metadata, so skip them here.
        SchemaIterable iterable =
            SchemaIterable.newSchemaIterableWithIgnoredRecursion(
                new StructType().add(this), new Class[] {StructType.class});
        for (SchemaIterable.SchemaElement element : iterable) {
            DataType type = element.getField().getDataType();
            if (type instanceof StringType) {
                StringType stringType = (StringType) type;
                if (!stringType
                    .getCollationIdentifier()
                    .equals(CollationIdentifier.fromString("SPARK.UTF8_BINARY"))) {
                    // TODO: Should this account for column mapping?
                    String path =
                        element.getPathFromNearestStructFieldAncestor(
                            element.getNearestStructFieldAncestor().name);
                    collationBuilder.putString(
                        path, stringType.getCollationIdentifier().toStringWithoutVersion());
                }
            }
            StructField field = element.getField();
            if (!field.getTypeChanges().isEmpty()) {
                for (TypeChange typeChange : field.getTypeChanges()) {
                    FieldMetadata.Builder typeChangeBuilder = FieldMetadata.builder();
                    typeChangeBuilder.putString(FROM_TYPE_KEY, typeAsString(typeChange.getFrom()));
                    typeChangeBuilder.putString(TO_TYPE_KEY, typeAsString(typeChange.getTo()));
                    if (!element.isStructField()) {
                        // For type changes the field name the field name is not a prefix.
                        typeChangeBuilder.putString(
                            FIELD_PATH_KEY, element.getPathFromNearestStructFieldAncestor(""));
                    }
                    typeChangesBuilder.add(typeChangeBuilder.build());
                }
            }
        }

        FieldMetadata.Builder finalBuilder = FieldMetadata.builder();

        FieldMetadata collationMetadata = collationBuilder.build();
        if (!collationMetadata.getEntries().isEmpty()) {
            finalBuilder.putFieldMetadata(COLLATIONS_METADATA_KEY, collationMetadata);
        }
        if (!typeChangesBuilder.isEmpty()) {
            finalBuilder.putFieldMetadataArray(
                DELTA_TYPE_CHANGES_KEY, typeChangesBuilder.toArray(new FieldMetadata[0]));
        }
        return finalBuilder.build();
    }

    private static String typeAsString(DataType dt) {
        String jsonString = DataTypeJsonSerDe.serializeDataType(dt);
        // Remove leading/trailing quotes.
        return jsonString.substring(1, jsonString.length() - 1);
    }
}
