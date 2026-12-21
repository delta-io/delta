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

package io.delta.kernel.internal.actions;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * Metadata for a Delta table: identity, format, schema, partition columns, and configuration.
 *
 * <p>Required fields, partition names, and configuration/format-option entries must be non-null.
 * This follows Kernel's action representation and rejects nulls accepted by some Java Kernel
 * constructors. Null entries are not silently removed during conversion.
 */
public final class Metadata implements Serializable {
    private static final long serialVersionUID = 1L;

    public static final StructType FULL_SCHEMA =
        new StructType()
            .add("id", StringType.STRING, false /* nullable */)
            .add("name", StringType.STRING, true /* nullable */)
            .add("description", StringType.STRING, true /* nullable */)
            .add("format", Format.FULL_SCHEMA, false /* nullable */)
            .add("schemaString", StringType.STRING, false /* nullable */)
            .add(
                "partitionColumns",
                new ArrayType(StringType.STRING, false /* contains null */),
                false /* nullable */)
            .add("createdTime", LongType.LONG, true /* contains null */)
            .add(
                "configuration",
                new MapType(StringType.STRING, StringType.STRING, false),
                false /* nullable */);

    private final io.delta.unified_kernel.snapshot.Metadata value;
    private final StructType schema;
    private final Set<String> partitionColNames;

    /** Construct a {@code Metadata} from its component parts. */
    public Metadata(
            String id,
            Optional<String> name,
            Optional<String> description,
            Format format,
            String schemaString,
            StructType schema,
            List<String> partitionColumns,
            Optional<Long> createdTime,
            Map<String, String> configuration) {
        this(new io.delta.unified_kernel.snapshot.Metadata(
            id, name == null ? Optional.empty() : name,
            description == null ? Optional.empty() : description,
            Objects.requireNonNull(format, "format").getProvider(), format.getOptions(),
            schemaString, partitionColumns == null ? Collections.emptyList() : partitionColumns,
            createdTime == null ? Optional.empty() : createdTime,
            configuration == null ? Collections.emptyMap() : configuration), schema);
    }

    private Metadata(io.delta.unified_kernel.snapshot.Metadata value, StructType schema) {
        this.value = Objects.requireNonNull(value, "value");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.partitionColNames = loadPartitionColNames(value.partitionColumns());
    }

    /** Wraps the original metadata action and constructs its Java Kernel schema view. */
    public static Metadata fromKernel(io.delta.unified_kernel.snapshot.Metadata value) {
        return new Metadata(value,
            DataTypeJsonSerDe.deserializeStructType(value.schemaString()));
    }

    /** Returns the original immutable metadata action. */
    public io.delta.unified_kernel.snapshot.Metadata toKernel() { return value; }

    /**
     * Construct a {@code Metadata} from its component parts, decoding partition columns and
     * configuration from {@link ArrayValue}/{@link MapValue}.
     */
    public Metadata(
            String id,
            Optional<String> name,
            Optional<String> description,
            Format format,
            String schemaString,
            StructType schema,
            ArrayValue partitionColumns,
            Optional<Long> createdTime,
            MapValue configuration) {
        this(
            id,
            name,
            description,
            format,
            schemaString,
            schema,
            toStringList(partitionColumns),
            createdTime,
            toStringMap(configuration));
    }

    /**
     * The kernel decodes {@link ArrayValue}/{@link MapValue} lazily, so an empty one is allowed
     * to carry a null element vector. Decoding here is eager, so short-circuit on empty rather
     * than dereferencing the vector.
     */
    private static List<String> toStringList(ArrayValue values) {
        return values == null || values.getSize() == 0
            ? Collections.<String>emptyList()
            : VectorUtils.<String>toJavaList(values);
    }

    private static Map<String, String> toStringMap(MapValue values) {
        return values == null || values.getSize() == 0
            ? Collections.<String, String>emptyMap()
            : VectorUtils.<String, String>toJavaMap(values);
    }

    public static Metadata fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.actions.Metadata javaKernel) {
        if (javaKernel == null) {
            return null;
        }
        return new Metadata(
            javaKernel.getId(),
            javaKernel.getName(),
            javaKernel.getDescription(),
            Format.fromJavaKernel(javaKernel.getFormat()),
            javaKernel.getSchemaString(),
            StructType.fromJavaKernelType(javaKernel.getSchema()),
            kerneljvm.io.delta.kernel.internal.util.VectorUtils
                .<String>toJavaList(javaKernel.getPartitionColumns()),
            javaKernel.getCreatedTime(),
            new HashMap<>(javaKernel.getConfiguration()));
    }

    public kerneljvm.io.delta.kernel.internal.actions.Metadata toJavaKernel() {
        return new kerneljvm.io.delta.kernel.internal.actions.Metadata(
            value.id(),
            value.name(),
            value.description(),
            getFormat().toJavaKernel(),
            value.schemaString(),
            schema.toJavaKernelType(),
            kerneljvm.io.delta.kernel.internal.util.VectorUtils.buildArrayValue(
                value.partitionColumns(), kerneljvm.io.delta.kernel.types.StringType.STRING),
            value.createdTime(),
            kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                value.configuration()));
    }

    public String getId() {
        return value.id();
    }

    public Optional<String> getName() {
        return value.name();
    }

    public Optional<String> getDescription() {
        return value.description();
    }

    public Format getFormat() {
        return new Format(value.formatProvider(), value.formatOptions());
    }

    public String getSchemaString() {
        return value.schemaString();
    }

    public StructType getSchema() {
        return schema;
    }

    /** @return the logical data schema with partition columns removed. */
    public StructType getDataSchema() {
        List<StructField> dataFields = schema.fields().stream()
            .filter(field ->
                !partitionColNames.contains(field.getName().toLowerCase(Locale.ROOT)))
            .collect(Collectors.toList());
        return new StructType(dataFields);
    }

    public Optional<Long> getCreatedTime() {
        return value.createdTime();
    }

    public Map<String, String> getConfiguration() {
        return value.configuration();
    }

    /**
     * The full schema (including partition columns) with field names converted to physical
     * names based on column mapping mode.
     */
    public StructType getPhysicalSchema() {
        return StructType.fromJavaKernelType(toJavaKernel().getPhysicalSchema());
    }

    /** Parse a {@code Metadata} from row {@code rowId} of {@code vector}. */
    public static Metadata fromColumnVector(io.delta.kernel.data.ColumnVector vector, int rowId) {
        return fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.actions.Metadata.fromColumnVector(
                io.delta.kernel.internal.jvm.data.ColumnVectorAdapter.unwrap(vector), rowId));
    }

    /** @return ordered partition columns as a kernel {@code ArrayValue<String>}. */
    public ArrayValue getPartitionColumns() {
        return VectorUtils.buildArrayValue(value.partitionColumns(), StringType.STRING);
    }

    /** Set of lowercase partition column names. */
    public Set<String> getPartitionColNames() {
        return partitionColNames;
    }

    /** Serialize this metadata into a single-row {@link io.delta.kernel.data.Row}. */
    public io.delta.kernel.data.Row toRow() {
        return io.delta.kernel.internal.jvm.data.RowAdapter.wrap(toJavaKernel().toRow());
    }

    public Metadata withMergedConfiguration(Map<String, String> configuration) {
        Map<String, String> newConfiguration = new HashMap<>(this.value.configuration());
        if (configuration != null) {
            newConfiguration.putAll(configuration);
        }
        return withReplacedConfiguration(newConfiguration);
    }

    public Metadata withConfigurationKeysUnset(Set<String> keysToUnset) {
        Map<String, String> newConfiguration = new HashMap<>(this.value.configuration());
        if (keysToUnset != null) {
            for (String key : keysToUnset) {
                newConfiguration.remove(key);
            }
        }
        return withReplacedConfiguration(newConfiguration);
    }

    public Metadata withReplacedConfiguration(Map<String, String> newConfiguration) {
        return new Metadata(
            value.id(),
            value.name(),
            value.description(),
            getFormat(),
            value.schemaString(),
            schema,
            value.partitionColumns(),
            value.createdTime(),
            newConfiguration == null ? Collections.<String, String>emptyMap() : newConfiguration);
    }

    public Metadata withNewSchema(StructType schema) {
        Objects.requireNonNull(schema, "schema");
        return new Metadata(
            value.id(),
            value.name(),
            value.description(),
            getFormat(),
            schema.toJson(),
            schema,
            value.partitionColumns(),
            value.createdTime(),
            value.configuration());
    }

    public Map<String, String> filterOutUnchangedProperties(Map<String, String> newProperties) {
        if (newProperties == null || newProperties.isEmpty()) {
            return Collections.emptyMap();
        }
        Map<String, String> filtered = new HashMap<>();
        for (Map.Entry<String, String> entry : newProperties.entrySet()) {
            String oldValue = value.configuration().get(entry.getKey());
            if (oldValue == null || !oldValue.equals(entry.getValue())) {
                filtered.put(entry.getKey(), entry.getValue());
            }
        }
        return filtered;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof Metadata)) {
            return false;
        }
        Metadata other = (Metadata) o;
        return Objects.equals(value.id(), other.value.id())
            && Objects.equals(value.name(), other.value.name())
            && Objects.equals(value.description(), other.value.description())
            && Objects.equals(getFormat(), other.getFormat())
            && Objects.equals(schema, other.schema)
            && Objects.equals(partitionColNames, other.partitionColNames)
            && Objects.equals(value.createdTime(), other.value.createdTime())
            && Objects.equals(value.configuration(), other.value.configuration());
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            value.id(),
            value.name(),
            value.description(),
            getFormat(),
            schema,
            partitionColNames,
            value.createdTime(),
            value.configuration());
    }

    @Override
    public String toString() {
        StringBuilder partitionSb = new StringBuilder("List(");
        for (int i = 0; i < value.partitionColumns().size(); i++) {
            if (i > 0) {
                partitionSb.append(", ");
            }
            partitionSb.append(value.partitionColumns().get(i));
        }
        partitionSb.append(")");
        return "Metadata{"
            + "id='" + value.id() + '\''
            + ", name=" + value.name()
            + ", description=" + value.description()
            + ", format=" + getFormat()
            + ", schemaString='" + value.schemaString() + '\''
            + ", partitionColumns=" + partitionSb
            + ", createdTime=" + value.createdTime()
            + ", configuration=" + value.configuration()
            + '}';
    }

    /**
     * Serialization proxy: {@link Optional} and {@link StructType} are not serializable, so the
     * proxy holds nullable values and the JSON schema string instead.
     */
    private static final class SerializableMetadata implements Serializable {
        private static final long serialVersionUID = 1L;

        private final String id;
        private final String name;
        private final String description;
        private final Format format;
        private final String schemaString;
        private final List<String> partitionColumns;
        private final Long createdTime;
        private final Map<String, String> configuration;

        SerializableMetadata(Metadata metadata) {
            this.id = metadata.value.id();
            this.name = metadata.value.name().orElse(null);
            this.description = metadata.value.description().orElse(null);
            this.format = metadata.getFormat();
            this.schemaString = metadata.value.schemaString();
            this.partitionColumns = new ArrayList<>(metadata.value.partitionColumns());
            this.createdTime = metadata.value.createdTime().orElse(null);
            this.configuration = new HashMap<>(metadata.value.configuration());
        }

        private Object readResolve() {
            return new Metadata(
                id,
                Optional.ofNullable(name),
                Optional.ofNullable(description),
                format,
                schemaString,
                DataTypeJsonSerDe.deserializeStructType(schemaString),
                partitionColumns,
                Optional.ofNullable(createdTime),
                configuration);
        }
    }

    private Object writeReplace() {
        return new SerializableMetadata(this);
    }

    private void readObject(ObjectInputStream stream) throws InvalidObjectException {
        throw new InvalidObjectException("Use SerializableMetadata");
    }

    private static Set<String> loadPartitionColNames(List<String> partitionColumns) {
        Set<String> names = new HashSet<>();
        for (String partitionColName : partitionColumns) {
            if (partitionColName == null || partitionColName.isEmpty()) {
                throw new IllegalArgumentException(
                    "Expected non-null and non-empty partition column name");
            }
            names.add(partitionColName.toLowerCase(Locale.ROOT));
        }
        return Collections.unmodifiableSet(names);
    }
}
