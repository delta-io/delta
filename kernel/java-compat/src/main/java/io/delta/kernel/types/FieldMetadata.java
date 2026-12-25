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

import io.delta.kernel.internal.util.Preconditions;

import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;

/**
 * The metadata for a given {@link StructField}. The contents are immutable.
 */
public final class FieldMetadata {

    private final Map<String, Object> metadata;

    private FieldMetadata(Map<String, Object> metadata) {
        this.metadata = Collections.unmodifiableMap(metadata);
    }

    public static FieldMetadata fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.FieldMetadata javaKernelMetadata) {
        if (javaKernelMetadata == null) {
            return null;
        }
        Map<String, Object> entries = new LinkedHashMap<>();
        for (Map.Entry<String, Object> entry : javaKernelMetadata.getEntries().entrySet()) {
            entries.put(entry.getKey(), fromJavaKernelValue(entry.getValue()));
        }
        return new FieldMetadata(entries);
    }

    public kerneljvm.io.delta.kernel.types.FieldMetadata toJavaKernelType() {
        kerneljvm.io.delta.kernel.types.FieldMetadata.Builder builder =
                kerneljvm.io.delta.kernel.types.FieldMetadata.builder();
        for (Map.Entry<String, Object> entry : metadata.entrySet()) {
            String key = entry.getKey();
            Object value = entry.getValue();
            if (value == null) {
                builder.putNull(key);
            } else if (value instanceof Long) {
                builder.putLong(key, (Long) value);
            } else if (value instanceof Double) {
                builder.putDouble(key, (Double) value);
            } else if (value instanceof Boolean) {
                builder.putBoolean(key, (Boolean) value);
            } else if (value instanceof String) {
                builder.putString(key, (String) value);
            } else if (value instanceof MetadataColumnSpec) {
                builder.putMetadataColumnSpec(key, ((MetadataColumnSpec) value).toJavaKernelType());
            } else if (value instanceof FieldMetadata) {
                builder.putFieldMetadata(key, ((FieldMetadata) value).toJavaKernelType());
            } else if (value instanceof Long[]) {
                builder.putLongArray(key, (Long[]) value);
            } else if (value instanceof Double[]) {
                builder.putDoubleArray(key, (Double[]) value);
            } else if (value instanceof Boolean[]) {
                builder.putBooleanArray(key, (Boolean[]) value);
            } else if (value instanceof String[]) {
                builder.putStringArray(key, (String[]) value);
            } else if (value instanceof FieldMetadata[]) {
                FieldMetadata[] standaloneArray = (FieldMetadata[]) value;
                kerneljvm.io.delta.kernel.types.FieldMetadata[] javaKernelArray =
                        new kerneljvm.io.delta.kernel.types.FieldMetadata[standaloneArray.length];
                for (int i = 0; i < standaloneArray.length; i++) {
                    javaKernelArray[i] =
                            standaloneArray[i] == null
                                    ? null
                                    : standaloneArray[i].toJavaKernelType();
                }
                builder.putFieldMetadataArray(key, javaKernelArray);
            } else {
                throw new IllegalArgumentException(
                        "Unsupported metadata value type for key '" + key + "': "
                                + value.getClass().getName());
            }
        }
        return builder.build();
    }

    private static Object fromJavaKernelValue(Object value) {
        if (value instanceof kerneljvm.io.delta.kernel.types.FieldMetadata) {
            return fromJavaKernelType((kerneljvm.io.delta.kernel.types.FieldMetadata) value);
        }
        if (value instanceof kerneljvm.io.delta.kernel.types.MetadataColumnSpec) {
            return MetadataColumnSpec.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.MetadataColumnSpec) value);
        }
        if (value instanceof kerneljvm.io.delta.kernel.types.FieldMetadata[]) {
            kerneljvm.io.delta.kernel.types.FieldMetadata[] javaKernelArray =
                    (kerneljvm.io.delta.kernel.types.FieldMetadata[]) value;
            FieldMetadata[] out = new FieldMetadata[javaKernelArray.length];
            for (int i = 0; i < javaKernelArray.length; i++) {
                out[i] = fromJavaKernelType(javaKernelArray[i]);
            }
            return out;
        }
        return value;
    }

    /** @return a new, empty {@link FieldMetadata.Builder}. */
    public static Builder builder() {
        return new Builder();
    }

    /** @return an empty {@code FieldMetadata}. */
    public static FieldMetadata empty() {
        return builder().build();
    }

    /** @return the key-value pairs in this {@code FieldMetadata}. The map is unmodifiable. */
    public Map<String, Object> getEntries() {
        return metadata;
    }

    /** @return true if this contains a mapping for the given key. */
    public boolean contains(String key) {
        return metadata.containsKey(key);
    }

    /** @return the value mapped to {@code key}, or null if there is no mapping. */
    public Object get(String key) {
        return metadata.get(key);
    }

    public Long getLong(String key) {
        return get(key, Long.class);
    }

    public Double getDouble(String key) {
        return get(key, Double.class);
    }

    public Boolean getBoolean(String key) {
        return get(key, Boolean.class);
    }

    public String getString(String key) {
        return get(key, String.class);
    }

    public MetadataColumnSpec getMetadataColumnSpec(String key) {
        return get(key, MetadataColumnSpec.class);
    }

    public FieldMetadata getMetadata(String key) {
        return get(key, FieldMetadata.class);
    }

    public Long[] getLongArray(String key) {
        return get(key, Long[].class);
    }

    public Double[] getDoubleArray(String key) {
        return get(key, Double[].class);
    }

    public Boolean[] getBooleanArray(String key) {
        return get(key, Boolean[].class);
    }

    public String[] getStringArray(String key) {
        return get(key, String[].class);
    }

    public FieldMetadata[] getMetadataArray(String key) {
        return get(key, FieldMetadata[].class);
    }

    /** @return the value at {@code key} cast to {@code type}, or null if there is no mapping. */
    private <T> T get(String key, Class<T> type) {
        Object value = get(key);
        if (null == value) {
            return null;
        }
        Preconditions.checkArgument(
                value.getClass().isAssignableFrom(type),
                "Expected '%s' to be of type '%s' but was '%s'",
                value,
                type,
                value.getClass());
        return type.cast(value);
    }

    /** Are the metadata same, ignoring the specified keys? */
    public boolean equalsIgnoreKeys(FieldMetadata other, Set<String> keys) {
        Preconditions.checkArgument(keys != null, "keys must not be null");
        if (this == other) {
            return true;
        }
        if (other == null) {
            return false;
        }

        Map<String, Object> filtered = filterKeys(this.metadata, keys);
        Map<String, Object> otherFiltered = filterKeys(other.metadata, keys);
        return entriesDeepEqual(filtered, otherFiltered);
    }

    private static Map<String, Object> filterKeys(Map<String, Object> source, Set<String> keys) {
        Map<String, Object> filtered = new HashMap<>();
        for (Map.Entry<String, Object> entry : source.entrySet()) {
            if (!keys.contains(entry.getKey())) {
                filtered.put(entry.getKey(), entry.getValue());
            }
        }
        return filtered;
    }

    private static boolean entriesDeepEqual(Map<String, Object> left, Map<String, Object> right) {
        if (left.size() != right.size()) {
            return false;
        }
        for (Map.Entry<String, Object> entry : left.entrySet()) {
            if (!Objects.deepEquals(entry.getValue(), right.get(entry.getKey()))) {
                return false;
            }
        }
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
        return entriesDeepEqual(this.metadata, ((FieldMetadata) o).metadata);
    }

    @Override
    public int hashCode() {
        int hash = 0;
        for (Map.Entry<String, Object> entry : metadata.entrySet()) {
            int keyHash = entry.getKey() == null ? 0 : entry.getKey().hashCode();
            Object value = entry.getValue();
            if (value != null && value.getClass().isArray()) {
                hash += keyHash ^ Arrays.hashCode((Object[]) value);
            } else {
                hash += keyHash ^ (value == null ? 0 : value.hashCode());
            }
        }
        return hash;
    }

    @Override
    public String toString() {
        return metadata.entrySet().stream()
                .map(
                        entry -> {
                            String key = entry.getKey();
                            Object value = entry.getValue();
                            if (value == null) {
                                return key + "=null";
                            }
                            String valueStr =
                                    value.getClass().isArray()
                                            ? Arrays.toString((Object[]) value)
                                            : value.toString();
                            return key + "=" + valueStr;
                        })
                .collect(Collectors.joining(", ", "{", "}"));
    }

    // == Builder ===============================================================

    /** Builder for {@link FieldMetadata}. */
    public static final class Builder {
        private final Map<String, Object> metadata = new LinkedHashMap<>();

        Builder() {}

        public Builder putNull(String key) {
            metadata.put(key, null);
            return this;
        }

        public Builder putLong(String key, long value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putDouble(String key, double value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putBoolean(String key, boolean value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putString(String key, String value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putMetadataColumnSpec(String key, MetadataColumnSpec value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putFieldMetadata(String key, FieldMetadata value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putLongArray(String key, Long[] value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putDoubleArray(String key, Double[] value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putBooleanArray(String key, Boolean[] value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putStringArray(String key, String[] value) {
            metadata.put(key, value);
            return this;
        }

        public Builder putFieldMetadataArray(String key, FieldMetadata[] value) {
            metadata.put(key, value);
            return this;
        }

        /**
         * Copy all entries from {@code meta} into this builder, overwriting any matching keys.
         */
        public Builder fromMetadata(FieldMetadata meta) {
            metadata.putAll(meta.metadata);
            return this;
        }

        public Builder remove(String key) {
            metadata.remove(key);
            return this;
        }

        /** @return the nested metadata stored at {@code key}, or null if there is no mapping. */
        public FieldMetadata getMetadata(String key) {
            Object value = metadata.get(key);
            if (null == value) {
                return null;
            }
            if (value instanceof FieldMetadata) {
                return (FieldMetadata) value;
            }
            throw new io.delta.kernel.exceptions.KernelException(
                    String.format(
                            "Expected '%s' to be of type 'FieldMetadata' but was '%s'",
                            value, value.getClass().getName()));
        }

        /** @return a new {@link FieldMetadata} with the mappings added to this builder. */
        public FieldMetadata build() {
            return new FieldMetadata(new LinkedHashMap<>(metadata));
        }
    }

    // == Test-only convenience =================================================
    // Used by StructFieldTest to make constructing a FieldMetadata with a known map easy.
    // Not intended as a public API -- prefer Builder for user code.
    static FieldMetadata ofEntries(Map<String, Object> entries) {
        Builder b = builder();
        for (Map.Entry<String, Object> e : entries.entrySet()) {
            Object v = e.getValue();
            if (v == null) {
                b.putNull(e.getKey());
            } else if (v instanceof Long) {
                b.putLong(e.getKey(), (Long) v);
            } else if (v instanceof Double) {
                b.putDouble(e.getKey(), (Double) v);
            } else if (v instanceof Boolean) {
                b.putBoolean(e.getKey(), (Boolean) v);
            } else if (v instanceof String) {
                b.putString(e.getKey(), (String) v);
            } else if (v instanceof MetadataColumnSpec) {
                b.putMetadataColumnSpec(e.getKey(), (MetadataColumnSpec) v);
            } else if (v instanceof FieldMetadata) {
                b.putFieldMetadata(e.getKey(), (FieldMetadata) v);
            } else {
                throw new IllegalArgumentException(
                        "Unsupported test metadata value type: " + v.getClass());
            }
        }
        return b.build();
    }
}
