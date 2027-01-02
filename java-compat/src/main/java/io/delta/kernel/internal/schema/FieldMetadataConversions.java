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

package io.delta.kernel.internal.schema;

import io.delta.kernel.types.FieldMetadata;

import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;

/** Converts schema-visitor metadata maps to kernel {@link FieldMetadata}. */
public final class FieldMetadataConversions {

    private FieldMetadataConversions() {}

    /** Convert Java metadata containers into the kernel's scalar/JSON value model. */
    public static Map<String, Object> toVisitorMetadata(FieldMetadata metadata) {
        Map<String, Object> result = new LinkedHashMap<>();
        metadata.getEntries().forEach((key, value) -> result.put(key, toVisitorValue(value)));
        return result;
    }

    private static Object toVisitorValue(Object value) {
        if (value instanceof FieldMetadata nested) return toVisitorMetadata(nested);
        if (value instanceof Object[] values) {
            List<Object> result = new ArrayList<>(values.length);
            for (Object element : values) {
                result.add(toVisitorValue(element));
            }
            return result;
        }
        return value;
    }

    public static FieldMetadata fromVisitorMetadata(Map<String, Object> metadata) {
        if (metadata == null || metadata.isEmpty()) {
            return FieldMetadata.empty();
        }
        FieldMetadata.Builder builder = FieldMetadata.builder();
        metadata.forEach((key, value) -> putMetadataValue(builder, key, value));
        return builder.build();
    }

    private static void putMetadataValue(
            FieldMetadata.Builder builder, String key, Object value) {
        if (value == null) {
            builder.putNull(key);
        } else if (value instanceof Long longValue) {
            builder.putLong(key, longValue);
        } else if (value instanceof Double doubleValue) {
            builder.putDouble(key, doubleValue);
        } else if (value instanceof Boolean booleanValue) {
            builder.putBoolean(key, booleanValue);
        } else if (value instanceof String stringValue) {
            builder.putString(key, stringValue);
        } else if (value instanceof Map<?, ?> mapValue) {
            builder.putFieldMetadata(key, fromVisitorMetadata(toStringKeyedMap(key, mapValue)));
        } else if (value instanceof List<?> listValue) {
            putMetadataArray(builder, key, listValue);
        } else {
            throw new IllegalArgumentException(
                "Unsupported metadata value type for key '" + key + "': "
                    + value.getClass().getName()
                    + ". Extend FieldMetadataConversions.fromVisitorMetadata if this "
                    + "type should be supported.");
        }
    }

    private static Map<String, Object> toStringKeyedMap(String key, Map<?, ?> map) {
        Map<String, Object> entries = new LinkedHashMap<>(map.size());
        map.forEach((nestedKey, value) -> {
            if (!(nestedKey instanceof String stringKey)) {
                throw new IllegalArgumentException(
                    "Non-string metadata key nested under '" + key + "': " + nestedKey);
            }
            entries.put(stringKey, value);
        });
        return entries;
    }

    private static void putMetadataArray(
            FieldMetadata.Builder builder, String key, List<?> values) {
        if (values.isEmpty()) {
            builder.putLongArray(key, new Long[0]);
            return;
        }
        Class<?> elementType = elementType(key, values);
        if (elementType == Map.class) {
            builder.putFieldMetadataArray(key, values.stream()
                .map(value -> fromVisitorMetadata(toStringKeyedMap(key, (Map<?, ?>) value)))
                .toArray(FieldMetadata[]::new));
        } else if (elementType == Long.class) {
            builder.putLongArray(key, values.toArray(new Long[0]));
        } else if (elementType == Double.class) {
            builder.putDoubleArray(key, values.toArray(new Double[0]));
        } else if (elementType == Boolean.class) {
            builder.putBooleanArray(key, values.toArray(new Boolean[0]));
        } else if (elementType == String.class) {
            builder.putStringArray(key, values.toArray(new String[0]));
        } else {
            throw new AssertionError("elementType returned an undispatched type: " + elementType);
        }
    }

    private static Class<?> elementType(String key, List<?> values) {
        Class<?> candidate = arrayElementTypeOrNull(values.get(0));
        if (candidate != null) {
            for (Object value : values) {
                if (arrayElementTypeOrNull(value) != candidate) {
                    candidate = null;
                    break;
                }
            }
        }
        if (candidate == null) {
            throw new IllegalArgumentException(
                "Unsupported metadata array for key '" + key + "': FieldMetadata represents only "
                    + "an array whose elements all share one type (object, long, double, boolean "
                    + "or string), with no nulls. Elements: " + values);
        }
        return candidate;
    }

    private static Class<?> arrayElementTypeOrNull(Object value) {
        if (value instanceof Map) {
            return Map.class;
        }
        if (value instanceof Long
                || value instanceof Double
                || value instanceof Boolean
                || value instanceof String) {
            return value.getClass();
        }
        return null;
    }
}
