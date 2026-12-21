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

import java.util.ArrayList;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;

/** Base class for all primitive {@link DataType}s. */
public abstract class BasePrimitiveType extends DataType {

    private final String primitiveTypeName;

    protected BasePrimitiveType(String primitiveTypeName) {
        this.primitiveTypeName = primitiveTypeName;
    }

    /**
     * Create a primitive {@link DataType} from a kernel primitive type name (e.g. "integer").
     *
     * @throws IllegalArgumentException if the name is not a known primitive type name
     */
    public static DataType createPrimitive(String primitiveTypeName) {
        DataType type = nameToPrimitiveType().get(primitiveTypeName);
        if (type == null) {
            throw new IllegalArgumentException("Unknown primitive type " + primitiveTypeName);
        }
        return type;
    }

    /** Is the given type name a primitive type? */
    public static boolean isPrimitiveType(String typeName) {
        return nameToPrimitiveType().containsKey(typeName);
    }

    /** For testing only */
    public static List<DataType> getAllPrimitiveTypes() {
        return new ArrayList<>(nameToPrimitiveType().values());
    }

    /**
     * The primitive type names recognized by Kernel, mapped to their singletons.
     *
     * <p>Built on demand rather than held in a static field: the singletons live on the
     * subclasses, so eagerly initializing the map from this class's static initializer would
     * force a load of every subclass while this class is still initializing.
     */
    private static Map<String, DataType> nameToPrimitiveType() {
        Map<String, DataType> map = new LinkedHashMap<>();
        map.put("boolean", BooleanType.BOOLEAN);
        map.put("byte", ByteType.BYTE);
        map.put("short", ShortType.SHORT);
        map.put("integer", IntegerType.INTEGER);
        map.put("long", LongType.LONG);
        map.put("float", FloatType.FLOAT);
        map.put("double", DoubleType.DOUBLE);
        map.put("date", DateType.DATE);
        map.put("timestamp", TimestampType.TIMESTAMP);
        map.put("timestamp_ntz", TimestampNTZType.TIMESTAMP_NTZ);
        map.put("binary", BinaryType.BINARY);
        map.put("string", StringType.STRING);
        map.put("variant", VariantType.VARIANT);
        map.put("interval year to month", IntervalYearMonthType.INTERVAL_YEAR_MONTH);
        map.put("interval day to second", IntervalDayTimeType.INTERVAL_DAY_TIME);
        map.put("void", VoidType.VOID);
        return Collections.unmodifiableMap(map);
    }

    @Override
    public boolean isNested() {
        return false;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        BasePrimitiveType that = (BasePrimitiveType) o;
        return primitiveTypeName.equals(that.primitiveTypeName);
    }

    @Override
    public int hashCode() {
        return Objects.hash(primitiveTypeName);
    }

    @Override
    public String toString() {
        return primitiveTypeName;
    }
}
