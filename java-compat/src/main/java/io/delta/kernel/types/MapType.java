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

import java.util.Objects;

/** Data type representing a {@code map} type. */
public final class MapType extends DataType {

    public static final String MAP_KEY_NAME = "key";
    public static final String MAP_VALUE_NAME = "value";

    private final StructField keyField;
    private final StructField valueField;

    public MapType(DataType keyType, DataType valueType, boolean valueContainsNull) {
        validateKeyType(keyType);
        this.keyField = new StructField(MAP_KEY_NAME, keyType, false);
        this.valueField = new StructField(MAP_VALUE_NAME, valueType, valueContainsNull);
    }

    public MapType(StructField keyField, StructField valueField) {
        validateKeyType(keyField.getDataType());
        this.keyField = keyField;
        this.valueField = valueField;
    }

    /**
     * The Delta protocol does not support collated string types as map keys: only StringType
     * with the default UTF8_BINARY collation is allowed.
     *
     * @see <a
     *     href="https://github.com/delta-io/delta/blob/master/protocol_rfcs/collated-string-type.md">
     *     Collated String Type RFC</a>
     */
    private static void validateKeyType(DataType keyType) {
        if (keyType instanceof StringType && !((StringType) keyType).isUTF8BinaryCollated()) {
            throw new IllegalArgumentException(
                    String.format(
                            "MapType does not support collated string types as keys. "
                                    + "Found key type '%s', but only StringType with default "
                                    + "UTF8_BINARY collation is allowed.",
                            keyType));
        }
    }

    public static MapType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.MapType javaKernelType) {
        if (javaKernelType == null) {
            return null;
        }
        return new MapType(
                StructField.fromJavaKernelType(javaKernelType.getKeyField()),
                StructField.fromJavaKernelType(javaKernelType.getValueField()));
    }

    @Override
    public kerneljvm.io.delta.kernel.types.MapType toJavaKernelType() {
        return new kerneljvm.io.delta.kernel.types.MapType(
                keyField == null ? null : keyField.toJavaKernelType(),
                valueField == null ? null : valueField.toJavaKernelType());
    }

    public StructField getKeyField() {
        return keyField;
    }

    public StructField getValueField() {
        return valueField;
    }

    public DataType getKeyType() {
        return getKeyField().getDataType();
    }

    public DataType getValueType() {
        return getValueField().getDataType();
    }

    public boolean isValueContainsNull() {
        return valueField.isNullable();
    }

    @Override
    public boolean equivalent(DataType dataType) {
        return dataType instanceof MapType
                && ((MapType) dataType).getKeyType().equivalent(getKeyType())
                && ((MapType) dataType).getValueType().equivalent(getValueType())
                && ((MapType) dataType).isValueContainsNull() == isValueContainsNull();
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
        MapType mapType = (MapType) dataType;
        return ((keyField == null && mapType.keyField == null)
                        || (keyField != null && keyField.isWriteCompatible(mapType.keyField)))
                && ((valueField == null && mapType.valueField == null)
                        || (valueField != null
                                && valueField.isWriteCompatible(mapType.valueField)));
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
        MapType mapType = (MapType) o;
        return Objects.equals(keyField, mapType.keyField)
                && Objects.equals(valueField, mapType.valueField);
    }

    @Override
    public int hashCode() {
        return Objects.hash(keyField, valueField);
    }

    @Override
    public String toString() {
        return String.format("map[%s, %s]", getKeyType(), getValueType());
    }
}
