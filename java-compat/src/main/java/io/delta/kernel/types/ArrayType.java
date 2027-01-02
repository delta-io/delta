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

/** Represents the {@code array} data type. */
public final class ArrayType extends DataType {

    public static final String ARRAY_ELEMENT_NAME = "element";

    private final StructField elementField;

    public ArrayType(DataType elementType, boolean containsNull) {
        this.elementField = new StructField(ARRAY_ELEMENT_NAME, elementType, containsNull);
    }

    public ArrayType(StructField elementField) {
        this.elementField = elementField;
    }

    public static ArrayType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.ArrayType javaKernelType) {
        return javaKernelType == null
                ? null
                : new ArrayType(StructField.fromJavaKernelType(javaKernelType.getElementField()));
    }

    @Override
    public kerneljvm.io.delta.kernel.types.ArrayType toJavaKernelType() {
        return new kerneljvm.io.delta.kernel.types.ArrayType(
                elementField == null ? null : elementField.toJavaKernelType());
    }

    public StructField getElementField() {
        return elementField;
    }

    public DataType getElementType() {
        return elementField.getDataType();
    }

    public boolean containsNull() {
        return elementField.isNullable();
    }

    @Override
    public boolean equivalent(DataType dataType) {
        return dataType instanceof ArrayType
                && ((ArrayType) dataType).getElementType().equivalent(getElementType());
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
        ArrayType arrayType = (ArrayType) dataType;
        return (elementField == null && arrayType.elementField == null)
                || (elementField != null && elementField.isWriteCompatible(arrayType.elementField));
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
        ArrayType arrayType = (ArrayType) o;
        return Objects.equals(elementField, arrayType.elementField);
    }

    @Override
    public int hashCode() {
        return Objects.hash(elementField);
    }

    @Override
    public String toString() {
        return "array[" + getElementType() + "]";
    }
}
