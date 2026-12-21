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

package io.delta.kernel.data;

import io.delta.kernel.types.DataType;

import java.math.BigDecimal;

/**
 * Drop-in interface for {@code io.delta.kernel.data.ColumnVector}.
 *
 * <p>Declared standalone (no {@code extends shaded...ColumnVector}) so the public FQCN is
 * owned by this wrapper layer. Surface follows the kernel: required methods
 * ({@link #getDataType}, {@link #getSize}, {@link #close}, {@link #isNullAt}) plus typed
 * accessor defaults that throw {@link UnsupportedOperationException} unless overridden.
 */
public interface ColumnVector extends AutoCloseable {

    /** @return the data type of this column vector. */
    DataType getDataType();

    /** @return number of elements in the vector. */
    int getSize();

    /** Cleans up memory for this column vector. The column vector is not usable after this. */
    @Override
    void close();

    /** @return whether the value at {@code rowId} is NULL. */
    boolean isNullAt(int rowId);

    default boolean getBoolean(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default byte getByte(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default short getShort(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default int getInt(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default long getLong(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default float getFloat(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default double getDouble(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default byte[] getBinary(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default String getString(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default BigDecimal getDecimal(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default MapValue getMap(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    default ArrayValue getArray(int rowId) {
        throw new UnsupportedOperationException("Invalid value request for data type");
    }

    /**
     * Get the child vector at the given ordinal. Applies only to {@code struct} columns.
     */
    default ColumnVector getChild(int ordinal) {
        throw new UnsupportedOperationException(
                "Child vectors are not available for vector of type " + getDataType());
    }
}
