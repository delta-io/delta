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

/**
 * Base class for all data types.
 */
public abstract class DataType {

    /** Returns true if the type value can be interpreted as raw bytes. */
    public static boolean isTypeValueBinaryLike(DataType type) {
        return type instanceof BinaryType
                || type instanceof GeometryType
                || type instanceof GeographyType;
    }

    public abstract kerneljvm.io.delta.kernel.types.DataType toJavaKernelType();

    // == Contract ==============================================================

    /**
     * Are the data types same? The metadata, collations or column names could be different.
     *
     * <p>Should be used for schema comparisons during schema evolution.
     */
    public boolean equivalent(DataType dataType) {
        return equals(dataType);
    }

    /**
     * Checks whether the given {@code dataType} is compatible with this type when writing data.
     * Collation differences are ignored.
     *
     * <p>Intended for the write path only, to validate that an input type matches the expected
     * schema before data is written.
     */
    public boolean isWriteCompatible(DataType dataType) {
        return equals(dataType);
    }

    /**
     * Returns true iff this is a nested data type (it is logically parameterized by other
     * types), e.g. {@link StructType}, {@link ArrayType}, {@link MapType}.
     */
    public abstract boolean isNested();

    @Override
    public abstract int hashCode();

    @Override
    public abstract boolean equals(Object obj);

    @Override
    public abstract String toString();
}
