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

package io.delta.kernel.internal.jvm.types;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.types.VariantType;

/**
 * Internal helper that maps a Java kernel {@link kerneljvm.io.delta.kernel.types.DataType}
 * to its public-FQCN standalone counterpart.
 *
 * <p>The standalone types own their fields, so this is only needed on the way in from the JVM
 * backend -- {@code StructField.fromJavaKernelType} dispatches here to convert a field's kernel
 * type, which transitively covers array elements, map keys/values, and nested structs. Adding a
 * new kernel type without updating {@link #fromJavaKernelType} results in an
 * {@link UnsupportedOperationException}.
 */
public final class DropinTypeWrappers {

    private DropinTypeWrappers() {}

    /**
     * Convert a Java kernel {@code DataType} to the matching public-FQCN standalone type.
     *
     * <p>Covers the full kernel type hierarchy: atomic primitives, {@code DecimalType},
     * {@code ArrayType}, {@code MapType}, and {@code StructType}. Adding a new kernel type
     * without updating this dispatcher results in an {@link UnsupportedOperationException}.
     */
    public static DataType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.DataType javaKernelType) {
        if (javaKernelType == null) {
            return null;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.BooleanType) {
            return BooleanType.BOOLEAN;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.ByteType) {
            return ByteType.BYTE;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.ShortType) {
            return ShortType.SHORT;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.IntegerType) {
            return IntegerType.INTEGER;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.LongType) {
            return LongType.LONG;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.FloatType) {
            return FloatType.FLOAT;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.DoubleType) {
            return DoubleType.DOUBLE;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.DateType) {
            return DateType.DATE;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.TimestampType) {
            return TimestampType.TIMESTAMP;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.TimestampNTZType) {
            return TimestampNTZType.TIMESTAMP_NTZ;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.BinaryType) {
            return BinaryType.BINARY;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.VariantType) {
            return VariantType.VARIANT;
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.GeographyType) {
            return GeographyType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.GeographyType) javaKernelType);
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.GeometryType) {
            return GeometryType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.GeometryType) javaKernelType);
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.StringType) {
            return StringType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.StringType) javaKernelType);
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.DecimalType) {
            return DecimalType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.DecimalType) javaKernelType);
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.ArrayType) {
            return ArrayType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.ArrayType) javaKernelType);
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.MapType) {
            return MapType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.MapType) javaKernelType);
        }
        if (javaKernelType instanceof kerneljvm.io.delta.kernel.types.StructType) {
            return StructType.fromJavaKernelType(
                    (kerneljvm.io.delta.kernel.types.StructType) javaKernelType);
        }
        throw new UnsupportedOperationException(
                "No standalone type available for kernel type: "
                        + javaKernelType.getClass().getName());
    }
}
