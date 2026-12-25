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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.IntervalDayTimeType;
import io.delta.kernel.types.IntervalYearMonthType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;

/**
 * The kernel's compact data-type encoding (Rust's {@code NullTypeTag}), used where a full schema
 * walk is unnecessary. Read here for {@code visit_clustering_columns}.
 *
 * <p>These values are part of the FFI contract and must not be renumbered. They are a different
 * encoding from {@link SchemaListBuilder}'s {@code KIND_*} schema-visitor codes: the ranges
 * overlap but disagree ({@code 12} is decimal here, binary there).
 */
final class KernelNullTypeTag {

    static final int TAG_BOOLEAN              = 0;
    static final int TAG_BYTE                 = 1;
    static final int TAG_SHORT                = 2;
    static final int TAG_INTEGER              = 3;
    static final int TAG_LONG                 = 4;
    static final int TAG_FLOAT                = 5;
    static final int TAG_DOUBLE               = 6;
    static final int TAG_STRING               = 7;
    static final int TAG_BINARY               = 8;
    static final int TAG_DATE                 = 9;
    static final int TAG_TIMESTAMP            = 10;
    static final int TAG_TIMESTAMP_NTZ        = 11;
    static final int TAG_DECIMAL              = 12;
    static final int TAG_INTERVAL_YEAR_MONTH  = 13;
    static final int TAG_INTERVAL_DAY_TIME    = 14;

    /**
     * Sentinel for a type the tag cannot describe: struct, array, map, variant, or void. The
     * kernel emits it instead of failing, leaving it to the caller to fetch full details from a
     * schema visitor.
     */
    static final int TAG_NON_PRIMITIVE        = 255;

    private KernelNullTypeTag() {
    }

    /** Map a supported primitive {@link DataType} to its FFI tag. */
    static int fromDataType(DataType dataType) {
        if (dataType instanceof BooleanType) {
            return TAG_BOOLEAN;
        } else if (dataType instanceof ByteType) {
            return TAG_BYTE;
        } else if (dataType instanceof ShortType) {
            return TAG_SHORT;
        } else if (dataType instanceof IntegerType) {
            return TAG_INTEGER;
        } else if (dataType instanceof LongType) {
            return TAG_LONG;
        } else if (dataType instanceof FloatType) {
            return TAG_FLOAT;
        } else if (dataType instanceof DoubleType) {
            return TAG_DOUBLE;
        } else if (dataType instanceof StringType) {
            return TAG_STRING;
        } else if (dataType instanceof BinaryType) {
            return TAG_BINARY;
        } else if (dataType instanceof DateType) {
            return TAG_DATE;
        } else if (dataType instanceof TimestampType) {
            return TAG_TIMESTAMP;
        } else if (dataType instanceof TimestampNTZType) {
            return TAG_TIMESTAMP_NTZ;
        } else if (dataType instanceof DecimalType) {
            return TAG_DECIMAL;
        } else if (dataType instanceof IntervalYearMonthType) {
            return TAG_INTERVAL_YEAR_MONTH;
        } else if (dataType instanceof IntervalDayTimeType) {
            return TAG_INTERVAL_DAY_TIME;
        }
        throw new UnsupportedOperationException(
            "Data type is not representable as a kernel null type tag: " + dataType);
    }

    /**
     * Map a tag to its {@link DataType}.
     *
     * @param tag one of the {@code TAG_*} values.
     * @param precision decimal precision; read only when {@code tag} is {@link #TAG_DECIMAL}.
     * @param scale decimal scale; read only when {@code tag} is {@link #TAG_DECIMAL}.
     * @throws UnsupportedOperationException for {@link #TAG_NON_PRIMITIVE}, which carries no type
     *     details in a tag. Callers that cannot handle the column then fail or degrade rather than
     *     misrepresenting its type.
     * @throws IllegalStateException if {@code tag} is not a value in the FFI contract, which
     *     means the encoding drifted between the kernel and this table.
     */
    static DataType toDataType(int tag, int precision, int scale) {
        switch (tag) {
            case TAG_BOOLEAN:       return BooleanType.BOOLEAN;
            case TAG_BYTE:          return ByteType.BYTE;
            case TAG_SHORT:         return ShortType.SHORT;
            case TAG_INTEGER:       return IntegerType.INTEGER;
            case TAG_LONG:          return LongType.LONG;
            case TAG_FLOAT:         return FloatType.FLOAT;
            case TAG_DOUBLE:        return DoubleType.DOUBLE;
            // The kernel's tag carries no collation, so a collated string column reports the
            // default UTF8_BINARY here while the JVM backend preserves the collation.
            case TAG_STRING:        return StringType.STRING;
            case TAG_BINARY:        return BinaryType.BINARY;
            case TAG_DATE:          return DateType.DATE;
            case TAG_TIMESTAMP:     return TimestampType.TIMESTAMP;
            case TAG_TIMESTAMP_NTZ: return TimestampNTZType.TIMESTAMP_NTZ;
            case TAG_DECIMAL:       return new DecimalType(precision, scale);
            case TAG_INTERVAL_YEAR_MONTH:
                return IntervalYearMonthType.INTERVAL_YEAR_MONTH;
            case TAG_INTERVAL_DAY_TIME:
                return IntervalDayTimeType.INTERVAL_DAY_TIME;
            case TAG_NON_PRIMITIVE:
                throw new UnsupportedOperationException(
                    "Complex (struct/array/map/variant) and void column types are not "
                        + "representable as a kernel type tag; use a schema visitor instead");
            default:
                throw new IllegalStateException(
                    "KernelNullTypeTag: unknown type tag " + tag);
        }
    }
}
