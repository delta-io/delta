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

import io.delta.kernel.util.JnrOnly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests for {@link KernelNullTypeTag}. The tag values are an FFI contract (Rust's
 * {@code NullTypeTag}), so these assertions pin the numbers, not just the mapping.
 */
@JnrOnly
class KernelNullTypeTagTest {

    @Test
    void toDataType_primitiveTagsMatchTheirSingletons() {
        assertEquals(BooleanType.BOOLEAN, KernelNullTypeTag.toDataType(0, 0, 0));
        assertEquals(ByteType.BYTE, KernelNullTypeTag.toDataType(1, 0, 0));
        assertEquals(ShortType.SHORT, KernelNullTypeTag.toDataType(2, 0, 0));
        assertEquals(IntegerType.INTEGER, KernelNullTypeTag.toDataType(3, 0, 0));
        assertEquals(LongType.LONG, KernelNullTypeTag.toDataType(4, 0, 0));
        assertEquals(FloatType.FLOAT, KernelNullTypeTag.toDataType(5, 0, 0));
        assertEquals(DoubleType.DOUBLE, KernelNullTypeTag.toDataType(6, 0, 0));
        assertEquals(StringType.STRING, KernelNullTypeTag.toDataType(7, 0, 0));
        assertEquals(BinaryType.BINARY, KernelNullTypeTag.toDataType(8, 0, 0));
        assertEquals(DateType.DATE, KernelNullTypeTag.toDataType(9, 0, 0));
        assertEquals(TimestampType.TIMESTAMP, KernelNullTypeTag.toDataType(10, 0, 0));
        assertEquals(TimestampNTZType.TIMESTAMP_NTZ, KernelNullTypeTag.toDataType(11, 0, 0));
    }

    @Test
    void toDataType_decimalCarriesPrecisionAndScale() {
        assertEquals(new DecimalType(38, 10), KernelNullTypeTag.toDataType(12, 38, 10));
    }

    @Test
    void toDataType_decimalTagIsTwelveNotBinary() {
        // Guards against confusing this encoding with SchemaListBuilder's KIND_* codes, where
        // 12 is BINARY and 3 is DECIMAL.
        assertTrue(KernelNullTypeTag.toDataType(12, 10, 2) instanceof DecimalType);
        assertEquals(IntegerType.INTEGER, KernelNullTypeTag.toDataType(3, 0, 0));
    }

    @Test
    void toDataType_intervalTagsMapToTheirSingletons() {
        assertEquals(
            IntervalYearMonthType.INTERVAL_YEAR_MONTH, KernelNullTypeTag.toDataType(13, 0, 0));
        assertEquals(
            IntervalDayTimeType.INTERVAL_DAY_TIME, KernelNullTypeTag.toDataType(14, 0, 0));
    }

    @Test
    void toDataType_nonPrimitiveSentinelThrowsUnsupported() {
        UnsupportedOperationException e = assertThrows(
            UnsupportedOperationException.class,
            () -> KernelNullTypeTag.toDataType(255, 0, 0));
        assertTrue(e.getMessage().contains("schema visitor"), e.getMessage());
    }

    @ParameterizedTest
    @ValueSource(ints = {15, 16, 100, 254})
    void toDataType_unknownTagIsAProtocolBreach(int tag) {
        IllegalStateException e = assertThrows(
            IllegalStateException.class,
            () -> KernelNullTypeTag.toDataType(tag, 0, 0));
        assertTrue(e.getMessage().contains("unknown type tag"), e.getMessage());
    }
}
