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

import org.junit.jupiter.api.Test;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Covers the atomic primitive wrappers ({@link BooleanType} .. {@link VariantType}, plus
 * {@link StringType}) and the {@link BasePrimitiveType} static helpers.
 *
 * <p>Most of the 16 primitives share the same shape (singleton {@code INSTANCE}, delegates to a
 * shaded kernel singleton), so one parameterized-style test suffices instead of near-identical
 * classes. The exceptions are {@link IntervalYearMonthType}, {@link IntervalDayTimeType}, and
 * {@link VoidType}: they are registered singletons but have no shaded JVM-kernel counterpart, so
 * their {@code toJavaKernelType()} throws (covered in their own test classes) and they are
 * excluded from {@link #singletonsDelegateToShadedKernelSingletons}.
 */
@BackendParameterized
public class PrimitiveTypesTest {

    @Test
    void singletonsDelegateToShadedKernelSingletons() {
        assertSame(
                kerneljvm.io.delta.kernel.types.BooleanType.BOOLEAN,
                BooleanType.BOOLEAN.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.ByteType.BYTE, ByteType.BYTE.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.ShortType.SHORT,
                ShortType.SHORT.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.IntegerType.INTEGER,
                IntegerType.INTEGER.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.LongType.LONG, LongType.LONG.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.FloatType.FLOAT,
                FloatType.FLOAT.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.DoubleType.DOUBLE,
                DoubleType.DOUBLE.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.DateType.DATE, DateType.DATE.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.TimestampType.TIMESTAMP,
                TimestampType.TIMESTAMP.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.TimestampNTZType.TIMESTAMP_NTZ,
                TimestampNTZType.TIMESTAMP_NTZ.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.BinaryType.BINARY,
                BinaryType.BINARY.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.StringType.STRING,
                StringType.STRING.toJavaKernelType());
        assertSame(
                kerneljvm.io.delta.kernel.types.VariantType.VARIANT,
                VariantType.VARIANT.toJavaKernelType());
    }

    @Test
    void primitivesAreNotNested() {
        for (DataType t : BasePrimitiveType.getAllPrimitiveTypes()) {
            assertFalse(t.isNested(), "primitive should not be nested: " + t);
        }
    }

    @Test
    void equalityIsDelegateBacked() {
        // Same instance -> equal, same hash.
        assertEquals(IntegerType.INTEGER, IntegerType.INTEGER);
        assertEquals(IntegerType.INTEGER.hashCode(), IntegerType.INTEGER.hashCode());

        // Different primitive types -> not equal.
        assertFalse(IntegerType.INTEGER.equals(LongType.LONG));
    }

    @Test
    void toStringMatchesDelegate() {
        assertEquals("integer", IntegerType.INTEGER.toString());
        assertEquals("boolean", BooleanType.BOOLEAN.toString());
        assertEquals("timestamp_ntz", TimestampNTZType.TIMESTAMP_NTZ.toString());
    }

    @Test
    void createPrimitiveReturnsMatchingWrapper() {
        assertSame(IntegerType.INTEGER, BasePrimitiveType.createPrimitive("integer"));
        assertSame(BooleanType.BOOLEAN, BasePrimitiveType.createPrimitive("boolean"));
        assertSame(
                TimestampNTZType.TIMESTAMP_NTZ, BasePrimitiveType.createPrimitive("timestamp_ntz"));
    }

    @Test
    void isPrimitiveTypeMatchesKernel() {
        assertTrue(BasePrimitiveType.isPrimitiveType("integer"));
        assertTrue(BasePrimitiveType.isPrimitiveType("string"));
        assertFalse(BasePrimitiveType.isPrimitiveType("nope"));
    }

    @Test
    void getAllPrimitiveTypesCoversEveryAtomic() {
        List<DataType> all = BasePrimitiveType.getAllPrimitiveTypes();
        assertEquals(16, all.size(), "expected 16 primitive types, got " + all);
        assertTrue(all.contains(IntegerType.INTEGER));
        assertTrue(all.contains(StringType.STRING));
        assertTrue(all.contains(VariantType.VARIANT));
        assertTrue(all.contains(IntervalYearMonthType.INTERVAL_YEAR_MONTH));
        assertTrue(all.contains(IntervalDayTimeType.INTERVAL_DAY_TIME));
        assertTrue(all.contains(VoidType.VOID));
        // No wrapper should be null -- createPrimitive should have resolved each one.
        for (DataType t : all) {
            assertNotNull(t);
        }
    }

    @Test
    void isWriteCompatibleAndEquivalentDelegateToKernel() {
        assertTrue(IntegerType.INTEGER.equivalent(IntegerType.INTEGER));
        assertTrue(IntegerType.INTEGER.isWriteCompatible(IntegerType.INTEGER));
        assertFalse(IntegerType.INTEGER.equivalent(LongType.LONG));
    }
}
