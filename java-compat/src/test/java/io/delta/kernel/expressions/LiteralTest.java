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

package io.delta.kernel.expressions;

import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.CollationIdentifier;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.MapType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import org.junit.jupiter.api.Test;

import java.math.BigDecimal;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class LiteralTest {

    @Test
    void primitiveFactoriesSetValueAndDataType() {
        assertEquals(Boolean.TRUE, Literal.ofBoolean(true).getValue());
        assertSame(BooleanType.BOOLEAN, Literal.ofBoolean(true).getDataType());

        assertEquals((byte) 1, Literal.ofByte((byte) 1).getValue());
        assertEquals((short) 2, Literal.ofShort((short) 2).getValue());
        assertEquals(3, Literal.ofInt(3).getValue());
        assertEquals(4L, Literal.ofLong(4L).getValue());
        assertEquals(1.5f, Literal.ofFloat(1.5f).getValue());
        assertEquals(2.5d, Literal.ofDouble(2.5d).getValue());

        assertSame(IntegerType.INTEGER, Literal.ofInt(3).getDataType());
        assertSame(LongType.LONG, Literal.ofLong(4L).getDataType());
        assertSame(FloatType.FLOAT, Literal.ofFloat(1.5f).getDataType());
        assertSame(DoubleType.DOUBLE, Literal.ofDouble(2.5d).getDataType());
    }

    @Test
    void stringLiteralUsesDefaultCollation() {
        Literal l = Literal.ofString("hello");
        assertEquals("hello", l.getValue());
        assertEquals(StringType.STRING, l.getDataType());
    }

    @Test
    void stringLiteralWithCollationUsesIt() {
        Literal l = Literal.ofString("hello", CollationIdentifier.SPARK_UTF8_BINARY);
        assertEquals("hello", l.getValue());
        // Equal-by-collation to the default StringType.
        assertEquals(StringType.STRING, l.getDataType());
    }

    @Test
    void binaryLiteralExposesValue() {
        byte[] bytes = new byte[] {1, 2, 3};
        Literal l = Literal.ofBinary(bytes);
        assertArrayEquals(bytes, (byte[]) l.getValue());
        assertSame(BinaryType.BINARY, l.getDataType());
    }

    @Test
    void dateTimestampLiteralsStoreAsIntegers() {
        assertEquals(100, Literal.ofDate(100).getValue());
        assertSame(DateType.DATE, Literal.ofDate(100).getDataType());

        assertEquals(1_000_000L, Literal.ofTimestamp(1_000_000L).getValue());
        assertSame(TimestampType.TIMESTAMP, Literal.ofTimestamp(1_000_000L).getDataType());

        assertEquals(2_000_000L, Literal.ofTimestampNtz(2_000_000L).getValue());
        assertSame(
                TimestampNTZType.TIMESTAMP_NTZ,
                Literal.ofTimestampNtz(2_000_000L).getDataType());
    }

    @Test
    void decimalLiteralEnforcesPrecision() {
        Literal l = Literal.ofDecimal(new BigDecimal("12.34"), 5, 2);
        assertEquals(new BigDecimal("12.34"), l.getValue());
        assertEquals(new DecimalType(5, 2), l.getDataType());

        assertThrows(
                IllegalArgumentException.class,
                () -> Literal.ofDecimal(new BigDecimal("123456.78"), 5, 2));
    }

    @Test
    void nullLiteralPreservesDataType() {
        Literal l = Literal.ofNull(IntegerType.INTEGER);
        assertNull(l.getValue());
        assertSame(IntegerType.INTEGER, l.getDataType());
    }

    @Test
    void equalityAndHashMatchValueAndDataType() {
        Literal a = Literal.ofInt(5);
        Literal b = Literal.ofInt(5);
        Literal c = Literal.ofInt(6);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
    }

    @Test
    void getChildrenIsEmpty() {
        assertTrue(Literal.ofInt(1).getChildren().isEmpty());
    }

    @Test
    void toJavaKernelReturnsShadedLiteral() {
        Literal l = Literal.ofInt(42);
        kerneljvm.io.delta.kernel.expressions.Literal shaded =
                (kerneljvm.io.delta.kernel.expressions.Literal)
                        DropinExpressionWrappers.toJavaKernel(l);
        assertEquals(42, shaded.getValue());
    }

    // == Ported from the reference ExpressionsSuite for behavior parity ==========

    @Test
    void ofNullRejectsUnsupportedDataTypes() {
        IllegalArgumentException ex1 =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> Literal.ofNull(new ArrayType(IntegerType.INTEGER, true)));
        assertTrue(
                ex1.getMessage()
                        .contains("array[integer] is an invalid data type for Literal."));

        IllegalArgumentException ex2 =
                assertThrows(
                        IllegalArgumentException.class,
                        () ->
                                Literal.ofNull(
                                        new MapType(
                                                IntegerType.INTEGER, IntegerType.INTEGER, true)));
        assertTrue(
                ex2.getMessage()
                        .contains("map[integer, integer] is an invalid data type for Literal."));

        IllegalArgumentException ex3 =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> Literal.ofNull(new StructType().add("s1", BooleanType.BOOLEAN)));
        assertTrue(ex3.getMessage().matches("struct.* is an invalid data type for Literal."));
    }

    @Test
    void ofDecimalAdjustsPrecisionWhenScaleExceedsProvidedPrecision() {
        // BigDecimal.precision() counts significant digits, not SQL precision:
        // BigDecimal.valueOf(0, 18) has precision=1, scale=18. ofDecimal must adjust
        // precision up to at least scale.
        BigDecimal bd = BigDecimal.valueOf(0, 18);
        assertEquals(1, bd.precision());
        assertEquals(18, bd.scale());
        Literal lit = Literal.ofDecimal(bd, bd.precision(), bd.scale());
        DecimalType dt = (DecimalType) lit.getDataType();
        assertEquals(18, dt.getPrecision());
        assertEquals(18, dt.getScale());
    }

    @Test
    void ofDecimalUnchangedWhenPrecisionAtLeastScale() {
        BigDecimal bd = new BigDecimal("123.45");
        Literal lit = Literal.ofDecimal(bd, 10, 2);
        DecimalType dt = (DecimalType) lit.getDataType();
        assertEquals(10, dt.getPrecision());
        assertEquals(2, dt.getScale());
        assertEquals(0, ((BigDecimal) lit.getValue()).compareTo(bd));
    }

    @Test
    void ofDecimalRejectsScaleExceedingMaxPrecision() {
        BigDecimal bd = BigDecimal.valueOf(0, 39); // scale=39 > MAX_PRECISION (38)
        IllegalArgumentException ex =
                assertThrows(
                        IllegalArgumentException.class,
                        () -> Literal.ofDecimal(bd, bd.precision(), bd.scale()));
        assertTrue(ex.getMessage().contains("Invalid precision and scale combo"));
    }

    @Test
    void ofDecimalRejectsValueExceedingAdjustedPrecision() {
        // "99999.99" has 7 significant digits, so precision=5, scale=2 is too small.
        BigDecimal bd = new BigDecimal("99999.99");
        IllegalArgumentException ex =
                assertThrows(
                        IllegalArgumentException.class, () -> Literal.ofDecimal(bd, 5, 2));
        assertTrue(ex.getMessage().contains("exceeds max precision"));
    }
}
