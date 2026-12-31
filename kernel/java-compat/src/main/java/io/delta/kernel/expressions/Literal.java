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

import static io.delta.kernel.internal.util.Preconditions.checkArgument;

import io.delta.kernel.types.*;
import java.math.BigDecimal;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Standalone port of {@code io.delta.kernel.expressions.Literal}.
 *
 * <p>A literal value.
 *
 * <p>Definition:
 *
 * <ul>
 *   <li>Represents literal of primitive types as defined in the protocol <a
 *       href="https://github.com/delta-io/delta/blob/master/PROTOCOL.md#primitive-types">Delta
 *       Transaction Log Protocol: Primitive Types</a>
 *   <li>Use {@link #getValue()} to fetch the literal value. Returned value type depends on the type
 *       of the literal data type. See the {@link #getValue()} for further details.
 * </ul>
 */
public final class Literal implements Expression {
    /**
     * Create a {@code boolean} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link BooleanType}
     */
    public static Literal ofBoolean(boolean value) {
        return new Literal(value, BooleanType.BOOLEAN);
    }

    /**
     * Create a {@code byte} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link ByteType}
     */
    public static Literal ofByte(byte value) {
        return new Literal(value, ByteType.BYTE);
    }

    /**
     * Create a {@code short} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link ShortType}
     */
    public static Literal ofShort(short value) {
        return new Literal(value, ShortType.SHORT);
    }

    /**
     * Create a {@code integer} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link IntegerType}
     */
    public static Literal ofInt(int value) {
        return new Literal(value, IntegerType.INTEGER);
    }

    /**
     * Create a {@code long} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link LongType}
     */
    public static Literal ofLong(long value) {
        return new Literal(value, LongType.LONG);
    }

    /**
     * Create a {@code float} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link FloatType}
     */
    public static Literal ofFloat(float value) {
        return new Literal(value, FloatType.FLOAT);
    }

    /**
     * Create a {@code double} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link DoubleType}
     */
    public static Literal ofDouble(double value) {
        return new Literal(value, DoubleType.DOUBLE);
    }

    /**
     * Create a {@code string} type literal expression.
     *
     * @param value literal value
     * @return a {@link Literal} of type {@link StringType}
     */
    public static Literal ofString(String value) {
        return new Literal(value, StringType.STRING);
    }

    /**
     * Create a {@code string} type literal expression with collated {@link StringType}.
     *
     * @param value literal value
     * @param collationIdentifier collation identifier for the string literal
     * @return a {@link Literal} of type {@link StringType} with the given collation
     */
    public static Literal ofString(String value, CollationIdentifier collationIdentifier) {
        return new Literal(value, new StringType(collationIdentifier));
    }

    /**
     * Create a {@code binary} type literal expression.
     *
     * @param value binary literal value as an array of bytes
     * @return a {@link Literal} of type {@link BinaryType}
     */
    public static Literal ofBinary(byte[] value) {
        return new Literal(value, BinaryType.BINARY);
    }

    /**
     * Create a {@code date} type literal expression.
     *
     * @param daysSinceEpochUTC number of days since the epoch in UTC timezone.
     * @return a {@link Literal} of type {@link DateType}
     */
    public static Literal ofDate(int daysSinceEpochUTC) {
        return new Literal(daysSinceEpochUTC, DateType.DATE);
    }

    /**
     * Create a {@code timestamp} type literal expression.
     *
     * @param microsSinceEpochUTC microseconds since epoch time in UTC timezone.
     * @return a {@link Literal} with data type {@link TimestampType}
     */
    public static Literal ofTimestamp(long microsSinceEpochUTC) {
        return new Literal(microsSinceEpochUTC, TimestampType.TIMESTAMP);
    }

    /**
     * Create a {@code timestamp_ntz} type literal expression.
     *
     * @param microSecondsEpoch Microseconds since epoch with no timezone.
     * @return a {@link Literal} with data type {@link TimestampNTZType}
     */
    public static Literal ofTimestampNtz(long microSecondsEpoch) {
        return new Literal(microSecondsEpoch, TimestampNTZType.TIMESTAMP_NTZ);
    }

    /**
     * Create a {@code decimal} type literal expression.
     *
     * @param value decimal literal value
     * @param precision precision of the decimal literal
     * @param scale scale of the decimal literal
     * @return a {@link Literal} with data type {@link DecimalType} with given {@code precision} and
     *     {@code scale}.
     */
    public static Literal ofDecimal(BigDecimal value, int precision, int scale) {
        // throws an error if rounding is required to set the specified scale
        BigDecimal valueToStore = value.setScale(scale);
        // Java's BigDecimal.precision() returns the count of significant digits in the
        // unscaled value, which can be less than scale (e.g. BigDecimal.valueOf(0, 18) has
        // precision=1, scale=18). Ensure the SQL precision is at least scale so that
        // DecimalType(precision, scale) is always valid.
        int adjustedPrecision = Math.max(precision, scale);
        checkArgument(
                valueToStore.precision() <= adjustedPrecision,
                "Decimal precision=%s for decimal %s exceeds max precision %s",
                valueToStore.precision(),
                valueToStore,
                adjustedPrecision);
        return new Literal(valueToStore, new DecimalType(adjustedPrecision, scale));
    }

    /**
     * Create a geospatial Well-Known Text (WKT) literal with the given data type. This factory only
     * enforces the type contract (GeometryType or GeographyType). Callers are responsible for WKT
     * content validation, as different engines may support different geometry types beyond POINT.
     *
     * @param wkt WKT string value
     * @param dataType must be GeometryType or GeographyType
     * @return a Literal with the given geospatial type and String value
     */
    public static Literal ofGeospatialWKT(String wkt, DataType dataType) {
        Objects.requireNonNull(
                wkt, "WKT string cannot be null; use Literal.ofNull()" + " for null values");
        checkArgument(
                dataType instanceof GeometryType || dataType instanceof GeographyType,
                "dataType must be GeometryType or GeographyType, got: %s",
                dataType);
        return new Literal(wkt, dataType);
    }

    /**
     * Create {@code null} value literal.
     *
     * @param dataType {@link DataType} of the null literal.
     * @return a null {@link Literal} with the given data type
     */
    public static Literal ofNull(DataType dataType) {
        return new Literal(null, dataType);
    }

    private final Object value;
    private final DataType dataType;

    private Literal(Object value, DataType dataType) {
        if (dataType instanceof ArrayType
                || dataType instanceof MapType
                || dataType instanceof StructType) {
            throw new IllegalArgumentException(dataType + " is an invalid data type for Literal.");
        }
        this.value = value;
        this.dataType = dataType;
    }

    /**
     * Get the literal value. If the value is null a {@code null} is returned. For non-null literal
     * the returned value is one of the following types based on the literal data type.
     *
     * <ul>
     *   <li>BOOLEAN: {@link Boolean}
     *   <li>BYTE: {@link Byte}
     *   <li>SHORT: {@link Short}
     *   <li>INTEGER: {@link Integer}
     *   <li>LONG: {@link Long}
     *   <li>FLOAT: {@link Float}
     *   <li>DOUBLE: {@link Double}
     *   <li>DATE: {@link Integer} represents the number of days since epoch in UTC
     *   <li>TIMESTAMP: {@link Long} represents the microseconds since epoch in UTC
     *   <li>TIMESTAMP_NTZ: {@link Long} represents the microseconds since epoch with no timezone
     *   <li>DECIMAL: {@link BigDecimal}.Use {@link #getDataType()} to find the precision and scale
     *   <li>GEOMETRY: {@link String} WKT (Well-Known Text) representation
     *   <li>GEOGRAPHY: {@link String} WKT (Well-Known Text) representation
     * </ul>
     *
     * @return Literal value.
     */
    public Object getValue() {
        return value;
    }

    /**
     * Get the datatype of the literal object. Datatype lets the caller interpret the value of the
     * literal object returned by {@link #getValue()}
     *
     * @return Datatype of the literal object.
     */
    public DataType getDataType() {
        return dataType;
    }

    @Override
    public String toString() {
        return String.valueOf(value);
    }

    @Override
    public List<Expression> getChildren() {
        return Collections.emptyList();
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        Literal other = (Literal) o;
        return Objects.equals(dataType, other.dataType) && Objects.equals(value, other.value);
    }

    @Override
    public int hashCode() {
        // The reference kernel Literal overrides equals() with value-based semantics but does
        // NOT override hashCode(), violating the equals/hashCode contract (equal Literals can
        // hash differently, breaking HashSet / HashMap usage). Synthesize a value-consistent
        // hash from the same fields equals() compares (`value` and `dataType`) so equal
        // literals always hash the same.
        //
        // Special case for binary: `value` is a byte[]; Objects.hashCode would use array
        // IDENTITY hash, not content. Two Literal.ofBinary(new byte[]{1,2,3}) compare equal
        // (content equality) but would get different hashes, re-introducing the contract
        // violation. Use Arrays.hashCode(byte[]) so equal-by-content binary literals hash the
        // same.
        int valueHash =
                (value instanceof byte[])
                        ? Arrays.hashCode((byte[]) value)
                        : Objects.hashCode(value);
        return valueHash * 31 + Objects.hashCode(dataType);
    }
}
