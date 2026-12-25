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

/**
 * The data type representing {@code java.math.BigDecimal} values with fixed precision (the
 * maximum number of digits) and scale (the number of digits right of the decimal point).
 *
 * <p>Precision and scale can each be up to 38, and scale must not exceed precision. The default
 * precision and scale is (10, 0).
 */
public final class DecimalType extends DataType {

    /** Default decimal type with precision 10 and scale 0. */
    public static final DecimalType USER_DEFAULT = new DecimalType(10, 0);

    private final int precision;
    private final int scale;

    /** Construct a decimal type with the given precision and scale. */
    public DecimalType(int precision, int scale) {
        if (precision < 0 || precision > 38 || scale < 0 || scale > 38 || scale > precision) {
            throw new IllegalArgumentException(
                    String.format(
                            "Invalid precision and scale combo (%d, %d). They should be in the "
                                    + "range [0, 38] and scale can not be more than the precision.",
                            precision, scale));
        }
        this.precision = precision;
        this.scale = scale;
    }

    public static DecimalType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.DecimalType javaKernelType) {
        return javaKernelType == null
                ? null
                : new DecimalType(javaKernelType.getPrecision(), javaKernelType.getScale());
    }

    @Override
    public kerneljvm.io.delta.kernel.types.DecimalType toJavaKernelType() {
        return new kerneljvm.io.delta.kernel.types.DecimalType(precision, scale);
    }

    /** @return the maximum number of digits of the decimal */
    public int getPrecision() {
        return precision;
    }

    /** @return the number of digits on the right side of the decimal point (dot) */
    public int getScale() {
        return scale;
    }

    @Override
    public boolean isNested() {
        return false;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        DecimalType that = (DecimalType) o;
        return precision == that.precision && scale == that.scale;
    }

    @Override
    public int hashCode() {
        return Objects.hash(precision, scale);
    }

    @Override
    public String toString() {
        return String.format("Decimal(%d, %d)", precision, scale);
    }
}
