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

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class IntervalYearMonthTypeTest {

    @Test
    void isNotNested() {
        assertFalse(IntervalYearMonthType.INTERVAL_YEAR_MONTH.isNested());
    }

    @Test
    void isRegisteredAsAStableSingleton() {
        assertTrue(BasePrimitiveType.isPrimitiveType("interval year to month"));
        assertSame(
            IntervalYearMonthType.INTERVAL_YEAR_MONTH,
            BasePrimitiveType.createPrimitive("interval year to month"));
        assertTrue(BasePrimitiveType.getAllPrimitiveTypes()
            .contains(IntervalYearMonthType.INTERVAL_YEAR_MONTH));
    }

    @Test
    void toStringIsCanonicalNameAndDistinctFromDayTime() {
        assertEquals(
            "interval year to month", IntervalYearMonthType.INTERVAL_YEAR_MONTH.toString());
        assertNotEquals(
            IntervalYearMonthType.INTERVAL_YEAR_MONTH, IntervalDayTimeType.INTERVAL_DAY_TIME);
    }

    @Test
    void toJavaKernelTypeThrowsNamingTheType() {
        UnsupportedOperationException e = assertThrows(
            UnsupportedOperationException.class,
            () -> IntervalYearMonthType.INTERVAL_YEAR_MONTH.toJavaKernelType());
        assertTrue(
            e.getMessage().contains("IntervalYearMonthType"),
            "message should name the type, got: " + e.getMessage());
    }
}
