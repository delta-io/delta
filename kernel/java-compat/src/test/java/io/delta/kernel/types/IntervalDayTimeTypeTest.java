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
public class IntervalDayTimeTypeTest {

    @Test
    void isNotNested() {
        assertFalse(IntervalDayTimeType.INTERVAL_DAY_TIME.isNested());
    }

    @Test
    void isRegisteredAsAStableSingleton() {
        assertTrue(BasePrimitiveType.isPrimitiveType("interval day to second"));
        assertSame(
            IntervalDayTimeType.INTERVAL_DAY_TIME,
            BasePrimitiveType.createPrimitive("interval day to second"));
        assertTrue(BasePrimitiveType.getAllPrimitiveTypes()
            .contains(IntervalDayTimeType.INTERVAL_DAY_TIME));
    }

    @Test
    void toStringIsCanonicalNameAndDistinctFromYearMonth() {
        assertEquals(
            "interval day to second", IntervalDayTimeType.INTERVAL_DAY_TIME.toString());
        assertNotEquals(
            IntervalDayTimeType.INTERVAL_DAY_TIME, IntervalYearMonthType.INTERVAL_YEAR_MONTH);
    }

    @Test
    void toJavaKernelTypeThrowsNamingTheType() {
        UnsupportedOperationException e = assertThrows(
            UnsupportedOperationException.class,
            () -> IntervalDayTimeType.INTERVAL_DAY_TIME.toJavaKernelType());
        assertTrue(
            e.getMessage().contains("IntervalDayTimeType"),
            "message should name the type, got: " + e.getMessage());
    }
}
