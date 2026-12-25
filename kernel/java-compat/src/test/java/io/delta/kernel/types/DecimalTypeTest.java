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
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class DecimalTypeTest {

    @Test
    void userDefaultIsPrecision10Scale0() {
        assertEquals(10, DecimalType.USER_DEFAULT.getPrecision());
        assertEquals(0, DecimalType.USER_DEFAULT.getScale());
    }

    @Test
    void constructorExposesPrecisionAndScale() {
        DecimalType d = new DecimalType(20, 5);
        assertEquals(20, d.getPrecision());
        assertEquals(5, d.getScale());
        assertFalse(d.isNested());
    }

    @Test
    void toStringMatchesKernel() {
        assertEquals("Decimal(10, 0)", DecimalType.USER_DEFAULT.toString());
        assertEquals("Decimal(20, 5)", new DecimalType(20, 5).toString());
    }

    @Test
    void invalidPrecisionScaleThrows() {
        assertThrows(IllegalArgumentException.class, () -> new DecimalType(-1, 0));
        assertThrows(IllegalArgumentException.class, () -> new DecimalType(39, 0));
        assertThrows(IllegalArgumentException.class, () -> new DecimalType(5, 10));
    }

    @Test
    void equalityMatchesPrecisionAndScale() {
        assertEquals(new DecimalType(10, 2), new DecimalType(10, 2));
        assertFalse(new DecimalType(10, 2).equals(new DecimalType(10, 3)));
        assertFalse(new DecimalType(10, 2).equals(new DecimalType(12, 2)));
    }

    @Test
    void equivalentMatchesPrecisionAndScale() {
        assertTrue(new DecimalType(10, 2).equivalent(new DecimalType(10, 2)));
        assertFalse(new DecimalType(10, 2).equivalent(new DecimalType(12, 2)));
    }

    @Test
    void toJavaKernelTypeReturnsNarrowedJavaKernelType() {
        // Compile-time pin: the override on DecimalType.toJavaKernelType() narrows the return type
        // from DataType to DecimalType. If someone removes the override, this test stops
        // compiling -- which is the failure mode we want.
        kerneljvm.io.delta.kernel.types.DecimalType d = new DecimalType(10, 2).toJavaKernelType();
        assertEquals(10, d.getPrecision());
        assertEquals(2, d.getScale());
    }
}
