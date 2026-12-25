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
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ArrayMapTypeTest {

    @Test
    void arrayFromElementTypeExposesElementAndContainsNull() {
        ArrayType a = new ArrayType(IntegerType.INTEGER, true);
        assertSame(IntegerType.INTEGER, a.getElementType());
        assertTrue(a.containsNull());
        assertEquals(ArrayType.ARRAY_ELEMENT_NAME, a.getElementField().getName());
        assertTrue(a.isNested());
    }

    @Test
    void arrayFromElementFieldPreservesField() {
        StructField f = new StructField("custom", LongType.LONG, false);
        ArrayType a = new ArrayType(f);
        assertSame(LongType.LONG, a.getElementType());
        assertFalse(a.containsNull());
        assertEquals("custom", a.getElementField().getName());
    }

    @Test
    void nestedArrayElementIsWrapper() {
        ArrayType outer = new ArrayType(new ArrayType(IntegerType.INTEGER, true), true);
        assertSame(ArrayType.class, outer.getElementType().getClass());
    }

    @Test
    void mapFromKeyValueTypesExposesBothSides() {
        MapType m = new MapType(StringType.STRING, IntegerType.INTEGER, true);
        // Key/value types are stored as-is (no round trip through the shaded kernel), so the
        // exact instances handed to the constructor come back out.
        assertSame(StringType.STRING, m.getKeyType());
        assertSame(IntegerType.INTEGER, m.getValueType());
        assertTrue(m.isValueContainsNull());
        assertEquals(MapType.MAP_KEY_NAME, m.getKeyField().getName());
        assertEquals(MapType.MAP_VALUE_NAME, m.getValueField().getName());
        assertTrue(m.isNested());
    }

    @Test
    void mapFromKeyValueFieldsPreservesFields() {
        StructField k = new StructField("k", StringType.STRING, false);
        StructField v = new StructField("v", IntegerType.INTEGER, true);
        MapType m = new MapType(k, v);
        assertEquals("k", m.getKeyField().getName());
        assertEquals("v", m.getValueField().getName());
        assertTrue(m.isValueContainsNull());
    }

    @Test
    void equalityMatchesKernelSemantics() {
        MapType a = new MapType(StringType.STRING, IntegerType.INTEGER, true);
        MapType b = new MapType(StringType.STRING, IntegerType.INTEGER, true);
        MapType c = new MapType(StringType.STRING, IntegerType.INTEGER, false);
        assertEquals(a, b);
        assertFalse(a.equals(c));
    }
}
