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

package io.delta.kernel.internal.jvm.data;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StringType;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ColumnVectorAdapterTest {

    private static kerneljvm.io.delta.kernel.data.ColumnVector buildShadedStringVector() {
        Map<String, String> backing = new LinkedHashMap<>();
        backing.put("a", "1");
        backing.put("b", "2");
        kerneljvm.io.delta.kernel.data.MapValue mapValue =
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                        backing);
        return mapValue.getKeys();
    }

    @Test
    void wrapPresentsShadedVectorAsWrapperVector() {
        kerneljvm.io.delta.kernel.data.ColumnVector shaded = buildShadedStringVector();
        ColumnVector wrapper = ColumnVectorAdapter.wrap(shaded);
        assertNotNull(wrapper);
        assertEquals(2, wrapper.getSize());
        assertFalse(wrapper.isNullAt(0));
        assertEquals("a", wrapper.getString(0));
        assertEquals("b", wrapper.getString(1));
        // Data type is wrapped into the wrapper namespace.
        assertTrue(wrapper.getDataType() instanceof StringType);
    }

    @Test
    void roundTripPreservesStringValues() {
        kerneljvm.io.delta.kernel.data.ColumnVector shaded = buildShadedStringVector();
        ColumnVector wrapper = ColumnVectorAdapter.wrap(shaded);
        kerneljvm.io.delta.kernel.data.ColumnVector roundTripped =
                ColumnVectorAdapter.unwrap(wrapper);
        assertEquals("a", roundTripped.getString(0));
        assertEquals("b", roundTripped.getString(1));
    }

    @Test
    void wrapAndUnwrapHandleNull() {
        assertNull(ColumnVectorAdapter.wrap(null));
        assertNull(ColumnVectorAdapter.unwrap(null));
    }

    @Test
    void wrapperColumnVectorReturnsNullForNullStringAndBinary() {
        ColumnVector wrapper = ColumnVectorAdapter.wrap(new NpeOnNullShadedVector());

        assertTrue(wrapper.isNullAt(0));
        assertNull(wrapper.getString(0));
        assertNull(wrapper.getBinary(0));
    }

    @Test
    void shadedColumnVectorReturnsNullForNullStringAndBinary() {
        kerneljvm.io.delta.kernel.data.ColumnVector shaded =
                ColumnVectorAdapter.unwrap(new NpeOnNullWrapperVector());

        assertTrue(shaded.isNullAt(0));
        assertNull(shaded.getString(0));
        assertNull(shaded.getBinary(0));
    }

    private static final class NpeOnNullShadedVector
            implements kerneljvm.io.delta.kernel.data.ColumnVector {
        @Override
        public kerneljvm.io.delta.kernel.types.DataType getDataType() {
            return kerneljvm.io.delta.kernel.types.StringType.STRING;
        }

        @Override public int getSize() { return 1; }
        @Override public void close() {}
        @Override public boolean isNullAt(int rowId) { return true; }
        @Override public String getString(int rowId) { throw new NullPointerException(); }
        @Override public byte[] getBinary(int rowId) { throw new NullPointerException(); }
    }

    private static final class NpeOnNullWrapperVector implements ColumnVector {
        @Override public DataType getDataType() { return StringType.STRING; }
        @Override public int getSize() { return 1; }
        @Override public void close() {}
        @Override public boolean isNullAt(int rowId) { return true; }
        @Override public String getString(int rowId) { throw new NullPointerException(); }
        @Override public byte[] getBinary(int rowId) { throw new NullPointerException(); }
    }
}
