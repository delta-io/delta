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

import io.delta.kernel.data.MapValue;

import org.junit.jupiter.api.Test;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class MapValueAdapterTest {

    private static kerneljvm.io.delta.kernel.data.MapValue buildShadedStringMap() {
        Map<String, String> backing = new LinkedHashMap<>();
        backing.put("a", "1");
        backing.put("b", "2");
        return kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                backing);
    }

    @Test
    void wrapPresentsShadedMapValueAsWrapperMapValue() {
        kerneljvm.io.delta.kernel.data.MapValue shaded = buildShadedStringMap();
        MapValue wrapper = MapValueAdapter.wrap(shaded);
        assertNotNull(wrapper);
        assertEquals(2, wrapper.getSize());
        assertNotNull(wrapper.getKeys());
        assertNotNull(wrapper.getValues());
        assertEquals(2, wrapper.getKeys().getSize());
        assertEquals(2, wrapper.getValues().getSize());
    }

    @Test
    void unwrapPresentsWrapperMapValueAsShadedMapValue() {
        kerneljvm.io.delta.kernel.data.MapValue shaded = buildShadedStringMap();
        MapValue wrapper = MapValueAdapter.wrap(shaded);
        kerneljvm.io.delta.kernel.data.MapValue roundTripped =
                MapValueAdapter.unwrap(wrapper);
        assertNotNull(roundTripped);
        assertEquals(2, roundTripped.getSize());
    }

    @Test
    void wrapAndUnwrapHandleNull() {
        assertNull(MapValueAdapter.wrap(null));
        assertNull(MapValueAdapter.unwrap(null));
    }

    @Test
    void wrapperMapValueIsNotAssignableToShaded() {
        kerneljvm.io.delta.kernel.data.MapValue shadedMap = buildShadedStringMap();
        MapValue wrapper = MapValueAdapter.wrap(shadedMap);
        Object asObject = wrapper;
        assertFalse(
                asObject instanceof kerneljvm.io.delta.kernel.data.MapValue,
                "wrapper MapValue must not be assignable to shaded MapValue so the shade"
                        + " boundary stays hard");
    }
}
