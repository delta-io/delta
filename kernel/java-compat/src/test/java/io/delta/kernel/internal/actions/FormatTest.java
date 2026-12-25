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

package io.delta.kernel.internal.actions;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class FormatTest {

    @Test
    void defaultFormatIsParquetWithEmptyOptions() {
        Format f = new Format();
        assertEquals("parquet", f.getProvider());
        assertTrue(f.getOptions().isEmpty());
    }

    @Test
    void explicitFormatExposesProviderAndOptions() {
        Map<String, String> options = new HashMap<>();
        options.put("compression", "zstd");
        Format f = new Format("parquet", options);
        assertEquals("parquet", f.getProvider());
        assertEquals("zstd", f.getOptions().get("compression"));
    }

    @Test
    void wrapRoundTripsThroughShaded() {
        Format original = new Format("parquet", Collections.singletonMap("k", "v"));
        Format rewrapped = Format.fromJavaKernel(original.toJavaKernel());
        assertEquals(original, rewrapped);
        assertEquals(original.hashCode(), rewrapped.hashCode());
    }

    @Test
    void equalityMatchesProviderAndOptions() {
        Format a = new Format("parquet", Collections.singletonMap("k", "v"));
        Format b = new Format("parquet", Collections.singletonMap("k", "v"));
        Format c = new Format("json", Collections.singletonMap("k", "v"));
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
    }
}
