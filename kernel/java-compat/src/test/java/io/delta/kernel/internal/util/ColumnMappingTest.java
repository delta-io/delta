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

package io.delta.kernel.internal.util;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ColumnMappingTest {

    @Test
    void modeKeyMatchesKernelConstant() {
        assertEquals("delta.columnMapping.mode", ColumnMapping.COLUMN_MAPPING_MODE_KEY);
    }

    @Test
    void fromTableConfigParsesAllThreeModes() {
        assertEquals(
                ColumnMapping.ColumnMappingMode.NONE,
                ColumnMapping.ColumnMappingMode.fromTableConfig("none"));
        assertEquals(
                ColumnMapping.ColumnMappingMode.ID,
                ColumnMapping.ColumnMappingMode.fromTableConfig("id"));
        assertEquals(
                ColumnMapping.ColumnMappingMode.NAME,
                ColumnMapping.ColumnMappingMode.fromTableConfig("name"));
    }

    @Test
    void enumToStringMatchesWireValue() {
        assertEquals("none", ColumnMapping.ColumnMappingMode.NONE.toString());
        assertEquals("id", ColumnMapping.ColumnMappingMode.ID.toString());
        assertEquals("name", ColumnMapping.ColumnMappingMode.NAME.toString());
    }

    @Test
    void getColumnMappingModeFromAbsentKeyIsNone() {
        assertEquals(
                ColumnMapping.ColumnMappingMode.NONE,
                ColumnMapping.getColumnMappingMode(Collections.emptyMap()));
    }

    @Test
    void getColumnMappingModeFromPresentKeyReturnsThatMode() {
        Map<String, String> config = new HashMap<>();
        config.put(ColumnMapping.COLUMN_MAPPING_MODE_KEY, "name");
        assertEquals(
                ColumnMapping.ColumnMappingMode.NAME, ColumnMapping.getColumnMappingMode(config));
    }

    @Test
    void unwrapReturnsShadedEnumValue() {
        assertSame(
                kerneljvm.io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode.ID,
                ColumnMapping.ColumnMappingMode.ID.unwrap());
    }
}
