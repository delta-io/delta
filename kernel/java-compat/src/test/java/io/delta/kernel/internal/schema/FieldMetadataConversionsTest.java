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

package io.delta.kernel.internal.schema;

import io.delta.kernel.types.FieldMetadata;

import java.util.List;
import java.util.Map;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;

/** Tests compatibility metadata conversion without native state. */
class FieldMetadataConversionsTest {

    @Test
    void nestedMetadataAndReferenceArraysRoundTrip() {
        FieldMetadata first = FieldMetadata.builder().putString("name", "first").build();
        FieldMetadata second = FieldMetadata.builder().putString("name", "second").build();
        FieldMetadata input = FieldMetadata.builder()
                .putNull("null")
                .putLong("long", 7L)
                .putDouble("double", 2.5)
                .putBoolean("boolean", true)
                .putString("string", "value")
                .putFieldMetadata("nested", first)
                .putLongArray("longs", new Long[] {1L, 2L})
                .putDoubleArray("doubles", new Double[] {1.5, 2.5})
                .putBooleanArray("booleans", new Boolean[] {true, false})
                .putStringArray("strings", new String[] {"a", "b"})
                .putFieldMetadataArray("objects", new FieldMetadata[] {first, second})
                .build();

        Map<String, Object> visitorMetadata =
                FieldMetadataConversions.toVisitorMetadata(input);

        assertEquals(List.of(1L, 2L), visitorMetadata.get("longs"));
        assertInstanceOf(Map.class, visitorMetadata.get("nested"));
        assertInstanceOf(Map.class, ((List<?>) visitorMetadata.get("objects")).get(0));
        assertEquals(input, FieldMetadataConversions.fromVisitorMetadata(visitorMetadata));
    }
}
