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

package io.delta.kernel.visitor.schema;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.types.FieldMetadata;

import io.delta.kernel.util.BackendParameterized;

import org.junit.jupiter.api.Test;

@BackendParameterized
class SchemaMetadataJsonTest {

    @Test
    void serializesOneValueWithCanonicalFieldMetadataEncoding() {
        FieldMetadata nested = FieldMetadata.builder().putBoolean("enabled", true).build();
        FieldMetadata value =
            FieldMetadata.builder()
                .putLong("version", 3L)
                .putStringArray("tags", new String[] {"a", "b"})
                .putFieldMetadata("nested", nested)
                .build();

        assertEquals(
            "{\"version\":3,\"tags\":[\"a\",\"b\"],\"nested\":{\"enabled\":true}}",
            DataTypeJsonSerDe.serializeFieldMetadataValue(value));
        assertEquals("null", DataTypeJsonSerDe.serializeFieldMetadataValue(null));
    }

    @Test
    void rejectsUnsupportedMetadataValues() {
        assertThrows(
            IllegalArgumentException.class,
            () -> DataTypeJsonSerDe.serializeFieldMetadataValue(new Object()));
    }
}
