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
import static org.junit.jupiter.api.Assertions.assertThrows;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class MetadataColumnSpecTest {

    @Test
    void specsExposeTextValueAndDataType() {
        assertEquals("row_index", MetadataColumnSpec.ROW_INDEX.textValue);
        assertEquals("row_id", MetadataColumnSpec.ROW_ID.textValue);
        assertEquals("row_commit_version", MetadataColumnSpec.ROW_COMMIT_VERSION.textValue);

        assertSame(LongType.LONG, MetadataColumnSpec.ROW_INDEX.dataType);
        assertSame(LongType.LONG, MetadataColumnSpec.ROW_ID.dataType);
        assertSame(LongType.LONG, MetadataColumnSpec.ROW_COMMIT_VERSION.dataType);

        assertFalse(MetadataColumnSpec.ROW_INDEX.nullable);
        assertFalse(MetadataColumnSpec.ROW_ID.nullable);
        assertFalse(MetadataColumnSpec.ROW_COMMIT_VERSION.nullable);
    }

    @Test
    void fromStringParsesAllSpecsCaseInsensitively() {
        assertSame(MetadataColumnSpec.ROW_INDEX, MetadataColumnSpec.fromString("row_index"));
        assertSame(MetadataColumnSpec.ROW_INDEX, MetadataColumnSpec.fromString("ROW_INDEX"));
        assertSame(MetadataColumnSpec.ROW_ID, MetadataColumnSpec.fromString("row_id"));
        assertSame(
                MetadataColumnSpec.ROW_COMMIT_VERSION,
                MetadataColumnSpec.fromString("row_commit_version"));
    }

    @Test
    void fromStringUnknownThrows() {
        assertThrows(IllegalArgumentException.class, () -> MetadataColumnSpec.fromString("nope"));
    }

    @Test
    void toStringMatchesTextValue() {
        assertEquals("row_index", MetadataColumnSpec.ROW_INDEX.toString());
    }

    @Test
    void toJavaKernelTypeReturnsJavaKernelEnumValue() {
        assertSame(
                kerneljvm.io.delta.kernel.types.MetadataColumnSpec.ROW_ID,
                MetadataColumnSpec.ROW_ID.toJavaKernelType());
    }
}
