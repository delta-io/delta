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
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class StructFieldTest {

    @Test
    void basicFieldExposesNameTypeAndNullability() {
        StructField f = new StructField("id", IntegerType.INTEGER, false);
        assertEquals("id", f.getName());
        assertSame(IntegerType.INTEGER, f.getDataType());
        assertFalse(f.isNullable());
        assertTrue(f.isDataColumn());
        assertFalse(f.isMetadataColumn());
        assertNull(f.getMetadataColumnSpec());
        assertEquals(FieldMetadata.empty(), f.getMetadata());
    }

    @Test
    void nullableFieldExposesNullability() {
        StructField f = new StructField("name", StringType.STRING, true);
        assertTrue(f.isNullable());
    }

    @Test
    void fieldWithMetadataExposesIt() {
        FieldMetadata md = FieldMetadata.builder().putString("comment", "primary key").build();
        StructField f = new StructField("id", IntegerType.INTEGER, false, md);
        assertEquals("primary key", f.getMetadata().getString("comment"));
    }

    @Test
    void createMetadataColumnIsMetadataColumn() {
        StructField f = StructField.createMetadataColumn("idx", MetadataColumnSpec.ROW_INDEX);
        assertTrue(f.isMetadataColumn());
        assertFalse(f.isDataColumn());
        assertSame(MetadataColumnSpec.ROW_INDEX, f.getMetadataColumnSpec());
        assertSame(LongType.LONG, f.getDataType());
    }

    @Test
    void defaultRowIndexColumnIsPrewired() {
        assertNotNull(StructField.DEFAULT_ROW_INDEX_COLUMN);
        assertTrue(StructField.DEFAULT_ROW_INDEX_COLUMN.isMetadataColumn());
        assertSame(
                MetadataColumnSpec.ROW_INDEX,
                StructField.DEFAULT_ROW_INDEX_COLUMN.getMetadataColumnSpec());
    }

    @Test
    void withNewMetadataReplacesMetadata() {
        FieldMetadata md1 = FieldMetadata.builder().putString("k", "v1").build();
        FieldMetadata md2 = FieldMetadata.builder().putString("k", "v2").build();
        StructField f1 = new StructField("id", IntegerType.INTEGER, false, md1);
        StructField f2 = f1.withNewMetadata(md2);
        assertEquals("v2", f2.getMetadata().getString("k"));
        assertEquals("v1", f1.getMetadata().getString("k")); // original unchanged
    }

    @Test
    void withDataTypePreservesOtherFields() {
        StructField f = new StructField("id", IntegerType.INTEGER, false);
        StructField changed = f.withDataType(LongType.LONG);
        assertEquals("id", changed.getName());
        assertFalse(changed.isNullable());
        assertSame(LongType.LONG, changed.getDataType());
    }

    @Test
    void equalityMatchesKernelSemantics() {
        StructField a = new StructField("id", IntegerType.INTEGER, false);
        StructField b = new StructField("id", IntegerType.INTEGER, false);
        StructField c = new StructField("id", IntegerType.INTEGER, true);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
    }

    @Test
    void isWriteCompatibleIgnoresCollationMetadata() {
        // Same name, type, nullability -> write compatible.
        StructField a = new StructField("s", StringType.STRING, true);
        StructField b = new StructField("s", StringType.STRING, true);
        assertTrue(a.isWriteCompatible(b));
        assertFalse(a.isWriteCompatible(new StructField("other", StringType.STRING, true)));
    }

    @Test
    void toJavaKernelTypeReturnsJavaKernelField() {
        StructField f = new StructField("id", IntegerType.INTEGER, false);
        kerneljvm.io.delta.kernel.types.StructField javaKernelField = f.toJavaKernelType();
        assertEquals("id", javaKernelField.getName());
    }
}
