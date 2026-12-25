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

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class FieldMetadataTest {

    @Test
    void emptyMetadataHasNoEntries() {
        FieldMetadata empty = FieldMetadata.empty();
        assertTrue(empty.getEntries().isEmpty());
        assertFalse(empty.contains("nope"));
        assertNull(empty.get("nope"));
    }

    @Test
    void builderStoresPrimitiveValues() {
        FieldMetadata md =
                FieldMetadata.builder()
                        .putLong("l", 42L)
                        .putDouble("d", 3.14)
                        .putBoolean("b", true)
                        .putString("s", "hello")
                        .build();
        assertEquals(42L, md.getLong("l"));
        assertEquals(3.14, md.getDouble("d"));
        assertEquals(true, md.getBoolean("b"));
        assertEquals("hello", md.getString("s"));
        assertTrue(md.contains("l"));
        assertTrue(md.contains("s"));
    }

    @Test
    void builderStoresArrayValues() {
        FieldMetadata md =
                FieldMetadata.builder()
                        .putLongArray("la", new Long[] {1L, 2L, 3L})
                        .putStringArray("sa", new String[] {"a", "b"})
                        .build();
        assertArrayEquals(new Long[] {1L, 2L, 3L}, md.getLongArray("la"));
        assertArrayEquals(new String[] {"a", "b"}, md.getStringArray("sa"));
    }

    @Test
    void nestedFieldMetadataRoundTripsAsWrapper() {
        FieldMetadata inner = FieldMetadata.builder().putString("x", "y").build();
        FieldMetadata outer = FieldMetadata.builder().putFieldMetadata("nested", inner).build();
        FieldMetadata recovered = outer.getMetadata("nested");
        // The recovered wrapper preserves entries.
        assertEquals("y", recovered.getString("x"));
        // Same value equality as the original wrapper.
        assertEquals(inner, recovered);
    }

    @Test
    void metadataArrayRoundTripsAsWrappers() {
        FieldMetadata a = FieldMetadata.builder().putString("k", "a").build();
        FieldMetadata b = FieldMetadata.builder().putString("k", "b").build();
        FieldMetadata outer =
                FieldMetadata.builder()
                        .putFieldMetadataArray("arr", new FieldMetadata[] {a, b})
                        .build();
        FieldMetadata[] out = outer.getMetadataArray("arr");
        assertEquals(2, out.length);
        assertEquals("a", out[0].getString("k"));
        assertEquals("b", out[1].getString("k"));
    }

    @Test
    void metadataColumnSpecRoundTripsAsWrapperEnum() {
        FieldMetadata md =
                FieldMetadata.builder()
                        .putMetadataColumnSpec("spec", MetadataColumnSpec.ROW_INDEX)
                        .build();
        assertSame(MetadataColumnSpec.ROW_INDEX, md.getMetadataColumnSpec("spec"));
    }

    @Test
    void equalsAndHashCodeMatchKernelSemantics() {
        FieldMetadata a = FieldMetadata.builder().putLong("k", 1L).build();
        FieldMetadata b = FieldMetadata.builder().putLong("k", 1L).build();
        FieldMetadata c = FieldMetadata.builder().putLong("k", 2L).build();
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
    }

    @Test
    void equalsIgnoreKeysRespectsIgnoredSet() {
        FieldMetadata a =
                FieldMetadata.builder().putLong("k", 1L).putString("meta", "x").build();
        FieldMetadata b = FieldMetadata.builder().putLong("k", 1L).build();
        assertTrue(a.equalsIgnoreKeys(b, Collections.singleton("meta")));
        assertFalse(a.equalsIgnoreKeys(b, Collections.emptySet()));
    }

    @Test
    void fromMetadataCopiesEntries() {
        FieldMetadata src = FieldMetadata.builder().putLong("k", 1L).build();
        FieldMetadata copy = FieldMetadata.builder().fromMetadata(src).putString("s", "x").build();
        assertEquals(1L, copy.getLong("k"));
        assertEquals("x", copy.getString("s"));
    }

    @Test
    void toJavaKernelTypeReturnsJavaKernelMetadata() {
        FieldMetadata md = FieldMetadata.builder().putLong("k", 1L).build();
        kerneljvm.io.delta.kernel.types.FieldMetadata javaKernelMetadata = md.toJavaKernelType();
        assertEquals(1L, javaKernelMetadata.getLong("k"));
    }

    @Test
    void getEntriesReWrapsBoundaryTypes() {
        FieldMetadata inner = FieldMetadata.builder().putString("x", "y").build();
        FieldMetadata outer =
                FieldMetadata.builder()
                        .putString("primitive", "p")
                        .putFieldMetadata("nested", inner)
                        .putMetadataColumnSpec("spec", MetadataColumnSpec.ROW_INDEX)
                        .putFieldMetadataArray("arr", new FieldMetadata[] {inner})
                        .build();

        java.util.Map<String, Object> entries = outer.getEntries();
        // Boundary-crossing values are re-wrapped: callers see wrapper types, not shaded.
        assertTrue(entries.get("nested") instanceof FieldMetadata);
        assertTrue(entries.get("spec") instanceof MetadataColumnSpec);
        assertTrue(entries.get("arr") instanceof FieldMetadata[]);
        // Same goes for the get(String) accessor.
        assertTrue(outer.get("nested") instanceof FieldMetadata);
        assertTrue(outer.get("spec") instanceof MetadataColumnSpec);

        // Sanity: no shaded leakage.
        Object asObject = entries.get("nested");
        assertFalse(
                asObject instanceof kerneljvm.io.delta.kernel.types.FieldMetadata
                        && !(asObject instanceof FieldMetadata),
                "getEntries() must not return shaded FieldMetadata for nested values");

        // Primitives pass through unchanged.
        assertEquals("p", entries.get("primitive"));
    }

    @Test
    void getEntriesReturnsUnmodifiableMap() {
        FieldMetadata md = FieldMetadata.builder().putString("k", "v").build();
        java.util.Map<String, Object> entries = md.getEntries();
        org.junit.jupiter.api.Assertions.assertThrows(
                UnsupportedOperationException.class, () -> entries.put("z", "z"));
    }

    @Test
    void getMissingKeyReturnsNull() {
        FieldMetadata md = FieldMetadata.builder().putString("k", "v").build();
        org.junit.jupiter.api.Assertions.assertNull(md.get("missing"));
    }
}
