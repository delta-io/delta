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

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class DeletionVectorDescriptorTest {

    private static kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor
            buildInlineShaded() {
        return new kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor(
                "i", "ABC", Optional.empty(), 16, 4L);
    }

    private static kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor
            buildUuidShaded() {
        return new kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor(
                "u", "someUuidPayload", Optional.of(100), 32, 10L);
    }

    @Test
    void accessorsOwnLocalFields() {
        DeletionVectorDescriptor dv = new DeletionVectorDescriptor(
            "i", "ABC", Optional.empty(), 16, 4L);
        assertEquals("i", dv.getStorageType());
        assertEquals("ABC", dv.getPathOrInlineDv());
        assertEquals(Optional.empty(), dv.getOffset());
        assertEquals(16, dv.getSizeInBytes());
        assertEquals(4L, dv.getCardinality());
    }

    @Test
    void wrapCopiesShadedFields() {
        DeletionVectorDescriptor dv =
            DeletionVectorDescriptor.fromJavaKernel(buildInlineShaded());
        assertNotNull(dv);
        assertEquals("i", dv.getStorageType());
        assertEquals("ABC", dv.getPathOrInlineDv());
        assertEquals(Optional.empty(), dv.getOffset());
        assertEquals(16, dv.getSizeInBytes());
        assertEquals(4L, dv.getCardinality());
    }

    @Test
    void inlineAndOnDiskPredicatesAreInverses() {
        DeletionVectorDescriptor inline = new DeletionVectorDescriptor(
            "i", "ABC", Optional.empty(), 16, 4L);
        assertTrue(inline.isInline());
        assertFalse(inline.isOnDisk());

        DeletionVectorDescriptor onDisk = new DeletionVectorDescriptor(
            "u", "someUuidPayload", Optional.of(100), 32, 10L);
        assertFalse(onDisk.isInline());
        assertTrue(onDisk.isOnDisk());
    }

    @Test
    void serializeToBase64RoundTripsThroughShaded() {
        kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor shaded =
                buildUuidShaded();
        DeletionVectorDescriptor wrapper = DeletionVectorDescriptor.fromJavaKernel(shaded);
        // Wrapper serialization must match shaded.
        assertEquals(shaded.serializeToBase64(), wrapper.serializeToBase64());
    }

    @Test
    void uniqueIdMatchesShaded() {
        kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor shaded =
                buildUuidShaded();
        DeletionVectorDescriptor wrapper = DeletionVectorDescriptor.fromJavaKernel(shaded);
        assertEquals(shaded.getUniqueId(), wrapper.getUniqueId());
    }

    @Test
    void wrapAcceptsNull() {
        assertNull(DeletionVectorDescriptor.fromJavaKernel(null));
    }

    @Test
    void equalsAndHashCodeUseLocalFields() {
        DeletionVectorDescriptor a = new DeletionVectorDescriptor(
            "i", "ABC", Optional.empty(), 16, 4L);
        DeletionVectorDescriptor b = new DeletionVectorDescriptor(
            "i", "ABC", Optional.empty(), 16, 4L);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
    }
}
