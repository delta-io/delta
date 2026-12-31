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

package io.delta.kernel.internal.jvm.types;

import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.VariantType;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import io.delta.kernel.util.BackendParameterized;

/**
 * Tests for {@link DropinTypeWrappers} that complement the per-type conversion tests:
 *
 * <ul>
 *   <li>{@code fromJavaKernelType(null)} returns {@code null} (load-bearing for FFI glue paths).
 *   <li>{@code fromJavaKernelType(unknownKernelType)} throws {@link UnsupportedOperationException}
 *       (the safety net that turns silent fall-through into a clear error if a future kernel
 *       version adds a new {@code DataType} subclass that the dispatcher hasn't been
 *       updated for).
 * </ul>
 */
@BackendParameterized
public class DropinTypeWrappersTest {

    @Test
    void fromJavaKernelTypeNullReturnsNull() {
        assertNull(DropinTypeWrappers.fromJavaKernelType(null));
    }

    @Test
    void fromJavaKernelTypeDispatchesAtomicSingletons() {
        // Spot-check a few atomic types to ensure the dispatcher returns the right type.
        assertSame(
                IntegerType.INTEGER,
                DropinTypeWrappers.fromJavaKernelType(
                        kerneljvm.io.delta.kernel.types.IntegerType.INTEGER));
        assertSame(
                BooleanType.BOOLEAN,
                DropinTypeWrappers.fromJavaKernelType(
                        kerneljvm.io.delta.kernel.types.BooleanType.BOOLEAN));
        assertSame(
                VariantType.VARIANT,
                DropinTypeWrappers.fromJavaKernelType(
                        kerneljvm.io.delta.kernel.types.VariantType.VARIANT));
    }

    @Test
    void fromJavaKernelTypeDispatchesGeoTypes() {
        assertEquals(
                GeometryType.ofDefault(),
                DropinTypeWrappers.fromJavaKernelType(
                        kerneljvm.io.delta.kernel.types.GeometryType.ofDefault()));
        assertEquals(
                GeographyType.ofDefault(),
                DropinTypeWrappers.fromJavaKernelType(
                        kerneljvm.io.delta.kernel.types.GeographyType.ofDefault()));
    }

    @Test
    void fromJavaKernelTypeUnknownTypeThrowsUnsupportedOperation() {
        // Construct an anonymous Java kernel DataType subclass the dispatcher has no case for;
        // this must surface as a clear UnsupportedOperationException rather than silently
        // returning null or a wrong type.
        kerneljvm.io.delta.kernel.types.DataType unknown =
                new kerneljvm.io.delta.kernel.types.DataType() {
                    @Override
                    public boolean isNested() {
                        return false;
                    }

                    @Override
                    public int hashCode() {
                        return 0;
                    }

                    @Override
                    public boolean equals(Object obj) {
                        return obj == this;
                    }

                    @Override
                    public String toString() {
                        return "unknown_type";
                    }
                };

        UnsupportedOperationException ex =
                assertThrows(
                        UnsupportedOperationException.class,
                        () -> DropinTypeWrappers.fromJavaKernelType(unknown));
        // Be flexible about message format but require the kernel class name to be mentioned.
        org.junit.jupiter.api.Assertions.assertTrue(
                ex.getMessage().contains(unknown.getClass().getName()),
                "expected error message to reference the unknown kernel type, got: "
                        + ex.getMessage());
    }
}
