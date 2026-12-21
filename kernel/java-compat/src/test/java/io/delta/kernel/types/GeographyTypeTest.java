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
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class GeographyTypeTest {

    @Test
    void ofDefaultUsesDefaultCrsAndAlgorithm() {
        GeographyType g = GeographyType.ofDefault();
        assertEquals(GeographyType.DEFAULT_CRS, g.getCRS());
        assertEquals(GeographyType.DEFAULT_ALGORITHM, g.getAlgorithm());
    }

    @Test
    void ofCrsUsesDefaultAlgorithm() {
        GeographyType g = GeographyType.ofCRS("EPSG:4326");
        assertEquals("EPSG:4326", g.getCRS());
        assertEquals(GeographyType.DEFAULT_ALGORITHM, g.getAlgorithm());
    }

    @Test
    void ofAlgorithmUsesDefaultCrs() {
        GeographyType g = GeographyType.ofAlgorithm("vincenty");
        assertEquals(GeographyType.DEFAULT_CRS, g.getCRS());
        assertEquals("vincenty", g.getAlgorithm());
    }

    @Test
    void constructorExposesCrsAndAlgorithm() {
        GeographyType g = new GeographyType("EPSG:4326", "karney");
        assertEquals("EPSG:4326", g.getCRS());
        assertEquals("karney", g.getAlgorithm());
        assertFalse(g.isNested());
    }

    @Test
    void toStringMatchesKernel() {
        GeographyType g = new GeographyType("EPSG:4326", "spherical");
        assertEquals("Geography(crs=EPSG:4326, algorithm=spherical)", g.toString());
    }

    @Test
    void validAlgorithmsMatchesKernel() {
        // Mirrors the shaded kernel's public constant; every entry must be accepted by the ctor.
        assertTrue(GeographyType.VALID_ALGORITHMS.contains(GeographyType.DEFAULT_ALGORITHM));
        for (String algorithm : GeographyType.VALID_ALGORITHMS) {
            assertEquals(algorithm, new GeographyType("EPSG:4326", algorithm).getAlgorithm());
        }
    }

    @Test
    void invalidArgsThrow() {
        assertThrows(IllegalArgumentException.class, () -> new GeographyType(null, "spherical"));
        assertThrows(IllegalArgumentException.class, () -> new GeographyType("", "spherical"));
        assertThrows(IllegalArgumentException.class, () -> new GeographyType("EPSG:4326", ""));
        // Algorithm must be one of the kernel's recognized set.
        assertThrows(
                IllegalArgumentException.class, () -> new GeographyType("EPSG:4326", "bogus"));
    }

    @Test
    void equalityMatchesCrsAndAlgorithm() {
        assertEquals(
                new GeographyType("EPSG:4326", "spherical"),
                new GeographyType("EPSG:4326", "spherical"));
        assertNotEquals(
                new GeographyType("EPSG:4326", "spherical"),
                new GeographyType("EPSG:4326", "vincenty"));
        assertNotEquals(
                new GeographyType("EPSG:4326", "spherical"),
                new GeographyType("EPSG:3857", "spherical"));
    }

    @Test
    void toJavaKernelTypeReturnsNarrowedJavaKernelType() {
       kerneljvm.io.delta.kernel.types.GeographyType g =
                new GeographyType("EPSG:4326", "spherical").toJavaKernelType();
        assertEquals("EPSG:4326", g.getCRS());
        assertEquals("spherical", g.getAlgorithm());
    }
}
