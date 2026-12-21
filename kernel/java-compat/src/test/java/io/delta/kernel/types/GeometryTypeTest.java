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
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class GeometryTypeTest {

    @Test
    void ofDefaultUsesDefaultCrs() {
        assertEquals(GeometryType.DEFAULT_CRS, GeometryType.ofDefault().getCRS());
    }

    @Test
    void ofCrsAndConstructorExposeCrs() {
        assertEquals("EPSG:4326", GeometryType.ofCRS("EPSG:4326").getCRS());
        GeometryType g = new GeometryType("EPSG:3857");
        assertEquals("EPSG:3857", g.getCRS());
        assertFalse(g.isNested());
    }

    @Test
    void toStringMatchesKernel() {
        GeometryType g = new GeometryType("EPSG:4326");
        assertEquals("Geometry(crs=EPSG:4326)", g.toString());
    }

    @Test
    void invalidCrsThrows() {
        assertThrows(IllegalArgumentException.class, () -> new GeometryType(null));
        assertThrows(IllegalArgumentException.class, () -> new GeometryType(""));
    }

    @Test
    void equalityMatchesCrs() {
        assertEquals(new GeometryType("EPSG:4326"), new GeometryType("EPSG:4326"));
        assertNotEquals(new GeometryType("EPSG:4326"), new GeometryType("EPSG:3857"));
    }

    @Test
    void toJavaKernelTypeReturnsNarrowedJavaKernelType() {
       kerneljvm.io.delta.kernel.types.GeometryType g =
                new GeometryType("EPSG:4326").toJavaKernelType();
        assertEquals("EPSG:4326", g.getCRS());
    }
}
