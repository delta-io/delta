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

import java.util.Objects;

/**
 * The data type representing geometry values. A Geometry has a fixed Coordinate Reference System
 * (CRS) that defines the coordinate system; the engine is responsible for validating and
 * interpreting the CRS value.
 */
public final class GeometryType extends DataType {

    public static final String DEFAULT_CRS = "OGC:CRS84";

    private final String crs;

    /** Returns a {@code GeometryType} with the default CRS. */
    public static GeometryType ofDefault() {
        return new GeometryType(DEFAULT_CRS);
    }

    /** Returns a {@code GeometryType} with the specified CRS. */
    public static GeometryType ofCRS(String crs) {
        return new GeometryType(crs);
    }

    /**
     * Create a geometry type with the given CRS.
     *
     * @throws IllegalArgumentException if the CRS is null or empty
     */
    public GeometryType(String crs) {
        if (crs == null || crs.isEmpty()) {
            throw new IllegalArgumentException("CRS cannot be null or empty");
        }
        this.crs = crs;
    }

    public static GeometryType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.GeometryType javaKernelType) {
        return javaKernelType == null ? null : new GeometryType(javaKernelType.getCRS());
    }

    @Override
    public kerneljvm.io.delta.kernel.types.GeometryType toJavaKernelType() {
        return new kerneljvm.io.delta.kernel.types.GeometryType(crs);
    }

    /** Get the Coordinate Reference System identifier. */
    public String getCRS() {
        return crs;
    }

    @Override
    public boolean isNested() {
        return false;
    }

    /** Serialize this geometry type to its string representation with minimal info. */
    public String simpleString() {
        return String.format("geometry(%s)", crs);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        GeometryType that = (GeometryType) o;
        return crs.equals(that.crs);
    }

    @Override
    public int hashCode() {
        return Objects.hash(crs);
    }

    @Override
    public String toString() {
        return String.format("Geometry(crs=%s)", crs);
    }
}
