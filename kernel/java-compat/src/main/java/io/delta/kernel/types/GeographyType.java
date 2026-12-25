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

import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.Locale;
import java.util.Objects;
import java.util.Set;

/**
 * The data type representing geography values. A Geography has a fixed Coordinate Reference
 * System (CRS) that defines the coordinate system, plus an algorithm that determines how
 * geometric calculations are performed. The engine is responsible for validating and
 * interpreting both values.
 */
public final class GeographyType extends DataType {

    public static final String DEFAULT_CRS = "OGC:CRS84";
    public static final String DEFAULT_ALGORITHM = "spherical";

    /** The set of algorithms accepted by the {@code (crs, algorithm)} constructor. */
    public static final Set<String> VALID_ALGORITHMS =
            Collections.unmodifiableSet(
                    new HashSet<>(
                            Arrays.asList(
                                    "spherical", "vincenty", "thomas", "andoyer", "karney")));

    private final String crs;
    private final String algorithm;

    /** Returns a {@code GeographyType} with the default CRS and algorithm. */
    public static GeographyType ofDefault() {
        return new GeographyType(DEFAULT_CRS, DEFAULT_ALGORITHM);
    }

    /** Returns a {@code GeographyType} with the specified CRS and default algorithm. */
    public static GeographyType ofCRS(String crs) {
        return new GeographyType(crs, DEFAULT_ALGORITHM);
    }

    /** Returns a {@code GeographyType} with the default CRS and the specified algorithm. */
    public static GeographyType ofAlgorithm(String algorithm) {
        return new GeographyType(DEFAULT_CRS, algorithm);
    }

    /**
     * Create a geography type with the given CRS and algorithm.
     *
     * @throws IllegalArgumentException if the CRS or algorithm is null or empty, or if the
     *     algorithm is not one of {@link #VALID_ALGORITHMS}
     */
    public GeographyType(String crs, String algorithm) {
        if (crs == null || crs.isEmpty()) {
            throw new IllegalArgumentException("CRS cannot be null or empty");
        }
        if (algorithm == null || algorithm.isEmpty()) {
            throw new IllegalArgumentException("Algorithm cannot be null or empty");
        }
        if (!VALID_ALGORITHMS.contains(algorithm.toLowerCase(Locale.ROOT))) {
            throw new IllegalArgumentException(
                    "Algorithm must be one of: spherical, vincenty, thomas, andoyer, karney, "
                            + "got: "
                            + algorithm);
        }
        this.crs = crs;
        this.algorithm = algorithm;
    }

    public static GeographyType fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.GeographyType javaKernelType) {
        return javaKernelType == null
                ? null
                : new GeographyType(javaKernelType.getCRS(), javaKernelType.getAlgorithm());
    }

    @Override
    public kerneljvm.io.delta.kernel.types.GeographyType toJavaKernelType() {
        return new kerneljvm.io.delta.kernel.types.GeographyType(crs, algorithm);
    }

    /** Get the Coordinate Reference System identifier. */
    public String getCRS() {
        return crs;
    }

    /** Get the algorithm for geometric calculations. */
    public String getAlgorithm() {
        return algorithm;
    }

    @Override
    public boolean isNested() {
        return false;
    }

    /** Serialize this geography type to its string representation with minimal info. */
    public String simpleString() {
        return String.format("geography(%s, %s)", crs, algorithm);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (o == null || getClass() != o.getClass()) {
            return false;
        }
        GeographyType that = (GeographyType) o;
        return crs.equals(that.crs) && algorithm.equals(that.algorithm);
    }

    @Override
    public int hashCode() {
        return Objects.hash(crs, algorithm);
    }

    @Override
    public String toString() {
        return String.format("Geography(crs=%s, algorithm=%s)", crs, algorithm);
    }
}
