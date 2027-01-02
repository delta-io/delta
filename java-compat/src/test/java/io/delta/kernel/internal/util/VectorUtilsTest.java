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

package io.delta.kernel.internal.util;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class VectorUtilsTest {

    @Test
    void buildArrayValue_emptyListProducesEmptyArrayValue() {
        ArrayValue array = VectorUtils.buildArrayValue(Collections.emptyList(), StringType.STRING);
        assertEquals(0, array.getSize());
    }

    @Test
    void buildArrayValue_stringListRoundTripsThroughToJavaList() {
        List<String> input = Arrays.asList("c1", "c2", "c3");
        ArrayValue array = VectorUtils.buildArrayValue(input, StringType.STRING);
        assertEquals(3, array.getSize());
        // toJavaList unwraps the wrapper ArrayValue back through the kernel utility, so
        // a round-trip is the definitive check that buildArrayValue produced a valid array.
        List<String> roundTrip = VectorUtils.toJavaList(array);
        assertEquals(input, roundTrip);
    }

    @Test
    void buildArrayValue_integerListPopulatesColumnVectorWithMatchingValues() {
        List<Integer> input = Arrays.asList(10, 20, 30);
        ArrayValue array = VectorUtils.buildArrayValue(input, IntegerType.INTEGER);
        assertEquals(3, array.getSize());
        ColumnVector elements = array.getElements();
        assertEquals(3, elements.getSize());
        for (int i = 0; i < input.size(); i++) {
            assertEquals(input.get(i).intValue(), elements.getInt(i));
        }
    }

    @Test
    void buildArrayValue_nullValuesReturnsNull() {
        // Reference-faithful: the Java kernel's buildArrayValue returns null for null values
        // rather than throwing (the pre-port wrapper eagerly rejected via requireNonNull).
        assertNull(VectorUtils.buildArrayValue(null, StringType.STRING));
    }

    @Test
    void buildColumnVector_emptyListProducesEmptyVector() {
        ColumnVector vector =
                VectorUtils.buildColumnVector(Collections.emptyList(), StringType.STRING);
        assertEquals(0, vector.getSize());
    }

    @Test
    void buildColumnVector_stringListPopulatesValues() {
        List<String> input = Arrays.asList("a", "b", "c");
        ColumnVector vector = VectorUtils.buildColumnVector(input, StringType.STRING);
        assertEquals(3, vector.getSize());
        for (int i = 0; i < input.size(); i++) {
            assertEquals(input.get(i), vector.getString(i));
        }
    }

    @Test
    void buildColumnVector_integerListPopulatesValues() {
        List<Integer> input = Arrays.asList(10, 20, 30);
        ColumnVector vector = VectorUtils.buildColumnVector(input, IntegerType.INTEGER);
        assertEquals(3, vector.getSize());
        for (int i = 0; i < input.size(); i++) {
            assertEquals(input.get(i).intValue(), vector.getInt(i));
        }
    }

    @Test
    void buildColumnVector_nullValuesDefersUntilAccessed() {
        // Reference-faithful: buildColumnVector wraps the list without eager validation, so a
        // null-backed vector is constructed successfully and only fails when its size/elements
        // are accessed (the pre-port wrapper eagerly rejected via requireNonNull).
        ColumnVector vector = VectorUtils.buildColumnVector(null, StringType.STRING);
        assertThrows(NullPointerException.class, vector::getSize);
    }
}
