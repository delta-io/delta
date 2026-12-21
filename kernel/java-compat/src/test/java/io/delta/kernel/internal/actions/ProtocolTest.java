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

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.internal.jvm.data.ColumnVectorAdapter;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertIterableEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ProtocolTest {

    @Test
    void constructorWithVersionsDefaultsFeatureSetsToEmpty() {
        Protocol p = new Protocol(1, 2);
        assertEquals(1, p.getMinReaderVersion());
        assertEquals(2, p.getMinWriterVersion());
        assertTrue(p.getReaderFeatures().isEmpty());
        assertTrue(p.getWriterFeatures().isEmpty());
        assertFalse(p.supportsReaderFeatures());
        assertFalse(p.supportsWriterFeatures());
    }

    @Test
    void constructorWithFeaturesExposesBothSets() {
        Protocol p =
                new Protocol(
                        3,
                        7,
                        linkedSet("columnMapping"),
                        linkedSet("columnMapping", "deletionVectors"));
        assertEquals(linkedSet("columnMapping"), p.getReaderFeatures());
        assertEquals(linkedSet("columnMapping", "deletionVectors"), p.getWriterFeatures());
        assertEquals(
                linkedSet("columnMapping", "deletionVectors"), p.getReaderAndWriterFeatures());
        assertTrue(p.supportsReaderFeatures());
        assertTrue(p.supportsWriterFeatures());
    }

    @ParameterizedTest
    @MethodSource("featureOrders")
    void featureCopiesAndRowRoundTripPreserveIterationOrder(
            List<String> readerOrder, List<String> writerOrder) {
        Set<String> readers = new LinkedHashSet<>(readerOrder);
        Set<String> writers = new LinkedHashSet<>(writerOrder);
        Protocol protocol = new Protocol(3, 7, readers, writers);
        Protocol decoded = Protocol.fromRow(protocol.toRow());

        readers.clear();
        writers.clear();

        assertIterableEquals(readerOrder, protocol.getReaderFeatures());
        assertIterableEquals(writerOrder, protocol.getWriterFeatures());
        assertIterableEquals(readerOrder, decoded.getReaderFeatures());
        assertIterableEquals(writerOrder, decoded.getWriterFeatures());
        assertThrows(UnsupportedOperationException.class,
            () -> protocol.getReaderFeatures().clear());
        assertThrows(UnsupportedOperationException.class,
            () -> protocol.getWriterFeatures().clear());
    }

    @Test
    void wrapPreservesValueSemantics() {
        kerneljvm.io.delta.kernel.internal.actions.Protocol shadedA =
                new kerneljvm.io.delta.kernel.internal.actions.Protocol(
                        1,
                        2,
                        Collections.emptySet(),
                        Collections.emptySet());
        Protocol a = Protocol.fromJavaKernel(shadedA);
        Protocol b = new Protocol(1, 2);
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertEquals(shadedA, a.toJavaKernel());
    }

    @Test
    void fromJavaKernelReturnsNullForNull() {
        assertNull(Protocol.fromJavaKernel(null));
    }

    @Test
    void toStringMatchesJavaKernel() {
        Protocol p = new Protocol(1, 2);
        assertEquals(p.toJavaKernel().toString(), p.toString());
    }

    @Test
    void inequalityWhenVersionsDiffer() {
        assertFalse(new Protocol(1, 2).equals(new Protocol(1, 3)));
        assertFalse(
                new Protocol(1, 7, linkedSet("a"), linkedSet("a"))
                        .equals(new Protocol(1, 7, linkedSet("b"), linkedSet("a"))));
    }

    @Test
    void fromColumnVectorRoundTripPreservesAllFields() {
        Protocol original =
                new Protocol(
                        3,
                        7,
                        linkedSet("columnMapping"),
                        linkedSet("columnMapping", "deletionVectors"));
        ColumnVector vector = buildProtocolVector(original);
        Protocol decoded = Protocol.fromColumnVector(vector, 0);
        assertEquals(original.getMinReaderVersion(), decoded.getMinReaderVersion());
        assertEquals(original.getMinWriterVersion(), decoded.getMinWriterVersion());
        assertEquals(original.getReaderFeatures(), decoded.getReaderFeatures());
        assertEquals(original.getWriterFeatures(), decoded.getWriterFeatures());
    }

    @Test
    void fromColumnVectorReturnsNullForNullRow() {
        ColumnVector vector =
                ColumnVectorAdapter.wrap(
                        new kerneljvm.io.delta.kernel.internal.data.GenericColumnVector(
                                Collections.singletonList(null),
                                kerneljvm.io.delta.kernel.internal.actions.Protocol.FULL_SCHEMA));
        assertNull(Protocol.fromColumnVector(vector, 0));
    }

    /**
     * Build a single-row wrapper {@link ColumnVector} whose row 0 matches the protocol
     * encoding {@code Protocol.fromColumnVector} expects: a struct vector following
     * {@code Protocol.FULL_SCHEMA} with int children for the versions and array-of-string
     * children for the feature sets.
     */
    private static ColumnVector buildProtocolVector(Protocol p) {
        kerneljvm.io.delta.kernel.types.StructType schema =
                kerneljvm.io.delta.kernel.internal.actions.Protocol.FULL_SCHEMA;
        Map<Integer, Object> fields = new HashMap<>();
        fields.put(0, p.getMinReaderVersion());
        fields.put(1, p.getMinWriterVersion());
        fields.put(
                2,
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.buildArrayValue(
                        new ArrayList<>(p.getReaderFeatures()),
                        kerneljvm.io.delta.kernel.types.StringType.STRING));
        fields.put(
                3,
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.buildArrayValue(
                        new ArrayList<>(p.getWriterFeatures()),
                        kerneljvm.io.delta.kernel.types.StringType.STRING));
        kerneljvm.io.delta.kernel.data.Row row =
                new kerneljvm.io.delta.kernel.internal.data.GenericRow(schema, fields);
        return ColumnVectorAdapter.wrap(
                new kerneljvm.io.delta.kernel.internal.data.GenericColumnVector(
                        Collections.singletonList(row), schema));
    }

    private static Stream<Arguments> featureOrders() {
        return Stream.of(
            Arguments.of(Collections.emptyList(), Collections.emptyList()),
            Arguments.of(
                Arrays.asList("deletionVectors", "timestampNtz"),
                Arrays.asList("appendOnly", "invariants", "deletionVectors", "timestampNtz")),
            Arguments.of(
                Arrays.asList("timestampNtz", "deletionVectors"),
                Arrays.asList("timestampNtz", "deletionVectors", "invariants", "appendOnly")));
    }

    private static Set<String> linkedSet(String... values) {
        return new LinkedHashSet<>(Arrays.asList(values));
    }
}
