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

import io.delta.kernel.expressions.And;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Tests for dropin {@link PartitionUtils} (local literal decode + predicate split).
 */
@BackendParameterized
public class PartitionUtilsTest {

    @Test
    void decodesIntegerPartitionValue() {
        Literal literal = PartitionUtils.literalForPartitionValue(IntegerType.INTEGER, "42");
        assertEquals(42, literal.getValue());
        assertSame(IntegerType.INTEGER, literal.getDataType());
    }

    @Test
    void decodesStringPartitionValue() {
        Literal literal = PartitionUtils.literalForPartitionValue(StringType.STRING, "hello");
        assertEquals("hello", literal.getValue());
        assertEquals(StringType.STRING, literal.getDataType());
    }

    @Test
    void decodesDatePartitionValueToDaysSinceEpoch() {
        // 1970-01-02 is exactly 1 day after the epoch.
        Literal literal = PartitionUtils.literalForPartitionValue(DateType.DATE, "1970-01-02");
        assertEquals(1, literal.getValue());
        assertSame(DateType.DATE, literal.getDataType());
    }

    @Test
    void nullPartitionValueYieldsNullLiteralOfType() {
        Literal literal = PartitionUtils.literalForPartitionValue(IntegerType.INTEGER, null);
        assertNull(literal.getValue());
        assertSame(IntegerType.INTEGER, literal.getDataType());
    }

    @Test
    void returnedLiteralConvertsToShadedDelegate() {
        Literal literal = PartitionUtils.literalForPartitionValue(IntegerType.INTEGER, "7");
        kerneljvm.io.delta.kernel.expressions.Literal shaded =
                (kerneljvm.io.delta.kernel.expressions.Literal)
                        DropinExpressionWrappers.toJavaKernel(literal);
        assertEquals(7, shaded.getValue());
    }

    @Test
    void splitDataPredicateDropsPartitionOnlyConjuncts() {
        io.delta.kernel.types.StructType schema =
            new io.delta.kernel.types.StructType()
                .add("part", IntegerType.INTEGER, false)
                .add("data", IntegerType.INTEGER, false);
        io.delta.kernel.internal.actions.Metadata metadata =
            new io.delta.kernel.internal.actions.Metadata(
                "id",
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                new io.delta.kernel.internal.actions.Format(),
                schema.toJson(),
                schema,
                java.util.Collections.singletonList("part"),
                java.util.Optional.empty(),
                java.util.Collections.emptyMap());

        io.delta.kernel.expressions.Column partCol =
            new io.delta.kernel.expressions.Column("part");
        io.delta.kernel.expressions.Column dataCol =
            new io.delta.kernel.expressions.Column("data");
        Predicate partPred =
            new Predicate("=", partCol, Literal.ofInt(1));
        Predicate dataPred =
            new Predicate("=", dataCol, Literal.ofInt(2));
        Predicate and = new And(partPred, dataPred);

        Optional<Predicate> residual =
            PartitionUtils.splitDataPredicate(Optional.of(and), metadata);
        assertTrue(residual.isPresent());
        assertEquals("=", residual.get().getName());
        assertEquals(
            "data",
            ((io.delta.kernel.expressions.Column) residual.get().getChildren().get(0))
                .getNames()[0]);
    }

    @Test
    void splitDataPredicateEmptyWhenFullyPartition() {
        io.delta.kernel.types.StructType schema =
            new io.delta.kernel.types.StructType().add("part", IntegerType.INTEGER, false);
        io.delta.kernel.internal.actions.Metadata metadata =
            new io.delta.kernel.internal.actions.Metadata(
                "id",
                java.util.Optional.empty(),
                java.util.Optional.empty(),
                new io.delta.kernel.internal.actions.Format(),
                schema.toJson(),
                schema,
                java.util.Collections.singletonList("part"),
                java.util.Optional.empty(),
                java.util.Collections.emptyMap());
        Predicate partPred =
            new Predicate(
                "=",
                new io.delta.kernel.expressions.Column("part"),
                Literal.ofInt(1));
        assertFalse(
            PartitionUtils.splitDataPredicate(Optional.of(partPred), metadata).isPresent());
    }
}
