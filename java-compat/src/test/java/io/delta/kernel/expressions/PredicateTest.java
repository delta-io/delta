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

package io.delta.kernel.expressions;

import io.delta.kernel.types.CollationIdentifier;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class PredicateTest {

    @Test
    void unaryPredicateHasOneChild() {
        Predicate p = new Predicate("IS_NULL", new Column("a"));
        assertEquals("IS_NULL", p.getName());
        assertEquals(1, p.getChildren().size());
        assertTrue(p.getChildren().get(0) instanceof Column);
    }

    @Test
    void binaryPredicateHasTwoChildren() {
        Predicate p = new Predicate("=", new Column("a"), Literal.ofInt(5));
        assertEquals("=", p.getName());
        List<Expression> children = p.getChildren();
        assertEquals(2, children.size());
        assertTrue(children.get(0) instanceof Column);
        assertTrue(children.get(1) instanceof Literal);
    }

    @Test
    void listConstructorAcceptsArbitraryChildCount() {
        Predicate p =
                new Predicate(
                        "AND",
                        Arrays.asList(
                                new Predicate("=", new Column("a"), Literal.ofInt(1)),
                                new Predicate("=", new Column("b"), Literal.ofInt(2))));
        assertEquals("AND", p.getName());
        assertEquals(2, p.getChildren().size());
    }

    @Test
    void collationConstructorSetsCollationIdentifier() {
        Predicate p =
                new Predicate(
                        "=",
                        new Column("a"),
                        Literal.ofString("x"),
                        CollationIdentifier.SPARK_UTF8_BINARY);
        Optional<CollationIdentifier> collation = p.getCollationIdentifier();
        assertTrue(collation.isPresent());
        assertTrue(collation.get().isSparkUTF8BinaryCollation());
    }

    @Test
    void nonCollatedPredicateHasEmptyCollationIdentifier() {
        Predicate p = new Predicate("IS_NULL", new Column("a"));
        assertEquals(Optional.empty(), p.getCollationIdentifier());
    }

    @Test
    void collationRejectsUnsupportedOperator() {
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        new Predicate(
                                "AND",
                                Arrays.asList(
                                        new Predicate(
                                                "=", new Column("a"), Literal.ofInt(1)),
                                        new Predicate(
                                                "=", new Column("b"), Literal.ofInt(2))),
                                CollationIdentifier.SPARK_UTF8_BINARY));
    }

    @Test
    void alwaysTrueIsSingleton() {
        assertSame(AlwaysTrue.ALWAYS_TRUE, AlwaysTrue.ALWAYS_TRUE);
        assertEquals("ALWAYS_TRUE", AlwaysTrue.ALWAYS_TRUE.getName());
        assertTrue(AlwaysTrue.ALWAYS_TRUE.getChildren().isEmpty());
    }

    @Test
    void alwaysFalseIsSingleton() {
        assertSame(AlwaysFalse.ALWAYS_FALSE, AlwaysFalse.ALWAYS_FALSE);
        assertEquals("ALWAYS_FALSE", AlwaysFalse.ALWAYS_FALSE.getName());
    }

    @Test
    void wrapDispatchesToAlwaysTrueAndAlwaysFalse() {
        Expression alwaysTrue =
                DropinExpressionWrappers.wrap(
                        kerneljvm.io.delta.kernel.expressions.AlwaysTrue.ALWAYS_TRUE);
        assertSame(AlwaysTrue.ALWAYS_TRUE, alwaysTrue);

        Expression alwaysFalse =
                DropinExpressionWrappers.wrap(
                        kerneljvm.io.delta.kernel.expressions.AlwaysFalse.ALWAYS_FALSE);
        assertSame(AlwaysFalse.ALWAYS_FALSE, alwaysFalse);
    }

    @Test
    void toStringMatchesShadedEquivalent() {
        Predicate p = new Predicate("=", new Column("a"), Literal.ofInt(5));
        assertEquals(DropinExpressionWrappers.toJavaKernel(p).toString(), p.toString());
    }

    @Test
    void equalityMatchesKernelSemantics() {
        Predicate a = new Predicate("=", new Column("x"), Literal.ofInt(1));
        Predicate b = new Predicate("=", new Column("x"), Literal.ofInt(1));
        Predicate c = new Predicate("=", new Column("x"), Literal.ofInt(2));
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());
        assertFalse(a.equals(c));
    }

    @Test
    void emptyChildrenIsAllowedForPredicateSubclasses() {
        Predicate p = new Predicate("ALWAYS_TRUE", Collections.emptyList());
        assertEquals("ALWAYS_TRUE", p.getName());
        assertTrue(p.getChildren().isEmpty());
    }
}
