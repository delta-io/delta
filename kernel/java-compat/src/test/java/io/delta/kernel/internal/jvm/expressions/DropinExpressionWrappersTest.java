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

package io.delta.kernel.internal.jvm.expressions;

import io.delta.kernel.expressions.AlwaysFalse;
import io.delta.kernel.expressions.AlwaysTrue;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Expression;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.expressions.ScalarExpression;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class DropinExpressionWrappersTest {

    @Test
    void wrapNullReturnsNull() {
        assertNull(DropinExpressionWrappers.wrap(null));
    }

    @Test
    void wrapDispatchesToColumn() {
        Expression wrapped =
                DropinExpressionWrappers.wrap(
                        new kerneljvm.io.delta.kernel.expressions.Column("x"));
        assertTrue(wrapped instanceof Column);
    }

    @Test
    void wrapDispatchesToLiteral() {
        Expression wrapped =
                DropinExpressionWrappers.wrap(
                        kerneljvm.io.delta.kernel.expressions.Literal.ofInt(42));
        assertTrue(wrapped instanceof Literal);
    }

    @Test
    void wrapDispatchesToPredicate() {
        kerneljvm.io.delta.kernel.expressions.Predicate shadedPred =
                new kerneljvm.io.delta.kernel.expressions.Predicate(
                        "IS_NULL",
                        new kerneljvm.io.delta.kernel.expressions.Column("x"));
        Expression wrapped = DropinExpressionWrappers.wrap(shadedPred);
        assertTrue(wrapped instanceof Predicate);
        assertEquals("IS_NULL", ((Predicate) wrapped).getName());
    }

    @Test
    void wrapDispatchesAlwaysTrueAndAlwaysFalseSingletons() {
        assertSame(
                AlwaysTrue.ALWAYS_TRUE,
                DropinExpressionWrappers.wrap(
                        kerneljvm.io.delta.kernel.expressions.AlwaysTrue.ALWAYS_TRUE));
        assertSame(
                AlwaysFalse.ALWAYS_FALSE,
                DropinExpressionWrappers.wrap(
                        kerneljvm.io.delta.kernel.expressions.AlwaysFalse.ALWAYS_FALSE));
    }

    @Test
    void wrapDispatchesScalarExpressionFallback() {
        kerneljvm.io.delta.kernel.expressions.ScalarExpression shadedScalar =
                new kerneljvm.io.delta.kernel.expressions.ScalarExpression(
                        "ELEMENT_AT",
                        Arrays.asList(
                                new kerneljvm.io.delta.kernel.expressions.Column("m"),
                                kerneljvm.io.delta.kernel.expressions.Literal.ofString(
                                        "k")));
        Expression wrapped = DropinExpressionWrappers.wrap(shadedScalar);
        assertTrue(wrapped instanceof ScalarExpression);
        assertEquals("ELEMENT_AT", ((ScalarExpression) wrapped).getName());
        assertEquals(2, wrapped.getChildren().size());
    }

    @Test
    void wrapAllAndUnwrapAllRoundTrip() {
        List<Expression> wrappers =
                Arrays.asList(new Column("a"), Literal.ofInt(1), AlwaysTrue.ALWAYS_TRUE);
        List<kerneljvm.io.delta.kernel.expressions.Expression> unwrapped =
                DropinExpressionWrappers.unwrapAll(wrappers);
        assertEquals(3, unwrapped.size());
        List<Expression> reWrapped = DropinExpressionWrappers.wrapAll(unwrapped);
        assertEquals(wrappers, reWrapped);
    }

    @Test
    void wrapAllAndUnwrapAllHandleNullInput() {
        assertNull(DropinExpressionWrappers.wrapAll(null));
        assertNull(DropinExpressionWrappers.unwrapAll(null));
    }

    @Test
    void wrapDispatchesOpaqueExpressionFallbackForUnknownExpressionType() {
        // An anonymous Expression that is none of the wrapper-known subtypes
        // (AlwaysTrue/AlwaysFalse/Predicate/Column/Literal/ScalarExpression) should fall
        // through to OpaqueExpression. The opaque wrapper must still round-trip via
        // toJavaKernel() and support getChildren() so callers can inspect it.
        java.util.List<kerneljvm.io.delta.kernel.expressions.Expression> shadedKids =
                java.util.Arrays.asList(
                        new kerneljvm.io.delta.kernel.expressions.Column("a"),
                        kerneljvm.io.delta.kernel.expressions.Literal.ofInt(1));
        kerneljvm.io.delta.kernel.expressions.Expression unknown =
                new kerneljvm.io.delta.kernel.expressions.Expression() {
                    @Override
                    public java.util.List<
                                    kerneljvm.io.delta.kernel.expressions.Expression>
                            getChildren() {
                        return shadedKids;
                    }

                    @Override
                    public String toString() {
                        return "UNKNOWN(a, 1)";
                    }
                };

        Expression wrapped = DropinExpressionWrappers.wrap(unknown);
        // Falls through to opaque wrapper; not a Predicate/Column/Literal/ScalarExpression.
        assertFalse(wrapped instanceof Predicate);
        assertFalse(wrapped instanceof Column);
        assertFalse(wrapped instanceof Literal);
        assertFalse(wrapped instanceof ScalarExpression);

        // toJavaKernel() returns the original shaded expression.
        org.junit.jupiter.api.Assertions.assertSame(
                unknown, DropinExpressionWrappers.toJavaKernel(wrapped));

        // getChildren() walks into wrapper types.
        java.util.List<Expression> kids = wrapped.getChildren();
        assertEquals(2, kids.size());
        assertTrue(kids.get(0) instanceof Column);
        assertTrue(kids.get(1) instanceof Literal);

        // toString() / hashCode() / equals() delegate.
        assertEquals(unknown.toString(), wrapped.toString());
    }
}
