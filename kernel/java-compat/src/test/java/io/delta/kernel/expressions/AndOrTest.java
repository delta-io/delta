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

import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class AndOrTest {

    private static Predicate eq(String col, int v) {
        return new Predicate("=", new Column(col), Literal.ofInt(v));
    }

    @Test
    void andHasTwoChildrenAndExposesGetters() {
        Predicate left = eq("a", 1);
        Predicate right = eq("b", 2);
        And and = new And(left, right);
        assertEquals("AND", and.getName());
        assertEquals(2, and.getChildren().size());
        assertEquals(left, and.getLeft());
        assertEquals(right, and.getRight());
    }

    @Test
    void orHasTwoChildrenAndExposesGetters() {
        Predicate left = eq("a", 1);
        Predicate right = eq("b", 2);
        Or or = new Or(left, right);
        assertEquals("OR", or.getName());
        assertEquals(2, or.getChildren().size());
        assertEquals(left, or.getLeft());
        assertEquals(right, or.getRight());
    }

    @Test
    void andToJavaKernelReturnsShadedAnd() {
        And and = new And(eq("a", 1), eq("b", 2));
        kerneljvm.io.delta.kernel.expressions.Expression shaded =
                DropinExpressionWrappers.toJavaKernel(and);
        assertTrue(shaded instanceof kerneljvm.io.delta.kernel.expressions.And);
        assertEquals(
                "AND", ((kerneljvm.io.delta.kernel.expressions.And) shaded).getName());
    }

    @Test
    void orToJavaKernelReturnsShadedOr() {
        Or or = new Or(eq("a", 1), eq("b", 2));
        kerneljvm.io.delta.kernel.expressions.Expression shaded =
                DropinExpressionWrappers.toJavaKernel(or);
        assertTrue(shaded instanceof kerneljvm.io.delta.kernel.expressions.Or);
        assertEquals("OR", ((kerneljvm.io.delta.kernel.expressions.Or) shaded).getName());
    }

    @Test
    void wrapDispatchesToAnd() {
        kerneljvm.io.delta.kernel.expressions.And shaded =
                new kerneljvm.io.delta.kernel.expressions.And(
                        (kerneljvm.io.delta.kernel.expressions.Predicate)
                                DropinExpressionWrappers.toJavaKernel(eq("a", 1)),
                        (kerneljvm.io.delta.kernel.expressions.Predicate)
                                DropinExpressionWrappers.toJavaKernel(eq("b", 2)));
        Expression wrapped = DropinExpressionWrappers.wrap(shaded);
        assertTrue(wrapped instanceof And);
    }

    @Test
    void wrapDispatchesToOr() {
        kerneljvm.io.delta.kernel.expressions.Or shaded =
                new kerneljvm.io.delta.kernel.expressions.Or(
                        (kerneljvm.io.delta.kernel.expressions.Predicate)
                                DropinExpressionWrappers.toJavaKernel(eq("a", 1)),
                        (kerneljvm.io.delta.kernel.expressions.Predicate)
                                DropinExpressionWrappers.toJavaKernel(eq("b", 2)));
        Expression wrapped = DropinExpressionWrappers.wrap(shaded);
        assertTrue(wrapped instanceof Or);
    }

    @Test
    void nestedAndOrRoundTripsThroughToJavaKernelAndWrap() {
        Predicate inner = new Or(eq("a", 1), eq("b", 2));
        And outer = new And((Predicate) inner, eq("c", 3));
        // Round trip: down to shaded then back up to standalone.
        Expression roundTripped =
                DropinExpressionWrappers.wrap(DropinExpressionWrappers.toJavaKernel(outer));
        assertTrue(roundTripped instanceof And);
        And rtAnd = (And) roundTripped;
        assertTrue(rtAnd.getLeft() instanceof Or);
        assertTrue(rtAnd.getRight() instanceof Predicate);
    }
}
