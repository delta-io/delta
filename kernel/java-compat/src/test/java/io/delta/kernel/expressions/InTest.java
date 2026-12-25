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

import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class InTest {

    @Test
    void inPredicateConvertsToShadedIn() {
        Column col = new Column("a");
        List<Expression> values =
                Arrays.asList(Literal.ofInt(1), Literal.ofInt(2), Literal.ofInt(3));
        In in = new In(col, values);
        kerneljvm.io.delta.kernel.expressions.Expression shaded =
                DropinExpressionWrappers.toJavaKernel(in);
        assertNotNull(shaded);
        assertTrue(shaded instanceof kerneljvm.io.delta.kernel.expressions.In);
    }

    @Test
    void accessorsReturnWrapperTypes() {
        Column col = new Column("a");
        List<Expression> values = Arrays.asList(Literal.ofInt(10), Literal.ofInt(20));
        In in = new In(col, values);
        assertTrue(in.getValueExpression() instanceof Column);
        assertEquals(2, in.getInListElements().size());
        assertTrue(in.getInListElements().get(0) instanceof Literal);
    }

    @Test
    void wrapDispatchesToIn() {
        Column col = new Column("a");
        kerneljvm.io.delta.kernel.expressions.In shadedIn =
                new kerneljvm.io.delta.kernel.expressions.In(
                        DropinExpressionWrappers.toJavaKernel(col),
                        Arrays.asList(DropinExpressionWrappers.toJavaKernel(Literal.ofInt(1))));
        Expression wrapped = DropinExpressionWrappers.wrap(shadedIn);
        assertTrue(wrapped instanceof In);
    }
}
