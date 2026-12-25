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

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ColumnTest {

    @Test
    void singleNameConstructor() {
        Column c = new Column("name");
        assertArrayEquals(new String[] {"name"}, c.getNames());
        assertTrue(c.getChildren().isEmpty());
    }

    @Test
    void multiNameConstructor() {
        Column c = new Column(new String[] {"outer", "inner"});
        assertArrayEquals(new String[] {"outer", "inner"}, c.getNames());
    }

    @Test
    void appendNestedFieldAppendsName() {
        Column c = new Column("outer");
        Column nested = c.appendNestedField("inner");
        assertArrayEquals(new String[] {"outer", "inner"}, nested.getNames());
        // Original is unchanged.
        assertArrayEquals(new String[] {"outer"}, c.getNames());
    }

    @Test
    void toStringQuotesEachNamePart() {
        Column c = new Column(new String[] {"a", "b"});
        assertEquals("column(`a`.`b`)", c.toString());
    }

    @Test
    void equalityMatchesNames() {
        assertEquals(new Column("a"), new Column("a"));
        assertEquals(new Column("a").hashCode(), new Column("a").hashCode());
        assertFalse(new Column("a").equals(new Column("b")));
    }

    @Test
    void toJavaKernelReturnsShadedColumn() {
        Column c = new Column("x");
        kerneljvm.io.delta.kernel.expressions.Column shaded =
                (kerneljvm.io.delta.kernel.expressions.Column)
                        DropinExpressionWrappers.toJavaKernel(c);
        assertArrayEquals(new String[] {"x"}, shaded.getNames());
    }
}
