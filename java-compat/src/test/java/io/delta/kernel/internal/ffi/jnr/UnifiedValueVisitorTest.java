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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.unified_kernel.expressions.Expression;
import io.delta.unified_kernel.expressions.Predicate;
import io.delta.unified_kernel.expressions.Scalar;
import io.delta.unified_kernel.schema.DataType;
import io.delta.kernel.visitor.schema.KernelSchemaVisitor;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import java.math.BigInteger;
import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Value conversion needs no native engine or binding-library state. */
class UnifiedValueVisitorTest {
    @Test
    void scanBuilderAdapterAcceptsPublicUnifiedInterface() {
        var arguments = new ArrayList<Object>();
        var delegate = (io.delta.unified_kernel.ScanBuilder) Proxy.newProxyInstance(
                getClass().getClassLoader(),
                new Class<?>[]{io.delta.unified_kernel.ScanBuilder.class},
                (proxy, method, args) -> {
                    arguments.add(args[0]);
                    return proxy;
                });
        var engine = unusedDependency(JnrEngine.class);
        var schema = new StructType().add("a", IntegerType.INTEGER);
        var adapter = new JnrScanBuilder(delegate, engine);
        assertSame(adapter, adapter.withReadSchema(schema));
        assertEquals(SchemaValueVisitor.convert(schema, KernelSchemaVisitor.INSTANCE),
                arguments.get(0));
        assertSame(adapter, adapter.withFilter("custom", (value, visitor) ->
                visitor.visitBooleanLiteral(true)));
        assertEquals(new Predicate.BooleanExpression(
                new Expression.Literal(new Scalar.BooleanValue(true))), arguments.get(1));
    }

    private <T> T unusedDependency(Class<T> type) {
        return type.cast(Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{type},
                (proxy, method, args) -> {
                    throw new AssertionError("Unexpected dependency call: " + method);
                }));
    }

    @Test
    void convertsNestedSchemaAndNullability() {
        var input = new StructType().add("items", new ArrayType(IntegerType.INTEGER, false), true);
        var output = SchemaValueVisitor.convert(input, KernelSchemaVisitor.INSTANCE);
        assertEquals("items", output.fields().get(0).name());
        assertEquals(true, output.fields().get(0).nullable());
        assertEquals(new DataType.Array(DataType.Primitive.INTEGER, false),
                output.fields().get(0).dataType());
    }

    @Test
    void invertedComparisonUsesRustPredicateShape() {
        var output = ExpressionValueVisitor.convert("ignored", (value, visitor) ->
                visitor.visitLePredicate(visitor.visitColumnReference(new String[]{"a", "b"}),
                        visitor.visitIntLiteral(7)));
        assertEquals(new Predicate.Not(new Predicate.Binary(Predicate.BinaryOp.GREATER_THAN,
                new Expression.Column(List.of("a", "b")),
                new Expression.Literal(new Scalar.IntegerValue(7)))), output);
    }

    @Test
    void decimalPreservesSignedHighAndUnsignedLowWords() {
        for (long high : new long[]{-1, 0, 1}) {
            var output = ExpressionValueVisitor.convert(high, (value, visitor) ->
                    visitor.visitEqPredicate(visitor.visitDecimalLiteral(value, -1L, 38, 2),
                            visitor.visitDecimalLiteral(value, -1L, 38, 2)));
            var expected = BigInteger.valueOf(high).shiftLeft(64)
                    .add(BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE));
            assertEquals(new Expression.Literal(new Scalar.DecimalValue(expected, 38, 2)),
                    ((Predicate.Binary) output).left());
        }
    }

    @Test
    void visitorFailurePreservesOriginalException() {
        var failure = new IllegalArgumentException("invalid expression");
        assertSame(failure, assertThrows(IllegalArgumentException.class, () ->
                ExpressionValueVisitor.convert("input", (value, visitor) -> {
                    throw failure;
                })));
    }

    @Test
    void convertsScalarLiteralsNullsAndOpaquePredicates() {
        Predicate.Opaque output = assertInstanceOf(Predicate.Opaque.class,
                ExpressionValueVisitor.convert("ignored", (value, visitor) -> {
                    long[] children = new long[] {
                        visitor.visitLongLiteral(9L),
                        visitor.visitShortLiteral((short) 8),
                        visitor.visitByteLiteral((byte) 7),
                        visitor.visitFloatLiteral(1.5F),
                        visitor.visitDoubleLiteral(2.5),
                        visitor.visitBooleanLiteral(true),
                        visitor.visitStringLiteral("value"),
                        visitor.visitDateLiteral(3),
                        visitor.visitTimestampLiteral(4L),
                        visitor.visitTimestampNtzLiteral(5L),
                        visitor.visitBinaryLiteral(new byte[] {6}),
                        visitor.visitNullLiteral(IntegerType.INTEGER),
                    };
                    return visitor.visitOpaquePredicate("all_values", children);
                }));

        assertEquals("all_values", output.name());
        assertEquals(new Expression.Literal(new Scalar.LongValue(9L)),
                output.expressions().get(0));
        assertEquals(new Expression.Literal(new Scalar.ShortValue((short) 8)),
                output.expressions().get(1));
        assertEquals(new Expression.Literal(new Scalar.ByteValue((byte) 7)),
                output.expressions().get(2));
        assertEquals(new Expression.Literal(new Scalar.FloatValue(1.5F)),
                output.expressions().get(3));
        assertEquals(new Expression.Literal(new Scalar.DoubleValue(2.5)),
                output.expressions().get(4));
        assertEquals(new Expression.Literal(new Scalar.BooleanValue(true)),
                output.expressions().get(5));
        assertEquals(new Expression.Literal(new Scalar.StringValue("value")),
                output.expressions().get(6));
        assertEquals(new Expression.Literal(new Scalar.DateValue(3)),
                output.expressions().get(7));
        assertEquals(new Expression.Literal(new Scalar.TimestampValue(4L)),
                output.expressions().get(8));
        assertEquals(new Expression.Literal(new Scalar.TimestampNtzValue(5L)),
                output.expressions().get(9));
        Scalar.BinaryValue binary = assertInstanceOf(Scalar.BinaryValue.class,
                assertInstanceOf(Expression.Literal.class, output.expressions().get(10)).value());
        assertArrayEquals(new byte[] {6}, binary.value());
        assertEquals(new Expression.Literal(new Scalar.NullValue(DataType.Primitive.INTEGER)),
                output.expressions().get(11));
        assertEquals(Optional.empty(), output.evaluator());
    }

    @Test
    void convertsBooleanJunctions() {
        Predicate output = ExpressionValueVisitor.convert("ignored", (value, visitor) -> {
            long column = visitor.visitColumnReference(new String[] {"id"});
            long literal = visitor.visitIntLiteral(1);
            long equals = visitor.visitEqPredicate(column, literal);
            long isNull = visitor.visitIsNullPredicate(column);
            long either = visitor.visitOr(new long[] {equals, isNull});
            return visitor.visitNotPredicate(either);
        });

        Predicate.Binary equals = new Predicate.Binary(Predicate.BinaryOp.EQUAL,
                new Expression.Column(List.of("id")),
                new Expression.Literal(new Scalar.IntegerValue(1)));
        Predicate.Unary isNull = new Predicate.Unary(Predicate.UnaryOp.IS_NULL,
                new Expression.Column(List.of("id")));
        assertEquals(new Predicate.Not(new Predicate.Junction(Predicate.JunctionOp.OR,
                List.of(equals, isNull))), output);
    }
}
