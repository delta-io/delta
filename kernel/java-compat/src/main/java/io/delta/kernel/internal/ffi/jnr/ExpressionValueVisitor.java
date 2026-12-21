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
import io.delta.kernel.visitor.expressions.ExpressionItemVisitor;
import io.delta.kernel.visitor.expressions.ExpressionVisitor;
import io.delta.kernel.visitor.schema.KernelSchemaVisitor;
import java.math.BigInteger;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Optional;

/** Converts legacy expression visitors to a unified expression tree before native entry. */
final class ExpressionValueVisitor implements ExpressionItemVisitor {
    private final List<Expression> expressions = new ArrayList<>();

    static <P> Predicate convert(P value, ExpressionVisitor<P> visitor) {
        ExpressionValueVisitor values = new ExpressionValueVisitor();
        return values.predicate(visitor.visit(value, values));
    }

    private long add(Expression value) {
        expressions.add(value);
        return expressions.size() - 1L;
    }

    private long add(Predicate value) {
        return add(new Expression.PredicateExpression(value));
    }

    private Expression expression(long id) {
        return expressions.get(Math.toIntExact(id));
    }

    private Predicate predicate(long id) {
        Expression value = expression(id);
        return value instanceof Expression.PredicateExpression nested
                ? nested.predicate() : new Predicate.BooleanExpression(value);
    }

    @Override
    public long visitIntLiteral(int value) {
        return add(new Expression.Literal(new Scalar.IntegerValue(value)));
    }

    @Override
    public long visitLongLiteral(long value) {
        return add(new Expression.Literal(new Scalar.LongValue(value)));
    }

    @Override
    public long visitShortLiteral(short value) {
        return add(new Expression.Literal(new Scalar.ShortValue(value)));
    }

    @Override
    public long visitByteLiteral(byte value) {
        return add(new Expression.Literal(new Scalar.ByteValue(value)));
    }

    @Override
    public long visitFloatLiteral(float value) {
        return add(new Expression.Literal(new Scalar.FloatValue(value)));
    }

    @Override
    public long visitDoubleLiteral(double value) {
        return add(new Expression.Literal(new Scalar.DoubleValue(value)));
    }

    @Override
    public long visitBooleanLiteral(boolean value) {
        return add(new Expression.Literal(new Scalar.BooleanValue(value)));
    }

    @Override
    public long visitStringLiteral(String value) {
        return add(new Expression.Literal(new Scalar.StringValue(value)));
    }

    @Override
    public long visitDateLiteral(int value) {
        return add(new Expression.Literal(new Scalar.DateValue(value)));
    }

    @Override
    public long visitTimestampLiteral(long value) {
        return add(new Expression.Literal(new Scalar.TimestampValue(value)));
    }

    @Override
    public long visitTimestampNtzLiteral(long value) {
        return add(new Expression.Literal(new Scalar.TimestampNtzValue(value)));
    }

    @Override
    public long visitBinaryLiteral(byte[] value) {
        return add(new Expression.Literal(new Scalar.BinaryValue(value)));
    }

    @Override
    public long visitDecimalLiteral(long high, long low, int precision, int scale) {
        BigInteger unsignedLow = BigInteger.valueOf(low).and(
                BigInteger.ONE.shiftLeft(64).subtract(BigInteger.ONE));
        BigInteger value = BigInteger.valueOf(high).shiftLeft(64).or(unsignedLow);
        return add(new Expression.Literal(new Scalar.DecimalValue(value, precision, scale)));
    }

    @Override
    public long visitNullLiteral(io.delta.kernel.types.DataType type) {
        var schema = new io.delta.kernel.types.StructType(List.of(
                new io.delta.kernel.types.StructField("value", type, true)));
        var converted = SchemaValueVisitor.convert(schema, KernelSchemaVisitor.INSTANCE);
        return add(new Expression.Literal(new Scalar.NullValue(
                converted.fields().get(0).dataType())));
    }

    @Override
    public long visitColumnReference(String[] parts) {
        return add(new Expression.Column(List.of(parts)));
    }

    private long binary(Predicate.BinaryOp op, long left, long right, boolean inverted) {
        Predicate value = new Predicate.Binary(op, expression(left), expression(right));
        return add(inverted ? new Predicate.Not(value) : value);
    }

    @Override
    public long visitEqPredicate(long left, long right) {
        return binary(Predicate.BinaryOp.EQUAL, left, right, false);
    }

    @Override
    public long visitNePredicate(long left, long right) {
        return binary(Predicate.BinaryOp.EQUAL, left, right, true);
    }

    @Override
    public long visitLtPredicate(long left, long right) {
        return binary(Predicate.BinaryOp.LESS_THAN, left, right, false);
    }

    @Override
    public long visitLePredicate(long left, long right) {
        return binary(Predicate.BinaryOp.GREATER_THAN, left, right, true);
    }

    @Override
    public long visitGtPredicate(long left, long right) {
        return binary(Predicate.BinaryOp.GREATER_THAN, left, right, false);
    }

    @Override
    public long visitGePredicate(long left, long right) {
        return binary(Predicate.BinaryOp.LESS_THAN, left, right, true);
    }

    @Override
    public long visitDistinctPredicate(long left, long right) {
        return binary(Predicate.BinaryOp.DISTINCT, left, right, false);
    }

    @Override
    public long visitInPredicate(long left, long right) {
        return binary(Predicate.BinaryOp.IN, left, right, false);
    }

    @Override
    public long visitNotPredicate(long value) {
        return add(new Predicate.Not(predicate(value)));
    }

    @Override
    public long visitIsNullPredicate(long value) {
        return add(new Predicate.Unary(Predicate.UnaryOp.IS_NULL, expression(value)));
    }

    @Override
    public long visitAnd(long[] children) {
        return add(new Predicate.Junction(Predicate.JunctionOp.AND,
                Arrays.stream(children).mapToObj(this::predicate).toList()));
    }

    @Override
    public long visitOr(long[] children) {
        return add(new Predicate.Junction(Predicate.JunctionOp.OR,
                Arrays.stream(children).mapToObj(this::predicate).toList()));
    }

    @Override
    public long visitOpaquePredicate(String name, long[] children) {
        return add(new Predicate.Opaque(name,
                Arrays.stream(children).mapToObj(this::expression).toList()));
    }

    @Override
    public long visitOpaquePredicate(String name, long[] children,
            io.delta.kernel.pruning.OpaqueEvalContext context) {
        var contextAdapter = (io.delta.kernel.internal.ffi.jnr.pruning.JnrOpaqueEvalContext)
                io.delta.kernel.pruning.OpaqueEvalContexts.spi(context);
        return add(new Predicate.Opaque(name,
                Arrays.stream(children).mapToObj(this::expression).toList(),
                Optional.of(contextAdapter.unifiedContext())));
    }
}
