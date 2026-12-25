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

import jnr.ffi.Pointer;
import io.delta.kernel.visitor.expressions.ExpressionItemVisitor;

/** Java expression adaptation; native expression construction lives in unified kernel. */
public final class JnrExpressionItemVisitor implements ExpressionItemVisitor {
    private final io.delta.unified_kernel.internal.expressions.ExpressionItemVisitor delegate;

    public JnrExpressionItemVisitor(Pointer state) {
        this(new io.delta.unified_kernel.internal.ffi.ExpressionItemVisitorAdapter(state));
    }

    JnrExpressionItemVisitor(
            io.delta.unified_kernel.internal.expressions.ExpressionItemVisitor delegate) {
        this.delegate = delegate;
    }

    @Override
    public long visitIntLiteral(
            int intValue) {
        return delegate.visitIntLiteral(intValue);
    }

    @Override
    public long visitLongLiteral(
            long longValue) {
        return delegate.visitLongLiteral(longValue);
    }

    @Override
    public long visitShortLiteral(
            short shortValue) {
        return delegate.visitShortLiteral(shortValue);
    }

    @Override
    public long visitByteLiteral(
            byte byteValue) {
        return delegate.visitByteLiteral(byteValue);
    }

    @Override
    public long visitFloatLiteral(
            float floatValue) {
        return delegate.visitFloatLiteral(floatValue);
    }

    @Override
    public long visitDoubleLiteral(
            double doubleValue) {
        return delegate.visitDoubleLiteral(doubleValue);
    }

    @Override
    public long visitBooleanLiteral(
            boolean booleanValue) {
        return delegate.visitBooleanLiteral(booleanValue);
    }

    @Override
    public long visitStringLiteral(
            String stringValue) {
        return delegate.visitStringLiteral(stringValue);
    }

    @Override
    public long visitDateLiteral(
            int daysSinceEpoch) {
        return delegate.visitDateLiteral(daysSinceEpoch);
    }

    @Override
    public long visitTimestampLiteral(
            long microsSinceEpoch) {
        return delegate.visitTimestampLiteral(microsSinceEpoch);
    }

    @Override
    public long visitTimestampNtzLiteral(
            long microsSinceEpoch) {
        return delegate.visitTimestampNtzLiteral(microsSinceEpoch);
    }

    @Override
    public long visitBinaryLiteral(
            byte[] value) {
        return delegate.visitBinaryLiteral(value);
    }

    @Override
    public long visitDecimalLiteral(
            long valueHi,
            long valueLo,
            int precision,
            int scale) {
        return delegate.visitDecimalLiteral(valueHi, valueLo, precision, scale);
    }

    @Override
    public long visitNullLiteral(
            io.delta.kernel.types.DataType dataType) {
        return delegate.visitNullLiteral(toKernelNullType(dataType));
    }

    @Override
    public long visitColumnReference(
            String[] parts) {
        return delegate.visitColumnReference(parts);
    }

    @Override
    public long visitEqPredicate(
            long leftId,
            long rightId) {
        return delegate.visitEqPredicate(leftId, rightId);
    }

    @Override
    public long visitNePredicate(
            long leftId,
            long rightId) {
        return delegate.visitNePredicate(leftId, rightId);
    }

    @Override
    public long visitLtPredicate(
            long leftId,
            long rightId) {
        return delegate.visitLtPredicate(leftId, rightId);
    }

    @Override
    public long visitLePredicate(
            long leftId,
            long rightId) {
        return delegate.visitLePredicate(leftId, rightId);
    }

    @Override
    public long visitGtPredicate(
            long leftId,
            long rightId) {
        return delegate.visitGtPredicate(leftId, rightId);
    }

    @Override
    public long visitGePredicate(
            long leftId,
            long rightId) {
        return delegate.visitGePredicate(leftId, rightId);
    }

    @Override
    public long visitDistinctPredicate(
            long leftId,
            long rightId) {
        return delegate.visitDistinctPredicate(leftId, rightId);
    }

    @Override
    public long visitInPredicate(
            long leftId,
            long rightId) {
        return delegate.visitInPredicate(leftId, rightId);
    }

    @Override
    public long visitNotPredicate(
            long innerId) {
        return delegate.visitNotPredicate(innerId);
    }

    @Override
    public long visitIsNullPredicate(
            long innerId) {
        return delegate.visitIsNullPredicate(innerId);
    }

    @Override
    public long visitAnd(
            long[] children) {
        return delegate.visitAnd(children);
    }

    @Override
    public long visitOr(
            long[] children) {
        return delegate.visitOr(children);
    }

    @Override
    public long visitOpaquePredicate(
            String name,
            long[] childIds) {
        return delegate.visitOpaquePredicate(name, childIds);
    }

    @Override
    public long visitOpaquePredicate(
            String name,
            long[] childIds,
            io.delta.kernel.pruning.OpaqueEvalContext evalContext) {
        return delegate.visitOpaquePredicate(name, childIds, io.delta.kernel.pruning.OpaqueEvalContexts.spi(evalContext));
    }

    private static io.delta.unified_kernel.schema.DataType toKernelNullType(
            io.delta.kernel.types.DataType type) {
        int precision = 0;
        int scale = 0;
        if (type instanceof io.delta.kernel.types.DecimalType decimal) {
            precision = decimal.getPrecision();
            scale = decimal.getScale();
        }
        return io.delta.unified_kernel.internal.ffi.KernelNullTypeTag.toDataType(
            KernelNullTypeTag.fromDataType(type), precision, scale);
    }
}
