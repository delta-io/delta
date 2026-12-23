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

package io.delta.kernel.visitor.expressions;

/**
 * An ExpressionVisitor is responsible for calling the appropriate methods of this interface
 */
public interface ExpressionItemVisitor {
    long visitIntLiteral(int intValue);
    long visitLongLiteral(long longValue);
    long visitShortLiteral(short shortValue);
    long visitByteLiteral(byte byteValue);
    long visitFloatLiteral(float floatValue);
    long visitDoubleLiteral(double doubleValue);
    long visitBooleanLiteral(boolean booleanValue);
    long visitStringLiteral(String stringValue);

    /** Visit a date literal (days since 1970-01-01). */
    long visitDateLiteral(int daysSinceEpoch);

    /** Visit a timestamp literal (microseconds since 1970-01-01 00:00:00 UTC). */
    long visitTimestampLiteral(long microsSinceEpoch);

    /** Visit a timestamp without timezone literal (microseconds since 1970-01-01 00:00:00). */
    long visitTimestampNtzLiteral(long microsSinceEpoch);

    /**
     * Visit a binary literal.
     * @param value the raw bytes
     */
    long visitBinaryLiteral(byte[] value);

    /**
     * Visit a decimal literal represented as a 128-bit integer split into high and low 64-bit
     * parts. May throw if the precision/scale combination is invalid.
     *
     * <p>The unscaled value is represented as a two's complement 128-bit integer
     * split into high and low 64-bit halves. For values narrower than 128 bits,
     * {@code valueHi} must contain the sign extension of {@code valueLo}.
     *
     * @param valueHi  upper 64 bits of the 128-bit unscaled value
     * @param valueLo  lower 64 bits of the 128-bit unscaled value
     * @param precision number of digits
     * @param scale     number of digits after decimal point
     */
    long visitDecimalLiteral(long valueHi, long valueLo, int precision, int scale);

    /** Visit a null literal with its data type. */
    long visitNullLiteral(io.delta.kernel.types.DataType dataType);

    long visitColumnReference(String[] parts);

    long visitEqPredicate(long leftId, long rightId);
    long visitNePredicate(long leftId, long rightId);
    long visitLtPredicate(long leftId, long rightId);
    long visitLePredicate(long leftId, long rightId);
    long visitGtPredicate(long leftId, long rightId);
    long visitGePredicate(long leftId, long rightId);

    long visitDistinctPredicate(long leftId, long rightId);
    long visitInPredicate(long leftId, long rightId);

    long visitNotPredicate(long innerId);
    long visitIsNullPredicate(long innerId);

    long visitAnd(long[] children);
    long visitOr(long[] children);

    /**
     * Visit an engine-defined opaque predicate operator without an
     * evaluation context. The Rust kernel builds a {@code Predicate::Opaque}
     * carrying {@code name} and the listed children but with no callback
     * attached -- kernel cannot dispatch evaluation back to the engine, so
     * the predicate keeps every file and row at scan time. Useful when the
     * caller only needs the predicate represented in the kernel tree (e.g.
     * for column projection inference) but doesn't need pruning.
     *
     * @param name      operator name (e.g. {@code "LIKE"}, {@code "STARTS_WITH"}).
     * @param childIds  child expression IDs already produced by this visitor.
     */
    long visitOpaquePredicate(String name, long[] childIds);

    /**
     * Visit an engine-defined opaque predicate and attach
     * {@code evalContext} so kernel can dispatch row-time and stats-time
     * evaluation back to the engine's {@code OpaqueEvalHandler}.
     * Implementations route through the kernel's
     * {@code visit_predicate_opaque_with_eval} builder.
     */
    long visitOpaquePredicate(
            String name,
            long[] childIds,
            io.delta.kernel.pruning.OpaqueEvalContext evalContext);
}
