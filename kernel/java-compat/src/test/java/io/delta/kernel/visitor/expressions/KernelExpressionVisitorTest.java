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

import io.delta.kernel.expressions.AlwaysFalse;
import io.delta.kernel.expressions.AlwaysTrue;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.CollationIdentifier;

import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link KernelExpressionVisitor}. Uses a recording
 * {@link ExpressionItemVisitor} to verify the visitor produces the
 * correct callback sequence for {@code io.delta.kernel.expressions} expression trees.
 */
@BackendParameterized
class KernelExpressionVisitorTest {

    private final KernelExpressionVisitor visitor = KernelExpressionVisitor.INSTANCE;

    // === Simple predicates =======================================================

    @Test
    void testEqualityPredicate() {
        Predicate eq = new Predicate("=", new Column("id"), Literal.ofInt(42));
        RecordingVisitor rec = new RecordingVisitor();
        long result = visitor.visit(eq, rec);

        assertEquals(3, result); // 3 nodes visited
        assertEquals(List.of("columnRef([id])", "intLiteral(42)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testLessThanPredicate() {
        Predicate lt = new Predicate("<", new Column("age"), Literal.ofLong(18L));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(lt, rec);

        assertEquals(List.of("columnRef([age])", "longLiteral(18)", "lt(1,2)"), rec.calls);
    }

    @Test
    void testLessThanOrEqual() {
        Predicate lte = new Predicate("<=", new Column("age"), Literal.ofInt(65));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(lte, rec);

        assertEquals(List.of("columnRef([age])", "intLiteral(65)", "le(1,2)"), rec.calls);
    }

    @Test
    void testGreaterThan() {
        Predicate gt = new Predicate(">", new Column("count"), Literal.ofLong(0L));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(gt, rec);

        assertEquals(List.of("columnRef([count])", "longLiteral(0)", "gt(1,2)"), rec.calls);
    }

    @Test
    void testGreaterThanOrEqual() {
        Predicate gte = new Predicate(">=", new Column("score"), Literal.ofDouble(9.5));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(gte, rec);

        assertEquals(List.of("columnRef([score])", "doubleLiteral(9.5)", "ge(1,2)"), rec.calls);
    }

    @Test
    void testIsNotDistinctFrom() {
        Predicate distinct = new Predicate("IS NOT DISTINCT FROM",
            new Column("a"), Literal.ofInt(1));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(distinct, rec);

        // IS NOT DISTINCT FROM desugars to NOT(DISTINCT(a, b))
        assertEquals(List.of("columnRef([a])", "intLiteral(1)", "distinct(1,2)", "not(3)"), rec.calls);
    }

    @Test
    void testInPredicateSingleValue() {
        Predicate in = new Predicate("IN", new Column("status"), Literal.ofString("active"));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(in, rec);

        assertEquals(List.of("columnRef([status])", "stringLiteral(active)", "eq(1,2)"), rec.calls);
    }

    // === Logical operators =======================================================

    @Test
    void testAndPredicate() {
        Predicate left = new Predicate("=", new Column("a"), Literal.ofInt(1));
        Predicate right = new Predicate("=", new Column("b"), Literal.ofInt(2));
        Predicate and = new Predicate("AND", Arrays.asList(left, right));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(and, rec);

        assertEquals(List.of(
            "columnRef([a])", "intLiteral(1)", "eq(1,2)",
            "columnRef([b])", "intLiteral(2)", "eq(4,5)",
            "and([3, 6])"
        ), rec.calls);
    }

    @Test
    void testOrPredicate() {
        Predicate left = new Predicate("=", new Column("x"), Literal.ofString("a"));
        Predicate right = new Predicate("=", new Column("x"), Literal.ofString("b"));
        Predicate or = new Predicate("OR", Arrays.asList(left, right));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(or, rec);

        assertEquals(List.of(
            "columnRef([x])", "stringLiteral(a)", "eq(1,2)",
            "columnRef([x])", "stringLiteral(b)", "eq(4,5)",
            "or([3, 6])"
        ), rec.calls);
    }

    @Test
    void testNotPredicate() {
        Predicate inner = new Predicate("=", new Column("flag"), Literal.ofBoolean(true));
        Predicate not = new Predicate("NOT", inner);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(not, rec);

        assertEquals(List.of(
            "columnRef([flag])", "booleanLiteral(true)", "eq(1,2)",
            "not(3)"
        ), rec.calls);
    }

    @Test
    void testIsNullPredicate() {
        Predicate isNull = new Predicate("IS_NULL", new Column("val"));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(isNull, rec);

        assertEquals(List.of("columnRef([val])", "isNull(1)"), rec.calls);
    }

    @Test
    void testAndWithThreeChildren() {
        Predicate a = new Predicate("=", new Column("x"), Literal.ofInt(1));
        Predicate b = new Predicate("=", new Column("y"), Literal.ofInt(2));
        Predicate c = new Predicate("=", new Column("z"), Literal.ofInt(3));
        Predicate and = new Predicate("AND", Arrays.asList(a, b, c));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(and, rec);

        assertEquals(List.of(
            "columnRef([x])", "intLiteral(1)", "eq(1,2)",
            "columnRef([y])", "intLiteral(2)", "eq(4,5)",
            "columnRef([z])", "intLiteral(3)", "eq(7,8)",
            "and([3, 6, 9])"
        ), rec.calls);
    }

    @Test
    void testDeeplyNestedExpression() {
        // NOT(AND(a = 1, OR(b = 2, IS_NULL(c))))
        Predicate eq1 = new Predicate("=", new Column("a"), Literal.ofInt(1));
        Predicate eq2 = new Predicate("=", new Column("b"), Literal.ofInt(2));
        Predicate isNull = new Predicate("IS_NULL", new Column("c"));
        Predicate or = new Predicate("OR", Arrays.asList(eq2, isNull));
        Predicate and = new Predicate("AND", Arrays.asList(eq1, or));
        Predicate not = new Predicate("NOT", and);
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(not, rec);

        assertEquals(List.of(
            "columnRef([a])", "intLiteral(1)", "eq(1,2)",       // a = 1
            "columnRef([b])", "intLiteral(2)", "eq(4,5)",       // b = 2
            "columnRef([c])", "isNull(7)",                      // IS_NULL(c)
            "or([6, 8])",                                      // OR(b=2, IS_NULL(c))
            "and([3, 9])",                                     // AND(a=1, OR(...))
            "not(10)"                                         // NOT(AND(...))
        ), rec.calls);
    }

    // === Constant predicates =====================================================

    @Test
    void testAlwaysTrue() {
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(AlwaysTrue.ALWAYS_TRUE, rec);

        assertEquals(List.of("booleanLiteral(true)"), rec.calls);
    }

    @Test
    void testAlwaysFalse() {
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(AlwaysFalse.ALWAYS_FALSE, rec);

        assertEquals(List.of("booleanLiteral(false)"), rec.calls);
    }

    // === IS_NOT_NULL ==============================================================

    @Test
    void testIsNotNullPredicate() {
        Predicate isNotNull = new Predicate("IS_NOT_NULL", new Column("val"));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(isNotNull, rec);

        // IS_NOT_NULL desugars to NOT(IS_NULL(x))
        assertEquals(List.of("columnRef([val])", "isNull(1)", "not(2)"), rec.calls);
    }

    // === IN predicate desugaring ==================================================

    @Test
    void testInPredicateTwoValues() {
        Predicate in = new Predicate("IN", Arrays.asList(
            new Column("x"), Literal.ofInt(1), Literal.ofInt(2)));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(in, rec);

        assertEquals(List.of(
            "columnRef([x])", "intLiteral(1)", "eq(1,2)",
            "columnRef([x])", "intLiteral(2)", "eq(4,5)",
            "or([3, 6])"
        ), rec.calls);
    }

    @Test
    void testInPredicateThreeValues() {
        Predicate in = new Predicate("IN", Arrays.asList(
            new Column("status"),
            Literal.ofString("a"),
            Literal.ofString("b"),
            Literal.ofString("c")));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(in, rec);

        assertEquals(List.of(
            "columnRef([status])", "stringLiteral(a)", "eq(1,2)",
            "columnRef([status])", "stringLiteral(b)", "eq(4,5)",
            "columnRef([status])", "stringLiteral(c)", "eq(7,8)",
            "or([3, 6, 9])"
        ), rec.calls);
    }

    @Test
    void testInPredicateWithoutValuesThrows() {
        Predicate in = new Predicate("IN", Arrays.asList(new Column("x")));
        IllegalArgumentException exception = assertThrows(
            IllegalArgumentException.class,
            () -> visitor.visit(in, new RecordingVisitor()));

        assertEquals(
            "IN requires a value and at least one element, got 1 children",
            exception.getMessage());
    }

    // === Collation guard ==========================================================

    @Test
    void testCollationThrows() {
        Predicate collated = new Predicate("=",
            new Column("name"), Literal.ofString("test"),
            CollationIdentifier.fromString("SPARK.UTF8_BINARY"));
        RecordingVisitor rec = new RecordingVisitor();
        assertThrows(UnsupportedOperationException.class, () -> visitor.visit(collated, rec));
    }

    // === All literal types =======================================================

    @Test
    void testAllLiteralTypes() {
        RecordingVisitor rec = new RecordingVisitor();

        // Each literal in a trivial equality predicate
        assertLiteral(rec, Literal.ofBoolean(false), "booleanLiteral(false)");
        assertLiteral(rec, Literal.ofByte((byte) 7), "byteLiteral(7)");
        assertLiteral(rec, Literal.ofShort((short) 256), "shortLiteral(256)");
        assertLiteral(rec, Literal.ofInt(100), "intLiteral(100)");
        assertLiteral(rec, Literal.ofLong(999L), "longLiteral(999)");
        assertLiteral(rec, Literal.ofFloat(1.5f), "floatLiteral(1.5)");
        assertLiteral(rec, Literal.ofDouble(3.14), "doubleLiteral(3.14)");
        assertLiteral(rec, Literal.ofString("hello"), "stringLiteral(hello)");
    }

    private void assertLiteral(RecordingVisitor rec, Literal lit, String expected) {
        rec.calls.clear();
        Predicate eq = new Predicate("=", new Column("c"), lit);
        visitor.visit(eq, rec);
        assertEquals(expected, rec.calls.get(1)); // index 1 is the literal (0 is the column)
    }

    // === Error cases ==============================================================

    @Test
    void testNullLiteral() {
        Predicate eq = new Predicate("=", new Column("c"), Literal.ofNull(
            io.delta.kernel.types.IntegerType.INTEGER));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(
            List.of("columnRef([c])", "nullLiteral(IntegerType)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testUnknownEngineOperatorThrowsOnInstance() {
        // INSTANCE rejects engine-defined operators it has no built-in handler
        // for, so callers don't silently lose pruning. Use withEvalContext(...)
        // or permissive() to opt in.
        Predicate custom = new Predicate("MY_CUSTOM_OP", new Column("name"), Literal.ofString("x"));
        RecordingVisitor rec = new RecordingVisitor();
        assertThrows(UnsupportedOperationException.class, () -> visitor.visit(custom, rec));
    }

    @Test
    void testBuiltinStringOperatorRoutesThroughEvalContextOnInstance() {
        // LIKE / STARTS_WITH / ... are built-in string ops: INSTANCE routes them
        // through the built-in eval context (opaqueEval), so they prune/evaluate
        // on the FFI backend without the caller supplying a context.
        Predicate like = new Predicate("LIKE", new Column("name"), Literal.ofString("%foo%"));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(like, rec);
        assertEquals(
            List.of("columnRef([name])", "stringLiteral(%foo%)", "opaqueEval(LIKE,[1, 2])"),
            rec.calls);
    }

    @Test
    void testUnknownEngineOperatorRoutesToBareOpaqueOnPermissive() {
        // permissive() routes engine-defined operators with no built-in handler
        // as bare opaque nodes (no pruning, kernel keeps every file).
        Predicate custom = new Predicate("MY_CUSTOM_OP", new Column("name"), Literal.ofString("x"));
        RecordingVisitor rec = new RecordingVisitor();
        KernelExpressionVisitor.permissive().visit(custom, rec);
        assertEquals(
            List.of("columnRef([name])", "stringLiteral(x)", "opaque(MY_CUSTOM_OP,[1, 2])"),
            rec.calls);
    }

    @Test
    void testNestedColumnParts() {
        Column nested = new Column(new String[]{"address", "city"});
        Predicate eq = new Predicate("=", nested, Literal.ofString("SF"));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(
            List.of("columnRef([address, city])", "stringLiteral(SF)", "eq(1,2)"), rec.calls);
    }

    // Regression: a field name containing a '.' must reach the visitor as one
    // part, not be re-split (parity with the Rust-side round-trip test).
    @Test
    void testColumnFieldNameContainingPeriod() {
        Column nested = new Column(new String[]{"weird.col", "sub"});
        Predicate eq = new Predicate("=", nested, Literal.ofInt(1));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(
            List.of("columnRef([weird.col, sub])", "intLiteral(1)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testDateLiteral() {
        Predicate eq = new Predicate("=", new Column("d"), Literal.ofDate(19000));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(List.of("columnRef([d])", "dateLiteral(19000)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testTimestampLiteral() {
        Predicate eq = new Predicate("=", new Column("ts"), Literal.ofTimestamp(1700000000000000L));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(List.of("columnRef([ts])", "timestampLiteral(1700000000000000)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testTimestampNtzLiteral() {
        Predicate eq = new Predicate("=", new Column("ts"), Literal.ofTimestampNtz(1700000000000000L));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(List.of("columnRef([ts])", "timestampNtzLiteral(1700000000000000)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testBinaryLiteral() {
        Predicate eq = new Predicate("=", new Column("b"), Literal.ofBinary(new byte[]{1, 2, 3}));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(List.of("columnRef([b])", "binaryLiteral([1, 2, 3])", "eq(1,2)"), rec.calls);
    }

    @Test
    void testDecimalLiteral() {
        Predicate eq = new Predicate("=", new Column("d"),
            Literal.ofDecimal(new java.math.BigDecimal("12.345"), 5, 3));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(List.of("columnRef([d])", "decimalLiteral(0,12345,5,3)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testDecimalNullLiteral() {
        Predicate eq = new Predicate("=", new Column("x"),
            Literal.ofNull(new io.delta.kernel.types.DecimalType(10, 2)));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(eq, rec);
        assertEquals(
            List.of("columnRef([x])", "nullLiteral(DecimalType)", "eq(1,2)"), rec.calls);
    }

    @Test
    void testNePredicateOperator() {
        Predicate ne = new Predicate("!=", new Column("x"), Literal.ofInt(10));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(ne, rec);
        assertEquals(List.of("columnRef([x])", "intLiteral(10)", "ne(1,2)"), rec.calls);
    }

    @Test
    void testDistinctPredicateOperator() {
        Predicate distinct = new Predicate("DISTINCT", new Column("x"), Literal.ofInt(10));
        RecordingVisitor rec = new RecordingVisitor();
        visitor.visit(distinct, rec);
        assertEquals(List.of("columnRef([x])", "intLiteral(10)", "distinct(1,2)"), rec.calls);
    }

    // === Recording visitor ========================================================

    /**
     * Records each callback as a string for assertion. Returns monotonically
     * increasing IDs (1, 2, 3, ...) from each visit method.
     */
    private static class RecordingVisitor implements ExpressionItemVisitor {
        final List<String> calls = new ArrayList<>();
        private long nextId = 1;

        private long record(String call) {
            calls.add(call);
            return nextId++;
        }

        @Override public long visitIntLiteral(int v) { return record("intLiteral(" + v + ")"); }
        @Override public long visitLongLiteral(long v) { return record("longLiteral(" + v + ")"); }
        @Override public long visitShortLiteral(short v) { return record("shortLiteral(" + v + ")"); }
        @Override public long visitByteLiteral(byte v) { return record("byteLiteral(" + v + ")"); }
        @Override public long visitFloatLiteral(float v) { return record("floatLiteral(" + v + ")"); }
        @Override public long visitDoubleLiteral(double v) { return record("doubleLiteral(" + v + ")"); }
        @Override public long visitBooleanLiteral(boolean v) { return record("booleanLiteral(" + v + ")"); }
        @Override public long visitStringLiteral(String v) { return record("stringLiteral(" + v + ")"); }
        @Override public long visitDateLiteral(int v) { return record("dateLiteral(" + v + ")"); }
        @Override public long visitTimestampLiteral(long v) { return record("timestampLiteral(" + v + ")"); }
        @Override public long visitTimestampNtzLiteral(long v) { return record("timestampNtzLiteral(" + v + ")"); }
        @Override public long visitBinaryLiteral(byte[] v) { return record("binaryLiteral(" + java.util.Arrays.toString(v) + ")"); }
        @Override public long visitDecimalLiteral(long hi, long lo, int p, int s) { return record("decimalLiteral(" + hi + "," + lo + "," + p + "," + s + ")"); }
        @Override public long visitNullLiteral(io.delta.kernel.types.DataType dataType) {
            return record("nullLiteral(" + dataType.getClass().getSimpleName() + ")");
        }
        @Override public long visitColumnReference(String[] parts) { return record("columnRef(" + Arrays.toString(parts) + ")"); }
        @Override public long visitEqPredicate(long l, long r) { return record("eq(" + l + "," + r + ")"); }
        @Override public long visitNePredicate(long l, long r) { return record("ne(" + l + "," + r + ")"); }
        @Override public long visitLtPredicate(long l, long r) { return record("lt(" + l + "," + r + ")"); }
        @Override public long visitLePredicate(long l, long r) { return record("le(" + l + "," + r + ")"); }
        @Override public long visitGtPredicate(long l, long r) { return record("gt(" + l + "," + r + ")"); }
        @Override public long visitGePredicate(long l, long r) { return record("ge(" + l + "," + r + ")"); }
        @Override public long visitDistinctPredicate(long l, long r) { return record("distinct(" + l + "," + r + ")"); }
        @Override public long visitInPredicate(long l, long r) { return record("in(" + l + "," + r + ")"); }
        @Override public long visitNotPredicate(long i) { return record("not(" + i + ")"); }
        @Override public long visitIsNullPredicate(long i) { return record("isNull(" + i + ")"); }
        @Override public long visitAnd(long[] c) { return record("and(" + Arrays.toString(c) + ")"); }
        @Override public long visitOr(long[] c) { return record("or(" + Arrays.toString(c) + ")"); }

        @Override
        public long visitOpaquePredicate(String name, long[] childIds) {
            return record("opaque(" + name + "," + Arrays.toString(childIds) + ")");
        }

        @Override
        public long visitOpaquePredicate(
                String name, long[] childIds, io.delta.kernel.pruning.OpaqueEvalContext evalContext) {
            return record("opaqueEval(" + name + "," + Arrays.toString(childIds) + ")");
        }
    }
}
