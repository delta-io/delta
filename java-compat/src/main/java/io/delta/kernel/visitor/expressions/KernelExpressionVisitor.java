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

import io.delta.kernel.pruning.OpaqueEvalContext;
import io.delta.kernel.pruning.builtin.BuiltinStringPredicateHandlers;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Expression;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.logging.Logger;

/**
 * An {@link ExpressionVisitor} that walks {@code io.delta.kernel.expressions.*} expression
 * trees ({@link Predicate}, {@link Literal}, {@link Column}) and translates them
 * into {@link ExpressionItemVisitor} callbacks for the Rust FFI layer.
 *
 * <p>This bridges the two expression models: the {@code io.delta.kernel.expressions.*} model
 * uses concrete AST types, while the Rust kernel uses a visitor callback pattern. Callers who
 * already have those expressions can use this visitor directly:
 *
 * <pre>{@code
 * Predicate filter = new Predicate("=", new Column("id"), Literal.ofInt(42));
 * Scan scan = snapshot.getScanBuilder()
 *     .withFilter(filter, KernelExpressionVisitor.INSTANCE)
 *     .build();
 * }</pre>
 *
 * @see ExpressionVisitor
 * @see ExpressionItemVisitor
 */
public class KernelExpressionVisitor implements ExpressionVisitor<Predicate> {

    private static final Logger LOG = Logger.getLogger(KernelExpressionVisitor.class.getName());
    private static final Set<String> WARNED_NO_PRUNING = ConcurrentHashMap.newKeySet();

    /**
     * Shared instance. The built-in string ops ({@code STARTS_WITH},
     * {@code ENDS_WITH}, {@code CONTAINS}, {@code LIKE}) are auto-routed through
     * {@link io.delta.kernel.pruning.builtin.BuiltinStringPredicateHandlers} with pruning
     * enabled. Any other engine-defined predicate the kernel has no native
     * operator for is rejected: translating it without an {@link OpaqueEvalContext}
     * would silently disable pruning, so the throw is preserved as a load-bearing
     * signal for callers that need pushdown.
     *
     * <p>Pick the right variant for your use case:
     * <ul>
     *   <li>{@link #withEvalContext} -- pruning enabled, engine handler dispatched.
     *   <li>{@link #permissive()} -- routes engine-defined predicates with no
     *       built-in handler as bare opaque nodes; kernel keeps every file. Use
     *       only when you have an engine-side row filter and just need the
     *       predicate in the kernel tree (e.g. for column projection).
     * </ul>
     */
    public static final KernelExpressionVisitor INSTANCE =
        new KernelExpressionVisitor(null, /* permissive = */ false);

    private final OpaqueEvalContext evalContext;
    /** When true, engine-defined predicates route through bare opaque (no pruning). */
    private final boolean permissive;

    private KernelExpressionVisitor(OpaqueEvalContext evalContext, boolean permissive) {
        this.evalContext = evalContext;
        this.permissive = permissive;
    }

    /**
     * Build a visitor that attaches {@code evalContext} to every opaque
     * predicate it dispatches. The same context can be shared across
     * multiple scans; callers own the context lifecycle and must close it
     * when done.
     */
    public static KernelExpressionVisitor withEvalContext(OpaqueEvalContext evalContext) {
        if (evalContext == null) {
            throw new NullPointerException(
                "evalContext is null; use KernelExpressionVisitor.INSTANCE or "
                    + "KernelExpressionVisitor.permissive() for the no-context case");
        }
        return new KernelExpressionVisitor(evalContext, /* permissive = */ false);
    }

    /**
     * Build a visitor that routes engine-defined predicates with no built-in
     * handler as bare opaque nodes with no eval context: kernel keeps every file,
     * so callers must apply their own row filter downstream. Emits a one-shot
     * warning per op name so the loss of pruning is observable in logs. The
     * built-in string ops ({@code STARTS_WITH}, {@code ENDS_WITH},
     * {@code CONTAINS}, {@code LIKE}) are still pruned via the built-in handlers.
     */
    public static KernelExpressionVisitor permissive() {
        return new KernelExpressionVisitor(null, /* permissive = */ true);
    }

    @Override
    public long visit(Predicate predicate, ExpressionItemVisitor v) {
        return visitExpression(predicate, v);
    }

    private long visitExpression(Expression expr, ExpressionItemVisitor v) {
        if (expr instanceof Literal lit) {
            return visitLiteral(lit, v);
        } else if (expr instanceof Column col) {
            return visitColumn(col, v);
        } else if (expr instanceof Predicate pred) {
            return visitPredicate(pred, v);
        }
        throw new UnsupportedOperationException(
            "Unsupported expression type: " + expr.getClass().getName());
    }

    // === Literals ================================================================

    private long visitLiteral(Literal lit, ExpressionItemVisitor v) {
        if (lit.getValue() == null) {
            return v.visitNullLiteral(lit.getDataType());
        }
        DataType dt = lit.getDataType();
        if (dt instanceof BooleanType) {
            return v.visitBooleanLiteral((Boolean) lit.getValue());
        } else if (dt instanceof ByteType) {
            return v.visitByteLiteral((Byte) lit.getValue());
        } else if (dt instanceof ShortType) {
            return v.visitShortLiteral((Short) lit.getValue());
        } else if (dt instanceof IntegerType) {
            return v.visitIntLiteral((Integer) lit.getValue());
        } else if (dt instanceof LongType) {
            return v.visitLongLiteral((Long) lit.getValue());
        } else if (dt instanceof FloatType) {
            return v.visitFloatLiteral((Float) lit.getValue());
        } else if (dt instanceof DoubleType) {
            return v.visitDoubleLiteral((Double) lit.getValue());
        } else if (dt instanceof StringType) {
            return v.visitStringLiteral((String) lit.getValue());
        } else if (dt instanceof DateType) {
            return v.visitDateLiteral((Integer) lit.getValue());
        } else if (dt instanceof TimestampType) {
            return v.visitTimestampLiteral((Long) lit.getValue());
        } else if (dt instanceof TimestampNTZType) {
            return v.visitTimestampNtzLiteral((Long) lit.getValue());
        } else if (dt instanceof BinaryType) {
            return v.visitBinaryLiteral((byte[]) lit.getValue());
        } else if (dt instanceof DecimalType decType) {
            BigDecimal bd = (BigDecimal) lit.getValue();
            BigInteger unscaled = bd.unscaledValue();
            // Encode decimal as signed 128-bit two's-complement split into high/low 64-bit parts.
            long lo = unscaled.longValue();
            long hi = unscaled.shiftRight(64).longValue();
            return v.visitDecimalLiteral(hi, lo, decType.getPrecision(), decType.getScale());
        }
        throw new UnsupportedOperationException(
            "Unsupported literal data type: " + dt.getClass().getSimpleName());
    }

    // === Column references =======================================================

    private long visitColumn(Column col, ExpressionItemVisitor v) {
        return v.visitColumnReference(col.getNames());
    }

    // === Predicates ==============================================================

    private long visitPredicate(Predicate pred, ExpressionItemVisitor v) {
        if (pred.getCollationIdentifier().isPresent()) {
            throw new UnsupportedOperationException(
                "Collation is not supported by the Rust kernel FFI: "
                    + pred.getCollationIdentifier().get());
        }
        return switch (pred.getName()) {
            // Binary comparison operators
            case "=" -> binary(pred, v, v::visitEqPredicate);
            case "<" -> binary(pred, v, v::visitLtPredicate);
            case "<=" -> binary(pred, v, v::visitLePredicate);
            case ">" -> binary(pred, v, v::visitGtPredicate);
            case ">=" -> binary(pred, v, v::visitGePredicate);
            // Rust accepts an explicit "!=" node when callers construct one directly.
            case "!=" -> binary(pred, v, v::visitNePredicate);
            // Rust models IS DISTINCT FROM with a dedicated DISTINCT predicate node.
            case "DISTINCT" -> binary(pred, v, v::visitDistinctPredicate);
            // Rust's visitDistinctPredicate implements IS DISTINCT FROM (null-safe
            // inequality). "IS NOT DISTINCT FROM" is the inverse, so we
            // desugar to NOT(DISTINCT(a, b)).
            case "IS NOT DISTINCT FROM" -> {
                long inner = binary(pred, v, v::visitDistinctPredicate);
                yield v.visitNotPredicate(inner);
            }
            // Desugar to EQ/OR; see in() TODO(kernel-rs) for native IN follow-up.
            case "IN" -> in(pred, v);

            // Unary operators
            case "NOT" -> v.visitNotPredicate(visitExpression(pred.getChildren().get(0), v));
            case "IS_NULL" -> v.visitIsNullPredicate(visitExpression(pred.getChildren().get(0), v));
            case "IS_NOT_NULL" -> {
                long inner = visitExpression(pred.getChildren().get(0), v);
                yield v.visitNotPredicate(v.visitIsNullPredicate(inner));
            }

            // Logical operators
            case "AND" -> variadic(pred, v, v::visitAnd);
            case "OR" -> variadic(pred, v, v::visitOr);

            // Constant predicates
            case "ALWAYS_TRUE" -> v.visitBooleanLiteral(true);
            case "ALWAYS_FALSE" -> v.visitBooleanLiteral(false);

            // Engine-defined predicates (LIKE, STARTS_WITH, ...) have no native
            // kernel operator. Three dispatch policies depending on visitor
            // construction: throw (INSTANCE), route with eval context, or
            // route as bare opaque (permissive).
            default -> opaque(pred, v);
        };
    }

    /**
     * Op names the built-in string handlers cover. Computed at class load with no
     * native resources, so checking membership never forces the context to build.
     */
    private static final Set<String> BUILTIN_OPS =
        BuiltinStringPredicateHandlers.handlers().keySet();

    private long opaque(Predicate pred, ExpressionItemVisitor v) {
        // An explicit user context always wins.
        if (evalContext != null) {
            return v.visitOpaquePredicate(pred.getName(), childIds(pred, v), evalContext);
        }
        // No user context: standard string ops (STARTS_WITH, ENDS_WITH, CONTAINS,
        // LIKE) route through the built-in handlers so they prune/evaluate on the
        // FFI backend just like the in-JVM kernel does natively.
        if (BUILTIN_OPS.contains(pred.getName())) {
            return v.visitOpaquePredicate(pred.getName(), childIds(pred, v), builtinContext());
        }
        // permissive(): route as a bare opaque node (no pruning) with a one-shot
        // warning. INSTANCE: reject so callers don't silently lose pushdown.
        if (!permissive) {
            throw new UnsupportedOperationException(
                "Unsupported predicate operator: " + pred.getName()
                    + " (use KernelExpressionVisitor.withEvalContext(...) to push it "
                    + "to kernel as an opaque predicate with engine-side eval, or "
                    + "KernelExpressionVisitor.permissive() to route it without pruning)");
        }
        long[] ids = childIds(pred, v);
        if (WARNED_NO_PRUNING.add(pred.getName())) {
            LOG.warning("Engine-defined predicate `" + pred.getName()
                + "` pushed to kernel without an OpaqueEvalContext; "
                + "kernel will keep every file. Call "
                + "KernelExpressionVisitor.withEvalContext(...) to enable pruning.");
        }
        return v.visitOpaquePredicate(pred.getName(), ids);
    }

    private long[] childIds(Predicate pred, ExpressionItemVisitor v) {
        return pred.getChildren().stream().mapToLong(c -> visitExpression(c, v)).toArray();
    }

    /**
     * Lazily-built process-singleton context registering the built-in string-op
     * handlers. Built on first use of a built-in op, which only happens on the Rust
     * (JNR) backend (the JVM kernel never drives this visitor), so
     * {@code OpaqueEvalContext.builder().build()} resolves to JNR and succeeds.
     * Never closed -- a process-lifetime resource shared across every scan.
     *
     * <p>Double-checked locking rather than a static-init holder: if {@code build()}
     * fails on an unsupported backend, the typed cause surfaces on every call,
     * instead of a one-shot {@code ExceptionInInitializerError} followed by a
     * cause-stripped {@code NoClassDefFoundError}.
     */
    private static volatile OpaqueEvalContext builtinContext;

    private static OpaqueEvalContext builtinContext() {
        OpaqueEvalContext ctx = builtinContext;
        if (ctx == null) {
            synchronized (KernelExpressionVisitor.class) {
                ctx = builtinContext;
                if (ctx == null) {
                    OpaqueEvalContext.Builder b = OpaqueEvalContext.builder();
                    BuiltinStringPredicateHandlers.handlers().forEach(b::register);
                    ctx = b.build();
                    builtinContext = ctx;
                }
            }
        }
        return ctx;
    }

    @FunctionalInterface
    private interface VariadicOp {
        long apply(long[] ids);
    }

    private long variadic(Predicate pred, ExpressionItemVisitor v, VariadicOp op) {
        long[] ids = pred.getChildren().stream()
            .mapToLong(c -> visitExpression(c, v)).toArray();
        return op.apply(ids);
    }

    @FunctionalInterface
    private interface BinaryOp {
        long apply(long left, long right);
    }

    private long binary(Predicate pred, ExpressionItemVisitor v, BinaryOp op) {
        if (pred.getChildren().size() != 2) {
            throw new IllegalArgumentException(
                pred.getName() + " requires exactly 2 children, got "
                    + pred.getChildren().size());
        }
        long left = visitExpression(pred.getChildren().get(0), v);
        long right = visitExpression(pred.getChildren().get(1), v);
        return op.apply(left, right);
    }

    /**
     * Lower Java N-ary {@code IN(value, e1, e2, ...)} to equality / OR.
     *
     * <p>TODO(kernel-rs): this is a temporary workaround. Prefer a native
     * {@code visitInPredicate(value, arrayLiteral)} once delta-kernel-rs
     * supports the full pipeline for SQL-style {@code col IN (a, b, ...)}:
     * <ul>
     *   <li>inbound FFI array-literal builder (engine -&gt; kernel; outbound
     *       {@code visit_literal_array} already exists)</li>
     *   <li>Arrow evaluator acceptance of {@code Column IN Literal(Array)}
     *       (today only {@code Literal IN Column|Literal(Array)} works)</li>
     *   <li>data-skipping {@code eval_pred_in} (default is unsupported /
     *       returns {@code None})</li>
     * </ul>
     * Until then, emitting {@code visitInPredicate} with a scalar right
     * operand fails, and a real array right operand cannot be built or
     * evaluated / pruned. Keep desugaring; re-visit and switch to native IN
     * when those land. Revisit the value expression per equality because FFI
     * expression handles are consumed when referenced.
     */
    private long in(Predicate pred, ExpressionItemVisitor v) {
        var children = pred.getChildren();
        if (children.size() < 2) {
            throw new IllegalArgumentException(
                "IN requires a value and at least one element, got "
                    + children.size() + " children");
        }
        if (children.size() == 2) {
            return v.visitEqPredicate(
                visitExpression(children.get(0), v),
                visitExpression(children.get(1), v));
        }

        long[] disjuncts = new long[children.size() - 1];
        for (int index = 1; index < children.size(); index++) {
            // Re-visit value: each Eq consumes the left expression handle.
            long value = visitExpression(children.get(0), v);
            long element = visitExpression(children.get(index), v);
            disjuncts[index - 1] = v.visitEqPredicate(value, element);
        }
        return v.visitOr(disjuncts);
    }
}
