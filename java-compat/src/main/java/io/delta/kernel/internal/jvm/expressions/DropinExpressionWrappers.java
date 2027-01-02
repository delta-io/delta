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
import io.delta.kernel.expressions.And;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Expression;
import io.delta.kernel.expressions.In;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Or;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.expressions.ScalarExpression;
import io.delta.kernel.types.BinaryType;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.ByteType;
import io.delta.kernel.types.CollationIdentifier;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.DateType;
import io.delta.kernel.types.DecimalType;
import io.delta.kernel.types.DoubleType;
import io.delta.kernel.types.FloatType;
import io.delta.kernel.types.GeographyType;
import io.delta.kernel.types.GeometryType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.ShortType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.TimestampNTZType;
import io.delta.kernel.types.TimestampType;
import io.delta.kernel.internal.jvm.types.DropinTypeWrappers;

import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;

/**
 * Internal bridge between the standalone public-FQCN {@link Expression} wrappers and the shaded
 * {@code kerneljvm.io.delta.kernel.expressions.*} expression tree.
 *
 * <p>The wrappers own their fields rather than holding a shaded delegate, so conversion
 * reconstructs the opposite tree from the source expression's fields, recursively:
 *
 * <ul>
 *   <li>{@link #wrap} / {@link #wrapAll} -- shaded {@code ->} standalone. Used when the JVM kernel
 *       returns an expression tree that callers must observe as wrapper types.
 *   <li>{@link #toJavaKernel} / {@link #unwrapAll} -- standalone {@code ->} shaded. Used at the JVM
 *       boundary before handing an expression tree to the shaded kernel.
 * </ul>
 *
 * <p>An unknown shaded {@code Expression} subclass round-trips through {@link OpaqueExpression},
 * which carries the original shaded node so {@link #toJavaKernel} can return it unchanged.
 */
public final class DropinExpressionWrappers {

    private DropinExpressionWrappers() {}

    // == shaded -> standalone (up) ============================================

    /**
     * Reconstruct a standalone {@link Expression} wrapper from a shaded kernel expression.
     *
     * <p>Covers the set of expression types shipped with this wrapper layer: {@link Column},
     * {@link Literal}, {@link AlwaysTrue}, {@link AlwaysFalse}, {@link And}, {@link Or},
     * {@link In}, generic {@link Predicate}, and generic {@link ScalarExpression}. Any other
     * {@code Expression} subclass falls through to an {@link OpaqueExpression} that carries the
     * shaded node so a subsequent {@link #toJavaKernel} returns it unchanged.
     */
    public static Expression wrap(kerneljvm.io.delta.kernel.expressions.Expression delegate) {
        if (delegate == null) {
            return null;
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.AlwaysTrue) {
            return AlwaysTrue.ALWAYS_TRUE;
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.AlwaysFalse) {
            return AlwaysFalse.ALWAYS_FALSE;
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.And) {
            kerneljvm.io.delta.kernel.expressions.And and =
                    (kerneljvm.io.delta.kernel.expressions.And) delegate;
            return new And((Predicate) wrap(and.getLeft()), (Predicate) wrap(and.getRight()));
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.Or) {
            kerneljvm.io.delta.kernel.expressions.Or or =
                    (kerneljvm.io.delta.kernel.expressions.Or) delegate;
            return new Or((Predicate) wrap(or.getLeft()), (Predicate) wrap(or.getRight()));
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.In) {
            kerneljvm.io.delta.kernel.expressions.In in =
                    (kerneljvm.io.delta.kernel.expressions.In) delegate;
            Expression value = wrap(in.getValueExpression());
            List<Expression> elements = wrapAll(in.getInListElements());
            Optional<CollationIdentifier> collation =
                    in.getCollationIdentifier().map(CollationIdentifier::fromJavaKernelType);
            return collation
                    .map(c -> (Expression) new In(value, elements, c))
                    .orElseGet(() -> new In(value, elements));
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.Predicate) {
            // An unrecognized Predicate subclass (e.g. a geospatial ST_* predicate) is
            // deliberately flattened to a generic Predicate carrying its name + children; the
            // concrete runtime subtype is not preserved across the boundary. This is safe as
            // long as kernel consumers dispatch on the predicate NAME rather than instanceof the
            // concrete subclass. If a consumer ever needs the concrete type preserved, carry the
            // shaded node the way OpaqueExpression does for non-predicate expressions.
            kerneljvm.io.delta.kernel.expressions.Predicate pred =
                    (kerneljvm.io.delta.kernel.expressions.Predicate) delegate;
            List<Expression> children = wrapAll(pred.getChildren());
            Optional<CollationIdentifier> collation =
                    pred.getCollationIdentifier().map(CollationIdentifier::fromJavaKernelType);
            return collation
                    .map(c -> (Expression) new Predicate(pred.getName(), children, c))
                    .orElseGet(() -> new Predicate(pred.getName(), children));
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.Column) {
            return new Column(
                    ((kerneljvm.io.delta.kernel.expressions.Column) delegate).getNames());
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.Literal) {
            return literalFromJavaKernel(
                    (kerneljvm.io.delta.kernel.expressions.Literal) delegate);
        }
        if (delegate instanceof kerneljvm.io.delta.kernel.expressions.ScalarExpression) {
            kerneljvm.io.delta.kernel.expressions.ScalarExpression scalar =
                    (kerneljvm.io.delta.kernel.expressions.ScalarExpression) delegate;
            return new ScalarExpression(scalar.getName(), wrapAll(scalar.getChildren()));
        }
        // Fallback: unknown Expression subclass. Return an opaque wrapper that carries the shaded
        // node so toJavaKernel() can return it unchanged and getChildren() still traverses.
        return new OpaqueExpression(delegate);
    }

    /** Wrap each shaded expression in {@code delegates} as its standalone wrapper. */
    public static List<Expression> wrapAll(
            List<? extends kerneljvm.io.delta.kernel.expressions.Expression> delegates) {
        if (delegates == null) {
            return null;
        }
        List<Expression> out = new ArrayList<>(delegates.size());
        for (kerneljvm.io.delta.kernel.expressions.Expression d : delegates) {
            out.add(wrap(d));
        }
        return out;
    }

    // == standalone -> shaded (down) ==========================================

    /**
     * Reconstruct a shaded kernel expression from a standalone {@link Expression} wrapper.
     *
     * <p>Dispatches on the concrete wrapper type and rebuilds the corresponding
     * {@code kerneljvm.io.delta.kernel.expressions.*} node from the wrapper's fields, recursing
     * into children. An {@link OpaqueExpression} returns its carried shaded node directly.
     */
    public static kerneljvm.io.delta.kernel.expressions.Expression toJavaKernel(Expression e) {
        if (e == null) {
            return null;
        }
        if (e instanceof OpaqueExpression) {
            return ((OpaqueExpression) e).delegate;
        }
        if (e instanceof AlwaysTrue) {
            return kerneljvm.io.delta.kernel.expressions.AlwaysTrue.ALWAYS_TRUE;
        }
        if (e instanceof AlwaysFalse) {
            return kerneljvm.io.delta.kernel.expressions.AlwaysFalse.ALWAYS_FALSE;
        }
        if (e instanceof And) {
            And and = (And) e;
            return new kerneljvm.io.delta.kernel.expressions.And(
                    (kerneljvm.io.delta.kernel.expressions.Predicate) toJavaKernel(and.getLeft()),
                    (kerneljvm.io.delta.kernel.expressions.Predicate) toJavaKernel(and.getRight()));
        }
        if (e instanceof Or) {
            Or or = (Or) e;
            return new kerneljvm.io.delta.kernel.expressions.Or(
                    (kerneljvm.io.delta.kernel.expressions.Predicate) toJavaKernel(or.getLeft()),
                    (kerneljvm.io.delta.kernel.expressions.Predicate) toJavaKernel(or.getRight()));
        }
        if (e instanceof In) {
            In in = (In) e;
            kerneljvm.io.delta.kernel.expressions.Expression value =
                    toJavaKernel(in.getValueExpression());
            List<kerneljvm.io.delta.kernel.expressions.Expression> elements =
                    unwrapAll(in.getInListElements());
            Optional<CollationIdentifier> collation = in.getCollationIdentifier();
            return collation.isPresent()
                    ? new kerneljvm.io.delta.kernel.expressions.In(
                            value, elements, collation.get().toJavaKernelType())
                    : new kerneljvm.io.delta.kernel.expressions.In(value, elements);
        }
        if (e instanceof Predicate) {
            Predicate p = (Predicate) e;
            List<kerneljvm.io.delta.kernel.expressions.Expression> children =
                    unwrapAll(p.getChildren());
            Optional<CollationIdentifier> collation = p.getCollationIdentifier();
            return collation.isPresent()
                    ? new kerneljvm.io.delta.kernel.expressions.Predicate(
                            p.getName(), children, collation.get().toJavaKernelType())
                    : new kerneljvm.io.delta.kernel.expressions.Predicate(p.getName(), children);
        }
        if (e instanceof Column) {
            return new kerneljvm.io.delta.kernel.expressions.Column(((Column) e).getNames());
        }
        if (e instanceof Literal) {
            return literalToJavaKernel((Literal) e);
        }
        if (e instanceof ScalarExpression) {
            ScalarExpression s = (ScalarExpression) e;
            return new kerneljvm.io.delta.kernel.expressions.ScalarExpression(
                    s.getName(), unwrapAll(s.getChildren()));
        }
        throw new UnsupportedOperationException(
                "No shaded kernel expression available for wrapper type: "
                        + e.getClass().getName());
    }

    /** Convert each standalone wrapper in {@code wrappers} to its shaded kernel expression. */
    public static List<kerneljvm.io.delta.kernel.expressions.Expression> unwrapAll(
            List<? extends Expression> wrappers) {
        if (wrappers == null) {
            return null;
        }
        List<kerneljvm.io.delta.kernel.expressions.Expression> out =
                new ArrayList<>(wrappers.size());
        for (Expression e : wrappers) {
            out.add(toJavaKernel(e));
        }
        return out;
    }

    // == Literal conversion ===================================================

    /** Reconstruct a standalone {@link Literal} from a shaded kernel literal. */
    private static Literal literalFromJavaKernel(
            kerneljvm.io.delta.kernel.expressions.Literal delegate) {
        Object value = delegate.getValue();
        DataType dataType = DropinTypeWrappers.fromJavaKernelType(delegate.getDataType());
        if (value == null) {
            return Literal.ofNull(dataType);
        }
        if (dataType instanceof BooleanType) {
            return Literal.ofBoolean((Boolean) value);
        }
        if (dataType instanceof ByteType) {
            return Literal.ofByte((Byte) value);
        }
        if (dataType instanceof ShortType) {
            return Literal.ofShort((Short) value);
        }
        if (dataType instanceof IntegerType) {
            return Literal.ofInt((Integer) value);
        }
        if (dataType instanceof LongType) {
            return Literal.ofLong((Long) value);
        }
        if (dataType instanceof FloatType) {
            return Literal.ofFloat((Float) value);
        }
        if (dataType instanceof DoubleType) {
            return Literal.ofDouble((Double) value);
        }
        if (dataType instanceof StringType) {
            StringType stringType = (StringType) dataType;
            return stringType.isUTF8BinaryCollated()
                    ? Literal.ofString((String) value)
                    : Literal.ofString((String) value, stringType.getCollationIdentifier());
        }
        if (dataType instanceof BinaryType) {
            return Literal.ofBinary((byte[]) value);
        }
        if (dataType instanceof DateType) {
            return Literal.ofDate((Integer) value);
        }
        if (dataType instanceof TimestampType) {
            return Literal.ofTimestamp((Long) value);
        }
        if (dataType instanceof TimestampNTZType) {
            return Literal.ofTimestampNtz((Long) value);
        }
        if (dataType instanceof DecimalType) {
            DecimalType decimalType = (DecimalType) dataType;
            return Literal.ofDecimal(
                    (BigDecimal) value, decimalType.getPrecision(), decimalType.getScale());
        }
        if (dataType instanceof GeometryType || dataType instanceof GeographyType) {
            return Literal.ofGeospatialWKT((String) value, dataType);
        }
        throw new UnsupportedOperationException(
                "Unsupported literal data type: " + dataType.getClass().getSimpleName());
    }

    /** Reconstruct a shaded kernel literal from a standalone {@link Literal}. */
    private static kerneljvm.io.delta.kernel.expressions.Literal literalToJavaKernel(
            Literal literal) {
        Object value = literal.getValue();
        DataType dataType = literal.getDataType();
        if (value == null) {
            // A null-typed null literal (Literal.ofNull(null)) is degenerate but accepted by the
            // constructor; map it to a shaded null-typed null rather than NPE on toJavaKernelType.
            return kerneljvm.io.delta.kernel.expressions.Literal.ofNull(
                    dataType == null ? null : dataType.toJavaKernelType());
        }
        if (dataType instanceof BooleanType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofBoolean((Boolean) value);
        }
        if (dataType instanceof ByteType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofByte((Byte) value);
        }
        if (dataType instanceof ShortType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofShort((Short) value);
        }
        if (dataType instanceof IntegerType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofInt((Integer) value);
        }
        if (dataType instanceof LongType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofLong((Long) value);
        }
        if (dataType instanceof FloatType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofFloat((Float) value);
        }
        if (dataType instanceof DoubleType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofDouble((Double) value);
        }
        if (dataType instanceof StringType) {
            StringType stringType = (StringType) dataType;
            return stringType.isUTF8BinaryCollated()
                    ? kerneljvm.io.delta.kernel.expressions.Literal.ofString((String) value)
                    : kerneljvm.io.delta.kernel.expressions.Literal.ofString(
                            (String) value, stringType.getCollationIdentifier().toJavaKernelType());
        }
        if (dataType instanceof BinaryType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofBinary((byte[]) value);
        }
        if (dataType instanceof DateType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofDate((Integer) value);
        }
        if (dataType instanceof TimestampType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofTimestamp((Long) value);
        }
        if (dataType instanceof TimestampNTZType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofTimestampNtz((Long) value);
        }
        if (dataType instanceof DecimalType) {
            DecimalType decimalType = (DecimalType) dataType;
            return kerneljvm.io.delta.kernel.expressions.Literal.ofDecimal(
                    (BigDecimal) value, decimalType.getPrecision(), decimalType.getScale());
        }
        if (dataType instanceof GeometryType || dataType instanceof GeographyType) {
            return kerneljvm.io.delta.kernel.expressions.Literal.ofGeospatialWKT(
                    (String) value, dataType.toJavaKernelType());
        }
        throw new UnsupportedOperationException(
                "Unsupported literal data type: " + dataType.getClass().getSimpleName());
    }

    /**
     * Opaque wrapper for kernel {@code Expression} subclasses that do not have a dedicated
     * standalone wrapper. Carries the original shaded node so {@link #toJavaKernel} can return it
     * unchanged, and forwards {@link Expression#getChildren()} for inspection.
     */
    private static final class OpaqueExpression implements Expression {
        private final kerneljvm.io.delta.kernel.expressions.Expression delegate;

        OpaqueExpression(kerneljvm.io.delta.kernel.expressions.Expression delegate) {
            this.delegate = delegate;
        }

        @Override
        public List<Expression> getChildren() {
            return wrapAll(delegate.getChildren());
        }

        @Override
        public boolean equals(Object o) {
            if (this == o) {
                return true;
            }
            if (!(o instanceof OpaqueExpression)) {
                return false;
            }
            return delegate.equals(((OpaqueExpression) o).delegate);
        }

        @Override
        public int hashCode() {
            return delegate.hashCode();
        }

        @Override
        public String toString() {
            return delegate.toString();
        }
    }
}
