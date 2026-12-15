/*
 * Copyright (2023) The Delta Lake Project Authors.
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
package io.delta.kernel.defaults.internal.expressions;

import static io.delta.kernel.defaults.internal.DefaultEngineErrors.unsupportedExpressionException;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static java.lang.String.format;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.expressions.Expression;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.types.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.Comparator;
import java.util.List;
import java.util.function.Function;
import java.util.function.IntPredicate;
import java.util.stream.Collectors;

/** Utility methods used by the default expression evaluator. */
class DefaultExpressionUtils {

  static final Comparator<BigDecimal> BIGDECIMAL_COMPARATOR = Comparator.naturalOrder();
  static final Comparator<byte[]> BINARY_COMPARTOR =
      (leftOp, rightOp) -> {
        int i = 0;
        while (i < leftOp.length && i < rightOp.length) {
          if (leftOp[i] != rightOp[i]) {
            return Byte.toUnsignedInt(leftOp[i]) - Byte.toUnsignedInt(rightOp[i]);
          }
          i++;
        }
        return Integer.compare(leftOp.length, rightOp.length);
      };
  static final Comparator<String> STRING_COMPARATOR =
      (leftOp, rightOp) -> {
        byte[] leftBytes = leftOp.getBytes(StandardCharsets.UTF_8);
        byte[] rightBytes = rightOp.getBytes(StandardCharsets.UTF_8);
        return BINARY_COMPARTOR.compare(leftBytes, rightBytes);
      };

  private DefaultExpressionUtils() {}

  /**
   * Compares floats with SQL ordering: -0.0 equals 0.0, and NaN equals NaN and is greater than all
   * other values. {@link Float#compare} alone orders -0.0 below 0.0, which SQL treats as equal.
   */
  static int compareFloats(float x, float y) {
    return x == y ? 0 : Float.compare(x, y);
  }

  /** Compares doubles with SQL ordering. See {@link #compareFloats}. */
  static int compareDoubles(double x, double y) {
    return x == y ? 0 : Double.compare(x, y);
  }

  /**
   * Utility method that calculates the nullability result from given two vectors. Result is null if
   * at least one side is a null.
   */
  static boolean[] evalNullability(ColumnVector left, ColumnVector right) {
    int numRows = left.getSize();
    boolean[] nullability = new boolean[numRows];
    for (int rowId = 0; rowId < numRows; rowId++) {
      nullability[rowId] = left.isNullAt(rowId) || right.isNullAt(rowId);
    }
    return nullability;
  }

  /**
   * Wraps a child vector as a boolean {@link ColumnVector} with the given value and nullability
   * accessors.
   */
  static ColumnVector booleanWrapperVector(
      ColumnVector childVector,
      Function<Integer, Boolean> valueAccessor,
      Function<Integer, Boolean> nullabilityAccessor) {

    return new ColumnVector() {

      @Override
      public DataType getDataType() {
        return BooleanType.BOOLEAN;
      }

      @Override
      public int getSize() {
        return childVector.getSize();
      }

      @Override
      public void close() {
        childVector.close();
      }

      @Override
      public boolean isNullAt(int rowId) {
        return nullabilityAccessor.apply(rowId);
      }

      @Override
      public boolean getBoolean(int rowId) {
        return valueAccessor.apply(rowId);
      }
    };
  }

  /**
   * Utility method for getting value comparator
   *
   * @param left
   * @param right
   * @param booleanComparator
   * @return
   */
  static IntPredicate getComparator(
      ColumnVector left, ColumnVector right, IntPredicate booleanComparator) {
    checkArgument(
        left.getSize() == right.getSize(), "Left and right operand have different vector sizes.");

    DataType dataType = left.getDataType();
    IntPredicate vectorValueComparator;
    if (dataType instanceof BooleanType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(
                  Boolean.compare(left.getBoolean(rowId), right.getBoolean(rowId)));
    } else if (dataType instanceof ByteType) {
      vectorValueComparator =
          rowId -> booleanComparator.test(Byte.compare(left.getByte(rowId), right.getByte(rowId)));
    } else if (dataType instanceof ShortType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(Short.compare(left.getShort(rowId), right.getShort(rowId)));
    } else if (dataType instanceof IntegerType || dataType instanceof DateType) {
      vectorValueComparator =
          rowId -> booleanComparator.test(Integer.compare(left.getInt(rowId), right.getInt(rowId)));
    } else if (dataType instanceof LongType
        || dataType instanceof TimestampType
        || dataType instanceof TimestampNTZType) {
      vectorValueComparator =
          rowId -> booleanComparator.test(Long.compare(left.getLong(rowId), right.getLong(rowId)));
    } else if (dataType instanceof FloatType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(compareFloats(left.getFloat(rowId), right.getFloat(rowId)));
    } else if (dataType instanceof DoubleType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(compareDoubles(left.getDouble(rowId), right.getDouble(rowId)));
    } else if (dataType instanceof DecimalType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(
                  BIGDECIMAL_COMPARATOR.compare(left.getDecimal(rowId), right.getDecimal(rowId)));
    } else if (dataType instanceof StringType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(
                  STRING_COMPARATOR.compare(left.getString(rowId), right.getString(rowId)));
    } else if (dataType instanceof BinaryType) {
      vectorValueComparator =
          rowId ->
              booleanComparator.test(
                  BINARY_COMPARTOR.compare(left.getBinary(rowId), right.getBinary(rowId)));
    } else if (dataType instanceof VoidType) {
      // VOID values are always null, and the comparator is only called for non-null values.
      vectorValueComparator =
          rowId -> {
            throw new IllegalStateException("VOID values are always null");
          };
    } else {
      throw new UnsupportedOperationException(dataType + " can not be compared.");
    }

    return vectorValueComparator;
  }

  /**
   * Utility method to create a column vector that lazily evaluate the comparator ex. (ie. ==, >=,
   * <=......) for left and right column vector according to the natural ordering of numbers
   *
   * <p>Only primitive data types are supported.
   */
  static ColumnVector comparatorVector(
      ColumnVector left, ColumnVector right, IntPredicate booleanComparator) {
    IntPredicate vectorValueComparator = getComparator(left, right, booleanComparator);

    return new ColumnVector() {

      @Override
      public DataType getDataType() {
        return BooleanType.BOOLEAN;
      }

      @Override
      public void close() {
        Utils.closeCloseables(left, right);
      }

      @Override
      public int getSize() {
        return left.getSize();
      }

      @Override
      public boolean isNullAt(int rowId) {
        return left.isNullAt(rowId) || right.isNullAt(rowId);
      }

      @Override
      public boolean getBoolean(int rowId) {
        if (isNullAt(rowId)) {
          return false;
        }
        return vectorValueComparator.test(rowId);
      }
    };
  }

  /**
   * Utility method to create a null safe column vector that lazily evaluate the comparator ex. (ie.
   * <=>) for left and right column vector according to the natural ordering of numbers
   *
   * <p>Only primitive data types are supported.
   */
  static ColumnVector nullSafeComparatorVector(
      ColumnVector left, ColumnVector right, IntPredicate booleanComparator) {
    IntPredicate vectorValueComparator = getComparator(left, right, booleanComparator);
    return new ColumnVector() {
      @Override
      public DataType getDataType() {
        return BooleanType.BOOLEAN;
      }

      @Override
      public void close() {
        Utils.closeCloseables(left, right);
      }

      @Override
      public int getSize() {
        return left.getSize();
      }

      @Override
      public boolean isNullAt(int rowId) {
        // Nullsafe comparator can never return null
        return false;
      }

      /**
       * Null safe comparator follows the truth table in Comparison Operators part of following link
       * https://spark.apache.org/docs/latest/sql-ref-null-semantics.html
       *
       * <p>If either left or right is null, return false If both left and right is null, return
       * true else compare the non null value of left and right
       *
       * @param rowId
       * @return
       */
      @Override
      public boolean getBoolean(int rowId) {
        if (left.isNullAt(rowId) && right.isNullAt(rowId)) {
          return true;
        } else if (left.isNullAt(rowId) || right.isNullAt(rowId)) {
          return false;
        }
        return vectorValueComparator.test(rowId);
      }
    };
  }

  static Expression childAt(Expression expression, int index) {
    return expression.getChildren().get(index);
  }

  /**
   * Combines a list of column vectors into one column vector based on the resolution of idxToReturn
   *
   * @param vectors List of ColumnVectors of the same data type with length >= 1
   * @param idxToReturn Function that takes in a rowId and returns the index of the column vector to
   *     use as the return value
   */
  static ColumnVector combinationVector(
      List<ColumnVector> vectors, Function<Integer, Integer> idxToReturn) {
    return new ColumnVector() {
      // Store the last lookup value to avoid multiple looks up for same rowId.
      // The general pattern is call `isNullAt(rowId)` followed by `getBoolean(rowId)` or
      // some other value accessor. So the cache of one value is enough.
      private int lastLookupRowId = -1;
      private ColumnVector lastLookupVector = null;

      @Override
      public DataType getDataType() {
        return vectors.get(0).getDataType();
      }

      @Override
      public int getSize() {
        return vectors.get(0).getSize();
      }

      @Override
      public void close() {
        Utils.closeCloseables(vectors.toArray(new ColumnVector[0]));
      }

      @Override
      public boolean isNullAt(int rowId) {
        return getVector(rowId).isNullAt(rowId);
      }

      @Override
      public boolean getBoolean(int rowId) {
        return getVector(rowId).getBoolean(rowId);
      }

      @Override
      public byte getByte(int rowId) {
        return getVector(rowId).getByte(rowId);
      }

      @Override
      public short getShort(int rowId) {
        return getVector(rowId).getShort(rowId);
      }

      @Override
      public int getInt(int rowId) {
        return getVector(rowId).getInt(rowId);
      }

      @Override
      public long getLong(int rowId) {
        return getVector(rowId).getLong(rowId);
      }

      @Override
      public float getFloat(int rowId) {
        return getVector(rowId).getFloat(rowId);
      }

      @Override
      public double getDouble(int rowId) {
        return getVector(rowId).getDouble(rowId);
      }

      @Override
      public byte[] getBinary(int rowId) {
        return getVector(rowId).getBinary(rowId);
      }

      @Override
      public String getString(int rowId) {
        return getVector(rowId).getString(rowId);
      }

      @Override
      public BigDecimal getDecimal(int rowId) {
        return getVector(rowId).getDecimal(rowId);
      }

      @Override
      public MapValue getMap(int rowId) {
        return getVector(rowId).getMap(rowId);
      }

      @Override
      public ArrayValue getArray(int rowId) {
        return getVector(rowId).getArray(rowId);
      }

      @Override
      public ColumnVector getChild(int ordinal) {
        return combinationVector(
            vectors.stream().map(v -> v.getChild(ordinal)).collect(Collectors.toList()),
            idxToReturn);
      }

      private ColumnVector getVector(int rowId) {
        if (rowId == lastLookupRowId) {
          return lastLookupVector;
        }
        lastLookupRowId = rowId;
        lastLookupVector = vectors.get(idxToReturn.apply(rowId));
        return lastLookupVector;
      }
    };
  }

  /** Represents an arithmetic operator that can be applied to two numeric values. */
  public interface ArithmeticOperator {
    byte apply(byte a, byte b);

    short apply(short a, short b);

    int apply(int a, int b);

    long apply(long a, long b);

    float apply(float a, float b);

    double apply(double a, double b);
  }

  /**
   * Creates a column vector that lazily evaluates an arithmetic operation between two column
   * vectors.
   *
   * <p>Only numeric data types are supported.
   *
   * @param left the left operand column vector
   * @param right the right operand column vector
   * @param operator the arithmetic operator to apply
   * @return a new column vector representing the result of the arithmetic operation
   */
  static ColumnVector arithmeticVector(
      ColumnVector left, ColumnVector right, ArithmeticOperator operator) {
    checkArgument(
        left.getSize() == right.getSize(), "Left and right operand have different vector sizes.");
    checkArgument(
        left.getDataType().equals(right.getDataType()),
        "Left and right operand have different data types.");
    return new ColumnVector() {
      @Override
      public DataType getDataType() {
        return left.getDataType();
      }

      @Override
      public int getSize() {
        return left.getSize();
      }

      @Override
      public void close() {
        Utils.closeCloseables(left, right);
      }

      @Override
      public boolean isNullAt(int rowId) {
        return left.isNullAt(rowId) || right.isNullAt(rowId);
      }

      @Override
      public byte getByte(int rowId) {
        return operator.apply(left.getByte(rowId), right.getByte(rowId));
      }

      @Override
      public short getShort(int rowId) {
        return operator.apply(left.getShort(rowId), right.getShort(rowId));
      }

      @Override
      public int getInt(int rowId) {
        return operator.apply(left.getInt(rowId), right.getInt(rowId));
      }

      @Override
      public long getLong(int rowId) {
        return operator.apply(left.getLong(rowId), right.getLong(rowId));
      }

      @Override
      public float getFloat(int rowId) {
        return operator.apply(left.getFloat(rowId), right.getFloat(rowId));
      }

      @Override
      public double getDouble(int rowId) {
        return operator.apply(left.getDouble(rowId), right.getDouble(rowId));
      }
    };
  }

  /**
   * Checks if the specific expression is an integer literal, throws {@link
   * UnsupportedOperationException} if not.
   *
   * @param expr, expression to be checked.
   * @param context string describing the context, used for constructing error message.
   * @param baseExpression expression whose evaluation triggers this check. Used for constructing
   *     error message.
   */
  static void checkIntegerLiteral(Expression expr, String context, Expression baseExpression) {
    if (!(expr instanceof Literal) || !IntegerType.INTEGER.equals(((Literal) expr).getDataType())) {
      throw unsupportedExpressionException(
          baseExpression, String.format("%s, expects an integral numeric", context));
    }
  }

  /**
   * Checks the argument count of an expression. throws {@code unsupportedExpressionException} if
   * argument count mismatched.
   */
  static void checkArgsCount(Expression expr, int expectedCount, String exprName, String context) {
    if (expr.getChildren().size() != expectedCount) {
      throw unsupportedExpressionException(
          expr, String.format("Invalid number of inputs of %s expression, %s", exprName, context));
    }
  }

  static void checkIsStringType(DataType dataType, Expression parentExpr, String errorMessage) {
    if (dataType instanceof StringType) {
      return;
    }
    throw unsupportedExpressionException(parentExpr, errorMessage);
  }

  static void checkIsLiteral(Expression expr, Expression parentExpr, String errorMessage) {
    if (!(expr instanceof Literal)) {
      throw unsupportedExpressionException(parentExpr, errorMessage);
    }
  }

  /**
   * Checks if the collation is `UTF8_BINARY`, since this is the only collation the default engine
   * can evaluate.
   */
  static void checkIsUTF8BinaryCollation(
      Predicate predicate, CollationIdentifier collationIdentifier) {
    if (!collationIdentifier.isSparkUTF8BinaryCollation()) {
      String msg =
          format(
              "Unsupported collation: \"%s\". Default Engine supports just" + " \"%s\" collation.",
              collationIdentifier, CollationIdentifier.SPARK_UTF8_BINARY);
      throw unsupportedExpressionException(predicate, msg);
    }
  }

  /**
   * Checks if the given expression is a null literal.
   *
   * @param expression The expression to check
   * @return true if the expression is a Literal with null value, false otherwise
   */
  static boolean isNullLiteral(Expression expression) {
    return expression instanceof Literal && ((Literal) expression).getValue() == null;
  }
}
