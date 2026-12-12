/*
 * Copyright (2025) The Delta Lake Project Authors.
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
import static io.delta.kernel.defaults.internal.expressions.DefaultExpressionUtils.*;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.expressions.Expression;
import io.delta.kernel.expressions.In;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.internal.util.Preconditions;
import io.delta.kernel.internal.util.Utils;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.*;
import io.delta.kernel.types.CollationIdentifier;
import java.math.BigDecimal;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.*;
import java.util.function.Function;

/** Utility methods to evaluate {@code IN} expression. */
public class InExpressionEvaluator {

  /**
   * Maps a non-null value to a key whose {@code equals}/{@code hashCode} hold exactly when the
   * values are equal under the comparison semantics of the type, so that the IN list can be probed
   * with a hash set instead of being compared element by element for every row.
   */
  private static final Map<Class<? extends DataType>, Function<Object, Object>> HASH_KEY_FUNCTIONS =
      createHashKeyFunctionMap();

  private static Map<Class<? extends DataType>, Function<Object, Object>>
      createHashKeyFunctionMap() {
    Map<Class<? extends DataType>, Function<Object, Object>> map = new HashMap<>();
    map.put(BooleanType.class, v -> (Boolean) v);
    map.put(ByteType.class, v -> ((Number) v).byteValue());
    map.put(ShortType.class, v -> ((Number) v).shortValue());
    map.put(IntegerType.class, v -> ((Number) v).intValue());
    map.put(DateType.class, v -> ((Number) v).intValue());
    map.put(LongType.class, v -> ((Number) v).longValue());
    map.put(TimestampType.class, v -> ((Number) v).longValue());
    map.put(TimestampNTZType.class, v -> ((Number) v).longValue());
    // Key equality must match compareFloats/compareDoubles: SQL treats both zeros as equal.
    // Boxed equality already treats all NaNs as equal, as do the comparators.
    map.put(
        FloatType.class,
        v -> {
          float f = ((Number) v).floatValue();
          return f == 0.0f ? 0.0f : f;
        });
    map.put(
        DoubleType.class,
        v -> {
          double d = ((Number) v).doubleValue();
          return d == 0.0 ? 0.0 : d;
        });
    // BigDecimal.equals is scale-sensitive, unlike compareTo.
    map.put(DecimalType.class, v -> ((BigDecimal) v).stripTrailingZeros());
    // Keyed like DefaultExpressionUtils.STRING_COMPARATOR, which also compares UTF-8 bytes:
    // encoding can make distinct strings equal (e.g., unpaired surrogates), so both need to
    // change together if string comparison semantics ever change.
    map.put(StringType.class, v -> ByteBuffer.wrap(((String) v).getBytes(StandardCharsets.UTF_8)));
    // byte[] uses identity equals; ByteBuffer compares contents.
    map.put(BinaryType.class, v -> ByteBuffer.wrap((byte[]) v));
    return Collections.unmodifiableMap(map);
  }

  /** Validates and transforms the {@code IN} expression. */
  static In validateAndTransform(
      In in,
      Expression valueExpression,
      DataType valueDataType,
      List<Expression> inListExpressions,
      List<DataType> inListDataTypes) {
    // TODO: [delta-io/delta#5227] Try to reuse Implicit cast and simplify comparison logic
    validateArgumentCount(in, inListExpressions);
    validateInListElementsAreLiterals(in, inListExpressions);
    validateTypeCompatibility(in, valueDataType, inListDataTypes);
    validateCollation(in, valueDataType, inListExpressions, inListDataTypes);
    if (in.getCollationIdentifier().isPresent()) {
      return new In(valueExpression, inListExpressions, in.getCollationIdentifier().get());
    } else {
      return new In(valueExpression, inListExpressions);
    }
  }

  /**
   * Evaluates the IN expression on the given value vector. {@code in} must be the output of {@link
   * #validateAndTransform}, so every IN list element is a {@link Literal}.
   */
  static ColumnVector eval(In in, ColumnVector valueVector) {
    return new InColumnVector(valueVector, in.getInListElements());
  }

  ////////////////////
  // Private Helper //
  ////////////////////

  private static void validateArgumentCount(In in, List<Expression> inListExpressions) {
    Objects.requireNonNull(inListExpressions);
    if (inListExpressions.isEmpty()) {
      throw unsupportedExpressionException(
          in,
          "IN expression requires at least 1 element in the IN list. "
              + "Example usage: column IN (value1, value2, ...)");
    }
  }

  private static void validateInListElementsAreLiterals(In in, List<Expression> inListExpressions) {
    for (int i = 0; i < inListExpressions.size(); i++) {
      Expression child = inListExpressions.get(i);
      if (!(child instanceof Literal)) {
        throw unsupportedExpressionException(
            in,
            String.format(
                "IN expression requires all list elements to be literals. "
                    + "Non-literal expression found at position %d: %s. "
                    + "Only constant values are currently supported in IN lists.",
                i + 1, child.getClass().getSimpleName()));
      }
    }
  }

  private static void validateTypeCompatibility(
      In in, DataType valueDataType, List<DataType> inListDataTypes) {
    // Check for nested types which are not supported
    if (valueDataType.isNested()) {
      throw unsupportedExpressionException(
          in, String.format("IN expression does not support nested types.", valueDataType));
    }

    for (int i = 0; i < inListDataTypes.size(); i++) {
      DataType listElementType = inListDataTypes.get(i);
      if (!valueDataType.equivalent(listElementType)) {
        throw unsupportedExpressionException(
            in,
            String.format(
                "IN expression requires all list elements to match the value type. "
                    + "Value type: %s, but found incompatible element type at position %d: %s. "
                    + "Consider casting the incompatible element to the value type.",
                valueDataType, i + 1, listElementType));
      }
    }
  }

  /** Validates that collation is only used with string types and the collation is UTF8Binary. */
  private static void validateCollation(
      In in,
      DataType valueDataType,
      List<Expression> inListExpressions,
      List<DataType> inListDataTypes) {
    in.getCollationIdentifier()
        .ifPresent(
            collationIdentifier -> {
              checkIsUTF8BinaryCollation(in, collationIdentifier);
              validateStringTypesForCollation(
                  in, valueDataType, inListExpressions, inListDataTypes);
            });
  }

  private static void validateStringTypesForCollation(
      In in,
      DataType valueDataType,
      List<Expression> inListExpressions,
      List<DataType> inListDataTypes) {
    checkIsStringType(
        valueDataType, in, "'IN' with collation expects STRING type for the value expression");
    for (int i = 0; i < inListDataTypes.size(); i++) {
      if (!isNullLiteral(inListExpressions.get(i))) {
        checkIsStringType(
            inListDataTypes.get(i),
            in,
            "'IN' with collation expects STRING type for all list elements");
      }
    }
  }

  private static void checkIsUTF8BinaryCollation(In in, CollationIdentifier collationIdentifier) {
    if (!"SPARK.UTF8_BINARY".equals(collationIdentifier.toString())) {
      throw unsupportedExpressionException(
          in,
          String.format(
              "Unsupported collation: \"%s\". "
                  + "Default Engine supports just \"SPARK.UTF8_BINARY\" collation.",
              collationIdentifier));
    }
  }

  private static void checkIsStringType(DataType dataType, In in, String message) {
    if (!(dataType instanceof StringType)) {
      throw unsupportedExpressionException(in, message);
    }
  }

  /** Column vector implementation for IN expression evaluation. */
  private static class InColumnVector implements ColumnVector {
    private final ColumnVector valueVector;
    private final Function<Object, Object> hashKeyFunction;
    private final Set<Object> inListKeys;
    private final boolean inListHasNonNull;
    private final boolean inListHasNull;

    InColumnVector(ColumnVector valueVector, List<Expression> inListElements) {
      this.valueVector = valueVector;

      DataType valueType = valueVector.getDataType();
      this.hashKeyFunction = HASH_KEY_FUNCTIONS.get(valueType.getClass());
      // Pre-sized to avoid rehashing while building large IN lists.
      this.inListKeys = new HashSet<>((int) (inListElements.size() / 0.75f) + 1);
      boolean hasNonNull = false;
      boolean hasNull = false;
      for (Expression element : inListElements) {
        Literal inListLiteral = (Literal) element;
        // Validate type compatibility once during construction rather than for each row
        Preconditions.checkArgument(
            valueType.equivalent(inListLiteral.getDataType()),
            "Type mismatch in IN expression: value type %s is not equivalent to "
                + "list element type %s",
            valueType,
            inListLiteral.getDataType());
        Object inListValue = inListLiteral.getValue();
        if (inListValue == null) {
          hasNull = true;
        } else {
          hasNonNull = true;
          if (hashKeyFunction != null) {
            inListKeys.add(hashKeyFunction.apply(inListValue));
          }
        }
      }
      this.inListHasNonNull = hasNonNull;
      this.inListHasNull = hasNull;
    }

    @Override
    public DataType getDataType() {
      return BooleanType.BOOLEAN;
    }

    @Override
    public int getSize() {
      return valueVector.getSize();
    }

    @Override
    public void close() {
      Utils.closeCloseables(valueVector);
    }

    @Override
    public boolean getBoolean(int rowId) {
      Optional<Boolean> result = evaluateInLogic(rowId);
      Preconditions.checkArgument(
          result.isPresent(), "This method is expected to be called only when isNullAt is false");
      return result.get();
    }

    @Override
    public boolean isNullAt(int rowId) {
      // With no nulls in the IN list, the result is null exactly when the input value is
      // null, so skip the hash probe that getBoolean repeats.
      if (!inListHasNull && hashKeyFunction != null) {
        return valueVector.isNullAt(rowId);
      }
      return !evaluateInLogic(rowId).isPresent();
    }

    private Optional<Boolean> evaluateInLogic(int rowId) {
      // SQL semantics:
      // - If value matches any element, return true (e.g., 5 IN {0, 4, null, 5} = true)
      // - If value is null OR (no matches found AND any null in list), return null
      //   (e.g., null IN {1, 2} = null, 3 IN {1, null, 2} = null)
      // - If value is not null AND no matches found AND no nulls in list, return false
      //   (e.g., 3 IN {1, 2} = false)
      if (valueVector.isNullAt(rowId)) {
        return Optional.empty();
      }

      Object valueToFind =
          VectorUtils.getValueAsObject(valueVector, valueVector.getDataType(), rowId);
      if (inListHasNonNull) {
        if (hashKeyFunction == null) {
          throw new UnsupportedOperationException(
              "No comparator available for data type: "
                  + valueVector.getDataType().getClass().getSimpleName());
        }
        if (inListKeys.contains(hashKeyFunction.apply(valueToFind))) {
          return Optional.of(true);
        }
      }
      return inListHasNull ? Optional.empty() : Optional.of(false);
    }
  }

  private InExpressionEvaluator() {}
}
