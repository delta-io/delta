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

package io.delta.kernel.internal.util;

import io.delta.kernel.expressions.AlwaysFalse;
import io.delta.kernel.expressions.AlwaysTrue;
import io.delta.kernel.expressions.And;
import io.delta.kernel.expressions.Column;
import io.delta.kernel.expressions.Expression;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.internal.actions.Metadata;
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
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.sql.Timestamp;
import java.time.DateTimeException;
import java.time.Instant;
import java.time.LocalDate;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.time.format.DateTimeFormatter;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Locale;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/** Helpers for splitting predicates on partition columns and parsing partition values. */
public final class PartitionUtils {
    private static final DateTimeFormatter PARTITION_TIMESTAMP_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
    private static final DateTimeFormatter PARTITION_TIMESTAMP_UTC_FORMATTER =
        DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC);

    private PartitionUtils() {}

    /**
     * Convert the given partition values to a {@link MapValue} that can be serialized to a Delta
     * commit file.
     *
     * @param partitionValueMap Expected the partition column names to be same case as in the
     *     schema. We want to preserve the case of the partition column names when serializing to
     *     the Delta commit file.
     * @return {@link MapValue} representing the serialized partition values that can be written to
     *     a Delta commit file.
     */
    public static MapValue serializePartitionMap(Map<String, Literal> partitionValueMap) {
        if (partitionValueMap == null || partitionValueMap.isEmpty()) {
            return VectorUtils.stringStringMapValue(Collections.emptyMap());
        }

        Map<String, String> serializedPartValues = new HashMap<>();
        for (Map.Entry<String, Literal> entry : partitionValueMap.entrySet()) {
            serializedPartValues.put(
                entry.getKey(), // partition column name
                serializePartitionValue(entry.getValue())); // serialized partition value as str
        }

        return VectorUtils.stringStringMapValue(serializedPartValues);
    }

    /**
     * Serialize the given partition value to a string according to the Delta protocol <a
     * href="https://github.com/delta-io/delta/blob/master/PROTOCOL.md
     * #partition-value-serialization">partition value serialization rules</a>.
     *
     * @param literal Literal representing the partition value of specific datatype.
     * @return Serialized string representation of the partition value.
     */
    protected static String serializePartitionValue(Literal literal) {
        Object value = literal.getValue();
        if (value == null) {
            return null;
        }
        DataType dataType = literal.getDataType();
        if (dataType instanceof ByteType
            || dataType instanceof ShortType
            || dataType instanceof IntegerType
            || dataType instanceof LongType
            || dataType instanceof FloatType
            || dataType instanceof DoubleType
            || dataType instanceof BooleanType) {
            return String.valueOf(value);
        } else if (dataType instanceof StringType) {
            return (String) value;
        } else if (dataType instanceof DateType) {
            int daysSinceEpochUTC = (int) value;
            return LocalDate.ofEpochDay(daysSinceEpochUTC).toString();
        } else if (dataType instanceof TimestampType) {
            Instant instant = TimestampUtils.instantFromEpochMicros((long) value);
            return PARTITION_TIMESTAMP_UTC_FORMATTER.format(instant);
        } else if (dataType instanceof TimestampNTZType) {
            Instant instant = TimestampUtils.instantFromEpochMicros((long) value);
            return PARTITION_TIMESTAMP_FORMATTER.format(
                LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
        } else if (dataType instanceof DecimalType) {
            return ((BigDecimal) value).toString();
        } else if (dataType instanceof BinaryType) {
            return new String((byte[]) value, StandardCharsets.UTF_8);
        }
        throw new UnsupportedOperationException("Unsupported partition column type: " + dataType);
    }

    /**
     * Split a pushed predicate into the data-column-only residual, dropping
     * partition-only conjuncts. Returns empty when the predicate was fully
     * partition-resolved or is null/absent.
     */
    public static Optional<Predicate> splitDataPredicate(
            Optional<Predicate> pushedFilter, Metadata metadata) {
        if (pushedFilter == null || !pushedFilter.isPresent()) {
            return Optional.empty();
        }
        PredicatePair split = splitMetadataAndDataPredicates(
            pushedFilter.get(), metadata.getPartitionColNames());
        Predicate dataPredicate = split.data;
        if (dataPredicate == AlwaysTrue.ALWAYS_TRUE) {
            return Optional.empty();
        }
        return Optional.of(dataPredicate);
    }

    /**
     * Create a {@link Literal} for the given partition value string and data type.
     * A {@code null} {@code partitionValue} yields a null literal of {@code dataType}.
     */
    public static Literal literalForPartitionValue(DataType dataType, String partitionValue) {
        if (partitionValue == null) {
            return Literal.ofNull(dataType);
        }
        if (dataType instanceof BooleanType) {
            return Literal.ofBoolean(Boolean.parseBoolean(partitionValue));
        }
        if (dataType instanceof ByteType) {
            return Literal.ofByte(Byte.parseByte(partitionValue));
        }
        if (dataType instanceof ShortType) {
            return Literal.ofShort(Short.parseShort(partitionValue));
        }
        if (dataType instanceof IntegerType) {
            return Literal.ofInt(Integer.parseInt(partitionValue));
        }
        if (dataType instanceof LongType) {
            return Literal.ofLong(Long.parseLong(partitionValue));
        }
        if (dataType instanceof FloatType) {
            return Literal.ofFloat(Float.parseFloat(partitionValue));
        }
        if (dataType instanceof DoubleType) {
            return Literal.ofDouble(Double.parseDouble(partitionValue));
        }
        if (dataType instanceof StringType) {
            return Literal.ofString(partitionValue);
        }
        if (dataType instanceof BinaryType) {
            return Literal.ofBinary(partitionValue.getBytes());
        }
        if (dataType instanceof DateType) {
            return Literal.ofDate(InternalUtils.daysSinceEpoch(Date.valueOf(partitionValue)));
        }
        if (dataType instanceof DecimalType) {
            DecimalType decimalType = (DecimalType) dataType;
            return Literal.ofDecimal(
                new BigDecimal(partitionValue),
                decimalType.getPrecision(),
                decimalType.getScale());
        }
        if (dataType instanceof TimestampType) {
            return Literal.ofTimestamp(tryParseTimestamp(partitionValue));
        }
        if (dataType instanceof TimestampNTZType) {
            return Literal.ofTimestampNtz(
                InternalUtils.microsSinceEpoch(Timestamp.valueOf(partitionValue)));
        }
        throw new UnsupportedOperationException("Unsupported partition column: " + dataType);
    }

    /** Parse a partition timestamp (standard or ISO-8601) to micros since epoch. */
    public static long tryParseTimestamp(String partitionValue) {
        Optional<Long> micros = partitionValue.contains("T")
            ? tryParseIsoTimestamp(partitionValue)
            : tryParseStandardTimestamp(partitionValue);
        if (!micros.isPresent()) {
            micros = partitionValue.contains("T")
                ? tryParseStandardTimestamp(partitionValue)
                : tryParseIsoTimestamp(partitionValue);
        }
        if (!micros.isPresent()) {
            throw new IllegalArgumentException(
                "Invalid timestamp format for partition value: " + partitionValue);
        }
        return micros.get();
    }

    // == Internal split helpers (OSS PartitionUtils semantics) ================

    private static PredicatePair splitMetadataAndDataPredicates(
            Predicate predicate, Set<String> partitionColNames) {
        String predicateName = predicate.getName();
        List<Expression> children = predicate.getChildren();
        if ("AND".equalsIgnoreCase(predicateName)) {
            Predicate left = (Predicate) children.get(0);
            Predicate right = (Predicate) children.get(1);
            PredicatePair leftResult =
                splitMetadataAndDataPredicates(left, partitionColNames);
            PredicatePair rightResult =
                splitMetadataAndDataPredicates(right, partitionColNames);
            return new PredicatePair(
                combineWithAndOp(leftResult.metadata, rightResult.metadata),
                combineWithAndOp(leftResult.data, rightResult.data));
        }
        if (hasNonPartitionColumns(children, partitionColNames)) {
            return new PredicatePair(AlwaysTrue.ALWAYS_TRUE, predicate);
        }
        return new PredicatePair(predicate, AlwaysTrue.ALWAYS_TRUE);
    }

    private static boolean hasNonPartitionColumns(
            List<Expression> children, Set<String> partitionColNames) {
        for (Expression child : children) {
            if (child instanceof Column) {
                String[] names = ((Column) child).getNames();
                if (names.length != 1
                    || !partitionColNames.contains(names[0].toLowerCase(Locale.ROOT))) {
                    return true;
                }
            } else if (hasNonPartitionColumns(child.getChildren(), partitionColNames)) {
                return true;
            }
        }
        return false;
    }

    private static Predicate combineWithAndOp(Predicate left, Predicate right) {
        String leftName = left.getName().toUpperCase(Locale.ROOT);
        String rightName = right.getName().toUpperCase(Locale.ROOT);
        if (leftName.equals("ALWAYS_FALSE") || rightName.equals("ALWAYS_FALSE")) {
            return AlwaysFalse.ALWAYS_FALSE;
        }
        if (leftName.equals("ALWAYS_TRUE")) {
            return right;
        }
        if (rightName.equals("ALWAYS_TRUE")) {
            return left;
        }
        return new And(left, right);
    }

    private static Optional<Long> tryParseStandardTimestamp(String value) {
        try {
            Timestamp ts = Timestamp.valueOf(value);
            return Optional.of(Long.valueOf(InternalUtils.microsSinceEpoch(ts)));
        } catch (IllegalArgumentException e) {
            return Optional.empty();
        }
    }

    private static Optional<Long> tryParseIsoTimestamp(String value) {
        try {
            return Optional.of(TimestampUtils.toEpochMicros(Instant.parse(value)));
        } catch (DateTimeException e) {
            return Optional.empty();
        }
    }

    /** Local stand-in for OSS Tuple2 of (metadataPredicate, dataPredicate). */
    private static final class PredicatePair {
        final Predicate metadata;
        final Predicate data;

        PredicatePair(Predicate metadata, Predicate data) {
            this.metadata = metadata;
            this.data = data;
        }
    }
}
