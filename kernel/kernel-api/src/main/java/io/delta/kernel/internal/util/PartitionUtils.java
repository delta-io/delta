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
package io.delta.kernel.internal.util;

import static io.delta.kernel.expressions.AlwaysFalse.ALWAYS_FALSE;
import static io.delta.kernel.expressions.AlwaysTrue.ALWAYS_TRUE;
import static io.delta.kernel.internal.DeltaErrors.wrapEngineException;
import static io.delta.kernel.internal.util.ExpressionUtils.createPredicate;
import static io.delta.kernel.internal.util.InternalUtils.toLowerCaseSet;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static io.delta.kernel.internal.util.SchemaUtils.casePreservingPartitionColNames;
import static java.util.Arrays.asList;

import io.delta.kernel.PartitionKeyType;
import io.delta.kernel.data.*;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ExpressionHandler;
import io.delta.kernel.expressions.*;
import io.delta.kernel.internal.DeltaErrorsInternal;
import io.delta.kernel.internal.InternalScanFileUtils;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.types.*;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.sql.Date;
import java.time.*;
import java.time.format.DateTimeFormatter;
import java.time.format.DateTimeFormatterBuilder;
import java.time.format.DateTimeParseException;
import java.time.format.ResolverStyle;
import java.time.format.SignStyle;
import java.time.temporal.ChronoField;
import java.util.*;
import java.util.stream.Collectors;

public class PartitionUtils {
  private static final DateTimeFormatter PARTITION_TIMESTAMP_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss.SSSSSS");
  private static final DateTimeFormatter PARTITION_TIMESTAMP_UTC_FORMATTER =
      DateTimeFormatter.ofPattern("yyyy-MM-dd'T'HH:mm:ss.SSSSSS'Z'").withZone(ZoneOffset.UTC);
  private static final DateTimeFormatter STANDARD_PARTITION_TIMESTAMP_PARSER =
      new DateTimeFormatterBuilder()
          .appendValue(ChronoField.YEAR, 4)
          .appendLiteral('-')
          .appendValue(ChronoField.MONTH_OF_YEAR, 1, 2, SignStyle.NOT_NEGATIVE)
          .appendLiteral('-')
          .appendValue(ChronoField.DAY_OF_MONTH, 1, 2, SignStyle.NOT_NEGATIVE)
          .appendLiteral(' ')
          .appendValue(ChronoField.HOUR_OF_DAY, 1, 2, SignStyle.NOT_NEGATIVE)
          .appendLiteral(':')
          .appendValue(ChronoField.MINUTE_OF_HOUR, 1, 2, SignStyle.NOT_NEGATIVE)
          .appendLiteral(':')
          .appendValue(ChronoField.SECOND_OF_MINUTE, 1, 2, SignStyle.NOT_NEGATIVE)
          .optionalStart()
          .appendFraction(ChronoField.NANO_OF_SECOND, 1, 9, true)
          .optionalEnd()
          .toFormatter(Locale.ROOT)
          .withResolverStyle(ResolverStyle.STRICT);
  private static final LocalDateTime GREGORIAN_CUTOVER = LocalDateTime.of(1582, 10, 15, 0, 0);
  private static final String INVALID_STANDARD_TIMESTAMP_FORMAT =
      "Timestamp format must be yyyy-mm-dd hh:mm:ss[.fffffffff]";

  private PartitionUtils() {}

  /**
   * Utility method to attach partition columns to the given data batch.
   *
   * @param dataBatch Data batch to which the partition columns will be added.
   * @param logicalReadSchema Logical schema of the table scan. Used to insert partition columns at
   *     the right positions in the data batch. This logical schema must contain column mapping
   *     metadata if column mapping is enabled.
   * @param partitionValues Map of partition column name to value.
   * @param expressionHandler Expression handler used to evaluate the partition values.
   * @return A new {@link ColumnarBatch} with the partition columns added.
   */
  public static ColumnarBatch withPartitionColumns(
      ColumnarBatch dataBatch,
      StructType logicalReadSchema,
      Map<String, String> partitionValues,
      ExpressionHandler expressionHandler) {
    if (partitionValues == null || partitionValues.isEmpty()) {
      // No partition column vectors to attach to the data batch
      return dataBatch;
    }

    // We verify that the number of partition columns in the logical schema plus the number of
    // columns in the data batch schema is equal to the length of the logical schema.
    // `partitionValues` contains all partition columns of the table (not just the requested ones),
    // so we first need to count the number of partition columns in the logical schema.
    int numPartitionColumnsInSchema =
        (int)
            logicalReadSchema.fields().stream()
                .map(ColumnMapping::getPhysicalName)
                .filter(partitionValues::containsKey)
                .count();
    if (numPartitionColumnsInSchema + dataBatch.getSchema().length()
        != logicalReadSchema.length()) {
      throw DeltaErrorsInternal.logicalPhysicalSchemaMismatch(
          numPartitionColumnsInSchema, dataBatch.getSchema().length(), logicalReadSchema.length());
    }

    for (int colIdx = 0; colIdx < logicalReadSchema.length(); colIdx++) {
      // We must iterate the logical schema in order since we insert partition columns into the data
      // batch according to their ordinal in the logical schema.
      StructField structField = logicalReadSchema.at(colIdx);
      String physicalName = ColumnMapping.getPhysicalName(structField);
      if (partitionValues.containsKey(physicalName)) {
        // Create a partition column vector
        final ColumnarBatch finalDataBatch = dataBatch;
        Literal partitionValue =
            literalForPartitionValue(structField.getDataType(), partitionValues.get(physicalName));
        ExpressionEvaluator evaluator =
            wrapEngineException(
                () ->
                    expressionHandler.getEvaluator(
                        finalDataBatch.getSchema(), partitionValue, structField.getDataType()),
                "Get the expression evaluator for partition column %s with type=%s and value=%s",
                physicalName,
                structField.getDataType(),
                partitionValues.get(physicalName));

        ColumnVector partitionVector =
            wrapEngineException(
                () -> evaluator.eval(finalDataBatch),
                "Evaluating the partition value expression %s",
                partitionValue);
        dataBatch = dataBatch.withNewColumn(colIdx, structField, partitionVector);
      }
    }

    return dataBatch;
  }

  /**
   * Convert the given partition values to a {@link MapValue} that can be serialized to a Delta
   * commit file.
   *
   * @param partitionValueMap Expected the partition column names to be same case as in the schema.
   *     We want to preserve the case of the partition column names when serializing to the Delta
   *     commit file.
   * @return {@link MapValue} representing the serialized partition values that can be written to a
   *     Delta commit file.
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
   * Equivalent to {@link #validateAndSanitizePartitionValues(StructType, List, Map,
   * PartitionKeyType)} with {@link PartitionKeyType#LOGICAL}; {@code partitionValues} keys are
   * logical partition column names.
   *
   * @param tableSchema Schema of the table.
   * @param partitionColNames Partition column name. These should be from the table metadata that
   *     retain the same case as in the table schema.
   * @param partitionValues Map of partition column to value map given by the connector
   * @return Sanitized partition values.
   */
  public static Map<String, Literal> validateAndSanitizePartitionValues(
      StructType tableSchema,
      List<String> partitionColNames,
      Map<String, Literal> partitionValues) {
    return validateAndSanitizePartitionValues(
        tableSchema, partitionColNames, partitionValues, PartitionKeyType.LOGICAL);
  }

  /**
   * Validate {@code partitionValues} contains a value for every partition column and that each
   * value's type matches its column, then return the values sanitized to the case of the partition
   * column names.
   *
   * @param tableSchema Schema of the table.
   * @param partitionColNames Logical partition column names, in the same case as in the table
   *     schema.
   * @param partitionValues Map of partition column to value given by the connector, keyed per
   *     {@code partitionKeyType}.
   * @param partitionKeyType Whether {@code partitionValues} keys are logical or physical column
   *     names.
   * @return Sanitized partition values, keyed per {@code partitionKeyType}.
   */
  public static Map<String, Literal> validateAndSanitizePartitionValues(
      StructType tableSchema,
      List<String> partitionColNames,
      Map<String, Literal> partitionValues,
      PartitionKeyType partitionKeyType) {

    // Resolve the partition column names in partitionKeyType's name space, and the field for each
    // name used to check the value's type.
    List<String> expectedColNames = new ArrayList<>(partitionColNames.size());
    Map<String, StructField> colNameToField = new HashMap<>();
    for (String logicalName : partitionColNames) {
      StructField field = tableSchema.get(logicalName);
      String name =
          partitionKeyType == PartitionKeyType.PHYSICAL
              ? ColumnMapping.getPhysicalName(field)
              : logicalName;
      expectedColNames.add(name);
      colNameToField.put(name, field);
    }

    if (!toLowerCaseSet(expectedColNames).equals(toLowerCaseSet(partitionValues.keySet()))) {
      throw new IllegalArgumentException(
          String.format(
              "Partition values provided are not matching the partition columns. "
                  + "Partition columns: %s, Partition values: %s",
              expectedColNames, partitionValues));
    }

    // Convert the partition column names in given `partitionValues` to schema case. Schema
    // case is the exact case the column name was given by the connector when creating the
    // table. Comparing the column names is case-insensitive, but preserve the case as stored
    // in the table metadata when writing the partition column name to DeltaLog
    // (`partitionValues` in `AddFile`) or generating the target directory for writing the
    // data belonging to a partition.
    Map<String, Literal> schemaCasePartitionValues =
        casePreservingPartitionColNames(expectedColNames, partitionValues);

    // validate types are the same
    schemaCasePartitionValues
        .entrySet()
        .forEach(
            entry -> {
              String partColName = entry.getKey();
              Literal partValue = entry.getValue();
              StructField partColField = colNameToField.get(partColName);

              // this shouldn't happen as we have already validated the partition column names
              checkArgument(
                  partColField != null,
                  "Partition column %s is not present in the table schema",
                  partColName);
              DataType partColType = partColField.getDataType();

              if (!partColType.isWriteCompatible(partValue.getDataType())) {
                throw new IllegalArgumentException(
                    String.format(
                        "Partition column %s is of type %s but the value provided is of type %s",
                        partColName, partColType, partValue.getDataType()));
              }
            });

    return schemaCasePartitionValues;
  }

  /**
   * Validate that the given predicate references only (and at least one) partition columns.
   *
   * @throws IllegalArgumentException if the predicate does not reference any partition columns or
   *     if it references any data columns
   */
  public static void validatePredicateOnlyOnPartitionColumns(
      Predicate predicate, Set<String> partitionColNames) {
    final Tuple2<Predicate, Predicate> metadataAndDataPredicates =
        splitMetadataAndDataPredicates(predicate, partitionColNames);
    final Predicate metadataPredicate = metadataAndDataPredicates._1;
    final Predicate dataPredicate = metadataAndDataPredicates._2;

    if (metadataPredicate == AlwaysTrue.ALWAYS_TRUE) {
      throw new IllegalArgumentException(
          String.format(
              "Partition predicate must contain at least one partition column: %s", predicate));
    }

    if (dataPredicate != AlwaysTrue.ALWAYS_TRUE) {
      throw new IllegalArgumentException(
          String.format("Partition predicate must contain only partition columns: %s", predicate));
    }
  }

  /**
   * Split the given predicate into predicate on partition columns and predicate on data columns.
   *
   * @param predicate
   * @param partitionColNames
   * @return Tuple of partition column predicate and data column predicate.
   */
  public static Tuple2<Predicate, Predicate> splitMetadataAndDataPredicates(
      Predicate predicate, Set<String> partitionColNames) {
    String predicateName = predicate.getName();
    List<Expression> children = predicate.getChildren();
    if ("AND".equalsIgnoreCase(predicateName)) {
      Predicate left = (Predicate) children.get(0);
      Predicate right = (Predicate) children.get(1);
      Tuple2<Predicate, Predicate> leftResult =
          splitMetadataAndDataPredicates(left, partitionColNames);
      Tuple2<Predicate, Predicate> rightResult =
          splitMetadataAndDataPredicates(right, partitionColNames);

      return new Tuple2<>(
          combineWithAndOp(leftResult._1, rightResult._1),
          combineWithAndOp(leftResult._2, rightResult._2));
    }
    if (hasNonPartitionColumns(children, partitionColNames)) {
      return new Tuple2<>(ALWAYS_TRUE, predicate);
    } else {
      return new Tuple2<>(predicate, ALWAYS_TRUE);
    }
  }

  /**
   * Rewrite the given predicate on partition columns on `partitionValues_parsed` in checkpoint
   * schema. The rewritten predicate can be pushed to the Parquet reader when reading the checkpoint
   * files.
   *
   * @param predicate Predicate on partition columns.
   * @param partitionColNameToField Map of partition column name (in lower case) to its {@link
   *     StructField}.
   * @return Rewritten {@link Predicate} on `partitionValues_parsed` in `add`.
   */
  public static Predicate rewritePartitionPredicateOnCheckpointFileSchema(
      Predicate predicate, Map<String, StructField> partitionColNameToField) {
    return createPredicate(
        predicate.getName(),
        predicate.getChildren().stream()
            .map(child -> rewriteColRefOnPartitionValuesParsed(child, partitionColNameToField))
            .collect(Collectors.toList()),
        predicate.getCollationIdentifier());
  }

  private static Expression rewriteColRefOnPartitionValuesParsed(
      Expression expression, Map<String, StructField> partitionColMetadata) {
    if (expression instanceof Column) {
      Column column = (Column) expression;
      String partColName = column.getNames()[0];
      StructField partColField = partitionColMetadata.get(partColName.toLowerCase(Locale.ROOT));
      if (partColField == null) {
        throw new IllegalArgumentException(partColName + " is not present in metadata");
      }

      String partColPhysicalName = ColumnMapping.getPhysicalName(partColField);

      return InternalScanFileUtils.getPartitionValuesParsedRefInAddFile(partColPhysicalName);
    } else if (expression instanceof Predicate) {
      return rewritePartitionPredicateOnCheckpointFileSchema(
          (Predicate) expression, partitionColMetadata);
    }

    return expression;
  }

  /**
   * Utility method to rewrite the partition predicate referring to the table schema as predicate
   * referring to the {@code partitionValues} in scan files read from Delta log. The scan file batch
   * is returned by the {@link io.delta.kernel.Scan#getScanFiles(Engine)}.
   *
   * <p>E.g. given predicate on partition columns: {@code p1 = 'new york' && p2 >= 26} where p1 is
   * of type string and p2 is of int Rewritten expression looks like: {@code
   * element_at(Column('add', 'partitionValues'), 'p1') = 'new york' &&
   * partition_value(element_at(Column('add', 'partitionValues'), 'p2'), 'integer') >= 26}
   *
   * <p>The column `add.partitionValues` is a {@literal map(string -> string)} type. Each partition
   * values is in string serialization format according to the Delta protocol. Expression
   * `partition_value` deserializes the string value into the given partition column type value.
   * String type partition values don't need any deserialization.
   *
   * @param predicate Predicate containing filters only on partition columns.
   * @param partitionColMetadata Map of partition column name (in lower case) to its type.
   * @return
   */
  public static Predicate rewritePartitionPredicateOnScanFileSchema(
      Predicate predicate, Map<String, StructField> partitionColMetadata) {
    return createPredicate(
        predicate.getName(),
        predicate.getChildren().stream()
            .map(child -> rewritePartitionColumnRef(child, partitionColMetadata))
            .collect(Collectors.toList()),
        predicate.getCollationIdentifier());
  }

  private static Expression rewritePartitionColumnRef(
      Expression expression, Map<String, StructField> partitionColMetadata) {
    Column scanFilePartitionValuesRef = InternalScanFileUtils.ADD_FILE_PARTITION_COL_REF;
    if (expression instanceof Column) {
      Column column = (Column) expression;
      String partColName = column.getNames()[0];
      StructField partColField = partitionColMetadata.get(partColName.toLowerCase(Locale.ROOT));
      if (partColField == null) {
        throw new IllegalArgumentException(partColName + " is not present in metadata");
      }
      DataType partColType = partColField.getDataType();
      String partColPhysicalName = ColumnMapping.getPhysicalName(partColField);

      Expression elementAt =
          new ScalarExpression(
              "element_at",
              asList(scanFilePartitionValuesRef, Literal.ofString(partColPhysicalName)));

      if (partColType instanceof StringType) {
        return elementAt;
      }

      // Add expression to decode the partition value based on the partition column type.
      return new PartitionValueExpression(elementAt, partColType);
    } else if (expression instanceof Predicate) {
      return rewritePartitionPredicateOnScanFileSchema(
          (Predicate) expression, partitionColMetadata);
    }

    return expression;
  }

  /**
   * Translates the given logical partition column names to their physical (column-mapping) names.
   *
   * <p>For a column-mapped table the on-disk Hive-style partition directory and the {@code AddFile}
   * partition-value keys are stored under the physical {@code col-<uuid>} names. Callers pass
   * logical partition column names so this rewrites each to {@link
   * ColumnMapping#getPhysicalName(StructField)}. Returns the input unchanged when column mapping is
   * disabled.
   *
   * @param logicalSchema the table's logical schema.
   * @param partitionColNames logical partition column names, in partition order.
   * @param mode the table's column mapping mode.
   * @return the physical partition column names, in the same order.
   */
  public static List<String> toPhysicalPartitionColNames(
      StructType logicalSchema,
      List<String> partitionColNames,
      ColumnMapping.ColumnMappingMode mode) {
    if (!ColumnMapping.isColumnMappingModeEnabled(mode)) {
      return partitionColNames;
    }
    return partitionColNames.stream()
        .map(name -> ColumnMapping.getPhysicalName(logicalSchema.get(name)))
        .collect(Collectors.toList());
  }

  /**
   * Rewrites the keys of a logical-keyed partition-value map to their physical (column mapping)
   * names. Returns the input unchanged when column mapping is disabled.
   *
   * @param logicalSchema the table's logical schema.
   * @param partitionValues partition values keyed by logical partition column name.
   * @param mode the table's column mapping mode.
   * @return partition values keyed by physical partition column name.
   */
  public static Map<String, Literal> toPhysicalPartitionValues(
      StructType logicalSchema,
      Map<String, Literal> partitionValues,
      ColumnMapping.ColumnMappingMode mode) {
    if (!ColumnMapping.isColumnMappingModeEnabled(mode)) {
      return partitionValues;
    }
    Map<String, Literal> physicalValues = new LinkedHashMap<>();
    for (Map.Entry<String, Literal> entry : partitionValues.entrySet()) {
      physicalValues.put(
          ColumnMapping.getPhysicalName(logicalSchema.get(entry.getKey())), entry.getValue());
    }
    return physicalValues;
  }

  /**
   * Get the target directory for writing data for given partition values. Example: Given partition
   * values (part1=1, part2='abc'), the target directory will be for a table rooted at
   * 's3://bucket/table': 's3://bucket/table/part1=1/part2=abc'.
   *
   * @param dataRoot Root directory where the data is stored.
   * @param partitionColNames Partition column names. We need this to create the target directory
   *     structure that is consistent levels of directories.
   * @param partitionValues Partition values to create the target directory.
   * @return Target directory path.
   */
  public static String getTargetDirectory(
      String dataRoot, List<String> partitionColNames, Map<String, Literal> partitionValues) {
    Path targetDirectory = new Path(dataRoot);
    for (String partitionColName : partitionColNames) {
      Literal partitionValue = partitionValues.get(partitionColName);
      checkArgument(
          partitionValue != null,
          "Partition column value is missing for column: %s",
          partitionColName);
      String serializedValue = serializePartitionValue(partitionValue);
      if (serializedValue == null) {
        // Follow the delta-spark behavior to use "__HIVE_DEFAULT_PARTITION__" for null
        serializedValue = "__HIVE_DEFAULT_PARTITION__";
      } else {
        serializedValue = escapePartitionValue(serializedValue);
      }
      String partitionDirectory = partitionColName + "=" + serializedValue;
      targetDirectory = new Path(targetDirectory, partitionDirectory);
    }

    return targetDirectory.toString();
  }

  private static boolean hasNonPartitionColumns(
      List<Expression> children, Set<String> partitionColNames) {
    for (Expression child : children) {
      if (child instanceof Column) {
        String[] names = ((Column) child).getNames();
        // Partition columns are never of nested types.
        if (names.length != 1 || !partitionColNames.contains(names[0].toLowerCase(Locale.ROOT))) {
          return true;
        }
      } else {
        if (hasNonPartitionColumns(child.getChildren(), partitionColNames)) {
          return true;
        }
      }
    }
    return false;
  }

  private static Predicate combineWithAndOp(Predicate left, Predicate right) {
    String leftName = left.getName().toUpperCase();
    String rightName = right.getName().toUpperCase();
    if (leftName.equals("ALWAYS_FALSE") || rightName.equals("ALWAYS_FALSE")) {
      return ALWAYS_FALSE;
    }
    if (leftName.equals("ALWAYS_TRUE")) {
      return right;
    }
    if (rightName.equals("ALWAYS_TRUE")) {
      return left;
    }
    return new And(left, right);
  }

  /**
   * Try parsing the standard formatted timestamp (e.g. 2024-03-11 11:00:00.123456). Return the
   * number of microseconds since epoch.
   */
  private static Optional<Long> tryParseStandardTimestamp(String value) {
    try {
      return Optional.of(parseStandardTimestamp(value));
    } catch (IllegalArgumentException e) {
      return Optional.empty();
    }
  }

  /** Parse a standard timestamp as UTC without consulting the JVM default time zone. */
  public static long parseStandardTimestamp(String value) {
    if (value == null) {
      throw new IllegalArgumentException("null string");
    }
    String trimmed = value.trim();
    try {
      LocalDateTime parsed = LocalDateTime.parse(trimmed, STANDARD_PARTITION_TIMESTAMP_PARSER);
      if (!parsed.isBefore(GREGORIAN_CUTOVER)) {
        return TimestampUtils.toEpochMicros(parsed);
      }
    } catch (DateTimeParseException ignored) {
      // The legacy parser also accepts signed and out-of-range time fields.
    }
    return TimestampUtils.toEpochMicros(parseLegacyStandardTimestamp(trimmed));
  }

  private static LocalDateTime parseLegacyStandardTimestamp(String value) {
    int separator = value.indexOf(' ');
    if (separator < 0) {
      throw new IllegalArgumentException(INVALID_STANDARD_TIMESTAMP_FORMAT);
    }
    int firstDash = value.indexOf('-');
    int secondDash = value.indexOf('-', firstDash + 1);
    if (firstDash != 4
        || secondDash <= firstDash + 1
        || secondDash > firstDash + 3
        || separator <= secondDash + 1
        || separator > secondDash + 3) {
      throw new IllegalArgumentException(INVALID_STANDARD_TIMESTAMP_FORMAT);
    }
    int year = Integer.parseInt(value, 0, firstDash, 10);
    int month = Integer.parseInt(value, firstDash + 1, secondDash, 10);
    int day = Integer.parseInt(value, secondDash + 1, separator, 10);
    if (month < 1 || month > 12 || day < 1 || day > 31) {
      throw new IllegalArgumentException(INVALID_STANDARD_TIMESTAMP_FORMAT);
    }
    int firstColon = value.indexOf(':', separator + 1);
    int secondColon = value.indexOf(':', firstColon + 1);
    if (firstColon < 0 || secondColon < 0 || secondColon >= value.length() - 1) {
      throw new IllegalArgumentException(INVALID_STANDARD_TIMESTAMP_FORMAT);
    }
    int hour = Integer.parseInt(value, separator + 1, firstColon, 10);
    int minute = Integer.parseInt(value, firstColon + 1, secondColon, 10);
    int dot = value.indexOf('.', secondColon + 1);
    int second;
    int nanos = 0;
    if (dot >= 0) {
      if (dot == value.length() - 1) {
        throw new IllegalArgumentException(INVALID_STANDARD_TIMESTAMP_FORMAT);
      }
      second = Integer.parseInt(value, secondColon + 1, dot, 10);
      int fractionLength = value.length() - dot - 1;
      if (fractionLength > 9 || !Character.isDigit(value.charAt(dot + 1))) {
        throw new IllegalArgumentException(INVALID_STANDARD_TIMESTAMP_FORMAT);
      }
      nanos = Integer.parseInt(value, dot + 1, value.length(), 10);
      for (int i = fractionLength; i < 9; i++) {
        nanos *= 10;
      }
    } else {
      second = Integer.parseInt(value, secondColon + 1, value.length(), 10);
    }
    // Match the legacy UTC calendar's lenient normalization and Gregorian cutover.
    Calendar calendar = new GregorianCalendar(TimeZone.getTimeZone("UTC"), Locale.ROOT);
    calendar.clear();
    calendar.set(year, month - 1, day, hour, minute, second);
    return LocalDateTime.of(
        calendar.get(Calendar.YEAR),
        calendar.get(Calendar.MONTH) + 1,
        calendar.get(Calendar.DAY_OF_MONTH),
        calendar.get(Calendar.HOUR_OF_DAY),
        calendar.get(Calendar.MINUTE),
        calendar.get(Calendar.SECOND),
        nanos);
  }

  /**
   * Try parsing the ISO8601 formatted timestamp (e.g. 1970-01-01T00:00:00.123456Z). Return the
   * number of microseconds since epoch.
   */
  private static Optional<Long> tryParseIsoTimestamp(String value) {
    try {
      return Optional.of(TimestampUtils.toEpochMicros(Instant.parse(value)));
    } catch (DateTimeParseException e) {
      return Optional.empty();
    }
  }

  /**
   * Try parsing the timestamp, could be in the standard format or ISO8601 format. Return the
   * Literal Object.
   */
  public static long tryParseTimestamp(String partitionValue) {
    // ISO8601 format contains 'T' separator, standard format uses space
    Optional<Long> micros =
        partitionValue.contains("T")
            ? tryParseIsoTimestamp(partitionValue)
            : tryParseStandardTimestamp(partitionValue);

    // If the first attempt failed, try the other format as fallback (this really shouldn't happen)
    if (!micros.isPresent()) {
      micros =
          partitionValue.contains("T")
              ? tryParseStandardTimestamp(partitionValue)
              : tryParseIsoTimestamp(partitionValue);
    }

    return micros.orElseThrow(
        () -> DeltaErrorsInternal.invalidTimestampFormatForPartitionValue(partitionValue));
  }

  /**
   * Create a Literal object for the given partition value and data type.
   *
   * @param dataType The data type of the partition value.
   * @param partitionValue The partition value to create the Literal object for.
   * @return The Literal object for the given partition value and data type.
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
          new BigDecimal(partitionValue), decimalType.getPrecision(), decimalType.getScale());
    }
    if (dataType instanceof TimestampType) {
      return Literal.ofTimestamp(tryParseTimestamp(partitionValue));
    }
    if (dataType instanceof TimestampNTZType) {
      return Literal.ofTimestampNtz(parseStandardTimestamp(partitionValue));
    }

    throw new UnsupportedOperationException("Unsupported partition column: " + dataType);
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
      return PARTITION_TIMESTAMP_FORMATTER.format(LocalDateTime.ofInstant(instant, ZoneOffset.UTC));
    } else if (dataType instanceof DecimalType) {
      return ((BigDecimal) value).toString();
    } else if (dataType instanceof BinaryType) {
      return new String((byte[]) value, StandardCharsets.UTF_8);
    }
    throw new UnsupportedOperationException("Unsupported partition column type: " + dataType);
  }

  ////////////////////////////////////////////////////////////////////////////////////////////////
  // The following string escaping code is mainly copied from Spark                             //
  // (org.apache.spark.sql.catalyst.catalog.ExternalCatalogUtils) which is copied from          //
  // Hive (o.a.h.h.common.FileUtils).                                                           //
  ////////////////////////////////////////////////////////////////////////////////////////////////
  private static final BitSet CHARS_TO_ESCAPE = new BitSet(128);

  static {
    // ASCII 01-1F are HTTP control characters that need to be escaped.
    char[] controlChars =
        new char[] {
          '\u0001', '\u0002', '\u0003', '\u0004', '\u0005', '\u0006', '\u0007', '\b', '\t', '\n',
          '\u000B', '\f', '\r', '\u000E', '\u000F', '\u0010', '\u0011', '\u0012', '\u0013',
          '\u0014', '\u0015', '\u0016', '\u0017', '\u0018', '\u0019', '\u001A', '\u001B', '\u001C',
          '\u001D', '\u001E', '\u001F', '"', '#', '%', '\'', '*', '/', ':', '=', '?', '\\',
          '\u007F', '{', '[', ']', '^'
        };

    for (char c : controlChars) {
      CHARS_TO_ESCAPE.set(c);
    }
  }

  /**
   * Escapes the given string to be used as a partition value in the path. Basically this escapes
   *
   * <ul>
   *   <li>characters that can't be in a file path. E.g. `a\nb` will be escaped to `a%0Ab`.
   *   <li>character that are cause ambiguity in partition value parsing. E.g. For partition column
   *       `a` having value `b=c`, the path should be `a=b%3Dc`
   * </ul>
   *
   * @param value The partition value to escape.
   * @return The escaped partition value.
   */
  private static String escapePartitionValue(String value) {
    StringBuilder escaped = new StringBuilder(value.length());
    for (int i = 0; i < value.length(); i++) {
      char c = value.charAt(i);
      if (c >= 0 && c < CHARS_TO_ESCAPE.size() && CHARS_TO_ESCAPE.get(c)) {
        escaped.append('%');
        escaped.append(String.format("%02X", (int) c));
      } else {
        escaped.append(c);
      }
    }
    return escaped.toString();
  }
}
