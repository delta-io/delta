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
package io.delta.kernel.defaults.internal.parquet;

import static io.delta.kernel.internal.util.ColumnMapping.PARQUET_FIELD_NESTED_IDS_METADATA_KEY;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static java.lang.String.format;
import static org.apache.parquet.schema.LogicalTypeAnnotation.TimeUnit.MICROS;
import static org.apache.parquet.schema.LogicalTypeAnnotation.decimalType;
import static org.apache.parquet.schema.LogicalTypeAnnotation.timestampType;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BINARY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.BOOLEAN;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.DOUBLE;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FIXED_LEN_BYTE_ARRAY;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.FLOAT;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT32;
import static org.apache.parquet.schema.PrimitiveType.PrimitiveTypeName.INT64;
import static org.apache.parquet.schema.Type.Repetition.OPTIONAL;
import static org.apache.parquet.schema.Type.Repetition.REQUIRED;
import static org.apache.parquet.schema.Types.primitive;

import io.delta.kernel.internal.util.ColumnMapping;
import io.delta.kernel.types.*;
import java.util.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.stream.Collectors;
import org.apache.parquet.column.schema.EdgeInterpolationAlgorithm;
import org.apache.parquet.schema.*;
import org.apache.parquet.schema.LogicalTypeAnnotation.DecimalLogicalTypeAnnotation;
import org.apache.parquet.schema.Type.Repetition;

/** Utility methods for Delta schema to Parquet schema conversion. */
class ParquetSchemaUtils {

  /**
   * Constants that help if a Decimal type can be stored as INT32 or INT64 based on the precision.
   * The maximum precision that can be stored in INT32 is 9 and in INT64 is 18. If the precision
   * exceeds these values, then the DecimalType is stored as FIXED_LEN_BYTE_ARRAY.
   */
  public static final int DECIMAL_MAX_DIGITS_IN_INT = 9;

  public static final int DECIMAL_MAX_DIGITS_IN_LONG = 18;

  /**
   * Maximum number of bytes required to store a decimal of a given precision as
   * FIXED_LEN_BYTE_ARRAY in Parquet.
   */
  public static final List<Integer> MAX_BYTES_PER_PRECISION;

  static {
    List<Integer> maxBytesPerPrecision = new ArrayList<>();
    for (int i = 0; i <= 38; i++) {
      int numBytes = 1;
      while (Math.pow(2.0, 8 * numBytes - 1) < Math.pow(10.0, i)) {
        numBytes += 1;
      }
      maxBytesPerPrecision.add(numBytes);
    }
    MAX_BYTES_PER_PRECISION = Collections.unmodifiableList(maxBytesPerPrecision);
  }

  private ParquetSchemaUtils() {}

  /**
   * Given the file schema in Parquet file and selected columns by Delta, return a subschema of the
   * file schema.
   *
   * @param fileSchema
   * @param deltaType
   * @return
   */
  static MessageType pruneSchema(
      GroupType fileSchema /* parquet */, StructType deltaType /* delta-kernel */) {
    return new MessageType("fileSchema", pruneFields(fileSchema, deltaType));
  }

  /**
   * Search for the Parquet type in {@code groupType} of subfield which is equivalent to given
   * {@code field}.
   *
   * @param groupType Parquet group type coming from the file schema.
   * @param field Sub field given as Delta Kernel's {@link StructField}
   * @return {@link Type} of the Parquet field. Returns {@code null}, if not found or if {@code
   *     field} is VOID.
   */
  static Type findSubFieldType(
      GroupType groupType, StructField field, Map<Integer, Type> parquetFieldIdToTypeMap) {
    if (field.getDataType() instanceof VoidType) {
      // VOID columns are read as nulls even if a file stores a column with the same name or id.
      return null;
    }

    // First search by the field id. If not found, search by case-sensitive name. Finally
    // by the case-insensitive name.
    // For Delta readers, no need to use the nested field ids added as part of icebergCompatV2
    Optional<Integer> fieldId = getFieldId(field.getMetadata());
    if (fieldId.isPresent()) {
      Type subType = parquetFieldIdToTypeMap.get(fieldId.get());
      if (subType != null) {
        return subType;
      }
    }

    final String columnName = field.getName();
    if (groupType.containsField(columnName)) {
      return groupType.getType(columnName);
    }
    // Parquet is case-sensitive, but the engine that generated the parquet file may not be.
    // Check for direct match above but if no match found, try case-insensitive match.
    for (Type type : groupType.getFields()) {
      if (type.getName().equalsIgnoreCase(columnName)) {
        return type;
      }
    }

    return null;
  }

  /** Returns a map from field id to Parquet type for fields that have the field id set. */
  static Map<Integer, Type> getParquetFieldToTypeMap(GroupType parquetGroupType) {
    // Generate the field id to Parquet type map only if the read schema has field ids.
    return parquetGroupType.getFields().stream()
        .filter(subFieldType -> subFieldType.getId() != null)
        .collect(
            Collectors.toMap(
                subFieldType -> subFieldType.getId().intValue(),
                subFieldType -> subFieldType,
                (u, v) -> {
                  throw new IllegalStateException(
                      format(
                          "Parquet file contains multiple columns "
                              + "(%s, %s) with the same field id",
                          u, v));
                }));
  }

  /**
   * Convert the given Kernel schema to Parquet's schema
   *
   * @param structType Kernel schema object
   * @return {@link MessageType} representing the schema in Parquet format.
   */
  static MessageType toParquetSchema(StructType structType) {
    BiFunction<Optional<Integer>, Boolean, Optional<Integer>> fieldIdValidator =
        createFieldIdValidator(structType);
    List<Type> types = new ArrayList<>();
    for (StructField structField : structType.fields()) {
      Optional<Integer> fieldId =
          fieldIdValidator.apply(
              getFieldId(structField.getMetadata()), false /* isNestedFieldId */);
      types.add(
          toParquetType(
              structField /* nearestAncestor with struct field */,
              structField.getName() /* relativePath to nearestAncestor */,
              structField.getDataType(),
              structField.getName(),
              structField.isNullable() ? OPTIONAL : REQUIRED,
              fieldId,
              fieldIdValidator));
    }
    return new MessageType("DefaultKernelSchema", types);
  }

  private static List<Type> pruneFields(GroupType type, StructType deltaDataType) {
    // prune fields including nested pruning like in pruneSchema
    final Map<Integer, Type> parquetFieldIdToTypeMap = getParquetFieldToTypeMap(type);

    return deltaDataType.fields().stream()
        .map(
            column -> {
              Type subType = findSubFieldType(type, column, parquetFieldIdToTypeMap);
              if (subType != null) {
                return prunedType(subType, column.getDataType());
              } else {
                return null;
              }
            })
        .filter(Objects::nonNull)
        .collect(Collectors.toList());
  }

  private static Type prunedType(Type type, DataType deltaType) {
    if (type instanceof GroupType && deltaType instanceof StructType) {
      GroupType groupType = (GroupType) type;
      StructType structType = (StructType) deltaType;
      List<Type> prunedFields = pruneFields(groupType, structType);
      if (prunedFields.isEmpty() && groupType.getFieldCount() > 0) {
        // None of the requested fields are in the file (e.g. they are all VOID or were added
        // later). Parquet does not support empty groups, and without any column we cannot tell a
        // null struct from a non-null struct. Keep one column from the file so the struct's
        // null state is still read; its values are ignored by the reader.
        prunedFields = Collections.singletonList(firstLeafOnlyType(groupType.getType(0)));
      }
      return groupType.withNewFields(prunedFields);
    } else if (type instanceof GroupType && deltaType instanceof ArrayType) {
      GroupType arrayGroupType = (GroupType) type;
      ArrayType deltaArrayType = (ArrayType) deltaType;
      // For standard 3-level arrays, extract the element type and recursively prune it
      Type elementType = validateAndGetThreeLevelParquetArrayElementType(arrayGroupType);
      Type listField = arrayGroupType.getType(0);
      GroupType listGroup = (GroupType) listField;

      GroupType newListGroup =
          listGroup.withNewFields(
              Collections.singletonList(prunedType(elementType, deltaArrayType.getElementType())));
      return arrayGroupType.withNewFields(Collections.singletonList(newListGroup));
    } else {
      // TODO: prune map key and value types. Until then, a struct inside a map is read with its
      // full file group, and the reader discards the values of the stored fields that are not read.
      return type;
    }
  }

  /**
   * Returns the given type pruned down to its first leaf column, following the first field of plain
   * groups. Annotated groups (e.g. lists and maps) are returned unchanged to keep a valid
   * structure.
   */
  private static Type firstLeafOnlyType(Type type) {
    if (type.isPrimitive()
        || type.getLogicalTypeAnnotation() != null
        || type.asGroupType().getFieldCount() == 0) {
      return type;
    }
    GroupType groupType = type.asGroupType();
    return groupType.withNewFields(
        Collections.singletonList(firstLeafOnlyType(groupType.getType(0))));
  }

  /**
   * Validates and extracts the element type from a 3-level Parquet array type.
   *
   * <p>According to Parquet specification, all arrays (including primitive arrays) should use the
   * standard 3-level structure:
   *
   * <pre>
   * optional group array_field (LIST) {
   *   repeated group list {
   *     optional <element-type> element;
   *   }
   * }
   * </pre>
   *
   * Examples: - For array of int:
   *
   * <pre>
   * optional group array_field (LIST) {
   *   repeated group list {
   *     optional int32 element;
   *   }
   * }
   * </pre>
   *
   * - For array of struct{x:int, y:string};:
   *
   * <pre>
   * optional group array_field (LIST) {
   *   repeated group list {
   *     optional group element {
   *       optional int32 x;
   *       optional binary y (STRING);
   *     }
   *   }
   * }
   * </pre>
   *
   * @param arrayGroupType The group type of the array, which must be a LIST.
   * @return The Parquet type of the array element.
   * @throws IllegalArgumentException if the structure doesn't follow 3-level format.
   */
  public static Type validateAndGetThreeLevelParquetArrayElementType(GroupType arrayGroupType) {
    checkArgument(
        arrayGroupType.getFieldCount() == 1,
        "In Parquet's 3-level structure, group type must only contain one sub field: %s",
        arrayGroupType);

    Type listField = arrayGroupType.getType(0);
    checkArgument(
        listField.isRepetition(Type.Repetition.REPEATED),
        "Array list field must be repeated: %s",
        listField);

    // Ensure this is a proper 3-level structure
    checkArgument(
        listField instanceof GroupType,
        "Expected 3-level array structure with repeated group, but got: %s",
        listField);

    // array_field.list
    GroupType listGroup = (GroupType) listField;
    checkArgument(
        listGroup.getFieldCount() == 1,
        "Array list group must have exactly one element: %s",
        listGroup);

    // array_field.list.element
    return listGroup.getType(0);
  }

  /**
   * Converts a Delta type {@code dataType} to a Parquet type.
   *
   * @param nearestAncestor The nearest ancestor with a {@link StructField}. This ancestor
   *     represents the current node or nearest node on the path to the current node from root of
   *     the schema.
   * @param relativePath The relative path to this element from {@code nearestAncestor}. For
   *     example, consider a column type {@code col1 STRUCT(a INT, b STRUCT(c INT, d ARRAY(INT)))}.
   *     The absolute path to the nested {@code element} field of the list is col1.b.d.element,
   *     while the relative path is d.element, i.e., relative to the nearest ancestor with a struct
   *     field.
   * @param dataType The Delta type to be converted to a Parquet type.
   * @param name The name of the field.
   * @param repetition The {@link Repetition} of the field.
   * @param fieldId The field ID of the field. If present, the field ID is added to the Parquet
   *     type.
   * @return The Parquet type representing the given Delta type.
   */
  private static Type toParquetType(
      StructField nearestAncestor,
      String relativePath,
      DataType dataType,
      String name,
      Repetition repetition,
      Optional<Integer> fieldId,
      BiFunction<Optional<Integer>, Boolean, Optional<Integer>> fieldIdValidator) {
    Type type;
    if (dataType instanceof BooleanType) {
      type = primitive(BOOLEAN, repetition).named(name);
    } else if (dataType instanceof ByteType
        || dataType instanceof ShortType
        || dataType instanceof IntegerType) {
      type = primitive(INT32, repetition).named(name);
    } else if (dataType instanceof LongType) {
      type = primitive(INT64, repetition).named(name);
    } else if (dataType instanceof FloatType) {
      type = primitive(FLOAT, repetition).named(name);
    } else if (dataType instanceof DoubleType) {
      type = primitive(DOUBLE, repetition).named(name);
    } else if (dataType instanceof DecimalType) {
      DecimalType decimalType = (DecimalType) dataType;
      int precision = decimalType.getPrecision();
      int scale = decimalType.getScale();
      // DecimalType constructor already has checks to make sure the precision and scale are
      // within the valid range. No need to check them again.

      DecimalLogicalTypeAnnotation decimalAnnotation = decimalType(scale, precision);
      if (precision <= DECIMAL_MAX_DIGITS_IN_INT) {
        type = primitive(INT32, repetition).as(decimalAnnotation).named(name);
      } else if (precision <= DECIMAL_MAX_DIGITS_IN_LONG) {
        type = primitive(INT64, repetition).as(decimalAnnotation).named(name);
      } else {
        type =
            primitive(FIXED_LEN_BYTE_ARRAY, repetition)
                .as(decimalAnnotation)
                .length(MAX_BYTES_PER_PRECISION.get(precision))
                .named(name);
      }
    } else if (dataType instanceof StringType) {
      type = primitive(BINARY, repetition).as(LogicalTypeAnnotation.stringType()).named(name);
    } else if (dataType instanceof BinaryType) {
      type = primitive(BINARY, repetition).named(name);
    } else if (dataType instanceof GeometryType) {
      GeometryType geomType = (GeometryType) dataType;
      type =
          primitive(BINARY, repetition)
              .as(LogicalTypeAnnotation.geometryType(geomType.getCRS()))
              .named(name);
    } else if (dataType instanceof GeographyType) {
      GeographyType geogType = (GeographyType) dataType;
      type =
          primitive(BINARY, repetition)
              .as(
                  LogicalTypeAnnotation.geographyType(
                      geogType.getCRS(), toEdgeInterpolationAlgorithm(geogType.getAlgorithm())))
              .named(name);
    } else if (dataType instanceof DateType) {
      type = primitive(INT32, repetition).as(LogicalTypeAnnotation.dateType()).named(name);
    } else if (dataType instanceof TimestampType) {
      // Kernel is by default going to write as INT64 with isAdjustedToUTC set to true
      // Delta-Spark writes as INT96 for legacy reasons (maintaining compatibility with
      // unknown consumers with very, very old versions of Parquet reader). Kernel is a new
      // project, and we are ok if it breaks readers (we use this opportunity to find such
      // readers and ask them to upgrade).
      type =
          primitive(INT64, repetition)
              .as(timestampType(true /* isAdjustedToUTC */, MICROS))
              .named(name);
    } else if (dataType instanceof TimestampNTZType) {
      // Write as INT64 with isAdjustedToUTC set to false
      type =
          primitive(INT64, repetition)
              .as(timestampType(false /* isAdjustedToUTC */, MICROS))
              .named(name);
    } else if (dataType instanceof ArrayType) {
      type =
          toParquetArrayType(
              nearestAncestor,
              relativePath,
              (ArrayType) dataType,
              name,
              repetition,
              fieldIdValidator);
    } else if (dataType instanceof MapType) {
      type =
          toParquetMapType(
              nearestAncestor,
              relativePath,
              (MapType) dataType,
              name,
              repetition,
              fieldIdValidator);
    } else if (dataType instanceof StructType) {
      type = toParquetStructType((StructType) dataType, name, repetition, fieldIdValidator);
    } else {
      throw new UnsupportedOperationException(
          "Writing given type data to Parquet is not supported: " + dataType);
    }

    if (fieldId.isPresent()) {
      // Add field id to the type.
      type = type.withId(fieldId.get());
    }
    return type;
  }

  private static Type toParquetArrayType(
      StructField nearestAncestor,
      String relativePath,
      ArrayType arrayType,
      String name,
      Repetition rep,
      BiFunction<Optional<Integer>, Boolean, Optional<Integer>> fieldIdValidator) {
    // We will be supporting the 3-level array structure only. 2-level array structures are
    // a very old legacy versions of Parquet which Kernel doesn't support writing as.

    String elementRelativePath = relativePath + ".element";
    Optional<Integer> fieldId =
        fieldIdValidator.apply(
            getNestedFieldId(nearestAncestor, elementRelativePath), true /* isNestedFieldId */);
    return Types.buildGroup(rep)
        .as(LogicalTypeAnnotation.listType())
        .addField(
            Types.repeatedGroup()
                .addField(
                    toParquetType(
                        nearestAncestor,
                        elementRelativePath,
                        arrayType.getElementType(),
                        "element", /* name */
                        arrayType.containsNull() ? OPTIONAL : REQUIRED,
                        fieldId,
                        fieldIdValidator))
                .named("list"))
        .named(name);
  }

  private static Type toParquetMapType(
      StructField nearestAncestor,
      String relativePath,
      MapType mapType,
      String name,
      Repetition repetition,
      BiFunction<Optional<Integer>, Boolean, Optional<Integer>> fieldIdValidator) {
    // We will be supporting the 3-level map structure only. 2-level map structures are
    // a very old legacy versions of Parquet which Kernel doesn't support writing as.

    String keyRelativePath = relativePath + ".key";
    String valueRelativePath = relativePath + ".value";
    Optional<Integer> keyFieldId =
        fieldIdValidator.apply(
            getNestedFieldId(nearestAncestor, keyRelativePath), true /* isNestedFieldId */);
    Optional<Integer> valueFieldId =
        fieldIdValidator.apply(
            getNestedFieldId(nearestAncestor, valueRelativePath), true /* isNestedFieldId */);

    return Types.buildGroup(repetition)
        .as(LogicalTypeAnnotation.mapType())
        .addField(
            Types.repeatedGroup()
                .addField(
                    toParquetType(
                        nearestAncestor,
                        keyRelativePath,
                        mapType.getKeyType(),
                        "key", /* name */
                        REQUIRED, /* repetition */
                        keyFieldId,
                        fieldIdValidator))
                .addField(
                    toParquetType(
                        nearestAncestor,
                        valueRelativePath,
                        mapType.getValueType(),
                        "value", /* name */
                        mapType.isValueContainsNull() ? OPTIONAL : REQUIRED,
                        valueFieldId,
                        fieldIdValidator))
                .named("key_value"))
        .named(name);
  }

  private static Type toParquetStructType(
      StructType structType,
      String name,
      Repetition repetition,
      BiFunction<Optional<Integer>, Boolean, Optional<Integer>> fieldIdValidator) {
    List<Type> fields = new ArrayList<>();
    for (StructField field : structType.fields()) {
      Optional<Integer> fieldId =
          fieldIdValidator.apply(getFieldId(field.getMetadata()), false /* isNestedFieldId */);
      fields.add(
          toParquetType(
              field, /* nearestAncestor with struct field */
              field.getName(), /* relativePath to nearestAncestor */
              field.getDataType(),
              field.getName(),
              field.isNullable() ? OPTIONAL : REQUIRED,
              fieldId,
              fieldIdValidator));
    }
    return new GroupType(repetition, name, fields);
  }

  private static Optional<Integer> getFieldId(FieldMetadata fieldMetadata) {
    return getFieldId(fieldMetadata, ColumnMapping.PARQUET_FIELD_ID_KEY);
  }

  private static Optional<Integer> getNestedFieldId(
      StructField field, String nestedFieldRelativePath) {
    FieldMetadata nestedFieldIDMetadata =
        field.getMetadata().getMetadata(PARQUET_FIELD_NESTED_IDS_METADATA_KEY);
    if (nestedFieldIDMetadata != null) {
      return getFieldId(nestedFieldIDMetadata, nestedFieldRelativePath);
    }
    return Optional.empty();
  }

  private static Optional<Integer> getFieldId(FieldMetadata fieldMetadata, String fieldIdKey) {
    // Field id delta schema metadata is deserialized as long, but the range should always
    // be within integer range.
    return Optional.ofNullable(fieldMetadata.getLong(fieldIdKey)).map(Math::toIntExact);
  }

  /**
   * Validator for checking that the field ids in the schema are valid. Any visitor that recursively
   * visits the fields in the schema {@link StructType} can call this validator to check:
   *
   * <ul>
   *   <li>Field ids should be unique within the schema.
   *   <li>Field ids should be non-negative.
   *   <li>All {@link StructField} should have a field id or none should have it
   *   <li>All nested elements of {@link ArrayType} and {@link MapType} should have the nested field
   *       id or none of them should have.
   * </ul>
   *
   * @param structType The schema to validate. Used for error messages.
   * @return A lambda that can be used to validate the field ids. It takes the field id and a
   *     boolean (true for nested field ids). Since the lamda is stateful, it should be used only
   *     once for each unique schema and traversal.
   */
  private static BiFunction<Optional<Integer>, Boolean, Optional<Integer>> createFieldIdValidator(
      StructType structType) {
    Set<Integer> fieldIds = new HashSet<>(); // include nested field ids too.
    AtomicBoolean seenFieldWithNoId = new AtomicBoolean();
    AtomicBoolean seenFieldWithId = new AtomicBoolean();
    AtomicBoolean seenNestedFieldWithId = new AtomicBoolean();
    AtomicBoolean seemNestedWithNoId = new AtomicBoolean();

    return (fieldIdOpt, isNestedFieldId) -> {
      if (fieldIdOpt.isPresent()) {
        checkArgument(fieldIdOpt.get() >= 0, "Field id should be non-negative.\n%s", structType);
        checkArgument(fieldIds.add(fieldIdOpt.get()), "Field id should be unique.\n%s", structType);

        if (isNestedFieldId) {
          seenNestedFieldWithId.set(true);
          checkArgument(
              !seemNestedWithNoId.get() && !seenFieldWithNoId.get(),
              "Some of the fields are missing field ids.\n%s",
              structType);
        } else {
          seenFieldWithId.set(true);
          checkArgument(
              !seenFieldWithNoId.get(),
              "Some of the fields are missing field ids.\n%s",
              structType);
        }
      } else {
        if (isNestedFieldId) {
          seemNestedWithNoId.set(true);
          checkArgument(
              !seenNestedFieldWithId.get() && !seenFieldWithId.get(),
              "Some of the fields are missing field ids.\n%s",
              structType);
        } else {
          seenFieldWithNoId.set(true);
          checkArgument(
              !seenFieldWithId.get(), "Some of the fields are missing field ids.\n%s", structType);
        }
      }
      return fieldIdOpt;
    };
  }

  private static EdgeInterpolationAlgorithm toEdgeInterpolationAlgorithm(String algorithm) {
    switch (algorithm.toLowerCase(java.util.Locale.ROOT)) {
      case "spherical":
        return EdgeInterpolationAlgorithm.SPHERICAL;
      case "vincenty":
        return EdgeInterpolationAlgorithm.VINCENTY;
      case "thomas":
        return EdgeInterpolationAlgorithm.THOMAS;
      case "andoyer":
        return EdgeInterpolationAlgorithm.ANDOYER;
      case "karney":
        return EdgeInterpolationAlgorithm.KARNEY;
      default:
        throw new IllegalArgumentException("Unknown edge interpolation algorithm: " + algorithm);
    }
  }
}
