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
package io.delta.kernel.types;

import io.delta.kernel.annotation.Evolving;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;

/**
 * The data type of a reference to a range of bytes, stored either inline in the value or in an
 * external file. It is serialized in a Delta schema as the type name {@code "file"} and stored in
 * Parquet as a group annotated with the Parquet {@code FILE} logical type.
 *
 * <p>Physically, a {@code file} value is a struct of six optional sub-fields, given by {@link
 * #getPhysicalType()}: {@code uri} (string), {@code offset} (long), {@code size} (long), {@code
 * content_type} (string), {@code checksum} (string) and {@code inline} (binary). Kernel returns a
 * {@code file} column to the engine in this struct shape, with the sub-fields in that order. The
 * sub-field names are fixed: they are not subject to column mapping.
 *
 * <p>A {@code file} is a distinct type. It is not a primitive type, it is not comparable, and it is
 * not interchangeable with a struct that has the same sub-fields.
 *
 * <p>The RFC for the {@code file} data type can be found at
 * https://github.com/delta-io/delta/blob/master/protocol_rfcs/file-type.md.
 *
 * @since 4.5.0
 */
@Evolving
public final class FileType extends DataType {

  /** The singleton instance of the {@code file} data type. */
  public static final FileType FILE = new FileType();

  /** The name of the {@code file} type in a Delta schema. */
  public static final String TYPE_NAME = "file";

  /** Sub-field: the URI-reference of the external bytes, absolute or relative to the table root. */
  public static final String URI = "uri";

  /** Sub-field: the start of the referenced byte range within the file at {@link #URI}. */
  public static final String OFFSET = "offset";

  /** Sub-field: the length of the referenced byte range. */
  public static final String SIZE = "size";

  /** Sub-field: the media (MIME) type of the referenced bytes. */
  public static final String CONTENT_TYPE = "content_type";

  /** Sub-field: a self-describing integrity token of the form {@code <algorithm>:<digest>}. */
  public static final String CHECKSUM = "checksum";

  /** Sub-field: the referenced bytes stored inline in the value. */
  public static final String INLINE = "inline";

  /**
   * The physical struct of a {@code file} value. Every sub-field is nullable. The position of a
   * sub-field in this struct plus one is the offset of its reserved field id from the field id of
   * the {@code file} column (for example, {@code uri} is the column's id + 1).
   */
  private static final StructType PHYSICAL_TYPE =
      new StructType()
          .add(URI, StringType.STRING, true)
          .add(OFFSET, LongType.LONG, true)
          .add(SIZE, LongType.LONG, true)
          .add(CONTENT_TYPE, StringType.STRING, true)
          .add(CHECKSUM, StringType.STRING, true)
          .add(INLINE, BinaryType.BINARY, true);

  private static final List<String> SUB_FIELD_NAMES =
      Collections.unmodifiableList(
          Arrays.asList(URI, OFFSET, SIZE, CONTENT_TYPE, CHECKSUM, INLINE));

  /** The number of field ids a {@code file} reserves after its own id, one per sub-field. */
  public static final int NUM_RESERVED_FIELD_IDS = SUB_FIELD_NAMES.size();

  private FileType() {}

  /**
   * Returns the physical struct of a {@code file} value: its six optional sub-fields in canonical
   * order.
   */
  public StructType getPhysicalType() {
    return PHYSICAL_TYPE;
  }

  /** Returns the names of the sub-fields of a {@code file} value, in canonical order. */
  public static List<String> getSubFieldNames() {
    return SUB_FIELD_NAMES;
  }

  /**
   * Returns the offset of the field id reserved for the given sub-field from the field id of the
   * {@code file} column: 1 for {@code uri} through 6 for {@code inline}.
   *
   * @throws IllegalArgumentException if {@code subFieldName} is not a {@code file} sub-field. The
   *     match is case-sensitive.
   */
  public static int getReservedFieldIdOffset(String subFieldName) {
    int index = SUB_FIELD_NAMES.indexOf(subFieldName);
    if (index < 0) {
      throw new IllegalArgumentException(
          String.format("'%s' is not a sub-field of the file type", subFieldName));
    }
    return index + 1;
  }

  /** Returns true if the given data type is, or contains at any depth, a {@code file}. */
  public static boolean containsFileType(DataType dataType) {
    if (dataType instanceof FileType) {
      return true;
    } else if (dataType instanceof StructType) {
      for (StructField field : ((StructType) dataType).fields()) {
        if (containsFileType(field.getDataType())) {
          return true;
        }
      }
      return false;
    } else if (dataType instanceof ArrayType) {
      return containsFileType(((ArrayType) dataType).getElementType());
    } else if (dataType instanceof MapType) {
      MapType mapType = (MapType) dataType;
      return containsFileType(mapType.getKeyType()) || containsFileType(mapType.getValueType());
    }
    return false;
  }

  @Override
  public boolean isNested() {
    return false;
  }

  @Override
  public String toString() {
    return TYPE_NAME;
  }

  @Override
  public boolean equals(Object o) {
    return o instanceof FileType;
  }

  @Override
  public int hashCode() {
    return TYPE_NAME.hashCode();
  }
}
