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

import static io.delta.kernel.types.StructField.OBJECTS_METADATA_KEY;

import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.types.*;
import java.util.*;

/**
 * Utilities for the object type (table feature {@code objectType-dev}).
 *
 * <p>An object is stored as a struct. The metadata key {@code __OBJECTS} of a field lists the
 * structs in the type of the field that are objects, as paths of {@code element}, {@code key} and
 * {@code value}. The empty path is the type of the field itself. Kernel has no own type for
 * objects: connectors find them with {@link StructField#getObjectPaths()}.
 */
public class ObjectTypes {
  private ObjectTypes() {}

  /** Returns whether a field at any level of the schema has the key {@code __OBJECTS}. */
  public static boolean hasObjects(StructType schema) {
    return new SchemaIterable(schema)
        .stream().anyMatch(e -> e.getField().getMetadata().contains(OBJECTS_METADATA_KEY));
  }

  /**
   * Checks that each value of {@code __OBJECTS} is a non-empty array of different paths that lead
   * to structs without empty field names.
   */
  public static void validate(StructType schema) {
    for (SchemaIterable.SchemaElement element : new SchemaIterable(schema)) {
      StructField field = element.getField();
      if (!field.getMetadata().contains(OBJECTS_METADATA_KEY)) {
        continue;
      }
      Object value = field.getMetadata().get(OBJECTS_METADATA_KEY);
      // An empty JSON array is an array of longs.
      if (!element.isStructField()
          || !(value instanceof String[])
          || ((String[]) value).length == 0) {
        throw invalid(element, "it must be a non-empty array of strings in a field of a struct");
      }
      Set<String> paths = new HashSet<>();
      for (String path : (String[]) value) {
        if (!paths.add(path)) {
          throw invalid(element, "it has the path '" + path + "' twice");
        }
        DataType type = resolve(field.getDataType(), path);
        if (!(type instanceof StructType)) {
          throw invalid(element, "the path '" + path + "' does not lead to a struct");
        }
        if (((StructType) type).fieldNames().contains("")) {
          throw invalid(element, "the object at the path '" + path + "' has an empty name");
        }
      }
    }
  }

  /**
   * Returns the metadata of a table with this protocol as Kernel uses it. If the table supports
   * objects, all values of {@code __OBJECTS} must be valid. Otherwise they have no meaning, and the
   * result doesn't have them.
   */
  public static Metadata checkOrRemoveMarkers(Protocol protocol, Metadata metadata) {
    // Most tables have no objects. Don't parse the schema for them.
    String schemaString = metadata.getSchemaString();
    if (schemaString == null || !schemaString.contains(OBJECTS_METADATA_KEY)) {
      return metadata;
    }
    if (protocol.supportsFeature(TableFeatures.OBJECT_TYPE_W_FEATURE)) {
      validate(metadata.getSchema());
      return metadata;
    }
    if (!hasObjects(metadata.getSchema())) {
      return metadata; // For example, a column with this name
    }
    SchemaIterable iterable = new SchemaIterable(metadata.getSchema());
    Iterator<SchemaIterable.MutableSchemaElement> elements = iterable.newMutableIterator();
    while (elements.hasNext()) {
      SchemaIterable.MutableSchemaElement element = elements.next();
      StructField field = element.getField();
      if (field.getMetadata().contains(OBJECTS_METADATA_KEY)) {
        element.updateField(
            field.withNewMetadata(
                FieldMetadata.builder()
                    .fromMetadata(field.getMetadata())
                    .remove(OBJECTS_METADATA_KEY)
                    .build()));
      }
    }
    return metadata.withNewSchema(iterable.getSchema());
  }

  /** Returns the type that a path leads to, or null if the type has no such path. */
  private static DataType resolve(DataType type, String path) {
    if (path == null) {
      return null;
    }
    if (path.isEmpty()) {
      return type;
    }
    for (String segment : path.split("\\.", -1)) {
      if (type instanceof ArrayType && segment.equals("element")) {
        type = ((ArrayType) type).getElementType();
      } else if (type instanceof MapType && segment.equals("key")) {
        type = ((MapType) type).getKeyType();
      } else if (type instanceof MapType && segment.equals("value")) {
        type = ((MapType) type).getValueType();
      } else {
        return null;
      }
    }
    return type;
  }

  private static KernelException invalid(SchemaIterable.SchemaElement element, String reason) {
    return new KernelException(
        String.format(
            "Invalid value of '%s' in the metadata of field '%s': %s",
            OBJECTS_METADATA_KEY, element.getNamePath(), reason));
  }
}
