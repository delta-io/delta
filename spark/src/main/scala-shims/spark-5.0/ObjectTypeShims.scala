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

package org.apache.spark.sql.delta.shims

import org.apache.spark.sql.catalyst.expressions.{CreateObjectValue, CreateSqlObject, Expression, ObjectAppend, ObjectDelete, ObjectPick, StructToObject}
import org.apache.spark.sql.catalyst.util.ObjectTypeEncoding
import org.apache.spark.sql.connector.catalog.TableCatalogCapability
import org.apache.spark.sql.types.{DataType, SqlObjectType, StructType}

/**
 * Shim for the OBJECT type (`SqlObjectType`), which no released Spark version has yet.
 *
 * In the Delta log, an OBJECT is a STRUCT with a marker in the metadata of the field that has it.
 * `Metadata.schema`, and the statistics derived from it, have this stored form. Relations, queries
 * and the data to write have the OBJECT type itself. `encode` and `decode` convert a schema between
 * the two. Values do not need a conversion, as both types have the same row layout.
 */
object ObjectTypeShims {
  /** Matches a STRUCT or an OBJECT, and returns its fields as a STRUCT. */
  object StructOrObject {
    def unapply(dataType: DataType): Option[StructType] = dataType match {
      case s: StructType => Some(s)
      case SqlObjectType(fields) => Some(StructType(fields))
      case _ => None
    }
  }

  /** Matches an OBJECT, and returns its attributes as a STRUCT. */
  object ObjectAttributes {
    def unapply(dataType: DataType): Option[StructType] = dataType match {
      case SqlObjectType(fields) => Some(StructType(fields))
      case _ => None
    }
  }

  /** Returns an OBJECT with these attributes. */
  def objectType(attributes: StructType): DataType = SqlObjectType(attributes.fields)

  /** Converts a STRUCT value to an OBJECT with the same names. */
  def structToObject(struct: Expression): Expression =
    CreateObjectValue(struct, SqlObjectType(struct.dataType.asInstanceOf[StructType].fields))

  /** The functions with OBJECTs that constraints and generated columns can use. */
  def functions: Set[Class[_]] = Set(
    classOf[CreateSqlObject],
    classOf[ObjectAppend],
    classOf[ObjectDelete],
    classOf[ObjectPick],
    classOf[StructToObject])

  /** The capability of a catalog whose tables can have OBJECT columns. */
  def catalogCapability: Option[TableCatalogCapability] =
    Some(TableCatalogCapability.SUPPORTS_OBJECT_TYPE)

  /** Whether the type is or contains an OBJECT. */
  def hasObject(dataType: DataType): Boolean =
    dataType.existsRecursively(_.isInstanceOf[SqlObjectType])

  /** Returns the schema as it is stored in the Delta log. */
  def encode(schema: StructType): StructType =
    // `ObjectTypeEncoding.encode` drops the markers of a schema that is already in this form.
    if (hasObject(schema)) ObjectTypeEncoding.encode(decode(schema)) else schema

  /** Returns the schema with the OBJECT types that the markers in the stored `schema` describe. */
  def decode(schema: StructType): StructType = ObjectTypeEncoding.decode(schema)
}
