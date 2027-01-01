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

import org.apache.spark.sql.catalyst.expressions.Expression
import org.apache.spark.sql.connector.catalog.TableCatalogCapability
import org.apache.spark.sql.types.{DataType, StructType}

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
      case _ => None
    }
  }

  /** Matches an OBJECT, and returns its attributes as a STRUCT. */
  object ObjectAttributes {
    def unapply(dataType: DataType): Option[StructType] = None
  }

  /** Returns an OBJECT with these attributes. */
  def objectType(attributes: StructType): DataType =
    throw new UnsupportedOperationException("This Spark version has no OBJECT type")

  /** Converts a STRUCT value to an OBJECT with the same names. */
  def structToObject(struct: Expression): Expression =
    throw new UnsupportedOperationException("This Spark version has no OBJECT type")

  /** The functions with OBJECTs that constraints and generated columns can use. */
  def functions: Set[Class[_]] = Set.empty

  /** The capability of a catalog whose tables can have OBJECT columns. */
  def catalogCapability: Option[TableCatalogCapability] = None

  /** Whether the type is or contains an OBJECT. */
  def hasObject(dataType: DataType): Boolean = false

  /** Returns the schema as it is stored in the Delta log. */
  def encode(schema: StructType): StructType = schema

  /** Returns the schema with the OBJECT types that the markers in the stored `schema` describe. */
  def decode(schema: StructType): StructType = schema
}
