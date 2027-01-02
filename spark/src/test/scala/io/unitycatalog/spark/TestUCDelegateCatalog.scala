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

package io.unitycatalog.spark

import java.util

import scala.jdk.CollectionConverters._

import org.apache.hadoop.fs.Path

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.analysis.NoSuchTableException
import org.apache.spark.sql.connector.catalog.{Identifier, Table}
import org.apache.spark.sql.connector.expressions.Transform
import org.apache.spark.sql.delta.catalog.DeltaTableV2
import org.apache.spark.sql.delta.test.DummyCatalog
import org.apache.spark.sql.types.StructType

/** A local catalog whose package exercises AbstractDeltaCatalog's Unity Catalog detection. */
class TestUCDelegateCatalog(path: Path) extends DummyCatalog {
  private var createdTable: Option[Table] = None
  private var createdProperties: Map[String, String] = Map.empty

  def savedProperties: Map[String, String] = createdProperties

  // DummyCatalog.createTable starts a nested Delta write, which cannot run inside the staged
  // commit's active transaction. The outer commit has already written the Delta log here.
  override def createTable(
      ident: Identifier,
      schema: StructType,
      partitions: Array[Transform],
      properties: util.Map[String, String]): Table = {
    val table = DeltaTableV2(spark = SparkSession.active, path = path)
    createdTable = Some(table)
    createdProperties = properties.asScala.toMap
    table
  }

  override def loadTable(ident: Identifier): Table = {
    createdTable.getOrElse(throw new NoSuchTableException(ident))
  }
}
