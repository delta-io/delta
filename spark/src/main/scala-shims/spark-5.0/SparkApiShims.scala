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

import org.apache.spark.sql.catalyst.catalog.CatalogTable
import org.apache.spark.sql.catalyst.expressions.AttributeReference
import org.apache.spark.sql.execution.{SortExec, UnsafeExternalRowSorter}
import org.apache.spark.sql.execution.datasources.LogicalRelation
import org.apache.spark.sql.sources.BaseRelation

/** Shim for other Spark APIs that differ between Spark 4 and Spark master. */
object SparkApiShims {
  def logicalRelation(
      relation: BaseRelation,
      output: Seq[AttributeReference],
      catalogTable: Option[CatalogTable]): LogicalRelation =
    LogicalRelation(
      relation, output, catalogTable, isStreaming = false, stream = None,
      charVarcharReadMode = None)

  /** Returns a function that creates a sorter for the ordering of `sortPlan`. */
  def sorterFactory(sortPlan: SortExec): () => UnsafeExternalRowSorter = {
    // The function must not capture the plan.
    val sorterHolder = sortPlan.sorterHolder
    () => sorterHolder.createSorter()
  }
}
