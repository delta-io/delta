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

package org.apache.spark.sql.delta.v2

import java.util.{Map => JMap}

import org.apache.spark.sql.delta.DeltaOptions
import org.apache.spark.sql.delta.v2.catalog.DeltaV2Table
import org.apache.spark.sql.delta.v2.read.cdc.CDCSchemaContext
import org.apache.spark.sql.delta.commands.cdc.CDCReader

import org.apache.spark.sql.catalyst.analysis.Resolver
import org.apache.spark.sql.catalyst.expressions.{AttributeReference, AttributeSeq}
import org.apache.spark.sql.catalyst.plans.logical.LogicalPlan
import org.apache.spark.sql.catalyst.rules.Rule
import org.apache.spark.sql.catalyst.types.DataTypeUtils.toAttributes
import org.apache.spark.sql.types.DataType
import org.apache.spark.sql.util.CaseInsensitiveStringMap
import org.apache.spark.sql.delta.shims.StreamingRelationV2Shim

/**
 * TODO(#5319): remove this class after Spark supports directly create table reflect cdc/trackingLog
 * Plumbs read options into a V2 [[StreamingRelationV2]]'s [[DeltaV2Table]] when those options
 * change a property the table derives from them.
 */
class ApplyV2ReadOptions extends Rule[LogicalPlan] {

  override def apply(plan: LogicalPlan): LogicalPlan = plan.resolveOperators {
    case s @ StreamingRelationV2Shim(_, _, table: DeltaV2Table, extraOptions, _, _, _, _)
        if {
          val addCDCColumns = CDCReader.isCDCRead(extraOptions) &&
            !s.output.exists(a => CDCSchemaContext.isCDCColumn(a.name))
          lazy val propagateSchemaTracking =
            ApplyV2ReadOptions.shouldPropagateSchemaTrackingToTable(extraOptions, table.getOptions)
          logDebug(s"Delta V2 streaming table rebuild decision: addCDCColumns=$addCDCColumns, " +
            s"propagateSchemaTracking=$propagateSchemaTracking")
          addCDCColumns || propagateSchemaTracking
        } =>
      val merged = new java.util.HashMap[String, String]()
      merged.putAll(table.getOptions)
      merged.putAll(extraOptions.asCaseSensitiveMap())
      val rebuilt = if (table.getCatalogTable.isPresent) {
        new DeltaV2Table(table.getIdentifier, table.getCatalogTable.get, merged)
      } else {
        new DeltaV2Table(table.getIdentifier, table.getTablePath.toString, merged)
      }
      s.copy(
        source = None,
        table = rebuilt,
        output = ApplyV2ReadOptions.preserveOutputIds(
          s.output, toAttributes(rebuilt.schema), conf.resolver),
        v1Relation = None)
  }
}

object ApplyV2ReadOptions {
  /**
   * Keep resolved references to compatible columns valid when a stream is rebuilt or lowered.
   * Match columns by name using the query's resolver and retain the replacement's order,
   * types, nullability and metadata. New or incompatible columns keep their new IDs.
   */
  def preserveOutputIds(
      output: Seq[AttributeReference],
      replacement: Seq[AttributeReference],
      resolver: Resolver): Seq[AttributeReference] = {
    val previousOutput = AttributeSeq(output)
    replacement.map { next =>
      previousOutput.resolve(Seq(next.name), resolver) match {
        case Some(previous) if (previous.nullable || !next.nullable) &&
            DataType.equalsIgnoreCompatibleNullability(next.dataType, previous.dataType) =>
          next.withExprId(previous.exprId)
        case _ => next
      }
    }
  }

  /**
   * Returns true when the read options carry a schema-tracking location but the table's own
   * options do not -- i.e. the [[DeltaV2Table]] was built before the user-supplied
   * `schemaTrackingLocation`/`schemaLocation` option was observed, so callers must rebuild the
   * table with the option folded in for its schema to be driven by the tracking log.
   */
  def shouldPropagateSchemaTrackingToTable(
      readOptions: CaseInsensitiveStringMap,
      tableOptions: JMap[String, String]): Boolean = {
    val tableOptionsCI = new CaseInsensitiveStringMap(tableOptions)
    val inReadOptions =
      readOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION) ||
        readOptions.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS)
    val inTableOptions =
      tableOptionsCI.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION) ||
        tableOptionsCI.containsKey(DeltaOptions.SCHEMA_TRACKING_LOCATION_ALIAS)
    inReadOptions && !inTableOptions
  }
}
