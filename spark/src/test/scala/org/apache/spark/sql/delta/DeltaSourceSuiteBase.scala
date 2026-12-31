/*
 * Copyright (2021) The Delta Lake Project Authors.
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

package org.apache.spark.sql.delta

import java.io.File

import org.apache.spark.sql.delta.actions.Format
import org.apache.spark.sql.delta.coordinatedcommits.CatalogOwnedTestBaseSuite
import org.apache.spark.sql.delta.schema.{SchemaMergingUtils, SchemaUtils}
import org.apache.spark.sql.delta.test.DeltaSQLTestUtils
import org.apache.spark.sql.delta.test.DeltaSQLCommandTest

import org.apache.spark.sql.{Column, DataFrame, QueryTest}
import org.apache.spark.sql.streaming.StreamTest
import org.apache.spark.sql.streaming.util.StreamManualClock
import org.apache.spark.sql.types.StructType
import org.scalactic.source.Position
import org.scalatest.Tag

/**
 * Trait that provides abstraction for testing both DSv1 and DSv2 connectors.
 */
trait DeltaSourceConnectorTrait {
  self: DeltaSQLTestUtils =>

  protected def useDsv2: Boolean = false

  protected def loadStreamWithOptions(path: String, options: Map[String, String]): DataFrame = {
    val reader = spark.readStream
    options.foreach { case (k, v) => reader.option(k, v) }
    if (useDsv2) {
      // This will route through DeltaCatalog which checks V2_ENABLE_MODE
      reader.table(s"delta.`$path`")
    } else {
      reader.format("delta").load(path)
    }
  }

  /**
   * Batch-reads the Delta table at `path` through the same connector as
   * [[loadStreamWithOptions]], so that setup and verification reads do not use V1 in V2 suites.
   */
  protected def loadBatch(path: String): DataFrame = {
    if (useDsv2) {
      spark.read.table(s"delta.`$path`")
    } else {
      spark.read.format("delta").load(path)
    }
  }
}

trait DeltaSourceSuiteBase
  extends QueryTest
  with DeltaSQLCommandTest
  with DeltaSQLTestUtils
  with CatalogOwnedTestBaseSuite
  with DeltaSourceConnectorTrait
  with StreamTest {

  /**
   * Waits until a live query is parked on its manual trigger clock, and fails fast with the
   * query's exception if the query terminates first. Once parked, the stream plans no new batch
   * until the clock advances.
   * Data written after this is planned into the batch that the next AdvanceManualClock triggers.
   * It does not wait for already-available data to be processed. Unlike ProcessAllAvailable(), it
   * does not depend on a no-data batch planned after the call: that batch may already have been
   * planned before the call.
   */
  protected def awaitStreamParkedOnManualClock(): StreamAction =
    Execute("wait for the stream to park on the manual clock") { query =>
      val clock = query.triggerClock match {
        case manualClock: StreamManualClock => manualClock
        case other => fail(s"Expected a StreamManualClock but the query uses ${other.getClass}")
      }
      eventually(timeout(streamingTimeout)) {
        if (query.isActive) {
          assert(clock.isStreamWaitingAt(clock.getTimeMillis()))
        }
      }
      if (!query.isActive) {
        val message = "Query terminated before parking on the manual clock"
        query.exception.fold(fail(message))(cause => fail(message, cause))
      }
    }

  /**
   * Creates 3 temporary directories for use within a function.
   * @param f function to be run with created temp directories
   */
  protected def withTempDirs(f: (File, File, File) => Unit): Unit = {
    withTempDir { file1 =>
      withTempDir { file2 =>
        withTempDir { file3 =>
          f(file1, file2, file3)
        }
      }
    }
  }

  /**
   * Creates 3 temporary directories for use within a function using a given prefix.
   * @param f function to be run with created temp directories
   */
  protected def withTempDirs(prefix: String)(f: (File, File, File) => Unit): Unit = {
    withTempDir(prefix) { file1 =>
      withTempDir(prefix) { file2 =>
        withTempDir(prefix) { file3 =>
          f(file1, file2, file3)
        }
      }
    }
  }

  /**
   * Copy metadata for fields in newSchema from currentSchema
   * @param newSchema new schema
   * @param currentSchema current schema to reference
   * @param columnMappingMode mode for column mapping
   * @return updated new schema
   */
  protected def copyOverMetadata(
      newSchema: StructType,
      currentSchema: StructType,
      columnMappingMode: DeltaColumnMappingMode): StructType = {
    SchemaMergingUtils.transformColumns(newSchema) { (path, field, _) =>
      val fullName = path :+ field.name
      val inSchema = SchemaUtils.findNestedFieldIgnoreCase(
        currentSchema, fullName, includeCollections = true
      )
      inSchema.map { refField =>
        val sparkMetadata = DeltaColumnMapping.getColumnMappingMetadata(refField, columnMappingMode)
        field.copy(metadata = sparkMetadata)
      }.getOrElse {
        field
      }
    }
  }

  protected def withMetadata(
      deltaLog: DeltaLog,
      schema: StructType,
      format: String = "parquet",
      tableId: Option[String] = None): Unit = {
    val txn = deltaLog.startTransaction()
    val baseMetadata = tableId.map { tId => txn.metadata.copy(id = tId) }.getOrElse(txn.metadata)
    // We need to fill up the missing id/physical name in column mapping mode
    // while maintaining existing metadata if there is any
    val updatedSchema = copyOverMetadata(
      schema, baseMetadata.schema,
      baseMetadata.columnMappingMode)
    // Configure CatalogManaged (CCv2) table settings.
    val updatedConfiguration = if (catalogOwnedDefaultCreationEnabledInTests) {
      // This withMetadata helper calls txn.commit(Metadata, ManualUpdate) directly, bypassing
      // the normal CREATE TABLE path (CreateDeltaTableCommand, DeltaTestImplicits.commitActions)
      // that populates newProtocol with CatalogManagedTableFeature and auto-enables ICT. Without
      // ICT, the CatalogManaged commit coordinator rejects the commit because it requires
      // commitTimestamp on every version. This is a test-only issue: txn.commit is not a
      // user-facing table creation API, and production tables always go through the full DDL
      // path. We enable ICT manually here as the simplest fix.
      baseMetadata.configuration +
        (DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.key -> "true")
    } else {
      baseMetadata.configuration
    }
    txn.commit(
      DeltaColumnMapping.assignColumnIdAndPhysicalName(
        baseMetadata.copy(
          schemaString = updatedSchema.json,
          configuration = updatedConfiguration,
          format = Format(format)),
        baseMetadata,
        isChangingModeOnExistingTable = false,
        isOverwritingSchema = false) :: Nil, DeltaOperations.ManualUpdate)
  }

  object AddToReservoir {
    def apply(path: File, data: DataFrame): AssertOnQuery =
      AssertOnQuery { _ =>
        data.write.format("delta").mode("append").save(path.getAbsolutePath)
        true
      }
  }

  object UpdateReservoir {
    def apply(path: File, updateExpression: Map[String, Column]): AssertOnQuery =
      AssertOnQuery { _ =>
        io.delta.tables.DeltaTable.forPath(path.getAbsolutePath).update(updateExpression)
        true
      }
  }

  object DeleteFromReservoir {
    def apply(path: File, deleteCondition: Column): AssertOnQuery =
      AssertOnQuery { _ =>
        io.delta.tables.DeltaTable.forPath(path.getAbsolutePath).delete(deleteCondition)
        true
      }
  }

  object MergeIntoReservoir {
    def apply(path: File, dfToMerge: DataFrame, mergeCondition: Column,
              updateExpression: Map[String, Column]): AssertOnQuery =
      AssertOnQuery { _ =>
        io.delta.tables.DeltaTable
          .forPath(path.getAbsolutePath)
          .as("table")
          .merge(dfToMerge, mergeCondition)
          .whenMatched()
          .update(updateExpression)
          .whenNotMatched()
          .insertAll()
          .execute()
        true
      }
  }

  object CheckProgress {
    def apply(rowsPerBatch: Seq[Int]): AssertOnQuery =
      Execute { q =>
        val progress = q.recentProgress.filter(_.numInputRows != 0)
        assert(progress.length === rowsPerBatch.size, "Expected batches don't match")
        progress.zipWithIndex.foreach { case (p, i) =>
          assert(p.numInputRows === rowsPerBatch(i), s"Expected rows in batch $i does not match ")
        }
      }
  }
}
