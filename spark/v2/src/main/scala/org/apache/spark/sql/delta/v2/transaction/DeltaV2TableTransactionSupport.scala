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

package org.apache.spark.sql.delta.v2.transaction


/**
 * Lets a v2 table participate in a catalog-scoped `DeltaV2SparkTransaction`. The connector
 * provides its [[tableTransaction]], i.e. how to open its underlying OptimisticTransaction.
 */
private[delta] trait DeltaV2TableTransactionSupport {

  /**
   * The target table transaction. Tracks the transaction state and manages
   * the table-scoped transaction lifecycle. Each connector supplies how to open the
   * OptimisticTransaction.
   */
  protected def tableTransaction: DeltaV2TableTransaction

  /** The [[DeltaV2TableTransaction]] if a write staged actions on this table, else empty. */
  private[delta] final def activeTransaction(): Option[DeltaV2TableTransaction] =
    Some(tableTransaction).filter(_.isWriteTarget)

  /** Whether the table transaction started. */
  private[delta] final def tableTransactionStarted: Boolean =
    tableTransaction.isStarted

  /** Called when a Spark transaction pins the table. */
  private[delta] final def markPinnedByTransaction(): Unit =
    tableTransaction.markPinnedByTransaction()

  /** Whether an active Spark transaction pinned the table. */
  private[v2] final def isPinnedByTransaction: Boolean =
    tableTransaction.isPinnedByTransaction

  /** Discards the table transaction's state; called when the Spark transaction aborts. */
  private[delta] final def abortTransaction(): Unit = tableTransaction.abort()

  /** Releases the table transaction's resources; called when the Spark transaction closes. */
  private[delta] final def closeTransaction(): Unit = tableTransaction.close()
}
