/*
 * Copyright (2025) The Delta Lake Project Authors.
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

package org.apache.spark.sql.delta.v2.exception

import java.lang.{Long => JLong}

/** Exception thrown when a requested time travel timestamp is outside the table's commit range. */
class TimestampOutOfRangeException(
    requestedMillis: Long,
    nearestCommitMillis: Long,
    isAfterLatestCommit: Boolean)
    extends RuntimeException(
      String.format(
        "Cannot time travel Delta table to the requested timestamp (%d ms): it is %s the " +
        "available commit range (nearest commit at %d ms).",
        JLong.valueOf(requestedMillis),
        if (isAfterLatestCommit) "after the latest commit" else "before the earliest commit",
        JLong.valueOf(nearestCommitMillis)
      )
    ) {

  // Preserve Java initialization order: getters return defaults during super construction.
  private[this] val userMillis: Long = requestedMillis
  private[this] val commitMillis: Long = nearestCommitMillis
  private[this] val afterLatest: Boolean = isAfterLatestCommit

  def getUserMillis: Long = userMillis

  def getCommitMillis: Long = commitMillis

  /** Determines if the request is after the latest or before the earliest (recreatable) commit. */
  def isAfterLatest: Boolean = afterLatest
}
