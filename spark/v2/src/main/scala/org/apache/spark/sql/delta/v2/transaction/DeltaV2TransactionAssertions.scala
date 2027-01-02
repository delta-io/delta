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

import org.apache.spark.sql.delta.DeltaIllegalStateException
import org.apache.spark.sql.delta.metering.{DeltaLogging, DeltaLoggingProvider}

/**
 * Invariant checks of the DSv2 transaction layer. A failed check records a
 * `delta.assertions.v2Transaction.<name>` event. The message and the event data
 * are only evaluated on failure.
 */
private[delta] object DeltaV2TransactionAssertions extends DeltaLogging {

  private val EventPrefix = "v2Transaction"

  /** Fails in tests. Outside tests, only records the event and logs a warning. */
  def assert(
      condition: Boolean,
      name: String,
      msg: => String,
      deltaLog: DeltaLoggingProvider = null)(data: => Map[String, Any] = Map.empty): Unit = {
    if (!condition) {
      deltaAssert(check = false, s"$EventPrefix.$name", msg, deltaLog, data)
    }
  }

  /** Records the event, then throws an INTERNAL_ERROR, both in tests and in production. */
  def assertAndThrow(
      condition: Boolean,
      name: String,
      msg: => String,
      deltaLog: DeltaLoggingProvider = null)(data: => Map[String, Any] = Map.empty): Unit = {
    if (!condition) {
      val message = msg
      deltaAssertAndThrow(
        check = false,
        s"$EventPrefix.$name",
        message,
        new DeltaIllegalStateException("INTERNAL_ERROR", Array(message)),
        deltaLog,
        data)
    }
  }
}
