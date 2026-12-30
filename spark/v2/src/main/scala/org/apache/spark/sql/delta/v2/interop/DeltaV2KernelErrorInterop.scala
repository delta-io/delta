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
package org.apache.spark.sql.delta.v2.interop

import org.apache.spark.sql.delta.DeltaErrors
import org.apache.spark.sql.delta.v2.DeltaV2Logging
import io.delta.kernel.exceptions.{
  CommitVersionGapException,
  StartVersionNotFoundException
}

/** Classifies Kernel errors at the operation that can produce them. */
object DeltaV2KernelErrorInterop extends DeltaV2Logging {
  /** Translate a missing commit only when Kernel identifies the next available version. */
  private[v2] def withDataLossError[T](read: => T): T = try {
    read
  } catch {
    case e: StartVersionNotFoundException if e.getEarliestAvailableVersion.isPresent =>
      throw DeltaErrors.failOnDataLossException(
        e.getStartVersionRequested, e.getEarliestAvailableVersion.get(), e)
    case e: CommitVersionGapException =>
      throw DeltaErrors.failOnDataLossException(e.getExpectedVersion, e.getObservedVersion, e)
  }
}
