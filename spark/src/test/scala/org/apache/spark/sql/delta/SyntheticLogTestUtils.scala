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

package org.apache.spark.sql.delta

import org.apache.spark.sql.delta.DeltaLog
import org.apache.spark.sql.delta.coordinatedcommits.DeltaSharingSyntheticLogCommitCoordinatorProvider

import org.apache.spark.SparkContext
import org.apache.spark.sql.SparkSession

/** Core-config fixtures shared by Delta and connector suites, without a connector dependency. */
object SyntheticLogTestUtils {
  /**
   * Emulates independent allocations, not live reconfiguration. Stop queries and retire held logs
   * before crossing modes. The package has access to SparkContext.conf in both Spark distributions;
   * getConf would mutate only a clone. Equal-mode nested scopes retain ordinary cache reuse.
   */
  def withSyntheticLogCoordinatorConf[T](spark: SparkSession, enabled: Boolean)(f: => T): T =
    withSyntheticLogCoordinatorConf(spark.sparkContext, enabled)(f)

  def withSyntheticLogCoordinatorConf[T](
      sparkContext: SparkContext,
      enabled: Boolean)(f: => T): T = {
    val key = DeltaSharingSyntheticLogCommitCoordinatorProvider.ENABLED_CONF_KEY
    val conf = sparkContext.conf
    val saved = conf.getOption(key)
    val changesMode =
      DeltaSharingSyntheticLogCommitCoordinatorProvider.isEnabled(sparkContext) != enabled
    if (changesMode) DeltaLog.clearCache()
    conf.set(key, enabled.toString)
    try f finally {
      if (changesMode) DeltaLog.clearCache()
      saved match {
        case Some(value) => conf.set(key, value)
        case None => conf.remove(key)
      }
    }
  }
}
