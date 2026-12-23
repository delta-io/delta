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

package org.apache.spark.sql.delta.coordinatedcommits

import io.delta.storage.commit.CommitCoordinatorClient
import org.apache.hadoop.conf.Configuration
import org.apache.hadoop.fs.{FileSystem, Path}

import org.apache.spark.SparkContext
import org.apache.spark.internal.Logging

/**
 * A Delta Sharing filesystem capability that supplies Delta core with a recipient-local,
 * read-only synthetic log coordinator.
 */
trait DeltaSharingSyntheticLogCommitCoordinatorProvider { self: FileSystem =>
  def readOnlyCommitCoordinator(hadoopConf: Configuration): Option[CommitCoordinatorClient]
}

object DeltaSharingSyntheticLogCommitCoordinatorProvider extends Logging {
  val ENABLED_CONF_KEY = "spark.databricks.delta.sharing.syntheticLogCommitCoordinator.enabled"
  private val SYNTHETIC_LOG_SCHEME = "delta-sharing-log"

  /** The only filesystem allowed to grant synthetic coordinator exemptions. */
  val BUILT_IN_FILE_SYSTEM_CLASS_NAME = "io.delta.sharing.spark.DeltaSharingLogFileSystem"

  // Named because OSS core cannot depend on the sharing module. This object's loader, not the
  // thread context loader that Utils.classForName uses, keeps the trusted class fixed.
  private lazy val builtInFileSystemClass: Option[Class[_]] =
    try {
      // scalastyle:off classforname
      Some(Class.forName(BUILT_IN_FILE_SYSTEM_CLASS_NAME, false, getClass.getClassLoader))
      // scalastyle:on classforname
    } catch {
      case _: ClassNotFoundException | _: LinkageError =>
        // Evaluated only with the flag on, so this warns once per JVM when the jar is not visible.
        logWarning(log"The Delta Sharing log filesystem is not visible to Delta's class loader, " +
          log"so synthetic log commit coordinators are disabled.")
        None
    }

  private def isBuiltIn(fileSystem: FileSystem): Boolean =
    builtInFileSystemClass.contains(fileSystem.getClass)

  /** Reads the cluster or allocation setting shared by all sessions. SQL SET cannot override it. */
  def isEnabled(sparkContext: SparkContext): Boolean = {
    sparkContext.getConf.getBoolean(ENABLED_CONF_KEY, false)
  }

  /** Checks only the URI scheme; forPath looks up the filesystem implementation. */
  def isSyntheticLogPath(path: Path): Boolean =
    path.toUri.getScheme == SYNTHETIC_LOG_SCHEME

  /**
   * Returns the read-only coordinator exposed by the Delta Sharing log filesystem when the core
   * flag is enabled. Disabled mode and other schemes return None without evaluating hadoopConf or
   * resolving storage.
   */
  def forPath(
      sparkContext: SparkContext,
      path: Path,
      hadoopConf: => Configuration): Option[CommitCoordinatorClient] = {
    if (isEnabled(sparkContext) && isSyntheticLogPath(path)) {
      val conf = hadoopConf
      trustedProvider(sparkContext, path, conf).flatMap(_.readOnlyCommitCoordinator(conf))
    } else {
      None
    }
  }

  /** Whether forPath would return a coordinator, without building one. */
  def isTrustedSyntheticLogPath(
      sparkContext: SparkContext,
      path: Path,
      hadoopConf: => Configuration): Boolean =
    isEnabled(sparkContext) && isSyntheticLogPath(path) &&
      trustedProvider(sparkContext, path, hadoopConf).nonEmpty

  private def trustedProvider(
      sparkContext: SparkContext,
      path: Path,
      conf: Configuration): Option[DeltaSharingSyntheticLogCommitCoordinatorProvider] = {
    val clusterFileSystem = path.getFileSystem(sparkContext.hadoopConfiguration)
    path.getFileSystem(conf) match {
      case provider: DeltaSharingSyntheticLogCommitCoordinatorProvider
          if isBuiltIn(clusterFileSystem) && isBuiltIn(provider) =>
        Some(provider)
      case _ => None
    }
  }
}
