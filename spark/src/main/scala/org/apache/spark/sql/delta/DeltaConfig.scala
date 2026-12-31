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

import java.util.{HashMap, Locale}

import scala.collection.JavaConverters._

import org.apache.spark.sql.delta.actions.{Action, Metadata, Protocol, TableFeatureProtocolUtils}
import org.apache.spark.sql.delta.hooks.AutoCompactType
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.{DataSkippingReaderConf, StatisticsCollection}
import org.apache.spark.sql.delta.util.{DeltaSqlParserUtils, JsonUtils}
import org.apache.spark.sql.delta.util.ParquetFormatVersion

import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.catalyst.util.{DateTimeConstants, IntervalUtils}
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.unsafe.types.{CalendarInterval, UTF8String}
import org.apache.spark.util.Utils

case class DeltaConfig[T](
    key: String,
    defaultValue: String,
    fromString: String => T,
    validationFunction: T => Boolean,
    helpMessage: String,
    editable: Boolean = true,
    alternateKeys: Seq[String] = Seq.empty) {
  /**
   * Recover the saved value of this configuration from `Metadata`. If undefined, fall back to
   * alternate keys, returning defaultValue if none matches.
   */
  def fromMetaData(metadata: Metadata): T = {
    fromMap(metadata.configuration)
  }

  /**
   * Recover the saved value of this configuration from `Metadata`. If undefined, fall back to
   * alternate keys, returning `None` if none matches.
   */
  protected[delta] def fromMetaDataOption(metadata: Metadata): Option[T] = {
    fromMapOption(metadata.configuration)
  }

  def fromMap(configs: Map[String, String]): T = {
    fromMapOption(configs).getOrElse(fromString(defaultValue))
  }

  protected[delta] def fromMapOption(configs: Map[String, String]): Option[T] = {
    for (k <- key +: alternateKeys) {
      configs.get(k) match {
        case Some(value) => return Some(fromString(value))
        case None => // keep looking
      }
    }
    None
  }

  /** Validate the setting for this configuration */
  private def validate(value: String): Unit = {
    if (!editable) {
      throw DeltaErrors.cannotModifyTableProperty(key)
    }
    val onErrorMessage = s"$key $helpMessage"
    try {
      require(validationFunction(fromString(value)), onErrorMessage)
    } catch {
      case e: NumberFormatException =>
        throw new IllegalArgumentException(onErrorMessage, e)
    }
  }

  /**
   * Validate this configuration and return the key - value pair to save into the metadata.
   */
  def apply(value: String): (String, String) = {
    validate(value)
    key -> value
  }

  /**
   * SQL configuration to set for ensuring that all newly created tables have this table property.
   */
  def defaultTablePropertyKey: String = DeltaConfigs.sqlConfPrefix + key.stripPrefix("delta.")
}

/**
 * Contains list of reservoir configs and validation checks.
 */
trait DeltaConfigsBase extends DeltaLogging {

  // Special properties stored in the Hive MetaStore that specifies which version last updated
  // the entry in the MetaStore with the latest schema and table property information
  val METASTORE_LAST_UPDATE_VERSION = "delta.lastUpdateVersion"
  val METASTORE_LAST_COMMIT_TIMESTAMP = "delta.lastCommitTimestamp"

  /**
   * Convert a string to [[CalendarInterval]]. This method is case-insensitive and will throw
   * [[IllegalArgumentException]] when the input string is not a valid interval.
   *
   * TODO Remove this method and use `CalendarInterval.fromCaseInsensitiveString` instead when
   * upgrading Spark. This is a fork version of `CalendarInterval.fromCaseInsensitiveString` which
   * will be available in the next Spark release (See SPARK-27735).
   *
   * @throws IllegalArgumentException if the string is not a valid internal.
   */
  def parseCalendarInterval(s: String): CalendarInterval = {
    if (s == null || s.trim.isEmpty) {
      throw DeltaErrors.emptyCalendarInterval
    }
    val sInLowerCase = s.trim.toLowerCase(Locale.ROOT)
    val interval =
      if (sInLowerCase.startsWith("interval ")) sInLowerCase else "interval " + sInLowerCase
    val cal = IntervalUtils.safeStringToInterval(UTF8String.fromString(interval))
    if (cal == null) {
      throw DeltaErrors.invalidInterval(s)
    }
    cal
  }

  /**
   * The prefix for a category of special configs for delta universal format to support the
   * user facing config naming convention for different table formats:
   * "delta.universalFormat.config.[iceberg/hudi].[config_name]"
   * Note that config_name can be arbitrary.
   */
  final val DELTA_UNIVERSAL_FORMAT_CONFIG_PREFIX = "delta.universalformat.config."

  final val DELTA_UNIVERSAL_FORMAT_ICEBERG_CONFIG_PREFIX =
    s"${DELTA_UNIVERSAL_FORMAT_CONFIG_PREFIX}iceberg."

  /**
   * A global default value set as a SQLConf will overwrite the default value of a DeltaConfig.
   * For example, user can run:
   *   set spark.databricks.delta.properties.defaults.randomPrefixLength = 5
   * This setting will be populated to a Delta table during its creation time and overwrites
   * the default value of delta.randomPrefixLength.
   *
   * We accept these SQLConfs as strings and only perform validation in DeltaConfig. All the
   * DeltaConfigs set in SQLConf should adopt the same prefix.
   */
  val sqlConfPrefix = "spark.databricks.delta.properties.defaults."

  private[delta] val entries = new HashMap[String, DeltaConfig[_]]

  protected def buildConfig[T](
      key: String,
      defaultValue: String,
      fromString: String => T,
      validationFunction: T => Boolean,
      helpMessage: String,
      userConfigurable: Boolean = true,
      alternateConfs: Seq[DeltaConfig[T]] = Seq.empty): DeltaConfig[T] = {

    val deltaConfig = DeltaConfig(s"delta.$key",
      defaultValue,
      fromString,
      validationFunction,
      helpMessage,
      userConfigurable,
      alternateConfs.map(_.key))

    entries.put(key.toLowerCase(Locale.ROOT), deltaConfig)
    deltaConfig
  }

  /**
   * Validates specified configurations and returns the normalized key -> value map.
   */
  def validateConfigurations(configurations: Map[String, String]): Map[String, String] = {
    val allowArbitraryProperties = SparkSession.active.sessionState.conf
      .getConf(DeltaSQLConf.ALLOW_ARBITRARY_TABLE_PROPERTIES)

    configurations.map { case (key, value) =>
      validateConfiguration(key, value, allowArbitraryProperties, configurations)
    }
  }

  /**
   * Validates a single key-value entry and returns the normalized key -> value pair.
   * Throws if the key isn't acceptable as a Delta table property.
   *
   * @param allConfigurations the full configuration map; used for cross-key checks
   *                          (e.g. tombstone / log retention compatibility).
   */
  def validateConfiguration(
      key: String,
      value: String,
      allowArbitraryProperties: Boolean,
      allConfigurations: Map[String, String]): (String, String) = {
    val kv = key -> value
    key.toLowerCase(Locale.ROOT) match {
      case lKey if lKey.startsWith("delta.constraints.") =>
        // This is a CHECK constraint, we should allow it.
        kv
      case lKey if lKey.startsWith(TableFeatureProtocolUtils.FEATURE_PROP_PREFIX) =>
        if (lKey == TableFeatureProtocolUtils.propertyKey(RowCommitTimestampsTableFeature)
              .toLowerCase(Locale.ROOT) &&
            TableFeature.featureNameToFeature(RowCommitTimestampsTableFeature.name).isEmpty) {
          throw DeltaErrors.unsupportedTableFeatureConfigsException(Seq(lKey))
        }
        // This is a table feature, we should allow it.
        lKey -> value
      case lKey if lKey.startsWith("delta.") =>
        Option(entries.get(lKey.stripPrefix("delta."))) match {
          case Some(deltaConfig) if deltaConfig == ROW_COMMIT_TIMESTAMPS_ENABLED =>
            val validated = deltaConfig(value)
            if (value.toBoolean &&
                TableFeature.featureNameToFeature(RowCommitTimestampsTableFeature.name).isEmpty) {
              throw DeltaErrors.unsupportedTableFeatureConfigsException(Seq(deltaConfig.key))
            }
            validated
          case Some(deltaConfig) if (
            lKey == DeltaConfigs.TOMBSTONE_RETENTION.key.toLowerCase(Locale.ROOT) ||
            lKey == DeltaConfigs.LOG_RETENTION.key.toLowerCase(Locale.ROOT)) =>
            val ret = deltaConfig(value) // validate the value
            validateTombstoneAndLogRetentionDurationCompatibility(allConfigurations)
            ret
          case Some(deltaConfig) =>
            deltaConfig(value) // validate the value
          case None if lKey.startsWith(DELTA_UNIVERSAL_FORMAT_CONFIG_PREFIX) =>
            // always allow any delta universal format config with key converted to lower case
            lKey -> value
          case None if allowArbitraryProperties =>
            logConsole(
              s"You are setting a property: $key that is not recognized by this " +
                "version of Delta")
            kv
          case None => throw DeltaErrors.unknownConfigurationKeyException(key)
        }
      case _ =>
        if (entries.containsKey(key)) {
          logConsole(s"""
            |You are trying to set a property the key of which is the same as Delta config: $key.
            |If you are trying to set a Delta config, prefix it with "delta.", e.g. 'delta.$key'.
          """.stripMargin)
        }
        kv
    }
  }

  /**
   * Table properties for new tables can be specified through SQL Configurations using the
   * [[sqlConfPrefix]] and [[TableFeatureProtocolUtils.DEFAULT_FEATURE_PROP_PREFIX]]. This method
   * checks to see if any of the configurations exist among the SQL configurations and merges them
   * with the user provided configurations. User provided configs take precedence.
   *
   * When `ignoreProtocolConfsOpt` is `true` (or `false`), this method will not (or will) copy
   * protocol-related configs. If `ignoreProtocolConfsOpt` is None, whether to copy
   * protocol-related configs will be depending on the existence of
   * [[DeltaConfigs.CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS]] (`delta.ignoreProtocolDefaults`) in
   * SQL or table configs.
   *
   * <i>"Protocol-related configs" includes `delta.minReaderVersion`, `delta.minWriterVersion`,
   * `delta.ignoreProtocolDefaults`, and anything that starts with `delta.feature.`</i>
   */
  def mergeGlobalConfigs(
      sqlConfs: SQLConf,
      tableConf: Map[String, String],
      ignoreProtocolConfsOpt: Option[Boolean] = None): Map[String, String] = {

    val ignoreProtocolConfs =
      ignoreProtocolConfsOpt.getOrElse(ignoreProtocolDefaultsIsSet(sqlConfs, tableConf))

    val shouldCopyFunc: (String => Boolean) =
      !ignoreProtocolConfs || !TableFeatureProtocolUtils.isTableProtocolProperty(_)

    val globalConfs = entries.asScala
      .filter { case (_, config) => shouldCopyFunc(config.key) }
      .flatMap { case (_, config) =>
        val sqlConfKey = sqlConfPrefix + config.key.stripPrefix("delta.")
        Option(sqlConfs.getConfString(sqlConfKey, null)).map(config(_))
      }

    // Table features configured in session must be merged manually because there's no
    // ConfigEntry registered for table features in SQL configs or Table props.
    val globalFeatureConfs = if (ignoreProtocolConfs) {
      Map.empty[String, String]
    } else {
      sqlConfs.getAllConfs
        .filterKeys(_.startsWith(TableFeatureProtocolUtils.DEFAULT_FEATURE_PROP_PREFIX))
        .map { case (key, value) =>
          val featureName = key.stripPrefix(TableFeatureProtocolUtils.DEFAULT_FEATURE_PROP_PREFIX)
          val tableKey = TableFeatureProtocolUtils.FEATURE_PROP_PREFIX + featureName
          tableKey -> value
        }
    }

    globalConfs.toMap ++ globalFeatureConfs.toMap ++ tableConf
  }

  /**
   * Whether [[DeltaConfigs.CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS]] is set in Spark session
   * configs or table properties.
   */
  private[delta] def ignoreProtocolDefaultsIsSet(
      sqlConfs: SQLConf,
      tableConf: Map[String, String]): Boolean = {
    tableConf
      .getOrElse(
        DeltaConfigs.CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS.key,
        sqlConfs.getConfString(
          DeltaConfigs.CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS.defaultTablePropertyKey,
          "false"))
      .toBoolean
  }

  /**
   * Normalize the specified property keys if the key is for a Delta config.
   */
  def normalizeConfigKeys(propKeys: Seq[String]): Seq[String] = {
    propKeys.map { key =>
      key.toLowerCase(Locale.ROOT) match {
        case lKey if lKey.startsWith(TableFeatureProtocolUtils.FEATURE_PROP_PREFIX) =>
          lKey
        case lKey if lKey.startsWith("delta.") =>
          Option(entries.get(lKey.stripPrefix("delta."))).map(_.key).getOrElse(key)
        case _ => key
      }
    }
  }

  /**
   * Normalize the specified property key if the key is for a Delta config.
   */
  def normalizeConfigKey(propKey: Option[String]): Option[String] = {
    propKey.map { key =>
      key.toLowerCase(Locale.ROOT) match {
        case lKey if lKey.startsWith(TableFeatureProtocolUtils.FEATURE_PROP_PREFIX) =>
          lKey
        case lKey if lKey.startsWith("delta.") =>
          Option(entries.get(lKey.stripPrefix("delta."))).map(_.key).getOrElse(key)
        case _ => key
      }
    }
  }

  def getMilliSeconds(i: CalendarInterval): Long = {
    getMicroSeconds(i) / 1000L
  }

  private def getMicroSeconds(i: CalendarInterval): Long = {
    assert(i.months == 0)
    i.days * DateTimeConstants.MICROS_PER_DAY + i.microseconds
  }

  private def validateTombstoneAndLogRetentionDurationCompatibility(
    configs: Map[String, String]): Unit = {
    if (!SparkSession.active.sessionState.conf
      .getConf(DeltaSQLConf.ENFORCE_DELETED_FILE_AND_LOG_RETENTION_DURATION_COMPATIBILITY)) {
      return
    }
    val lowerCaseConfigs = configs.iterator.map {
      case (k, v) => k.toLowerCase(Locale.ROOT) -> v
    }.toMap
    val logRetention = DeltaConfigs.LOG_RETENTION
    val tombstoneRetention = DeltaConfigs.TOMBSTONE_RETENTION
    val logRetentionDuration: CalendarInterval = logRetention.fromString(
      lowerCaseConfigs.get(logRetention.key.toLowerCase(Locale.ROOT))
        .getOrElse(logRetention.defaultValue))
    val tombstoneRetentionDuration: CalendarInterval = tombstoneRetention.fromString(
      lowerCaseConfigs.get(tombstoneRetention.key.toLowerCase(Locale.ROOT))
        .getOrElse(tombstoneRetention.defaultValue))

    val logRetentionFound = lowerCaseConfigs.get(
      logRetention.key.toLowerCase(Locale.ROOT)).isDefined

    val errorMessage = if (logRetentionFound) {
      s"The table property ${DeltaConfigs.LOG_RETENTION.key}(${logRetentionDuration.toString}) " +
        s"needs to be greater than or equal to ${DeltaConfigs.TOMBSTONE_RETENTION.key}" +
        s"(${tombstoneRetentionDuration.toString})."
    } else {
      s"The table property ${DeltaConfigs.TOMBSTONE_RETENTION.key}" +
        s"(${tombstoneRetentionDuration.toString}) needs to be less than or equal to " +
        s"${DeltaConfigs.LOG_RETENTION.key}(${logRetentionDuration.toString})."
    }

    require(getMilliSeconds(logRetentionDuration) >= getMilliSeconds(tombstoneRetentionDuration),
      errorMessage)
  }

  /**
   * For configs accepting an interval, we require the user specified string must obey:
   *
   * - Doesn't use months or years, since an internal like this is not deterministic.
   * - The microseconds parsed from the string value must be a non-negative value.
   *
   * The method returns whether a [[CalendarInterval]] satisfies the requirements.
   */
  def isValidIntervalConfigValue(i: CalendarInterval): Boolean = {
    i.months == 0 && getMicroSeconds(i) >= 0
  }

  /**
   * Return all Delta configurations, including both set and unset ones.
   */
  def getAllConfigs: Map[String, DeltaConfig[_]] = {
    entries.asScala.toMap
  }

  /**
   * The protocol reader version modelled as a table property. This property is *not* stored as
   * a table property in the `Metadata` action. It is stored as its own action. Having it modelled
   * as a table property makes it easier to upgrade, and view the version.
   */
  val MIN_READER_VERSION = buildConfig[Int](
    "minReaderVersion",
    Action.supportedProtocolVersion().minReaderVersion.toString,
    _.toInt,
    v => Action.supportedReaderVersionNumbers.contains(v),
    s"needs to be one of ${Action.supportedReaderVersionNumbers.toSeq.sorted.mkString(", ")}.")

  /**
   * The protocol reader version modelled as a table property. This property is *not* stored as
   * a table property in the `Metadata` action. It is stored as its own action. Having it modelled
   * as a table property makes it easier to upgrade, and view the version.
   */
  val MIN_WRITER_VERSION = buildConfig[Int](
    "minWriterVersion",
    Action.supportedProtocolVersion().minWriterVersion.toString,
    _.toInt,
    v => Action.supportedWriterVersionNumbers.contains(v),
    s"needs to be one of ${Action.supportedWriterVersionNumbers.toSeq.sorted.mkString(", ")}.")

  /**
   * Ignore protocol-related configs set in SQL config.
   * When set to true, CREATE TABLE and REPLACE TABLE commands will not consider default
   * protocol versions and table features in the current Spark session.
   */
  val CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS = buildConfig[Boolean](
    "ignoreProtocolDefaults",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")


  /**
   * The shortest duration we have to keep delta files around before deleting them. We can only
   * delete delta files that are before a compaction. We may keep files beyond this duration until
   * the next calendar day.
   */
  val LOG_RETENTION = buildConfig[CalendarInterval](
    "logRetentionDuration",
    "interval 30 days",
    parseCalendarInterval,
    isValidIntervalConfigValue,
    "needs to be provided as a calendar interval such as '2 weeks'. Months " +
    "and years are not accepted. You may specify '365 days' for a year instead.")

  /**
   * The shortest duration we have to keep delta sample files around before deleting them.
   */
  val SAMPLE_RETENTION = buildConfig[CalendarInterval](
    "sampleRetentionDuration",
    "interval 7 days",
    parseCalendarInterval,
    isValidIntervalConfigValue,
    "needs to be provided as a calendar interval such as '2 weeks'. Months " +
      "and years are not accepted. You may specify '365 days' for a year instead.")

  /**
   * The shortest duration we have to keep checkpoint files around before deleting them. Note that
   * we'll never delete the most recent checkpoint. We may keep checkpoint files beyond this
   * duration until the next calendar day.
   */
  val CHECKPOINT_RETENTION_DURATION = buildConfig[CalendarInterval](
    "checkpointRetentionDuration",
    "interval 2 days",
    parseCalendarInterval,
    isValidIntervalConfigValue,
    "needs to be provided as a calendar interval such as '2 weeks'. Months " +
      "and years are not accepted. You may specify '365 days' for a year instead.")

  /** How often to checkpoint the delta log. */
  val CHECKPOINT_INTERVAL = buildConfig[Int](
    "checkpointInterval",
    "10",
    _.toInt,
    _ > 0,
    "needs to be a positive integer.")

  /**
   * This is the property that describes the table redirection detail. It is a JSON string format
   * of the `TableRedirectConfiguration` class, which includes following attributes:
   * - type(String): The type of redirection.
   * - state(String): The current state of the redirection:
   *                  ENABLE-REDIRECT-IN-PROGRESS, REDIRECT-READY, DROP-REDIRECT-IN-PROGRESS.
   * - spec(JSON String): The specification of accessing redirect destination table. This is free
   *                      form json object. Each delta service provider can customize its own
   *                      implementation.
   */
  val REDIRECT_READER_WRITER: DeltaConfig[Option[String]] =
    buildConfig[Option[String]](
      "redirectReaderWriter-preview",
      null,
      v => Option(v),
      _ => true,
      "A JSON representation of the TableRedirectConfiguration class, which contains all " +
        "information of redirect reader writer feature.")

  /**
   * This table feature is same as REDIRECT_READER_WRITER except it is a writer only table feature.
   */
  val REDIRECT_WRITER_ONLY: DeltaConfig[Option[String]] =
    buildConfig[Option[String]](
      "redirectWriterOnly-preview",
      null,
      v => Option(v),
      _ => true,
      "A JSON representation of the TableRedirectConfiguration class, which contains all " +
        "information of redirect writer only feature.")

  /**
   * Enable auto compaction for a Delta table. When enabled, we will check if files already
   * written to a Delta table can leverage compaction after a commit. If so, we run a post-commit
   * hook to compact the files.
   *  It can be enabled by setting the property to `true`
   * Note that the behavior from table property can be overridden by the config:
   * [[org.apache.spark.sql.delta.sources.DeltaSQLConf.DELTA_AUTO_COMPACT_ENABLED]]
   */
  val AUTO_COMPACT = buildConfig[Option[String]](
    "autoOptimize.autoCompact",
    null,
    v => Option(v).map(_.toLowerCase(Locale.ROOT)),
    v => v.isEmpty || AutoCompactType.ALLOWED_VALUES.contains(v.get),
      s""""needs to be one of: ${AutoCompactType.ALLOWED_VALUES.mkString(",")}""")

  /** Whether to clean up expired checkpoints and delta logs. */
  val ENABLE_EXPIRED_LOG_CLEANUP = buildConfig[Boolean](
    "enableExpiredLogCleanup",
    "true",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.")

  /**
   * If true, a delta table can be rolled back to any point within LOG_RETENTION. Leaving this on
   * requires converting the oldest delta file we have into a checkpoint, which we do once a day. If
   * doing that operation is too expensive, it can be turned off, but the table can only be rolled
   * back CHECKPOINT_RETENTION_DURATION ago instead of LOG_RETENTION ago.
   */
  val ENABLE_FULL_RETENTION_ROLLBACK = buildConfig[Boolean](
    "enableFullRetentionRollback",
    "true",
    _.toBoolean,
    _ => true,
    "needs to be a boolean."
  )

  /**
   * The logRetention period to be used in DROP FEATURE ... TRUNCATE HISTORY command.
   * The value should represent the expected duration of the longest running transaction. Setting
   * this to a lower value than the longest running transaction may corrupt the table.
   */
  val TABLE_FEATURE_DROP_TRUNCATE_HISTORY_LOG_RETENTION = buildConfig[CalendarInterval](
    "dropFeatureTruncateHistory.retentionDuration",
    "interval 24 hours",
    parseCalendarInterval,
    isValidIntervalConfigValue,
    "needs to be provided as a calendar interval such as '2 weeks'. Months " +
    "and years are not accepted. You may specify '365 days' for a year instead.")

  /**
   * The shortest duration we have to keep logically deleted data files around before deleting them
   * physically. This is to prevent failures in stale readers after compactions or partition
   * overwrites.
   *
   * Note: this value should be large enough:
   * - It should be larger than the longest possible duration of a job if you decide to run "VACUUM"
   *   when there are concurrent readers or writers accessing the table.
   * - If you are running a streaming query reading from the table, you should make sure the query
   *   doesn't stop longer than this value. Otherwise, the query may not be able to restart as it
   *   still needs to read old files.
   */
  val TOMBSTONE_RETENTION = buildConfig[CalendarInterval](
    "deletedFileRetentionDuration",
    "interval 1 week",
    parseCalendarInterval,
    isValidIntervalConfigValue,
    "needs to be provided as a calendar interval such as '2 weeks'. Months " +
    "and years are not accepted. You may specify '365 days' for a year instead.")

  /**
   * Whether to use a random prefix in a file path instead of partition information. This is
   * required for very high volume S3 calls to better be partitioned across S3 servers.
   */
  val RANDOMIZE_FILE_PREFIXES = buildConfig[Boolean](
    "randomizeFilePrefixes",
    "false",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.")

  /**
   * Whether to use a random prefix in a file path instead of partition information. This is
   * required for very high volume S3 calls to better be partitioned across S3 servers.
   */
  val RANDOM_PREFIX_LENGTH = buildConfig[Int](
    "randomPrefixLength",
    "2",
    _.toInt,
    a => a > 0,
    "needs to be greater than 0.")

  /**
   * Whether this Delta table is append-only. Files can't be deleted, or values can't be updated.
   */
  val IS_APPEND_ONLY = buildConfig[Boolean](
    key = "appendOnly",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /**
   * Whether commands modifying this Delta table are allowed to create new deletion vectors.
   */
  val ENABLE_DELETION_VECTORS_CREATION = buildConfig[Boolean](
    key = "enableDeletionVectors",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /**
   * Whether writers write AMT state and new checkpoints are AMT trees, on a table that has the
   * `adaptiveMetadata-dev` feature in its protocol. CREATE of such a table sets it to true. Setting
   * it to true on an existing table upgrades it to AMT. Only DROP FEATURE sets it to false.
   */
  val ADAPTIVE_METADATA_ENABLED = buildConfig[Boolean](
    key = "enableAdaptiveMetadata",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /*
   * This is the table property that determines which Parquet format version should be used when
   * writing new Parquet files on the table.
   */
  val PARQUET_FORMAT_VERSION: DeltaConfig[Option[String]] =
    buildConfig[Option[String]](
      "parquet.format.version",
      ParquetFormatVersion.V1_0_0.getVersion(),
      fromString = v => Option(v),
      validationFunction = v => {
        v.foreach(s => ParquetFormatVersion.resolve(s))
        true
      },
      s"needs to be a valid Parquet format version " +
      s"(${ParquetFormatVersion.values().map(_.getVersion).mkString(", ")})"
    )

  /**
   * The set of compression codecs recognized by `delta.parquet.compression.codec`.
   *
   * The set is intentionally limited to the values listed in the Delta protocol:
   * https://github.com/delta-io/delta/blob/master/PROTOCOL.md#table-properties
   *
   * Other codecs that Parquet may technically support are not allowed here so that tables
   * written via Delta remain portable across writers.
   */
  private[delta] val VALID_PARQUET_COMPRESSION_CODECS: Set[String] =
    Set("uncompressed", "none", "snappy", "gzip", "lz4", "lz4_raw", "zstd")

  /**
   * Compression codec that writers should use for new Parquet data files and checkpoint files.
   *
   * Changing this property does not affect existing files; a table may contain files written with
   * different codecs which is a normal and expected state.
   *
   * Values are matched case-insensitively. When unset, writers fall back to Spark's existing
   * default behavior (configured via `spark.sql.parquet.compression.codec`).
   */
  val PARQUET_COMPRESSION_CODEC: DeltaConfig[Option[String]] =
    buildConfig[Option[String]](
      "parquet.compression.codec",
      null,
      fromString = v => Option(v).map(_.toLowerCase(Locale.ROOT)),
      validationFunction = _.forall(VALID_PARQUET_COMPRESSION_CODECS.contains),
      helpMessage = "needs to be one of: " +
        VALID_PARQUET_COMPRESSION_CODECS.toSeq.sorted.map(s => s"'$s'").mkString(", ") +
        " (case-insensitive)."
    )

  val ENABLE_VARIANT_SHREDDING = buildConfig[Boolean](
    key = "enableVariantShredding",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /**
   * Whether this table will automatically optimize the layout of files during writes.
   */
  val AUTO_OPTIMIZE = buildConfig[Option[Boolean]](
    "autoOptimize",
    null,
    v => Option(v).map(_.toBoolean),
    _ => true,
    "needs to be a boolean.")

  /**
   * The number of columns to collect stats on for data skipping. A value of -1 means collecting
   * stats for all columns. Updating this conf does not trigger stats re-collection, but redefines
   * the stats schema of table, i.e., it will change the behavior of future stats collection
   * (e.g., in append and OPTIMIZE) as well as data skipping (e.g., the column stats beyond this
   * number will be ignored even when they exist).
   */
  val DATA_SKIPPING_NUM_INDEXED_COLS = buildConfig[Int](
    "dataSkippingNumIndexedCols",
    DataSkippingReaderConf.DATA_SKIPPING_NUM_INDEXED_COLS_DEFAULT_VALUE.toString,
    _.toInt,
    a => a >= -1,
    "needs to be larger than or equal to -1.")

  /**
   * The names of specific columns to collect stats on for data skipping. If present, it takes
   * precedences over dataSkippingNumIndexedCols config, and the system will only collect stats for
   * columns that exactly match those specified. If a nested column is specified, the system will
   * collect stats for all leaf fields of that column. If a non-existent column is specified, it
   * will be ignored. Updating this conf does not trigger stats re-collection, but redefines the
   * stats schema of table, i.e., it will change the behavior of future stats collection (e.g., in
   * append and OPTIMIZE) as well as data skipping (e.g., the column stats not mentioned by this
   * config will be ignored even if they exist).
   */
  val DATA_SKIPPING_STATS_COLUMNS = buildConfig[Option[String]](
    "dataSkippingStatsColumns",
    null,
    v => Option(v),
    vOpt => vOpt.forall(v => DeltaSqlParserUtils.parseMultipartColumnList(v).isDefined),
    """
      |The dataSkippingStatsColumns parameter is a comma-separated list of case-insensitive column
      |identifiers. Each column identifier can consist of letters, digits, and underscores.
      |Multiple column identifiers can be listed, separated by commas.
      |
      |If a column identifier includes special characters such as !@#$%^&*()_+-={}|[]:";'<>,.?/,
      |the column name should be enclosed in backticks (`) to escape the special characters.
      |
      |A column identifier can refer to one of the following: the name of a non-struct column, the
      |leaf field's name of a struct column, or the name of a struct column. When a struct column's
      |name is specified in dataSkippingStatsColumns, statistics for all its leaf fields will be
      |collected.
      |""".stripMargin)

  /**
   * For string columns, how long prefix to store in the data skipping index.
   * Note that the behavior from table property overrides the config:
   * [[DeltaSQLConf.DATA_SKIPPING_STRING_PREFIX_LENGTH]]
   */
  val DATA_SKIPPING_STRING_PREFIX_LENGTH = buildConfig[Option[Int]](
    "dataSkippingStringPrefixLength",
    null,
    v => Option(v).map(_.toInt),
    v => v.forall(_ >= 0),
    "needs to be greater or equal to zero.")

  val SYMLINK_FORMAT_MANIFEST_ENABLED = buildConfig[Boolean](
    s"${hooks.GenerateSymlinkManifest.CONFIG_NAME_ROOT}.enabled",
    "false",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.")

  /**
   * When enabled, we will write file statistics in the checkpoint in JSON format as the "stats"
   * column.
   */
  val CHECKPOINT_WRITE_STATS_AS_JSON = buildConfig[Boolean](
    "checkpoint.writeStatsAsJson",
    "true",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.")

  /**
   * When enabled, we will write file statistics in the checkpoint in the struct format in the
   * "stats_parsed" column. We will also write partition values as a struct as
   * "partitionValues_parsed".
   */
  val CHECKPOINT_WRITE_STATS_AS_STRUCT = buildConfig[Boolean](
    "checkpoint.writeStatsAsStruct",
    "true",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.")

  /**
   * Deprecated in favor of CHANGE_DATA_FEED.
   */
  private val CHANGE_DATA_FEED_LEGACY = buildConfig[Boolean](
    "enableChangeDataCapture",
    "false",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.")

  /**
   * Enable change data feed output.
   * When enabled, DELETE, UPDATE, and MERGE INTO operations will need to do additional work to
   * output their change data in an efficiently readable format.
   */
  val CHANGE_DATA_FEED = buildConfig[Boolean](
    "enableChangeDataFeed",
    "false",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.",
    alternateConfs = Seq(CHANGE_DATA_FEED_LEGACY))

  val COLUMN_MAPPING_MODE = buildConfig[DeltaColumnMappingMode](
    "columnMapping.mode",
    "none",
    DeltaColumnMappingMode(_),
    _ => true,
    "")

  /**
   * Maximum columnId allocated or reserved so far for column mapping. Internal property that cannot
   * be set by users.
   */
  val COLUMN_MAPPING_MAX_ID = buildConfig[Long](
    "columnMapping.maxColumnId",
    "0",
    _.toLong,
    _ => true,
    "",
    userConfigurable = false)


  /**
   * The shortest duration within which new [[Snapshot]]s will retain transaction identifiers (i.e.
   * [[SetTransaction]]s). When a new [[Snapshot]] sees a transaction identifier older than or equal
   * to the specified TRANSACTION_ID_RETENTION_DURATION, it considers it expired and ignores it.
   */
  val TRANSACTION_ID_RETENTION_DURATION = buildConfig[Option[CalendarInterval]](
    "setTransactionRetentionDuration",
    null,
    v => if (v == null) None else Some(parseCalendarInterval(v)),
    opt => opt.forall(isValidIntervalConfigValue),
    "needs to be provided as a calendar interval such as '2 weeks'. Months " +
      "and years are not accepted. You may specify '365 days' for a year instead.")

  /**
   * The isolation level of a table defines the degree to which a transaction must be isolated from
   * modifications made by concurrent transactions. Delta currently supports one isolation level:
   * Serializable.
   */
  val ISOLATION_LEVEL = buildConfig[IsolationLevel](
    "isolationLevel",
    Serializable.toString,
    IsolationLevel.fromString(_),
    _ == Serializable,
    "must be Serializable"
  )

  /** Policy to decide what kind of checkpoint to write to a table. */
  val CHECKPOINT_POLICY = buildConfig[CheckpointPolicy.Policy](
    key = "checkpointPolicy",
    defaultValue = CheckpointPolicy.Classic.name,
    fromString = str => CheckpointPolicy.fromName(str),
    validationFunction = (v => CheckpointPolicy.ALL.exists(_.name == v.name)),
    helpMessage = s"can be one of the " +
      s"following: ${CheckpointPolicy.Classic.name}, ${CheckpointPolicy.V2.name}")

  /**
   * Indicates whether Row Tracking is enabled on the table. When this flag is turned on, all rows
   * are guaranteed to have Row IDs and Row Commit Versions assigned to them, and writers are
   * expected to preserve them by materializing them to hidden columns in the data files.
   */
  val ROW_TRACKING_ENABLED = buildConfig[Boolean](
    key = "enableRowTracking",
    defaultValue = false.toString,
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /** Enables the experimental row commit timestamp table feature. */
  val ROW_COMMIT_TIMESTAMPS_ENABLED = buildConfig[Boolean](
    key = "enableRowCommitTimestamps",
    defaultValue = false.toString,
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /**
   * Controls whether row tracking operations should be suspended. It blocks the assignment of new
   * baseRowIds as well as copying existing baseRowIds. It is intended to be used when dropping
   * row tracking. It can be enabled after setting `delta.enableRowTracking` to false.
   *
   * WARNING 1: Should never be enabled when `delta.enableRowTracking` is set to true.
   * WARNING 2: It should never be manually set. It is only safe to be used in the context of
   *            DROP FEATURE.
   */
  val ROW_TRACKING_SUSPENDED = buildConfig[Boolean](
    key = "rowTrackingSuspended",
    defaultValue = false.toString,
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  /**
   * Convert the table's metadata into other storage formats after each Delta commit.
   * Only Iceberg is supported for now
   */
  val UNIVERSAL_FORMAT_ENABLED_FORMATS = buildConfig[Seq[String]](
    "universalFormat.enabledFormats",
    "",
    fromString = str =>
      if (str == null || str.isEmpty) Nil
      else str.split(","),
    validationFunction = seq =>
      if (seq.distinct.length != seq.length) false
      else seq.toSet.subsetOf(UniversalFormat.SUPPORTED_FORMATS),
    s"Must be a comma-separated list of formats from the list: " +
    s"${UniversalFormat.SUPPORTED_FORMATS.mkString("{", ",", "}")}."
  )

  val ICEBERG_COMPAT_V1_ENABLED = buildConfig[Option[Boolean]](
    "enableIcebergCompatV1",
    null,
    v => Option(v).map(_.toBoolean),
    _ => true,
    "needs to be a boolean."
  )

  val ICEBERG_COMPAT_V2_ENABLED = buildConfig[Option[Boolean]](
    key = "enableIcebergCompatV2",
    defaultValue = null,
    fromString = v => Option(v).map(_.toBoolean),
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean."
  )

  val ICEBERG_COMPAT_V3_ENABLED = buildConfig[Option[Boolean]](
    key = "enableIcebergCompatV3",
    defaultValue = null,
    fromString = v => Option(v).map(_.toBoolean),
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean."
  )

  /**
   * Guard property automatically set when a new IcebergCompat table is created
   * Atomic UniForm Iceberg conversion requires this property to be present
   */
  val ICEBERG_ATOMIC_CONVERSION_SUPPORTED = buildConfig[Boolean](
    "universalFormat.iceberg.atomicConversion.supported",
    "false",
    _.toBoolean,
    _ => true,
    "needs to be a boolean.",
    userConfigurable = true
  )

  val CAST_ICEBERG_TIME_TYPE = buildConfig[Boolean](
    key = "castIcebergTimeType",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "Casting Iceberg TIME type to Spark Long type enabled"
  )

  val IGNORE_ICEBERG_BUCKET_PARTITION = buildConfig[Boolean](
    key = "ignoreIcebergBucketPartition",
    defaultValue = "false",
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "Ignore Iceberg bucket partition, which means " +
      "converting source iceberg table to a non-partition delta table"
  )
  /**
   * Enable optimized writes into a Delta table. Optimized writes adds an adaptive shuffle before
   * the write to write compacted files into a Delta table during a write.
   */
  val OPTIMIZE_WRITE = buildConfig[Option[Boolean]](
    "autoOptimize.optimizeWrite",
    null,
    v => Option(v).map(_.toBoolean),
    _ => true,
    "needs to be a boolean."
  )

  /**
   * Whether widening the type of an existing column or field is allowed, either manually using
   * ALTER TABLE CHANGE COLUMN or automatically if automatic schema evolution is enabled.
   */
  val ENABLE_TYPE_WIDENING = buildConfig[Boolean](
    key = "enableTypeWidening",
    defaultValue = false.toString,
    fromString = _.toBoolean,
    validationFunction = _ => true,
    helpMessage = "needs to be a boolean.")

  val COORDINATED_COMMITS_COORDINATOR_NAME = buildConfig[Option[String]](
    "coordinatedCommits.commitCoordinator-preview",
    null,
    v => Option(v),
    _ => true,
    """The commit-coordinator name for this table. This is used to determine which
      |implementation of commit-coordinator to use when committing to this table. If this property
      |is not set, the table will be considered as file system table and commits will be done via
      |atomically publishing the commit file.
      |""".stripMargin)

  val COORDINATED_COMMITS_COORDINATOR_CONF = buildConfig[Map[String, String]](
    "coordinatedCommits.commitCoordinatorConf-preview",
    null,
    v => JsonUtils.fromJson[Map[String, String]](Option(v).getOrElse("{}")),
    _ => true,
    "A string-to-string map of configuration properties for the coordinated commits-coordinator.")

  val COORDINATED_COMMITS_TABLE_CONF = buildConfig[Map[String, String]](
    "coordinatedCommits.tableConf-preview",
    null,
    v => JsonUtils.fromJson[Map[String, String]](Option(v).getOrElse("{}")),
    _ => true,
    "A string-to-string map of configuration properties for describing the table to" +
      " commit-coordinator.")

  val IN_COMMIT_TIMESTAMPS_ENABLED = buildConfig[Boolean](
    "enableInCommitTimestamps",
    false.toString,
    _.toBoolean,
    validationFunction = _ => true,
    "needs to be a boolean."
  )

  /**
   * This table property is used to track the version of the table at which
   * inCommitTimestamps were enabled. Internal property that cannot be set by users: a
   * user-specified value (e.g. copied from another table) can point to a version that is not in
   * this table's log and break later commits and ICT-based time travel.
   */
  val IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION = buildConfig[Option[Long]](
    "inCommitTimestampEnablementVersion",
    null,
    v => Option(v).map(_.toLong),
    validationFunction = _ => true,
    "needs to be a long.",
    userConfigurable = false
  )

  /**
   * This table property is used to track the timestamp at which inCommitTimestamps
   * were enabled. More specifically, it is the inCommitTimestamp of the commit with
   * the version specified in [[IN_COMMIT_TIMESTAMP_ENABLEMENT_VERSION]]. Internal property that
   * cannot be set by users.
   */
  val IN_COMMIT_TIMESTAMP_ENABLEMENT_TIMESTAMP = buildConfig[Option[Long]](
    "inCommitTimestampEnablementTimestamp",
    null,
    v => Option(v).map(_.toLong),
    validationFunction = _ => true,
    "needs to be a long.",
    userConfigurable = false)

  /**
   * This property is used by CheckpointProtectionTableFeature and denotes the
   * version up to which the checkpoints are required to be cleaned up only together with the
   * corresponding commits. If this is not possible, and metadata cleanup creates a new checkpoint
   * prior to requireCheckpointProtectionBeforeVersion, it should validate write support against
   * all protocols included in the commits that are being removed, or else abort. This is needed
   * to make sure that the writer understands how to correctly create a checkpoint for the
   * historic commit.
   *
   * Note, this is an internal config and should never be manually altered.
   */
  val REQUIRE_CHECKPOINT_PROTECTION_BEFORE_VERSION = buildConfig[Long](
    "requireCheckpointProtectionBeforeVersion",
    "0",
    _.toLong,
    _ >= 0,
    "needs to be greater or equal to zero.")

  /**
   * If true, enables the MaterializePartitionColumns table feature which requires partition
   * columns to be materialized for future parquet data files.
   */
  val ENABLE_MATERIALIZE_PARTITION_COLUMNS_FEATURE = buildConfig[Option[Boolean]](
    "enableMaterializePartitionColumnsFeature",
    null,
    v => Option(v).map(_.toBoolean),
    _ => true,
    "needs to be a boolean.")


  /**
   * If false, does not write partition columns in parquet data files. Defaults to
   * writing partition columns in parquet data files if unset.
   */
  val WRITE_PARTITION_COLUMNS_TO_PARQUET = buildConfig[Option[Boolean]](
    "writePartitionColumnsToParquet",
    null,
    v => Option(v).map(_.toBoolean),
    _ => true,
    "needs to be a boolean.")
}

object DeltaConfigs extends DeltaConfigsBase
