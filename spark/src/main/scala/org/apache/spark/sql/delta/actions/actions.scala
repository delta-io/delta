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

package org.apache.spark.sql.delta.actions

// scalastyle:off import.ordering.noEmptyLine
import java.io.StringWriter
import java.net.URI
import java.sql.Timestamp
import java.util.Locale
import java.util.concurrent.TimeUnit

import scala.annotation.meta.getter
import scala.annotation.tailrec
import scala.collection.JavaConverters._
import scala.collection.mutable
import scala.reflect.ClassTag
import scala.util.control.NonFatal

import com.databricks.spark.util.TagDefinition
import org.apache.spark.sql.delta._
import org.apache.spark.sql.delta.ClassicColumnConversions._
import org.apache.spark.sql.delta.amt.{AMTPassthrough, AMTUtils}
import org.apache.spark.sql.delta.commands.DeletionVectorUtils
import org.apache.spark.sql.delta.metering.{DeltaLogging, DeltaLoggingProvider}
import org.apache.spark.sql.delta.sources.DeltaSQLConf
import org.apache.spark.sql.delta.stats.{DeltaStatistics, StatsTightness}
import org.apache.spark.sql.delta.stats.DeltaStatistics.{TIGHT_BOUNDS, TIGHT_STATS}
import org.apache.spark.sql.delta.util.{DeltaEncoder, DeltaFileOperations, JsonUtils, Utils => DeltaUtils}
import org.apache.spark.sql.delta.util.FileNames
import org.apache.spark.sql.delta.util.PartitionUtils
import com.fasterxml.jackson.annotation._
import com.fasterxml.jackson.annotation.JsonInclude.Include
import com.fasterxml.jackson.core.{JsonGenerator, JsonParser, JsonToken}
import com.fasterxml.jackson.databind._
import com.fasterxml.jackson.databind.annotation.{JsonDeserialize, JsonSerialize}
import com.fasterxml.jackson.databind.node.ObjectNode
import io.delta.storage.commit.actions.{
  AbstractCommitInfo => StorageAbstractCommitInfo,
  AbstractDomainMetadata => StorageAbstractDomainMetadata,
  AbstractMetadata => StorageAbstractMetadata,
  AbstractProtocol => StorageAbstractProtocol
}
import org.apache.spark.sql.delta.v2.interop.{
  AbstractCommitInfo => SparkAbstractCommitInfo,
  AbstractMetadata => SparkAbstractMetadata,
  AbstractProtocol => SparkAbstractProtocol
}
import org.apache.hadoop.fs.{FileStatus, Path}

import org.apache.spark.internal.Logging
import org.apache.spark.paths.SparkPath
import org.apache.spark.sql.{Column, Encoder, SparkSession}
import org.apache.spark.sql.catalyst.ScalaReflection
import org.apache.spark.sql.catalyst.encoders.ExpressionEncoder
import org.apache.spark.sql.catalyst.expressions.Literal
import org.apache.spark.sql.internal.SQLConf
import org.apache.spark.sql.types.{DataType, StructField, StructType}
import org.apache.spark.util.Utils

object Action extends DeltaLogging {
  /**
   * The maximum version of the protocol that this version of Delta understands by default.
   *
   * Use [[supportedProtocolVersion()]] instead, except to define new feature-gated versions.
   */
  private[actions] val readerVersion = TableFeatureProtocolUtils.TABLE_FEATURES_MIN_READER_VERSION
  private[actions] val writerVersion = TableFeatureProtocolUtils.TABLE_FEATURES_MIN_WRITER_VERSION
  private[actions] val protocolVersion: Protocol = Protocol(readerVersion, writerVersion)

  // We can't extend the [[Action]] class itself since it affects serialization.
  // Instead, we add a wrapper here as a helper method for logging.
  override def recordDeltaEvent(
      provider: DeltaLoggingProvider,
      opType: String,
      tags: Map[TagDefinition, String] = Map.empty,
      data: AnyRef = null,
      path: Option[Path] = None): Unit = {
    super.recordDeltaEvent(provider, opType, tags, data, path)
  }

  override def recordDeltaEventOncePerTable(
      provider: DeltaLoggingProvider,
      opType: String,
      data: => AnyRef = null): Unit = {
    super.recordDeltaEventOncePerTable(provider, opType, data)
  }

  /**
   * The maximum protocol version we are currently allowed to use, with or without all recognized
   * features. Optionally, some features can be excluded using `featuresToExclude`.
   */
  private[delta] def supportedProtocolVersion(
      withAllFeatures: Boolean = true,
      featuresToExclude: Seq[TableFeature] = Seq.empty): Protocol = {
    if (withAllFeatures) {
      val featuresToAdd = TableFeature.allSupportedFeaturesMap.values.toSet -- featuresToExclude
      protocolVersion.withFeatures(featuresToAdd)
    } else {
      protocolVersion
    }
  }

  /**
   * Normalizes partition values to typed Literals. This method is serializable and does not
   * require SparkSession, so it can be used inside UDFs for parallel processing.
   *
   * @param rawPartitionValues Map of partition column names to their string values.
   * @param partitionSchema Schema defining the data types for each partition column.
   * @param timeZoneId The Spark session time zone ID. This should ALWAYS be the session timezone
   *                   to ensure consistent parsing between read and write paths.
   * @param parseToTypedLiterals Whether to parse partition values to their actual types.
   *                             When false, verbatim value from the log action is returned in a
   *                             String Literal.
   * @param failOnParsingError If true, throw the exception if parsing fails.
   *                           If false, return the raw partition values as string Literals.
   * @return Map of partition column names to their literal values.
   */
  def normalizePartitionValues(
      rawPartitionValues: Map[String, String],
      partitionSchema: StructType,
      timeZoneId: String,
      parseToTypedLiterals: Boolean,
      failOnParsingError: Boolean): Map[String, Literal] = {
    def parseToStringLiterals = rawPartitionValues.map { case (k, v) => (k, Literal(v)) }
    if (parseToTypedLiterals) {
      try {
        PartitionUtils.parsePartitionValues(
          rawPartitionValues, partitionSchema, timeZoneId, validatePartitionColumns = true)
      } catch {
        case NonFatal(e) =>
          if (failOnParsingError) {
            throw e
          } else {
            parseToStringLiterals
          }
      }
    } else {
      parseToStringLiterals
    }
  }

  /** All reader protocol version numbers supported by the system. */
  private[delta] lazy val supportedReaderVersionNumbers: Set[Int] = {
    val allVersions =
      supportedProtocolVersion().implicitlyAndExplicitlySupportedFeatures.map(_.minReaderVersion) +
      1 // Version 1 does not introduce new feature, it's always supported.
    if (DeltaUtils.isTesting) {
      allVersions + 0 // Allow Version 0 in tests
    } else {
      allVersions - 0 // Delete 0 produced by writer-only features
    }
  }

  /** All writer protocol version numbers supported by the system. */
  private[delta] lazy val supportedWriterVersionNumbers: Set[Int] = {
    val allVersions =
      supportedProtocolVersion().implicitlyAndExplicitlySupportedFeatures.map(_.minWriterVersion) +
        1 // Version 1 does not introduce new feature, it's always supported.
    if (DeltaUtils.isTesting) {
      allVersions + 0 // Allow Version 0 in tests
    } else {
      allVersions - 0 // Delete 0 produced by reader-only features - we don't have any - for safety
    }
  }

  def fromJson(json: String): Action = {
    JsonUtils.mapper.readValue[SingleAction](json).unwrap
  }

  lazy val logSchema = ExpressionEncoder[SingleAction]().schema
  lazy val addFileSchema = logSchema("add").dataType.asInstanceOf[StructType]

  /**
   * Same as [[logSchema]], but with a user-specified add.stats_parsed column. This is useful for
   * reading parquet checkpoint files that provide add.stats_parsed instead of add.stats.
   */
  def logSchemaWithAddStatsParsed(statsParsed: StructField): StructType = {
    val logAddSchema = logSchema("add").dataType.asInstanceOf[StructType]
    val fields = logSchema.map { f =>
      if (f.name == "add") f.copy(dataType = logAddSchema.add(statsParsed)) else f
    }
    StructType(fields)
  }

  /**
   * Returns the tag value corresponding to a given `key`.
   * This method throws [[DeltaErrors.tagCouldNotBeParsedException]] exception
   * if the value is not a valid json or if it cannot be parsed to type `T`.
   *
   * @param key key for which we want the extra attribute value
   * @tparam T value type
   * @return None if the given key is not present, else returns the corresponding value of type `T`
   *         from the stored json version of the value for the given key.
   */
  def getDeserializedValueForTag[T: Manifest](
      tags: Map[String, String],
      key: String): Option[T] = {
    Option(tags).flatMap(_.get(key)).map { serializedValue =>
      try {
        JsonUtils.fromJson[T](serializedValue)
      } catch {
        case NonFatal(e) =>
          throw DeltaErrors.tagCouldNotBeParsedException(key, tags, e)
      }
    }
  }
}

/**
 * Represents a single change to the state of a Delta table. An order sequence
 * of actions can be replayed using [[InMemoryLogReplay]] to derive the state
 * of the table at a given point in time.
 */
sealed trait Action {
  def wrap: SingleAction
  def json: String = JsonUtils.toJson(wrap)
}

/** An action that can be included in an AMT [[Checkpoint]]. */
sealed trait AMTCheckpointAction {
  def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction
}

/**
 * Used to block older clients from reading or writing the log when backwards incompatible changes
 * are made to the protocol. Readers and writers are responsible for checking that they meet the
 * minimum versions before performing any other operations.
 *
 * This action allows us to explicitly block older clients in the case of a breaking change to the
 * protocol. Absent a protocol change, Clients MUST silently ignore messages and fields that they
 * do not understand.
 *
 * Note: Please initialize this class using the companion object's `apply` method, which will
 * assign correct values (`Set()` vs `None`) to [[readerFeatures]] and [[writerFeatures]].
 */
case class Protocol private (
    minReaderVersion: Int,
    minWriterVersion: Int,
    @JsonInclude(Include.NON_ABSENT) // write to JSON only when the field is not `None`
    readerFeatures: Option[Set[String]],
    @JsonInclude(Include.NON_ABSENT)
    writerFeatures: Option[Set[String]])
  extends Action
  with AMTCheckpointAction
  with SparkAbstractProtocol
  with StorageAbstractProtocol
  with TableFeatureSupport {
  // Correctness check
  // Reader and writer versions must match the status of reader and writer features
  require(
    supportsReaderFeatures == readerFeatures.isDefined,
    "Mismatched minReaderVersion and readerFeatures.")
  require(
    supportsWriterFeatures == writerFeatures.isDefined,
    "Mismatched minWriterVersion and writerFeatures.")

  // When reader is on table features, writer must be on table features too
  if (supportsReaderFeatures && !supportsWriterFeatures) {
    throw DeltaErrors.tableFeatureReadRequiresWriteException(
      TableFeatureProtocolUtils.TABLE_FEATURES_MIN_WRITER_VERSION)
  }

  override def wrap: SingleAction = SingleAction(protocol = this)

  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(protocol = this)

  /**
   * Return a reader-friendly string representation of this Protocol.
   *
   * Returns the protocol versions and referenced features when the protocol does support table
   * features, such as `3,7,{},{appendOnly}` and `2,7,None,{appendOnly}`. Otherwise returns only
   * the protocol version such as `2,6`.
   */
  @JsonIgnore
  lazy val simpleString: String = {
    if (!supportsReaderFeatures && !supportsWriterFeatures) {
      s"$minReaderVersion,$minWriterVersion"
    } else {
      val readerFeaturesStr = readerFeatures
        .map(_.toSeq.sorted.mkString("[", ",", "]"))
        .getOrElse("None")
      val writerFeaturesStr = writerFeatures
        .map(_.toSeq.sorted.mkString("[", ",", "]"))
        .getOrElse("None")
      s"$minReaderVersion,$minWriterVersion,$readerFeaturesStr,$writerFeaturesStr"
    }
  }

  /**
   * Return a map that contains the protocol versions and supported features of this Protocol.
   */
  @JsonIgnore
  private[delta] lazy val fieldsForLogging: Map[String, Any] = {
    Map(
      "minReaderVersion" -> minReaderVersion, // Number
      "minWriterVersion" -> minWriterVersion, // Number
      "supportedFeatures" ->
        implicitlyAndExplicitlySupportedFeatures.map(_.name).toSeq.sorted // Array[String]
    )
  }

  override def toString: String = s"Protocol($simpleString)"

  override def getMinReaderVersion: Int = minReaderVersion

  override def getMinWriterVersion: Int = minWriterVersion

  override def getReaderFeatures: java.util.Set[String] = readerFeatures.map(_.asJava).orNull

  override def getWriterFeatures: java.util.Set[String] = writerFeatures.map(_.asJava).orNull
}

object Protocol extends DeltaLogging {
  import TableFeatureProtocolUtils._

  val MIN_READER_VERSION_PROP = "delta.minReaderVersion"
  val MIN_WRITER_VERSION_PROP = "delta.minWriterVersion"

  /**
   * Construct a [[Protocol]] case class of the given reader and writer versions. This method will
   * initialize table features fields when reader and writer versions are capable.
   */
  def apply(
      minReaderVersion: Int = Action.readerVersion,
      minWriterVersion: Int = Action.writerVersion): Protocol = {
    new Protocol(
      minReaderVersion = minReaderVersion,
      minWriterVersion = minWriterVersion,
      readerFeatures = if (supportsReaderFeatures(minReaderVersion)) Some(Set()) else None,
      writerFeatures = if (supportsWriterFeatures(minWriterVersion)) Some(Set()) else None)
  }

  /** Returns the required protocol for a given feature. Takes into account dependent features. */
  def forTableFeature(tf: TableFeature): Protocol = {
    // Every table feature is a writer feature.
    val writerFeatures = tf.requiredFeatures + tf
    val readerFeatures = writerFeatures.filter(f => f.isReaderWriterFeature && !f.isLegacyFeature)
    val writerFeaturesNames = writerFeatures.map(_.name)
    val readerFeaturesNames = readerFeatures.map(_.name)

    val minWriterVersion = TABLE_FEATURES_MIN_WRITER_VERSION
    val minReaderVersion = (readerFeatures.map(_.minReaderVersion) + 1).max

    new Protocol(
      minReaderVersion,
      minWriterVersion,
      readerFeatures = Option(readerFeaturesNames).filter(_.nonEmpty),
      writerFeatures = Some(writerFeaturesNames))
  }

  /**
   * Picks the protocol version for a new table given the Delta table metadata. The result
   * satisfies all active features in the metadata and protocol-related configs in table
   * properties, i.e., configs with keys [[MIN_READER_VERSION_PROP]], [[MIN_WRITER_VERSION_PROP]],
   * and [[FEATURE_PROP_PREFIX]]. This method will also consider protocol-related configs: default
   * reader version, default writer version, and features enabled by
   * [[DEFAULT_FEATURE_PROP_PREFIX]].
   */
  def forNewTable(spark: SparkSession, metadataOpt: Option[Metadata]): Protocol = {
    // `minProtocolComponentsFromMetadata` does not consider sessions defaults,
    // so we must copy sessions defaults to table metadata.
    val conf = spark.sessionState.conf
    val ignoreProtocolDefaults = DeltaConfigs.ignoreProtocolDefaultsIsSet(
      sqlConfs = conf,
      tableConf = metadataOpt.map(_.configuration).getOrElse(Map.empty))
    val defaultGlobalConf = if (ignoreProtocolDefaults) {
      Map(MIN_READER_VERSION_PROP -> 1.toString, MIN_WRITER_VERSION_PROP -> 1.toString)
    } else {
      Map(
        MIN_READER_VERSION_PROP ->
          conf.getConf(DeltaSQLConf.DELTA_PROTOCOL_DEFAULT_READER_VERSION).toString,
        MIN_WRITER_VERSION_PROP ->
          conf.getConf(DeltaSQLConf.DELTA_PROTOCOL_DEFAULT_WRITER_VERSION).toString)
    }
    val overrideGlobalConf = DeltaConfigs
      .mergeGlobalConfigs(
        sqlConfs = spark.sessionState.conf,
        tableConf = Map.empty,
        ignoreProtocolConfsOpt = Some(ignoreProtocolDefaults))
      // We care only about protocol related stuff
      .filter { case (k, _) => TableFeatureProtocolUtils.isTableProtocolProperty(k) }
    var metadata = metadataOpt.getOrElse(Metadata())
    // Priority: user-provided > override of session defaults > session defaults
    metadata = metadata.copy(configuration =
      defaultGlobalConf ++ overrideGlobalConf ++ metadata.configuration)

    val (readerVersion, writerVersion, enabledFeatures) =
      minProtocolComponentsFromMetadata(spark, metadata)
    // New table protocols should always be denormalized and then normalized to convert the
    // protocol to the weakest possible form. This means either converting a table features
    // protocol to a legacy protocol or reducing the versions of a table features protocol.
    // For example:
    // 1) (3, 7, RowTracking) is normalized to (1, 7, RowTracking).
    // 2) (3, 7, AppendOnly, Invariants) is normalized to (1, 2).
    // 3) (2, 3) is normalized to (1, 3).
    Protocol(readerVersion, writerVersion)
      .withFeatures(enabledFeatures)
      .denormalizedNormalized
  }

  /**
   * Returns the smallest set of table features that contains `features` and that also contains
   * all dependencies of all features in the returned set.
   */
  @tailrec
  private def getDependencyClosure(features: Set[TableFeature]): Set[TableFeature] = {
    val requiredFeatures = features ++ features.flatMap(_.requiredFeatures)
    if (features == requiredFeatures) {
      features
    } else {
      getDependencyClosure(requiredFeatures)
    }
  }

  /**
   * Extracts all table features that are enabled by the given metadata and the optional protocol.
   * This includes all already enabled features (if a protocol is provided), the features enabled
   * directly by metadata, and all of their (transitive) dependencies.
   */
  def extractAutomaticallyEnabledFeatures(
      spark: SparkSession,
      metadata: Metadata,
      protocol: Protocol): Set[TableFeature] = {
    val protocolEnabledFeatures = protocol
      .writerFeatureNames
      .flatMap(TableFeature.featureNameToFeature)
    val metadataEnabledFeatures = TableFeature
      .allSupportedFeaturesMap.values
      .collect {
        case f: TableFeature with FeatureAutomaticallyEnabledByMetadata
          if f.metadataRequiresFeatureToBeEnabled(protocol, metadata, spark) => f
      }
      .toSet

    getDependencyClosure(protocolEnabledFeatures ++ metadataEnabledFeatures)
  }

  /**
   * Given the Delta table metadata, returns the minimum required reader and writer version that
   * satisfies all enabled features in the metadata and protocol-related configs in table
   * properties, i.e., configs with keys [[MIN_READER_VERSION_PROP]], [[MIN_WRITER_VERSION_PROP]],
   * and [[FEATURE_PROP_PREFIX]].
   *
   * This function returns the protocol versions and features individually instead of a
   * [[Protocol]], so the caller can identify the features that caused the protocol version. For
   * example, if the return values are (2, 5, columnMapping + preceding features), the caller
   * can safely ignore all other features required by the protocol with a reader and writer
   * version of 2 and 5.
   *
   * Note that this method does not consider features configured in session defaults.
   * To make them effective, copy them to `metadata` using [[DeltaConfigs.mergeGlobalConfigs]].
   */
  def minProtocolComponentsFromMetadata(
      spark: SparkSession,
      metadata: Metadata): (Int, Int, Set[TableFeature]) = {
    val tableConf = metadata.configuration
    // There might be features enabled by the table properties aka
    // `CREATE TABLE ... TBLPROPERTIES ...`.
    val tablePropEnabledFeatures = getSupportedFeaturesFromTableConfigs(tableConf)
    // To enable features that are being dependent by `tablePropEnabledFeatures`, we pass it here to
    // let [[getDependencyClosure]] collect them.
    val metaEnabledFeatures =
      extractAutomaticallyEnabledFeatures(
        spark, metadata, Protocol().withFeatures(tablePropEnabledFeatures))
    val allEnabledFeatures = tablePropEnabledFeatures ++ metaEnabledFeatures

    // Protocol version provided in table properties can upgrade the protocol, but only when they
    // are higher than which required by the enabled features.
    val (readerVersionFromTableConfOpt, writerVersionFromTableConfOpt) =
      getProtocolVersionsFromTableConf(tableConf)

    // If the user explicitly sets the table versions, we need to take into account the
    // relevant implicit features.
    val implicitFeaturesFromTableConf =
      (readerVersionFromTableConfOpt, writerVersionFromTableConfOpt) match {
        case (Some(readerVersion), Some(writerVersion)) =>
          // We cannot have a table features reader version if the protocol does not
          // support writer features.
          val sanitizedReaderVersion = if (supportsWriterFeatures(writerVersion)) {
            readerVersion
          } else {
            Math.min(2, readerVersion)
          }
          Protocol(sanitizedReaderVersion, writerVersion).implicitlySupportedFeatures
        case _ => Set.empty
      }

    // Construct the minimum required protocol for the enabled features.
    val minProtocol = Protocol(TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION)
      .withFeatures(allEnabledFeatures ++ implicitFeaturesFromTableConf)
      .normalized

    // Return the minimum protocol components.
    (minProtocol.minReaderVersion, minProtocol.minWriterVersion,
      minProtocol.implicitlyAndExplicitlySupportedFeatures)
  }

  /**
   * Given the Delta table metadata, returns the minimum required reader and writer version
   * that satisfies all enabled table features in the metadata plus all enabled features as a set.
   *
   * This function returns the protocol versions and features individually instead of a
   * [[Protocol]], so the caller can identify the features that caused the protocol version. For
   * example, if the return values are (2, 5, columnMapping), the caller can safely ignore all
   * other features required by the protocol with a reader and writer version of 2 and 5.
   *
   * This method does not process protocol-related configs in table properties or session
   * defaults, i.e., configs with keys [[MIN_READER_VERSION_PROP]], [[MIN_WRITER_VERSION_PROP]],
   * and [[FEATURE_PROP_PREFIX]].
   */
  def minProtocolComponentsFromAutomaticallyEnabledFeatures(
      spark: SparkSession,
      metadata: Metadata,
      current: Protocol): (Int, Int, Set[TableFeature]) = {
    val enabledFeatures = extractAutomaticallyEnabledFeatures(spark, metadata, current)
    var (readerVersion, writerVersion) = (0, 0)
    enabledFeatures.foreach { feature =>
      readerVersion = math.max(readerVersion, feature.minReaderVersion)
      writerVersion = math.max(writerVersion, feature.minWriterVersion)
    }

    (readerVersion, writerVersion, enabledFeatures)
  }

  /** Cast the table property for the protocol version to an integer. */
  private def tryCastProtocolVersionToInt(key: String, value: String): Int = {
    try value.toInt
    catch {
      case _: NumberFormatException =>
        throw DeltaErrors.protocolPropNotIntException(key, value)
    }
  }

  def getReaderVersionFromTableConf(conf: Map[String, String]): Option[Int] = {
    conf.get(MIN_READER_VERSION_PROP).map(tryCastProtocolVersionToInt(MIN_READER_VERSION_PROP, _))
  }

  def getWriterVersionFromTableConf(conf: Map[String, String]): Option[Int] = {
    conf.get(MIN_WRITER_VERSION_PROP).map(tryCastProtocolVersionToInt(MIN_WRITER_VERSION_PROP, _))
  }

  def getProtocolVersionsFromTableConf(conf: Map[String, String]): (Option[Int], Option[Int]) = {
    (getReaderVersionFromTableConf(conf), getWriterVersionFromTableConf(conf))
  }

  def filterProtocolPropsFromTableProps(properties: Map[String, String]): Map[String, String] =
    properties.filterNot {
      case (k, _) => TableFeatureProtocolUtils.isTableProtocolProperty(k)
    }

  /** Assert a table metadata contains no protocol-related table properties. */
  def assertMetadataContainsNoProtocolProps(metadata: Metadata): Unit = {
    assert(
      !metadata.configuration.contains(MIN_READER_VERSION_PROP),
      "Should not have the " +
        s"protocol version ($MIN_READER_VERSION_PROP) as part of table properties")
    assert(
      !metadata.configuration.contains(MIN_WRITER_VERSION_PROP),
      "Should not have the " +
        s"protocol version ($MIN_WRITER_VERSION_PROP) as part of table properties")
    assert(
      !metadata.configuration.keys.exists(_.startsWith(FEATURE_PROP_PREFIX)),
      "Should not have " +
        s"table features (starts with '$FEATURE_PROP_PREFIX') as part of table properties")
    assert(
      !metadata.configuration.contains(DeltaConfigs.CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS.key),
      "Should not have the table property " +
        s"${DeltaConfigs.CREATE_TABLE_IGNORE_PROTOCOL_DEFAULTS.key} stored in table metadata")
  }

  /**
   * Upgrade the current protocol to satisfy all auto-update capable features required by the table
   * metadata. An Delta error will be thrown if a non-auto-update capable feature is required by
   * the metadata and not in the resulting protocol, in such a case the user must run `ALTER TABLE`
   * to add support for this feature beforehand using the `delta.feature.featureName` table
   * property.
   *
   * Refer to [[FeatureAutomaticallyEnabledByMetadata.automaticallyUpdateProtocolOfExistingTables]]
   * to know more about "auto-update capable" features.
   *
   * Note: this method only considers metadata-enabled features. To avoid confusion, the caller
   * must apply and remove protocol-related table properties from the metadata before calling this
   * method.
   */
  def upgradeProtocolFromMetadataForExistingTable(
      spark: SparkSession,
      metadata: Metadata,
      current: Protocol): Option[Protocol] = {

    val required =
      Protocol(TABLE_FEATURES_MIN_READER_VERSION, TABLE_FEATURES_MIN_WRITER_VERSION)
        .withFeatures(extractAutomaticallyEnabledFeatures(spark, metadata, current))
        .normalized

    if (!required.canUpgradeTo(current)) {
      // When the current protocol does not satisfy metadata requirement, some additional features
      // must be supported by the protocol. We assert those features can actually perform the
      // auto-update.
      assertMetadataTableFeaturesAutomaticallySupported(
        current.implicitlyAndExplicitlySupportedFeatures,
        required.implicitlyAndExplicitlySupportedFeatures)
      Some(required.merge(current))
    } else {
      None
    }
  }

  /**
   * Ensure all features listed in `currentFeatures` are also listed in `requiredFeatures`, or, if
   * one is not listed, it must be capable to auto-update a protocol.
   *
   * Refer to [[FeatureAutomaticallyEnabledByMetadata.automaticallyUpdateProtocolOfExistingTables]]
   * to know more about "auto-update capable" features.
   *
   * Note: Caller must make sure `requiredFeatures` is obtained from a min protocol that satisfies
   * a table metadata.
   */
  private def assertMetadataTableFeaturesAutomaticallySupported(
      currentFeatures: Set[TableFeature],
      requiredFeatures: Set[TableFeature]): Unit = {
    val (autoUpdateCapableFeatures, nonAutoUpdateCapableFeatures) =
      requiredFeatures.diff(currentFeatures)
        .collect { case f: FeatureAutomaticallyEnabledByMetadata => f }
        .partition(_.automaticallyUpdateProtocolOfExistingTables)
    if (nonAutoUpdateCapableFeatures.nonEmpty) {
      // The "current features" we give to the user are from the original protocol, plus
      // features newly supported by table properties in the current transaction, plus
      // metadata-enabled features that are auto-update capable. The first two are provided by
      // `currentFeatures`.
      throw DeltaErrors.tableFeaturesRequireManualEnablementException(
        nonAutoUpdateCapableFeatures,
        currentFeatures ++ autoUpdateCapableFeatures)
    }
  }

  /**
   * Verify that the table properties satisfy legality constraints. Throw an exception if not.
   */
  def assertTablePropertyConstraintsSatisfied(
      spark: SparkSession,
      metadata: Metadata,
      snapshot: Snapshot): Unit = {
    import DeltaTablePropertyValidationFailedSubClass._

    val tableName = if (metadata.name != null) metadata.name else metadata.id

    val configs = metadata.configuration.map { case (k, v) => k.toLowerCase(Locale.ROOT) -> v }
    val dvsEnabled = {
      val lowerCaseKey = DeltaConfigs.ENABLE_DELETION_VECTORS_CREATION.key.toLowerCase(Locale.ROOT)
      configs.get(lowerCaseKey).exists(_.toBoolean)
    }
    if (dvsEnabled && metadata.format.provider != "parquet") {
      // DVs only work with parquet-based delta tables.
      throw new DeltaTablePropertyValidationFailedException(
        table = tableName,
        subClass = PersistentDeletionVectorsInNonParquetTable)
    }
    val manifestGenerationEnabled = {
      val lowerCaseKey = DeltaConfigs.SYMLINK_FORMAT_MANIFEST_ENABLED.key.toLowerCase(Locale.ROOT)
      configs.get(lowerCaseKey).exists(_.toBoolean)
    }
    if (dvsEnabled && manifestGenerationEnabled) {
      throw new DeltaTablePropertyValidationFailedException(
        table = tableName,
        subClass = PersistentDeletionVectorsWithIncrementalManifestGeneration)
    }
    if (manifestGenerationEnabled) {
      // Only allow enabling this, if there are no DVs present.
      if (!DeletionVectorUtils.isTableDVFree(snapshot)) {
        throw new DeltaTablePropertyValidationFailedException(
          table = tableName,
          subClass = ExistingDeletionVectorsWithIncrementalManifestGeneration)
      }
    }
  }

  /**
   * Asserts that the client is up to date with the protocol and allowed to read the table that is
   * using the given `protocol`.
   */
  private[delta] def protocolRead(
      spark: SparkSession,
      protocol: Protocol,
      tablePath: String,
      loggingProvider: DeltaLoggingProvider): Unit = {
    protocolCheck(spark, protocol, "read", tablePath, loggingProvider)
  }


  /**
   * Asserts the highest protocol supported by this client is not less than what required by the
   * table for performing read or write operations. This ensures the client to support a
   * greater-or-equal protocol versions and recognizes/supports all features enabled by the table.
   *
   * The operation type to be checked is passed as a string in `readOrWrite`. Valid values are
   * `read` and `write`.
   */
  private[delta] def protocolCheck(
      spark: SparkSession,
      tableProtocol: Protocol,
      readOrWrite: String,
      tablePath: String,
      loggingProvider: DeltaLoggingProvider): Unit = {
    val unsupportedTestFeatures =
      if (spark.conf.get(DeltaSQLConf.UNSUPPORTED_TESTING_FEATURES_ENABLED)) {
        TableFeature.testUnsupportedFeatures.toSeq
      } else {
        Seq.empty
      }

    val clientSupportedProtocol =
      Action.supportedProtocolVersion(featuresToExclude = unsupportedTestFeatures)
    // Depending on the operation, pull related protocol versions out of Protocol objects.
    // `getEnabledFeatures` is a pointer to pull reader/writer features out of a Protocol.
    val (clientSupportedVersions, tableRequiredVersion, getEnabledFeatures) = readOrWrite match {
      case "read" => (
        Action.supportedReaderVersionNumbers,
        tableProtocol.minReaderVersion,
        (f: Protocol) => f.readerFeatureNames)
      case "write" => (
        Action.supportedWriterVersionNumbers,
        tableProtocol.minWriterVersion,
        (f: Protocol) => f.writerFeatureNames)
      case _ =>
        throw new IllegalArgumentException("Table operation must be either `read` or `write`.")
    }

    // Check is complete when both the protocol version and all referenced features are supported.
    val clientSupportedFeatureNames = getEnabledFeatures(clientSupportedProtocol)
    val tableEnabledFeatureNames = getEnabledFeatures(tableProtocol)
    if (tableEnabledFeatureNames.subsetOf(clientSupportedFeatureNames) &&
      clientSupportedVersions.contains(tableRequiredVersion)) {
      return
    }

    // Otherwise, either the protocol version, or few features referenced by the table, is
    // unsupported.
    val clientUnsupportedFeatureNames =
      tableEnabledFeatureNames.diff(clientSupportedFeatureNames)
    // Prepare event log constants and the appropriate error message handler.
    val (opType, versionKey, unsupportedFeaturesException) = readOrWrite match {
      case "read" => (
          "delta.protocol.failure.read",
          "minReaderVersion",
          DeltaErrors.unsupportedReaderTableFeaturesInTableException _)
      case "write" => (
          "delta.protocol.failure.write",
          "minWriterVersion",
          DeltaErrors.unsupportedWriterTableFeaturesInTableException _)
    }
    recordDeltaEvent(
      loggingProvider,
      opType,
      data = Map(
        "clientVersion" -> clientSupportedVersions.max,
        versionKey -> tableRequiredVersion,
        "clientFeatures" -> clientSupportedFeatureNames.mkString(","),
        "clientUnsupportedFeatures" -> clientUnsupportedFeatureNames.mkString(",")))
    if (!clientSupportedVersions.contains(tableRequiredVersion)) {
      throw new InvalidProtocolVersionException(
        tablePath,
        tableProtocol.minReaderVersion,
        tableProtocol.minWriterVersion,
        Action.supportedReaderVersionNumbers.toSeq,
        Action.supportedWriterVersionNumbers.toSeq)
    } else {
      throw unsupportedFeaturesException(tablePath, clientUnsupportedFeatureNames)
    }
  }
}

/**
 * Sets the committed version for a given application. Used to make operations
 * like streaming append idempotent.
 */
case class SetTransaction(
    appId: String,
    version: Long,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    lastUpdated: Option[Long]) extends Action with AMTCheckpointAction {
  override def wrap: SingleAction = SingleAction(txn = this)
  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(txn = this)
}

/**
 * The domain metadata action contains a configuration (string-string map) for a named metadata
 * domain. Two overlapping transactions conflict if they both contain a domain metadata action for
 * the same metadata domain.
 *
 * [[domain]]: A string used to identify a specific feature.
 * [[configuration]]: A string containing configuration options for the conflict domain.
 * [[removed]]: If it is true it serves as a tombstone to logically delete a [[DomainMetadata]]
 *              action.
 */
case class DomainMetadata(
    domain: String,
    configuration: String,
    removed: Boolean)
  extends Action
  with AMTCheckpointAction
  with StorageAbstractDomainMetadata {

  override def wrap: SingleAction = SingleAction(domainMetadata = this)
  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(domainMetadata = this)

  override def getDomain: String = domain
  override def getConfiguration: String = configuration
  override def isRemoved: Boolean = removed
}

/** Actions pertaining to the addition and removal of files. */
sealed trait FileAction extends Action {
  val path: String
  val dataChange: Boolean
  @JsonIgnore
  val tags: Map[String, String]
  @JsonIgnore
  lazy val pathAsUri: URI = {
    // Paths like http:example.com are opaque URIs that have schema and scheme-specific parts, but
    // path is not defined. We do not support such paths, so we throw an exception.
    val uri = new URI(path)
    if (uri.getPath == null) {
      throw DeltaErrors.cannotReconstructPathFromURI(path)
    }
    uri
  }
  @JsonIgnore
  def numLogicalRecords: Option[Long]
  @JsonIgnore
  val partitionValues: Map[String, String]
  @JsonIgnore
  def getFileSize: Long
  def stats: String
  def deletionVector: DeletionVectorDescriptor

  /** Returns the approx size of the remaining records after excluding the deleted ones. */
  @JsonIgnore
  def estLogicalFileSize: Option[Long]

  /** Returns [[tags]] or an empty Map if null */
  @JsonIgnore
  def tagsOrEmpty: Map[String, String] = Option(tags).getOrElse(Map.empty[String, String])

  /**
   * Return tag value if tags is not null and the tag present.
   */
  @JsonIgnore
  def getTag(tagName: String): Option[String] = Option(tags).flatMap(_.get(tagName))


  /**
   * Return partition values as literals, optionally parsed to their actual data types.
   * When `parseToTypedLiterals` is true, partition values are parsed to their actual
   * types for comparison purposes. When false, they are returned as string literals,
   * using verbatim value written in the action.
   *
   * @param deltaLog Identifies the table for logging events, which are recorded once per table
   *                 and opType. May be null if unavailable, in which case no events are recorded.
   * @param errorOpType Prefix for logging event opTypes.
   * @param errorData Extra fields to include in logging events.
   * @return Map of partition column names to literals.
   */
  private[delta] def normalizedPartitionValues(
      spark: SparkSession,
      partitionSchema: StructType,
      parseToTypedLiterals: Boolean,
      deltaLog: DeltaLog,
      errorOpType: String,
      errorData: => Map[String, Any]): Map[String, Literal] = {
    val timeZone = spark.sessionState.conf.sessionLocalTimeZone

    try {
      val partitionValueLiterals = Action.normalizePartitionValues(
        partitionValues,
        partitionSchema,
        timeZone,
        parseToTypedLiterals && partitionSchema.nonEmpty,
        failOnParsingError = true)

      if (parseToTypedLiterals && partitionSchema.nonEmpty) {
        val stringNormalizedPartitionValues = partitionValueLiterals.map {
          case (k, v) => (k, PartitionUtils.literalToNormalizedString(
            v,
            Some(timeZone),
            useUtcNormalizedTimestamp = true))
        }
        if (stringNormalizedPartitionValues != partitionValues) {
          Action.recordDeltaEventOncePerTable(
            deltaLog,
            opType = errorOpType + ".unnormalizedValuesExist",
            data = errorData
          )
        }
      }
      partitionValueLiterals
    } catch {
      case NonFatal(e) =>
        val opTypeSuffix = PartitionUtils.classifyPartitionValueParsingError(e)
        Action.recordDeltaEventOncePerTable(
          deltaLog,
          opType = errorOpType + ".partitionValueParsingError" + opTypeSuffix,
          data = errorData ++ Map(
            "exceptionMessage" -> e.getMessage,
            "timeZone" -> timeZone
          )
        )
        if (spark.conf.get(DeltaSQLConf.DELTA_FAIL_ON_PARTITION_VALUE_PARSING_ERROR)) {
          throw e
        }
        partitionValues.map { case (k, v) => (k, Literal(v)) }
    }
  }

  /** Returns the [[SparkPath]] for this file action. */
  def sparkPath: SparkPath = SparkPath.fromUrlString(path)

  /** Returns the [[Path]] for this file action (not URL-encoded). */
  def toPath: Path = sparkPath.toPath

  /** Returns the absolute [[Path]] for this file action (not URL-encoded). */
  def absolutePath(snapshot: SnapshotDescriptor): Path = {
    // dataPath is not URL-encoded.
    val dataPath: Path = snapshot.dataPath
    // this.path is a URL-encoded String, that is either the relative or absolute path.
    DeltaFileOperations.absolutePath(dataPath.toString, path)
  }

  /** Returns the absolute [[Path]] for this file action (not URL-encoded). */
  def absolutePath(deltaLog: DeltaLog): Path = {
    // dataPath is not URL-encoded.
    val dataPath: Path = deltaLog.dataPath
    // this.path is a URL-encoded String, that is either the relative or absolute path.
    DeltaFileOperations.absolutePath(dataPath.toString, path)
  }
}

object FileAction {
  /** The path unique tuple in delta log actions: (parquet file, deletion vector id). */
  final case class UniqueFileActionTuple private (fileURI: URI, deletionVectorId: Option[String])

  /**
   * Whether deletion vectors should be reconciled by their normalized object identity for the
   * given table (see [[DeletionVectorDescriptor.uniqueId]]).
   *
   * @param metadata the table metadata.
   * @param protocol the table protocol.
   */
  def useDeletionVectorObjectIdentity(
      metadata: Metadata,
      protocol: Protocol,
      spark: SparkSession): Boolean =
    AMTUtils.amtSupported(protocol, isPreviewCompatible = true) ||
      spark.conf.get(DeltaSQLConf.DELETION_VECTORS_USE_OBJECT_IDENTITY_FOR_NON_AMT)

  /**
   * The same as the `(metadata, protocol, spark)` overload, for the metadata and protocol of
   * `snapshot`.
   *
   * @param snapshot the table snapshot.
   */
  def useDeletionVectorObjectIdentity(
      snapshot: SnapshotDescriptor,
      spark: SparkSession): Boolean =
    useDeletionVectorObjectIdentity(snapshot.metadata, snapshot.protocol, spark)

  /**
   * The unique tuple `(parquet file, deletion vector id)` of a file action, as a method on
   * [[AddFile]] / [[RemoveFile]]. See [[DeletionVectorDescriptor.uniqueId]] for the
   * `useObjectIdentity` semantics.
   */
  implicit class FileActionUniqueTupleOps(val action: FileAction) {
    def toUniqueFileActionTuple(
        tableRoot: Path,
        useObjectIdentity: Boolean): UniqueFileActionTuple =
      UniqueFileActionTuple(
        action.pathAsUri,
        Option(action.deletionVector).map(_.uniqueId(tableRoot, useObjectIdentity)))
  }

  /**
   * Whether `action` is an [[AddFile]] or a [[RemoveFile]], the file actions an AMT manifest
   * commit reads from its tree rather than from its log file.
   */
  private[delta] def isAddOrRemove(action: Action): Boolean = action match {
    case _: AddFile | _: RemoveFile => true
    case _ => false
  }
}

/**
 * The fields [[HasNumRecords]] reads from a file's stats JSON. `tightBounds` and `tightStats` are
 * the two tightness flags. `tightBounds` doesn't cover timestamp bounds, which may be truncated
 * to milliseconds. `tightStats`, which only `adaptiveMetadata-dev` tables have, covers them too,
 * and its files keep timestamp bounds exact. See [[StatsTightness]].
 */
case class ParsedStatsFields(
  numLogicalRecords: Option[Long],
  tightBounds: Option[Boolean],
  tightStats: Option[Boolean])

/**
 * Common trait for AddFile and RemoveFile actions providing methods for the computation of
 * logical, physical and deleted number of records based on the statistics and the Deletion Vector
 * of the file.
 */
trait HasNumRecords {
  this: FileAction =>

  @JsonIgnore
  @transient
  protected lazy val parsedStatsFields: Option[ParsedStatsFields] = Option(stats).collect {
    case stats if stats.nonEmpty =>
      val node = new ObjectMapper().readTree(stats)
      val numLogicalRecords = if (node.has(DeltaStatistics.NUM_RECORDS)) {
        Some(node.get(DeltaStatistics.NUM_RECORDS)).filterNot(_.isNull).map(_.asLong())
          .map(_ - numDeletedRecords)
      } else None
      def booleanField(name: String): Option[Boolean] =
        Option(node.get(name)).filterNot(_.isNull).map(_.asBoolean())

      ParsedStatsFields(
        numLogicalRecords,
        booleanField(DeltaStatistics.TIGHT_BOUNDS),
        booleanField(DeltaStatistics.TIGHT_STATS))
  }

  /** Returns the number of logical records, which do not include those marked as deleted. */
  @JsonIgnore
  @transient
  override lazy val numLogicalRecords: Option[Long] = parsedStatsFields.flatMap(_.numLogicalRecords)

  /** Returns the number of records marked as deleted. */
  @JsonIgnore
  def numDeletedRecords: Long = deletionVector match {
    case dv: DeletionVectorDescriptor => dv.cardinality
    case _ => 0L
  }

  /** Returns the total number of records, including those marked as deleted. */
  @JsonIgnore
  def numPhysicalRecords: Option[Long] = numLogicalRecords.map(_ + numDeletedRecords)

  /** Returns the estimated size of the logical records in the file. */
  @JsonIgnore
  override def estLogicalFileSize: Option[Long] =
    logicalToPhysicalRecordsRatio.map(n => (n * getFileSize).toLong)

  /** Returns the ratio of the logical number of records to the total number of records. */
  @JsonIgnore
  def logicalToPhysicalRecordsRatio: Option[Double] = numLogicalRecords.map { numLogicalRecords =>
    numLogicalRecords.toDouble / (numLogicalRecords + numDeletedRecords)
  }

  /** Returns the ratio of number of deleted records to the total number of records. */
  @JsonIgnore
  def deletedToPhysicalRecordsRatio: Option[Double] = logicalToPhysicalRecordsRatio.map(1.0d - _)

  /**
   * Returns whether the statistics are tight or wide: the effective tight-bounds flag, which falls
   * back to `tightStats` for a file that has only that flag. The fallback is safe because
   * `tightStats` is the stricter flag: `tightStats = true` implies tight bounds, and
   * `tightStats = false` makes the file read as wide, which is always correct. See
   * [[StatsTightness]].
   */
  @JsonIgnore
  @transient
  lazy val tightBounds: Option[Boolean] =
    parsedStatsFields.flatMap(fields => fields.tightBounds.orElse(fields.tightStats))

  /** Returns the file's `tightStats` flag, if present. See [[StatsTightness]]. */
  @JsonIgnore
  def tightStats: Option[Boolean] = parsedStatsFields.flatMap(_.tightStats)
}

/**
 * File identity for replay. The key must match the file's AddFile representation.
 * Reading the key must not decode partition values or content stats.
 */
trait AddFileLike {
  def toUniqueFileActionTuple(
      tableRoot: Path,
      useObjectIdentity: Boolean): FileAction.UniqueFileActionTuple
}

/**
 * Adds a new file to the table. When multiple [[AddFile]] file actions
 * are seen with the same `path` only the metadata from the last one is
 * kept.
 *
 * [[path]] is URL-encoded.
 */
case class AddFile(
    override val path: String,
    @JsonInclude(JsonInclude.Include.ALWAYS)
    /**
     * [[partitionValues]] can be a raw and not normalized string. This is critical for a certain
     * data types such as timestamps. Use [[normalizedPartitionValues]] instead if you want a
     * normalized value.
     */
    partitionValues: Map[String, String],
    size: Long,
    modificationTime: Long,
    override val dataChange: Boolean,
    override val stats: String = null,
    override val tags: Map[String, String] = null,
    override val deletionVector: DeletionVectorDescriptor = null,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    baseRowId: Option[Long] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    defaultRowCommitVersion: Option[Long] = None,
    clusteringProvider: Option[String] = None,
    backReference: Option[BackReference] = None,
    amtPassthrough: Option[AMTPassthrough] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    snapshotId: Option[Long] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    modifiedSnapshotId: Option[Long] = None
) extends FileAction with AddFileLike with HasNumRecords {
  require(path.nonEmpty)

  override def wrap: SingleAction = SingleAction(add = this)

  override def toUniqueFileActionTuple(
      tableRoot: Path,
      useObjectIdentity: Boolean): FileAction.UniqueFileActionTuple =
    new FileAction.FileActionUniqueTupleOps(this)
      .toUniqueFileActionTuple(tableRoot, useObjectIdentity)

  def remove: RemoveFile = removeWithTimestamp()

  /**
   * Returns the file sequence number, currently euquals to [[defaultRowCommitVersion]].
   */
  @JsonIgnore
  def effectiveFileSequenceNumber: Option[Long] = defaultRowCommitVersion

  def removeWithTimestamp(
      timestamp: Long = System.currentTimeMillis(),
      dataChange: Boolean = true
    ): RemoveFile = {
    var newTags = tags
    // scalastyle:off
    RemoveFile(
      path, Some(timestamp), dataChange,
      extendedFileMetadata = Some(true), partitionValues, Some(size), newTags,
      deletionVector = deletionVector,
      baseRowId = baseRowId,
      defaultRowCommitVersion = defaultRowCommitVersion,
      stats = stats,
      backReference = backReference,
      // Set snapshotId to None so OptimisticTransaction stamps it during commit.
      snapshotId = None,
      modifiedSnapshotId = modifiedSnapshotId
    )
    // scalastyle:on
  }

  /**
   * Logically remove rows by associating a `deletionVector` with the file.
   * @param deletionVector: The descriptor of the DV that marks rows as deleted.
   * @param dataChange: When false, the actions are marked as no-data-change actions.
   */
  def removeRows(
        deletionVector: DeletionVectorDescriptor,
        updateStats: Boolean,
        dataChange: Boolean = true): (AddFile, RemoveFile) = {
    // Verify DV does not contain any invalid row indexes. Note, maxRowIndex is optional
    // and not all commands may set it when updating DVs.
    (numPhysicalRecords, deletionVector.maxRowIndex) match {
      case (Some(numPhysicalRecords), Some(maxRowIndex))
        if (maxRowIndex + 1 > numPhysicalRecords) =>
          throw DeltaErrors.deletionVectorInvalidRowIndex()
      case _ => // Nothing to check.
    }
    // We make sure maxRowIndex is not stored in the log.
    val dvDescriptorWithoutMaxRowIndex = deletionVector.maxRowIndex match {
      case Some(_) => deletionVector.copy(maxRowIndex = None)
      case _ => deletionVector
    }
    var addFileWithNewDv = this.copy(
      deletionVector = dvDescriptorWithoutMaxRowIndex,
      dataChange = dataChange,
      backReference = None,
      // Reset modifiedSnapshotId to None, so that it is stamped back to the current
      // txn's snapshot id by OptimisticTransaction.
      modifiedSnapshotId = None)
    if (updateStats) {
      addFileWithNewDv = addFileWithNewDv.withoutTightBoundStats
    }
    val removeFileWithOldDv = this.removeWithTimestamp(dataChange = dataChange)

    // Sanity check for incremental DV updates.
    if (addFileWithNewDv.numDeletedRecords < removeFileWithOldDv.numDeletedRecords) {
      throw DeltaErrors.deletionVectorSizeMismatch()
    }

    (addFileWithNewDv, removeFileWithOldDv)
  }

  /**
   * Return the legacy unique id of the deletion vector, if present, or `None` if there's no DV.
   *
   * The legacy unique id differentiates DVs, even if there are multiple in the same file
   * or the DV is stored inline.
   */
  @JsonIgnore
  def getLegacyDeletionVectorUniqueId: Option[String] =
    Option(deletionVector).map(_.legacyUniqueId)

  /**
   * Return the unique id of the deletion vector, if present, or `None` if there's no DV.
   *
   * This overload allows callers to use object identity for comparisons. Prefer this
   * if possible. See document of [[DeletionVectorDescriptor.uniqueId]] for more details.
   */
  @JsonIgnore
  def getDeletionVectorUniqueId(
      tableRoot: Path,
      useObjectIdentity: Boolean): Option[String] = {
    Option(deletionVector).map(_.uniqueId(tableRoot, useObjectIdentity))
  }

  /**
   * Update stats to be wide, if file has any tight stats: sets `tightStats` to false if the stats
   * have it, and `tightBounds` to false if they have it or lack `tightStats`. Stats without
   * `tightStats` never gain it; see [[StatsTightness]].
   */
  def withoutTightBoundStats: AddFile = {
    if (stats == null || stats.isEmpty) {
      this
    } else {
      val precisionConf = DeltaSQLConf.DELTA_STATS_WIDEN_BOUNDS_PRESERVE_NUMERIC_PRECISION_ENABLED
      val preserveStatsPrecision = SQLConf.get.getConf(precisionConf)
      if (preserveStatsPrecision) {
        withoutTightBoundStatsPreservingPrecision
      } else {
        val node = JsonUtils.mapper.readTree(stats).asInstanceOf[ObjectNode]
        if (StatsTightness.isTight(node)) {
          widenTightnessFlags(node)
          val newStatsString = JsonUtils.mapper.writer.writeValueAsString(node)
          this.copy(stats = newStatsString)
        } else {
          this
        }
      }
    }
  }

  /**
   * Marks the stats wide like [[withoutTightBoundStats]], while preserving numeric precision.
   * Return `this` if bounds are already wide.
   */
  private[delta] def withoutTightBoundStatsPreservingPrecision: AddFile =
    AddFile.updateTightnessFlags(stats) { flags =>
      val tight = StatsTightness.isTight(flags)
      if (tight) widenTightnessFlags(flags)
      tight
    }.map(newStats => copy(stats = newStats)).getOrElse(this)

  /** `this` with `tightStats` turned into `tightBounds`, as in [[AddFile.legacyTightnessStats]]. */
  private[delta] def withLegacyTightnessFlags: AddFile =
    AddFile.legacyTightnessStats(stats).map(newStats => copy(stats = newStats)).getOrElse(this)

  /**
   * Sets the tightness flags of the parsed stats JSON `node` wide, in place, as described in
   * [[withoutTightBoundStats]].
   */
  private def widenTightnessFlags(node: ObjectNode): Unit = {
    val hasTightStats = node.hasNonNull(TIGHT_STATS)
    if (hasTightStats) node.put(TIGHT_STATS, false)
    if (node.hasNonNull(TIGHT_BOUNDS) || !hasTightStats) node.put(TIGHT_BOUNDS, false)
  }

  /**
   * Return partition values as literals with the correct data type according to the partition
   * schema. Typed literals are safe for comparison purposes as the value and not the string
   * format is compared.
   * @return Map of partition column names to literals with the correct data type.
   */
  def normalizedPartitionValues(
      spark: SparkSession,
      deltaTxn: OptimisticTransaction): Map[String, Literal] = {
    normalizedPartitionValues(
      spark,
      deltaTxn.metadata.physicalPartitionSchema,
      parseToTypedLiterals =
        spark.conf.get(DeltaSQLConf.DELTA_NORMALIZE_PARTITION_VALUES_ON_READ),
      deltaLog = deltaTxn.deltaLog,
      errorOpType = "delta.normalizedPartitionValues",
      errorData = Map(
        "readSnapshotMetadata" -> deltaTxn.snapshot.metadata,
        "txnMetadata" -> deltaTxn.metadata,
        "commitInfo" -> deltaTxn.getCommitInfo,
        "readSnapshotVersion" -> deltaTxn.snapshot.version)
    )
  }

  /**
   * Return partition values as literals with the correct data type according to the partition
   * schema. Typed literals are safe for comparison purposes as the value and not the string
   * format is compared.
   * @return Map of partition column names to literals with the correct data type.
   */
  def normalizedPartitionValues(
      spark: SparkSession,
      partitionSchema: StructType,
      snapshot: Snapshot): Map[String, Literal] = {
    normalizedPartitionValues(
      spark,
      partitionSchema,
      parseToTypedLiterals =
        spark.conf.get(DeltaSQLConf.DELTA_NORMALIZE_PARTITION_VALUES_ON_READ),
      deltaLog = snapshot.deltaLog,
      errorOpType = "delta.normalizedPartitionValues",
      errorData = Map(
        "readSnapshotMetadata" -> snapshot.metadata,
        "txnMetadata" -> null,
        "commitInfo" -> null,
        "readSnapshotVersion" -> snapshot.version)
    )
  }

  // Don't use lazy val because we want to save memory.
  @JsonIgnore
  def insertionTime: Long = longTag(AddFile.Tags.INSERTION_TIME)
    // From modification time in milliseconds to microseconds.
    .getOrElse(TimeUnit.MICROSECONDS.convert(modificationTime, TimeUnit.MILLISECONDS))


  def copyWithTags(newTags: Map[String, String]): AddFile =
    copy(tags = tagsOrEmpty ++ newTags)

  def tag(tag: AddFile.Tags.KeyType): Option[String] = getTag(tag.name)

  def longTag(tagKey: AddFile.Tags.KeyType): Option[Long] =
    tag(tagKey).map(_.toLong)

  def copyWithTag(tag: AddFile.Tags.KeyType, value: String): AddFile =
    copy(tags = tagsOrEmpty + (tag.name -> value))

  def copyWithoutTag(tag: AddFile.Tags.KeyType): AddFile = {
    if (tags == null) {
      this
    } else {
      copy(tags = tags - tag.name)
    }
  }

  @JsonIgnore
  override def getFileSize: Long = size

  /**
   * Before serializing make sure deletionVector.maxRowIndex is not defined.
   * This is only a transient property and it is not intended to be stored in the log.
   */
  override def json: String = {
    if (deletionVector != null) assert(!deletionVector.maxRowIndex.isDefined)
    super.json
  }

}

object AddFile {
  /**
   * `stats` with `tightStats` turned into `tightBounds`, for clients without AMT, which read stats
   * without `tightBounds` as tight. `tightStats = true` implies tight bounds, so stats without
   * `tightBounds` take the value of `tightStats`. Keeps numeric precision. None if `stats` has no
   * `tightStats`.
   */
  private[delta] def legacyTightnessStats(stats: String): Option[String] =
    if (stats == null || !stats.contains(TIGHT_STATS)) {
      None
    } else {
      updateTightnessFlags(stats) { flags =>
        Option(flags.remove(TIGHT_STATS)).exists { tightStats =>
          if (!flags.hasNonNull(TIGHT_BOUNDS)) flags.set[JsonNode](TIGHT_BOUNDS, tightStats)
          true
        }
      }
    }

  /**
   * `stats` with its tightness flags changed by `update`, which returns whether it changed them.
   * Copies every other field with its exact text, so numbers keep their precision. None if
   * `update` changed nothing.
   */
  private def updateTightnessFlags(stats: String)(update: ObjectNode => Boolean): Option[String] = {
    val writer = new StringWriter()
    val factory = JsonUtils.mapper.getFactory
    // The tightness flags of the stats, which are written last, once updated.
    val flags = JsonUtils.mapper.createObjectNode()
    var needsUpdate = false
    Utils.tryWithResource(factory.createParser(stats)) { parser =>
      require(parser.nextToken() == JsonToken.START_OBJECT,
        "Expected file statistics to be a JSON object")
      Utils.tryWithResource(factory.createGenerator(writer)) { generator =>
        generator.writeStartObject()
        while (parser.nextToken() != JsonToken.END_OBJECT) {
          val name = parser.currentName()
          if (StatsTightness.TIGHTNESS_FLAGS.contains(name)) {
            parser.nextToken()
            flags.set[JsonNode](name, parser.readValueAsTree[JsonNode]())
          } else {
            // Preserve decimal bounds without rounding through Double.
            // Copy the field name and its value while preserving numeric precision.
            generator.copyCurrentEventExact(parser)
            parser.nextToken()
            var depth = 0
            do {
              val token = parser.currentToken()
              generator.copyCurrentEventExact(parser)
              if (token.isStructStart) {
                depth += 1
              } else if (token.isStructEnd) {
                depth -= 1
              }
              if (depth > 0) {
                parser.nextToken()
              }
            } while (depth > 0)
          }
        }
        needsUpdate = update(flags)
        StatsTightness.TIGHTNESS_FLAGS.foreach { name =>
          Option(flags.get(name)).foreach { value =>
            generator.writeFieldName(name)
            generator.writeTree(value)
          }
        }
        generator.writeEndObject()
      }
    }
    if (needsUpdate) Some(writer.toString) else None
  }

  /**
   * Misc file-level metadata.
   *
   * The convention is that clients may safely ignore any/all of these tags and this should never
   * have an impact on correctness.
   *
   * Otherwise, the information should go as a field of the AddFile action itself and the Delta
   * protocol version should be bumped.
   */
  object Tags {
    sealed abstract class KeyType(val name: String)

    /** [[ZCUBE_ID]]: identifier of the OPTIMIZE ZORDER BY job that this file was produced by */
    object ZCUBE_ID extends AddFile.Tags.KeyType("ZCUBE_ID")

    /** [[ZCUBE_ZORDER_BY]]: ZOrdering of the corresponding ZCube */
    object ZCUBE_ZORDER_BY extends AddFile.Tags.KeyType("ZCUBE_ZORDER_BY")

    /** [[ZCUBE_ZORDER_CURVE]]: Clustering strategy of the corresponding ZCube */
    object ZCUBE_ZORDER_CURVE extends AddFile.Tags.KeyType("ZCUBE_ZORDER_CURVE")

    /**
     * [[INSERTION_TIME]]: the latest timestamp in micro seconds when the data in the file
     * was inserted
     */
    object INSERTION_TIME extends AddFile.Tags.KeyType("INSERTION_TIME")


    /** [[PARTITION_ID]]: rdd partition id that has written the file, will not be stored in the
     physical log, only used for communication  */
    object PARTITION_ID extends AddFile.Tags.KeyType("PARTITION_ID")

    /** [[OPTIMIZE_TARGET_SIZE]]: target file size the file was optimized to. */
    object OPTIMIZE_TARGET_SIZE extends AddFile.Tags.KeyType("OPTIMIZE_TARGET_SIZE")


    /** [[ICEBERG_COMPAT_VERSION]]: IcebergCompat version */
    object ICEBERG_COMPAT_VERSION extends AddFile.Tags.KeyType("ICEBERG_COMPAT_VERSION")
  }

  /** Convert a [[Tags.KeyType]] to a string to be used in the AddMap.tags Map[String, String]. */
  def tag(tagKey: Tags.KeyType): String = tagKey.name
}

/**
 * A back reference points a file action at the exact location of its source entry inside an
 * Adaptive Metadata Tree (AMT) leaf manifest.
 *
 * @param manifest The AMT leaf manifest that held the source entry, stored exactly like the leaf's
 *                 tree `location`: a raw (non-URL-encoded) path relative to the table root. This
 *                 differs from [[AddFile.path]], which is URL-encoded.
 * @param pos      The 0-based position of the entry within that leaf. This equals the parquet
 *                 `_metadata.row_index` of the leaf row, which is the same ordinal the MDV bitmap
 *                 indexes.
 */
case class BackReference(
    manifest: String,
    pos: Int)

object BackReference {

  final lazy val STRUCT_TYPE: StructType =
    Action.addFileSchema("backReference").dataType.asInstanceOf[StructType]

  private lazy val _encoder = new DeltaEncoder[BackReference]
  implicit def encoder: Encoder[BackReference] = _encoder.get
}

/**
 * Logical removal of a given file from the reservoir. Acts as a tombstone before a file is
 * deleted permanently.
 *
 * Note that for protocol compatibility reasons, the fields `partitionValues` and `size` are only
 * present when the extendedFileMetadata flag is true. New writers should generally be setting this
 * flag, but old writers (and FSCK) won't, so readers must check this flag before attempting to
 * consume those values.
 *
 * Since old tables would not have `extendedFileMetadata` and `size` field, we should make them
 * nullable by setting their type Option.
 *
 * [[path]] is URL-encoded.
 */
// scalastyle:off
case class RemoveFile(
    override val path: String,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    deletionTimestamp: Option[Long],
    override val dataChange: Boolean = true,
    extendedFileMetadata: Option[Boolean] = None,
    partitionValues: Map[String, String] = null,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    size: Option[Long] = None,
    override val tags: Map[String, String] = null,
    override val deletionVector: DeletionVectorDescriptor = null,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    baseRowId: Option[Long] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    defaultRowCommitVersion: Option[Long] = None,
    override val stats: String = null,
    backReference: Option[BackReference] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    snapshotId: Option[Long] = None,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    modifiedSnapshotId: Option[Long] = None
) extends FileAction with HasNumRecords {
  override def wrap: SingleAction = SingleAction(remove = this)

  @JsonIgnore
  val delTimestamp: Long = deletionTimestamp.getOrElse(0L)

  /** `this` with `tightStats` turned into `tightBounds`, as in [[AddFile.legacyTightnessStats]]. */
  private[delta] def withLegacyTightnessFlags: RemoveFile =
    AddFile.legacyTightnessStats(stats).map(newStats => copy(stats = newStats)).getOrElse(this)

  /**
   * Return the legacy unique id of the deletion vector, if present, or `None` if there's no DV.
   *
   * The legacy unique id differentiates DVs, even if there are multiple in the same file
   * or the DV is stored inline.
   */
  @JsonIgnore
  def getLegacyDeletionVectorUniqueId: Option[String] =
    Option(deletionVector).map(_.legacyUniqueId)

  /**
   * Return the unique id of the deletion vector, if present, or `None` if there's no DV.
   *
   * This overload allows callers to use object identity for comparisons. Prefer this
   * if possible. See document of [[DeletionVectorDescriptor.uniqueId]] for more details.
   */
  @JsonIgnore
  def getDeletionVectorUniqueId(
      tableRoot: Path,
      useObjectIdentity: Boolean): Option[String] = {
    Option(deletionVector).map(_.uniqueId(tableRoot, useObjectIdentity))
  }

  /**
   * Create a copy with the new tag. `extendedFileMetadata` is copied unchanged.
   */
  def copyWithTag(tag: String, value: String): RemoveFile = copy(
    tags = tagsOrEmpty + (tag -> value))

  /**
   * Create a copy without the tag.
   */
  def copyWithoutTag(tag: String): RemoveFile =
    copy(tags = tagsOrEmpty - tag)

  @JsonIgnore
  override def getFileSize: Long = size.getOrElse(0L)

  /** Only for testing. */
  @JsonIgnore
  private [delta] def isDVTombstone: Boolean =
    DeletionVectorDescriptor.isSparkImplDeletionVectorPath(new Path(path))

}
// scalastyle:on

/**
 * A change file containing CDC data for the Delta version it's within. Non-CDC readers should
 * ignore this, CDC readers should scan all ChangeFiles in a version rather than computing
 * changes from AddFile and RemoveFile actions.
 *
 * [[path]] is URL-encoded.
 */
@JsonIgnoreProperties(Array("stats"))
case class AddCDCFile(
    override val path: String,
    @JsonInclude(JsonInclude.Include.ALWAYS)
    partitionValues: Map[String, String],
    size: Long,
    override val tags: Map[String, String] = null,
    override val stats: String = null) extends FileAction with HasNumRecords {
  override val dataChange = false
  @JsonIgnore
  override val deletionVector: DeletionVectorDescriptor = null

  override def wrap: SingleAction = SingleAction(cdc = this)

  @JsonIgnore
  override def getFileSize: Long = size

  @JsonIgnore
  override def estLogicalFileSize: Option[Long] = None
}

case class Format(
    provider: String = "parquet",
    // If we support `options` in future, we should not store any file system options since they may
    // contain credentials.
    options: Map[String, String] = Map.empty)

/**
 * Updates the metadata of the table. Only the last update to the [[Metadata]]
 * of a table is kept. It is the responsibility of the writer to ensure that
 * any data already present in the table is still valid after any change.
 */
case class Metadata(
    id: String = java.util.UUID.randomUUID().toString,
    name: String = null,
    description: String = null,
    format: Format = Format(),
    schemaString: String = null,
    partitionColumns: Seq[String] = Nil,
    configuration: Map[String, String] = Map.empty,
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    createdTime: Option[Long] = None)
  extends Action
  with AMTCheckpointAction
  with SparkAbstractMetadata
  with StorageAbstractMetadata {

  // The `schema` and `partitionSchema` methods should be vals or lazy vals, NOT
  // defs, because parsing StructTypes from JSON is extremely expensive and has
  // caused perf. problems here in the past:

  /**
   * Compare this metadata with other.
   * Returns a set of field names that differ between the two metadata objects.
   * Returns an empty set when there are no differences.
   */
  def diffFieldNames(other: Metadata): Set[String] = {
    import scala.reflect.runtime.universe._

    // In scala 2.13, we can directly use productElementName(n: Int) along with productArity.
    val fieldNames = typeOf[Metadata].members.sorted.collect {
      case m: MethodSymbol if m.isCaseAccessor => m.name.toString
    }
    // It relies on the fact that members.sorted outputs fields in declaration order.
    fieldNames.zipWithIndex.collect {
      case (name, i) if this.productElement(i) != other.productElement(i) => name
    }.toSet
  }

  /**
   * Column mapping mode for this table
   */
  @JsonIgnore
  lazy val columnMappingMode: DeltaColumnMappingMode =
    DeltaConfigs.COLUMN_MAPPING_MODE.fromMetaData(this)

  /**
   * Column mapping max id for this table
   */
  @JsonIgnore
  lazy val columnMappingMaxId: Long =
    DeltaConfigs.COLUMN_MAPPING_MAX_ID.fromMetaData(this)

  /** Returns the schema as a [[StructType]] */
  @JsonIgnore
  lazy val schema: StructType = Option(schemaString)
    .map(DataType.fromJson(_).asInstanceOf[StructType])
    .getOrElse(StructType.apply(Nil))

  /** Returns the partitionSchema as a [[StructType]] */
  @JsonIgnore
  override lazy val partitionSchema: StructType = super.partitionSchema

  /** Partition value keys in the AddFile map. */
  @JsonIgnore
  lazy val physicalPartitionSchema: StructType =
    DeltaColumnMapping.renameColumns(partitionSchema)

  /** Columns written out to files. */
  @JsonIgnore
  lazy val dataSchema: StructType = {
    val partitions = partitionColumns.toSet
    StructType(schema.filterNot(f => partitions.contains(f.name)))
  }

  /** Partition value written out to files */
  @JsonIgnore
  lazy val physicalPartitionColumns: Seq[String] = physicalPartitionSchema.fieldNames.toSeq

  /**
   * Store non-partition columns and their corresponding [[OptimizablePartitionExpression]] which
   * can be used to create partition filters from data filters of these non-partition columns.
   */
  @JsonIgnore
  lazy val optimizablePartitionExpressions: Map[String, Seq[OptimizablePartitionExpression]] =
    GeneratedColumn.getOptimizablePartitionExpressions(schema, partitionSchema)

  /**
   * The name of commit-coordinator which arbitrates the commits to the table. This must be
   * available if this is a coordinated-commits table.
   */
  @JsonIgnore
  lazy val coordinatedCommitsCoordinatorName: Option[String] =
    DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_NAME.fromMetaData(this)

  /** The configuration to uniquely identify the commit-coordinator for coordinated-commits. */
  @JsonIgnore
  lazy val coordinatedCommitsCoordinatorConf: Map[String, String] =
    DeltaConfigs.COORDINATED_COMMITS_COORDINATOR_CONF.fromMetaData(this)

  /** The table specific configuration for coordinated-commits. */
  @JsonIgnore
  lazy val coordinatedCommitsTableConf: Map[String, String] =
    DeltaConfigs.COORDINATED_COMMITS_TABLE_CONF.fromMetaData(this)

  override def wrap: SingleAction = SingleAction(metaData = this)

  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(metaData = this)

  override def getId: String = id

  override def getName: String = name

  override def getDescription: String = description

  @JsonIgnore
  override def getProvider: String = format.provider

  @JsonIgnore
  override def getFormatOptions: java.util.Map[String, String] = format.options.asJava

  override def getSchemaString: String = schemaString

  override def getPartitionColumns: java.util.List[String] = partitionColumns.asJava

  override def getConfiguration: java.util.Map[String, String] = configuration.asJava

  override def getCreatedTime: java.lang.Long = createdTime.map(Long.box).orNull
}

/**
 * Interface for objects that represents the information for a commit. Commits can be referred to
 * using a version and timestamp. The timestamp of a commit comes from the remote storage
 * `lastModifiedTime`, and can be adjusted for clock skew. Hence we have the method `withTimestamp`.
 */
trait CommitMarker {
  /** Get the timestamp of the commit as millis after the epoch. */
  def getTimestamp: Long
  /** Return a copy object of this object with the given timestamp. */
  def withTimestamp(timestamp: Long): CommitMarker
  /** Get the version of the commit. */
  def getVersion: Long
}

/**
 * Holds provenance information about changes to the table. This [[Action]]
 * is not stored in the checkpoint and has reduced compatibility guarantees.
 * Information stored in it is best effort (i.e. can be falsified by the writer).
 *
 * @param inCommitTimestamp A monotonically increasing timestamp that represents the time since
 *                          epoch in milliseconds when the commit write was started. This should
 *                          only be set when the feature inCommitTimestamps is enabled.
 * @param isBlindAppend Whether this commit has blindly appended without caring about existing files
 * @param dataChange Whether this commit changes the data of the table logically.
 * @param engineInfo The information for the engine that makes the commit.
 *                   If a commit is made by Delta Lake 1.1.0 or above, it will be
 *                   `Apache-Spark/x.y.z Delta-Lake/x.y.z`.
 * @param lastManifestCommit Info of the last AMT manifest commit up to this version.
 */
case class CommitInfo(
    // The commit version should be left unfilled during commit(). When reading a delta file, we can
    // infer the commit version from the file name and fill in this field then.
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    version: Option[Long],
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    inCommitTimestamp: Option[Long],
    timestamp: Timestamp,
    userId: Option[String],
    userName: Option[String],
    operation: String,
    @JsonSerialize(using = classOf[JsonMapSerializer])
    @JsonDeserialize(using = classOf[JsonMapDeserializer])
    operationParameters: Map[String, String],
    job: Option[JobInfo],
    notebook: Option[NotebookInfo],
    clusterId: Option[String],
    @JsonDeserialize(contentAs = classOf[java.lang.Long])
    readVersion: Option[Long],
    isolationLevel: Option[String],
    isBlindAppend: Option[Boolean],
    dataChange: Option[Boolean],
    @JsonDeserialize(contentUsing = classOf[JsonStringMapDeserializer])
    operationMetrics: Option[Map[String, String]],
    userMetadata: Option[String],
    tags: Option[Map[String, String]],
    engineInfo: Option[String],
    txnId: Option[String],
    lastManifestCommit: Option[LastManifestCommit])
  extends Action with CommitMarker with SparkAbstractCommitInfo with StorageAbstractCommitInfo {
  override def wrap: SingleAction = SingleAction(commitInfo = this)

  override def withTimestamp(timestamp: Long): CommitInfo = {
    this.copy(timestamp = new Timestamp(timestamp))
  }

  // We need to explicitly ignore this field during serialization as Jackson
  // by default calls all public getters of an object, which would lead to
  // either an exception or the inCommitTimestamp being serialized twice.
  @JsonIgnore
  override def getCommitTimestamp: Long = {
    inCommitTimestamp.getOrElse {
      throw DeltaErrors.missingCommitTimestamp(version.map(_.toString).getOrElse("unknown"))
    }
  }

  override def getTimestamp: Long = timestamp.getTime
  @JsonIgnore
  override def getVersion: Long = version.get

  /**
   * Whether this is the CommitInfo of an AMT manifest commit whose tree describes the commit's own
   * version.
   *
   * @param commitVersion the version of the commit this CommitInfo belongs to.
   */
  @JsonIgnore
  def isAMTInlineManifestCommit(commitVersion: Long): Boolean =
    lastManifestCommit.contains(
      LastManifestCommit(version = commitVersion, contentRootVersion = commitVersion))

  /**
   * The commit-level `dataChange`, which must be present for AMT tables.
   */
  @JsonIgnore
  def getDataChangeOrThrow: Boolean =
    dataChange.getOrElse(throw new IllegalStateException(
      s"Commit ${version.map(_.toString).getOrElse("unknown")} does not have a dataChange flag " +
        "in its CommitInfo."))

}

case class JobInfo(
    jobId: String,
    jobName: String,
    jobRunId: String,
    runId: String,
    jobOwnerId: String,
    triggerType: String)

object JobInfo {
  def fromContext(context: Map[String, String]): Option[JobInfo] = {
    context.get("jobId").map { jobId =>
      JobInfo(
        jobId,
        context.get("jobName").orNull,
        context.get("multitaskParentRunId").orNull,
        context.get("runId").orNull,
        context.get("jobOwnerId").orNull,
        context.get("jobTriggerType").orNull)
    }
  }
}

case class NotebookInfo(notebookId: String)

object NotebookInfo {
  def fromContext(context: Map[String, String]): Option[NotebookInfo] = {
    context.get("notebookId").orElse(context.get("notebook_id")).map { nbId => NotebookInfo(nbId) }
  }
}

object CommitInfo {
  def empty(version: Option[Long] = None): CommitInfo = {
    CommitInfo(version, None, null, None, None, null, null, None, None,
      None, None, None, None, None, None, None, None, None, None, None)
  }

  /**
   * Derives the commit-level `dataChange` summary stored in [[CommitInfo.dataChange]] from the
   * actions of a commit: a commit changes data if and only if at least one of its file actions
   * does.
   */
  def dataChangeFromActions(actions: Iterable[Action]): Boolean = actions.exists {
    case f: FileAction => f.dataChange
    case _ => false
  }

  /**
   * Returns the commit-level `dataChange` to write to [[CommitInfo]]. AMT tables always write the
   * value. Non-AMT tables write it only while the kill switch is enabled.
   */
  private[delta] def dataChangeForCommitInfo(
      dataChange: Boolean,
      metadata: Metadata,
      protocol: Protocol,
      spark: SparkSession): Option[Boolean] = {
    if (AMTUtils.amtEnabled(metadata, protocol, isPreviewCompatible = true) ||
        spark.conf.get(DeltaSQLConf.DELTA_COMMIT_INFO_DATA_CHANGE_WRITE_FOR_NON_AMT_ENABLED)) {
      Some(dataChange)
    } else {
      None
    }
  }

  private[delta] def dataChangeForCommitInfo(
      actions: Iterable[Action],
      metadata: Metadata,
      protocol: Protocol,
      spark: SparkSession): Option[Boolean] = {
    dataChangeForCommitInfo(dataChangeFromActions(actions), metadata, protocol, spark)
  }

  def useCommitInfoForDataChangeEnabled: Boolean =
    SQLConf.get.getConf(DeltaSQLConf.DELTA_COMMIT_INFO_DATA_CHANGE_READ_ENABLED)

  /**
   * The commit-level `dataChange` value. `None` when it has to fall back to
   * inspecting the commit's file actions itself.
   */
  def commitChangedData(commitInfo: Option[CommitInfo]): Option[Boolean] = {
    if (!useCommitInfoForDataChangeEnabled) None else commitInfo.flatMap(_.dataChange)
  }

  /**
   * A predicate telling whether a file action of the commit changes data:
   * taken from the commit-level summary when the commit records one, and from the action
   * itself otherwise.
   */
  def fileActionChangesData(commitInfo: Option[CommitInfo]): FileAction => Boolean =
    commitChangedData(commitInfo) match {
      case Some(commitChangesData) => _ => commitChangesData
      case None => _.dataChange
    }

  // scalastyle:off argcount

  def apply(
      time: Long,
      operation: String,
      inCommitTimestamp: Option[Long] = None,
      operationParameters: Map[String, String],
      commandContext: Map[String, String],
      readVersion: Option[Long],
      isolationLevel: Option[String],
      isBlindAppend: Option[Boolean],
      dataChange: Option[Boolean],
      operationMetrics: Option[Map[String, String]],
      userMetadata: Option[String],
      tags: Option[Map[String, String]],
      txnId: Option[String],
      lastManifestCommit: Option[LastManifestCommit]): CommitInfo = {
    apply(
      version = None,
      time,
      operation,
      inCommitTimestamp,
      operationParameters,
      commandContext,
      readVersion,
      isolationLevel,
      isBlindAppend,
      dataChange,
      operationMetrics,
      userMetadata,
      tags,
      txnId,
      lastManifestCommit)
  }

  def apply(
      version: Option[Long],
      time: Long,
      operation: String,
      inCommitTimestamp: Option[Long],
      operationParameters: Map[String, String],
      commandContext: Map[String, String],
      readVersion: Option[Long],
      isolationLevel: Option[String],
      isBlindAppend: Option[Boolean],
      dataChange: Option[Boolean],
      operationMetrics: Option[Map[String, String]],
      userMetadata: Option[String],
      tags: Option[Map[String, String]],
      txnId: Option[String],
      lastManifestCommit: Option[LastManifestCommit]): CommitInfo = {

    val getUserName = commandContext.get("user").flatMap {
      case "unknown" => None
      case other => Option(other)
    }

    CommitInfo(
      version,
      inCommitTimestamp,
      new Timestamp(time),
      commandContext.get("userId"),
      getUserName,
      operation,
      operationParameters,
      JobInfo.fromContext(commandContext),
      NotebookInfo.fromContext(commandContext),
      commandContext.get("clusterId"),
      readVersion,
      isolationLevel,
      isBlindAppend,
      dataChange,
      operationMetrics,
      userMetadata,
      tags,
      getEngineInfo,
      txnId,
      lastManifestCommit)
  }
  // scalastyle:on argcount

  private def getEngineInfo: Option[String] = {
    Some(s"Apache-Spark/${org.apache.spark.SPARK_VERSION} Delta-Lake/${io.delta.VERSION}")
  }

  /**
   * Returns the `inCommitTimestamp` of the given `commitInfoOpt` if it is defined.
   * Throws an exception if `commitInfoOpt` is empty or contains an empty `inCommitTimestamp`.
   */
  def getRequiredInCommitTimestamp(commitInfoOpt: Option[CommitInfo], version: String): Long = {
    val commitInfo = commitInfoOpt.getOrElse {
      throw DeltaErrors.missingCommitInfo(InCommitTimestampTableFeature.name, version)
    }
    commitInfo.inCommitTimestamp.getOrElse {
      throw DeltaErrors.missingCommitTimestamp(version)
    }
  }

  /**
   * Returns the legacy value of operation parameters after deserialization.
   * See [[CommitInfoOperationParametersOnly]] and [[JsonMapDeserializer]] for more
   * details about how operation parameter deserialization was broken before. These
   * legacy values are the same as the original broken version.
   */
  def getLegacyPostDeserializationOperationParameters(
      operationParameters: Map[String, String]): Map[String, String] = {
    // Use JsonMapSerializer to serialize the operation parameters
    val serializedOperationParameters =
      JsonUtils.toJson(CommitInfoOperationParametersOnly(operationParameters))
    // Instead of using JsonMapDeserializer,
    // we can use JsonUtils.fromJson to deserialize the operation parameters
    JsonUtils.fromJson[CommitInfoOperationParametersOnly](serializedOperationParameters)
      .operationParameters
  }

}

/** A trait to represent actions which can only be part of Checkpoint */
sealed trait CheckpointOnlyAction extends Action

/**
 * Pointer to an Iceberg v4 root manifest produced by an AMT commit.
 *
 * @param path        root manifest path, relative to the table root.
 * @param sizeInBytes size of the root manifest file in bytes.
 * @param version     table version this root reflects. Must be `<=` the enclosing
 *                    [[Checkpoint.version]]; equal in a manifest commit, and less
 *                    or equal in a standalone checkpoint (the gap is covered by
 *                    inline file actions).
 * @param tags        additional metadata about the AMT. See [[ContentRoot.Tags]] for known keys.
 */
case class ContentRoot(
    path: String,
    sizeInBytes: Long,
    version: Long,
    tags: Map[String, String] = null) extends AMTCheckpointAction {

  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(contentRoot = this)

  private def tag(key: ContentRoot.Tags.KeyType): Option[String] =
    Option(tags).flatMap(_.get(key.name))

  /** Whether this manifest tree was built incrementally, if recorded. */
  def isIncremental: Option[Boolean] = tag(ContentRoot.Tags.IS_INCREMENTAL).map(_.toBoolean)

  /** Number of leaf manifests in this tree, if recorded; `0` means a root-only tree. */
  def numLeaves: Option[Long] = tag(ContentRoot.Tags.NUM_LEAVES).map(_.toLong)

  /** Number of entries in the root manifest, if recorded. */
  def numRootEntries: Option[Long] = tag(ContentRoot.Tags.NUM_ROOT_ENTRIES).map(_.toLong)

  /** The version of the most recent full (non-incremental) manifest rewrite, if recorded. */
  def lastManifestCommitWithFullRewrite: Option[Long] =
    tag(ContentRoot.Tags.LAST_MANIFEST_COMMIT_WITH_FULL_REWRITE).map(_.toLong)

  /** Absolute [[Path]] to the root manifest, resolving `path` against `tableRoot`. */
  @JsonIgnore
  def getAbsolutePath(tableRoot: Path): Path =
    AMTUtils.absolutePathForManifestFile(tableRoot, path)

  /** The root manifest as a Hadoop [[FileStatus]] carrying its path and size. */
  @JsonIgnore
  def toFileStatus(tableRoot: Path): FileStatus = {
    new FileStatus(
      /* length = */ sizeInBytes,
      /* isdir = */ false,
      /* block_replication = */ 0,
      /* blocksize = */ 1L,
      // modificationTime is not tracked on the ContentRoot, so report 0.
      /* modification_time = */ 0L,
      getAbsolutePath(tableRoot))
  }
}

object ContentRoot {

  def apply(
      path: String,
      sizeInBytes: Long,
      version: Long,
      isIncremental: Boolean,
      lastManifestCommitWithFullRewrite: Long,
      numLeaves: Long): ContentRoot = {
    ContentRoot(
      path = path,
      sizeInBytes = sizeInBytes,
      version = version,
      tags = Map(
        Tags.IS_INCREMENTAL.name -> isIncremental.toString,
        Tags.LAST_MANIFEST_COMMIT_WITH_FULL_REWRITE.name ->
          lastManifestCommitWithFullRewrite.toString,
        Tags.NUM_LEAVES.name -> numLeaves.toString
      )
    )
  }

  def apply(
      path: String,
      sizeInBytes: Long,
      version: Long,
      isIncremental: Boolean,
      lastManifestCommitWithFullRewrite: Long,
      numLeaves: Long,
      numRootEntries: Long): ContentRoot = {
    val contentRoot = apply(
      path,
      sizeInBytes,
      version,
      isIncremental,
      lastManifestCommitWithFullRewrite,
      numLeaves)
    contentRoot.copy(tags = contentRoot.tags +
      (Tags.NUM_ROOT_ENTRIES.name -> numRootEntries.toString))
  }

  object Tags {
    sealed abstract class KeyType(val name: String)

    /** Whether the tree was built incrementally (`"true"`/`"false"`). */
    object IS_INCREMENTAL extends KeyType("isIncremental")
    /** The version of the most recent full (non-incremental) manifest rewrite. */
    object LAST_MANIFEST_COMMIT_WITH_FULL_REWRITE
      extends KeyType("lastManifestCommitWithFullRewrite")
    /** Number of leaf manifests in the tree; `0` means a root-only tree. */
    object NUM_LEAVES extends KeyType("numLeaves")
    /** Number of entries in the root manifest. */
    object NUM_ROOT_ENTRIES extends KeyType("numRootEntries")
  }
}

/**
 * Closed set of values for the `type` field on [[SidecarFile]] under `adaptiveMetadata-preview`.
 * feature. Tells a reader which slice of the checkpoint's non-content metadata a sidecar
 * carries.
 *
 * Implemented as String constants because the value flows through Spark's case-class encoder
 * (via [[SingleAction]] -> [[SidecarFile]]), and Spark cannot derive an encoder for a sealed
 * Scala ADT. Validation belongs to whichever code paths consume the field.
 */
object SidecarType {
  object Type {
    val DomainMetadata: String = "domainMetadata"
    val Txn: String = "txn"
  }

  /** All valid [[SidecarType]] values. */
  val all: Set[String] = Set(Type.DomainMetadata, Type.Txn)

  /** Returns the given name iff it is a known [[SidecarType]] value; throws otherwise. */
  def validate(name: String): String = {
    require(all.contains(name), s"Unknown sidecar type: $name")
    name
  }
}

/**
 * Top-level Delta action emitted by a commit which also writes AMT.
 * Contains the actions needed to reconstruct the table at the version recorded by
 * [[CheckpointMetadata]]: the content root, protocol, metadata, domain metadata, transaction
 * identifiers, and sidecar references. Entries can appear in any order.
 *
 * Exactly one [[CheckpointMetadata]], [[ContentRoot]], [[Protocol]], and [[Metadata]] must be
 * present. The checkpoint version may lag the enclosing commit, and the content root version
 * must be less than or equal to the checkpoint version.
 *
 * For domain metadata and transaction identifiers, the data can be carried inline, in
 * sidecars, or split across both (e.g., small changes inline with the bulk in a sidecar).
 * A given entry must not be duplicated across inline and sidecar.
 *
 * @param actions wrapped actions comprising this checkpoint.
 */
@JsonDeserialize(using = classOf[Checkpoint.Deserializer])
case class Checkpoint(
    // The AMT RFC requires a bare action array. JsonValue on the getter makes Jackson serialize
    // this array directly, without an {"actions": ...} wrapper.
    @(JsonValue @getter)
    actions: Seq[AMTCheckpointSingleAction]) extends Action {

  require(actions != null, "Checkpoint actions must not be null.")
  require(actions.forall(_ != null), "Checkpoint actions must not contain null entries.")

  @JsonIgnore
  private val unwrappedActions: Seq[AMTCheckpointAction] = actions.map(_.unwrap)

  @JsonIgnore
  val checkpointMetadata: CheckpointMetadata = getRequiredAction[CheckpointMetadata]

  /**
   * Version at which this checkpoint is valid. May belong to a previous commit (the checkpoint
   * can lag the enclosing commit).
   */
  @JsonIgnore
  def version: Long = checkpointMetadata.version

  /**
   * Pointer to the Iceberg v4 root manifest. `contentRoot.version` is the table version the tree
   * reflects.
   */
  @JsonIgnore
  val contentRoot: ContentRoot = getRequiredAction[ContentRoot]

  /** Protocol snapshot at `version`. Must be non null. */
  @JsonIgnore
  val protocol: Protocol = getRequiredAction[Protocol]

  /** Metadata snapshot at `version`. Must be non null. */
  @JsonIgnore
  val metaData: Metadata = getRequiredAction[Metadata]

  /**
   * All [[DomainMetadata]] entries carried inline. An empty list means there are no domain
   * metadata entries inline (they may still be carried via sidecars).
   */
  @JsonIgnore
  lazy val domainMetadata: Seq[DomainMetadata] = unwrappedActions.collect {
    case action: DomainMetadata => action
  }

  /**
   * Transaction identifiers carried inline. An empty list means there are no transaction
   * identifiers inline (they may still be carried via sidecars).
   */
  @JsonIgnore
  lazy val txns: Seq[SetTransaction] = unwrappedActions.collect {
    case action: SetTransaction => action
  }

  /**
   * Sidecars that carry the long tail of non-content metadata (transaction ids, domain metadata,
   * ...). Empty when all non-content metadata is inline.
   */
  @JsonIgnore
  lazy val sidecars: Seq[SidecarFile] = unwrappedActions.collect {
    case action: SidecarFile => action
  }

  // AMT checkpoint sidecars must always declare their type.
  require(sidecars.forall(_.`type`.isDefined),
    "All sidecars in a Checkpoint must have a type.")
  require(
    contentRoot.version <= version,
    s"contentRoot.version (${contentRoot.version}) must be <= checkpoint version ($version).")

  override def wrap: SingleAction = SingleAction(checkpoint = actions)

  private def getRequiredAction[T <: AMTCheckpointAction : ClassTag]: T = {
    // ClassTag makes this pattern check T's runtime class instead of its erased upper bound.
    val matchedActions = unwrappedActions.collect { case action: T => action }
    lazy val actionName = implicitly[ClassTag[T]].runtimeClass.getSimpleName
    require(matchedActions.size == 1,
      s"A Checkpoint must contain exactly one $actionName action, found ${matchedActions.size}.")
    matchedActions.head
  }
}

object Checkpoint {
  /** Builds a checkpoint from its individual fields. */
  def apply(
      version: Long,
      contentRoot: ContentRoot,
      protocol: Protocol,
      metaData: Metadata,
      domainMetadata: Seq[DomainMetadata],
      txns: Seq[SetTransaction],
      sidecars: Seq[SidecarFile]): Checkpoint = {
    val flattenedActions = Seq(CheckpointMetadata(version), contentRoot, protocol, metaData) ++
      domainMetadata ++ txns ++ sidecars
    fromActions(flattenedActions)
  }

  /** Wraps the actions comprising a checkpoint, preserving their order. */
  def fromActions(actions: Seq[AMTCheckpointAction]): Checkpoint =
    Checkpoint(actions.map(_.wrapAsAMTCheckpointSingleAction))

  /** Reads the bare action array used when a Checkpoint is serialized directly. */
  class Deserializer extends JsonDeserializer[Checkpoint] {
    override def deserialize(p: JsonParser, ctxt: DeserializationContext): Checkpoint = {
      val actions = ctxt.readValue(p, classOf[Array[AMTCheckpointSingleAction]])
      Checkpoint(actions.toSeq)
    }
  }
}

/**
 * Info of last AMT manifest commit. Persisted in every [[CommitInfo]] and [[VersionChecksum]]
 * as the source-of-truth of the last manifest commit up to the current commit version.
 *
 * @param version version of the manifest commit
 * @param contentRootVersion version of the content root recorded in the manifest commit
 */
case class LastManifestCommit(
    version: Long,
    contentRootVersion: Long)

/**
 * An [[Action]] containing the information about a sidecar file.
 *
 * @param path - sidecar path relative to `_delta_log/_sidecar` directory
 * @param sizeInBytes - size in bytes for the sidecar file
 * @param modificationTime - modification time of the sidecar file
 * @param tags - attributes of the sidecar file, defaults to null (which is semantically same as an
 *               empty Map). This is kept null to ensure that the field is not present in the
 *               generated json.
 */
case class SidecarFile(
    path: String,
    sizeInBytes: Long,
    modificationTime: Long,
    tags: Map[String, String] = null,
    // Applicable only for AMT checkpoint sidecars.
    // Sidecars corresponding to V2Checkpoints do not have concept of type.
    @JsonInclude(Include.NON_ABSENT)
    `type`: Option[String] = None)
  extends CheckpointOnlyAction with AMTCheckpointAction {

  // Either no type is supplied, or it must be one of the known [[SidecarType]] values.
  `type`.foreach(SidecarType.validate)

  override def wrap: SingleAction = SingleAction(sidecar = this)

  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(sidecar = this)

  def toFileStatus(logPath: Path): FileStatus = {
    val partFilePath = new Path(FileNames.sidecarDirPath(logPath), path)
    new FileStatus(sizeInBytes, false, 0, 0, modificationTime, partFilePath)
  }
}

object SidecarFile {
  def apply(fileStatus: SerializableFileStatus): SidecarFile = {
    SidecarFile(fileStatus.getHadoopPath.getName, fileStatus.length, fileStatus.modificationTime)
  }

  def apply(fileStatus: FileStatus): SidecarFile = {
    SidecarFile(fileStatus.getPath.getName, fileStatus.getLen, fileStatus.getModificationTime)
  }
}

/**
 * Holds information about the Delta Checkpoint. This action will only be part of checkpoints,
 * including an AMT [[Checkpoint]]
 *
 * @param version version of the checkpoint
 * @param tags    attributes of the checkpoint, defaults to null (which is semantically same as an
 *                empty Map). This is kept null to ensure that the field is not present in the
 *                generated json.
 */
case class CheckpointMetadata(
    version: Long,
    tags: Map[String, String] = null)
  extends CheckpointOnlyAction with AMTCheckpointAction {

  override def wrap: SingleAction = SingleAction(checkpointMetadata = this)

  override def wrapAsAMTCheckpointSingleAction: AMTCheckpointSingleAction =
    AMTCheckpointSingleAction(checkpointMetadata = this)

  import CheckpointMetadata.Tags

  /** Number of actions in the [[SidecarFile]]s */
  @JsonIgnore
  def sidecarNumActions: Option[Long] =
    Action.getDeserializedValueForTag[Long](tags, Tags.SIDECAR_NUM_ACTIONS.name)

  /** Size in bytes across all part files */
  @JsonIgnore
  def sidecarSizeInBytes: Option[Long] =
    Action.getDeserializedValueForTag[Long](tags, Tags.SIDECAR_SIZE_IN_BYTES.name)

  /** Number of add file actions in the underlying checkpoint */
  @JsonIgnore
  def numOfAddFiles: Option[Long] =
    Action.getDeserializedValueForTag[Long](tags, Tags.NUM_OF_ADD_FILES.name)

  /** Schema of the [[SidecarFile]]s stored in the checkpoint */
  @JsonIgnore
  def sidecarFileSchema: Option[StructType] = {
    Option(tags)
      .flatMap(_.get(Tags.SIDECAR_FILE_SCHEMA.name))
      .map(DataType.fromJson(_).asInstanceOf[StructType])
  }
}

object CheckpointMetadata {

  def apply(
      version: Long,
      sidecarNumActions: Long,
      sidecarSizeInBytes: Long,
      numOfAddFiles: Long,
      sidecarFileSchemaOpt: Option[StructType]): CheckpointMetadata = {
    val tagMapWithSchema = sidecarFileSchemaOpt.map(Tags.SIDECAR_FILE_SCHEMA.name -> _.json)
    CheckpointMetadata(
      version = version,
      tags = Map(
        Tags.SIDECAR_NUM_ACTIONS.name -> sidecarNumActions.toString,
        Tags.SIDECAR_SIZE_IN_BYTES.name -> sidecarSizeInBytes.toString,
        Tags.NUM_OF_ADD_FILES.name -> numOfAddFiles.toString
      ) ++ tagMapWithSchema
    )
  }

  object Tags {
    sealed abstract class KeyType(val name: String)

    object SIDECAR_NUM_ACTIONS extends KeyType("sidecarNumActions")
    object SIDECAR_SIZE_IN_BYTES extends KeyType("sidecarSizeInBytes")
    object NUM_OF_ADD_FILES extends KeyType("numOfAddFiles")
    object SIDECAR_FILE_SCHEMA extends KeyType("sidecarFileSchema")
  }
}

/** A serialization helper to create a common action envelope. */
case class SingleAction(
    txn: SetTransaction = null,
    add: AddFile = null,
    remove: RemoveFile = null,
    metaData: Metadata = null,
    protocol: Protocol = null,
    cdc: AddCDCFile = null,
    checkpointMetadata: CheckpointMetadata = null,
    sidecar: SidecarFile = null,
    domainMetadata: DomainMetadata = null,
    commitInfo: CommitInfo = null,
    // Use a Seq so Spark infers the action array required by the AMT RFC. Spark ignores JsonValue;
    // using Checkpoint here would infer a struct with an extra "actions" field.
    checkpoint: Seq[AMTCheckpointSingleAction] = null) {

  def unwrap: Action = {
    if (add != null) {
      add
    } else if (remove != null) {
      remove
    } else if (metaData != null) {
      metaData
    } else if (txn != null) {
      txn
    } else if (protocol != null) {
      protocol
    } else if (cdc != null) {
      cdc
    } else if (sidecar != null) {
      sidecar
    } else if (checkpointMetadata != null) {
      checkpointMetadata
    } else if (domainMetadata != null) {
      domainMetadata
    } else if (commitInfo != null) {
      commitInfo
    } else if (checkpoint != null) {
      Checkpoint(checkpoint)
    } else {
      null
    }
  }
}

object SingleAction extends Logging {
  implicit def encoder: Encoder[SingleAction] =
    org.apache.spark.sql.delta.implicits.singleActionEncoder

  implicit def addFileEncoder: Encoder[AddFile] =
    org.apache.spark.sql.delta.implicits.addFileEncoder

  lazy val nullLitForRemoveFile: Column =
    Column(Literal(null, ScalaReflection.schemaFor[RemoveFile].dataType))

  lazy val nullLitForAddCDCFile: Column =
    Column(Literal(null, ScalaReflection.schemaFor[AddCDCFile].dataType))

  lazy val nullLitForMetadataAction: Column =
    Column(Literal(null, ScalaReflection.schemaFor[Metadata].dataType))
}

/** A serialization helper for a single action within an AMT [[Checkpoint]]. */
case class AMTCheckpointSingleAction(
    checkpointMetadata: CheckpointMetadata = null,
    contentRoot: ContentRoot = null,
    protocol: Protocol = null,
    metaData: Metadata = null,
    domainMetadata: DomainMetadata = null,
    txn: SetTransaction = null,
    sidecar: SidecarFile = null) {

  /** Returns the enclosed action, or null when no recognized action is present. */
  def unwrap: AMTCheckpointAction = {
    if (checkpointMetadata != null) {
      checkpointMetadata
    } else if (contentRoot != null) {
      contentRoot
    } else if (protocol != null) {
      protocol
    } else if (metaData != null) {
      metaData
    } else if (domainMetadata != null) {
      domainMetadata
    } else if (txn != null) {
      txn
    } else if (sidecar != null) {
      sidecar
    } else {
      null
    }
  }
}

/** Serializes Maps containing JSON strings without extra escaping. */
class JsonMapSerializer extends JsonSerializer[Map[String, String]] {
  def serialize(
      parameters: Map[String, String],
      jgen: JsonGenerator,
      provider: SerializerProvider): Unit = {
    jgen.writeStartObject()
    parameters.foreach { case (key, value) =>
      if (value == null) {
        jgen.writeNullField(key)
      } else {
        jgen.writeFieldName(key)
        // Write value as raw data, since it's already JSON text
        jgen.writeRawValue(value)
      }
    }
    jgen.writeEndObject()
  }
}

/**
 * This is effectively performs an inverse of [[JsonMapSerializer]].
 *
 * The in-memory representation of operation params of any Delta Operation can be
 * a combination of json encoded strings, simple strings, or primitives single-encoded
 * as strings. i.e. the values can be any of "abc", "123", "true", "1.0", "\"true\"",
 * "\"1.0\"" or more complex json encoded strings.
 * Due to how [[JsonMapSerializer]] strips one level of encoding for these values
 * during serialization, these can end up being written out in this form:
 * "123" -> 123
 * "true" -> true
 * "1.0" -> 1.0
 * "\"true\"" -> "true"
 * "\"1.0\"" -> "1.0"
 * Since operationParameters is a Map[String, String], during the deserialization phase, the
 * deserializer intelligently converts primitive types from above to simple strings.
 * i.e.
 * "123" -> 123 -> "123"
 * "true" -> true -> "true"
 * "1.0" -> 1.0 -> "1.0"
 * "\"true\"" -> "true" -> "true"
 * "\"1.0\"" -> "1.0" -> "1.0"
 * Since we stripped one level of encoding during serialization, we need to add it back to
 * get closer to the original in-memory representation.
 * i.e.
 * "123" -> 123 -> "123" -> "\"123\""
 * "true" -> true -> "true" -> "\"true\""
 * "1.0" -> 1.0 -> "1.0" -> "\"1.0\""
 * "\"true\"" -> "true" -> "true" -> "\"true\""
 * "\"1.0\"" -> "1.0" -> "1.0" -> "\"1.0\""
 * Note how values that were single-encoded as strings originally are now double-encoded as
 * strings.
 * (i.e. "true" -> true -> "true" -> "\"true\""). This is because the deserializer converted
 * the primitive values to strings as well as retained simple strings as strings. In this process,
 * we lost some information about the original values. To fix this, we first deserialize the
 * values as a java.util.HashMap[String, Any] i.e.:
 * "123" -> 123 -> 123 (type: Integer)
 * "true" -> true -> true (type: Boolean)
 * "1.0" -> 1.0 -> 1.0 (type: Double)
 * "\"true\"" -> "true" -> "true" (type: String)
 * "\"1.0\"" -> "1.0" -> "1.0" (type: String)
 * and then JsonEncode them once to get the original in-memory representation. i.e.
 * "123" -> 123 -> 123 -> "123"
 * "true" -> true -> true -> "true"
 * "1.0" -> 1.0 -> 1.0 -> "1.0"
 * "\"true\"" -> "true" -> "true" -> "\"true\""
 * "\"1.0\"" -> "1.0" -> "1.0" -> "\"1.0\""
 */
class JsonMapDeserializer extends JsonDeserializer[Map[String, String]] {
  def deserialize(jp: JsonParser, ctxt: DeserializationContext): Map[String, String] = {
    // First read the map as a Map[String, Any]. Then use JsonUtils.toJson to convert
    // the values to JSON strings.
    val map = ctxt.readValue(jp, classOf[Map[String, Any]])
    map.mapValues(JsonUtils.toJson(_)).toMap
  }
}

/**
 * Reads a JSON object into a Map[String, String] when its values are not all strings.
 *
 * The protocol lets writers store any valid JSON in commitInfo, and other writers such as
 * delta-rs store numbers, booleans and nested objects in operationMetrics. String values are
 * kept as they are, null stays null, and any other value is kept as its JSON text, for example
 * 2 -> "2", true -> "true" and {"min":1} -> "{\"min\":1}".
 */
class JsonStringMapDeserializer extends JsonDeserializer[Map[String, String]] {
  def deserialize(jp: JsonParser, ctxt: DeserializationContext): Map[String, String] = {
    val node = ctxt.readTree(jp)
    if (!node.isObject) {
      return ctxt.handleUnexpectedToken(classOf[Map[String, String]], jp)
        .asInstanceOf[Map[String, String]]
    }
    val result = Map.newBuilder[String, String]
    val fields = node.fields()
    while (fields.hasNext) {
      val entry = fields.next()
      val value = entry.getValue
      val str = if (value.isNull) null else if (value.isTextual) value.asText else value.toString
      result += entry.getKey -> str
    }
    result.result()
  }
}

/**
 * This class is only used by [[CommitInfo.getLegacyPostDeserializationOperationParameters]]
 * to regenerate legacy operation parameters.
 * The legacy deserialization of operationParameters goes as follows.
 *   - The in-memory representation of a Delta operation's parameters was a (String -> Any) map.
 *   - When setting the operation parameters in a [[CommitInfo]], the map is transformed into
 *     (String -> JsonEncodedString(Any)).
 *   - A [[CommitInfo]] is serialized with a `JsonMapSerializer`, which wrote the values as raw
 *     strings.
 *   - However, the deserialization process used a default deserializer that was not an inverse of
 *     JsonMapSerializer. The default deserializer automatically decoded JSON strings into their
 *     inferred types, and then cast the values to strings. This meant the output of the
 *     deserialization process was a (String -> String(Any)).
 *   - Note that String() and JsonEncodedString() are not the same. For example, if the original
 *     value was a string "abc", then String("abc") is still "abc", but JsonEncodedString("abc") is
 *     "\"abc\"". In the new deserializer, we have changed it so that the deserialization process to
 *     recover the input of the serialization process, i.e. (String -> JsonEncodedString(Any)).
 */
case class CommitInfoOperationParametersOnly(
  @JsonSerialize(using = classOf[JsonMapSerializer])
  operationParameters: Map[String, String]
)
