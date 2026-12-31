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

package org.apache.spark.sql.delta.sources

import java.io.FileNotFoundException

import scala.util.{Failure, Success, Try}
import scala.util.matching.Regex

import org.apache.spark.sql.delta.{DeltaColumnMapping, DeltaConfigs, DeltaErrors, DeltaOptions, DeltaSingleCommit, Snapshot, SnapshotDescriptor, TypeWidening}
import org.apache.spark.sql.delta.actions.{Action, AddFile, CommitInfo, Metadata, Protocol, RemoveFile}
import org.apache.spark.sql.delta.commands.cdc.CDCReader
import org.apache.spark.sql.delta.files.DeltaSourceSnapshot
import org.apache.spark.sql.delta.logging.DeltaLogKeys
import org.apache.spark.sql.delta.metering.DeltaLogging
import org.apache.spark.sql.delta.sources.DeltaSourceMetadataEvolutionSupport.collectMetadataActions
import org.apache.spark.sql.delta.storage.ClosableIterator
import org.apache.spark.sql.delta.storage.ClosableIterator._
import org.apache.spark.sql.util.ScalaExtensions._

import org.apache.spark.internal.MDC
import org.apache.spark.sql.SparkSession
import org.apache.spark.sql.connector.read.streaming.ReadLimit
import org.apache.spark.sql.types.StructType
import org.apache.spark.util.Utils

/**
 * Offset logic shared by the Delta streaming sources: [[DeltaSource]] (V1) and
 * `DeltaV2MicroBatchStream` (V2). Both sources mix in this trait and run the same code.
 * The trait does not extend the Spark source interfaces; each source mixes them in itself.
 * The metadata evolution logic comes from [[DeltaSourceMetadataEvolutionSupport]].
 */
trait DeltaSourceOffsetLogic extends DeltaLogging with DeltaSourceMetadataEvolutionSupport {

  // ---------------------------------------------------------------------------------------------
  // Required from the source
  // ---------------------------------------------------------------------------------------------

  protected def spark: SparkSession

  protected def options: DeltaOptions

  /**
   * The snapshot of the table when the source starts. V2 passes a snapshot with no DeltaLog, so
   * do not call `deltaLog` on it.
   */
  protected def snapshotAtSourceInit: SnapshotDescriptor

  /** The Delta log operations that the source uses to read the table. */
  protected def streamingBackend: DeltaStreamingBackend

  /**
   * The fixed source schema that later metadata must be read-compatible with, see
   * [[DeltaSource.sourceSchema]].
   */
  protected def schema: StructType

  /** Options that control how the source handles schema changes. */
  protected def schemaReadOptions: DeltaStreamUtils.SchemaReadOptions

  /** The id of the table, from [[snapshotAtSourceInit]]. */
  protected val tableId: String = snapshotAtSourceInit.metadata.id

  // The initial snapshot that `getSnapshotAt` caches, and its version. Null until the first load
  // and after `cleanUpInitialSnapshot`.
  private var initialState: DeltaSourceSnapshot = null
  private var initialStateVersion: Long = -1L

  /** The initial snapshot that [[getSnapshotAt]] holds, or null if it holds none. */
  protected def initialSnapshot: DeltaSourceSnapshot = initialState

  /**
   * Returns the files of the snapshot at `version`, with BEGIN and END markers, and the in-commit
   * timestamp of that snapshot if it has one.
   */
  protected def getSnapshotAt(version: Long): (Iterator[IndexedFile], Option[Long]) = {
    if (initialState == null || version != initialStateVersion) {
      cleanUpInitialSnapshot()
      initialState = streamingBackend.getSnapshotFiles(getSnapshotFromDeltaBackend(version))
      initialStateVersion = version

      // This handles a special case for schema tracking log when it's initialized but the initial
      // snapshot's schema has changed, suppose:
      // 1. The stream starts and looks at the initial snapshot to compute the starting offset, say
      //    at version 0 with schema <a>
      // 2. User renames a column, creates version 1 with schema <b>
      // 3. The read compatibility check fails during scanning version 1, initializes schema log
      //    using the initial snapshot's schema (<a>, because that's the safest thing to do as we
      //    have not served any data from initial snapshot yet) and exits stream.
      // 4. Stream restarts, since no starting offset was generated, it will retry loading the
      //    initial snapshot, which is now at version 1, but the tracked schema <a> is now different
      //    from the "new" initial snapshot schema! Worse, since schema tracking ignores any schema
      //    changes inside initial snapshot, we will then be reading the files using a wrong schema!
      // The below logic allows us to detect any discrepancies when reading initial snapshot using
      // a tracked schema, and reinitialize the log if needed.
      if (trackingMetadataChange &&
          initialState.snapshot.version >= readSnapshotDescriptor.version) {
        updateMetadataTrackingLogAndFailTheStreamIfNeeded(
          Some(initialState.snapshot.metadata),
          Some(initialState.snapshot.protocol),
          initialState.snapshot.version,
          // The new schema should replace the previous initialized schema for initial snapshot
          replace = true
        )
      }
    }
    val inCommitTimestampOpt =
      Option.when(
          DeltaConfigs.IN_COMMIT_TIMESTAMPS_ENABLED.fromMetaData(initialState.snapshot.metadata)) {
        initialState.snapshot.timestamp
      }
    (addBeginAndEndIndexOffsetsForVersion(version, initialState.iterator()), inCommitTimestampOpt)
  }

  /** Releases the initial snapshot that [[getSnapshotAt]] holds. */
  protected def cleanUpInitialSnapshot(): Unit = {
    if (initialState != null) {
      initialState.close(unpersistSnapshot = initialStateVersion < snapshotAtSourceInit.version)
      initialState = null
    }
  }

  /**
   * A global flag to mark whether we have done a per-stream start check for column mapping
   * schema changes (rename / drop).
   */
  @volatile protected var hasCheckedReadIncompatibleSchemaChangesOnStreamStart: Boolean = false

  /**
   * Check read-incompatible schema changes during stream (re)start so we could fail fast.
   *
   * This only needs to be called ONCE in the life cycle of a stream, either at the very first
   * latestOffset, or the very first getBatch to make sure we have detected an incompatible
   * schema change.
   * In `DeltaV2MicroBatchStream`, getBatch is planInputPartitions.
   * Typically, the verifyStreamHygiene that was called maybe good enough to detect these
   * schema changes, there may be cases that wouldn't work, e.g. consider this sequence:
   * 1. User starts a new stream @ startingVersion 1
   * 2. latestOffset is called before getBatch() because there was no previous commits so
   * getBatch won't be called as a recovery mechanism.
   * Suppose there's a single rename/drop/nullability change S during computing next offset, S
   * would look exactly the same as the latest schema so verifyStreamHygiene would not work.
   * 3. latestOffset would return this new offset cross the schema boundary.
   *
   * If a schema log is already initialized, we don't have to run the initialization nor schema
   * checks any more.
   *
   * @param batchStartVersion Start version we want to verify read compatibility against
   * @param batchEndVersionOpt Optionally, if we are checking against an existing constructed batch
   *                           during streaming initialization, we would also like to verify all
   *                           schema changes in between as well before we can lazily initialize the
   *                           schema log if needed.
   */
  protected def checkReadIncompatibleSchemaChangeOnStreamStartOnce(
      batchStartVersion: Long,
      batchEndVersionOpt: Option[Long]): Unit = {
    if (trackingMetadataChange) return
    if (hasCheckedReadIncompatibleSchemaChangesOnStreamStart) return

    lazy val (startVersionSnapshotOpt, errOpt) =
      Try(streamingBackend.getSnapshotAt(batchStartVersion)) match {
        case Success(snapshot) => (Some(snapshot), None)
        case Failure(exception) => (None, Some(exception))
      }

    // Cannot perfectly verify column mapping schema changes if we cannot compute a start snapshot.
    if (!schemaReadOptions.allowUnsafeStreamingReadOnColumnMappingSchemaChanges &&
        schemaReadOptions.isStreamingFromColumnMappingTable && errOpt.isDefined) {
      throw DeltaErrors.failedToGetSnapshotDuringColumnMappingStreamingReadCheck(errOpt.get)
    }

    // Perform schema check if we need to, considering all escape flags.
    if (!schemaReadOptions.allowUnsafeStreamingReadOnColumnMappingSchemaChanges ||
        schemaReadOptions.typeWideningEnabled ||
        !schemaReadOptions.
            forceEnableStreamingReadOnReadIncompatibleSchemaChangesDuringStreamStart) {
      startVersionSnapshotOpt.foreach { snapshot =>
        checkReadIncompatibleSchemaChanges(
          snapshot.metadata,
          snapshot.version,
          batchStartVersion,
          batchEndVersionOpt,
          validatedDuringStreamStart = true
        )
        // If end version is defined (i.e. we have a pending batch), let's also eagerly check all
        // intermediate schema changes against the stream read schema to capture corners cases such
        // as rename and rename back.
        for {
          endVersion <- batchEndVersionOpt
          (version, metadata) <- collectMetadataActions(
            streamingBackend, batchStartVersion, Some(endVersion))
        } {
          checkReadIncompatibleSchemaChanges(
            metadata,
            version,
            batchStartVersion,
            Some(endVersion),
            validatedDuringStreamStart = true)
        }
      }
    }

    // Mark as checked
    hasCheckedReadIncompatibleSchemaChangesOnStreamStart = true
  }

  /**
   * Returns the file changes after (`fromVersion`, `fromIndex`), cut by the admission `limits` and
   * stopped at a schema change barrier, see [[DeltaSourceBase.getFileChangesWithRateLimit]].
   */
  protected def getFileChangesWithRateLimit(
      fromVersion: Long,
      fromIndex: Long,
      isInitialSnapshot: Boolean,
      limits: Option[DeltaSource.AdmissionLimits]
  ): ClosableIterator[IndexedFile]

  /**
   * The version that the `startingVersion` or `startingTimestamp` option resolves to, if one is
   * set. Resolved once, so `startingVersion=latest` is the same version on each call.
   */
  protected lazy val getStartingVersion: Option[Long] = DeltaSource.getStartingVersionFromOptions(
    spark, options, streamingBackend, snapshotAtSourceInit)

  /** Whether `latestOffsetInternal` validates the end offset against the start offset. */
  protected def shouldValidateOffsets: Boolean

  /** The deprecated `ignoreFileDeletion` option, superseded by `skipChangeCommits`. */
  protected val ignoreFileDeletion: Boolean = {
    if (options.ignoreFileDeletion) {
      logConsole(DeltaErrors.ignoreStreamingUpdatesAndDeletesWarning(spark))
      recordDeltaEvent(snapshotAtSourceInit, "delta.deprecation.ignoreFileDeletion")
    }
    options.ignoreFileDeletion
  }

  /** The `skipChangeCommits` option. */
  protected val skipChangeCommits: Boolean = options.skipChangeCommits

  /** The `excludeRegex` option: the source skips the files whose path matches it. */
  protected val excludeRegex: Option[Regex] = options.excludeRegex


  // ---------------------------------------------------------------------------------------------
  // Metadata tracking
  // ---------------------------------------------------------------------------------------------

  /**
   * The snapshot that the source reads with, using the tracked metadata when available.
   */
  protected final val readSnapshotDescriptor: SnapshotDescriptor =
    persistedMetadataAtSourceInit
      .map(DeltaSourceMetadataEvolutionSupport.buildReadSnapshotDescriptor(
        snapshotAtSourceInit, _))
      .getOrElse(snapshotAtSourceInit)

  /** The protocol that the source reads with. */
  protected val readProtocolAtSourceInit: Protocol = readSnapshotDescriptor.protocol

  /**
   * Returns the snapshot at `version` from [[streamingBackend]]. A missing log file fails with
   * `DELTA_LOG_FILE_NOT_FOUND_FOR_STREAMING_SOURCE`.
   */
  protected def getSnapshotFromDeltaBackend(version: Long): Snapshot = {
    try {
      streamingBackend.getSnapshotAt(version)
    } catch {
      case e: FileNotFoundException =>
        throw DeltaErrors.logFileNotFoundExceptionForStreamingSource(e)
    }
  }

  /**
   * Validates the schema over the planned batch range, and initializes an empty schema log from it.
   * Safe to call for every batch: it does nothing after the first call that succeeds.
   *
   * @param startVersion Start version of the pending batch range
   * @param endOffset End offset for the pending batch range. end offset >= start offset
   */
  protected def validateAndInitMetadataLogForPlannedBatchesDuringStreamStart(
      startVersion: Long,
      endOffset: DeltaSourceOffset): Unit = {
    // We don't have to include the end reservoir version when the end offset is a base index, i.e.
    // no data commit has been marked within a constructed batch, we can simply ignore end offset
    // version. This can help us avoid overblocking a potential ending offset right at a schema
    // change.
    val endVersionForMetadataLogInit = if (endOffset.index == DeltaSourceOffset.BASE_INDEX) {
      endOffset.reservoirVersion - 1
    } else {
      endOffset.reservoirVersion
    }
    // For eager initialization, we initialize the log right now.
    if (readyToInitializeMetadataTrackingEagerly) {
      initializeMetadataTrackingAndExitStream(startVersion, Some(endVersionForMetadataLogInit))
    }

    // Check for column mapping + streaming incompatible schema changes
    // A fresh stream that reads the initial snapshot starts at the version of
    // `snapshotAtSourceInit`, so this check finds no change. A batch replayed after a restart can
    // start at an older version, so the check can fail.
    // This method would also handle read-compatibility checks against the pending batch(es)
    // as well as lazy metadata log initialization.
    checkReadIncompatibleSchemaChangeOnStreamStartOnce(
      startVersion,
      Some(endVersionForMetadataLogInit)
    )
  }

  /**
   * Restores the schema tracking state at `committedSchemaVersion`, the schema version the stream
   * continues from, and checks for read-incompatible schema changes at that version.
   */
  protected def restoreSchemaTrackingAtCommittedVersion(committedSchemaVersion: Long): Unit = {
    if (readyToInitializeMetadataTrackingEagerly) {
      initializeMetadataTrackingAndExitStream(committedSchemaVersion)
    }
    checkReadIncompatibleSchemaChangeOnStreamStartOnce(
      committedSchemaVersion, batchEndVersionOpt = None)
  }


  // ---------------------------------------------------------------------------------------------
  // Schema checks
  // ---------------------------------------------------------------------------------------------

  /**
   * Checks for non-additive schema changes (column renames, drops, type widening) and blocks
   * the stream by throwing an exception if detected.
   *
   * Blocks when type widening tracking is enabled and widening changes exist, or when column
   * mapping changes (rename/drop) are detected, unless `allowUnsafeStreamingReadOnColumnMapping
   * SchemaChanges` is enabled. Upon blocking, the error requests the user to provide a schema
   * tracking location to enable schema tracking. On restart, users must acknowledge changes via
   * reader options or SQL confs.
   * See [[DeltaSourceMetadataEvolutionSupport.validateIfSchemaChangeCanBeUnblocked]].
   *
   * Note: Should not be called when schema tracking is active (trackingMetadataChange = true).
   *
   * @param oldMetadata Previous metadata (typically from stream initialization)
   * @param newMetadata New metadata with potential schema changes
   * @param validatedDuringStreamStart Whether validating during stream start vs. execution,
   *                                   which affects the error message.
   * @throws DeltaAnalysisException if non-additive schema changes require blocking
   */
  protected def checkNonAdditiveSchemaChanges(
      oldMetadata: Metadata,
      newMetadata: Metadata,
      validatedDuringStreamStart: Boolean): Unit = {
    val shouldTrackSchema: Boolean =
      if (schemaReadOptions.typeWideningEnabled &&
          schemaReadOptions.enableSchemaTrackingForTypeWidening &&
        TypeWidening.containsWideningTypeChanges(oldMetadata.schema, newMetadata.schema)) {
        // If schema tracking is enabled for type widening, we will detect widening type changes and
        // block the stream until the user sets `allowSourceColumnTypeChange` - similar to handling
        // DROP/RENAME for column mapping.
        true
      } else if (schemaReadOptions.allowUnsafeStreamingReadOnColumnMappingSchemaChanges) {
        false
      } else {
        // Column mapping schema changes
        assert(!trackingMetadataChange, "should not check schema change while tracking it")
        !DeltaColumnMapping.hasNoColumnMappingSchemaChanges(newMetadata, oldMetadata,
          schemaReadOptions.allowUnsafeStreamingReadOnPartitionColumnChanges)
      }

    if (shouldTrackSchema) {
      throw DeltaErrors.blockStreamingReadsWithIncompatibleNonAdditiveSchemaChanges(
        spark,
        oldMetadata.schema,
        newMetadata.schema,
        detectedDuringStreaming = !validatedDuringStreamStart)
    }
  }

  /**
   * Narrow waist to verify a metadata action for read-incompatible schema changes, specifically:
   * 1. Any column mapping related schema changes (rename / drop) columns
   * 2. Standard read-compatibility changes including:
   *    a) No missing columns
   *    b) No data type changes
   *    c) No read-incompatible nullability changes
   * If the check fails, we throw an exception to exit the stream.
   * If lazy log initialization is required, we also run a one time scan to safely initialize the
   * metadata tracking log upon any non-additive schema change failures.
   * @param metadata Metadata that contains a potential schema change
   * @param version Version for the metadata action
   * @param validatedDuringStreamStart Whether this check is being done during stream start.
   */
  protected def checkReadIncompatibleSchemaChanges(
      metadata: Metadata,
      version: Long,
      batchStartVersion: Long,
      batchEndVersionOpt: Option[Long] = None,
      validatedDuringStreamStart: Boolean = false): Unit = {
    logInfo(log"checking read incompatibility with schema at version " +
      log"${MDC(DeltaLogKeys.VERSION, version)}, inside batch[" +
      log"${MDC(DeltaLogKeys.START_VERSION, batchStartVersion)}, " +
      log"${MDC(DeltaLogKeys.END_VERSION, batchEndVersionOpt.getOrElse("latest"))}]")

    val (newMetadata, oldMetadata) = if (version < snapshotAtSourceInit.version) {
      (snapshotAtSourceInit.metadata, metadata)
    } else {
      (metadata, snapshotAtSourceInit.metadata)
    }

    // Table ID has changed during streaming
    if (newMetadata.id != oldMetadata.id) {
      throw DeltaErrors.differentDeltaTableReadByStreamingSource(
        newTableId = newMetadata.id, oldTableId = oldMetadata.id)
    }

    checkNonAdditiveSchemaChanges(oldMetadata, newMetadata, validatedDuringStreamStart)

    // Other standard read compatibility changes
    if (!validatedDuringStreamStart ||
        !schemaReadOptions.
            forceEnableStreamingReadOnReadIncompatibleSchemaChangesDuringStreamStart) {

      val schemaChange = if (options.readChangeFeed) {
        CDCReader.cdcReadSchema(metadata.schema)
      } else {
        metadata.schema
      }

      // There is a schema change. All of files after this commit will use `schemaChange`. Hence, we
      // check whether we can use `schema` (the fixed source schema we use in the same run of the
      // query) to read these new files safely.
      val backfilling = version < snapshotAtSourceInit.version
      // Partition column change will be ignored if user enable the unsafe flag
      val newPartitionColumns =
        if (schemaReadOptions.allowUnsafeStreamingReadOnPartitionColumnChanges) Seq.empty
        else newMetadata.partitionColumns
      val oldPartitionColumns =
        if (schemaReadOptions.allowUnsafeStreamingReadOnPartitionColumnChanges) Seq.empty
        else oldMetadata.partitionColumns

      val checkResult = DeltaStreamUtils.checkSchemaChangesWhenNoSchemaTracking(
        schemaChange, schema,
        newPartitionColumns, oldPartitionColumns,
        backfilling,
        schemaReadOptions)

      if (!DeltaStreamUtils.SchemaCompatibilityResult.isCompatible(checkResult)) {
        val isRetryable =
          DeltaStreamUtils.SchemaCompatibilityResult.isRetryableIncompatible(checkResult)
        recordDeltaEvent(
          snapshotAtSourceInit,
          "delta.streaming.source.schemaChanged",
          data = Map(
            "currentVersion" -> snapshotAtSourceInit.version,
            "newVersion" -> version,
            "retryable" -> isRetryable,
            "backfilling" -> backfilling,
            "readChangeDataFeed" -> options.readChangeFeed,
            "typeWideningEnabled" -> schemaReadOptions.typeWideningEnabled,
            "enableSchemaTrackingForTypeWidening" ->
                schemaReadOptions.enableSchemaTrackingForTypeWidening,
            "containsWideningTypeChanges" ->
              TypeWidening.containsWideningTypeChanges(schema, schemaChange)
          )
        )

        throw DeltaErrors.schemaChangedException(
          schema,
          schemaChange,
          retryable = isRetryable,
          Some(version),
          includeStartingVersionOrTimestampMessage = options.containsStartingVersionOrTimestamp)
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Commit validation
  // ---------------------------------------------------------------------------------------------

  /**
   * Check stream for violating any constraints.
   *
   * If verifyMetadataAction = true, we will break the stream when we detect any read-incompatible
   * metadata changes.
   *
   * @return (true if commit should be skipped, a metadata action if found)
   */
  protected def validateCommitAndDecideSkipping(
      actions: Iterator[Action],
      version: Long,
      batchStartVersion: Long,
      batchEndOffsetOpt: Option[DeltaSourceOffset] = None,
      verifyMetadataAction: Boolean = true
  ): (Boolean, Option[Metadata], Option[Protocol]) = {
    // If the batch end is at the beginning of this exact version, then we actually stop reading
    // just _before_ this version. So then we can ignore the version contents entirely.
    if (batchEndOffsetOpt.exists(end =>
      end.reservoirVersion == version && end.index == DeltaSourceOffset.BASE_INDEX)) {
      return (false, None, None)
    }

    /** A check on the source table that disallows changes on the source data. */
    val shouldAllowChanges = options.ignoreChanges || ignoreFileDeletion || skipChangeCommits
    /** A check on the source table that disallows commits that only include deletes to the data. */
    val shouldAllowDeletes = shouldAllowChanges || options.ignoreDeletes || ignoreFileDeletion

    var seenFileAdd = false
    var skippedCommit = false
    var metadataAction: Option[Metadata] = None
    var protocolAction: Option[Protocol] = None
    var removeFileActionPath: Option[String] = None
    var operation: Option[String] = None
    actions.foreach {
      case a: AddFile if a.dataChange =>
        seenFileAdd = true
      case r: RemoveFile if r.dataChange =>
        skippedCommit = skipChangeCommits
        if (removeFileActionPath.isEmpty) {
          removeFileActionPath = Some(r.path)
        }
      case m: Metadata =>
        if (verifyMetadataAction) {
          checkReadIncompatibleSchemaChanges(
            m, version, batchStartVersion, batchEndOffsetOpt.map(_.reservoirVersion))
        }
        assert(metadataAction.isEmpty,
          "Should not encounter two metadata actions in the same commit")
        metadataAction = Some(m)
      case protocol: Protocol =>
        streamingBackend.protocolRead(protocol, readSnapshot = readSnapshotDescriptor)
        assert(protocolAction.isEmpty,
          "Should not encounter two protocol actions in the same commit")
        protocolAction = Some(protocol)
      case commitInfo: CommitInfo =>
        operation = Some(s"${commitInfo.operation} (${commitInfo.operationParameters})")
      case _ => ()
    }
    if (removeFileActionPath.isDefined) {
      if (seenFileAdd && !shouldAllowChanges) {
        throw DeltaErrors.deltaSourceIgnoreChangesError(
          version,
          if (operation.nonEmpty) operation.get else removeFileActionPath.get,
          snapshotAtSourceInit.dataPath.toString
        )
      } else if (!seenFileAdd && !shouldAllowDeletes) {
        throw DeltaErrors.deltaSourceIgnoreDeleteError(
          version,
          removeFileActionPath.get,
          snapshotAtSourceInit.dataPath.toString
        )
      }
    }
    (skippedCommit, metadataAction, protocolAction)
  }

  // ---------------------------------------------------------------------------------------------
  // Indexed files
  // ---------------------------------------------------------------------------------------------

  /**
   * Adds dummy BEGIN_INDEX and END_INDEX IndexedFiles for @version before and after the
   * contents of the iterator. The contents of the iterator must be the IndexedFiles that correspond
   * to this version.
   */
  protected def addBeginAndEndIndexOffsetsForVersion(
      version: Long, iterator: Iterator[IndexedFile]): Iterator[IndexedFile] = {
    Iterator.single(IndexedFile(version, DeltaSourceOffset.BASE_INDEX, add = null)) ++
      iterator ++
      Iterator.single(IndexedFile(version, DeltaSourceOffset.END_INDEX, add = null))
  }

  /**
   * Filter the iterator with only add files that contain data change and get indexed files.
   * @return indexed add files
   */
  protected def filterAndGetIndexedFiles(
      iterator: Iterator[Action],
      version: Long,
      shouldSkipCommit: Boolean,
      metadataOpt: Option[Metadata],
      protocolOpt: Option[Protocol]): Iterator[IndexedFile] = {
    val filteredIterator =
      if (shouldSkipCommit) {
        Iterator.empty
      } else {
        iterator.collect { case a: AddFile if a.dataChange => a }
      }

    var index = -1L
    val indexedFiles = new Iterator[IndexedFile] {
      override def hasNext: Boolean = filteredIterator.hasNext
      override def next(): IndexedFile = {
        index += 1 // pre-increment the index (so it starts from 0)
        val add = filteredIterator.next().copy(stats = null)
        IndexedFile(version, index, add)
      }
    }
    addBeginAndEndIndexOffsetsForVersion(
      version,
      getMetadataOrProtocolChangeIndexedFileIterator(metadataOpt, protocolOpt, version) ++
        indexedFiles)
  }

  // ---------------------------------------------------------------------------------------------
  // File change boundaries
  // ---------------------------------------------------------------------------------------------

  /**
   * Keeps the files after the start offset (`fromVersion`, `fromIndex`), which is exclusive. The
   * files must be at or after `fromVersion`.
   */
  protected def filterFilesAfterStartOffset(
      iter: ClosableIterator[IndexedFile],
      fromVersion: Long,
      fromIndex: Long): ClosableIterator[IndexedFile] = {
    iter.withClose { it =>
      it.filter { file =>
        file.version > fromVersion || file.index > fromIndex
      }
    }
  }

  /**
   * Keeps the files up to the end offset of this scan, which is inclusive. When `endOffset` is
   * empty, the end offset is `lastOffsetForTriggerAvailableNow`, if it is set. The files must be
   * in (version, index) order.
   */
  protected def takeFilesUntilEndOffset(
      files: ClosableIterator[IndexedFile],
      endOffset: Option[DeltaSourceOffset]): ClosableIterator[IndexedFile] = {
    var iter = files
    // If endOffset is provided, we are getting a batch on a constructed range so we should use
    // the endOffset as the limit.
    // Otherwise, we are looking for a new offset, so we try to use the latestOffset we found for
    // Trigger.availableNow() as limit. We know endOffset <= lastOffsetForTriggerAvailableNow.
    val lastOffsetForThisScan = endOffset.orElse(lastOffsetForTriggerAvailableNow)

    lastOffsetForThisScan.foreach { bound =>
      iter = iter.withClose { it =>
        it.takeWhile { file =>
          file.version < bound.reservoirVersion ||
            (file.version == bound.reservoirVersion && file.index <= bound.index)
        }
      }
    }
    iter
  }

  // ---------------------------------------------------------------------------------------------
  // Commit loop
  // ---------------------------------------------------------------------------------------------

  /**
   * Returns matching files that were added on or after startVersion among delta logs.
   * `fromVersion` is the start version of the whole scan. If the backend's commits hold
   * resources, closing the result also closes them, see
   * [[DeltaStreamingBackend.closeCommitsWithFiles]].
   */
  protected def filterAndIndexDeltaLogs(
      startVersion: Long,
      fromVersion: Long,
      endOffset: Option[DeltaSourceOffset],
      verifyMetadataAction: Boolean
  ): ClosableIterator[IndexedFile] = {
    // TODO: handle the case when failOnDataLoss = false and we are missing change log files
    //    in that case, we need to recompute the start snapshot and evolve the schema if needed
    require(options.failOnDataLoss || !trackingMetadataChange,
      "Using schema from schema tracking log cannot tolerate missing commit files.")
    def indexCommit(commit: DeltaSingleCommit): ClosableIterator[IndexedFile] = {
      val version = commit.version
      // First pass reads the whole commit and closes the iterator.
      val iter = DeltaSource.createRewindableActionIterator(spark, commit)
      val (shouldSkipCommit, metadataOpt, protocolOpt) = iter
        .processAndClose { actionsIter =>
          validateCommitAndDecideSkipping(
            actionsIter, version,
            fromVersion, endOffset,
            verifyMetadataAction && !trackingMetadataChange
          )
        }
      // Rewind the iterator to the beginning, if the actions are cached in memory, they will
      // be reused again.
      iter.rewind()
      // Second pass reads the commit lazily.
      iter.withClose { actionsIter =>
        filterAndGetIndexedFiles(
          actionsIter, version, shouldSkipCommit, metadataOpt, protocolOpt)
      }
    }
    val commits =
      streamingBackend.getSingleCommitIterator(startVersion, options.failOnDataLoss, endOffset)
    streamingBackend.closeCommitsWithFiles(commits.flatMapWithClose(indexCommit), commits)
  }

  // ---------------------------------------------------------------------------------------------
  // File changes
  // ---------------------------------------------------------------------------------------------

  /**
   * Check that a planned batch reached its last required commit. Call this after exhausting the
   * iterator for the full batch, from the exclusive start offset through the inclusive end offset.
   * Count commit markers as well as data files, and pass startVersion - 1 for an empty iterator.
   * Within one version, a start index at or beyond the end index describes an empty range.
   */
  protected def validateTrailingCommit(
      startVersion: Long,
      startIndex: Long,
      isInitialSnapshot: Boolean,
      endOffset: DeltaSourceOffset,
      maxVersionSeen: Long): Unit = {
    // A negative end index or an empty range within a version requires no files from that version.
    val lastExpectedVersion = if (endOffset.index >= 0 &&
        (startVersion < endOffset.reservoirVersion || startIndex < endOffset.index)) {
      endOffset.reservoirVersion
    } else {
      endOffset.reservoirVersion - 1
    }
    val conf = spark.sessionState.conf
    if (maxVersionSeen < lastExpectedVersion &&
        conf.getConf(DeltaSQLConf.STREAMING_TRAILING_COMMIT_VALIDATION)) {
      recordDeltaEvent(
        snapshotAtSourceInit,
        opType = "delta.exceptions.streamingTrailingCommitMissing",
        data = Map(
          "stackTrace" -> Thread.currentThread().getStackTrace.tail.mkString("\n\t"),
          "startVersion" -> startVersion,
          "startIndex" -> startIndex,
          "isInitialSnapshot" -> isInitialSnapshot,
          "endOffsetReservoirVersion" -> endOffset.reservoirVersion,
          "endOffsetIndex" -> endOffset.index,
          "lastExpectedVersion" -> lastExpectedVersion,
          "maxVersionSeen" -> maxVersionSeen,
          "isStreamingCDC" -> options.readChangeFeed
        ))
      throw DeltaErrors.streamingTrailingCommitMissing(lastExpectedVersion, maxVersionSeen)
    }
  }

  /**
   * A planned first batch has no previous end offset. Without an explicit starting version or
   * timestamp, recover its snapshot from the planned end: the table may advance before replay.
   *
   * @param startOffset the previous batch's end, or None for the first batch
   * @return the version, exclusive file index and initial-snapshot flag for the scan
   */
  protected def extractStartingState(
      startOffset: Option[DeltaSourceOffset],
      endOffset: DeltaSourceOffset): (Long, Long, Boolean) = {
    startOffset match {
      case Some(start) => (start.reservoirVersion, start.index, start.isInitialSnapshot)
      case None =>
        val startingVersion = getStartingVersion
        (DeltaStreamUtils.resolveFirstBatchStartVersion(endOffset, startingVersion),
          DeltaSourceOffset.BASE_INDEX,
          startingVersion.isEmpty)
    }
  }

  /**
   * Get the changes starting from (startVersion, startIndex). The start point should not be
   * included in the result.
   *
   * @param endOffset If defined, do not return changes beyond this offset.
   *                  If not defined, we must be scanning the log to find the next offset.
   * @param verifyMetadataAction If true, we will break the stream when we detect any
   *                             read-incompatible metadata changes.
   */
  protected def getFileChanges(
      fromVersion: Long,
      fromIndex: Long,
      isInitialSnapshot: Boolean,
      endOffset: Option[DeltaSourceOffset] = None,
      verifyMetadataAction: Boolean = true
  ): ClosableIterator[IndexedFile] = {

    val (result, duration) = Utils.timeTakenMs {
      var iter = if (isInitialSnapshot) {
        Iterator(1, 2).flatMapWithClose { // so that the filterAndIndexDeltaLogs call is lazy
          case 1 => getSnapshotAt(fromVersion)._1.toClosable
          case 2 => filterAndIndexDeltaLogs(
            fromVersion + 1, fromVersion, endOffset, verifyMetadataAction)
        }
      } else {
        filterAndIndexDeltaLogs(fromVersion, fromVersion, endOffset, verifyMetadataAction)
      }

      iter = filterFilesAfterStartOffset(iter, fromVersion, fromIndex)

        iter = takeFilesUntilEndOffset(iter, endOffset)
      iter
    }
    logInfo(log"Getting file changes for delta_log_path=" +
      log"${MDC(DeltaLogKeys.PATH, snapshotAtSourceInit.logPath)} with " +
      log"fromVersion=${MDC(DeltaLogKeys.START_VERSION, fromVersion)}, " +
      log"fromIndex=${MDC(DeltaLogKeys.START_INDEX, fromIndex)}, " +
      log"isInitialSnapshot=${MDC(DeltaLogKeys.IS_INIT_SNAPSHOT, isInitialSnapshot)} " +
      log"took timeMs=${MDC(DeltaLogKeys.DURATION, duration)} ms")
    result
  }

  /**
   * Returns the file changes after (`fromVersion`, `fromIndex`), cut by the admission `limits`.
   * Used for a non-CDC read.
   */
  protected def getFileChangesWithAdmissionLimits(
      fromVersion: Long,
      fromIndex: Long,
      isInitialSnapshot: Boolean,
      limits: Option[DeltaSource.AdmissionLimits]
  ): ClosableIterator[IndexedFile] = {
    val changes = getFileChanges(fromVersion, fromIndex, isInitialSnapshot)

    // Take each change until we've seen the configured number of addFiles. Some changes don't
    // represent file additions; we retain them for offset tracking, but they don't count towards
    // the maxFilesPerTrigger conf.
    if (limits.isEmpty) {
      changes
    } else {
      val admissionControl = limits.get
      changes.withClose { it => it.takeWhile { admissionControl.admit(_) }
      }
    }
  }

  // ---------------------------------------------------------------------------------------------
  // Next offset
  // ---------------------------------------------------------------------------------------------

  /**
   * Returns the offset that starts from a specific delta table version. This function is
   * called when starting a new stream query.
   *
   * @param fromVersion The version of the delta table to calculate the offset from.
   * @param isInitialSnapshot Whether the delta version is for the initial snapshot or not.
   * @param limits Indicates how much data can be processed by a micro batch.
   */
  protected def getStartingOffsetFromSpecificDeltaVersion(
      fromVersion: Long,
      isInitialSnapshot: Boolean,
      limits: Option[DeltaSource.AdmissionLimits]
  ): Option[DeltaSourceOffset] = {
    // Initialize schema tracking log if possible, no-op if already initialized
    // This is one of the two places can initialize schema tracking.
    // This case specifically handles when we have a fresh stream.
    if (readyToInitializeMetadataTrackingEagerly) {
      initializeMetadataTrackingAndExitStream(fromVersion)
    }

    val changes = getFileChangesWithRateLimit(
      fromVersion,
      fromIndex = DeltaSourceOffset.BASE_INDEX,
      isInitialSnapshot = isInitialSnapshot,
      limits
    )

    val lastFileChange = DeltaSource.iteratorLast(changes)

    if (lastFileChange.isEmpty) {
      None
    } else {
      // Block latestOffset() from generating an invalid offset by proactively verifying
      // incompatible schema changes under column mapping. See more details in the method doc.
      checkReadIncompatibleSchemaChangeOnStreamStartOnce(fromVersion, batchEndVersionOpt = None)
      Some(DeltaSource.buildOffsetFromIndexedFile(
        tableId,
        lastFileChange.get.version,
        lastFileChange.get.index,
        fromVersion,
        isInitialSnapshot))
    }
  }

  /**
   * Return the next offset when previous offset exists.
   *
   * On a restart, each source does its own setup before it calls this: it initializes the metadata
   * tracking log and checks the read schema when needed (V1 in the recovery `getBatch`, V2 with
   * `restoreSchemaTrackingAtCommittedVersion` before its first next offset). The schema check in
   * this method covers only the version of `previousOffset`, so it does not replace that setup.
   */
  protected def getNextOffsetFromPreviousOffset(
      previousOffset: DeltaSourceOffset,
      limits: Option[DeltaSource.AdmissionLimits]): Option[DeltaSourceOffset] = {
    if (trackingMetadataChange) {
      getNextOffsetFromPreviousOffsetIfPendingSchemaChange(previousOffset) match {
        case None =>
        case updatedPreviousOffsetOpt =>
          // Stop generating new offset if there were pending schema changes
          return updatedPreviousOffsetOpt
      }
    }

    val changes = getFileChangesWithRateLimit(
      previousOffset.reservoirVersion,
      previousOffset.index,
      previousOffset.isInitialSnapshot,
      limits)

    val lastFileChange = DeltaSource.iteratorLast(changes)

    if (lastFileChange.isEmpty) {
      Some(previousOffset)
    } else {
      // Similarly, block latestOffset() from generating an invalid offset by proactively
      // verifying incompatible schema changes under column mapping. See more details in the
      // method scala doc.
      checkReadIncompatibleSchemaChangeOnStreamStartOnce(
        previousOffset.reservoirVersion, batchEndVersionOpt = None)
      Some(DeltaSource.buildOffsetFromIndexedFile(
        tableId,
        lastFileChange.get.version,
        lastFileChange.get.index,
        previousOffset.reservoirVersion,
        previousOffset.isInitialSnapshot))
    }
  }

  /** Returns the latest offset after `startOffset`, or the starting offset if it is None. */
  protected def latestOffsetInternal(
    startOffset: Option[DeltaSourceOffset], limit: ReadLimit): Option[DeltaSourceOffset] = {
    val limits = DeltaSource.AdmissionLimits(options, limit)

    val endOffset = startOffset.map(getNextOffsetFromPreviousOffset(_, limits))
      .getOrElse(getStartingOffset(limits))

    val startVersion = startOffset.map(_.reservoirVersion).getOrElse(-1L)
    val endVersion = endOffset.map(_.reservoirVersion).getOrElse(-1L)
    lazy val offsetRangeInfo = "(latestOffsetInternal)startOffset -> endOffset:" +
      s" $startOffset -> $endOffset"
    if (endVersion - startVersion > 1000L) {
      // Improve the log level if the source is processing a large batch.
      logInfo(offsetRangeInfo)
    } else {
      logDebug(offsetRangeInfo)
    }
    if (shouldValidateOffsets && startOffset.isDefined) {
      endOffset.foreach { endOffset =>
        DeltaSourceOffset.validateOffsets(startOffset.get, endOffset)
      }
    }
    endOffset
  }

  /**
   * The version from the `startingVersion` or `startingTimestamp` option, else the version of the
   * snapshot at source init, and whether the first batch reads that snapshot instead of its
   * changes (true when no starting option is set).
   */
  protected def startingVersionAndIsInitialSnapshot: (Long, Boolean) = getStartingVersion match {
    case Some(v) => (v, false)
    case None => (snapshotAtSourceInit.version, true)
  }

  private def getStartingOffset(
      limits: Option[DeltaSource.AdmissionLimits]): Option[DeltaSourceOffset] = {

    val (version, isInitialSnapshot) = startingVersionAndIsInitialSnapshot
    if (version < 0) {
      return None
    }

    getStartingOffsetFromSpecificDeltaVersion(version, isInitialSnapshot, limits)
  }

  // ---------------------------------------------------------------------------------------------
  // Trigger.AvailableNow
  // ---------------------------------------------------------------------------------------------

  /**
   * When `AvailableNow` is used, this offset will be the upper bound where this run of the query
   * will process up. We may run multiple micro batches, but the query will stop itself when it
   * reaches this offset.
   */
  protected var lastOffsetForTriggerAvailableNow: Option[DeltaSourceOffset] = None

  private var isLastOffsetForTriggerAvailableNowInitialized = false

  private var isTriggerAvailableNow = false

  /** Implements `SupportsTriggerAvailableNow.prepareForTriggerAvailableNow` for both sources. */
  def prepareForTriggerAvailableNow(): Unit = {
    logInfo(log"The streaming query reports to use Trigger.AvailableNow.")
    isTriggerAvailableNow = true
  }

  /**
   * initialize the internal states for AvailableNow if this method is called first time after
   * `prepareForTriggerAvailableNow`.
   */
  protected def initForTriggerAvailableNowIfNeeded(
    startOffsetOpt: Option[DeltaSourceOffset]): Unit = {
    if (isTriggerAvailableNow && !isLastOffsetForTriggerAvailableNowInitialized) {
      isLastOffsetForTriggerAvailableNowInitialized = true
      initLastOffsetForTriggerAvailableNow(startOffsetOpt)
    }
  }

  // TODO(#6817): Explore unifying TAN offset computation into latestOffsetInternal.
  // Blocked: latestOffset per-batch shares the same conditions but must NOT bypass rate limiting.
  protected def initLastOffsetForTriggerAvailableNow(
    startOffsetOpt: Option[DeltaSourceOffset]): Unit = {
    val offset = latestOffsetInternal(startOffsetOpt, ReadLimit.allAvailable())
    lastOffsetForTriggerAvailableNow = offset
    lastOffsetForTriggerAvailableNow.foreach { lastOffset =>

    logInfo(log"lastOffset for Trigger.AvailableNow has set to " +
      log"${MDC(DeltaLogKeys.OFFSET, lastOffset.json)}")
    }
  }
}
