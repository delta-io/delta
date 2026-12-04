/*
 * Copyright (2023) The Delta Lake Project Authors.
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
package io.delta.kernel.internal.checkpoints;

import static io.delta.kernel.internal.DeltaErrors.wrapEngineExceptionThrowsIO;
import static io.delta.kernel.internal.TableConfig.EXPIRED_LOG_CLEANUP_ENABLED;
import static io.delta.kernel.internal.TableConfig.LOG_RETENTION;
import static io.delta.kernel.internal.snapshot.MetadataCleanup.cleanupExpiredLogs;
import static io.delta.kernel.internal.tablefeatures.TableFeatures.CHECKPOINT_PROTECTION_W_FEATURE;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static io.delta.kernel.internal.util.Utils.singletonCloseableIterator;

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.JsonNode;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.CheckpointAlreadyExistsException;
import io.delta.kernel.exceptions.KernelEngineException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.replay.CreateCheckpointIterator;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.internal.util.*;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;
import java.io.*;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.NoSuchFileException;
import java.util.*;
import java.util.stream.Collectors;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

/** Class to load and write the {@link CheckpointMetaData} from `_last_checkpoint` file. */
public class Checkpointer {

  ////////////////////////////////
  // Static variables / methods //
  ////////////////////////////////

  private static final Logger logger = LoggerFactory.getLogger(Checkpointer.class);

  private static final int READ_LAST_CHECKPOINT_FILE_MAX_RETRIES = 3;

  /** Default number of versions searched per batch when finding a checkpoint. */
  public static final int DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE = 1000;

  /** The name of the last checkpoint file */
  public static final String LAST_CHECKPOINT_FILE_NAME = "_last_checkpoint";

  public static void checkpoint(Engine engine, Clock clock, SnapshotImpl snapshot)
      throws TableNotFoundException, IOException {
    final Path tablePath = snapshot.getDataPath();
    final Path logPath = snapshot.getLogPath();
    final long version = snapshot.getVersion();

    logger.info("{}: Starting checkpoint for version: {}", tablePath, version);

    // Check if writing to the given table protocol version/features is supported in Kernel
    TableFeatures.validateKernelCanWriteToTable(
        snapshot.getProtocol(), snapshot.getMetadata(), snapshot.getDataPath().toString());

    final Path checkpointPath = FileNames.checkpointFileSingular(logPath, version);

    long numberOfAddFiles = 0;
    try (CreateCheckpointIterator checkpointDataIter =
        snapshot.getCreateCheckpointIterator(engine)) {
      // Write the iterator actions to the checkpoint using the Parquet handler
      wrapEngineExceptionThrowsIO(
          () -> {
            engine
                .getParquetHandler()
                .writeParquetFileAtomically(checkpointPath.toString(), checkpointDataIter);

            logger.info("{}: Finished writing checkpoint file for version: {}", tablePath, version);

            return null;
          },
          "Writing checkpoint file %s",
          checkpointPath.toString());

      // Get the metadata of the checkpoint file
      numberOfAddFiles = checkpointDataIter.getNumberOfAddActions();
    } catch (FileAlreadyExistsException faee) {
      throw new CheckpointAlreadyExistsException(version);
    } catch (IOException io) {
      if (io.getCause() instanceof FileAlreadyExistsException) {
        throw new CheckpointAlreadyExistsException(version);
      }
      throw io;
    }

    final CheckpointMetaData checkpointMetaData =
        new CheckpointMetaData(version, numberOfAddFiles, Optional.empty());

    new Checkpointer(logPath).writeLastCheckpointFile(engine, checkpointMetaData);

    logger.info(
        "{}: Finished writing last checkpoint metadata file for version: {}", tablePath, version);

    final Metadata metadata = snapshot.getMetadata();
    if (shouldPerformLogCleanup(snapshot)) {
      cleanupExpiredLogs(engine, clock, tablePath, LOG_RETENTION.fromMetadata(metadata));
    } else {
      logger.info(
          "{}: Log cleanup is disabled. Skipping the deletion of expired log files", tablePath);
    }
  }

  /**
   * Only clean up expired log files when:
   *
   * <ul>
   *   <li>Snapshot was built as "latest" by intent (not time-traveled)
   *   <li>checkpointProtection feature is not enabled
   *   <li>delta.enableExpiredLogCleanup table property is set to true
   * </ul>
   */
  private static boolean shouldPerformLogCleanup(SnapshotImpl snapshot) {
    final boolean hasCheckpointProtection =
        snapshot
            .getProtocol()
            .getWriterFeatures()
            .contains(CHECKPOINT_PROTECTION_W_FEATURE.featureName());
    return snapshot.wasBuiltAsLatest()
        && EXPIRED_LOG_CLEANUP_ENABLED.fromMetadata(snapshot.getMetadata())
        && !hasCheckpointProtection;
  }

  /**
   * Given a list of checkpoint files, pick the latest complete checkpoint instance which is not
   * later than `notLaterThan`.
   */
  public static Optional<CheckpointInstance> getLatestCompleteCheckpointFromList(
      List<CheckpointInstance> instances, CheckpointInstance notLaterThan) {
    final List<CheckpointInstance> completeCheckpoints =
        instances.stream()
            .filter(c -> c.isNotLaterThan(notLaterThan))
            .collect(Collectors.groupingBy(c -> c))
            .entrySet()
            .stream()
            .filter(
                entry -> {
                  final CheckpointInstance key = entry.getKey();
                  final List<CheckpointInstance> inst = entry.getValue();

                  if (key.numParts.isPresent()) {
                    return inst.size() == entry.getKey().numParts.get();
                  } else {
                    return inst.size() == 1;
                  }
                })
            .map(Map.Entry::getKey)
            .collect(Collectors.toList());

    if (completeCheckpoints.isEmpty()) {
      return Optional.empty();
    } else {
      return Optional.of(Collections.max(completeCheckpoints));
    }
  }

  /** Find the last complete checkpoint before (strictly less than) a given version. */
  public static Optional<CheckpointInstance> findLastCompleteCheckpointBefore(
      Engine engine, Path tableLogPath, long version, int batchSize) {
    return findLastCompleteCheckpointBeforeHelper(engine, tableLogPath, version, batchSize)._1;
  }

  /**
   * Helper method for `findLastCompleteCheckpointBefore` which also return the number of files
   * searched. This helps in testing
   */
  public static Tuple2<Optional<CheckpointInstance>, Long> findLastCompleteCheckpointBeforeHelper(
      Engine engine, Path tableLogPath, long version, int batchSize) {
    checkArgument(batchSize > 0, "checkpoint search batch size must be > 0");
    CheckpointInstance upperBoundCheckpoint = new CheckpointInstance(version);
    logger.info("Try to find the last complete checkpoint before version {}", version);

    // This is a just a tracker for testing purposes
    long numberOfFilesSearched = 0;
    long currentVersion = version;

    // Multipart checkpoints can add many files per version. Start each pass at most batchSize
    // versions before currentVersion, and search earlier if no complete checkpoint is found.
    while (currentVersion >= 0) {
      long searchLowerBound = Math.max(0, currentVersion - batchSize);
      try (CloseableIterator<FileStatus> deltaLogFileIter =
          wrapEngineExceptionThrowsIO(
              () ->
                  engine
                      .getFileSystemClient()
                      .listFrom(FileNames.listingPrefix(tableLogPath, searchLowerBound)),
              "Listing from %s",
              FileNames.listingPrefix(tableLogPath, searchLowerBound))) {

        List<CheckpointInstance> checkpoints = new ArrayList<>();
        while (deltaLogFileIter.hasNext()) {
          FileStatus fileStatus = deltaLogFileIter.next();
          String fileName = new Path(fileStatus.getPath()).getName();

          long currentFileVersion;
          if (FileNames.isCommitFile(fileName)) {
            currentFileVersion = FileNames.deltaVersion(fileName);
          } else if (FileNames.isCheckpointFile(fileName)) {
            currentFileVersion = FileNames.checkpointVersion(fileName);
          } else {
            // Skip unrecognized file types (e.g. .crc files). If we assigned
            // them a version, they could prematurely trigger the break condition
            // below and cause us to miss recent checkpoints.
            numberOfFilesSearched++;
            continue;
          }

          boolean shouldContinue =
              // only consider files with version in the range and
              // before the target version
              (currentVersion == 0 || currentFileVersion <= currentVersion)
                  && currentFileVersion < version;

          if (!shouldContinue) {
            break;
          }
          if (validCheckpointFile(fileStatus)) {
            checkpoints.add(new CheckpointInstance(fileStatus.getPath()));
          }
          numberOfFilesSearched++;
        }

        Optional<CheckpointInstance> latestCheckpoint =
            getLatestCompleteCheckpointFromList(checkpoints, upperBoundCheckpoint);

        if (latestCheckpoint.isPresent()) {
          logger.info(
              "Found the last complete checkpoint before version {} at {}",
              version,
              latestCheckpoint.get());
          return new Tuple2<>(latestCheckpoint, numberOfFilesSearched);
        }
        if (searchLowerBound == 0) {
          break;
        }
        currentVersion -= batchSize;
      } catch (IOException e) {
        String msg =
            String.format(
                "Failed to list checkpoint files for version %s in %s.", version, tableLogPath);
        logger.warn(msg, e);
        return new Tuple2<>(Optional.empty(), numberOfFilesSearched);
      }
    }
    logger.info("No complete checkpoint found before version {} in {}", version, tableLogPath);
    return new Tuple2<>(Optional.empty(), numberOfFilesSearched);
  }

  private static boolean validCheckpointFile(FileStatus fileStatus) {
    return FileNames.isCheckpointFile(new Path(fileStatus.getPath()).getName())
        && fileStatus.getSize() > 0;
  }

  ////////////////////////////////
  // Member variables / methods //
  ////////////////////////////////

  /** The path to the file that holds metadata about the most recent checkpoint. */
  private final Path lastCheckpointFilePath;

  public Checkpointer(Path logPath) {
    this.lastCheckpointFilePath = new Path(logPath, LAST_CHECKPOINT_FILE_NAME);
  }

  /**
   * Returns information about the most recent checkpoint.
   *
   * @throws KernelEngineException if reading the hint fails with an I/O error after retries
   */
  public Optional<CheckpointMetaData> readLastCheckpointFile(Engine engine) {
    return loadMetadataFromFile(engine);
  }

  /** Reads {@code _last_checkpoint} as an opaque JSON blob. */
  public Optional<LastCheckpointSerialized> readLastCheckpointSerialized(Engine engine) {
    return loadSerializedFromFile(engine, 0 /* tries */);
  }

  /**
   * Reads {@code _last_checkpoint} and parses it into a fully-typed {@link LastCheckpointInfo}.
   *
   * <p>Unlike {@link #readLastCheckpointFile}, which projects only the classic columnar fields,
   * this exposes the whole on-disk pointer by parsing the raw blob as a JSON tree.
   */
  public Optional<LastCheckpointInfo> readLastCheckpointInfo(Engine engine) {
    return readLastCheckpointSerialized(engine)
        .map(serialized -> LastCheckpointInfo.fromJson(serialized.json()));
  }

  /**
   * Write the given data to last checkpoint metadata file.
   *
   * @param engine {@link Engine} instance to use for writing
   * @param checkpointMetaData Checkpoint metadata to write
   * @throws IOException For any I/O issues.
   */
  public void writeLastCheckpointFile(Engine engine, CheckpointMetaData checkpointMetaData)
      throws IOException {
    wrapEngineExceptionThrowsIO(
        () -> {
          engine
              .getJsonHandler()
              .writeJsonFileAtomically(
                  lastCheckpointFilePath.toString(),
                  singletonCloseableIterator(checkpointMetaData.toRow()),
                  true /* overwrite */);
          return null;
        },
        "Writing last checkpoint file at `%s`",
        lastCheckpointFilePath);
  }

  /** Loads the checkpoint metadata from the _last_checkpoint file. */
  private Optional<CheckpointMetaData> loadMetadataFromFile(Engine engine) {
    for (int tries = 0; tries < READ_LAST_CHECKPOINT_FILE_MAX_RETRIES; tries++) {
      logger.info(
          "Loading last checkpoint from the _last_checkpoint file. Attempt: {} / {}",
          tries + 1,
          READ_LAST_CHECKPOINT_FILE_MAX_RETRIES);

      // Use arbitrary values for size and mod time as they are not available.
      // We could list and find the values, but it is an unnecessary FS call.
      FileStatus lastCheckpointFile =
          FileStatus.of(lastCheckpointFilePath.toString(), 0 /* size */, 0 /* modTime */);

      try (CloseableIterator<ColumnarBatch> jsonIter =
          wrapEngineExceptionThrowsIO(
              () ->
                  engine
                      .getJsonHandler()
                      .readJsonFiles(
                          singletonCloseableIterator(lastCheckpointFile),
                          CheckpointMetaData.READ_SCHEMA,
                          Optional.empty()),
              "Reading the last checkpoint file as JSON")) {
        Optional<Row> checkpointRow = InternalUtils.getSingularRow(jsonIter);
        if (checkpointRow.isPresent()) {
          return Optional.of(CheckpointMetaData.fromRow(checkpointRow.get()));
        }

        // Checkpoint has no data. This is a valid case on some file systems where the
        // contents are not visible until the file stream is closed.
        // Sleep for one second and retry.
        logger.warn(
            "Last checkpoint file {} has no data. " + "Retrying after 1sec. (current attempt = {})",
            lastCheckpointFilePath,
            tries);
        try {
          Thread.sleep(1000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return Optional.empty();
        }
      } catch (IOException | RuntimeException e) {
        // KernelEngineException carries the original engine failure as its cause.
        Throwable cause = e instanceof KernelEngineException ? e.getCause() : e;
        // Lazy readers may use UncheckedIOException; the default reader's close helper uses
        // plain RuntimeException. Unwrap these only when they directly carry an IOException.
        if ((cause instanceof UncheckedIOException || cause.getClass() == RuntimeException.class)
            && cause.getCause() instanceof IOException) {
          cause = cause.getCause();
        }
        // The hint is optional. A missing file allows checkpoint discovery through log listing.
        if (cause instanceof FileNotFoundException || cause instanceof NoSuchFileException) {
          return Optional.empty();
        }
        // JsonProcessingException extends IOException, but malformed hints may be ignored.
        // After the final read attempt, propagate storage I/O failures: treating them as a
        // missing hint could trigger an unbounded listing of the transaction log.
        if (cause instanceof IOException && !(cause instanceof JsonProcessingException)) {
          boolean shouldFail = tries + 1 == READ_LAST_CHECKPOINT_FILE_MAX_RETRIES;
          if (!shouldFail) {
            // Overwriting the hint may expose partial data or a stale filesystem checksum.
            // Give the writer time to finish before the next read attempt.
            try {
              Thread.sleep(100);
            } catch (InterruptedException interrupted) {
              Thread.currentThread().interrupt();
              shouldFail = true;
            }
          }
          if (shouldFail) {
            // Avoid double-wrapping engine errors and retain the original exception chain.
            if (e instanceof KernelEngineException) {
              throw (KernelEngineException) e;
            }
            throw new KernelEngineException(
                String.format("read checkpoint hint at %s", lastCheckpointFilePath), e);
          }
        }
        logger.warn(
            "Failed to load checkpoint metadata from file {} (attempt {} of {}).",
            lastCheckpointFilePath,
            tries + 1,
            READ_LAST_CHECKPOINT_FILE_MAX_RETRIES,
            e);
      }
    }
    logger.warn(
        "Failed to load checkpoint metadata from file {} after {} attempts.",
        lastCheckpointFilePath,
        READ_LAST_CHECKPOINT_FILE_MAX_RETRIES);
    return Optional.empty();
  }

  /**
   * Loads the opaque {@code _last_checkpoint} JSON blob via {@link LastCheckpointFileReader}.
   *
   * @param engine {@link Engine instance to use}
   * @param tries Number of times already tried to load before this call.
   */
  private Optional<LastCheckpointSerialized> loadSerializedFromFile(Engine engine, int tries) {
    if (tries >= READ_LAST_CHECKPOINT_FILE_MAX_RETRIES) {
      logger.warn(
          "Failed to load serialized last checkpoint from file {} after {} attempts.",
          lastCheckpointFilePath,
          READ_LAST_CHECKPOINT_FILE_MAX_RETRIES);
      return Optional.empty();
    }

    logger.info(
        "Loading serialized last checkpoint from the _last_checkpoint file. Attempt: {} / {}",
        tries + 1,
        READ_LAST_CHECKPOINT_FILE_MAX_RETRIES);

    try {
      Optional<String> jsonOpt =
          LastCheckpointFileReader.readUtf8(engine, lastCheckpointFilePath.toString());
      if (!jsonOpt.isPresent()) {
        logger.warn(
            "Last checkpoint file {} has no data. Retrying after 1sec. (current attempt = {})",
            lastCheckpointFilePath,
            tries);
        try {
          Thread.sleep(1000);
        } catch (InterruptedException e) {
          Thread.currentThread().interrupt();
          return Optional.empty();
        }
        return loadSerializedFromFile(engine, tries + 1);
      }

      String json = jsonOpt.get();
      // Detect a torn read: _last_checkpoint may be overwritten between getFileStatus (size)
      // and readFiles (bytes).
      validateJsonObject(json);
      return Optional.of(new LastCheckpointSerialized(json));
    } catch (Exception e) {
      if (e instanceof FileNotFoundException
          || (e instanceof KernelEngineException
              && e.getCause() instanceof FileNotFoundException)) {
        return Optional.empty();
      }
      String msg =
          String.format(
              "Failed to load serialized last checkpoint from file %s. "
                  + "It must be in the process of being written. "
                  + "Retrying after 1sec. (current attempt of %s (max 3)",
              lastCheckpointFilePath, tries);
      logger.warn(msg, e);
      return loadSerializedFromFile(engine, tries + 1);
    }
  }

  /** Syntax check for the opaque blob path: valid JSON object with a {@code version} field. */
  private static void validateJsonObject(String json) throws IOException {
    final JsonNode node;
    try {
      node = JsonUtils.mapper().readTree(json);
    } catch (JsonProcessingException e) {
      throw new IOException("Failed to parse _last_checkpoint as JSON", e);
    }
    if (node == null || !node.isObject()) {
      throw new IOException("_last_checkpoint must be a JSON object");
    }
    if (!node.has("version")) {
      throw new IOException("_last_checkpoint missing version field");
    }
  }
}
