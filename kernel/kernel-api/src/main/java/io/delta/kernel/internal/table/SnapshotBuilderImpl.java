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

package io.delta.kernel.internal.table;

import static io.delta.kernel.internal.checkpoints.Checkpointer.DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static java.util.Objects.requireNonNull;

import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaErrors;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.files.LogDataUtils;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.internal.lang.ListUtils;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.internal.util.FileNames;
import io.delta.kernel.internal.util.Tuple2;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

/**
 * An implementation of {@link SnapshotBuilder}.
 *
 * <p>Note: The primary responsibility of this class is to take input, validate that input, and then
 * pass the input to the {@link SnapshotFactory}, which is then responsible for actually creating
 * the {@link Snapshot} instance.
 */
public class SnapshotBuilderImpl implements SnapshotBuilder {

  public static class Context {
    public final String unresolvedPath;
    public Optional<Long> versionOpt = Optional.empty();
    public Optional<Tuple2<SnapshotImpl, Long>> timestampQueryContextOpt = Optional.empty();
    public Optional<Committer> committerOpt = Optional.empty();
    public List<ParsedLogData> logDatas = Collections.emptyList();
    public Optional<Tuple2<Protocol, Metadata>> protocolAndMetadataOpt = Optional.empty();
    public Optional<Long> maxCatalogVersion = Optional.empty();
    public int checkpointSearchBatchSize = DEFAULT_CHECKPOINT_SEARCH_BATCH_SIZE;

    public Context(String unresolvedPath) {
      this.unresolvedPath = requireNonNull(unresolvedPath, "unresolvedPath is null");
    }

    private Context(Context source) {
      this.unresolvedPath = source.unresolvedPath;
      this.versionOpt = source.versionOpt;
      this.timestampQueryContextOpt = source.timestampQueryContextOpt;
      this.committerOpt = source.committerOpt;
      this.logDatas =
          source.logDatas.isEmpty()
              ? Collections.emptyList()
              : Collections.unmodifiableList(new ArrayList<>(source.logDatas));
      this.protocolAndMetadataOpt = source.protocolAndMetadataOpt;
      this.maxCatalogVersion = source.maxCatalogVersion;
      this.checkpointSearchBatchSize = source.checkpointSearchBatchSize;
    }
  }

  private final Context ctx;

  public SnapshotBuilderImpl(String unresolvedPath) {
    ctx = new Context(unresolvedPath);
  }

  ////////////////////////////////////
  // Public SnapshotBuilder Methods //
  ////////////////////////////////////

  @Override
  public SnapshotBuilderImpl atVersion(long version) {
    checkArgument(version >= 0, "version must be >= 0");
    ctx.versionOpt = Optional.of(version);
    return this;
  }

  @Override
  public SnapshotBuilderImpl withCheckpointSearchBatchSize(int batchSize) {
    checkArgument(batchSize > 0, "checkpoint search batch size must be > 0");
    ctx.checkpointSearchBatchSize = batchSize;
    return this;
  }

  @Override
  public SnapshotBuilderImpl atTimestamp(long millisSinceEpochUTC, Snapshot latestSnapshot) {
    requireNonNull(latestSnapshot, "latestSnapshot is null");
    checkArgument(latestSnapshot instanceof SnapshotImpl, "latestSnapshot must be a SnapshotImpl");
    ctx.timestampQueryContextOpt =
        Optional.of(new Tuple2<>((SnapshotImpl) latestSnapshot, millisSinceEpochUTC));
    return this;
  }

  @Override
  public SnapshotBuilderImpl withCommitter(Committer committer) {
    ctx.committerOpt = Optional.of(requireNonNull(committer, "committer is null"));
    return this;
  }

  @Override
  public SnapshotBuilderImpl withLogData(List<ParsedLogData> logDatas) {
    ctx.logDatas = requireNonNull(logDatas, "logDatas is null");
    return this;
  }

  @Override
  public SnapshotBuilderImpl withProtocolAndMetadata(Protocol protocol, Metadata metadata) {
    ctx.protocolAndMetadataOpt =
        Optional.of(
            new Tuple2<>(
                requireNonNull(protocol, "protocol is null"),
                requireNonNull(metadata, "metadata is null")));
    return this;
  }

  @Override
  public SnapshotBuilderImpl withMaxCatalogVersion(long version) {
    checkArgument(version >= 0, "A valid version must be >= 0");
    ctx.maxCatalogVersion = Optional.of(version);
    return this;
  }

  @Override
  public SnapshotImpl build(Engine engine) {
    // Deferred replay must use the same inputs that build validates.
    final Context request = new Context(ctx);
    validateInputOnBuild(engine, request);
    return new SnapshotFactory(engine, request).create(engine);
  }

  ////////////////////////////
  // Private Helper Methods //
  ////////////////////////////

  private static void validateInputOnBuild(Engine engine, Context ctx) {
    validateVersionAndTimestampMutuallyExclusive(ctx);
    validateProtocolAndMetadataOnlyIfVersionProvided(ctx);
    validateProtocolRead(ctx);
    // TODO: delta-io/delta#4765 support other types
    LogDataUtils.validateLogDataContainsOnlyRatifiedCatalogCommits(ctx.logDatas);
    LogDataUtils.validateLogDataIsSortedContiguous(ctx.logDatas);
    validateRequiredMaxCatalogVersion(ctx);
    validateMaxCatalogVersionCompatibleWithTimeTravelParams(ctx);
    validateLogTailEndsWithMaxCatalogVersionOrVersionToLoad(ctx);
    // Reject invalid catalog inputs before reading the latest snapshot's timestamp, which can
    // open a staged commit.
    validateTimestampNotGreaterThanLatestSnapshot(engine, ctx);
  }

  private static void validateRequiredMaxCatalogVersion(Context ctx) {
    if (ctx.maxCatalogVersion.isPresent()) {
      return;
    }
    if (ctx.logDatas.stream()
        .anyMatch(logData -> FileNames.isStagedDeltaFile(logData.getFileStatus().getPath()))) {
      throw DeltaErrors.maxCatalogVersionError(
          "Must provide maxCatalogVersion when providing staged catalog commits");
    }
    ctx.timestampQueryContextOpt.ifPresent(
        query -> {
          if (TableFeatures.isCatalogManagedSupported(query._1.getProtocol())) {
            throw DeltaErrors.maxCatalogVersionError(
                "Must provide maxCatalogVersion for a catalogManaged latest snapshot");
          }
        });
  }

  /**
   * Recall the semantics of time-travel by timestamp: "If the provided timestamp is after (strictly
   * greater than) the timestamp of the latest version of the table, snapshot resolution will fail."
   */
  private static void validateTimestampNotGreaterThanLatestSnapshot(Engine engine, Context ctx) {
    ctx.timestampQueryContextOpt.ifPresent(
        x -> {
          final long latestSnapshotVersion = x._1.getVersion();
          final long latestSnapshotTimestamp = x._1.getTimestamp(engine);
          final long requestedTimestamp = x._2;

          if (requestedTimestamp > latestSnapshotTimestamp) {
            throw DeltaErrors.timestampAfterLatestCommit(
                ctx.unresolvedPath,
                requestedTimestamp,
                latestSnapshotTimestamp,
                latestSnapshotVersion);
          }
        });
  }

  private static void validateVersionAndTimestampMutuallyExclusive(Context ctx) {
    checkArgument(
        !ctx.timestampQueryContextOpt.isPresent() || !ctx.versionOpt.isPresent(),
        "timestamp and version cannot be provided together");
  }

  private static void validateProtocolAndMetadataOnlyIfVersionProvided(Context ctx) {
    checkArgument(
        ctx.versionOpt.isPresent() || !ctx.protocolAndMetadataOpt.isPresent(),
        "protocol and metadata can only be provided if a version is provided");
  }

  private static void validateProtocolRead(Context ctx) {
    ctx.protocolAndMetadataOpt.ifPresent(
        x -> TableFeatures.validateKernelCanReadTheTable(x._1, ctx.unresolvedPath));
  }

  /**
   * A supplied catalog bound caps version time travel and must match the latest snapshot provided
   * for timestamp time travel.
   */
  private static void validateMaxCatalogVersionCompatibleWithTimeTravelParams(Context ctx) {
    ctx.maxCatalogVersion.ifPresent(
        maxVersion -> {
          ctx.versionOpt.ifPresent(
              version ->
                  checkArgument(
                      version <= maxVersion,
                      String.format(
                          "Cannot time-travel to version %s after the max catalog version %s",
                          version, maxVersion)));
          ctx.timestampQueryContextOpt.ifPresent(
              queryContext ->
                  checkArgument(
                      queryContext._1.getVersion() == maxVersion,
                      "The latestSnapshot provided for timestamp-based time-travel queries "
                          + "must have version = maxCatalogVersion"));
        });
  }

  /**
   * When a catalog implementation has provided catalog commits we require that they provide up to
   * and including the version that we will load (which for a latest query is the max catalog
   * version, and for a time-travel-by-version query is the version to load). This is to validate
   * that the catalog has queried and provided sufficient catalog commits to correctly read the
   * table.
   */
  private static void validateLogTailEndsWithMaxCatalogVersionOrVersionToLoad(Context ctx) {
    ctx.maxCatalogVersion.ifPresent(
        maxVersion -> {
          if (!ctx.logDatas.isEmpty()) {
            ParsedLogData tailLogData = ListUtils.getLast(ctx.logDatas);
            if (ctx.versionOpt.isPresent()) {
              checkArgument(
                  tailLogData.getVersion() >= ctx.versionOpt.get(),
                  "Provided catalog commits must include versionToLoad for time-travel queries");
            } else {
              checkArgument(
                  maxVersion == tailLogData.getVersion(),
                  "Provided catalog commits must end with max catalog version");
            }
          }
        });
  }
}
