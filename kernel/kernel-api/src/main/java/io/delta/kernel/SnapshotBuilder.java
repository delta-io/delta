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

package io.delta.kernel;

import io.delta.kernel.annotation.Experimental;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.MaxCatalogVersionException;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.files.ParsedLogData;
import java.util.List;

/**
 * Builder for constructing a {@link Snapshot} instance.
 *
 * <p>This builder allows table managers (filesystems, catalogs) to provide any information they may
 * know about a Delta table and get back a {@link Snapshot}. When {@link #build(Engine)} is invoked,
 * Kernel will automatically fill any missing information needed to construct the {@link Snapshot}
 * by reading from the filesystem as needed.
 *
 * <p>Specify a version or timestamp to read historical state. For a latest read, a supplied catalog
 * bound selects the version. Without a bound, Kernel uses the filesystem and any supplied catalog
 * tail to resolve the version.
 */
@Experimental
public interface SnapshotBuilder {
  /**
   * Configures the builder to resolve the table at a specific version.
   *
   * <p>This method is mutually exclusive with {@link #atTimestamp(long, Snapshot)}. If both are
   * called, an {@link IllegalArgumentException} will be thrown.
   *
   * @param version the version number to resolve to
   * @return a new builder instance configured for the specified version
   */
  SnapshotBuilder atVersion(long version);

  /**
   * Sets the number of versions searched per batch when finding a checkpoint for a snapshot.
   *
   * <p>Smaller batches can reduce listing work for tables with frequent or multipart checkpoints.
   * Larger batches can avoid extra listing calls when checkpoints are sparse. If a batch has no
   * complete checkpoint, Kernel continues searching older batches. The default batch size is 1000
   * versions.
   *
   * @param batchSize the number of versions per search batch; must be positive
   * @return this builder configured with the search batch size
   */
  SnapshotBuilder withCheckpointSearchBatchSize(int batchSize);

  /**
   * Configures the builder to resolve the table at a specific timestamp.
   *
   * <p>This returns a Snapshot for the latest version of the table that was committed before or at
   * the given timestamp. Specifically:
   *
   * <ul>
   *   <li>If a commit version exactly matches the provided timestamp, the snapshot at that version
   *       is resolved.
   *   <li>Otherwise, the latest commit version with a timestamp less than the provided one is
   *       resolved.
   *   <li>If the provided timestamp is less than the timestamp of any committed version, snapshot
   *       resolution will fail.
   *   <li>If the provided timestamp is after (strictly greater than) the timestamp of the latest
   *       version of the table, snapshot resolution will fail.
   * </ul>
   *
   * <p>This method is mutually exclusive with {@link #atVersion(long)}. If both are called, an
   * {@link IllegalArgumentException} will be thrown.
   *
   * <p>If the timestamp resolves to the version of the supplied snapshot and its end commit is
   * still staged, Kernel can reuse that snapshot's log segment when no new tail is supplied.
   *
   * @param millisSinceEpochUTC timestamp to resolve the snapshot for in milliseconds since the unix
   *     epoch
   * @param latestSnapshot the latest snapshot in the requested view of this table
   * @return a new builder instance configured for the specified timestamp
   */
  SnapshotBuilder atTimestamp(long millisSinceEpochUTC, Snapshot latestSnapshot);

  /**
   * Provides a custom committer to use at transaction commit time.
   *
   * <p>Catalog implementations that wish to support the catalogManaged Delta table feature should
   * provide to engines their own catalog-specific Committer implementation which may, for example,
   * send a commit RPC to the catalog service to finalize the commit.
   *
   * <p>If no committer is provided, a default committer will be created that only supports writing
   * into filesystem-managed Delta tables.
   *
   * @param committer the committer to use
   * @return a new builder instance with the provided committer
   * @see Committer
   */
  SnapshotBuilder withCommitter(Committer committer);

  /**
   * Supplies a tail of file-based ratified catalog commits, sorted and contiguous by version.
   *
   * <p>The tail replaces filesystem commits from its first version onward during replay. A tail
   * containing a staged path requires {@link #withMaxCatalogVersion(long)}, even if that commit has
   * a published copy.
   *
   * <p>Without a catalog bound, a published-only tail can determine the version for a latest read.
   * A complete checkpoint after the tail can resolve a newer version. If a timestamp query without
   * a bound resolves beyond the end of a published-only tail, Kernel replays from the filesystem.
   *
   * <p>Without a bound, an explicit version after the tail requires a complete checkpoint at the
   * requested version. Omit the published-only tail to replay later published commits for an
   * explicit version.
   *
   * <p>A {@link CommitRangeBuilder} can include published commits after the tail. Supply the
   * catalog's ratified version to both builders when they need to use the same catalog view.
   *
   * @param logData the file-based ratified catalog commits
   * @return a new builder instance with the provided log data
   */
  SnapshotBuilder withLogData(List<ParsedLogData> logData);

  /**
   * Provides protocol and metadata information to optimize table resolution.
   *
   * <p>When protocol and metadata are provided, Kernel can avoid reading this information from the
   * filesystem, improving performance.
   *
   * @param protocol the protocol information
   * @param metadata the metadata information
   * @return a new builder instance with the provided protocol and metadata
   */
  // TODO: [delta-io/delta#4820] Public Protocol API
  // TODO: [delta-io/delta#4821] Public Metadata API
  SnapshotBuilder withProtocolAndMetadata(Protocol protocol, Metadata metadata);

  /**
   * Specifies the maximum table version known by the catalog.
   *
   * <p>This method is used by catalog implementations for catalog-managed Delta tables to indicate
   * the latest ratified version of the table. This ensures that any snapshot resolution operations
   * respect the catalog's view of the table state.
   *
   * <p>For a latest query, a supplied bound selects the version to load, including a ratified
   * downgrade to filesystem management. {@link #build(Engine)} requires a bound when a latest read
   * resolves to a catalog-managed snapshot, a timestamp query is given a catalog-managed latest
   * snapshot, or the caller supplies a staged commit path.
   *
   * <p>Connectors must supply catalog context while the table is catalog-managed. An explicit
   * version query uses the requested version's history; its protocol alone does not require a
   * bound.
   *
   * <p>When specified, the following additional constraints are enforced:
   *
   * <ul>
   *   <li>If {@link #atVersion(long)} is used for time travel, the requested version must be less
   *       than or equal to the max catalog version.
   *   <li>If {@link #atTimestamp(long, Snapshot)} is used for time travel, the provided {@code
   *       latestSnapshot} must have a version equal to the max catalog version.
   *   <li>A nonempty tail for {@link #atVersion(long)} must end at or beyond the requested version.
   *   <li>A nonempty tail for latest or timestamp reads must end at the max catalog version.
   * </ul>
   *
   * @param version the maximum table version known by the catalog (must be {@code >= 0})
   * @return a new builder instance with the specified max catalog version
   * @throws IllegalArgumentException if version is negative
   */
  SnapshotBuilder withMaxCatalogVersion(long version);

  /**
   * Constructs the {@link Snapshot} using the provided engine.
   *
   * <p>This method will read any missing information from the filesystem using the provided engine
   * to complete the snapshot resolution process.
   *
   * @param engine the engine to use for filesystem operations
   * @return the resolved snapshot instance
   * @throws MaxCatalogVersionException if a required catalog bound is missing, as described in
   *     {@link #withMaxCatalogVersion(long)}
   */
  Snapshot build(Engine engine);
}
