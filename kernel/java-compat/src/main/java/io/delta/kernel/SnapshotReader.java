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

package io.delta.kernel;

import io.delta.kernel.clustering.ClusteringColumnInfo;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.DomainMetadata;
import io.delta.kernel.internal.checkpoints.CheckpointInfo;
import io.delta.kernel.internal.checkpoints.CheckpointSpec;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Immutable caller context for snapshot reads. Readers share their snapshot's lifecycle and
 * acquire no native ownership. The snapshot must remain open while a reader is used.
 * Backends without native metrics ignore correlation IDs.
 */
public interface SnapshotReader {
    /** Returns a reader for this caller; an empty ID clears correlation on the returned reader. */
    SnapshotReader withCorrelationId(String correlationId);

    /** Returns the snapshot timestamp, including any necessary native reconstruction. */
    long getTimestamp(Engine engine);

    /** Creates an owned scan builder inheriting this reader's correlation ID. */
    ScanBuilder getScanBuilder();

    /** Resolves the selected checkpoint on backends that expose checkpoint metadata. */
    Optional<CheckpointInfo> getCheckpointInfoOpt();

    /** Returns the selected checkpoint specification on supporting backends. */
    CheckpointSpec getSelectedCheckpointSpec();

    /** Returns the original commit-file count when supported by the backend. */
    OptionalLong getNumDeltaFilesOpt();

    /** Returns the original commit-file byte total when supported by the backend. */
    OptionalLong getTotalDeltaFilesByteSizeOpt();

    /** Returns the row-tracking watermark, attributing native domain reads to this caller. */
    OptionalLong getRowTrackingHighWaterMark(Engine engine);

    /** Returns active user-controlled domain metadata with this caller's correlation ID. */
    Map<String, DomainMetadata> getActiveDomainMetadataMap();

    /** Returns clustering descriptors with this caller's correlation ID. */
    Optional<List<ClusteringColumnInfo>> getClusteringColumnInfos();
}
