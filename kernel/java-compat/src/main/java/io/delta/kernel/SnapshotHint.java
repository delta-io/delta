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

import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.checkpoints.LastCheckpointHint;
import io.delta.kernel.internal.checksum.Crc;
import io.delta.kernel.utils.FileStatus;

import java.util.List;
import java.util.Objects;
import java.util.Optional;

/**
 * Immutable connector-provided state that can seed snapshot construction.
 *
 * <p>The hint describes one complete snapshot version and can let a consuming backend avoid
 * redundant listing and replay work (zero I/O snapshot construction). The connector remains
 * responsible for the provenance of the supplied paths and its latest-version claim.
 *
 * <p>{@link PublicationWatermark} has three states: infer from log paths (the default constructor
 * policy), explicitly no published commits, or published through a version. Staged commit paths do
 * not count as published commits. Snapshot version and freshness do not imply publication.
 *
 * <p>Hints exported from a native snapshot always capture an explicit publication state. Preserve
 * that state when rebuilding: retained paths may omit published commits or still identify their
 * staged locations after publication, so inferring again can lose the observed watermark.
 */
public final class SnapshotHint {
    private final io.delta.unified_kernel.SnapshotHint value;

    /**
     * Creates a complete advisory hint for one snapshot version.
     *
     * <p>The publication watermark is inferred from the supplied log paths. Use the explicit
     * watermark constructor when the captured state includes publication information that cannot
     * be recovered from those paths.
     *
     * @param version version described by every hint component; must be nonnegative
     * @param latest whether this version was latest at the connector's validated capture time;
     *     this claim is trusted and is not a liveness guarantee
     * @param logFiles decoded log-file statuses that form the hinted log segment and belong to the
     *     table whose builder will receive this hint
     * @param protocol protocol at {@code version}
     * @param metadata metadata at {@code version}
     * @param lastCheckpoint last-checkpoint state, or empty when none was captured
     * @param crc CRC state at {@code version}, or empty when none was captured
     * @throws IllegalArgumentException if {@code version} is negative
     * @throws NullPointerException if a required value, optional, or collection element is null
     */
    public SnapshotHint(
            long version,
            boolean latest,
            List<FileStatus> logFiles,
            Protocol protocol,
            Metadata metadata,
            Optional<LastCheckpointHint> lastCheckpoint,
            Optional<Crc> crc) {
        this(version, latest, logFiles, protocol, metadata, lastCheckpoint, crc,
            PublicationWatermark.inferFromLogPaths());
    }

    /**
     * Creates a hint with a publication policy or an explicitly captured publication watermark.
     *
     * @param version version described by the hint
     * @param latest whether the version was latest at capture time
     * @param logFiles retained log-file statuses for the hinted table
     * @param protocol protocol at {@code version}
     * @param metadata metadata at {@code version}
     * @param lastCheckpoint matching checkpoint state, if captured
     * @param crc CRC state at {@code version}, if captured
     * @param publicationWatermark inference policy or observed publication state;
     *     {@link PublicationWatermark#noPublishedCommits()} explicitly means none were observed,
     *     rather than inferring publication from log files
     * @throws IllegalArgumentException if {@code version} is negative; negative publication
     *     versions are rejected by {@link PublicationWatermark#publishedThrough(long)}
     * @throws NullPointerException if a required argument or collection element is null
     */
    public SnapshotHint(
            long version,
            boolean latest,
            List<FileStatus> logFiles,
            Protocol protocol,
            Metadata metadata,
            Optional<LastCheckpointHint> lastCheckpoint,
            Optional<Crc> crc,
            PublicationWatermark publicationWatermark) {
        this(new io.delta.unified_kernel.SnapshotHint(version,
            latest ? io.delta.unified_kernel.SnapshotHintFreshness.LATEST
                : io.delta.unified_kernel.SnapshotHintFreshness.UNVERIFIED,
            logFiles.stream().map(FileStatus::toKernel).toList(),
            protocol.toKernel(), metadata.toKernel(),
            lastCheckpoint.map(LastCheckpointHint::toKernel), crc.map(Crc::toKernel),
            publicationWatermark.toKernel()));
    }

    private SnapshotHint(io.delta.unified_kernel.SnapshotHint value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps Unified Kernel state without reconstructing its checkpoint or CRC values. */
    public static SnapshotHint fromKernel(io.delta.unified_kernel.SnapshotHint value) {
        return new SnapshotHint(value);
    }

    /** Returns the complete underlying hint. */
    public io.delta.unified_kernel.SnapshotHint toKernel() { return value; }

    /**
     * Returns the retained native byte estimate from the underlying hint.
     * @see io.delta.unified_kernel.SnapshotHint#estimateNativeMemory()
     */
    public long estimateNativeMemory() { return value.estimateNativeMemory(); }

    /** @return the snapshot version described by every hint component */
    public long getVersion() { return value.getVersion(); }

    /** @return whether this version was latest at the connector's validated capture time */
    public boolean isLatest() {
        return value.getFreshness() == io.delta.unified_kernel.SnapshotHintFreshness.LATEST;
    }

    /**
     * Returns immutable log-file statuses with decoded, normalized URI paths. The spelling may
     * differ from the supplied path. For example, {@code /t/log.json} becomes
     * {@code file:/t/log.json}.
     */
    public List<FileStatus> getLogFiles() {
        return value.getLogFiles().stream().map(FileStatus::fromKernel).toList();
    }

    /** @return the protocol at the hinted version */
    public Protocol getProtocol() { return Protocol.fromKernel(value.getProtocol()); }

    /** @return the metadata at the hinted version */
    public Metadata getMetadata() { return Metadata.fromKernel(value.getMetadata()); }

    /** @return captured last-checkpoint state, if present */
    public Optional<LastCheckpointHint> getLastCheckpoint() {
        return value.getLastCheckpoint().map(LastCheckpointHint::fromKernel);
    }

    /** @return captured CRC state, if present */
    public Optional<Crc> getCrc() { return value.getCrc().map(Crc::fromKernel); }

    /** @return the publication policy or explicitly captured publication state */
    public PublicationWatermark getPublicationWatermark() {
        return PublicationWatermark.fromKernel(value.getPublicationWatermark());
    }
}
