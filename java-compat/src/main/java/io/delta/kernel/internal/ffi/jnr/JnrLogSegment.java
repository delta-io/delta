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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.internal.snapshot.LogSegmentSpi;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.util.FileNames;
import io.delta.kernel.utils.FileStatus;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/** Java-owned retained segment metadata copied from a Rust snapshot. */
public final class JnrLogSegment implements LogSegmentSpi {
    private final io.delta.unified_kernel.LogSegment segment;

    public JnrLogSegment(io.delta.unified_kernel.LogSegment segment) {
        this.segment = Objects.requireNonNull(segment, "segment");
    }

    @Override
    public Path getLogPath() {
        return new Path(FileUris.fromKernelUrl(segment.logRoot()));
    }

    @Override
    public long getVersion() {
        return segment.endVersion();
    }

    @Override
    public List<FileStatus> getDeltas() {
        return segment.commitFiles().stream().map(FileStatus::fromKernel).toList();
    }

    @Override
    public List<FileStatus> getCompactions() {
        return segment.compactionFiles().stream().map(FileStatus::fromKernel).toList();
    }

    @Override
    public List<FileStatus> getCheckpoints() {
        return segment.checkpointFiles().stream().map(FileStatus::fromKernel).toList();
    }

    @Override
    public FileStatus getDeltaFileAtEndVersion() {
        return segment.latestCommitFile().map(FileStatus::fromKernel)
            .orElseThrow(() -> new IllegalStateException(
                "The retained log segment has no commit file at its end version"));
    }

    @Override
    public Optional<Long> getCheckpointVersionOpt() {
        return segment.checkpointVersion().stream().boxed().findFirst();
    }

    @Override
    public Optional<FileStatus> getLastSeenChecksum() {
        return segment.latestCrcFile().map(FileStatus::fromKernel);
    }

    @Override
    public Optional<Long> getMaxPublishedDeltaVersion() {
        return segment.maxPublishedVersion().stream().boxed().findFirst();
    }

    @Override
    public List<ParsedCatalogCommitData> getAllCatalogCommits() {
        return getDeltas().stream()
            .filter(file -> FileNames.isStagedDeltaFile(file.getPath()))
            .map(ParsedCatalogCommitData::forFileStatus).toList();
    }

    @Override
    public kerneljvm.io.delta.kernel.internal.snapshot.LogSegment unwrap() {
        return new kerneljvm.io.delta.kernel.internal.snapshot.LogSegment(
            getLogPath().toJavaKernel(), getVersion(), unwrapFileStatuses(getDeltas()),
            unwrapFileStatuses(getCompactions()), unwrapFileStatuses(getCheckpoints()),
            getDeltaFileAtEndVersion().toJavaKernel(),
            getLastSeenChecksum().map(FileStatus::toJavaKernel), getMaxPublishedDeltaVersion());
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof JnrLogSegment && segment == ((JnrLogSegment) other).segment;
    }

    @Override
    public int hashCode() {
        return System.identityHashCode(segment);
    }

    @Override
    public String toString() {
        return segment.toString();
    }

    private static List<kerneljvm.io.delta.kernel.utils.FileStatus> unwrapFileStatuses(
            List<FileStatus> files) {
        return files.stream().map(FileStatus::toJavaKernel).collect(Collectors.toList());
    }
}
