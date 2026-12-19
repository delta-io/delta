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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.internal.snapshot.LogSegmentSpi;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.utils.FileStatus;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/** Retained segment access backed by Java Kernel. */
public final class JvmLogSegment implements LogSegmentSpi {
    private final kerneljvm.io.delta.kernel.internal.snapshot.LogSegment delegate;

    public JvmLogSegment(kerneljvm.io.delta.kernel.internal.snapshot.LogSegment delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public Path getLogPath() {
        return Path.fromJavaKernel(delegate.getLogPath());
    }

    @Override
    public long getVersion() {
        return delegate.getVersion();
    }

    @Override
    public List<FileStatus> getDeltas() {
        return wrapFileStatuses(delegate.getDeltas());
    }

    @Override
    public List<FileStatus> getCompactions() {
        return wrapFileStatuses(delegate.getCompactions());
    }

    @Override
    public List<FileStatus> getCheckpoints() {
        return wrapFileStatuses(delegate.getCheckpoints());
    }

    @Override
    public FileStatus getDeltaFileAtEndVersion() {
        return FileStatus.fromJavaKernel(delegate.getDeltaFileAtEndVersion());
    }

    @Override
    public Optional<Long> getCheckpointVersionOpt() {
        return delegate.getCheckpointVersionOpt();
    }

    @Override
    public Optional<FileStatus> getLastSeenChecksum() {
        return delegate.getLastSeenChecksum().map(FileStatus::fromJavaKernel);
    }

    @Override
    public Optional<Long> getMaxPublishedDeltaVersion() {
        return delegate.getMaxPublishedDeltaVersion();
    }

    @Override
    public List<ParsedCatalogCommitData> getAllCatalogCommits() {
        return delegate.getAllCatalogCommits().stream()
            .map(ParsedCatalogCommitData::fromJavaKernel).collect(Collectors.toList());
    }

    @Override
    public kerneljvm.io.delta.kernel.internal.snapshot.LogSegment unwrap() {
        return delegate;
    }

    @Override
    public boolean equals(Object other) {
        return other instanceof JvmLogSegment
            && delegate.equals(((JvmLogSegment) other).delegate);
    }

    @Override
    public int hashCode() {
        return delegate.hashCode();
    }

    @Override
    public String toString() {
        return delegate.toString();
    }

    private static List<FileStatus> wrapFileStatuses(
            List<kerneljvm.io.delta.kernel.utils.FileStatus> files) {
        return files.stream().map(FileStatus::fromJavaKernel).collect(Collectors.toList());
    }
}
