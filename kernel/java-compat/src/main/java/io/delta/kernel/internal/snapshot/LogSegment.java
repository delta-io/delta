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

package io.delta.kernel.internal.snapshot;

import io.delta.kernel.internal.ffi.jnr.JnrLogSegment;
import io.delta.kernel.internal.jvm.JvmLogSegment;
import io.delta.kernel.internal.snapshot.LogSegmentSpi;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.utils.FileStatus;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.stream.Collectors;

/**
 * Read-only access to retained log-segment metadata, backed by a shaded Java kernel segment
 * ({@link #wrap}) or Java-owned metadata copied from Rust ({@link #fromKernel}).
 *
 * <p>The constructor and {@link #unwrap()} apply Java Kernel's segment validation. Metadata
 * supplied through {@code fromKernel} is retained without applying those Java-specific checks.
 * {@code Snapshot.getLogSegment()} returns one from either backend so callers can inspect
 * retained log files and the UC managed-table path can call {@link #getAllCatalogCommits()}.
 */
public final class LogSegment {

    private final LogSegmentSpi delegate;

    /**
     * Build a {@code LogSegment} from its constituent log files. Delegates to the shaded
     * kernel's constructor, which validates the inputs and throws on malformed segments.
     */
    public LogSegment(
            Path logPath,
            long version,
            List<FileStatus> deltas,
            List<FileStatus> compactions,
            List<FileStatus> checkpoints,
            FileStatus deltaAtEndVersion,
            Optional<FileStatus> lastSeenChecksum,
            Optional<Long> maxPublishedDeltaVersion) {
        this(new JvmLogSegment(new kerneljvm.io.delta.kernel.internal.snapshot.LogSegment(
                Objects.requireNonNull(logPath, "logPath").toJavaKernel(),
                version,
                unwrapFileStatuses(deltas),
                unwrapFileStatuses(compactions),
                unwrapFileStatuses(checkpoints),
                Objects.requireNonNull(deltaAtEndVersion, "deltaAtEndVersion").toJavaKernel(),
                Objects.requireNonNull(lastSeenChecksum, "lastSeenChecksum")
                        .map(FileStatus::toJavaKernel),
                Objects.requireNonNull(maxPublishedDeltaVersion, "maxPublishedDeltaVersion"))));
    }

    private LogSegment(LogSegmentSpi delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    /** Retains Java-owned metadata copied from a Rust snapshot. */
    public static LogSegment fromKernel(io.delta.unified_kernel.LogSegment segment) {
        return new LogSegment(new JnrLogSegment(segment));
    }

    /** Wrap an existing shaded kernel {@code LogSegment}. */
    public static LogSegment wrap(
            kerneljvm.io.delta.kernel.internal.snapshot.LogSegment delegate) {
        return delegate == null ? null : new LogSegment(new JvmLogSegment(delegate));
    }

    /**
     * Returns the shaded segment, constructing one from native metadata when necessary.
     *
     * @throws IllegalStateException if no end-version commit was retained, which the shaded
     *     constructor requires
     */
    public kerneljvm.io.delta.kernel.internal.snapshot.LogSegment unwrap() {
        return delegate.unwrap();
    }

    public Path getLogPath() {
        return delegate.getLogPath();
    }

    public long getVersion() {
        return delegate.getVersion();
    }

    public List<FileStatus> getDeltas() {
        return delegate.getDeltas();
    }

    public List<FileStatus> getCompactions() {
        return delegate.getCompactions();
    }

    public List<FileStatus> getCheckpoints() {
        return delegate.getCheckpoints();
    }

    /**
     * Returns the retained end-version commit.
     *
     * @throws IllegalStateException if a native segment retained no end-version commit
     */
    public FileStatus getDeltaFileAtEndVersion() {
        return delegate.getDeltaFileAtEndVersion();
    }

    /** Returns the selected checkpoint version, if any. */
    public Optional<Long> getCheckpointVersionOpt() {
        return delegate.getCheckpointVersionOpt();
    }

    public Optional<FileStatus> getLastSeenChecksum() {
        return delegate.getLastSeenChecksum();
    }

    public Optional<Long> getMaxPublishedDeltaVersion() {
        return delegate.getMaxPublishedDeltaVersion();
    }

    public List<ParsedCatalogCommitData> getAllCatalogCommits() {
        return delegate.getAllCatalogCommits();
    }

    // Equality uses backing-object identity. The shaded kernel does not override equals();
    // native records deliberately use reference identity instead of their value equality.
    // Separate native getLogSegment() calls copy distinct records and compare unequal.
    // Connectors define their own reuse policy independently of this identity comparison.
    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof LogSegment)) {
            return false;
        }
        LogSegment other = (LogSegment) o;
        return delegate.equals(other.delegate);
    }

    @Override
    public int hashCode() {
        return delegate.hashCode();
    }

    @Override
    public String toString() {
        return delegate.toString();
    }

    private static List<kerneljvm.io.delta.kernel.utils.FileStatus> unwrapFileStatuses(
            List<FileStatus> wrapped) {
        return Objects.requireNonNull(wrapped, "fileStatuses").stream()
                .map(FileStatus::toJavaKernel)
                .collect(Collectors.toList());
    }

}
