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

import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaErrors;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.fs.Path;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.History;
import io.delta.unified_kernel.HistoryCommitType;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * JNR-backed implementation of the earliest-file, earliest-recreatable-commit, and active-commit
 * history queries surfaced through {@link io.delta.kernel.internal.ffi.jnr.spi.JnrHistorySpi}.
 */
public final class JnrHistory {

    private JnrHistory() {}

    /**
     * Earliest delta-log commit version present at {@code logPath}, regardless of
     * recreatability ({@code FfiHistoryCommitType::Published}).
     */
    public static long getEarliestDeltaFile(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        return getEarliestCommit(
            engine, logPath, earliestRatifiedCommitVersion,
            HistoryCommitType.PUBLISHED);
    }

    /**
     * Earliest version at {@code logPath} whose table state can be fully
     * reconstructed ({@code FfiHistoryCommitType::Recreatable}).
     */
    public static long getEarliestRecreatableCommit(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        return getEarliestCommit(
            engine, logPath, earliestRatifiedCommitVersion,
            HistoryCommitType.RECREATABLE);
    }

    private static long getEarliestCommit(
            Engine engine,
            Object logPath,
            Optional<Long> earliestRatifiedCommitVersion,
            HistoryCommitType commitType) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(logPath, "logPath");
        Objects.requireNonNull(earliestRatifiedCommitVersion, "earliestRatifiedCommitVersion");

        String logRoot = toLogRootUrl(logPath);
        try {
            return History.getEarliestCommit(
                ((JnrEngine) engine).unifiedEngine(), logRoot,
                earliestRatifiedCommitVersion.isPresent()
                    ? OptionalLong.of(earliestRatifiedCommitVersion.get())
                    : OptionalLong.empty(),
                commitType);
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    /**
     * Get the latest commit happened at or before the {@code timestampMillis}
     */
    static DeltaHistoryManager.Commit latestVersionAsOf(
            Snapshot snapshot, long timestampMillis, boolean mustBeRecreatable) {
        return versionAtTimestamp(
            snapshot, timestampMillis, mustBeRecreatable, TimestampQuery.LATEST_AS_OF);
    }

    /**
     * Get the earliest commit happened at or after the {@code timestampMillis}
     */
    static DeltaHistoryManager.Commit firstVersionAfter(
            Snapshot snapshot, long timestampMillis, boolean mustBeRecreatable) {
        return versionAtTimestamp(
            snapshot, timestampMillis, mustBeRecreatable, TimestampQuery.FIRST_AFTER);
    }

    /**
     * Get the latest commit happened at or before the {@code timestampMillis},
     *
     * <ul>
     *   <li>If the timestamp is after the latest commit, returns the latest commit
     *       when {@code canReturnLastCommit} is true, else throws.</li>
     *   <li>Otherwise queries {@link #latestVersionAsOf}. If that throws a
     *       LogHistory error, falls back to {@link #firstVersionAfter} (one
     *       extra kernel log listing). When that earliest commit is strictly
     *       after the requested timestamp -- confirming the timestamp precedes
     *       all commits -- returns it if {@code canReturnEarliestCommit} is
     *       set, else throws. Otherwise the original kernel error propagates.</li>
     * </ul>
     */
    public static DeltaHistoryManager.Commit getActiveCommitAtTimestamp(
            Engine engine,
            Snapshot snapshot,
            Object logPath,
            long timestampMillis,
            boolean mustBeRecreatable,
            boolean canReturnLastCommit,
            boolean canReturnEarliestCommit,
            List<?> catalogCommits) {
        Objects.requireNonNull(engine, "engine");
        Objects.requireNonNull(snapshot, "snapshot");
        Objects.requireNonNull(logPath, "logPath");
        Objects.requireNonNull(catalogCommits, "catalogCommits");

        long latestTimestamp = snapshot.getTimestamp(engine);
        if (latestTimestamp < timestampMillis) {
            if (canReturnLastCommit) {
                return new DeltaHistoryManager.Commit(snapshot.getVersion(), latestTimestamp);
            }
            throw DeltaErrors.timestampAfterLatestCommit(
                tablePath(logPath), timestampMillis, latestTimestamp, snapshot.getVersion());
        }

        // Preserve the LogHistoryError fallback before translating the error.
        try {
            try {
                return latestVersionAsOf(snapshot, timestampMillis, mustBeRecreatable);
            } catch (RustException e) {
                if (!JnrErrors.isLogHistory(e)) {
                    throw e;
                }

                DeltaHistoryManager.Commit earliest;
                try {
                    earliest =
                        firstVersionAfter(snapshot, timestampMillis, mustBeRecreatable);
                } catch (RustException fallbackError) {
                    e.addSuppressed(fallbackError);
                    throw e;
                }
                if (earliest.getTimestamp() > timestampMillis) {
                    if (canReturnEarliestCommit) {
                        return earliest;
                    }
                    throw DeltaErrors.timestampBeforeFirstAvailableCommit(
                        tablePath(logPath), timestampMillis, earliest.getTimestamp(),
                        earliest.getVersion());
                }
                throw e;
            }
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.none());
        }
    }

    /** The table root for a {@code _delta_log} path, as Java Kernel reports it in errors. */
    private static String tablePath(Object logPath) {
        return new Path(logPath.toString()).getParent().toString();
    }

    private enum TimestampQuery { LATEST_AS_OF, FIRST_AFTER }

    private static DeltaHistoryManager.Commit versionAtTimestamp(
            Snapshot snapshot, long timestampMillis, boolean mustBeRecreatable,
            TimestampQuery query) {
        var unified = JnrSnapshot.require(snapshot).unifiedSnapshot();
        var type = mustBeRecreatable ? HistoryCommitType.RECREATABLE
            : HistoryCommitType.PUBLISHED;
        var commit = query == TimestampQuery.LATEST_AS_OF
            ? unified.latestVersionAsOf(timestampMillis, type)
            : unified.firstVersionAfter(timestampMillis, type);
        return new DeltaHistoryManager.Commit(commit.version(), commit.timestamp());
    }

    /**
     * Normalize the wrapper-loose {@code logPath} to a kernel log-root URL.
     * The kernel parses it with {@code try_parse_uri} and requires a trailing {@code /}.
     *
     * <p>{@code logPath} arrives URL-decoded (it flows from {@link Snapshot#getLogPath()}, which
     * is decoded on both backends), so a literal space or {@code %} in the path has to be
     * re-encoded before the kernel re-parses it as a URL.
     */
    private static String toLogRootUrl(Object logPath) {
        String s = logPath.toString();
        String withSlash = s.endsWith("/") ? s : s + "/";
        return FileUris.toKernelUrl(withSlash, PathEncoding.DECODED_PATH);
    }
}
