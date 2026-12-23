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

import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.utils.FileStatus;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Supplier;

import io.delta.unified_kernel.exceptions.RustException;

/**
 * JNR implementation of {@link CommitRangeBuilder}. Timestamp boundaries are resolved when
 * {@link #build(Engine)} supplies an engine to scan history.
 */
public final class JnrCommitRangeBuilder implements CommitRangeBuilder {

    private final String tablePath;
    private final CommitRangeBuilder.CommitBoundary startBoundary;
    private Optional<CommitRangeBuilder.CommitBoundary> endBoundaryOpt = Optional.empty();
    private List<ParsedLogData> logData;
    private long maxCatalogVersion = -1L;
    private boolean commitRangeValidation = true;
    private boolean failOnDataLoss = true;

    private JnrCommitRangeBuilder(
            String tablePath, CommitRangeBuilder.CommitBoundary startBoundary) {
        this.tablePath = tablePath;
        this.startBoundary = Objects.requireNonNull(startBoundary, "startBoundary is null");
    }

    /**
     * Create a builder for {@code tablePath} starting at {@code startBoundary}.
     */
    public static JnrCommitRangeBuilder create(
            String tablePath, CommitRangeBuilder.CommitBoundary startBoundary) {
        return new JnrCommitRangeBuilder(tablePath, startBoundary);
    }

    @Override
    public CommitRangeBuilder withEndBoundary(CommitRangeBuilder.CommitBoundary endBoundary) {
        this.endBoundaryOpt =
            Optional.of(Objects.requireNonNull(endBoundary, "endBoundary is null"));
        return this;
    }

    @Override
    public CommitRangeBuilder withLogData(List<ParsedLogData> logData) {
        this.logData = Collections.unmodifiableList(
            new ArrayList<>(Objects.requireNonNull(logData, "logData")));
        return this;
    }

    @Override
    public CommitRangeBuilder withMaxCatalogVersion(long version) {
        if (version < 0) {
            throw new IllegalArgumentException(
                "CommitRangeBuilder.withMaxCatalogVersion requires version >= 0, got " + version);
        }
        this.maxCatalogVersion = version;
        return this;
    }

    @Override
    public CommitRangeBuilder withCommitRangeValidation(boolean enabled) {
        this.commitRangeValidation = enabled;
        return this;
    }

    @Override
    public CommitRangeBuilder withFailOnDataLoss(boolean enabled) {
        this.failOnDataLoss = enabled;
        return this;
    }

    @Override
    public CommitRange build(Engine engine) {
        if (logData != null && maxCatalogVersion < 0) {
            throw new IllegalStateException(
                "CommitRangeBuilder.withLogData requires withMaxCatalogVersion");
        }
        validateCatalogBoundary(startBoundary, "start");
        endBoundaryOpt.ifPresent(boundary -> validateCatalogBoundary(boundary, "end"));
        // Resolve both boundaries before allocating the native builder handle, so a timestamp
        // lookup that throws cannot leave a native handle behind for us to free.
        long startVersion = resolveStartVersion(engine);
        OptionalLong endVersion = resolveEndVersionIfSpecified(engine);

        JnrEngine jnrEngine = (JnrEngine) engine;
        String tableUrl = io.delta.kernel.internal.util.FileUris.toKernelUrl(
                tablePath, io.delta.kernel.internal.util.FileUris.PathEncoding.DECODED_PATH);
        JnrErrors.Context errorContext =
            JnrErrors.Context.commitRange(tablePath, startVersion, endVersion);
        boolean validateRange = commitRangeValidation;
        var newBuilder = configuredBuilderFactory(
            jnrEngine, tableUrl, startVersion, endVersion, validateRange);
        try {
            if (!validateRange) {
                return new JnrCommitRange(Optional.empty(), jnrEngine, errorContext,
                    startVersion, newBuilder);
            }
            try (var builder = newBuilder.get()) {
                var range = builder.build();
                return DelegateCleanup.wrapOwned(range,
                    () -> new JnrCommitRange(Optional.of(range), jnrEngine, errorContext,
                        startVersion, newBuilder));
            }
        } catch (RustException error) {
            throw JnrErrors.translate(error, errorContext);
        }
    }

    private Supplier<io.delta.unified_kernel.CommitRangeBuilder> configuredBuilderFactory(
            JnrEngine engine, String tableUrl, long startVersion, OptionalLong endVersion,
            boolean validateRange) {
        // Each file getter creates a builder with the options frozen at build time.
        boolean failOnLoss = failOnDataLoss;
        long catalogVersion = maxCatalogVersion;
        List<io.delta.unified_kernel.FileMeta> files = logData == null ? null
            : JnrSnapshotBuilder.fileBackedLogData(
                "CommitRangeBuilder.withLogData", logData).stream()
                .map(FileStatus::toKernel).toList();
        return () -> {
            var builder = io.delta.unified_kernel.CommitRangeBuilder.forTable(
                engine.unifiedEngine(), tableUrl, startVersion);
            return DelegateCleanup.wrapOwned(builder, () -> {
                if (endVersion.isPresent()) builder.withEndVersion(endVersion.getAsLong());
                if (!validateRange) builder.withCommitRangeValidation(false);
                if (!failOnLoss) builder.withFailOnDataLoss(false);
                if (files != null) {
                    builder.withLogTail(files, catalogVersion);
                } else if (catalogVersion >= 0) {
                    builder.withMaxCatalogVersion(catalogVersion);
                }
                return builder;
            });
        };
    }

    private void validateCatalogBoundary(
            CommitRangeBuilder.CommitBoundary boundary, String boundaryName) {
        if (maxCatalogVersion < 0) {
            return;
        }
        if (boundary.isVersion() && boundary.getVersion() > maxCatalogVersion) {
            throw new IllegalArgumentException(String.format(
                "%sVersion (%d) must be <= maxCatalogVersion (%d)",
                boundaryName,
                boundary.getVersion(),
                maxCatalogVersion));
        }
        if (boundary.isTimestamp()
                && boundary.getLatestSnapshot().getVersion() != maxCatalogVersion) {
            throw new IllegalArgumentException(String.format(
                "%s timestamp snapshot version (%d) must equal maxCatalogVersion (%d)",
                boundaryName,
                boundary.getLatestSnapshot().getVersion(),
                maxCatalogVersion));
        }
    }

    /** First version in the range: the start boundary's version, or its timestamp resolved. */
    private long resolveStartVersion(Engine engine) {
        return startBoundary.isVersion()
            ? startBoundary.getVersion()
            : getVersionAtOrAfterTimestamp(engine, startBoundary);
    }

    /**
     * Last version in the range, when {@link #withEndBoundary} supplied one: the end boundary's
     * version, or its timestamp resolved. Empty leaves the native range open-ended.
     */
    private OptionalLong resolveEndVersionIfSpecified(Engine engine) {
        if (!endBoundaryOpt.isPresent()) {
            return OptionalLong.empty();
        }
        CommitRangeBuilder.CommitBoundary endBoundary = endBoundaryOpt.get();
        return OptionalLong.of(endBoundary.isVersion()
            ? endBoundary.getVersion()
            : getVersionBeforeOrAtTimestamp(engine, endBoundary));
    }

    /**
     * Earliest version whose commit timestamp is at or after {@code boundary}'s timestamp -- the
     * Java kernel's start-boundary semantics.
     *
     * <p>{@code getActiveCommitAtTimestamp} answers the before-or-at question instead, so step
     * forward one version unless the commit it found lands exactly on the requested timestamp.
     * {@code canReturnEarliestCommit} lets a timestamp older than the whole history clamp to the
     * earliest commit; {@code canReturnLastCommit} stays off so a timestamp past the end of
     * history is an error rather than silently collapsing to the latest commit.
     */
    private static long getVersionAtOrAfterTimestamp(
            Engine engine, CommitRangeBuilder.CommitBoundary boundary) {
        long timestampMillis = boundary.getTimestamp();
        JnrSnapshot latestSnapshot = JnrSnapshot.require(boundary.getLatestSnapshot());
        DeltaHistoryManager.Commit commit = DeltaHistoryManager.getActiveCommitAtTimestamp(
            engine,
            latestSnapshot,
            latestSnapshot.getLogPath(),
            timestampMillis,
            /* mustBeRecreatable = */ false,
            /* canReturnLastCommit = */ false,
            /* canReturnEarliestCommit = */ true,
            Collections.emptyList());
        return commit.getTimestamp() >= timestampMillis
            ? commit.getVersion()
            : commit.getVersion() + 1;
    }

    /**
     * Latest version whose commit timestamp is before or at {@code boundary}'s timestamp -- the
     * Java kernel's end-boundary semantics.
     *
     * <p>That is exactly what {@code getActiveCommitAtTimestamp} returns, so the version needs no
     * adjustment. {@code canReturnLastCommit} lets a timestamp past the end of history clamp to
     * the latest commit; {@code canReturnEarliestCommit} stays off so a timestamp older than the
     * whole history is an error rather than collapsing to the earliest commit.
     */
    private static long getVersionBeforeOrAtTimestamp(
            Engine engine, CommitRangeBuilder.CommitBoundary boundary) {
        JnrSnapshot latestSnapshot = JnrSnapshot.require(boundary.getLatestSnapshot());
        return DeltaHistoryManager.getActiveCommitAtTimestamp(
            engine,
            latestSnapshot,
            latestSnapshot.getLogPath(),
            boundary.getTimestamp(),
            /* mustBeRecreatable = */ false,
            /* canReturnLastCommit = */ true,
            /* canReturnEarliestCommit = */ false,
            Collections.emptyList())
            .getVersion();
    }
}
