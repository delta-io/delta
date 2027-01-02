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

import io.delta.unified_kernel.internal.ffi.ConsumedFlag;

import io.delta.kernel.IncrementalReplay;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotHint;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.utils.FileStatus;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

import io.delta.kernel.exceptions.NativeMemoryCleanupException;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/**
 * Java snapshot-builder adapter. Stages Java log data and committer routing while the
 * Unified builder owns native construction and cleanup.
 *
 * <p>Borrows the native handle from the retained {@link JnrEngine}. The builder does not close the
 * engine, and retaining it only prevents GC; callers must keep it open until the builder or
 * resulting snapshot is closed.
 */
public final class JnrSnapshotBuilder implements SnapshotBuilder {

    private final io.delta.unified_kernel.SnapshotBuilder delegate;
    private final JnrEngine engine;
    private final ConsumedFlag consumed = new ConsumedFlag(getClass().getSimpleName());
    private final String tablePath;

    /** Unset sentinel. {@code >= 0} means {@link #withMaxCatalogVersion} was called. */
    private long maxCatalogVersion = -1L;

    /** {@code null} means unset. An empty list means an explicit empty log tail. */
    private List<ParsedLogData> logData;

    /** {@code null} means unset. */
    private SnapshotHint snapshotHint;

    /** {@code null} means unset. Stored on the built snapshot for transaction commit routing. */
    private Committer committer;

    /** Whether {@link #atVersion} was called. If not, {@link #build} loads the latest snapshot. */
    private boolean versionRequested;

    public static JnrSnapshotBuilder create(Engine engine, String tablePath) {
        return create(engine, tablePath, PathEncoding.DECODED_PATH);
    }

    public static JnrSnapshotBuilder create(
            Engine engine, String tablePath, PathEncoding pathEncoding) {
        JnrEngine jnrEngine = (JnrEngine) engine;
        try {
            var builder = io.delta.unified_kernel.SnapshotBuilder.forTable(
                jnrEngine.unifiedEngine(),
                io.delta.kernel.internal.util.FileUris.toKernelUrl(tablePath, pathEncoding));
            return DelegateCleanup.wrapOwned(builder,
                () -> new JnrSnapshotBuilder(builder, jnrEngine, tablePath));
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.tableLoad(tablePath));
        }
    }

    public static JnrSnapshotBuilder createFrom(Engine engine, JnrSnapshot sourceSnapshot) {
        JnrEngine jnrEngine = (JnrEngine) engine;
        String tablePath = sourceSnapshot.getPath();
        try {
            var builder = io.delta.unified_kernel.SnapshotBuilder.fromSnapshot(
                jnrEngine.unifiedEngine(), sourceSnapshot.unifiedSnapshot());
            return DelegateCleanup.wrapOwned(builder,
                () -> new JnrSnapshotBuilder(builder, jnrEngine, tablePath));
        } catch (RustException e) {
            throw JnrErrors.translate(e, JnrErrors.Context.tableLoad(tablePath));
        }
    }

    private JnrSnapshotBuilder(
            io.delta.unified_kernel.SnapshotBuilder delegate, JnrEngine engine, String tablePath) {
        this.delegate = delegate;
        this.engine = engine;
        this.tablePath = tablePath;
    }

    // === io.delta.kernel.SnapshotBuilder ====================================

    @Override
    public SnapshotBuilder withCorrelationId(String correlationId) {
        consumed.requireNotConsumed("withCorrelationId");
        Objects.requireNonNull(correlationId, "correlationId");
        try {
            delegate.withCorrelationId(correlationId);
        } catch (RustException e) {
            consumed.markConsumed();
            DelegateCleanup.closeSuppressing(delegate, e);
            throw JnrErrors.translate(e, JnrErrors.Context.tableLoad(tablePath));
        }
        return this;
    }

    @Override
    public SnapshotBuilder atVersion(long version) {
        consumed.requireNotConsumed("atVersion");
        if (version < 0) {
            throw new IllegalArgumentException(
                "SnapshotBuilder.atVersion requires version >= 0, got " + version);
        }
        delegate.atVersion(version);
        versionRequested = true;
        return this;
    }

    @Override
    public SnapshotBuilder withIncrementalCrcReplay(IncrementalReplay mode) {
        consumed.requireNotConsumed("withIncrementalCrcReplay");
        Objects.requireNonNull(mode, "mode");
        var unifiedMode = switch (mode.getKind()) {
            case DISABLED -> io.delta.unified_kernel.IncrementalReplay.disabled();
            case UP_TO_COMMITS ->
                io.delta.unified_kernel.IncrementalReplay.upToCommits(mode.maxCommits());
            case UNLIMITED -> io.delta.unified_kernel.IncrementalReplay.unlimited();
        };
        delegate.withIncrementalCrcReplay(unifiedMode);
        return this;
    }

    @Override
    public SnapshotBuilder withMaxCatalogVersion(long version) {
        consumed.requireNotConsumed("withMaxCatalogVersion");
        SnapshotBuilder.checkMaxCatalogVersion(version);
        this.maxCatalogVersion = version;
        return this;
    }

    @Override
    public SnapshotBuilder withLogData(List<ParsedLogData> logData) {
        consumed.requireNotConsumed("withLogData");
        this.logData = Collections.unmodifiableList(
            new ArrayList<>(Objects.requireNonNull(logData, "logData")));
        return this;
    }

    @Override
    public SnapshotBuilder withSnapshotHint(SnapshotHint snapshotHint) {
        consumed.requireNotConsumed("withSnapshotHint");
        this.snapshotHint = Objects.requireNonNull(snapshotHint, "snapshotHint");
        return this;
    }

    @Override
    public SnapshotBuilder withCommitter(Committer committer) {
        consumed.requireNotConsumed("withCommitter");
        if (!(committer instanceof JnrCallbackCatalogCommitter)) {
            throw new IllegalArgumentException(
                "JNR SnapshotBuilder.withCommitter requires a committer from "
                    + "CatalogCommitterFactory.fromCallback; got: "
                    + committer.getClass().getName());
        }
        this.committer = committer;
        return this;
    }

    /**
     * Consume the builder and return the resulting snapshot. The kernel takes
     * ownership of the builder handle regardless of outcome.
     */
    @Override
    public Snapshot build() {
        if (!consumed.markConsumed()) {
            throw new IllegalStateException(
                getClass().getSimpleName() + " already consumed (build/close called once)");
        }
        try {
            if (maxCatalogVersion >= 0) delegate.withMaxCatalogVersion(maxCatalogVersion);
            if (logData != null) {
                delegate.withLogTail(fileBackedLogData("SnapshotBuilder.withLogData", logData)
                    .stream().map(FileStatus::toKernel).toList());
            }
            if (snapshotHint != null) delegate.withSnapshotHint(snapshotHint.toKernel());
            return JnrSnapshot.fromKernelSnapshot(engine, delegate.build(), committer);
        } catch (RustException e) {
            DelegateCleanup.closeSuppressing(delegate, e);
            throw JnrErrors.translate(e, buildErrorContext(tablePath, versionRequested));
        } catch (RuntimeException | Error e) {
            DelegateCleanup.closeSuppressing(delegate, e);
            throw e;
        }
    }

    /**
     * The translation context of a failed {@link #build}. Only a build with no requested version
     * is a build of the latest snapshot.
     */
    static JnrErrors.Context buildErrorContext(String tablePath, boolean versionRequested) {
        return versionRequested
            ? JnrErrors.Context.tableLoad(tablePath)
            : JnrErrors.Context.latestSnapshotBuild(tablePath);
    }

    /** Release the builder if {@link #build} hasn't been called. Idempotent. */
    @Override
    public void close() {
        if (consumed.markConsumed()) {
            try {
                delegate.close();
            } catch (Throwable e) {
                throw new NativeMemoryCleanupException(
                    "Error freeing snapshot builder: " + e.getMessage(), e);
            }
        }
    }

    /**
     * Collect file-backed {@link FileStatus} entries from parsed log data.
     *
     * <p>{@link ParsedLogData} owns fields locally; remaining classification TODOs live on
     * that type ({@code FileNames}).
     */
    static List<FileStatus> fileBackedLogData(
            String operation, List<ParsedLogData> logData) {
        List<FileStatus> result = new ArrayList<>(logData.size());
        for (int i = 0; i < logData.size(); i++) {
            ParsedLogData entry = logData.get(i);
            if (entry.isInline()) {
                throw new UnsupportedOperationException(
                    operation + " on the JNR backend requires file-backed "
                        + "ParsedLogData entries; inline entry at index " + i);
            }
            result.add(entry.getFileStatus());
        }
        return result;
    }

}
