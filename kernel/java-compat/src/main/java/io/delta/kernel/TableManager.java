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

import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.TableManagerSpi;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.types.StructType;
import io.delta.kernel.internal.files.ParsedLogData;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Objects;

/**
 * Drop-in entry-point factory mirroring {@code io.delta.kernel.TableManager}.
 *
 * <p>Produces {@link Snapshot} and {@link SnapshotBuilder} instances backed by the
 * {@code delta-kernel-java-compat} FFI layer. Dispatch happens through
 * {@link TableManagerSpi}, discovered via {@link ServiceLoader} on first use, so this
 * file compiles standalone against the wrapper sources alone -- the shipped jar
 * provides the implementation and its
 * {@code META-INF/services/io.delta.kernel.spi.TableManagerSpi} registration.
 */
public final class TableManager {

    private TableManager() {}

    /**
     * Load the latest {@link Snapshot} of the Delta table at {@code tablePath} using
     * the given {@code engine}. The returned snapshot holds a native handle that
     * {@link Snapshot#close()} releases.
     *
     * @param engine    FFI-backed engine (typically from
     *                  {@code io.delta.kernel.defaults.engine.DefaultEngine.create(...)}).
     * @param tablePath root path of the Delta table.
     */
    public static Snapshot loadSnapshot(Engine engine, String tablePath) {
        return io.delta.kernel.internal.Snapshots.wrap(spi().loadSnapshot(engine, tablePath));
    }

    /**
     * Create a {@link SnapshotBuilder} for the Delta table at {@code tablePath}.
     * Supports time travel via {@link SnapshotBuilder#atVersion(long)}.
     */
    public static SnapshotBuilder builder(Engine engine, String tablePath) {
        return spi().builder(engine, tablePath);
    }

    /**
     * Create a {@link SnapshotBuilder} that incrementally updates from an existing
     * open snapshot rather than re-reading the full log. The incoming snapshot must
     * have been produced by this kernel. Passing a closed or incompatible snapshot
     * throws {@code io.delta.kernel.exceptions.APIException}.
     */
    public static SnapshotBuilder builderFrom(Engine engine, Snapshot existingSnapshot) {
        return spi().builderFrom(
            engine, io.delta.kernel.internal.Snapshots.unwrap(existingSnapshot));
    }

    /**
     * Build a CREATE TABLE transaction for the table at {@code tablePath} with the given schema
     * and engine info. Dispatches via {@link TableManagerSpi}; the JVM provider returns a real
     * builder and the FFI provider throws {@link UnsupportedOperationException}.
     *
     * @param tablePath  root path for the new table.
     * @param schema     schema of the new table.
     * @param engineInfo engine identifier embedded in the CommitInfo of the create commit.
     */
    public static CreateTableTransactionBuilder buildCreateTableTransaction(
            String tablePath, StructType schema, String engineInfo) {
        return spi().buildCreateTableTransaction(tablePath, schema, engineInfo);
    }

    /**
     * Fluent factory: returns a {@link SnapshotBuilder} that defers engine binding
     * until {@link SnapshotBuilder#build(Engine)} is called. Wraps the (Engine, String) factory
     * above so callers using the pattern
     * {@code TableManager.loadSnapshot(path).atVersion(v).build(engine)} resolve into the same
     * FFI-backed implementation.
     */
    public static SnapshotBuilder loadSnapshot(String tablePath) {
        return loadSnapshot(tablePath, PathEncoding.DECODED_PATH);
    }

    /**
     * Fluent snapshot factory for a path whose URL-encoding provenance is already known.
     *
     * <p>This overload is intended for internal adapters that receive encoded URLs from another
     * filesystem boundary. Regular callers should use {@link #loadSnapshot(String)}.
     */
    public static SnapshotBuilder loadSnapshot(String tablePath, PathEncoding pathEncoding) {
        return new DeferredSnapshotBuilder(tablePath, pathEncoding);
    }

    /**
     * Fluent commit-range factory. Dispatches via {@link TableManagerSpi}; both the JVM and the
     * JNR (FFI) providers return a real builder, and both accept version and timestamp
     * boundaries. A timestamp boundary is resolved to a version when the range is built, so it
     * must carry the latest snapshot (see
     * {@link CommitRangeBuilder.CommitBoundary#atTimestamp(long, Snapshot)}).
     */
    public static CommitRangeBuilder loadCommitRange(
            String tablePath, CommitRangeBuilder.CommitBoundary startBoundary) {
        return spi().loadCommitRange(tablePath, startBoundary);
    }

    // === SPI lookup ============================================================

    /**
     * Package-private accessor used by other dispatchers in this package
     * ({@link Snapshot#buildUpdateTableTransaction}, {@link Table#createTransactionBuilder})
     * to dispatch through the same {@link TableManagerSpi} instance.
     */
    static TableManagerSpi spi() {
        return SpiHolder.INSTANCE;
    }

    /**
     * Lazy holder for the {@link TableManagerSpi} implementation. Resolved on first use so
     * pure-wrapper code paths (e.g. dropin unit tests that never load a snapshot) do not
     * fail at class-load time when no provider is on the classpath. The selected provider
     * is the first one whose {@link TableManagerSpi#backend()} matches the resolved
     * {@link KernelBackend}; see {@link KernelBackend#resolve()} for the precedence rules.
     */
    private static final class SpiHolder {
        static final TableManagerSpi INSTANCE = io.delta.kernel.spi.SpiLoader.loadFor(
            TableManagerSpi.class, TableManagerSpi::backend, KernelBackend.resolve().id());
    }

    // === Deferred builder ======================================================

    /**
     * Deferred {@link SnapshotBuilder} that captures table path + optional version, then invokes
     * the FFI-backed {@link TableManagerSpi#builder} once {@link #build(Engine)} arrives.
     * Backs the {@code TableManager.loadSnapshot(String)} fluent factory.
     */
    private static final class DeferredSnapshotBuilder implements SnapshotBuilder {
        private final String tablePath;
        private final PathEncoding pathEncoding;
        private long version = -1L;
        private long maxCatalogVersion = -1L;
        private List<ParsedLogData> logData;
        private Committer committer;
        private SnapshotHint snapshotHint;
        private IncrementalReplay incrementalReplay;
        private String correlationId;
        private boolean built = false;

        DeferredSnapshotBuilder(String tablePath, PathEncoding pathEncoding) {
            this.tablePath = Objects.requireNonNull(tablePath, "tablePath");
            this.pathEncoding = Objects.requireNonNull(pathEncoding, "pathEncoding");
        }

        @Override
        public SnapshotBuilder withCorrelationId(String correlationId) {
            if (built) {
                throw new IllegalStateException("DeferredSnapshotBuilder already built");
            }
            this.correlationId = Objects.requireNonNull(correlationId, "correlationId");
            return this;
        }

        @Override
        public SnapshotBuilder atVersion(long version) {
            this.version = version;
            return this;
        }

        @Override
        public SnapshotBuilder withMaxCatalogVersion(long version) {
            SnapshotBuilder.checkMaxCatalogVersion(version);
            this.maxCatalogVersion = version;
            return this;
        }

        @Override
        public SnapshotBuilder withLogData(List<ParsedLogData> logData) {
            this.logData = Collections.unmodifiableList(
                new ArrayList<>(Objects.requireNonNull(logData, "logData")));
            return this;
        }
        @Override
        public SnapshotBuilder withSnapshotHint(SnapshotHint snapshotHint) {
            this.snapshotHint = Objects.requireNonNull(snapshotHint, "snapshotHint");
            return this;
        }

        @Override
        public SnapshotBuilder withIncrementalCrcReplay(IncrementalReplay mode) {
            this.incrementalReplay = Objects.requireNonNull(mode, "mode");
            return this;
        }

        @Override
        public SnapshotBuilder withCommitter(Committer committer) {
            this.committer = Objects.requireNonNull(committer, "committer");
            return this;
        }

        @Override
        public Snapshot build() {
            throw new UnsupportedOperationException(
                "DeferredSnapshotBuilder requires build(Engine); use TableManager.loadSnapshot("
                    + "Engine, String) for the no-arg build path.");
        }

        @Override
        public Snapshot build(Engine engine) {
            if (built) {
                throw new IllegalStateException("DeferredSnapshotBuilder already built");
            }
            built = true;
            try (SnapshotBuilder real = spi().builder(engine, tablePath, pathEncoding)) {
                SnapshotBuilder configured = real;
                if (correlationId != null) {
                    configured = configured.withCorrelationId(correlationId);
                }
                if (version >= 0L) {
                    configured = configured.atVersion(version);
                }
                if (maxCatalogVersion >= 0L) {
                    configured = configured.withMaxCatalogVersion(maxCatalogVersion);
                }
                if (logData != null) {
                    configured = configured.withLogData(logData);
                }
                if (snapshotHint != null) {
                    configured = configured.withSnapshotHint(snapshotHint);
                }
                if (incrementalReplay != null) {
                    configured = configured.withIncrementalCrcReplay(incrementalReplay);
                }
                if (committer != null) {
                    configured = configured.withCommitter(committer);
                }
                return io.delta.kernel.internal.Snapshots.wrap(configured.build());
            }
        }

        @Override
        public void close() {
            built = true;
        }
    }
}
