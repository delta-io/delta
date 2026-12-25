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
import io.delta.kernel.internal.files.ParsedLogData;

import java.util.List;
import java.util.Objects;

/**
 * Drop-in wrapper interface mirroring {@code io.delta.kernel.SnapshotBuilder}.
 *
 * <p>Builder for a {@link Snapshot}, optionally at a specific version. Obtain an
 * instance via {@link TableManager#builder(io.delta.kernel.engine.Engine, String)} or
 * {@link TableManager#builderFrom(io.delta.kernel.engine.Engine, Snapshot)}. Must be
 * either built (via {@link #build()}) or closed (via {@link #close()}); otherwise the
 * native builder handle leaks.
 *
 * <p>Instances are not thread-safe.
 */
public interface SnapshotBuilder extends AutoCloseable {

    /**
     * Associates native metrics with a non-null opaque caller ID, replacing any previous ID; an
     * empty string clears it. Backends without native metric reporting ignore the ID.
     */
    default SnapshotBuilder withCorrelationId(String correlationId) {
        Objects.requireNonNull(correlationId, "correlationId");
        return this;
    }

    /**
     * Set the target version for the snapshot. Subsequent {@link #build()} returns a
     * snapshot at that version. If never called, the builder produces the latest
     * snapshot.
     *
     * @param version the table version to read (must be &gt;= 0).
     */
    SnapshotBuilder atVersion(long version);

    /**
     * Set whether a stale CRC is advanced to the target version by replaying later commits.
     * The default is {@link IncrementalReplay#disabled()}. A CRC at the target version is
     * used regardless of this setting. A positive budget or unlimited replay cannot be combined
     * with {@link #withSnapshotHint(SnapshotHint)}; {@link #build()} rejects that combination.
     *
     * <p>This option applies to both fresh builders and builders returned by
     * {@link TableManager#builderFrom(io.delta.kernel.engine.Engine, Snapshot)}.
     *
     * @param mode the replay mode
     * @return this builder
     * @throws UnsupportedOperationException if the backend does not support CRC replay
     */
    default SnapshotBuilder withIncrementalCrcReplay(IncrementalReplay mode) {
        throw new UnsupportedOperationException(
            "Incremental CRC replay requires the JNR backend");
    }

    /**
     * Pin the catalog's latest ratified table version.
     *
     * <p>An explicit target version must not exceed the bound. Portable callers should supply
     * a bound for catalog-managed reads and avoid setting one for filesystem-managed tables.
     *
     * <p>The Rust backend requires a bound for latest catalog-managed reads and explicitly supplied
     * staged commits. It accepts a bound for filesystem-managed tables and permits an explicit
     * catalog-managed target version without a bound. Other backends may reject these options.
     *
     * @param version max catalog version (must be &gt;= 0)
     */
    SnapshotBuilder withMaxCatalogVersion(long version);

    /**
     * Validate a {@code maxCatalogVersion} argument.
     */
    static void checkMaxCatalogVersion(long version) {
        if (version < 0) {
            throw new IllegalArgumentException(
                "SnapshotBuilder.withMaxCatalogVersion requires version >= 0, got " + version);
        }
    }

    /**
     * Provide parsed log data the catalog already knows about so snapshot resolution can
     * skip redundant filesystem listing.
     *
     * <p>Entries may be file-backed or inline. Inline entries are not supported in all
     * configurations and, when unsupported, cause {@link #build()} to throw.
     *
     * @param logData parsed log entries the catalog already knows about
     */
    SnapshotBuilder withLogData(List<ParsedLogData> logData);

    /**
     * Provide a complete snapshot hint that may avoid redundant log listing and replay.
     *
     * <p>The default implementation ignores the hint, allowing backends without snapshot-hint
     * support to retain the ordinary load path.
     *
     * <p>A hint cannot be combined with {@link #withLogData(List)} or with a builder returned by
     * {@link TableManager#builderFrom(io.delta.kernel.engine.Engine, Snapshot)}. Supporting
     * backends validate the hint's structure without rereading its files during {@link #build()}:
     * its version must match {@link #atVersion(long)} when supplied, or otherwise match {@link
     * #withMaxCatalogVersion(long)} when supplied. Other invalid hint structures may be rejected
     * by this method or {@code build()}.
     *
     * @param snapshotHint immutable connector-provided snapshot state
     * @return this builder
     * @throws NullPointerException if a backend that consumes hints receives a null hint
     * @throws io.delta.kernel.exceptions.KernelException if a consuming backend rejects the hint
     *     during this call or the subsequent {@link #build()}
     */
    default SnapshotBuilder withSnapshotHint(SnapshotHint snapshotHint) {
        return this;
    }

    /**
     * Attach a catalog committer for catalog-managed tables. The committer is stored on the
     * resulting {@link Snapshot} and used when opening an update transaction.
     *
     * @param committer catalog committer
     */
    SnapshotBuilder withCommitter(Committer committer);

    /**
     * Consume this builder and produce a {@link Snapshot}. The builder is consumed
     * whether the native call succeeds or fails.
     */
    Snapshot build();

    /**
     * Fluent overload that binds the engine at build time. Default
     * impl ignores the engine (FFI-backed builders captured it at construction);
     * deferred builders (e.g. from {@link TableManager#loadSnapshot(String)}) override
     * to use it for the actual snapshot construction.
     */
    default Snapshot build(Engine engine) {
        return build();
    }

    /** Release the native builder handle without producing a snapshot. Idempotent. */
    @Override
    void close();
}
