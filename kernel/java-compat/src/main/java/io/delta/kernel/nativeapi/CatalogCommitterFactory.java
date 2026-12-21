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

package io.delta.kernel.nativeapi;

import io.delta.kernel.commit.Committer;

import io.delta.kernel.internal.ffi.jnr.JnrCallbackCatalogCommitter;

/**
 * Factory for catalog committers.
 *
 * <p>Typical usage:
 *
 * <pre>{@code
 * Committer committer = CatalogCommitterFactory.fromCallback(
 *     tableId, catalog, schema, tableName, tableUri, callback);
 * try (SnapshotBuilder b = TableManager.builder(engine, path)
 *         .withMaxCatalogVersion(catalogVersion)
 *         .withCommitter(committer);
 *      Snapshot snapshot = b.build()) {
 *   try (Transaction txn = snapshot
 *           .buildUpdateTableTransaction(engineInfo, Operation.WRITE)
 *           .build(engine)) {
 *     txn.commit(engine);
 *   }
 * }
 * }</pre>
 */
public final class CatalogCommitterFactory {

    private CatalogCommitterFactory() {}

    /**
     * Build a {@link Committer} that delegates catalog finalization to {@code callback}.
     *
     * @param catalogTableId catalog table id (must match table metadata)
     * @param catalog UC catalog name (namespace, not a table schema)
     * @param schema UC schema name
     * @param tableName UC table name
     * @param tableUri table storage root (e.g. {@code s3://bucket/path/to/table})
     * @param callback invoked when a commit must be ratified in the catalog
     */
    public static Committer fromCallback(
            String catalogTableId,
            String catalog,
            String schema,
            String tableName,
            String tableUri,
            CatalogCommitCallback callback) {
        return new JnrCallbackCatalogCommitter(
            catalogTableId, catalog, schema, tableName, tableUri, callback);
    }
}
