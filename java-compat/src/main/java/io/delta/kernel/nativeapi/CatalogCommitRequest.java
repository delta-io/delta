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

import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/**
 * Request passed to {@link CatalogCommitCallback#commit}.
 *
 * <p>Fully materialized before the callback runs and safe to retain after the callback returns.
 */
public final class CatalogCommitRequest {

    private final String tableId;
    /**
     * Table storage root (e.g. {@code s3://bucket/path/to/table}). Supports legacy Delta-Commits
     * API UC clients.
     */
    private final String tableUri;
    /** Three-part table identifier. Supports Delta-Tables API UC clients. */
    private final String catalog;
    private final String schema;
    private final String tableName;
    private final Optional<StagedCommit> stagedCommit;
    /** Catalog backfill watermark: the latest version the catalog has backfilled. */
    private final OptionalLong latestBackfilledVersion;

    public CatalogCommitRequest(
            String tableId,
            String tableUri,
            String catalog,
            String schema,
            String tableName,
            Optional<StagedCommit> stagedCommit,
            OptionalLong latestBackfilledVersion) {
        this.tableId = Objects.requireNonNull(tableId, "tableId");
        this.tableUri = Objects.requireNonNull(tableUri, "tableUri");
        this.catalog = Objects.requireNonNull(catalog, "catalog");
        this.schema = Objects.requireNonNull(schema, "schema");
        this.tableName = Objects.requireNonNull(tableName, "tableName");
        this.stagedCommit = Objects.requireNonNull(stagedCommit, "stagedCommit");
        this.latestBackfilledVersion =
            Objects.requireNonNull(latestBackfilledVersion, "latestBackfilledVersion");
    }

    public String getTableId() {
        return tableId;
    }

    public String getTableUri() {
        return tableUri;
    }

    public String getCatalog() {
        return catalog;
    }

    public String getSchema() {
        return schema;
    }

    public String getTableName() {
        return tableName;
    }

    public Optional<StagedCommit> getStagedCommit() {
        return stagedCommit;
    }

    public OptionalLong getLatestBackfilledVersion() {
        return latestBackfilledVersion;
    }

    @Override
    public String toString() {
        return "CatalogCommitRequest{tableId=" + tableId
            + ", tableUri=" + tableUri
            + ", catalog=" + catalog
            + ", schema=" + schema
            + ", tableName=" + tableName
            + ", stagedCommit=" + stagedCommit
            + ", latestBackfilledVersion=" + latestBackfilledVersion
            + '}';
    }

    /**
     * Descriptor for the staged commit file to be ratified in the catalog.
     */
    public static final class StagedCommit {

        private final long version;
        private final long timestamp;
        private final String fileName;
        private final long fileSize;
        private final long fileModificationTimestamp;

        public StagedCommit(
                long version,
                long timestamp,
                String fileName,
                long fileSize,
                long fileModificationTimestamp) {
            this.version = version;
            this.timestamp = timestamp;
            this.fileName = Objects.requireNonNull(fileName, "fileName");
            this.fileSize = fileSize;
            this.fileModificationTimestamp = fileModificationTimestamp;
        }

        public long getVersion() {
            return version;
        }

        public long getTimestamp() {
            return timestamp;
        }

        public String getFileName() {
            return fileName;
        }

        public long getFileSize() {
            return fileSize;
        }

        public long getFileModificationTimestamp() {
            return fileModificationTimestamp;
        }

        @Override
        public String toString() {
            return "StagedCommit{version=" + version
                + ", timestamp=" + timestamp
                + ", fileName=" + fileName
                + ", fileSize=" + fileSize
                + ", fileModificationTimestamp=" + fileModificationTimestamp
                + '}';
        }
    }
}
