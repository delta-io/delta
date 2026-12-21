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

package io.delta.kernel.defaults.engine;

/**
 * REST file-API dialect: URL prefixes for file and directory operations, query-parameter
 * names for listing, and JSON field names in list responses.
 *
 * <p>A single request URL is formed as {@code {baseUrl}/{filesPrefix}/{path}} for file
 * operations and {@code {baseUrl}/{directoriesPrefix}/{path}} for directory listings.
 * Listings are expected to return entries ordered by ascending path, an array under
 * {@link #contentsField()}, and an optional continuation token under
 * {@link #nextPageTokenField()}.
 *
 * <p>{@link #entryStripPrefix()} can confine the store to a sub-path. Each returned entry
 * path must start with that prefix; the prefix is stripped before the path reaches callers.
 */
public final class RestEndpointConfig {

    private final String filesPrefix;
    private final String directoriesPrefix;
    private final String pageTokenParam;
    private final String startFromParam;
    private final String recursiveParam;
    private final String overwriteParam;
    private final String contentsField;
    private final String nextPageTokenField;
    private final String entryPathField;
    private final String entrySizeField;
    private final String entryIsDirectoryField;
    private final String entryLastModifiedField;
    private final String entryStripPrefix;

    private RestEndpointConfig(Builder b) {
        this.filesPrefix = orEmpty(b.filesPrefix);
        this.directoriesPrefix = orEmpty(b.directoriesPrefix);
        this.pageTokenParam = required(b.pageTokenParam, "pageTokenParam");
        this.startFromParam = required(b.startFromParam, "startFromParam");
        this.recursiveParam = required(b.recursiveParam, "recursiveParam");
        this.overwriteParam = required(b.overwriteParam, "overwriteParam");
        this.contentsField = required(b.contentsField, "contentsField");
        this.nextPageTokenField = required(b.nextPageTokenField, "nextPageTokenField");
        this.entryPathField = required(b.entryPathField, "entryPathField");
        this.entrySizeField = required(b.entrySizeField, "entrySizeField");
        this.entryIsDirectoryField = required(b.entryIsDirectoryField, "entryIsDirectoryField");
        this.entryLastModifiedField = required(b.entryLastModifiedField, "entryLastModifiedField");
        this.entryStripPrefix = b.entryStripPrefix; // nullable: unset means "no scope prefix"
    }

    /** @return the URL path prefix for file (object) operations. */
    public String filesPrefix() {
        return filesPrefix;
    }

    /** @return the URL path prefix for directory (list) operations. */
    public String directoriesPrefix() {
        return directoriesPrefix;
    }

    /** @return the query-parameter name carrying the pagination token. */
    public String pageTokenParam() {
        return pageTokenParam;
    }

    /** @return the query-parameter name carrying the list start offset. */
    public String startFromParam() {
        return startFromParam;
    }

    /** @return the query-parameter name (value {@code "true"}) requesting a recursive listing. */
    public String recursiveParam() {
        return recursiveParam;
    }

    /** @return the query-parameter name selecting overwrite-vs-create semantics on writes. */
    public String overwriteParam() {
        return overwriteParam;
    }

    /** @return the list-response JSON field holding the array of entries. */
    public String contentsField() {
        return contentsField;
    }

    /** @return the list-response JSON field holding the next-page token. */
    public String nextPageTokenField() {
        return nextPageTokenField;
    }

    /** @return the per-entry JSON field holding the path. */
    public String entryPathField() {
        return entryPathField;
    }

    /** @return the per-entry JSON field holding the size in bytes. */
    public String entrySizeField() {
        return entrySizeField;
    }

    /** @return the per-entry JSON field holding the directory flag. */
    public String entryIsDirectoryField() {
        return entryIsDirectoryField;
    }

    /** @return the per-entry JSON field holding the last-modified time (epoch milliseconds). */
    public String entryLastModifiedField() {
        return entryLastModifiedField;
    }

    /**
     * @return the prefix every returned entry path must start with, stripped to yield the
     *     store-relative path; {@code null} when the dialect returns store-relative paths
     *     directly. An entry outside the prefix is rejected.
     */
    public String entryStripPrefix() {
        return entryStripPrefix;
    }

    // === Builder =============================================================

    /** @return a new builder. */
    public static Builder builder() {
        return new Builder();
    }

    /** @return a builder pre-populated with this config's values. */
    public Builder toBuilder() {
        return new Builder()
            .filesPrefix(filesPrefix)
            .directoriesPrefix(directoriesPrefix)
            .pageTokenParam(pageTokenParam)
            .startFromParam(startFromParam)
            .recursiveParam(recursiveParam)
            .overwriteParam(overwriteParam)
            .contentsField(contentsField)
            .nextPageTokenField(nextPageTokenField)
            .entryPathField(entryPathField)
            .entrySizeField(entrySizeField)
            .entryIsDirectoryField(entryIsDirectoryField)
            .entryLastModifiedField(entryLastModifiedField)
            .entryStripPrefix(entryStripPrefix);
    }

    /** Builder for {@link RestEndpointConfig}. */
    public static final class Builder {
        private String filesPrefix = "";
        private String directoriesPrefix = "";
        private String pageTokenParam;
        private String startFromParam;
        private String recursiveParam;
        private String overwriteParam;
        private String contentsField;
        private String nextPageTokenField;
        private String entryPathField;
        private String entrySizeField;
        private String entryIsDirectoryField;
        private String entryLastModifiedField;
        private String entryStripPrefix;

        private Builder() {}

        /** Set the file-operation URL path prefix (may be empty). */
        public Builder filesPrefix(String v) {
            this.filesPrefix = v;
            return this;
        }

        /** Set the directory-operation URL path prefix (may be empty). */
        public Builder directoriesPrefix(String v) {
            this.directoriesPrefix = v;
            return this;
        }

        /** Set the pagination-token query-parameter name. */
        public Builder pageTokenParam(String v) {
            this.pageTokenParam = v;
            return this;
        }

        /** Set the list start-offset query-parameter name. */
        public Builder startFromParam(String v) {
            this.startFromParam = v;
            return this;
        }

        /** Set the recursive-listing query-parameter name. */
        public Builder recursiveParam(String v) {
            this.recursiveParam = v;
            return this;
        }

        /** Set the overwrite-vs-create query-parameter name. */
        public Builder overwriteParam(String v) {
            this.overwriteParam = v;
            return this;
        }

        /** Set the list-response entries-array field name. */
        public Builder contentsField(String v) {
            this.contentsField = v;
            return this;
        }

        /** Set the list-response next-page-token field name. */
        public Builder nextPageTokenField(String v) {
            this.nextPageTokenField = v;
            return this;
        }

        /** Set the per-entry path field name. */
        public Builder entryPathField(String v) {
            this.entryPathField = v;
            return this;
        }

        /** Set the per-entry size field name. */
        public Builder entrySizeField(String v) {
            this.entrySizeField = v;
            return this;
        }

        /** Set the per-entry directory-flag field name. */
        public Builder entryIsDirectoryField(String v) {
            this.entryIsDirectoryField = v;
            return this;
        }

        /** Set the per-entry last-modified field name. */
        public Builder entryLastModifiedField(String v) {
            this.entryLastModifiedField = v;
            return this;
        }

        /** Set the entry-path scope prefix, or {@code null} for none. */
        public Builder entryStripPrefix(String v) {
            this.entryStripPrefix = v;
            return this;
        }

        /** @return an immutable {@link RestEndpointConfig}. */
        public RestEndpointConfig build() {
            return new RestEndpointConfig(this);
        }
    }

    private static String orEmpty(String v) {
        return v == null ? "" : v;
    }

    private static String required(String v, String name) {
        if (v == null || v.isEmpty()) {
            throw new IllegalArgumentException(name + " must be non-empty");
        }
        return v;
    }
}
