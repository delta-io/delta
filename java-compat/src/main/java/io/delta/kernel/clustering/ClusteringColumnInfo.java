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

package io.delta.kernel.clustering;

import io.delta.kernel.expressions.Column;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StructType;

import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.internal.jvm.types.DropinTypeWrappers;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Drop-in wrapper for {@code io.delta.kernel.clustering.ClusteringColumnInfo}.
 *
 * <p>Preserves the public FQCN while holding the resolved (physical column, logical column,
 * data type) triple directly, so both backends can build one -- the JVM backend via
 * {@link #wrap}, the Rust backend via {@link #of}. Returned by
 * {@link io.delta.kernel.Snapshot#getClusteringColumnInfos()}.
 */
public final class ClusteringColumnInfo {

    /**
     * The Delta domain name that holds the clustering-columns configuration. Callers that
     * want to read the raw JSON via
     * {@link io.delta.kernel.Snapshot#getDomainMetadata(String)} can use this key.
     */
    public static final String CLUSTERING_DOMAIN_NAME = "delta.clustering";

    private final Column physicalColumn;
    private final Column logicalColumn;
    private final DataType dataType;

    /**
     * The shaded instance this was wrapped from, or {@code null} when built from the FFI triple.
     * Retained only to serve {@link #unwrap()} -- the accessors read the fields above.
     */
    private final kerneljvm.io.delta.kernel.clustering.ClusteringColumnInfo delegate;

    private ClusteringColumnInfo(
            Column physicalColumn,
            Column logicalColumn,
            DataType dataType,
            kerneljvm.io.delta.kernel.clustering.ClusteringColumnInfo delegate) {
        this.physicalColumn = Objects.requireNonNull(physicalColumn, "physicalColumn");
        this.logicalColumn = Objects.requireNonNull(logicalColumn, "logicalColumn");
        this.dataType = Objects.requireNonNull(dataType, "dataType");
        this.delegate = delegate;
    }

    /** Wrap an existing shaded kernel {@code ClusteringColumnInfo}. */
    public static ClusteringColumnInfo wrap(
            kerneljvm.io.delta.kernel.clustering.ClusteringColumnInfo delegate) {
        if (delegate == null) {
            return null;
        }
        return new ClusteringColumnInfo(
                (Column) DropinExpressionWrappers.wrap(delegate.getPhysicalColumn()),
                (Column) DropinExpressionWrappers.wrap(delegate.getLogicalColumn()),
                DropinTypeWrappers.fromJavaKernelType(delegate.getDataType()),
                delegate);
    }

    /**
     * Build a descriptor from already-resolved fields. Used by the Rust backend, whose FFI
     * resolves the physical column against the schema natively and hands back the triple.
     */
    public static ClusteringColumnInfo of(
            Column physicalColumn, Column logicalColumn, DataType dataType) {
        return new ClusteringColumnInfo(physicalColumn, logicalColumn, dataType, null);
    }

    /**
     * Reverse of {@link #wrap}; exposes the shaded delegate.
     *
     * @throws UnsupportedOperationException if this instance came from {@link #of} rather than
     *     {@link #wrap}.
     */
    public kerneljvm.io.delta.kernel.clustering.ClusteringColumnInfo unwrap() {
        if (delegate == null) {
            throw new UnsupportedOperationException(
                "ClusteringColumnInfo was built from the Rust kernel FFI and has no shaded "
                    + "delegate to unwrap");
        }
        return delegate;
    }

    /**
     * @return the physical column reference as stored in the {@code delta.clustering} domain.
     *     Multi-part for nested-field clustering.
     */
    public Column getPhysicalColumn() {
        return physicalColumn;
    }

    /**
     * @return the logical column reference resolved against the snapshot's schema (so its casing
     *     follows the schema). Multi-part for nested-field clustering.
     */
    public Column getLogicalColumn() {
        return logicalColumn;
    }

    /** @return the data type of the column at the resolved logical path. */
    public DataType getDataType() {
        return dataType;
    }

    /**
     * Parse the {@code delta.clustering} domain configuration JSON and resolve each physical
     * clustering column against the given schema. Delegates to the shaded kernel and wraps the
     * resulting {@code ClusteringColumnInfo} instances.
     */
    public static List<ClusteringColumnInfo> resolveAllFromDomainJson(
            StructType schema, String domainJson) {
        return Collections.unmodifiableList(
                kerneljvm.io.delta.kernel.clustering.ClusteringColumnInfo
                        .resolveAllFromDomainJson(
                                schema == null ? null : schema.toJavaKernelType(), domainJson)
                        .stream()
                        .map(ClusteringColumnInfo::wrap)
                        .collect(Collectors.toList()));
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof ClusteringColumnInfo)) {
            return false;
        }
        ClusteringColumnInfo that = (ClusteringColumnInfo) o;
        return physicalColumn.equals(that.physicalColumn)
            && logicalColumn.equals(that.logicalColumn)
            && dataType.equals(that.dataType);
    }

    @Override
    public int hashCode() {
        return Objects.hash(physicalColumn, logicalColumn, dataType);
    }

    @Override
    public String toString() {
        return "ClusteringColumnInfo{physical=" + physicalColumn
            + ", logical=" + logicalColumn
            + ", dataType=" + dataType
            + "}";
    }
}
