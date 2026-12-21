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

package io.delta.kernel.internal.actions;

import static io.delta.kernel.internal.tablefeatures.TableFeatures.TABLE_FEATURES;
import static java.util.Collections.emptySet;
import static java.util.stream.Collectors.toSet;

import static io.delta.kernel.internal.util.VectorUtils.buildArrayValue;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.ColumnVectorAdapter;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.internal.tablefeatures.TableFeature;
import io.delta.kernel.internal.tablefeatures.TableFeatures;
import io.delta.kernel.internal.util.Tuple2;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.types.ArrayType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import java.io.InvalidObjectException;
import java.io.ObjectInputStream;
import java.io.Serializable;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.HashSet;
import java.util.LinkedHashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/**
 * Protocol for a Delta table: reader/writer versions and feature-name sets.
 */
public final class Protocol implements Serializable {
    private static final long serialVersionUID = 1L;

    /**
     * Helper method to get the Protocol from the row representation.
     *
     * @param row Row representation of the Protocol.
     * @return the Protocol object
     */
    public static Protocol fromRow(Row row) {
        Objects.requireNonNull(row);
        Set<String> readerFeatures =
            row.isNullAt(2)
                ? Collections.emptySet()
                : Collections.unmodifiableSet(
                    new LinkedHashSet<>(VectorUtils.toJavaList(row.getArray(2))));
        Set<String> writerFeatures =
            row.isNullAt(3)
                ? Collections.emptySet()
                : Collections.unmodifiableSet(
                    new LinkedHashSet<>(VectorUtils.toJavaList(row.getArray(3))));
        return new Protocol(row.getInt(0), row.getInt(1), readerFeatures, writerFeatures);
    }

    public static final StructType FULL_SCHEMA =
        new StructType()
            .add("minReaderVersion", IntegerType.INTEGER, false /* nullable */)
            .add("minWriterVersion", IntegerType.INTEGER, false /* nullable */)
            .add("readerFeatures", new ArrayType(StringType.STRING, false /* contains null */))
            .add("writerFeatures", new ArrayType(StringType.STRING, false /* contains null */));

    private final io.delta.unified_kernel.Snapshot.Protocol value;

    /** Construct a Protocol with reader/writer versions and empty feature sets. */
    public Protocol(int minReaderVersion, int minWriterVersion) {
        this(minReaderVersion, minWriterVersion, Collections.emptySet(), Collections.emptySet());
    }

    /** Construct a {@code Protocol} with feature sets copied in their supplied iteration order. */
    public Protocol(
            int minReaderVersion,
            int minWriterVersion,
            Set<String> readerFeatures,
            Set<String> writerFeatures) {
        this(new io.delta.unified_kernel.Snapshot.Protocol(
            minReaderVersion, minWriterVersion, readerFeatures, writerFeatures));
    }

    private Protocol(io.delta.unified_kernel.Snapshot.Protocol value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps the immutable protocol without copying its feature sets. */
    public static Protocol fromKernel(io.delta.unified_kernel.Snapshot.Protocol value) {
        return new Protocol(value);
    }

    /** Returns the underlying immutable protocol. */
    public io.delta.unified_kernel.Snapshot.Protocol toKernel() { return value; }

    /** Serialization proxy for the non-serializable Unified protocol value. */
    private static final class SerializableProtocol implements Serializable {
        private static final long serialVersionUID = 1L;

        private final int minReaderVersion;
        private final int minWriterVersion;
        private final Set<String> readerFeatures;
        private final Set<String> writerFeatures;

        SerializableProtocol(Protocol protocol) {
            this.minReaderVersion = protocol.getMinReaderVersion();
            this.minWriterVersion = protocol.getMinWriterVersion();
            this.readerFeatures = new LinkedHashSet<>(protocol.getReaderFeatures());
            this.writerFeatures = new LinkedHashSet<>(protocol.getWriterFeatures());
        }

        private Object readResolve() {
            return new Protocol(
                minReaderVersion, minWriterVersion, readerFeatures, writerFeatures);
        }
    }

    private Object writeReplace() {
        return new SerializableProtocol(this);
    }

    private void readObject(ObjectInputStream stream) throws InvalidObjectException {
        throw new InvalidObjectException("Use SerializableProtocol");
    }

    public static Protocol fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.actions.Protocol javaKernel) {
        if (javaKernel == null) {
            return null;
        }
        return new Protocol(
            javaKernel.getMinReaderVersion(),
            javaKernel.getMinWriterVersion(),
            javaKernel.getReaderFeatures(),
            javaKernel.getWriterFeatures());
    }

    public kerneljvm.io.delta.kernel.internal.actions.Protocol toJavaKernel() {
        return new kerneljvm.io.delta.kernel.internal.actions.Protocol(
            getMinReaderVersion(), getMinWriterVersion(), getReaderFeatures(), getWriterFeatures());
    }

    public int getMinReaderVersion() {
        return value.minReaderVersion();
    }

    public int getMinWriterVersion() {
        return value.minWriterVersion();
    }

    public Set<String> getReaderFeatures() {
        return value.readerFeatures();
    }

    public Set<String> getWriterFeatures() {
        return value.writerFeatures();
    }

    public Set<String> getReaderAndWriterFeatures() {
        Set<String> all = new HashSet<>();
        all.addAll(getReaderFeatures());
        all.addAll(getWriterFeatures());
        return all;
    }

    public boolean supportsReaderFeatures() {
        return TableFeatures.supportsReaderFeatures(getMinReaderVersion());
    }

    public boolean supportsWriterFeatures() {
        return TableFeatures.supportsWriterFeatures(getMinWriterVersion());
    }

    // == Table-feature interaction ============================================

    /** @return whether this protocol supports the given table feature. */
    public boolean supportsFeature(TableFeature feature) {
        Objects.requireNonNull(feature, "feature");
        if (feature.isReaderWriterFeature()) {
            if (supportsReaderFeatures()) {
                return getReaderFeatures().contains(feature.featureName());
            }
            return feature.minReaderVersion() <= getMinReaderVersion();
        }
        if (supportsWriterFeatures()) {
            return getWriterFeatures().contains(feature.featureName());
        }
        return feature.minWriterVersion() <= getMinWriterVersion();
    }

    /**
     * Get the set of features that are implicitly supported by the protocol. Features are
     * implicitly supported if the reader and/or writer version is less than the versions that
     * supports the explicit features specified in `readerFeatures` and `writerFeatures` sets.
     * Examples:
     *
     * <p>
     *
     * <ul>
     *   <li>(minRV = 1, minWV = 7, readerFeatures=[], writerFeatures=[domainMetadata]) results in
     *       []
     *   <li>(minRV = 1, minWV = 3) results in [appendOnly, invariants, checkConstraints]
     *   <li>(minRV = 3, minWV = 7, readerFeatures=[v2Checkpoint], writerFeatures=[v2Checkpoint])
     *       results in []
     *   <li>(minRV = 2, minWV = 6) results in [appendOnly, invariants, checkConstraints,
     *       changeDataFeed, generatedColumns, columnMapping, identityColumns]
     * </ul>
     */
    public Set<TableFeature> getImplicitlySupportedFeatures() {
        if (supportsReaderFeatures() && supportsWriterFeatures()) {
            return emptySet();
        } else {
            return TABLE_FEATURES.stream()
                .filter(f -> !supportsReaderFeatures()
                    && f.minReaderVersion() <= getMinReaderVersion())
                .filter(f -> !supportsWriterFeatures()
                    && f.minWriterVersion() <= getMinWriterVersion())
                .collect(Collectors.toSet());
        }
    }

    /**
     * Get the set of features that are explicitly supported by the protocol. Features are
     * explicitly supported if they are present in the `readerFeatures` and/or `writerFeatures`
     * sets. Examples:
     *
     * <p>
     *
     * <ul>
     *   <li>(minRV = 1, minWV = 7, writerFeatures=[appendOnly, invariants, checkConstraints])
     *       results in [appendOnly, invariants, checkConstraints]
     *   <li>(minRV = 3, minWV = 7, readerFeatures = [columnMapping], writerFeatures=[columnMapping,
     *       invariants]) results in [columnMapping, invariants]
     *   <li>(minRV = 1, minWV = 2, readerFeatures = [], writerFeatures=[]) results in []
     * </ul>
     *
     * @throws io.delta.kernel.exceptions.UnsupportedTableFeatureException if any table features in
     *     the protocol's list of readerFeatures or writerFeatures are unsupported by Kernel
     */
    public Set<TableFeature> getExplicitlySupportedFeatures() {
        return Stream.of(getReaderFeatures(), getWriterFeatures())
            .flatMap(Set::stream)
            // if a feature is not known, will throw an exception
            .map(TableFeatures::getTableFeature)
            .collect(Collectors.toSet());
    }

    /**
     * Get the set of features that are both implicitly and explicitly supported by the protocol.
     * Usually, the protocol has either implicit or explicit features, but not both. This API
     * provides a way to get all enabled features.
     *
     * @throws io.delta.kernel.exceptions.UnsupportedTableFeatureException if any table features in
     *     the protocol's list of readerFeatures or writerFeatures are unsupported by Kernel
     */
    public Set<TableFeature> getImplicitlyAndExplicitlySupportedFeatures() {
        Set<TableFeature> supportedFeatures = new HashSet<>();
        supportedFeatures.addAll(getImplicitlySupportedFeatures());
        supportedFeatures.addAll(getExplicitlySupportedFeatures());
        return supportedFeatures;
    }

    /**
     * Get the set of reader writer features that are both implicitly and explicitly supported by
     * the protocol. Usually, the protocol has either implicit or explicit features, but not both.
     * This API provides a way to get all enabled reader writer features. It doesn't return any
     * writer only features.
     */
    public Set<TableFeature> getImplicitlyAndExplicitlySupportedReaderWriterFeatures() {
        return Stream.concat(
                // implicit supported features
                TABLE_FEATURES.stream()
                    .filter(
                        f ->
                            !supportsReaderFeatures()
                                && f.minReaderVersion() <= this.getMinReaderVersion()),
                // explicitly supported features
                getReaderFeatures().stream().map(TableFeatures::getTableFeature))
            .collect(toSet());
    }

    /**
     * @return a {@code Protocol} parsed from row {@code rowId} of {@code vector}.
     *
     */
    public static Protocol fromColumnVector(ColumnVector vector, int rowId) {
        return fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.actions.Protocol.fromColumnVector(
                ColumnVectorAdapter.unwrap(vector), rowId));
    }

    /** Create a new {@link Protocol} object with the given {@link TableFeature} supported. */
    public Protocol withFeatures(Iterable<TableFeature> newFeatures) {
        Protocol result = this;
        for (TableFeature feature : newFeatures) {
            result = result.withFeature(feature);
        }
        return result;
    }

    /**
     * Get a new Protocol object that has `feature` supported. Writer-only features will be added to
     * `writerFeatures` field, and reader-writer features will be added to `readerFeatures` and
     * `writerFeatures` fields.
     *
     * <p>If `feature` is already implicitly supported in the current protocol's legacy reader or
     * writer protocol version, the new protocol will not modify the original protocol version,
     * i.e., the feature will not be explicitly added to the protocol's `readerFeatures` or
     * `writerFeatures`. This is to avoid unnecessary protocol upgrade for feature that it already
     * supports.
     *
     * <p>Examples:
     *
     * <ul>
     *   <li>current protocol (2, 5) and new feature to add 'invariants` result in (2, 5) as this
     *       protocol already supports 'invariants' implicitly.
     *   <li>current protocol is (1, 7, writerFeature='rowTracking,domainMetadata' and the new
     *       feature to add is 'appendOnly' results in (1, 7,
     *       writerFeature='rowTracking,domainMetadata,appendOnly')
     *   <li>current protocol is (1, 7, writerFeature='rowTracking,domainMetadata' and the new
     *       feature to add is 'columnMapping' results in throwing UnsupportedOperationException as
     *       'columnMapping' requires higher reader version (2) than the current protocol's reader
     *       version (1).
     * </ul>
     */
    public Protocol withFeature(TableFeature feature) {
        // Add required dependencies of the feature
        Protocol protocolWithDependencies = withFeatures(feature.requiredFeatures());

        if (feature.minReaderVersion() > protocolWithDependencies.getMinReaderVersion()) {
            throw new UnsupportedOperationException(
                "TableFeature requires higher reader protocol version");
        }

        if (feature.minWriterVersion() > protocolWithDependencies.getMinWriterVersion()) {
            throw new UnsupportedOperationException(
                "TableFeature requires higher writer protocol version");
        }

        boolean shouldAddToReaderFeatures =
            feature.isReaderWriterFeature()
                &&
                // protocol already has support for `readerFeatures` set and the new feature
                // can be explicitly added to the protocol's `readerFeatures`
                supportsReaderFeatures();

        Set<String> newReaderFeatures = protocolWithDependencies.getReaderFeatures();
        Set<String> newWriterFeatures = protocolWithDependencies.getWriterFeatures();

        if (shouldAddToReaderFeatures) {
            newReaderFeatures = new HashSet<>(protocolWithDependencies.getReaderFeatures());
            newReaderFeatures.add(feature.featureName());
        }

        if (supportsWriterFeatures()) {
            newWriterFeatures = new HashSet<>(protocolWithDependencies.getWriterFeatures());
            newWriterFeatures.add(feature.featureName());
        }

        return new Protocol(
            protocolWithDependencies.getMinReaderVersion(),
            protocolWithDependencies.getMinWriterVersion(),
            newReaderFeatures,
            newWriterFeatures);
    }

    /**
     * Determine whether this protocol can be safely upgraded to a new protocol `to`. This means all
     * features supported by this protocol are supported by `to`.
     *
     * <p>Examples regarding feature status:
     *
     * <ul>
     *   <li>`[appendOnly]` to `[appendOnly]` results in allowed.
     *   <li>`[appendOnly, changeDataFeed]` to `[appendOnly]` results in not allowed.
     * </ul>
     */
    public boolean canUpgradeTo(Protocol to) {
        return to.getImplicitlyAndExplicitlySupportedFeatures()
            .containsAll(this.getImplicitlyAndExplicitlySupportedFeatures());
    }

    /**
     * Protocol normalization is the process of converting a table features protocol to the weakest
     * possible form. This primarily refers to converting a table features protocol to a legacy
     * protocol. A Table Features protocol can be represented with the legacy representation only
     * when the features set of the former exactly matches a legacy protocol.
     *
     * <p>Normalization can also decrease the reader version of a table features protocol when it is
     * higher than necessary.
     *
     * <p>For example:
     *
     * <ul>
     *   <li>(1, 7, AppendOnly, Invariants, CheckConstraints) results in (1, 3)
     *   <li>(3, 7, RowTracking) results in (1, 7, RowTracking)
     * </ul>
     */
    public Protocol normalized() {
        // Normalization can only be applied to table feature protocols.
        if (!isFeatureProtocol()) {
            return this;
        }

        Tuple2<Integer, Integer> versions =
            TableFeatures.minimumRequiredVersions(getExplicitlySupportedFeatures());
        int requiredReaderVersion = versions._1;
        int requiredWriterVersion = versions._2;
        Protocol newProtocol = new Protocol(requiredReaderVersion, requiredWriterVersion);

        if (this.getImplicitlyAndExplicitlySupportedFeatures()
            .equals(newProtocol.getImplicitlyAndExplicitlySupportedFeatures())) {
            return newProtocol;
        } else {
            // means we have some feature that is added after table feature support.
            // Whatever the feature (reader or readerWriter), it is always going to
            // have minWriterVersion as 7. Required minReaderVersion
            // should be based on the supported features.
            return new Protocol(
                requiredReaderVersion, TableFeatures.TABLE_FEATURES_MIN_WRITER_VERSION)
                .withFeatures(getExplicitlySupportedFeatures());
        }
    }

    /**
     * Protocol denormalization is the process of converting a legacy protocol to the equivalent
     * table features protocol. This is the inverse of protocol normalization. It can be used to
     * allow operations on legacy protocols that yield results which cannot be represented anymore
     * by a legacy protocol. For example
     *
     * <ul>
     *   <li>(1, 3) results in (1, 7, readerFeatures=[], writerFeatures=[appendOnly, invariants,
     *       checkConstraints])
     *   <li>(2, 5) results in (2, 7, readerFeatures=[], writerFeatures=[appendOnly, invariants,
     *       checkConstraints, changeDataFeed, generatedColumns, columnMapping])
     * </ul>
     */
    public Protocol denormalized() {
        // Denormalization can only be applied to legacy protocols.
        if (!isLegacyProtocol()) {
            return this;
        }

        Tuple2<Integer, Integer> versions =
            TableFeatures.minimumRequiredVersions(getImplicitlySupportedFeatures());
        int requiredReaderVersion = versions._1;

        return new Protocol(requiredReaderVersion, TableFeatures.TABLE_FEATURES_MIN_WRITER_VERSION)
            .withFeatures(getImplicitlySupportedFeatures());
    }

    /**
     * Helper method that applies both denormalization and normalization. This can be used to
     * normalize invalid legacy protocols such as (2, 3), (1, 5). A legacy protocol is invalid when
     * the version numbers are higher than required to support the implied feature set.
     */
    public Protocol denormalizedNormalized() {
        return this.denormalized().normalized();
    }

    /**
     * Merge this protocol with multiple `protocols` to have the highest reader and writer versions
     * plus all explicitly and implicitly supported features.
     */
    public Protocol merge(Protocol... others) {
        List<Protocol> protocols = new ArrayList<>();
        protocols.add(this);
        protocols.addAll(Arrays.asList(others));

        int mergedReaderVersion =
            protocols.stream().mapToInt(Protocol::getMinReaderVersion).max().orElse(0);

        int mergedWriterVersion =
            protocols.stream().mapToInt(Protocol::getMinWriterVersion).max().orElse(0);

        Set<String> mergedReaderFeatures =
            protocols.stream().flatMap(p -> p.getReaderFeatures().stream())
                .collect(Collectors.toSet());

        Set<String> mergedWriterFeatures =
            protocols.stream().flatMap(p -> p.getWriterFeatures().stream())
                .collect(Collectors.toSet());

        Set<TableFeature> mergedImplicitFeatures =
            protocols.stream()
                .flatMap(p -> p.getImplicitlySupportedFeatures().stream())
                .collect(Collectors.toSet());

        Protocol mergedProtocol =
            new Protocol(
                    mergedReaderVersion,
                    mergedWriterVersion,
                    mergedReaderFeatures,
                    mergedWriterFeatures)
                .withFeatures(mergedImplicitFeatures);

        // The merged protocol is always normalized in order to represent the protocol
        // with the weakest possible form. This enables backward compatibility.
        // This is preceded by a denormalization step. This allows to fix invalid legacy Protocols.
        // For example, (2, 3) is normalized to (1, 3). This is because there is no legacy feature
        // in the set with reader version 2 unless the writer version is at least 5.
        return mergedProtocol.denormalizedNormalized();
    }

    /**
     * Encode as a {@link Row} object with the schema {@link Protocol#FULL_SCHEMA}. Write any empty
     * `readerFeatures` and `writerFeatures` as null.
     *
     * @return {@link Row} object with the schema {@link Protocol#FULL_SCHEMA}
     */
    public Row toRow() {
        Map<Integer, Object> protocolMap = new HashMap<>();
        protocolMap.put(0, getMinReaderVersion());
        protocolMap.put(1, getMinWriterVersion());
        if (supportsReaderFeatures()) {
            protocolMap.put(2,
                buildArrayValue(new ArrayList<>(getReaderFeatures()), StringType.STRING));
        }
        if (supportsWriterFeatures()) {
            protocolMap.put(3,
                buildArrayValue(new ArrayList<>(getWriterFeatures()), StringType.STRING));
        }

        return new GenericRow(Protocol.FULL_SCHEMA, protocolMap);
    }

    /** is the protocol a legacy protocol, i.e before (3, 7) */
    private boolean isLegacyProtocol() {
        return !supportsReaderFeatures() && !supportsWriterFeatures();
    }

    /** is the protocol a table feature protocol, i.e after (3, 7) */
    private boolean isFeatureProtocol() {
        // checking for writer feature support is enough as we have
        // writerOnly or readerWriter features, but no readerOnly features.
        return supportsWriterFeatures();
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof Protocol)) {
            return false;
        }
        Protocol that = (Protocol) other;
        return getMinReaderVersion() == that.getMinReaderVersion()
            && getMinWriterVersion() == that.getMinWriterVersion()
            && Objects.equals(getReaderFeatures(), that.getReaderFeatures())
            && Objects.equals(getWriterFeatures(), that.getWriterFeatures());
    }

    @Override
    public int hashCode() {
        return Objects.hash(
            getMinReaderVersion(), getMinWriterVersion(), getReaderFeatures(), getWriterFeatures());
    }

    @Override
    public String toString() {
        return "Protocol{"
            + "minReaderVersion=" + getMinReaderVersion()
            + ", minWriterVersion=" + getMinWriterVersion()
            + ", readerFeatures=" + getReaderFeatures()
            + ", writerFeatures=" + getWriterFeatures()
            + '}';
    }
}
