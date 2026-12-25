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

import static io.delta.kernel.internal.util.InternalUtils.relativizePath;
import static io.delta.kernel.internal.util.PartitionUtils.serializePartitionMap;
import static io.delta.kernel.internal.util.Preconditions.checkArgument;
import static io.delta.kernel.internal.util.VectorUtils.toJavaMap;

import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.expressions.Literal;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.*;
import io.delta.kernel.utils.DataFileStatus;
import java.net.URI;
import java.util.*;

/** Delta log action representing an `AddFile` */
public class AddFile extends RowBackedAction {

    /* We conditionally read this field based on the query filter */
    private static final StructField JSON_STATS_FIELD =
        new StructField("stats", StringType.STRING, true /* nullable */);

    /**
     * Schema of the {@code add} action in the Delta Log without stats. Used for constructing table
     * snapshot to read data from the table.
     */
    public static final StructType SCHEMA_WITHOUT_STATS =
        new StructType()
            .add("path", StringType.STRING, false /* nullable */)
            .add(
                "partitionValues",
                new MapType(StringType.STRING, StringType.STRING, true),
                false /* nullable*/)
            .add("size", LongType.LONG, false /* nullable*/)
            .add("modificationTime", LongType.LONG, false /* nullable*/)
            .add("dataChange", BooleanType.BOOLEAN, false /* nullable*/)
            .add("deletionVector", DeletionVectorDescriptor.READ_SCHEMA, true /* nullable */)
            .add(
                "tags",
                new MapType(StringType.STRING, StringType.STRING, true /* valueContainsNull */),
                true /* nullable */)
            .add("baseRowId", LongType.LONG, true /* nullable */)
            .add("defaultRowCommitVersion", LongType.LONG, true /* nullable */);

    public static final StructType SCHEMA_WITH_STATS = SCHEMA_WITHOUT_STATS.add(JSON_STATS_FIELD);

    /** Full schema of the {@code add} action in the Delta Log. */
    public static final StructType FULL_SCHEMA = SCHEMA_WITH_STATS;

    // There are more fields which are added when row-id tracking and clustering is enabled.
    // When Kernel starts supporting row-ids and clustering, we should add those fields here.

    /**
     * Utility to generate {@link AddFile} action instance from the given {@link DataFileStatus} and
     * partition values.
     */
    public static AddFile convertDataFileStatus(
            StructType physicalSchema,
            URI tableRoot,
            DataFileStatus dataFileStatus,
            Map<String, Literal> partitionValues,
            boolean dataChange,
            Map<String, String> tags,
            Optional<Long> baseRowId,
            Optional<Long> defaultRowCommitVersion,
            Optional<DeletionVectorDescriptor> deletionVectorDescriptor) {
        Optional<MapValue> tagMapValue =
            !tags.isEmpty()
                ? Optional.of(VectorUtils.stringStringMapValue(tags))
                : Optional.empty();
        Row row =
            createAddFileRow(
                physicalSchema,
                relativizePath(new Path(dataFileStatus.getPath()), tableRoot).toUri().toString(),
                serializePartitionMap(partitionValues),
                dataFileStatus.getSize(),
                dataFileStatus.getModificationTime(),
                dataChange,
                deletionVectorDescriptor,
                tagMapValue, // tags
                baseRowId,
                defaultRowCommitVersion,
                dataFileStatus.getStatistics());

        return new AddFile(row);
    }

    /** Utility to generate an 'AddFile' row from the given fields. */
    public static Row createAddFileRow(
            StructType physicalSchema,
            String path,
            MapValue partitionValues,
            long size,
            long modificationTime,
            boolean dataChange,
            Optional<DeletionVectorDescriptor> deletionVector,
            Optional<MapValue> tags,
            Optional<Long> baseRowId,
            Optional<Long> defaultRowCommitVersion,
            Optional<DataFileStatistics> stats) {

        checkArgument(path != null, "path is not nullable");
        checkArgument(partitionValues != null, "partitionValues is not nullable");

        return createAddFileRowWithStatsJson(
            path,
            partitionValues,
            size,
            modificationTime,
            dataChange,
            deletionVector,
            tags,
            baseRowId,
            defaultRowCommitVersion,
            stats.map(stat -> stat.serializeAsJson(physicalSchema)));
    }

    /** Utility to generate an 'AddFile' row from fields with pre-serialized stats JSON. */
    public static Row createAddFileRowWithStatsJson(
            String path,
            MapValue partitionValues,
            long size,
            long modificationTime,
            boolean dataChange,
            Optional<DeletionVectorDescriptor> deletionVector,
            Optional<MapValue> tags,
            Optional<Long> baseRowId,
            Optional<Long> defaultRowCommitVersion,
            Optional<String> statsJson) {

        checkArgument(path != null, "path is not nullable");
        checkArgument(partitionValues != null, "partitionValues is not nullable");

        Map<Integer, Object> fields = new HashMap<>();
        fields.put(FULL_SCHEMA.indexOf("path"), path);
        fields.put(FULL_SCHEMA.indexOf("partitionValues"), partitionValues);
        fields.put(FULL_SCHEMA.indexOf("size"), size);
        fields.put(FULL_SCHEMA.indexOf("modificationTime"), modificationTime);
        fields.put(FULL_SCHEMA.indexOf("dataChange"), dataChange);
        deletionVector.ifPresent(
            dv -> fields.put(FULL_SCHEMA.indexOf("deletionVector"), dv.toRow()));
        tags.ifPresent(value -> fields.put(FULL_SCHEMA.indexOf("tags"), value));
        baseRowId.ifPresent(value -> fields.put(FULL_SCHEMA.indexOf("baseRowId"), value));
        defaultRowCommitVersion.ifPresent(
            value -> fields.put(FULL_SCHEMA.indexOf("defaultRowCommitVersion"), value));
        statsJson.ifPresent(value -> fields.put(FULL_SCHEMA.indexOf("stats"), value));

        return new GenericRow(FULL_SCHEMA, fields);
    }

    ////////////////////////////////////
    // Constructor and Member Methods //
    ////////////////////////////////////

    /** Constructs an {@link AddFile} action from the given {@link Row}. */
    public AddFile(Row row) {
        super(GenericRow.copyOf(Objects.requireNonNull(row, "row")));
    }

    public String getPath() {
        return row.getString(getFieldIndex("path"));
    }

    public MapValue getPartitionValues() {
        return row.getMap(getFieldIndex("partitionValues"));
    }

    public long getSize() {
        return row.getLong(getFieldIndex("size"));
    }

    public long getModificationTime() {
        return row.getLong(getFieldIndex("modificationTime"));
    }

    public boolean getDataChange() {
        return row.getBoolean(getFieldIndex("dataChange"));
    }

    public Optional<DeletionVectorDescriptor> getDeletionVector() {
        int index = getFieldIndex("deletionVector");
        return Optional.ofNullable(
            row.isNullAt(index) ? null : DeletionVectorDescriptor.fromRow(row.getStruct(index)));
    }

    public Optional<MapValue> getTags() {
        int index = getFieldIndex("tags");
        return Optional.ofNullable(row.isNullAt(index) ? null : row.getMap(index));
    }

    public Optional<String> getStatsJson() {
        Optional<Integer> statsIndexOpt = getFieldIndexOpt("stats");
        return statsIndexOpt.map(
            index -> {
                if (row.isNullAt(index)) {
                    return null;
                }
                return row.getString(index);
            });
    }

    public Optional<Long> getBaseRowId() {
        int index = getFieldIndex("baseRowId");
        return Optional.ofNullable(row.isNullAt(index) ? null : row.getLong(index));
    }

    public Optional<Long> getDefaultRowCommitVersion() {
        int index = getFieldIndex("defaultRowCommitVersion");
        return Optional.ofNullable(row.isNullAt(index) ? null : row.getLong(index));
    }

    public Optional<Long> getNumRecords() {
        return getFieldIndexOpt("stats")
            .flatMap(
                index ->
                    row.isNullAt(index)
                        ? Optional.empty()
                        : DataFileStatistics.getNumRecords(row.getString(index)));
    }

    /**
     * Returns the file statistics parsed from the stats JSON string using the provided schema. This
     * method deserializes the statistics JSON with full type information, ensuring that min/max
     * values and null counts are correctly typed according to the physical schema.
     *
     * @param physicalSchema the physical schema of the table, used to correctly parse and type the
     *     statistics values (min/max values and null counts)
     * @return an {@link Optional} containing the deserialized {@link DataFileStatistics} if the
     *     stats field is present and non-null, or {@link Optional#empty()} otherwise
     * @throws io.delta.kernel.exceptions.KernelException if the stats JSON is malformed or if
     *     values don't match the expected types from the schema
     * @see DataFileStatistics#deserializeFromJson(String, StructType) for details on the
     *     deserialization process
     */
    public Optional<DataFileStatistics> getStats(StructType physicalSchema) {
        return getFieldIndexOpt("stats")
            .flatMap(
                index ->
                    row.isNullAt(index)
                        ? Optional.empty()
                        : DataFileStatistics.deserializeFromJson(
                            row.getString(index), physicalSchema));
    }

    /** Returns a new {@link AddFile} with the provided baseRowId. */
    public AddFile withNewBaseRowId(long baseRowId) {
        return new AddFile(toRowWithOverriddenValue("baseRowId", baseRowId));
    }

    /** Returns a new {@link AddFile} with the provided defaultRowCommitVersion. */
    public AddFile withNewDefaultRowCommitVersion(long defaultRowCommitVersion) {
        return new AddFile(
            toRowWithOverriddenValue("defaultRowCommitVersion", defaultRowCommitVersion));
    }

    /**
     * Utility to generate a 'RemoveFile' action from this AddFile action.
     *
     * @param dataChange this will override the dataChange field in current AddFile
     * @param deletionTimestamp the deletion timestamp of the operation, this will override the
     *     modificationTime field in current AddFile
     */
    public Row toRemoveFileRow(boolean dataChange, Optional<Long> deletionTimestamp) {
        Map<Integer, Object> fieldMap = new HashMap<>();
        fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("path"), getPath());
        fieldMap.put(
            RemoveFile.FULL_SCHEMA.indexOf("deletionTimestamp"),
            deletionTimestamp.orElse(System.currentTimeMillis()));
        fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("dataChange"), dataChange);
        fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("extendedFileMetadata"), true);
        fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("partitionValues"), getPartitionValues());
        fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("size"), getSize());
        getStatsJson()
            .ifPresent(
                statsJson -> fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("stats"), statsJson));
        getTags().ifPresent(tags -> fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("tags"), tags));
        if (!row.isNullAt(getFieldIndex("deletionVector"))) {
            fieldMap.put(
                RemoveFile.FULL_SCHEMA.indexOf("deletionVector"),
                row.getStruct(getFieldIndex("deletionVector")));
        }
        getBaseRowId()
            .ifPresent(
                baseRowId -> fieldMap.put(RemoveFile.FULL_SCHEMA.indexOf("baseRowId"), baseRowId));
        getDefaultRowCommitVersion()
            .ifPresent(
                defaultRowCommitVersion ->
                    fieldMap.put(
                        RemoveFile.FULL_SCHEMA.indexOf("defaultRowCommitVersion"),
                        defaultRowCommitVersion));

        return new GenericRow(RemoveFile.FULL_SCHEMA, fieldMap);
    }

    @Override
    public String toString() {
        // No specific ordering is guaranteed for partitionValues and tags in the returned string
        StringBuilder sb = new StringBuilder();
        sb.append("AddFile{");
        sb.append("path='").append(getPath()).append('\'');
        sb.append(", partitionValues=").append(toJavaMap(getPartitionValues()));
        sb.append(", size=").append(getSize());
        sb.append(", modificationTime=").append(getModificationTime());
        sb.append(", dataChange=").append(getDataChange());
        sb.append(", deletionVector=").append(getDeletionVector());
        sb.append(", tags=").append(getTags().map(VectorUtils::toJavaMap));
        sb.append(", baseRowId=").append(getBaseRowId());
        sb.append(", defaultRowCommitVersion=").append(getDefaultRowCommitVersion());
        sb.append(", stats=").append(getStats(null).map(d -> d.serializeAsJson(null)).orElse(""));
        sb.append('}');
        return sb.toString();
    }

    @Override
    public boolean equals(Object obj) {
        if (this == obj) return true;
        if (!(obj instanceof AddFile)) return false;
        AddFile other = (AddFile) obj;

        // MapValue and DataFileStatistics don't implement equals(), so we need to convert
        // partitionValues and tags to Java Maps, and stats to strings to compare them
        return getSize() == other.getSize()
            && getModificationTime() == other.getModificationTime()
            && getDataChange() == other.getDataChange()
            && Objects.equals(getPath(), other.getPath())
            && Objects.equals(
                toJavaMap(getPartitionValues()), toJavaMap(other.getPartitionValues()))
            && Objects.equals(getDeletionVector(), other.getDeletionVector())
            && Objects.equals(
                getTags().map(VectorUtils::toJavaMap),
                other.getTags().map(VectorUtils::toJavaMap))
            && Objects.equals(getBaseRowId(), other.getBaseRowId())
            && Objects.equals(getDefaultRowCommitVersion(), other.getDefaultRowCommitVersion())
            && Objects.equals(getStats(null), other.getStats(null));
    }

    @Override
    public int hashCode() {
        // MapValue and DataFileStatistics don't implement hashCode(), so we need to convert
        // partitionValues and tags to Java Maps, and stats to strings to compute the hash code
        return Objects.hash(
            getPath(),
            toJavaMap(getPartitionValues()),
            getSize(),
            getModificationTime(),
            getDataChange(),
            getDeletionVector(),
            getTags().map(VectorUtils::toJavaMap),
            getBaseRowId(),
            getDefaultRowCommitVersion(),
            getStats(null));
    }
}
