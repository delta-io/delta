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

package io.delta.kernel.internal.write;

import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;
import io.delta.unified_kernel.internal.ArrowAllocators;

import io.delta.kernel.utils.DataFileStatus;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.complex.impl.UnionMapWriter;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.Text;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

/**
 * Builds an Arrow batch matching the Rust kernel's {@code BASE_ADD_FILES_SCHEMA}
 * and exports it via the Arrow C Data Interface as an {@link ArrowFFIData}
 * ready to hand to a backend's {@code get_engine_data} entry point.
 *
 * <p>Engine-agnostic: this class produces only an Arrow C-data pair (one
 * {@code FFI_ArrowArray} + one {@code FFI_ArrowSchema}). The JNR backend wraps
 * the pair in its own engine-data handle. The kernel then expands these rows into full
 * {@code add} log actions during commit, filling in {@code dataChange},
 * {@code baseRowId}, {@code defaultRowCommitVersion}, and the dynamic
 * {@code stats} sub-fields itself.
 *
 * <p>Schema (matches Rust {@code delta_kernel::transaction::BASE_ADD_FILES_SCHEMA}):
 * <ul>
 *   <li>{@code path}: LargeUtf8 (not nullable)</li>
 *   <li>{@code partitionValues}: Map&lt;Utf8, Utf8&gt; (nullable; values may be null inside
 *       the map for null partition values)</li>
 *   <li>{@code size}: Int64 (not nullable)</li>
 *   <li>{@code modificationTime}: Int64 (not nullable)</li>
 *   <li>{@code stats}: Struct{ numRecords: Int64 } (nullable)</li>
 * </ul>
 *
 * <p>{@code stats.nullCount}, {@code stats.minValues}, {@code stats.maxValues}, and
 * {@code stats.tightBounds} are intentionally omitted from the engine-supplied schema. The
 * kernel constructs them dynamically from the table's data schema and stats configuration. An
 * engine that wants those populated supplies them through {@code DataFileStatistics} on the
 * shaded write path; the FFI path carries {@code numRecords} only.
 */
public final class ActionRowConverter {

    /** The Arrow schema this converter produces. */
    public static final Schema ADD_FILE_SCHEMA;

    static {
        Field path = new Field(
            "path", FieldType.notNullable(ArrowType.LargeUtf8.INSTANCE), null);
        Field size = new Field(
            "size", FieldType.notNullable(new ArrowType.Int(64, true)), null);
        Field modTime = new Field(
            "modificationTime", FieldType.notNullable(new ArrowType.Int(64, true)), null);

        Field partitionValuesKeyField = new Field(
            "key", FieldType.notNullable(new ArrowType.Utf8()), null);
        Field partitionValuesValueField = new Field(
            "value", FieldType.nullable(new ArrowType.Utf8()), null);
        Field partitionValues = new Field(
            "partitionValues",
            FieldType.nullable(new ArrowType.Map(false)),
            List.of(new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                List.of(partitionValuesKeyField, partitionValuesValueField))));

        Field numRecords = new Field(
            "numRecords", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field stats = new Field(
            "stats",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            Arrays.asList(numRecords));

        ADD_FILE_SCHEMA = new Schema(
            Arrays.asList(path, partitionValues, size, modTime, stats),
            new HashMap<>());
    }

    private ActionRowConverter() {} // utility class

    // === Typed entry points =========================================================

    /**
     * Convert dropin {@link DataFileStatus} entries plus a parallel list of partition value
     * maps into an {@link ArrowFFIData} suitable for a backend's {@code get_engine_data}.
     *
     * <p>{@code numRecords} is read from each file's {@link DataFileStatus#getStatistics()};
     * absent statistics leave the nullable {@code stats} struct unset.
     *
     * @param files                   per-file metadata.
     * @param partitionValuesPerFile  partition values for each file, parallel to
     *                                {@code files}. Use an empty map for unpartitioned files.
     * @return Arrow C-data pair ready for backend wrapping into engine data.
     * @throws IllegalArgumentException if the two lists have different sizes.
     */
    public static ArrowFFIData buildArrowBatch(
            List<DataFileStatus> files,
            List<Map<String, String>> partitionValuesPerFile) {
        return buildArrowBatch(files, partitionValuesPerFile, null);
    }

    /**
     * Converts files using the borrowed allocator, or the default allocator if null. The parent
     * is never closed and must outlive the returned export and all native references to it.
     */
    public static ArrowFFIData buildArrowBatch(
            List<DataFileStatus> files,
            List<Map<String, String>> partitionValuesPerFile,
            BufferAllocator parent) {

        int count = files.size();
        if (partitionValuesPerFile.size() != count) {
            throw new IllegalArgumentException(
                "files and partitionValuesPerFile must have the same length; got files="
                    + count + ", partitionValuesPerFile=" + partitionValuesPerFile.size());
        }

        String[] paths = new String[count];
        long[] sizes = new long[count];
        long[] modTimes = new long[count];
        @SuppressWarnings("unchecked")
        Map<String, String>[] partVals = new Map[count];
        Long[] numRecords = new Long[count];

        for (int i = 0; i < count; i++) {
            DataFileStatus f = files.get(i);
            paths[i] = f.getPath();
            sizes[i] = f.getSize();
            modTimes[i] = f.getModificationTime();
            partVals[i] = partitionValuesPerFile.get(i);
            numRecords[i] = f.getStatistics()
                .map(stats -> stats.getNumRecords())
                .orElse(null);
        }

        return buildArrowBatch(paths, sizes, modTimes, partVals, numRecords, parent);
    }

    /**
     * Lower-level entry for callers that already have file metadata decomposed into parallel
     * arrays. Useful when bridging from non-{@code DataFileStatus} sources (e.g.
     * engine-internal write commit messages).
     *
     * <p>All five arrays must have the same length; mismatched lengths throw
     * {@link IllegalArgumentException}. A null {@code numRecords[i]} leaves that row's
     * {@code stats} struct unset; a non-null value records the row count (including {@code 0L}).
     *
     * @param partitionValues entries may be empty maps but not null. Null values inside the
     *                        map ARE allowed (encode null partition values).
     */
    public static ArrowFFIData buildArrowBatch(
            String[] paths,
            long[] sizes,
            long[] modificationTimes,
            Map<String, String>[] partitionValues,
            Long[] numRecords) {
        return buildArrowBatch(paths, sizes, modificationTimes, partitionValues, numRecords, null);
    }

    /**
     * Converts decomposed file metadata using a borrowed allocator, or the default if null. The
     * parent is never closed and must outlive the export and all native references to it.
     */
    public static ArrowFFIData buildArrowBatch(
            String[] paths,
            long[] sizes,
            long[] modificationTimes,
            Map<String, String>[] partitionValues,
            Long[] numRecords,
            BufferAllocator parent) {

        int count = paths.length;
        if (sizes.length != count
                || modificationTimes.length != count
                || partitionValues.length != count
                || numRecords.length != count) {
            throw new IllegalArgumentException(
                "All arrays must have the same length; got paths=" + count
                + ", sizes=" + sizes.length
                + ", modificationTimes=" + modificationTimes.length
                + ", partitionValues=" + partitionValues.length
                + ", numRecords=" + numRecords.length);
        }

        try (var exportAllocator = ArrowAllocators.forExport(parent, "ActionRowConverter");
             VectorSchemaRoot root = VectorSchemaRoot.create(
                 ADD_FILE_SCHEMA, exportAllocator.allocator())) {

            LargeVarCharVector pathVec = (LargeVarCharVector) root.getVector("path");
            pathVec.allocateNew(count);

            MapVector partValsVec = (MapVector) root.getVector("partitionValues");
            partValsVec.allocateNew();
            UnionMapWriter mapWriter = partValsVec.getWriter();

            BigIntVector sizeVec = (BigIntVector) root.getVector("size");
            sizeVec.allocateNew(count);

            BigIntVector modTimeVec = (BigIntVector) root.getVector("modificationTime");
            modTimeVec.allocateNew(count);

            StructVector statsVec = (StructVector) root.getVector("stats");
            statsVec.allocateNew();
            BigIntVector numRecVec = (BigIntVector) statsVec.getChild("numRecords");
            numRecVec.allocateNew(count);

            for (int i = 0; i < count; i++) {
                pathVec.setSafe(i, paths[i].getBytes(StandardCharsets.UTF_8));

                mapWriter.setPosition(i);
                mapWriter.startMap();
                Map<String, String> pv = partitionValues[i] != null
                    ? partitionValues[i]
                    : Collections.emptyMap();
                for (Map.Entry<String, String> entry : pv.entrySet()) {
                    mapWriter.startEntry();
                    mapWriter.key().varChar().writeVarChar(new Text(entry.getKey()));
                    if (entry.getValue() != null) {
                        mapWriter.value().varChar().writeVarChar(new Text(entry.getValue()));
                    }
                    mapWriter.endEntry();
                }
                mapWriter.endMap();

                sizeVec.set(i, sizes[i]);
                modTimeVec.set(i, modificationTimes[i]);

                if (numRecords[i] == null) {
                    statsVec.setNull(i);
                } else {
                    numRecVec.set(i, numRecords[i]);
                    statsVec.setIndexDefined(i);
                }
            }

            statsVec.setValueCount(count);
            partValsVec.setValueCount(count);
            root.setRowCount(count);

            return ArrowFFIData.exportFfiBatch(exportAllocator.allocator(), root);
        }
    }
}
