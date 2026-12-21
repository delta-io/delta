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

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.BitVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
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
import java.util.Objects;

/**
 * Builds an Arrow batch matching the Rust kernel's {@code scan_row_schema} from
 * per-file remove metadata, then exports it via the Arrow C Data Interface as
 * an {@link ArrowFFIData} ready for a backend's {@code remove_files} primitive.
 *
 * <p>Engine-agnostic: each backend wraps the produced {@link ArrowFFIData} into
 * its own engine-data handle before passing it through to the kernel.
 *
 * <p>The kernel's {@code remove_files} expects engine data in the scan-row
 * shape (path / size / modificationTime / stats / deletionVector /
 * fileConstantValues nested struct) because the canonical remove path is "scan
 * a table, modify the selection vector to pick rows to delete, pass back".
 * This converter lets the action-row {@code commit(Engine,
 * CloseableIterable&lt;Row&gt;)} translator reshape engine-supplied
 * {@code remove} log actions (which carry partition values + DV at the top
 * level) into the scan-row layout (which puts partition values inside
 * {@code fileConstantValues}).
 *
 * <p>Schema (matches Rust {@code delta_kernel::scan::log_replay::SCAN_ROW_SCHEMA}):
 * <ul>
 *   <li>{@code path}: Utf8 (nullable in scan_row schema)</li>
 *   <li>{@code size}: Int64 (nullable)</li>
 *   <li>{@code modificationTime}: Int64 (nullable)</li>
 *   <li>{@code stats}: Utf8 (nullable; the JSON stats string from the original add)</li>
 *   <li>{@code deletionVector}: Struct(storageType, pathOrInlineDv, offset, sizeInBytes,
 *       cardinality) (nullable)</li>
 *   <li>{@code fileConstantValues}: Struct(partitionValues: Map&lt;Utf8,Utf8&gt;,
 *       baseRowId: Int64, defaultRowCommitVersion: Int64, tags: Map&lt;Utf8,Utf8&gt;,
 *       clusteringProvider: Utf8, dataChange: Bool) (nullable)</li>
 * </ul>
 *
 * <p>Remove actions carrying a {@link DvDescriptor} are emitted with the deletion-vector
 * struct populated from the descriptor; rows without a DV write a null struct.
 *
 * <p>The kernel's {@code build_remove_transform} re-stamps {@code dataChange} +
 * {@code deletionTimestamp} unconditionally during commit, so this converter writes a null
 * {@code fileConstantValues.dataChange} and no {@code deletionTimestamp}. Callers populating
 * from a log-remove row should pass {@code null} for fields that aren't present (e.g.
 * baseRowId for non-row-tracking tables); the kernel tolerates nulls and produces a
 * well-formed remove log action.
 */
public final class RemoveActionConverter {

    /** Arrow schema this converter produces. */
    public static final Schema SCAN_ROW_SCHEMA;

    static {
        Field path = new Field(
            "path", FieldType.nullable(new ArrowType.Utf8()), null);
        Field size = new Field(
            "size", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field modTime = new Field(
            "modificationTime", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field stats = new Field(
            "stats", FieldType.nullable(new ArrowType.Utf8()), null);

        // deletionVector struct: { storageType, pathOrInlineDv, offset, sizeInBytes, cardinality }
        Field dvStorageType = new Field(
            "storageType", FieldType.nullable(new ArrowType.Utf8()), null);
        Field dvPathOrInline = new Field(
            "pathOrInlineDv", FieldType.nullable(new ArrowType.Utf8()), null);
        Field dvOffset = new Field(
            "offset", FieldType.nullable(new ArrowType.Int(32, true)), null);
        Field dvSizeInBytes = new Field(
            "sizeInBytes", FieldType.nullable(new ArrowType.Int(32, true)), null);
        Field dvCardinality = new Field(
            "cardinality", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field deletionVector = new Field(
            "deletionVector",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            Arrays.asList(dvStorageType, dvPathOrInline, dvOffset, dvSizeInBytes, dvCardinality));

        // fileConstantValues struct: { partitionValues, baseRowId, defaultRowCommitVersion,
        //                              tags, clusteringProvider, dataChange }
        Field pvKey = new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null);
        Field pvValue = new Field("value", FieldType.nullable(new ArrowType.Utf8()), null);
        Field partitionValues = new Field(
            "partitionValues",
            FieldType.nullable(new ArrowType.Map(false)),
            List.of(new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                List.of(pvKey, pvValue))));
        Field baseRowId = new Field(
            "baseRowId", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field defaultRowCommitVersion = new Field(
            "defaultRowCommitVersion", FieldType.nullable(new ArrowType.Int(64, true)), null);
        Field tagsKey = new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null);
        Field tagsValue = new Field("value", FieldType.nullable(new ArrowType.Utf8()), null);
        Field tags = new Field(
            "tags",
            FieldType.nullable(new ArrowType.Map(false)),
            List.of(new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                List.of(tagsKey, tagsValue))));
        Field clusteringProvider = new Field(
            "clusteringProvider", FieldType.nullable(new ArrowType.Utf8()), null);
        Field dataChange = new Field(
            "dataChange", FieldType.nullable(ArrowType.Bool.INSTANCE), null);
        Field fileConstantValues = new Field(
            "fileConstantValues",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            Arrays.asList(partitionValues, baseRowId, defaultRowCommitVersion, tags,
                clusteringProvider, dataChange));

        SCAN_ROW_SCHEMA = new Schema(
            Arrays.asList(path, size, modTime, stats, deletionVector, fileConstantValues),
            new HashMap<>());
    }

    private RemoveActionConverter() {} // utility class

    /**
     * Carries one remove action's worth of fields, as projected from a log-remove Row by the
     * commit translator. All fields except {@code path} may be null/empty -- the kernel
     * tolerates nulls in scan-row data and re-stamps {@code dataChange}/{@code deletionTimestamp}
     * itself during commit.
     */
    public static final class RemoveFile {
        public final String path;
        public final Long size;                             // nullable
        public final Long modificationTime;                 // nullable
        public final String stats;                          // nullable JSON string
        public final Map<String, String> partitionValues;   // nullable; null entries allowed
        public final Long baseRowId;                        // nullable
        public final Long defaultRowCommitVersion;          // nullable
        public final Map<String, String> tags;              // nullable
        public final DvDescriptor deletionVector;           // nullable

        public RemoveFile(
                String path,
                Long size,
                Long modificationTime,
                String stats,
                Map<String, String> partitionValues,
                Long baseRowId,
                Long defaultRowCommitVersion,
                Map<String, String> tags,
                DvDescriptor deletionVector) {
            this.path = path;
            this.size = size;
            this.modificationTime = modificationTime;
            this.stats = stats;
            this.partitionValues = partitionValues;
            this.baseRowId = baseRowId;
            this.defaultRowCommitVersion = defaultRowCommitVersion;
            this.tags = tags;
            this.deletionVector = deletionVector;
        }

        /** Convenience: build a remove for a non-row-tracking, non-DV file with partition values. */
        public static RemoveFile of(String path, long size, long modTime, String stats,
                                    Map<String, String> partitionValues) {
            return new RemoveFile(path, size, modTime, stats, partitionValues,
                /* baseRowId = */ null,
                /* defaultRowCommitVersion = */ null,
                /* tags = */ null,
                /* deletionVector = */ null);
        }
    }

    /**
     * Sub-record for the deletionVector struct field. Mirrors shaded DeletionVectorDescriptor.
     *
     * <p>Per the Delta protocol:
     * <ul>
     *   <li>{@code "u"}: persisted DV with UUID-derived relative path
     *   <li>{@code "i"}: inline base85-encoded bytes in {@code pathOrInlineDv}; {@code offset}
     *       is always {@code null}
     *   <li>{@code "p"}: persisted DV with absolute path
     * </ul>
     */
    public static final class DvDescriptor {
        public final String storageType;
        public final String pathOrInlineDv;
        public final Integer offset;            // null when storageType = "i"
        public final int sizeInBytes;
        public final long cardinality;

        public DvDescriptor(String storageType, String pathOrInlineDv, Integer offset,
                            int sizeInBytes, long cardinality) {
            this.storageType = Objects.requireNonNull(storageType, "storageType");
            this.pathOrInlineDv = Objects.requireNonNull(pathOrInlineDv, "pathOrInlineDv");
            this.offset = offset;
            this.sizeInBytes = sizeInBytes;
            this.cardinality = cardinality;
        }
    }

    // === Public entry point ===========================================================

    /**
     * Build an Arrow C-data pair in scan_row_schema from a list of {@link RemoveFile} entries,
     * ready for a backend to wrap into engine data and pass to {@code remove_files} (which the
     * {@code Transaction.commit(Engine, CloseableIterable)} translator does internally).
     *
     * <p>The returned data has all rows selected -- the engine should pass an all-true
     * selection vector (or an empty one, which the FFI treats as "select all").
     */
    public static ArrowFFIData buildArrowBatch(List<RemoveFile> removes) {
        return buildArrowBatch(removes, null);
    }

    /**
     * Converts removes using a borrowed allocator, or the default if null. The parent is never
     * closed and must outlive the returned export and all native references to it.
     */
    public static ArrowFFIData buildArrowBatch(List<RemoveFile> removes, BufferAllocator parent) {
        int count = removes.size();
        try (var exportAllocator = ArrowAllocators.forExport(parent, "RemoveActionConverter");
             VectorSchemaRoot root = VectorSchemaRoot.create(
                 SCAN_ROW_SCHEMA, exportAllocator.allocator())) {

            VarCharVector pathVec = (VarCharVector) root.getVector("path");
            pathVec.allocateNew(count);

            BigIntVector sizeVec = (BigIntVector) root.getVector("size");
            sizeVec.allocateNew(count);

            BigIntVector modTimeVec = (BigIntVector) root.getVector("modificationTime");
            modTimeVec.allocateNew(count);

            VarCharVector statsVec = (VarCharVector) root.getVector("stats");
            statsVec.allocateNew(count);

            // deletionVector child vectors: populated per-row when rf.deletionVector is set.
            StructVector dvVec = (StructVector) root.getVector("deletionVector");
            dvVec.allocateNew();
            VarCharVector dvStorageTypeVec = (VarCharVector) dvVec.getChild("storageType");
            VarCharVector dvPathOrInlineVec = (VarCharVector) dvVec.getChild("pathOrInlineDv");
            IntVector dvOffsetVec = (IntVector) dvVec.getChild("offset");
            IntVector dvSizeInBytesVec = (IntVector) dvVec.getChild("sizeInBytes");
            BigIntVector dvCardinalityVec = (BigIntVector) dvVec.getChild("cardinality");

            StructVector fcvVec = (StructVector) root.getVector("fileConstantValues");
            fcvVec.allocateNew();
            MapVector pvVec = (MapVector) fcvVec.getChild("partitionValues");
            UnionMapWriter pvWriter = pvVec.getWriter();
            BigIntVector baseRowIdVec = (BigIntVector) fcvVec.getChild("baseRowId");
            BigIntVector defRowCommitVerVec =
                (BigIntVector) fcvVec.getChild("defaultRowCommitVersion");
            MapVector tagsVec = (MapVector) fcvVec.getChild("tags");
            UnionMapWriter tagsWriter = tagsVec.getWriter();
            VarCharVector clusteringProviderVec =
                (VarCharVector) fcvVec.getChild("clusteringProvider");
            BitVector dataChangeVec = (BitVector) fcvVec.getChild("dataChange");

            for (int i = 0; i < count; i++) {
                RemoveFile rf = removes.get(i);
                if (rf.path != null) {
                    pathVec.setSafe(i, rf.path.getBytes(StandardCharsets.UTF_8));
                } else {
                    pathVec.setNull(i);
                }
                if (rf.size != null) sizeVec.set(i, rf.size); else sizeVec.setNull(i);
                if (rf.modificationTime != null) modTimeVec.set(i, rf.modificationTime);
                else modTimeVec.setNull(i);
                if (rf.stats != null) {
                    statsVec.setSafe(i, rf.stats.getBytes(StandardCharsets.UTF_8));
                } else {
                    statsVec.setNull(i);
                }

                // deletionVector struct: populate from rf.deletionVector when present, null
                // otherwise. offset is always null for inline DVs (storageType "i").
                DvDescriptor dv = rf.deletionVector;
                if (dv == null) {
                    dvVec.setNull(i);
                    dvStorageTypeVec.setNull(i);
                    dvPathOrInlineVec.setNull(i);
                    dvOffsetVec.setNull(i);
                    dvSizeInBytesVec.setNull(i);
                    dvCardinalityVec.setNull(i);
                } else {
                    dvStorageTypeVec.setSafe(
                        i, dv.storageType.getBytes(StandardCharsets.UTF_8));
                    dvPathOrInlineVec.setSafe(
                        i, dv.pathOrInlineDv.getBytes(StandardCharsets.UTF_8));
                    if (dv.offset != null) {
                        dvOffsetVec.set(i, dv.offset);
                    } else {
                        dvOffsetVec.setNull(i);
                    }
                    dvSizeInBytesVec.set(i, dv.sizeInBytes);
                    dvCardinalityVec.set(i, dv.cardinality);
                    dvVec.setIndexDefined(i);
                }

                // fileConstantValues struct -- always set as defined; nested fields may be null.
                pvWriter.setPosition(i);
                pvWriter.startMap();
                Map<String, String> pv = rf.partitionValues != null
                    ? rf.partitionValues : Collections.emptyMap();
                for (Map.Entry<String, String> e : pv.entrySet()) {
                    pvWriter.startEntry();
                    pvWriter.key().varChar().writeVarChar(new Text(e.getKey()));
                    if (e.getValue() != null) {
                        pvWriter.value().varChar().writeVarChar(new Text(e.getValue()));
                    }
                    pvWriter.endEntry();
                }
                pvWriter.endMap();

                if (rf.baseRowId != null) baseRowIdVec.set(i, rf.baseRowId);
                else baseRowIdVec.setNull(i);
                if (rf.defaultRowCommitVersion != null) {
                    defRowCommitVerVec.set(i, rf.defaultRowCommitVersion);
                } else {
                    defRowCommitVerVec.setNull(i);
                }

                tagsWriter.setPosition(i);
                tagsWriter.startMap();
                if (rf.tags != null) {
                    for (Map.Entry<String, String> e : rf.tags.entrySet()) {
                        tagsWriter.startEntry();
                        tagsWriter.key().varChar().writeVarChar(new Text(e.getKey()));
                        if (e.getValue() != null) {
                            tagsWriter.value().varChar().writeVarChar(new Text(e.getValue()));
                        }
                        tagsWriter.endEntry();
                    }
                }
                tagsWriter.endMap();

                clusteringProviderVec.setNull(i);
                dataChangeVec.setNull(i);
                fcvVec.setIndexDefined(i);
            }

            dvVec.setValueCount(count);
            pvVec.setValueCount(count);
            tagsVec.setValueCount(count);
            fcvVec.setValueCount(count);
            root.setRowCount(count);

            return ArrowFFIData.exportFfiBatch(exportAllocator.allocator(), root);
        }
    }
}
