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

import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.actions.AddFile;
import io.delta.kernel.internal.actions.DeletionVectorDescriptor;
import io.delta.kernel.internal.actions.SingleAction;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.statistics.DataFileStatistics;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.DataFileStatus;

import java.util.BitSet;
import java.util.Collections;
import java.util.HashMap;
import java.util.Iterator;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/**
 * Engine-agnostic helpers for the {@code commit(Engine, CloseableIterable<Row>)}
 * translator: project wrapper {@code add} / {@code remove} {@link Row}s into the
 * typed {@link DataFileStatus} / {@link RemoveActionConverter.RemoveFile} inputs
 * that {@link ActionRowConverter} / {@link RemoveActionConverter} consume.
 *
 * <p>The translator is engine-agnostic: the projection emits only
 * engine-agnostic outputs and never touches the FFI handle layer.
 */
public final class TransactionTranslator {

    private TransactionTranslator() {} // utility class

    /**
     * Translate one {@code SingleAction} {@link Row} into typed entries in either
     * the add-staged lists or the remove-staged list. Other action types raise
     * {@link UnsupportedOperationException}.
     *
     * <p>Per-add lists stay index-aligned: when an {@code add} row is staged, the
     * companion {@code partitionValues} map and the optional
     * {@link DeletionVectorDescriptor} the row carried (null when absent) are
     * appended in the same iteration. Callers rely on this alignment when
     * pairing adds with removes by path (see {@link #extractDvUpdatePairs}).
     */
    public static void translateOneAction(
            Row row,
            List<DataFileStatus> stagedAddFiles,
            List<Map<String, String>> stagedAddPartVals,
            List<DeletionVectorDescriptor> stagedAddDvs,
            List<RemoveActionConverter.RemoveFile> stagedRemoves) {
        int addOrdinal = SingleAction.ADD_FILE_ORDINAL;
        int removeOrdinal = SingleAction.REMOVE_FILE_ORDINAL;

        if (!row.isNullAt(addOrdinal)) {
            Row addRow = row.getStruct(addOrdinal);
            AddFile addFile = new AddFile(addRow);
            stagedAddFiles.add(toDataFileStatus(addFile));
            stagedAddPartVals.add(toPartitionValuesMap(addFile.getPartitionValues()));
            stagedAddDvs.add(addFile.getDeletionVector().orElse(null));
            return;
        }
        if (!row.isNullAt(removeOrdinal)) {
            Row removeRow = row.getStruct(removeOrdinal);
            stagedRemoves.add(toRemoveFile(removeRow));
            return;
        }
        throw new UnsupportedOperationException(
            "Only `add` and `remove` action rows are supported in "
                + "commit(Engine, CloseableIterable<Row>); received a row with neither set "
                + "(cdc, metadata, protocol, txn, and domainMetadata are not supported by "
                + "the FFI commit path)");
    }

    /**
     * Pull DV-update {@code (remove, add)} pairs out of the staged lists into a
     * {@code path -> new DV descriptor} map for {@code Transaction.updateDeletionVectors}.
     * A pair matches when an add row and a remove row share the same {@code path} and the
     * add carries a non-null {@link DeletionVectorDescriptor}. Matched entries are removed
     * from all four staged lists; unmatched entries stay and flow through the regular
     * {@code add_files} / {@code remove_files} FFI primitives.
     *
     * <p>Matching is asymmetric: only the add side's DV drives routing. A remove that
     * carries a DV but whose add side does not (DV removal) stays on the legacy path,
     * because {@code updateDeletionVectors} only accepts non-null descriptors.
     *
     * <p>Two shapes are NOT routed and lose the add's DV downstream, since {@code add_files}
     * has no {@code deletionVector} field on its Arrow schema:
     * <ul>
     *   <li>A DV-bearing add with no matching remove (a brand-new file with a DV already
     *       stamped). The kernel has no "add with DV" primitive; engines must commit the
     *       file first, then run a follow-up DV update.</li>
     *   <li>Two DV-bearing adds for the same path (engine invariant violation): the first
     *       match wins, the second add's DV is silently dropped.</li>
     * </ul>
     *
     * <p>A path repeated in {@code stagedRemoves} (also an invariant violation) keeps its
     * first occurrence; later ones stay in the remove list.
     *
     * @return a {@link LinkedHashMap} in add-scan order, so commit-time DV update ordering
     *     is deterministic for tests and logs.
     */
    public static Map<String, DeletionVectorDescriptor> extractDvUpdatePairs(
            List<DataFileStatus> stagedAddFiles,
            List<Map<String, String>> stagedAddPartVals,
            List<DeletionVectorDescriptor> stagedAddDvs,
            List<RemoveActionConverter.RemoveFile> stagedRemoves) {
        if (stagedAddFiles.size() != stagedAddPartVals.size()
                || stagedAddFiles.size() != stagedAddDvs.size()) {
            throw new IllegalStateException(
                "Add-side staged lists must be index-aligned: "
                    + "addFiles=" + stagedAddFiles.size()
                    + " partVals=" + stagedAddPartVals.size()
                    + " addDvs=" + stagedAddDvs.size());
        }
        if (stagedAddFiles.isEmpty() || stagedRemoves.isEmpty()) {
            return Collections.emptyMap();
        }

        Map<String, Integer> removeByPath = new HashMap<>(stagedRemoves.size() * 2);
        for (int i = 0; i < stagedRemoves.size(); i++) {
            String path = Objects.requireNonNull(
                stagedRemoves.get(i).path, "RemoveFile.path");
            removeByPath.putIfAbsent(path, i);
        }

        Map<String, DeletionVectorDescriptor> dvUpdates = new LinkedHashMap<>();
        BitSet addsToDrop = new BitSet(stagedAddFiles.size());
        BitSet removesToDrop = new BitSet(stagedRemoves.size());
        for (int i = 0; i < stagedAddFiles.size(); i++) {
            DeletionVectorDescriptor dv = stagedAddDvs.get(i);
            if (dv == null) continue;
            String addPath = Objects.requireNonNull(
                stagedAddFiles.get(i).getPath(), "DataFileStatus.getPath()");
            Integer removeIdx = removeByPath.get(addPath);
            if (removeIdx == null || removesToDrop.get(removeIdx)) continue;
            dvUpdates.put(addPath, dv);
            addsToDrop.set(i);
            removesToDrop.set(removeIdx);
        }

        if (dvUpdates.isEmpty()) {
            return Collections.emptyMap();
        }

        dropAtIndices(stagedAddFiles, addsToDrop);
        dropAtIndices(stagedAddPartVals, addsToDrop);
        dropAtIndices(stagedAddDvs, addsToDrop);
        dropAtIndices(stagedRemoves, removesToDrop);
        return dvUpdates;
    }

    /** In-place removal of the elements whose indices are set in {@code drop}. */
    private static <T> void dropAtIndices(List<T> list, BitSet drop) {
        if (drop.isEmpty()) return;
        Iterator<T> it = list.iterator();
        int i = 0;
        while (it.hasNext()) {
            it.next();
            if (drop.get(i)) it.remove();
            i++;
        }
    }

    /**
     * Project an {@code AddFile} into a wrapper {@link DataFileStatus}
     * carrying the fields the kernel's {@code add_files} primitive consumes
     * (path, size, modificationTime, numRecords). Min/max/null-count statistics
     * are dropped.
     */
    private static DataFileStatus toDataFileStatus(AddFile addFile) {
        Optional<DataFileStatistics> stats =
            addFile.getNumRecords().map(numRecords ->
                new DataFileStatistics(
                    numRecords,
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    Collections.emptyMap(),
                    Optional.empty()));
        return new DataFileStatus(
            addFile.getPath(),
            addFile.getSize(),
            addFile.getModificationTime(),
            stats);
    }

    /**
     * Decode a wrapper {@code MapValue} of {@code partitionValues} (as carried
     * on an {@code add} action) into a plain Java {@code Map<String, String>}.
     * Values may be null (Hive-style null partition); keys are always non-null.
     */
    private static Map<String, String> toPartitionValuesMap(MapValue partitionValues) {
        if (partitionValues == null || partitionValues.getSize() == 0) {
            return new HashMap<>();
        }
        return VectorUtils.toJavaMap(partitionValues);
    }

    /**
     * Project a wrapper {@code remove} action {@link Row} into the
     * {@link RemoveActionConverter.RemoveFile} value class the converter
     * consumes. Reads field ordinals from the row schema.
     *
     * <p>Schema reshape: log-remove carries {@code partitionValues} at the top
     * level; scan-row (which the kernel's {@code remove_files} expects) puts
     * them inside {@code fileConstantValues}. The kernel re-stamps
     * {@code dataChange} and {@code deletionTimestamp} from the txn-wide flag
     * + commit time, so we do not carry those.
     */
    private static RemoveActionConverter.RemoveFile toRemoveFile(Row removeRow) {
        StructType schema = removeRow.getSchema();
        String path = readOptionalString(removeRow, schema, "path");
        Long size = readOptionalLong(removeRow, schema, "size");
        // modificationTime stays null: remove rows carry no original mtime, and the kernel's
        // build_remove_transform re-stamps deletionTimestamp at commit time (a distinct field
        // -- the two must not be conflated).
        Long modTime = null;
        String stats = readOptionalString(removeRow, schema, "stats");

        Map<String, String> partitionValues = new HashMap<>();
        int pvOrdinal = schema.indexOf("partitionValues");
        if (pvOrdinal >= 0 && !removeRow.isNullAt(pvOrdinal)) {
            MapValue pvMap = removeRow.getMap(pvOrdinal);
            if (pvMap != null && pvMap.getSize() > 0) {
                partitionValues = VectorUtils.toJavaMap(pvMap);
            }
        }

        Long baseRowId = readOptionalLong(removeRow, schema, "baseRowId");
        Long defRowCommitVersion =
            readOptionalLong(removeRow, schema, "defaultRowCommitVersion");

        Map<String, String> tags = null;
        int tagsOrdinal = schema.indexOf("tags");
        if (tagsOrdinal >= 0 && !removeRow.isNullAt(tagsOrdinal)) {
            MapValue tagsMap = removeRow.getMap(tagsOrdinal);
            if (tagsMap != null && tagsMap.getSize() > 0) {
                tags = VectorUtils.toJavaMap(tagsMap);
            }
        }

        RemoveActionConverter.DvDescriptor deletionVector = null;
        int dvOrdinal = schema.indexOf("deletionVector");
        if (dvOrdinal >= 0 && !removeRow.isNullAt(dvOrdinal)) {
            Row dvRow = removeRow.getStruct(dvOrdinal);
            deletionVector = decodeDvDescriptor(dvRow);
        }

        return new RemoveActionConverter.RemoveFile(
            path, size, modTime, stats, partitionValues,
            baseRowId, defRowCommitVersion, tags, deletionVector);
    }

    /**
     * Decode a {@code DeletionVectorDescriptor} struct row into the converter's
     * {@link RemoveActionConverter.DvDescriptor}. Reads ordinals from {@code dvRow.getSchema()}
     * so a kernel-side reshape cannot silently shift field meanings.
     */
    static RemoveActionConverter.DvDescriptor decodeDvDescriptor(
            Row dvRow) {
        StructType dvSchema = dvRow.getSchema();
        int storageTypeOrdinal = requireOrdinal(dvSchema, "storageType");
        int pathOrInlineOrdinal = requireOrdinal(dvSchema, "pathOrInlineDv");
        int offsetOrdinal = dvSchema.indexOf("offset"); // nullable column
        int sizeInBytesOrdinal = requireOrdinal(dvSchema, "sizeInBytes");
        int cardinalityOrdinal = requireOrdinal(dvSchema, "cardinality");

        String storageType = dvRow.getString(storageTypeOrdinal);
        String pathOrInlineDv = dvRow.getString(pathOrInlineOrdinal);
        Integer offset = (offsetOrdinal >= 0 && !dvRow.isNullAt(offsetOrdinal))
            ? dvRow.getInt(offsetOrdinal) : null;
        int sizeInBytes = dvRow.getInt(sizeInBytesOrdinal);
        long cardinality = dvRow.getLong(cardinalityOrdinal);
        return new RemoveActionConverter.DvDescriptor(
            storageType, pathOrInlineDv, offset, sizeInBytes, cardinality);
    }

    private static int requireOrdinal(
            StructType schema, String fieldName) {
        int idx = schema.indexOf(fieldName);
        if (idx < 0) {
            throw new IllegalStateException(
                "DeletionVectorDescriptor schema missing required field: " + fieldName);
        }
        return idx;
    }

    private static String readOptionalString(
            Row row,
            StructType schema,
            String fieldName) {
        int idx = schema.indexOf(fieldName);
        if (idx < 0 || row.isNullAt(idx)) return null;
        return row.getString(idx);
    }

    private static Long readOptionalLong(
            Row row,
            StructType schema,
            String fieldName) {
        int idx = schema.indexOf(fieldName);
        if (idx < 0 || row.isNullAt(idx)) return null;
        return row.getLong(idx);
    }
}
