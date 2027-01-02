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

import io.delta.kernel.data.Row;
import io.delta.kernel.internal.util.VectorUtils;
import io.delta.kernel.internal.jvm.data.RowAdapter;

import org.junit.jupiter.api.Test;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class AddFileTest {

    private static Row buildAddFileWrapperRow() {
        Map<Integer, Object> fields = new HashMap<>();
        kerneljvm.io.delta.kernel.types.StructType schema =
                kerneljvm.io.delta.kernel.internal.actions.AddFile.FULL_SCHEMA;
        fields.put(schema.indexOf("path"), "some/file.parquet");
        fields.put(
                schema.indexOf("partitionValues"),
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                        new HashMap<>()));
        fields.put(schema.indexOf("size"), 1024L);
        fields.put(schema.indexOf("modificationTime"), 500L);
        fields.put(schema.indexOf("dataChange"), true);
        return RowAdapter.wrap(
                new kerneljvm.io.delta.kernel.internal.data.GenericRow(schema, fields));
    }

    @Test
    void constructorFromWrapperRowAndAccessorsWork() {
        AddFile addFile = new AddFile(buildAddFileWrapperRow());
        assertEquals("some/file.parquet", addFile.getPath());
        assertEquals(1024L, addFile.getSize());
        assertEquals(500L, addFile.getModificationTime());
        assertNotNull(addFile.getPartitionValues());
        assertEquals(0, addFile.getPartitionValues().getSize());
        assertFalse(addFile.getDeletionVector().isPresent());
    }

    @Test
    void schemaWithoutStatsExcludesStats() {
        assertNotNull(AddFile.SCHEMA_WITHOUT_STATS);
        assertTrue(AddFile.SCHEMA_WITHOUT_STATS.fieldNames().contains("path"));
        assertTrue(AddFile.SCHEMA_WITHOUT_STATS.fieldNames().contains("size"));
        assertFalse(AddFile.SCHEMA_WITHOUT_STATS.fieldNames().contains("stats"),
                "SCHEMA_WITHOUT_STATS must not carry the stats field");
    }

    @Test
    void toRowRoundTripsThroughWrapperRow() {
        AddFile addFile = new AddFile(buildAddFileWrapperRow());
        Row row = addFile.toRow();
        assertNotNull(row);
        // Re-wrap the serialized row and confirm a stable accessor survives the round trip.
        assertEquals("some/file.parquet", new AddFile(row).getPath());
    }

    @Test
    void deletionVectorIsWrappedWhenPresent() {
        Map<Integer, Object> fields = new HashMap<>();
        kerneljvm.io.delta.kernel.types.StructType schema =
                kerneljvm.io.delta.kernel.internal.actions.AddFile.FULL_SCHEMA;
        fields.put(schema.indexOf("path"), "some/file.parquet");
        fields.put(
                schema.indexOf("partitionValues"),
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                        new HashMap<>()));
        fields.put(schema.indexOf("size"), 1024L);
        fields.put(schema.indexOf("modificationTime"), 500L);
        fields.put(schema.indexOf("dataChange"), true);

        kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor shadedDv =
                new kerneljvm.io.delta.kernel.internal.actions.DeletionVectorDescriptor(
                        "i", "ABC", Optional.empty(), 16, 4L);
        fields.put(schema.indexOf("deletionVector"), shadedDv.toRow());

        Row row =
                RowAdapter.wrap(
                        new kerneljvm.io.delta.kernel.internal.data.GenericRow(
                                schema, fields));
        AddFile addFile = new AddFile(row);
        Optional<DeletionVectorDescriptor> dv = addFile.getDeletionVector();
        assertTrue(dv.isPresent());
        assertEquals("i", dv.get().getStorageType());
        assertEquals("ABC", dv.get().getPathOrInlineDv());
        assertEquals(4L, dv.get().getCardinality());
    }

    @Test
    void wrapperAddFileIsNotAssignableToShaded() {
        AddFile addFile = new AddFile(buildAddFileWrapperRow());
        // Hard shade boundary: a wrapper AddFile must not be catchable as a shaded AddFile.
        Object asObject = addFile;
        assertFalse(
                asObject
                        instanceof kerneljvm.io.delta.kernel.internal.actions.AddFile,
                "wrapper AddFile must not be assignable to shaded AddFile so the shade"
                        + " boundary stays hard");
    }

    @Test
    void getNumRecordsAbsentWhenStatsFieldMissing() {
        AddFile addFile = new AddFile(buildAddFileWrapperRow());
        assertEquals(Optional.empty(), addFile.getNumRecords());
    }

    @Test
    void getNumRecordsParsesNumRecordsFromStatsJson() {
        Map<Integer, Object> fields = new HashMap<>();
        kerneljvm.io.delta.kernel.types.StructType schema =
                kerneljvm.io.delta.kernel.internal.actions.AddFile.FULL_SCHEMA;
        fields.put(schema.indexOf("path"), "some/file.parquet");
        fields.put(
                schema.indexOf("partitionValues"),
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                        new HashMap<>()));
        fields.put(schema.indexOf("size"), 1024L);
        fields.put(schema.indexOf("modificationTime"), 500L);
        fields.put(schema.indexOf("dataChange"), true);
        fields.put(schema.indexOf("stats"), "{\"numRecords\":42}");
        Row row = RowAdapter.wrap(
                new kerneljvm.io.delta.kernel.internal.data.GenericRow(schema, fields));
        AddFile addFile = new AddFile(row);
        assertEquals(Optional.of(42L), addFile.getNumRecords());
    }

    @Test
    void getNumRecordsAbsentWhenStatsJsonOmitsField() {
        Map<Integer, Object> fields = new HashMap<>();
        kerneljvm.io.delta.kernel.types.StructType schema =
                kerneljvm.io.delta.kernel.internal.actions.AddFile.FULL_SCHEMA;
        fields.put(schema.indexOf("path"), "some/file.parquet");
        fields.put(
                schema.indexOf("partitionValues"),
                kerneljvm.io.delta.kernel.internal.util.VectorUtils.stringStringMapValue(
                        new HashMap<>()));
        fields.put(schema.indexOf("size"), 1024L);
        fields.put(schema.indexOf("modificationTime"), 500L);
        fields.put(schema.indexOf("dataChange"), true);
        fields.put(schema.indexOf("stats"), "{}");
        Row row = RowAdapter.wrap(
                new kerneljvm.io.delta.kernel.internal.data.GenericRow(schema, fields));
        AddFile addFile = new AddFile(row);
        assertEquals(Optional.empty(), addFile.getNumRecords());
    }

    @Test
    void createAddFileRowWithStatsJsonPreservesSerializedStats() {
        String statsJson =
                "{\"numRecords\":42,\"minValues\":{\"id\":1},\"tightBounds\":false}";
        Row row =
                AddFile.createAddFileRowWithStatsJson(
                        "some/file.parquet",
                        VectorUtils.stringStringMapValue(new HashMap<>()),
                        1024L,
                        500L,
                        true,
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.empty(),
                        Optional.of(statsJson));

        assertEquals(Optional.of(statsJson), new AddFile(row).getStatsJson());
    }
}
