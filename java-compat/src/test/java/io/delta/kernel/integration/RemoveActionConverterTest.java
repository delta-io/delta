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

package io.delta.kernel.integration;

import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;
import io.delta.kernel.internal.write.RemoveActionConverter;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.Field;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link RemoveActionConverter}.
 *
 * <p>Exercises Arrow batch construction (via {@code buildArrowBatch}) without requiring a live
 * Rust engine. The FFI export is validated by round-tripping through Arrow C Data import back
 * into a {@link VectorSchemaRoot}. Parallel to {@link ActionRowConverterTest} but targets the
 * scan-row schema the FFI {@code remove_files} primitive consumes.
 */
@BackendParameterized
class RemoveActionConverterTest {

    private static final RootAllocator ALLOCATOR = new RootAllocator();

    // === Schema tests ============================================================

    @Test
    void schemaFieldNamesAndOrder() {
        // Schema is the contract the Rust kernel's remove_files FFI consumes. Field order +
        // names are validated against the scan-row layout the kernel expects -- drift here
        // would cause Rust to reject incoming batches at runtime.
        List<Field> fields = RemoveActionConverter.SCAN_ROW_SCHEMA.getFields();
        assertEquals(6, fields.size(), "scan_row_schema has 6 top-level fields");
        assertEquals("path", fields.get(0).getName());
        assertEquals("size", fields.get(1).getName());
        assertEquals("modificationTime", fields.get(2).getName());
        assertEquals("stats", fields.get(3).getName());
        assertEquals("deletionVector", fields.get(4).getName());
        assertEquals("fileConstantValues", fields.get(5).getName());

        List<Field> dvChildren = fields.get(4).getChildren();
        assertEquals(5, dvChildren.size(), "deletionVector struct has 5 children");
        assertEquals("storageType", dvChildren.get(0).getName());
        assertEquals("pathOrInlineDv", dvChildren.get(1).getName());
        assertEquals("offset", dvChildren.get(2).getName());
        assertEquals("sizeInBytes", dvChildren.get(3).getName());
        assertEquals("cardinality", dvChildren.get(4).getName());

        List<Field> fcvChildren = fields.get(5).getChildren();
        assertEquals(6, fcvChildren.size(), "fileConstantValues struct has 6 children");
        assertEquals("partitionValues", fcvChildren.get(0).getName());
        assertEquals("baseRowId", fcvChildren.get(1).getName());
        assertEquals("defaultRowCommitVersion", fcvChildren.get(2).getName());
        assertEquals("tags", fcvChildren.get(3).getName());
        assertEquals("clusteringProvider", fcvChildren.get(4).getName());
        assertEquals("dataChange", fcvChildren.get(5).getName());
    }

    // === Single-file batch =======================================================

    @Test
    void singleRemoveBasic() {
        RemoveActionConverter.RemoveFile rf = RemoveActionConverter.RemoveFile.of(
            "part-00000.parquet",
            /* size = */ 1024L,
            /* modTime = */ 1700000000000L,
            /* stats = */ "{\"numRecords\":42}",
            Collections.emptyMap());

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(1, root.getRowCount());

                VarCharVector pathVec = (VarCharVector) root.getVector("path");
                assertEquals("part-00000.parquet",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));

                BigIntVector sizeVec = (BigIntVector) root.getVector("size");
                assertEquals(1024L, sizeVec.get(0));

                BigIntVector modTimeVec = (BigIntVector) root.getVector("modificationTime");
                assertEquals(1700000000000L, modTimeVec.get(0));

                VarCharVector statsVec = (VarCharVector) root.getVector("stats");
                assertEquals("{\"numRecords\":42}",
                    new String(statsVec.get(0), StandardCharsets.UTF_8));

                // deletionVector should be null for a simple remove.
                StructVector dvVec = (StructVector) root.getVector("deletionVector");
                assertTrue(dvVec.isNull(0));

                // fileConstantValues struct is always defined; partition-values map is empty.
                StructVector fcvVec = (StructVector) root.getVector("fileConstantValues");
                assertFalse(fcvVec.isNull(0));
                MapVector pvVec = (MapVector) fcvVec.getChild("partitionValues");
                assertEquals(0, pvVec.getObject(0).size());
            } finally {
                root.close();
            }
        }
    }

    // === Multi-file with partition values =======================================

    @Test
    void multiRemoveWithPartitionValues() {
        Map<String, String> pv1 = new HashMap<>();
        pv1.put("date", "2024-01-01");

        Map<String, String> pv2 = new HashMap<>();
        pv2.put("date", "2024-01-02");

        RemoveActionConverter.RemoveFile rf1 = RemoveActionConverter.RemoveFile.of(
            "a.parquet", 2048L, 1700000000000L, null, pv1);
        RemoveActionConverter.RemoveFile rf2 = RemoveActionConverter.RemoveFile.of(
            "b.parquet", 4096L, 1700000001000L, null, pv2);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf1, rf2));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(2, root.getRowCount());

                VarCharVector pathVec = (VarCharVector) root.getVector("path");
                assertEquals("a.parquet", new String(pathVec.get(0), StandardCharsets.UTF_8));
                assertEquals("b.parquet", new String(pathVec.get(1), StandardCharsets.UTF_8));

                StructVector fcvVec = (StructVector) root.getVector("fileConstantValues");
                MapVector pvVec = (MapVector) fcvVec.getChild("partitionValues");
                assertEquals(1, pvVec.getObject(0).size());
                assertEquals(1, pvVec.getObject(1).size());

                // stats is null on both remove rows.
                VarCharVector statsVec = (VarCharVector) root.getVector("stats");
                assertTrue(statsVec.isNull(0));
                assertTrue(statsVec.isNull(1));
            } finally {
                root.close();
            }
        }
    }

    // === Row tracking fields ====================================================

    @Test
    void removeWithRowTrackingFields() {
        RemoveActionConverter.RemoveFile rf = new RemoveActionConverter.RemoveFile(
            "part.parquet", 1024L, 1700000000000L, null,
            /* partitionValues = */ Collections.emptyMap(),
            /* baseRowId = */ 1000L,
            /* defaultRowCommitVersion = */ 7L,
            /* tags = */ null,
            /* deletionVector = */ null);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector fcvVec = (StructVector) root.getVector("fileConstantValues");
                BigIntVector baseRowIdVec = (BigIntVector) fcvVec.getChild("baseRowId");
                assertEquals(1000L, baseRowIdVec.get(0));
                BigIntVector defRcvVec =
                    (BigIntVector) fcvVec.getChild("defaultRowCommitVersion");
                assertEquals(7L, defRcvVec.get(0));
            } finally {
                root.close();
            }
        }
    }

    // === Empty + null edge cases ================================================

    @Test
    void emptyBatch() {
        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(Collections.emptyList());

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(0, root.getRowCount());

                List<Field> fields = root.getSchema().getFields();
                assertEquals(6, fields.size());
                assertEquals("path", fields.get(0).getName());
            } finally {
                root.close();
            }
        }
    }

    @Test
    void nullPartitionValuesTreatedAsEmpty() {
        // RemoveFile may carry a null partitionValues map (e.g. if the engine builds one
        // without copying from the log-remove row); converter must not NPE and should
        // produce an empty map in the batch.
        RemoveActionConverter.RemoveFile rf = new RemoveActionConverter.RemoveFile(
            "part.parquet", 1024L, 1700000000000L, null,
            /* partitionValues = */ null,
            null, null, null, null);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector fcvVec = (StructVector) root.getVector("fileConstantValues");
                MapVector pvVec = (MapVector) fcvVec.getChild("partitionValues");
                assertEquals(0, pvVec.getObject(0).size());
            } finally {
                root.close();
            }
        }
    }

    @Test
    void nullValueInPartitionMap() {
        // Hive-style null partition value -- entry is present but value is null.
        Map<String, String> pv = new HashMap<>();
        pv.put("col1", "value1");
        pv.put("col2", null);

        RemoveActionConverter.RemoveFile rf = RemoveActionConverter.RemoveFile.of(
            "part.parquet", 1024L, 1700000000000L, null, pv);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector fcvVec = (StructVector) root.getVector("fileConstantValues");
                MapVector pvVec = (MapVector) fcvVec.getChild("partitionValues");
                // Both keys retained; the null-valued entry's value reads back as null.
                assertEquals(2, pvVec.getObject(0).size());
            } finally {
                root.close();
            }
        }
    }

    // === Stress test ============================================================

    @Test
    void largeBatch() {
        int count = 4096;
        RemoveActionConverter.RemoveFile[] removes = new RemoveActionConverter.RemoveFile[count];
        for (int i = 0; i < count; i++) {
            removes[i] = RemoveActionConverter.RemoveFile.of(
                "part-" + String.format("%05d", i) + ".parquet",
                (i + 1) * 1024L,
                1700000000000L + i,
                null,
                Collections.emptyMap());
        }

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(java.util.Arrays.asList(removes));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(count, root.getRowCount());

                VarCharVector pathVec = (VarCharVector) root.getVector("path");
                assertEquals("part-00000.parquet",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));
                assertEquals("part-04095.parquet",
                    new String(pathVec.get(count - 1), StandardCharsets.UTF_8));

                BigIntVector sizeVec = (BigIntVector) root.getVector("size");
                assertEquals(1024L, sizeVec.get(0));
                assertEquals(count * 1024L, sizeVec.get(count - 1));
            } finally {
                root.close();
            }
        }
    }

    // === Deletion vector =========================================================

    @Test
    void removeWithInlineDvWritesStructFields() {
        // Inline DV: storageType="i", base85-encoded bytes inline in pathOrInlineDv,
        // offset is always null (per Delta protocol).
        RemoveActionConverter.DvDescriptor dv = new RemoveActionConverter.DvDescriptor(
            "i", "vBn[lx{q8@P<9BNH/isA", /* offset = */ null,
            /* sizeInBytes = */ 12, /* cardinality = */ 5L);
        RemoveActionConverter.RemoveFile rf = new RemoveActionConverter.RemoveFile(
            "part.parquet", 1024L, 1700000000000L, null,
            Collections.emptyMap(), null, null, null, dv);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector dvVec = (StructVector) root.getVector("deletionVector");
                assertFalse(dvVec.isNull(0));

                VarCharVector storageVec = (VarCharVector) dvVec.getChild("storageType");
                assertEquals("i", new String(storageVec.get(0), StandardCharsets.UTF_8));

                VarCharVector pathVec = (VarCharVector) dvVec.getChild("pathOrInlineDv");
                assertEquals("vBn[lx{q8@P<9BNH/isA",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));

                IntVector offsetVec = (IntVector) dvVec.getChild("offset");
                assertTrue(offsetVec.isNull(0), "inline DV must leave offset null");

                IntVector sizeVec = (IntVector) dvVec.getChild("sizeInBytes");
                assertEquals(12, sizeVec.get(0));

                BigIntVector cardVec = (BigIntVector) dvVec.getChild("cardinality");
                assertEquals(5L, cardVec.get(0));
            } finally {
                root.close();
            }
        }
    }

    @Test
    void removeWithUuidStyleDvWritesStructFieldsAndNullOffset() {
        // UUID-style DV: storageType="u" (PersistedRelative -- the canonical
        // shape DELETE produces against DV-enabled tables, per Delta protocol).
        // pathOrInlineDv is a base85-encoded UUID prefix.
        RemoveActionConverter.DvDescriptor dv = new RemoveActionConverter.DvDescriptor(
            "u", "vBn[lx{q8@P<9BNH/isA", /* offset = */ null,
            /* sizeInBytes = */ 36, /* cardinality = */ 2L);
        RemoveActionConverter.RemoveFile rf = new RemoveActionConverter.RemoveFile(
            "part.parquet", 635L, 1677811178336L, null,
            Collections.emptyMap(), null, null, null, dv);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector dvVec = (StructVector) root.getVector("deletionVector");
                assertFalse(dvVec.isNull(0));

                VarCharVector storageVec = (VarCharVector) dvVec.getChild("storageType");
                assertEquals("u", new String(storageVec.get(0), StandardCharsets.UTF_8));

                IntVector offsetVec = (IntVector) dvVec.getChild("offset");
                assertTrue(offsetVec.isNull(0));

                IntVector sizeVec = (IntVector) dvVec.getChild("sizeInBytes");
                assertEquals(36, sizeVec.get(0));

                BigIntVector cardVec = (BigIntVector) dvVec.getChild("cardinality");
                assertEquals(2L, cardVec.get(0));
            } finally {
                root.close();
            }
        }
    }

    @Test
    void removeWithAbsolutePathDvWritesStructFieldsAndOffset() {
        // Absolute-path DV: storageType="p", offset may be set to disambiguate DVs
        // packed into a shared file.
        RemoveActionConverter.DvDescriptor dv = new RemoveActionConverter.DvDescriptor(
            "p", "s3://bucket/deletion_vector_abc.bin", /* offset = */ 4,
            /* sizeInBytes = */ 4096, /* cardinality = */ 1024L);
        RemoveActionConverter.RemoveFile rf = new RemoveActionConverter.RemoveFile(
            "part.parquet", 2048L, 1700000000000L, null,
            Collections.emptyMap(), null, null, null, dv);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(rf));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector dvVec = (StructVector) root.getVector("deletionVector");
                assertFalse(dvVec.isNull(0));

                VarCharVector storageVec = (VarCharVector) dvVec.getChild("storageType");
                assertEquals("p", new String(storageVec.get(0), StandardCharsets.UTF_8));

                VarCharVector pathVec = (VarCharVector) dvVec.getChild("pathOrInlineDv");
                assertEquals("s3://bucket/deletion_vector_abc.bin",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));

                IntVector offsetVec = (IntVector) dvVec.getChild("offset");
                assertEquals(4, offsetVec.get(0));

                IntVector sizeVec = (IntVector) dvVec.getChild("sizeInBytes");
                assertEquals(4096, sizeVec.get(0));

                BigIntVector cardVec = (BigIntVector) dvVec.getChild("cardinality");
                assertEquals(1024L, cardVec.get(0));
            } finally {
                root.close();
            }
        }
    }

    @Test
    void mixedBatchSomeRowsHaveDvOthersDoNot() {
        RemoveActionConverter.RemoveFile noDv = RemoveActionConverter.RemoveFile.of(
            "no-dv.parquet", 1024L, 1700000000000L, null, Collections.emptyMap());
        RemoveActionConverter.DvDescriptor dv = new RemoveActionConverter.DvDescriptor(
            "i", "vBn[lx{q8@P", /* offset = */ null, /* sizeInBytes = */ 4,
            /* cardinality = */ 2L);
        RemoveActionConverter.RemoveFile withDv = new RemoveActionConverter.RemoveFile(
            "with-dv.parquet", 2048L, 1700000001000L, null,
            Collections.emptyMap(), null, null, null, dv);

        ArrowFFIData ffi = RemoveActionConverter.buildArrowBatch(List.of(noDv, withDv));

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                StructVector dvVec = (StructVector) root.getVector("deletionVector");
                assertTrue(dvVec.isNull(0));
                assertFalse(dvVec.isNull(1));

                VarCharVector storageVec = (VarCharVector) dvVec.getChild("storageType");
                assertTrue(storageVec.isNull(0));
                assertEquals("i", new String(storageVec.get(1), StandardCharsets.UTF_8));

                VarCharVector pathVec = (VarCharVector) dvVec.getChild("pathOrInlineDv");
                assertTrue(pathVec.isNull(0));
                assertEquals("vBn[lx{q8@P",
                    new String(pathVec.get(1), StandardCharsets.UTF_8));

                IntVector offsetVec = (IntVector) dvVec.getChild("offset");
                assertTrue(offsetVec.isNull(0));
                assertTrue(offsetVec.isNull(1));

                IntVector sizeVec = (IntVector) dvVec.getChild("sizeInBytes");
                assertTrue(sizeVec.isNull(0));
                assertEquals(4, sizeVec.get(1));

                BigIntVector cardVec = (BigIntVector) dvVec.getChild("cardinality");
                assertTrue(cardVec.isNull(0));
                assertEquals(2L, cardVec.get(1));
            } finally {
                root.close();
            }
        }
    }

    @Test
    void dvDescriptorRejectsNullStorageType() {
        assertThrows(NullPointerException.class, () -> new RemoveActionConverter.DvDescriptor(
            null, "path", 0, 4, 2L));
    }

    @Test
    void dvDescriptorRejectsNullPathOrInlineDv() {
        assertThrows(NullPointerException.class, () -> new RemoveActionConverter.DvDescriptor(
            "u", null, null, 4, 2L));
    }

    // === Helpers ================================================================

    /** Import an {@link ArrowFFIData} back into a {@link VectorSchemaRoot} for validation. */
    private static VectorSchemaRoot importBatch(ArrowFFIData ffi, BufferAllocator allocator) {
        ArrowArray array = ffi.getArray();
        ArrowSchema schema = ffi.getSchema();
        return Data.importVectorSchemaRoot(allocator, array, schema, null);
    }
}
