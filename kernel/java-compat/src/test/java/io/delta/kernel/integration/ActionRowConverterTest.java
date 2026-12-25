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

import io.delta.kernel.internal.write.ActionRowConverter;
import io.delta.unified_kernel.helpers.arrow.ArrowFFIData;

import org.apache.arrow.c.ArrowArray;
import org.apache.arrow.c.ArrowSchema;
import org.apache.arrow.c.Data;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.LargeVarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.complex.MapVector;
import org.apache.arrow.vector.complex.StructVector;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;

import org.junit.jupiter.api.Test;

import java.nio.charset.StandardCharsets;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for {@link ActionRowConverter}.
 *
 * <p>Exercises Arrow batch construction (via {@code buildArrowBatch}) without requiring a live
 * Rust engine. The FFI export is validated by round-tripping through Arrow C Data import back
 * into a {@link VectorSchemaRoot}.
 */
@BackendParameterized
class ActionRowConverterTest {

    private static final RootAllocator ALLOCATOR = new RootAllocator();

    // === Schema tests ============================================================

    @Test
    void schemaMatchesUtilsGetArrowAddRowMetadata() {
        // The ActionRowConverter schema must match the existing ArrowTestSupport.getArrowAddRowMetadata
        // schema field-for-field; both feed the same Rust kernel `add_files` FFI which expects
        // a fixed shape. Any drift would cause Rust to reject incoming batches.
        Schema utilsSchema = getUtilsSchema();
        Schema converterSchema = ActionRowConverter.ADD_FILE_SCHEMA;

        assertEquals(utilsSchema.getFields().size(), converterSchema.getFields().size(),
            "Field count mismatch between Utils and ActionRowConverter schemas");

        for (int i = 0; i < utilsSchema.getFields().size(); i++) {
            Field expected = utilsSchema.getFields().get(i);
            Field actual = converterSchema.getFields().get(i);
            assertEquals(expected.getName(), actual.getName(),
                "Field name mismatch at index " + i);
            assertEquals(expected.getFieldType(), actual.getFieldType(),
                "FieldType mismatch for field '" + expected.getName() + "'");
            assertEquals(expected.getChildren(), actual.getChildren(),
                "Children mismatch for field '" + expected.getName() + "'");
        }
    }

    @Test
    void schemaFieldNamesAndOrder() {
        var fields = ActionRowConverter.ADD_FILE_SCHEMA.getFields();
        assertEquals(5, fields.size());
        assertEquals("path", fields.get(0).getName());
        assertEquals("partitionValues", fields.get(1).getName());
        assertEquals("size", fields.get(2).getName());
        assertEquals("modificationTime", fields.get(3).getName());
        assertEquals("stats", fields.get(4).getName());

        var statsChildren = fields.get(4).getChildren();
        assertEquals(1, statsChildren.size());
        assertEquals("numRecords", statsChildren.get(0).getName());
    }

    // === Single-file batch =======================================================

    @SuppressWarnings("unchecked")
    @Test
    void singleFileNoPartitions() {
        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            new String[]{"part-00000.parquet"},
            new long[]{1024L},
            new long[]{1700000000000L},
            new Map[]{Collections.emptyMap()},
            new Long[]{42L}
        );

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(1, root.getRowCount());

                LargeVarCharVector pathVec = (LargeVarCharVector) root.getVector("path");
                assertEquals("part-00000.parquet",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));

                BigIntVector sizeVec = (BigIntVector) root.getVector("size");
                assertEquals(1024L, sizeVec.get(0));

                BigIntVector modTimeVec = (BigIntVector) root.getVector("modificationTime");
                assertEquals(1700000000000L, modTimeVec.get(0));

                MapVector pvVec = (MapVector) root.getVector("partitionValues");
                assertNotNull(pvVec);
                assertEquals(0, pvVec.getObject(0).size());

                StructVector statsVec = (StructVector) root.getVector("stats");
                assertFalse(statsVec.isNull(0));
                BigIntVector numRecVec = (BigIntVector) statsVec.getChild("numRecords");
                assertEquals(42L, numRecVec.get(0));
            } finally {
                root.close();
            }
        }
    }

    // === Multi-file batch with partition values ===================================

    @SuppressWarnings("unchecked")
    @Test
    void multipleFilesWithPartitions() {
        Map<String, String> pv1 = new HashMap<>();
        pv1.put("date", "2024-01-01");
        pv1.put("region", "us-east");

        Map<String, String> pv2 = new HashMap<>();
        pv2.put("date", "2024-01-02");
        pv2.put("region", "eu-west");

        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            new String[]{"file1.parquet", "file2.parquet"},
            new long[]{2048L, 4096L},
            new long[]{1700000000000L, 1700000001000L},
            new Map[]{pv1, pv2},
            new Long[]{100L, 200L}
        );

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(2, root.getRowCount());

                LargeVarCharVector pathVec = (LargeVarCharVector) root.getVector("path");
                assertEquals("file1.parquet",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));
                assertEquals("file2.parquet",
                    new String(pathVec.get(1), StandardCharsets.UTF_8));

                BigIntVector sizeVec = (BigIntVector) root.getVector("size");
                assertEquals(2048L, sizeVec.get(0));
                assertEquals(4096L, sizeVec.get(1));

                BigIntVector modTimeVec = (BigIntVector) root.getVector("modificationTime");
                assertEquals(1700000000000L, modTimeVec.get(0));
                assertEquals(1700000001000L, modTimeVec.get(1));

                MapVector pvVec = (MapVector) root.getVector("partitionValues");
                assertEquals(2, pvVec.getObject(0).size());
                assertEquals(2, pvVec.getObject(1).size());

                StructVector statsVec = (StructVector) root.getVector("stats");
                assertFalse(statsVec.isNull(0));
                assertFalse(statsVec.isNull(1));
                BigIntVector numRecVec = (BigIntVector) statsVec.getChild("numRecords");
                assertEquals(100L, numRecVec.get(0));
                assertEquals(200L, numRecVec.get(1));
            } finally {
                root.close();
            }
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void missingStatsLeavesStatsStructNull() {
        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            new String[]{"missing-stats.parquet", "known-zero.parquet", "known-count.parquet"},
            new long[]{100L, 200L, 300L},
            new long[]{1700000000000L, 1700000001000L, 1700000002000L},
            new Map[]{Collections.emptyMap(), Collections.emptyMap(), Collections.emptyMap()},
            new Long[]{null, 0L, 7L}
        );

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(3, root.getRowCount());

                StructVector statsVec = (StructVector) root.getVector("stats");
                assertTrue(statsVec.isNull(0), "missing statistics should leave stats null");
                assertFalse(statsVec.isNull(1), "known zero rows should still write stats");
                assertFalse(statsVec.isNull(2));

                BigIntVector numRecVec = (BigIntVector) statsVec.getChild("numRecords");
                assertEquals(0L, numRecVec.get(1));
                assertEquals(7L, numRecVec.get(2));
            } finally {
                root.close();
            }
        }
    }

    // === Empty batch ============================================================

    @SuppressWarnings("unchecked")
    @Test
    void emptyBatch() {
        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            new String[]{},
            new long[]{},
            new long[]{},
            new Map[]{},
            new Long[]{}
        );

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(0, root.getRowCount());

                var fields = root.getSchema().getFields();
                assertEquals(5, fields.size());
                assertEquals("path", fields.get(0).getName());
            } finally {
                root.close();
            }
        }
    }

    // === Argument validation =====================================================

    @SuppressWarnings("unchecked")
    @Test
    void mismatchedArrayLengthsThrows() {
        assertThrows(IllegalArgumentException.class, () ->
            ActionRowConverter.buildArrowBatch(
                new String[]{"a.parquet", "b.parquet"},
                new long[]{100L},  // wrong length
                new long[]{1700000000000L, 1700000001000L},
                new Map[]{Collections.emptyMap(), Collections.emptyMap()},
                new Long[]{10L, 20L}
            )
        );
    }

    @Test
    void mismatchedTypedListLengthsThrows() {
        // Defensive: typed entry should reject mismatched parallel-list sizes BEFORE attempting
        // to build the Arrow batch, so callers get a meaningful error instead of an obscure
        // index-out-of-bounds deep in Arrow code.
        assertThrows(IllegalArgumentException.class, () ->
            ActionRowConverter.buildArrowBatch(
                List.of(),
                List.of(Collections.<String, String>emptyMap()))
        );
    }

    // === Null partition map =====================================================

    @SuppressWarnings("unchecked")
    @Test
    void nullPartitionValuesTreatedAsEmpty() {
        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            new String[]{"file.parquet"},
            new long[]{256L},
            new long[]{1700000000000L},
            new Map[]{null},
            new Long[]{5L}
        );

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(1, root.getRowCount());
                MapVector pvVec = (MapVector) root.getVector("partitionValues");
                assertEquals(0, pvVec.getObject(0).size());
            } finally {
                root.close();
            }
        }
    }

    @SuppressWarnings("unchecked")
    @Test
    void nullValueInPartitionMap() {
        // Hive-style null partition value -- the entry is present but its value is null.
        Map<String, String> pv = new HashMap<>();
        pv.put("col1", "value1");
        pv.put("col2", null);

        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            new String[]{"file.parquet"},
            new long[]{512L},
            new long[]{1700000000000L},
            new Map[]{pv},
            new Long[]{42L}
        );

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(1, root.getRowCount());
                MapVector pvVec = (MapVector) root.getVector("partitionValues");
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
        String[] paths = new String[count];
        long[] sizes = new long[count];
        long[] modTimes = new long[count];
        @SuppressWarnings("unchecked")
        Map<String, String>[] pvArray = new Map[count];
        Long[] numRecords = new Long[count];

        for (int i = 0; i < count; i++) {
            paths[i] = "part-" + String.format("%05d", i) + ".parquet";
            sizes[i] = (i + 1) * 1024L;
            modTimes[i] = 1700000000000L + i;
            pvArray[i] = Collections.emptyMap();
            numRecords[i] = i * 100L;
        }

        ArrowFFIData ffi = ActionRowConverter.buildArrowBatch(
            paths, sizes, modTimes, pvArray, numRecords);

        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("test", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = importBatch(ffi, alloc);
            try {
                assertEquals(count, root.getRowCount());

                LargeVarCharVector pathVec = (LargeVarCharVector) root.getVector("path");
                assertEquals("part-00000.parquet",
                    new String(pathVec.get(0), StandardCharsets.UTF_8));
                assertEquals("part-04095.parquet",
                    new String(pathVec.get(count - 1), StandardCharsets.UTF_8));

                BigIntVector sizeVec = (BigIntVector) root.getVector("size");
                assertEquals(1024L, sizeVec.get(0));
                assertEquals(count * 1024L, sizeVec.get(count - 1));

                BigIntVector numRecVec = (BigIntVector)
                    ((StructVector) root.getVector("stats")).getChild("numRecords");
                assertEquals(0L, numRecVec.get(0));
                assertEquals((count - 1) * 100L, numRecVec.get(count - 1));
            } finally {
                root.close();
            }
        }
    }

    // === Helpers =================================================================

    /** Import an {@link ArrowFFIData} back into a {@link VectorSchemaRoot} for validation. */
    private static VectorSchemaRoot importBatch(ArrowFFIData ffi, BufferAllocator allocator) {
        ArrowArray array = ffi.getArray();
        ArrowSchema schema = ffi.getSchema();
        return Data.importVectorSchemaRoot(allocator, array, schema, null);
    }

    /**
     * Extract the schema produced by {@link io.delta.kernel.internal.arrow.ArrowTestSupport#getArrowAddRowMetadata}, which
     * is the existing Arrow builder feeding the same Rust {@code add_files} FFI. Used as the
     * ground-truth shape for {@link #schemaMatchesUtilsGetArrowAddRowMetadata}.
     */
    private static Schema getUtilsSchema() {
        io.delta.kernel.internal.arrow.ArrowTestSupport.AddFileMetadata[] metas = {
            new io.delta.kernel.internal.arrow.ArrowTestSupport.AddFileMetadata("dummy.parquet", 1, 1)
        };
        ArrowFFIData ffi = io.delta.kernel.internal.arrow.ArrowTestSupport.getArrowAddRowMetadata(metas);
        try (BufferAllocator alloc = ALLOCATOR.newChildAllocator("schema-check", 0, Long.MAX_VALUE)) {
            VectorSchemaRoot root = Data.importVectorSchemaRoot(
                alloc, ffi.getArray(), ffi.getSchema(), null);
            Schema schema = root.getSchema();
            root.close();
            return schema;
        }
    }
}
