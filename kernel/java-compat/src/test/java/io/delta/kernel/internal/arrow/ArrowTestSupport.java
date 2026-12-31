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

package io.delta.kernel.internal.arrow;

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
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.HashMap;
import java.util.List;

/**
 * Test fixture that fabricates Arrow batches representing AddFile metadata.
 * Drives the kernel's {@code get_engine_data} entry point from JNR
 * transaction-write tests with hand-built file-metadata batches; the public
 * surface is {@link #createFileMetadata}, which returns the batch wrapped
 * in the FFI-export shape the kernel expects.
 */
public final class ArrowTestSupport {

    private ArrowTestSupport() {}

    /** Metadata for a single file being added in a transaction. */
    public static final class AddFileMetadata {
        private final String path;
        private final long numRows;
        private final long fileSize;

        public AddFileMetadata(String path, long numRows, long fileSize) {
            this.path = path;
            this.numRows = numRows;
            this.fileSize = fileSize;
        }
    }

    private static final RootAllocator rootAllocator = new RootAllocator();
    private static final Schema addFileMetadataSchema;

    static {
        Field path = new Field
            ("path", FieldType.notNullable(ArrowType.LargeUtf8.INSTANCE), /*children*/ null);
        Field size = new Field
            ("size", FieldType.notNullable(new ArrowType.Int(64, true)), /*children*/ null);
        Field modTime = new Field
            ("modificationTime", FieldType.notNullable(new ArrowType.Int(64, true)), /*children*/ null);

        // partition values field
        Field partitionValuesKeyField = new Field("key", FieldType.notNullable(new ArrowType.Utf8()), null);
        Field partitionValuesValueField = new Field("value", FieldType.nullable(new ArrowType.Utf8()), null);
        Field partitionValues = new Field("partitionValues",
            FieldType.nullable(new ArrowType.Map(false)),
            List.of(new Field("entries", FieldType.notNullable(new ArrowType.Struct()),
                List.of(partitionValuesKeyField, partitionValuesValueField))));

        // stats nested struct
        Field numRecords = new Field
            ("numRecords", FieldType.nullable(new ArrowType.Int(64, true)), /*children*/ null);
        Field stats = new Field(
            "stats",
            FieldType.nullable(ArrowType.Struct.INSTANCE),
            Arrays.asList(numRecords));

        addFileMetadataSchema  = new Schema(
            Arrays.asList(
                path,
                partitionValues,
                size,
                modTime,
                stats
            ),
            new HashMap<>());
    }

    public static ArrowFFIData getArrowAddRowMetadata(AddFileMetadata[] addFiles) {
        // arrowArray/arrowSchema are allocated from rootAllocator (never closed) because they
        // are released after the child allocator below is closed: the kernel releases the
        // array when it drops it, and getEngineData releases the schema.
        // The child allocator is used only for the transient VectorSchemaRoot and is closed
        // after export.
        try (BufferAllocator allocator = rootAllocator.newChildAllocator("ArrowTestSupport", 0, Long.MAX_VALUE);
             VectorSchemaRoot root = VectorSchemaRoot.create(addFileMetadataSchema, allocator)) {

        LargeVarCharVector pathVec = (LargeVarCharVector) root.getVector("path");
        pathVec.allocateNew(addFiles.length);

        MapVector partitionValsVec = (MapVector) root.getVector("partitionValues");
        partitionValsVec.allocateNew();
        var writer = partitionValsVec.getWriter();

        BigIntVector sizeVec = (BigIntVector) root.getVector("size");
        sizeVec.allocateNew(addFiles.length);

        BigIntVector modVec = (BigIntVector) root.getVector("modificationTime");
        modVec.allocateNew(addFiles.length);

        StructVector statsVec = (StructVector) root.getVector("stats");
        statsVec.allocateNew();
        BigIntVector numRecVec = (BigIntVector) statsVec.getChild("numRecords");
        numRecVec.allocateNew(addFiles.length);

        int index = 0;
        for (AddFileMetadata addFile : addFiles) {
            pathVec.setSafe(index, addFile.path.getBytes(StandardCharsets.UTF_8));
            writer.setPosition(index);
            writer.startMap();
            // - for future reference, to actually add entries do -
            // writer.startEntry();
            // writer.key().varChar().writeVarChar(new Text("partCol"));
            // writer.value().varChar().writeVarChar(new Text("partVal"));
            // writer.endEntry();
            writer.endMap();
            sizeVec.set(index, addFile.fileSize);
            modVec.set(index, System.currentTimeMillis());
            numRecVec.set(index, addFile.numRows);
            statsVec.setIndexDefined(index);
            index++;
        }
        statsVec.setValueCount(index);
        partitionValsVec.setValueCount(index);
        root.setRowCount(index);

        // Allocate FFI structs from rootAllocator so their memory outlives the child allocator.
        ArrowSchema arrowSchema = ArrowSchema.allocateNew(rootAllocator);
        Data.exportSchema(rootAllocator, root.getSchema(), null, arrowSchema);
        ArrowArray arrowArray = ArrowArray.allocateNew(rootAllocator);
        Data.exportVectorSchemaRoot(rootAllocator, root, null, arrowArray);
        // root closed automatically by try-with-resources; data already exported above

        return new ArrowFFIData(arrowArray, arrowSchema);
        } // child allocator closed here; VectorSchemaRoot data was already exported
    }

    /** Build an {@link ArrowFFIData} carrying a single AddFile-row batch. */
    public static ArrowFFIData createFileMetadata(String path, long numRows, long fileSize) {
        AddFileMetadata[] fileMetadata = { new AddFileMetadata(path, numRows, fileSize) };
        return getArrowAddRowMetadata(fileMetadata);
    }
}
