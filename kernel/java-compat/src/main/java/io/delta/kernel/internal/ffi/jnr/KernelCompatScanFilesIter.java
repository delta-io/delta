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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import java.io.IOException;
import java.util.NoSuchElementException;

/**
 * Adapts Rust scan-metadata rows to the {@code {add, tableRoot}} row shape that
 * {@code Scan#getScanFiles(Engine)} returns.
 *
 * <p>The Rust FFI batch path produces the flattened {@code scan_row_schema}
 * ({@code path}, {@code size}, {@code deletionVector}, {@code fileConstantValues}, ...).
 * This remaps those columns into a virtual {@code {add, tableRoot}} view without copying
 * the batch payload; selection vectors pass through unchanged.
 *
 * <p>Drop this class once the FFI batch output emits {@code {add, tableRoot}} directly.
 */
public final class KernelCompatScanFilesIter implements CloseableIterator<FilteredColumnarBatch> {
    private final CloseableIterator<FilteredColumnarBatch> delegate;
    private final String tableRoot;
    private boolean closed;

    public KernelCompatScanFilesIter(
            CloseableIterator<FilteredColumnarBatch> delegate,
            String tableRoot) {
        this.delegate = delegate;
        this.tableRoot = tableRoot;
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) {
            throw new IllegalStateException("KernelCompatScanFilesIter is closed");
        }
        return delegate.hasNext();
    }

    @Override
    public synchronized FilteredColumnarBatch next() {
        if (!hasNext()) {
            throw new NoSuchElementException("KernelCompatScanFilesIter has no more elements");
        }

        FilteredColumnarBatch rawBatch = delegate.next();
        ColumnarBatch compatBatch = new KernelCompatScanFileBatch(rawBatch.getData(), tableRoot);
        return new FilteredColumnarBatch(compatBatch, rawBatch.getSelectionVector());
    }

    @Override
    public synchronized void close() throws IOException {
        if (closed) {
            return;
        }
        closed = true;
        delegate.close();
    }

    private static final class KernelCompatScanFileBatch implements ColumnarBatch {
        private final ColumnarBatch rawBatch;
        private final StructType schema;
        private final AddStructColumnVector addVector;
        private final TableRootColumnVector tableRootVector;

        private KernelCompatScanFileBatch(ColumnarBatch rawBatch, String tableRoot) {
            this.rawBatch = rawBatch;
            this.addVector = new AddStructColumnVector(rawBatch);
            this.tableRootVector = new TableRootColumnVector(tableRoot, rawBatch.getSize());
            this.schema = new StructType()
                .add("add", (StructType) addVector.getDataType(), true)
                .add("tableRoot", StringType.STRING, false);
        }

        @Override
        public StructType getSchema() {
            return schema;
        }

        @Override
        public ColumnVector getColumnVector(int ordinal) {
            if (ordinal == 0) {
                return addVector;
            } else if (ordinal == 1) {
                return tableRootVector;
            }
            throw new IllegalArgumentException(
                "Invalid column ordinal " + ordinal + " for scan file schema");
        }

        @Override
        public int getSize() {
            return rawBatch.getSize();
        }

    }

    private static final class AddStructColumnVector implements ColumnVector {
        private final StructType addSchema;
        private final ColumnVector pathVector;
        private final ColumnVector sizeVector;
        private final ColumnVector modificationTimeVector;
        private final ColumnVector statsVector;
        private final ColumnVector deletionVector;
        private final ColumnVector partitionValuesVector;
        private final ColumnVector tagsVector;
        private final ColumnVector baseRowIdVector;
        private final ColumnVector defaultRowCommitVersionVector;
        private final ColumnVector dataChangeVector;
        private final int size;

        private AddStructColumnVector(ColumnarBatch rawBatch) {
            StructType rawSchema = rawBatch.getSchema();

            int pathOrdinal = requireOrdinal(rawSchema, "path", "scan row");
            int sizeOrdinal = requireOrdinal(rawSchema, "size", "scan row");
            int modificationTimeOrdinal = requireOrdinal(rawSchema, "modificationTime", "scan row");
            int statsOrdinal = requireOrdinal(rawSchema, "stats", "scan row");
            int deletionVectorOrdinal = requireOrdinal(rawSchema, "deletionVector", "scan row");
            int fileConstantValuesOrdinal = requireOrdinal(rawSchema, "fileConstantValues", "scan row");

            this.pathVector = rawBatch.getColumnVector(pathOrdinal);
            this.sizeVector = rawBatch.getColumnVector(sizeOrdinal);
            this.modificationTimeVector = rawBatch.getColumnVector(modificationTimeOrdinal);
            this.statsVector = rawBatch.getColumnVector(statsOrdinal);
            this.deletionVector = rawBatch.getColumnVector(deletionVectorOrdinal);
            ColumnVector fileConstantValuesVector = rawBatch.getColumnVector(fileConstantValuesOrdinal);

            StructType fileConstantValuesType = requireStructType(
                rawSchema,
                fileConstantValuesOrdinal,
                "fileConstantValues",
                "scan row");
            int partitionValuesOrdinal = requireOrdinal(
                fileConstantValuesType, "partitionValues", "fileConstantValues");
            int tagsOrdinal = requireOrdinal(fileConstantValuesType, "tags", "fileConstantValues");
            int baseRowIdOrdinal = requireOrdinal(
                fileConstantValuesType, "baseRowId", "fileConstantValues");
            int defaultRowCommitVersionOrdinal = requireOrdinal(
                fileConstantValuesType, "defaultRowCommitVersion", "fileConstantValues");
            int dataChangeOrdinal = requireOrdinal(
                fileConstantValuesType, "dataChange", "fileConstantValues");

            this.partitionValuesVector = fileConstantValuesVector.getChild(partitionValuesOrdinal);
            this.tagsVector = fileConstantValuesVector.getChild(tagsOrdinal);
            this.baseRowIdVector = fileConstantValuesVector.getChild(baseRowIdOrdinal);
            this.defaultRowCommitVersionVector =
                fileConstantValuesVector.getChild(defaultRowCommitVersionOrdinal);
            this.dataChangeVector = fileConstantValuesVector.getChild(dataChangeOrdinal);
            this.size = rawBatch.getSize();

            this.addSchema = new StructType()
                .add("path", dataTypeFor(rawSchema, pathOrdinal), false)
                .add("partitionValues", dataTypeFor(fileConstantValuesType, partitionValuesOrdinal), false)
                .add("size", dataTypeFor(rawSchema, sizeOrdinal), false)
                .add("modificationTime", dataTypeFor(rawSchema, modificationTimeOrdinal), false)
                .add("dataChange", dataTypeFor(fileConstantValuesType, dataChangeOrdinal), false)
                .add("deletionVector", dataTypeFor(rawSchema, deletionVectorOrdinal), true)
                .add("tags", dataTypeFor(fileConstantValuesType, tagsOrdinal), true)
                .add("baseRowId", dataTypeFor(fileConstantValuesType, baseRowIdOrdinal), true)
                .add(
                    "defaultRowCommitVersion",
                    dataTypeFor(fileConstantValuesType, defaultRowCommitVersionOrdinal),
                    true)
                // Rust scan metadata always emits `stats`, so the compat view always
                // includes it too. The `Scan.getScanFiles(Engine)` default shape uses
                // `AddFile.SCHEMA_WITHOUT_STATS` and omits this field unless the caller
                // opts in via `getScanFiles(Engine, true)`. Callers matching the schema
                // by name are fine; callers expecting the default shape will see one
                // extra (nullable) column here.
                .add("stats", dataTypeFor(rawSchema, statsOrdinal), true);
        }

        @Override
        public DataType getDataType() {
            return addSchema;
        }

        @Override
        public int getSize() {
            return size;
        }

        @Override
        public boolean isNullAt(int rowId) {
            // Non-add rows in raw scan metadata have null path, which we treat as null add struct.
            return pathVector.isNullAt(rowId);
        }

        @Override
        public ColumnVector getChild(int ordinal) {
            switch (ordinal) {
                case 0:
                    return pathVector;
                case 1:
                    return partitionValuesVector;
                case 2:
                    return sizeVector;
                case 3:
                    return modificationTimeVector;
                case 4:
                    return dataChangeVector;
                case 5:
                    return deletionVector;
                case 6:
                    return tagsVector;
                case 7:
                    return baseRowIdVector;
                case 8:
                    return defaultRowCommitVersionVector;
                case 9:
                    return statsVector;
                default:
                    throw new IllegalArgumentException(
                        "Invalid add struct child ordinal " + ordinal);
            }
        }

        @Override
        public void close() {
            // No-op: vectors are owned by the wrapped raw batch.
        }
    }

    private static final class TableRootColumnVector implements ColumnVector {
        private final String tableRoot;
        private final int size;

        private TableRootColumnVector(String tableRoot, int size) {
            this.tableRoot = tableRoot;
            this.size = size;
        }

        @Override
        public DataType getDataType() {
            return StringType.STRING;
        }

        @Override
        public int getSize() {
            return size;
        }

        @Override
        public boolean isNullAt(int rowId) {
            return false;
        }

        @Override
        public String getString(int rowId) {
            return tableRoot;
        }

        @Override
        public void close() {
            // No-op: scalar constant vector.
        }
    }

    private static int requireOrdinal(StructType schema, String fieldName, String context) {
        int ordinal = schema.indexOf(fieldName);
        if (ordinal < 0) {
            throw new IllegalArgumentException(
                "Missing required field '" + fieldName + "' in " + context + " schema: " + schema);
        }
        return ordinal;
    }

    private static StructType requireStructType(
            StructType schema,
            int ordinal,
            String fieldName,
            String context) {
        DataType fieldType = dataTypeFor(schema, ordinal);
        if (!(fieldType instanceof StructType structType)) {
            throw new IllegalArgumentException(
                "Expected '" + fieldName + "' in " + context + " schema to be StructType, got "
                    + fieldType);
        }
        return structType;
    }

    private static DataType dataTypeFor(StructType schema, int ordinal) {
        StructField field = schema.fields().get(ordinal);
        return field.getDataType();
    }
}
