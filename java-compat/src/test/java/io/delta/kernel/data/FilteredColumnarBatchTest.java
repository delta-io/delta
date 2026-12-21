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

package io.delta.kernel.data;

import io.delta.kernel.types.DataType;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class FilteredColumnarBatchTest {

    /** Trivial ColumnVector backed by an int[] (booleans encoded as 0/1). */
    private static final class IntVector implements ColumnVector {
        private final int[] data;
        private final DataType type;

        IntVector(DataType type, int[] data) {
            this.type = type;
            this.data = data;
        }

        @Override
        public DataType getDataType() {
            return type;
        }

        @Override
        public int getSize() {
            return data.length;
        }

        @Override
        public boolean isNullAt(int rowId) {
            return false;
        }

        @Override
        public boolean getBoolean(int rowId) {
            return data[rowId] != 0;
        }

        @Override
        public int getInt(int rowId) {
            return data[rowId];
        }

        @Override
        public void close() {}
    }

    /** Trivial single-column ColumnarBatch backed by an IntVector. */
    private static final class IntBatch implements ColumnarBatch {
        private final StructType schema;
        private final ColumnVector col;

        IntBatch(StructType schema, ColumnVector col) {
            this.schema = schema;
            this.col = col;
        }

        @Override
        public StructType getSchema() {
            return schema;
        }

        @Override
        public ColumnVector getColumnVector(int ordinal) {
            if (ordinal != 0) {
                throw new IllegalArgumentException("ordinal");
            }
            return col;
        }

        @Override
        public int getSize() {
            return col.getSize();
        }
    }

    private static IntBatch newBatch(int... data) {
        StructType schema =
                new StructType(
                        Collections.singletonList(new StructField("v", IntegerType.INTEGER, true)));
        return new IntBatch(schema, new IntVector(IntegerType.INTEGER, data));
    }

    @Test
    void noSelectionVectorPrecomputesAllSelected() {
        IntBatch batch = newBatch(10, 20, 30);
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.empty());
        assertSame(batch, filtered.getData());
        assertFalse(filtered.getSelectionVector().isPresent());
        assertEquals(Optional.of(3), filtered.getPreComputedNumSelectedRows());
        assertFalse(filtered.getFilePath().isPresent());
    }

    @Test
    void withSelectionVectorLeavesPreComputedEmpty() {
        IntBatch batch = newBatch(10, 20, 30);
        ColumnVector sv = new IntVector(IntegerType.INTEGER, new int[] {1, 0, 1});
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.of(sv));
        assertEquals(Optional.empty(), filtered.getPreComputedNumSelectedRows());
    }

    @Test
    void getRowsWithSelectionVectorYieldsOnlySelected() throws Exception {
        IntBatch batch = newBatch(10, 20, 30, 40);
        ColumnVector sv = new IntVector(IntegerType.INTEGER, new int[] {1, 0, 1, 0});
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.of(sv));
        List<Integer> values = new ArrayList<>();
        try (CloseableIterator<Row> rows = filtered.getRows()) {
            while (rows.hasNext()) {
                values.add(rows.next().getInt(0));
            }
        }
        assertEquals(Arrays.asList(10, 30), values);
    }

    @Test
    void getRowsWithoutSelectionVectorDelegatesToBatch() {
        IntBatch batch = newBatch(10);
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.empty());
        // The minimal IntBatch above does not override getRows(), so the default throws.
        assertThrows(UnsupportedOperationException.class, filtered::getRows);
    }

    @Test
    void fourArgConstructorRejectsInconsistentPrecomputedCount() {
        IntBatch batch = newBatch(10, 20);
        // selectionVector empty -> precomputed must equal batch size (2)
        assertThrows(
                IllegalArgumentException.class,
                () -> new FilteredColumnarBatch(batch, Optional.empty(), "f", 1));
    }

    @Test
    void fourArgConstructorRejectsOutOfRangePrecomputedCount() {
        IntBatch batch = newBatch(10, 20);
        ColumnVector sv = new IntVector(IntegerType.INTEGER, new int[] {1, 0});
        assertThrows(
                IllegalArgumentException.class,
                () -> new FilteredColumnarBatch(batch, Optional.of(sv), "f", -1));
        assertThrows(
                IllegalArgumentException.class,
                () -> new FilteredColumnarBatch(batch, Optional.of(sv), "f", 3));
    }

    @Test
    void fourArgConstructorStoresFilePathAndCount() {
        IntBatch batch = newBatch(10, 20, 30);
        ColumnVector sv = new IntVector(IntegerType.INTEGER, new int[] {1, 0, 1});
        FilteredColumnarBatch filtered =
                new FilteredColumnarBatch(batch, Optional.of(sv), "/tmp/file.parquet", 2);
        assertEquals(Optional.of("/tmp/file.parquet"), filtered.getFilePath());
        assertEquals(Optional.of(2), filtered.getPreComputedNumSelectedRows());
    }

    @Test
    void getRowsAllSelectedSurvivors() throws Exception {
        IntBatch batch = newBatch(7, 8, 9);
        ColumnVector sv = new IntVector(IntegerType.INTEGER, new int[] {1, 1, 1});
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.of(sv));
        List<Integer> values = new ArrayList<>();
        try (CloseableIterator<Row> rows = filtered.getRows()) {
            while (rows.hasNext()) {
                values.add(rows.next().getInt(0));
            }
        }
        assertEquals(Arrays.asList(7, 8, 9), values);
    }

    /** Struct(int) column with a per-row null mask on the struct itself. */
    private static final class NullableStructVector implements ColumnVector {
        private final StructType type;
        private final boolean[] isNull;
        private final ColumnVector child;

        NullableStructVector(StructType type, boolean[] isNull, ColumnVector child) {
            this.type = type;
            this.isNull = isNull;
            this.child = child;
        }

        @Override public DataType getDataType() { return type; }
        @Override public int getSize() { return isNull.length; }
        @Override public boolean isNullAt(int rowId) { return isNull[rowId]; }
        @Override public ColumnVector getChild(int ordinal) {
            if (ordinal != 0) throw new IllegalArgumentException("ordinal");
            return child;
        }
        @Override public void close() {}
    }

    /** Two-column batch: an int column and a nullable struct(int) column. */
    private static final class StructBatch implements ColumnarBatch {
        private final StructType schema;
        private final ColumnVector intCol;
        private final ColumnVector structCol;

        StructBatch(StructType schema, ColumnVector intCol, ColumnVector structCol) {
            this.schema = schema;
            this.intCol = intCol;
            this.structCol = structCol;
        }

        @Override public StructType getSchema() { return schema; }
        @Override public ColumnVector getColumnVector(int ordinal) {
            if (ordinal == 0) return intCol;
            if (ordinal == 1) return structCol;
            throw new IllegalArgumentException("ordinal");
        }
        @Override public int getSize() { return intCol.getSize(); }
    }

    /** {@link Row#getStruct(int)} must return null when the struct vector is null at that row. */
    @Test
    void getStructReturnsNullWhenStructVectorIsNullAtRow() throws Exception {
        StructType inner = new StructType(
                Collections.singletonList(new StructField("c", IntegerType.INTEGER, true)));
        StructType outer = new StructType(
                Arrays.asList(
                        new StructField("v", IntegerType.INTEGER, true),
                        new StructField("dv", inner, true)));

        ColumnVector intCol = new IntVector(IntegerType.INTEGER, new int[] {10, 20});
        ColumnVector innerChild = new IntVector(IntegerType.INTEGER, new int[] {0, 99});
        ColumnVector structCol =
                new NullableStructVector(inner, new boolean[] {true, false}, innerChild);
        StructBatch batch = new StructBatch(outer, intCol, structCol);
        ColumnVector sv = new IntVector(IntegerType.INTEGER, new int[] {1, 1});
        FilteredColumnarBatch filtered = new FilteredColumnarBatch(batch, Optional.of(sv));

        try (CloseableIterator<Row> rows = filtered.getRows()) {
            assertTrue(rows.hasNext());
            Row r0 = rows.next();
            assertTrue(r0.isNullAt(1));
            assertNull(r0.getStruct(1), "null struct must surface as null Row");

            assertTrue(rows.hasNext());
            Row r1 = rows.next();
            assertFalse(r1.isNullAt(1));
            Row dv = r1.getStruct(1);
            assertNotNull(dv);
            assertEquals(99, dv.getInt(0));
        }
    }
}
