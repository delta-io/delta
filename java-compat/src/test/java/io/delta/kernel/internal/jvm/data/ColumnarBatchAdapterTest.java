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

package io.delta.kernel.internal.jvm.data;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ColumnarBatchAdapterTest {

    /** Minimal kerneljvm batch that records `close()` and yields one row of a single int column. */
    private static kerneljvm.io.delta.kernel.data.ColumnarBatch buildShadedBatch(
            AtomicBoolean closeRecorder) {
        kerneljvm.io.delta.kernel.types.StructType schema =
                new kerneljvm.io.delta.kernel.types.StructType()
                        .add("v",
                                kerneljvm.io.delta.kernel.types.IntegerType.INTEGER,
                                true);
        return new kerneljvm.io.delta.kernel.data.ColumnarBatch() {
            @Override
            public kerneljvm.io.delta.kernel.types.StructType getSchema() { return schema; }
            @Override
            public kerneljvm.io.delta.kernel.data.ColumnVector getColumnVector(int ordinal) {
                return new kerneljvm.io.delta.kernel.data.ColumnVector() {
                    @Override public kerneljvm.io.delta.kernel.types.DataType getDataType() {
                        return kerneljvm.io.delta.kernel.types.IntegerType.INTEGER;
                    }
                    @Override public int getSize() { return 1; }
                    @Override public boolean isNullAt(int rowId) { return false; }
                    @Override public int getInt(int rowId) { return 7; }
                    @Override public void close() {}
                };
            }
            @Override public int getSize() { return 1; }
            @Override public kerneljvm.io.delta.kernel.utils.CloseableIterator<
                    kerneljvm.io.delta.kernel.data.Row> getRows() {
                return new kerneljvm.io.delta.kernel.utils.CloseableIterator<
                        kerneljvm.io.delta.kernel.data.Row>() {
                    private boolean done = false;
                    @Override public boolean hasNext() { return !done; }
                    @Override public kerneljvm.io.delta.kernel.data.Row next() {
                        done = true;
                        return new kerneljvm.io.delta.kernel.internal.data.GenericRow(
                                schema,
                                Collections.singletonMap(0, 7));
                    }
                    @Override public void close() {
                        if (closeRecorder != null) closeRecorder.set(true);
                    }
                };
            }
        };
    }

    private static kerneljvm.io.delta.kernel.data.ColumnarBatch buildShadedBatch() {
        return buildShadedBatch(null);
    }

    /** Wrapper-only ColumnarBatch (not produced by wrap). */
    private static ColumnarBatch buildSyntheticWrapperBatch() {
        StructType schema =
                new StructType(Collections.singletonList(
                        new StructField("v", IntegerType.INTEGER, true)));
        return new ColumnarBatch() {
            @Override public StructType getSchema() { return schema; }
            @Override public ColumnVector getColumnVector(int ordinal) {
                return new ColumnVector() {
                    @Override public io.delta.kernel.types.DataType getDataType() {
                        return IntegerType.INTEGER;
                    }
                    @Override public int getSize() { return 1; }
                    @Override public boolean isNullAt(int rowId) { return false; }
                    @Override public int getInt(int rowId) { return 11; }
                    @Override public void close() {}
                };
            }
            @Override public int getSize() { return 1; }
        };
    }

    @Test
    void unwrapOfWrapReturnsOriginalDelegate() {
        kerneljvm.io.delta.kernel.data.ColumnarBatch shaded = buildShadedBatch();
        ColumnarBatch wrapper = ColumnarBatchAdapter.wrap(shaded);
        // Identity, not equality: the proxy must be bypassed so kernel internals see the original.
        assertSame(shaded, ColumnarBatchAdapter.unwrap(wrapper));
    }

    @Test
    void unwrapOfNonWrapperUsesShadedProxy() {
        ColumnarBatch wrapperOnly = buildSyntheticWrapperBatch();
        kerneljvm.io.delta.kernel.data.ColumnarBatch shaded = ColumnarBatchAdapter.unwrap(wrapperOnly);
        assertNotNull(shaded);
        assertNotSame(wrapperOnly, shaded);
        assertEquals(1, shaded.getSize());
        assertNotNull(shaded.getSchema());
        assertEquals(11, shaded.getColumnVector(0).getInt(0));
    }

    @Test
    void wrapAndUnwrapHandleNull() {
        assertNull(ColumnarBatchAdapter.wrap(null));
        assertNull(ColumnarBatchAdapter.unwrap(null));
    }

    @Test
    void wrappedBatchGetRowsDelegatesAndRewrapsRows() throws Exception {
        kerneljvm.io.delta.kernel.data.ColumnarBatch shaded = buildShadedBatch();
        ColumnarBatch wrapper = ColumnarBatchAdapter.wrap(shaded);
        try (CloseableIterator<Row> rows = wrapper.getRows()) {
            assertTrue(rows.hasNext());
            Row r = rows.next();
            // Rows must be re-wrapped through RowAdapter so the shade boundary holds.
            assertFalse(r instanceof kerneljvm.io.delta.kernel.data.Row,
                    "rows must not leak the shaded namespace");
            assertEquals(7, r.getInt(0));
            assertFalse(rows.hasNext());
        }
    }

    @Test
    void wrappedBatchGetRowsClosePropagatesToDelegate() throws Exception {
        AtomicBoolean closed = new AtomicBoolean(false);
        kerneljvm.io.delta.kernel.data.ColumnarBatch shaded = buildShadedBatch(closed);
        ColumnarBatch wrapper = ColumnarBatchAdapter.wrap(shaded);
        CloseableIterator<Row> rows = wrapper.getRows();
        rows.close();
        assertTrue(closed.get(), "close() must propagate to the underlying kerneljvm iterator");
    }

    @Test
    void shadedProxyGetRowsDelegatesAndUnwrapsRows() throws Exception {
        StructType schema =
                new StructType(Collections.singletonList(
                        new StructField("v", IntegerType.INTEGER, true)));
        ColumnarBatch wrapperOnly = new ColumnarBatch() {
            @Override public StructType getSchema() { return schema; }
            @Override public ColumnVector getColumnVector(int ordinal) {
                throw new UnsupportedOperationException();
            }
            @Override public int getSize() { return 1; }
            @Override public CloseableIterator<Row> getRows() {
                return new CloseableIterator<Row>() {
                    private boolean done = false;
                    @Override public boolean hasNext() { return !done; }
                    @Override public Row next() {
                        done = true;
                        return RowAdapter.wrap(
                                new kerneljvm.io.delta.kernel.internal.data.GenericRow(
                                        new kerneljvm.io.delta.kernel.types.StructType().add(
                                                "v",
                                                kerneljvm.io.delta.kernel.types.IntegerType.INTEGER,
                                                true),
                                        Collections.singletonMap(0, 5)));
                    }
                    @Override public void close() {}
                };
            }
        };
        kerneljvm.io.delta.kernel.data.ColumnarBatch shaded =
                ColumnarBatchAdapter.unwrap(wrapperOnly);
        try (kerneljvm.io.delta.kernel.utils.CloseableIterator<
                kerneljvm.io.delta.kernel.data.Row> rows = shaded.getRows()) {
            assertTrue(rows.hasNext());
            kerneljvm.io.delta.kernel.data.Row r = rows.next();
            assertEquals(5, r.getInt(0));
            assertFalse(rows.hasNext());
        }
    }
}
