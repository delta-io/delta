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
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;

import java.io.IOException;

/**
 * Bridges between wrapper {@link ColumnarBatch} and shaded kernel
 * {@code kerneljvm.io.delta.kernel.data.ColumnarBatch}.
 *
 * <p>Same wrap/unwrap shape as {@link ColumnVectorAdapter} and {@link RowAdapter}. Used by
 * the JVM-kernel backend ({@code io.delta.kernel.internal.jvm.*}) to present a {@code kerneljvm}
 * scan-files batch as a wrapper {@link ColumnarBatch}, and by any code that needs the
 * reverse direction (wrapper batch into shaded-kernel APIs).
 *
 * <p>Both directions are full delegations -- no per-cell copy, no extra allocation. The
 * boundary classes share the same wire shape so each call forwards directly to the
 * delegate, wrapping nested column vectors via {@link ColumnVectorAdapter}.
 */
public final class ColumnarBatchAdapter {

    private ColumnarBatchAdapter() {}

    /** Present a shaded kernel {@code ColumnarBatch} as a wrapper {@link ColumnarBatch}. */
    public static ColumnarBatch wrap(kerneljvm.io.delta.kernel.data.ColumnarBatch delegate) {
        return delegate == null ? null : new WrapperColumnarBatch(delegate);
    }

    /**
     * Present a wrapper {@link ColumnarBatch} as a shaded kernel {@code ColumnarBatch}. If
     * {@code wrapper} came from {@link #wrap}, returns the original delegate.
     */
    public static kerneljvm.io.delta.kernel.data.ColumnarBatch unwrap(ColumnarBatch wrapper) {
        if (wrapper == null) {
            return null;
        }
        if (wrapper instanceof WrapperColumnarBatch) {
            return ((WrapperColumnarBatch) wrapper).delegate;
        }
        return new ShadedColumnarBatch(wrapper);
    }

    private static final class WrapperColumnarBatch implements ColumnarBatch {
        private final kerneljvm.io.delta.kernel.data.ColumnarBatch delegate;

        WrapperColumnarBatch(kerneljvm.io.delta.kernel.data.ColumnarBatch delegate) {
            this.delegate = delegate;
        }

        @Override
        public StructType getSchema() {
            return StructType.fromJavaKernelType(delegate.getSchema());
        }

        @Override
        public ColumnVector getColumnVector(int ordinal) {
            return ColumnVectorAdapter.wrap(delegate.getColumnVector(ordinal));
        }

        @Override
        public int getSize() {
            return delegate.getSize();
        }

        @Override
        public CloseableIterator<Row> getRows() {
            kerneljvm.io.delta.kernel.utils.CloseableIterator<
                    kerneljvm.io.delta.kernel.data.Row> kjvmRows = delegate.getRows();
            return new CloseableIterator<Row>() {
                @Override public boolean hasNext() { return kjvmRows.hasNext(); }
                @Override public Row next() { return RowAdapter.wrap(kjvmRows.next()); }
                @Override public void close() throws IOException { kjvmRows.close(); }
            };
        }
    }

    private static final class ShadedColumnarBatch
            implements kerneljvm.io.delta.kernel.data.ColumnarBatch {
        private final ColumnarBatch wrapper;

        ShadedColumnarBatch(ColumnarBatch wrapper) {
            this.wrapper = wrapper;
        }

        @Override
        public kerneljvm.io.delta.kernel.types.StructType getSchema() {
            StructType s = wrapper.getSchema();
            return s == null ? null : s.toJavaKernelType();
        }

        @Override
        public kerneljvm.io.delta.kernel.data.ColumnVector getColumnVector(int ordinal) {
            return ColumnVectorAdapter.unwrap(wrapper.getColumnVector(ordinal));
        }

        @Override
        public int getSize() {
            return wrapper.getSize();
        }

        @Override
        public kerneljvm.io.delta.kernel.utils.CloseableIterator<
                kerneljvm.io.delta.kernel.data.Row> getRows() {
            CloseableIterator<Row> wrapperRows = wrapper.getRows();
            return new kerneljvm.io.delta.kernel.utils.CloseableIterator<
                    kerneljvm.io.delta.kernel.data.Row>() {
                @Override public boolean hasNext() { return wrapperRows.hasNext(); }
                @Override public kerneljvm.io.delta.kernel.data.Row next() {
                    return RowAdapter.unwrap(wrapperRows.next());
                }
                @Override public void close() throws IOException { wrapperRows.close(); }
            };
        }
    }
}
