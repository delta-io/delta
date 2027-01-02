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

import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;

import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Field;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.atomic.AtomicBoolean;

/**
 * Implements {@link ColumnarBatch} backed by an Arrow {@link VectorSchemaRoot}.
 *
 * <p>The root-and-allocator constructor transfers ownership of both resources. Constructors that
 * adapt a Unified Kernel batch borrow its root and close the owning delegate instead. Column
 * vectors become invalid when this batch is closed. {@link #close()} is idempotent.
 */
public class ArrowColumnarBatch implements ColumnarBatch, AutoCloseable {

    private final VectorSchemaRoot root;
    private final BufferAllocator allocator;
    private final Runnable delegateClose;
    private final StructType schema;
    private final AtomicBoolean closed = new AtomicBoolean(false);

    public ArrowColumnarBatch(VectorSchemaRoot root, BufferAllocator allocator) {
        this.root = root;
        this.allocator = allocator;
        this.delegateClose = null;
        this.schema = convertSchema(root);
    }

    /** Compatibility-layer batch view over scan metadata owned by Unified Kernel. */
    public ArrowColumnarBatch(io.delta.unified_kernel.ScanMetadataBatch batch) {
        this.root = batch.data();
        this.allocator = null;
        this.delegateClose = batch::close;
        this.schema = convertSchema(root);
    }

    /** Compatibility-layer batch view over action data owned by the Unified Kernel iterator. */
    public ArrowColumnarBatch(io.delta.unified_kernel.helpers.arrow.ArrowBatch batch) {
        this.root = batch.data();
        this.allocator = null;
        this.delegateClose = batch::close;
        this.schema = convertSchema(root);
    }

    @Override
    public StructType getSchema() {
        return schema;
    }

    @Override
    public ColumnVector getColumnVector(int ordinal) {
        return new ArrowColumnVector(root.getFieldVectors().get(ordinal));
    }

    @Override
    public int getSize() {
        return root.getRowCount();
    }

    // getRows() uses the default implementation from ColumnarBatch, which creates
    // ColumnarBatchRow objects backed by this batch's column vectors.

    @Override
    public void close() {
        if (closed.compareAndSet(false, true)) {
            if (delegateClose != null) {
                delegateClose.run();
                return;
            }
            try {
                root.close();
            } finally {
                allocator.close();
            }
        }
    }

    private static StructType convertSchema(VectorSchemaRoot root) {
        List<StructField> fields = new ArrayList<>();
        for (Field arrowField : root.getSchema().getFields()) {
            fields.add(new StructField(
                arrowField.getName(),
                ArrowColumnVector.arrowFieldToKernelType(arrowField),
                arrowField.isNullable()));
        }
        return new StructType(fields);
    }
}
