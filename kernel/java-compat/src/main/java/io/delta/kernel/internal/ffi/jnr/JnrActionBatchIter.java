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

import io.delta.unified_kernel.exceptions.RustException;

import io.delta.kernel.internal.arrow.ArrowColumnarBatch;
import io.delta.unified_kernel.helpers.arrow.ArrowBatch;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.utils.CloseableIterator;
import java.util.NoSuchElementException;

/** Java batch views and empty-batch filtering over a unified action iterator. */
final class JnrActionBatchIter implements CloseableIterator<ColumnarBatch> {
    private final io.delta.unified_kernel.CloseableIterator<ArrowBatch> delegate;
    private ColumnarBatch pending;
    private boolean closed;

    JnrActionBatchIter(io.delta.unified_kernel.CloseableIterator<ArrowBatch> delegate) {
        this.delegate = delegate;
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) throw new IllegalStateException("JnrActionBatchIter is closed");
        if (pending != null) return true;
        try {
            while (delegate.hasNext()) {
                ArrowBatch batch = delegate.next();
                if (batch.data().getRowCount() == 0) {
                    continue;
                }
                try {
                    pending = new ArrowColumnarBatch(batch);
                } catch (RuntimeException | Error failure) {
                    closed = true;
                    DelegateCleanup.closeSuppressing(delegate, failure);
                    throw failure;
                }
                return true;
            }
            return false;
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public synchronized ColumnarBatch next() {
        if (!hasNext()) throw new NoSuchElementException("No more action batches");
        ColumnarBatch result = pending;
        pending = null;
        return result;
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        pending = null;
        delegate.close();
    }
}
