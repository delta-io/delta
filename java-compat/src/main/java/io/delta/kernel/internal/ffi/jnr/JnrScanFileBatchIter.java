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

import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.utils.CloseableIterator;
import java.util.NoSuchElementException;
import io.delta.kernel.internal.arrow.ArrowColumnarBatch;
import io.delta.kernel.internal.arrow.BooleanColumnVector;
import io.delta.unified_kernel.ScanMetadataBatch;
import io.delta.unified_kernel.exceptions.RustException;

/** Java Kernel batch views and empty-batch policy over the native scan iterator. */
final class JnrScanFileBatchIter implements CloseableIterator<FilteredColumnarBatch> {
    private final io.delta.unified_kernel.CloseableIterator<ScanMetadataBatch> delegate;
    private FilteredColumnarBatch prefetched;
    private boolean closed;

    JnrScanFileBatchIter(io.delta.unified_kernel.CloseableIterator<ScanMetadataBatch> delegate) {
        this.delegate = delegate;
    }

    @Override
    public synchronized boolean hasNext() {
        if (closed) throw new IllegalStateException("JnrScanFileBatchIter is closed");
        if (prefetched != null) return true;
        try {
            while (delegate.hasNext()) {
                ScanMetadataBatch batch = delegate.next();
                if (batch.data().getRowCount() == 0) {
                    continue;
                }
                try {
                    prefetched = new FilteredColumnarBatch(new ArrowColumnarBatch(batch),
                        batch.selection().map(BooleanColumnVector::new));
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
    public synchronized FilteredColumnarBatch next() {
        if (!hasNext()) throw new NoSuchElementException("No more scan metadata");
        FilteredColumnarBatch result = prefetched;
        prefetched = null;
        return result;
    }

    @Override
    public synchronized void close() {
        if (closed) return;
        closed = true;
        prefetched = null;
        try {
            delegate.close();
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }
}
