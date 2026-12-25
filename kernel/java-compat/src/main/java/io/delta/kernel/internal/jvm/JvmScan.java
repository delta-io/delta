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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.Scan;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.internal.jvm.data.ColumnVectorAdapter;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;

import java.util.Objects;
import java.util.Optional;

/**
 * JVM-kernel-backed {@link Scan} that wraps a {@code kerneljvm.Scan}.
 *
 * <p>{@link #getScanFiles(Engine)} bridges the {@code kerneljvm} scan-file iterator
 * (yielding {@code kerneljvm.FilteredColumnarBatch}es) into wrapper
 * {@link FilteredColumnarBatch}es via {@link ColumnarBatchAdapter} +
 * {@link ColumnVectorAdapter}. The adapters are full delegations -- no per-cell copy --
 * so the iteration is zero-cost beyond the per-batch wrapping.
 *
 * <p>{@link #getScanState(Engine)} bridges the {@code kerneljvm} scan-state {@link Row}
 * via {@link RowAdapter#wrap(kerneljvm.io.delta.kernel.data.Row)}.
 */
public final class JvmScan implements Scan {

    private final kerneljvm.io.delta.kernel.Scan delegate;

    public JvmScan(kerneljvm.io.delta.kernel.Scan delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
        kerneljvm.io.delta.kernel.utils.CloseableIterator<
                kerneljvm.io.delta.kernel.data.FilteredColumnarBatch> shadedIter =
            delegate.getScanFiles(JvmEngineDelegateAccess.require(engine));
        return CloseableIteratorAdapter.wrap(shadedIter).map(JvmScan::wrapBatch);
    }

    /**
     * Mirror of the kerneljvm {@code ScanImpl#getScanFiles(Engine, boolean)} overload.
     * Surfaced here so the dropin {@code io.delta.kernel.internal.ScanImpl} can route
     * callers' stats-projection path to the JVM backend without itself
     * importing the kerneljvm namespace.
     *
     * <p>If the wrapped {@link kerneljvm.io.delta.kernel.Scan} is not actually a
     * {@code kerneljvm} {@code ScanImpl} (e.g. a stub Scan in tests), falls back to
     * the 1-arg {@link #getScanFiles(Engine)} call.
     */
    public CloseableIterator<FilteredColumnarBatch> getScanFiles(
            Engine engine, boolean includeStats) {
        if (delegate instanceof kerneljvm.io.delta.kernel.internal.ScanImpl) {
            kerneljvm.io.delta.kernel.internal.ScanImpl kjvmImpl =
                (kerneljvm.io.delta.kernel.internal.ScanImpl) delegate;
            kerneljvm.io.delta.kernel.utils.CloseableIterator<
                    kerneljvm.io.delta.kernel.data.FilteredColumnarBatch> shadedIter =
                kjvmImpl.getScanFiles(JvmEngineDelegateAccess.require(engine), includeStats);
            return CloseableIteratorAdapter.wrap(shadedIter).map(JvmScan::wrapBatch);
        }
        return getScanFiles(engine);
    }

    @Override
    public Row getScanState(Engine engine) {
        return RowAdapter.wrap(delegate.getScanState(JvmEngineDelegateAccess.require(engine)));
    }

    @Override
    public Optional<Predicate> getRemainingFilter() {
        return delegate.getRemainingFilter().map(p -> (Predicate) DropinExpressionWrappers.wrap(p));
    }

    @Override
    public void close() {
        // kerneljvm.Scan is not AutoCloseable; nothing to release.
    }

    private static FilteredColumnarBatch wrapBatch(
            kerneljvm.io.delta.kernel.data.FilteredColumnarBatch shaded) {
        ColumnarBatch data = ColumnarBatchAdapter.wrap(shaded.getData());
        Optional<ColumnVector> sv = shaded.getSelectionVector().map(ColumnVectorAdapter::wrap);
        return new FilteredColumnarBatch(data, sv);
    }
}
