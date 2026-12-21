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

import io.delta.kernel.CommitActions;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.utils.CloseableIterator;

import java.util.Objects;

/**
 * JVM-kernel-backed {@link CommitActions} wrapping {@code kerneljvm.CommitActions}.
 * {@link #getActions()} bridges the kerneljvm column-batch iterator into the wrapper
 * namespace via {@link ColumnarBatchAdapter}, translating shaded {@code KernelException}s.
 */
@SuppressWarnings("try")
public final class JvmCommitActions implements CommitActions {

    private final kerneljvm.io.delta.kernel.CommitActions delegate;

    public JvmCommitActions(kerneljvm.io.delta.kernel.CommitActions delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public long getVersion() {
        return delegate.getVersion();
    }

    @Override
    public long getTimestamp() {
        return delegate.getTimestamp();
    }

    @Override
    public CloseableIterator<ColumnarBatch> getActions() {
        return JvmKernelExceptions.translatingIterator(delegate::getActions)
            .map(ColumnarBatchAdapter::wrap);
    }

    @Override
    public void close() throws Exception {
        delegate.close();
    }
}
