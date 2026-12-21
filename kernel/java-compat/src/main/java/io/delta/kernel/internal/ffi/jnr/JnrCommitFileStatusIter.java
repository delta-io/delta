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

import io.delta.kernel.internal.util.FileUris;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.kernel.CommitFileStatus;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

/**
 * Adapts copied Unified Kernel commit-file values and contextualizes lazy native errors.
 * Native commit-file locations are encoded URLs; java-compat FileStatus paths are decoded.
 */
final class JnrCommitFileStatusIter implements CloseableIterator<CommitFileStatus> {
    private final io.delta.unified_kernel.CloseableIterator<
        io.delta.unified_kernel.CommitFileStatus> delegate;
    private final JnrErrors.Context errorContext;

    JnrCommitFileStatusIter(
            io.delta.unified_kernel.CloseableIterator<
                io.delta.unified_kernel.CommitFileStatus> delegate,
            JnrErrors.Context errorContext) {
        this.delegate = delegate;
        this.errorContext = errorContext;
    }

    @Override
    public boolean hasNext() {
        try {
            return delegate.hasNext();
        } catch (RustException error) {
            throw JnrErrors.translate(error, errorContext);
        }
    }

    @Override
    public CommitFileStatus next() {
        try {
            return fromUnified(delegate.next());
        } catch (RustException error) {
            throw JnrErrors.translate(error, errorContext);
        }
    }

    static CommitFileStatus fromUnified(io.delta.unified_kernel.CommitFileStatus file) {
        return new CommitFileStatus(file.version(), FileStatus.of(
            FileUris.fromKernelUrl(file.path()), file.size(), file.modificationTime()));
    }

    @Override
    public void close() {
        delegate.close();
    }
}
