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

import io.delta.kernel.CommitActions;
import io.delta.kernel.utils.CloseableIterator;

/** Adapts unified commits without changing their independent lifetimes. */
final class JnrCommitActionsIter implements CloseableIterator<CommitActions> {
    private final io.delta.unified_kernel.CloseableIterator<
        io.delta.unified_kernel.CommitActions> delegate;

    JnrCommitActionsIter(
            io.delta.unified_kernel.CloseableIterator<
                io.delta.unified_kernel.CommitActions> delegate) {
        this.delegate = delegate;
    }

    @Override
    public boolean hasNext() {
        try {
            return delegate.hasNext();
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public CommitActions next() {
        try {
            return new JnrCommitActions(delegate.next());
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.none());
        }
    }

    @Override
    public void close() {
        delegate.close();
    }
}
