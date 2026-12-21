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

package io.delta.kernel.internal.commitrange;

import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitRange;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.utils.CloseableIterator;

import java.util.Set;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.commitrange.CommitRangeImpl}.
 * Callers downcast to this concrete type ({@code (CommitRangeImpl) commitRange}), so it
 * must own the public {@code io.delta.kernel.internal.commitrange.CommitRangeImpl} FQCN; the
 * JVM-backend wrapper {@code JvmCommitRange} extends this class to keep the cast succeeding
 * under either backend.
 *
 * <p>The class is non-final and its methods are overridable so backend subclasses
 * ({@code JvmCommitRange}, {@code JnrCommitRange}) can supply real impls; the defaults here
 * throw {@code UnsupportedOperationException}.
 */
public class CommitRangeImpl implements CommitRange {

    public java.util.List<?> getDeltaFiles() {
        throw new UnsupportedOperationException(
            "CommitRangeImpl.getDeltaFiles is not yet implemented in the drop-in wrapper "
                + "layer (commit-range / streaming).");
    }

    /**
     * Reads every commit in this range as a single flattened {@link ColumnarBatch} iterator,
     * requesting only the columns in {@code actionSet} and prepending {@code version} /
     * {@code timestamp} columns to each batch.
     */
    public CloseableIterator<ColumnarBatch> getActions(
            Engine engine, Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        throw new UnsupportedOperationException(
            "CommitRangeImpl.getActions is not yet implemented in the drop-in wrapper "
                + "layer (commit-range / streaming).");
    }

    /**
     * Reads every commit in this range as a per-commit {@link CommitActions} iterator,
     * requesting only the columns in {@code actionSet}.
     */
    @Override
    public CloseableIterator<CommitActions> getCommitActions(
            Engine engine, Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        throw new UnsupportedOperationException(
            "CommitRangeImpl.getCommitActions is not yet implemented in the drop-in wrapper "
                + "layer (commit-range / streaming).");
    }
}
