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

package io.delta.kernel;

import io.delta.kernel.expressions.Column;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;

import java.util.Collections;
import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * Drop-in wrapper for {@code io.delta.kernel.DataWriteContext}.
 *
 * <p>Returned by {@link Transaction#getWriteContext(io.delta.kernel.engine.Engine,
 * io.delta.kernel.data.Row, java.util.Map)}. Carries the per-partition write metadata an
 * engine needs to lay out parquet files: the target directory the engine should write into
 * and the columns the engine should collect statistics for. Exposes a two-accessor surface:
 * {@link #getTargetDirectory()} and {@link #getStatisticsColumns()}.
 *
 * <p>Wraps a shaded kernel {@code DataWriteContext} so that {@link
 * Transaction#generateAppendActions(io.delta.kernel.engine.Engine, io.delta.kernel.data.Row,
 * io.delta.kernel.utils.CloseableIterator, DataWriteContext)} can recover it (the shaded
 * kernel asserts internally that the context originated from {@code getWriteContext}).
 *
 * @apiNote This dropin is a {@code final class} (not an {@code interface}) because the wrapper
 *     must hold the shaded delegate for FFI bridging. Callers should not attempt to implement
 *     {@code DataWriteContext}; always obtain instances via {@link Transaction#getWriteContext}.
 *     <p>Note: {@code getPartitionValues()} is intentionally omitted. The shaded kernel
 *     {@code DataWriteContext} exposes partition values only through package-private
 *     getters, so there is no public {@code getPartitionValues()} accessor. Callers that need
 *     the partition values should retain the {@code Map<String, Literal>} they passed into
 *     {@link Transaction#getWriteContext}.
 */
public final class DataWriteContext {

    private final kerneljvm.io.delta.kernel.DataWriteContext delegate;

    private DataWriteContext(kerneljvm.io.delta.kernel.DataWriteContext delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    /** Wrap an existing shaded kernel {@code DataWriteContext}. */
    public static DataWriteContext wrap(
            kerneljvm.io.delta.kernel.DataWriteContext delegate) {
        return delegate == null ? null : new DataWriteContext(delegate);
    }

    /** Exposes the shaded delegate for internal wrapper / FFI code. */
    public kerneljvm.io.delta.kernel.DataWriteContext unwrap() {
        return delegate;
    }

    /**
     * @return the directory under the table root the engine should write data files into.
     *     For unpartitioned tables this is the table root; for partitioned tables it is the
     *     Hive-style {@code col1=val1/col2=val2/} sub-directory.
     */
    public String getTargetDirectory() {
        return delegate.getTargetDirectory();
    }

    /** @return the columns the engine should collect statistics for when writing data files. */
    public List<Column> getStatisticsColumns() {
        return Collections.unmodifiableList(
            delegate.getStatisticsColumns().stream()
                .map(c -> (Column) DropinExpressionWrappers.wrap(c))
                .collect(Collectors.toList()));
    }

    @Override
    public String toString() {
        return delegate.toString();
    }
}
