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

package io.delta.kernel.engine;

import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;
import io.delta.kernel.internal.jvm.utils.FileStatusAdapter;

import java.util.Optional;

/**
 * Drop-in wrapper interface mirroring the read-path subset of
 * {@code io.delta.kernel.engine.ParquetHandler}.
 *
 * <p>Only {@link #readParquetFiles} is exposed; the write accessors are not wrapped.
 *
 * <p>Default impls reflect what the JVM-backend supplies; FFI-backend engines do
 * not expose a Java parquet handler and inherit the throwing default on
 * {@link Engine#getParquetHandler}.
 */
public interface ParquetHandler {

    /**
     * Read a stream of Parquet files, projecting to {@code physicalSchema} and
     * (optionally) pushing {@code predicate} down to the Parquet reader.
     *
     * <p>Returns a stream of {@link FileReadResult}s mirroring the kerneljvm shape so
     * callers that map {@code getData} over the iterator work unchanged.
     */
    default CloseableIterator<FileReadResult> readParquetFiles(
            CloseableIterator<io.delta.kernel.utils.FileStatus> fileIter,
            StructType physicalSchema,
            Optional<Predicate> predicate) {
        throw new UnsupportedOperationException(
            "ParquetHandler.readParquetFiles not implemented for this handler.");
    }

    /**
     * Wrap a kerneljvm ParquetHandler, returning a wrapper-shaped instance that
     * forwards via the data adapters. Used by {@code JvmDefaultEngine}.
     */
    static ParquetHandler wrap(kerneljvm.io.delta.kernel.engine.ParquetHandler delegate) {
        if (delegate == null) return null;
        return new ParquetHandler() {
            @Override
            public CloseableIterator<FileReadResult> readParquetFiles(
                    CloseableIterator<io.delta.kernel.utils.FileStatus> fileIter,
                    StructType physicalSchema,
                    Optional<Predicate> predicate) {
                kerneljvm.io.delta.kernel.utils.CloseableIterator<
                        kerneljvm.io.delta.kernel.utils.FileStatus> kjvmFiles =
                    new kerneljvm.io.delta.kernel.utils.CloseableIterator<
                            kerneljvm.io.delta.kernel.utils.FileStatus>() {
                        @Override public boolean hasNext() { return fileIter.hasNext(); }
                        @Override public kerneljvm.io.delta.kernel.utils.FileStatus next() {
                            return FileStatusAdapter.unwrap(fileIter.next());
                        }
                        @Override public void close() throws java.io.IOException {
                            fileIter.close();
                        }
                    };
                Optional<kerneljvm.io.delta.kernel.expressions.Predicate> kjvmPred =
                    predicate.map(p ->
                        (kerneljvm.io.delta.kernel.expressions.Predicate)
                            DropinExpressionWrappers.toJavaKernel(p));
                try {
                    return CloseableIteratorAdapter.wrap(
                        delegate.readParquetFiles(
                            kjvmFiles, physicalSchema.toJavaKernelType(), kjvmPred))
                        .map(r -> new FileReadResult(
                            ColumnarBatchAdapter.wrap(r.getData()), r.getFilePath()));
                } catch (java.io.IOException e) {
                    throw new RuntimeException(e);
                }
            }
        };
    }
}
