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

import java.io.IOException;
import java.util.Optional;

import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;
import io.delta.kernel.internal.jvm.utils.FileStatusAdapter;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.utils.FileStatus;

/** Reads JSON files into Delta Kernel columnar batches. */
public interface JsonHandler {

    /** Read JSON files in input order, projecting each row to {@code physicalSchema}. */
    default CloseableIterator<ColumnarBatch> readJsonFiles(
            CloseableIterator<FileStatus> files,
            StructType physicalSchema,
            Optional<Predicate> predicate) {
        throw new UnsupportedOperationException(
            "JsonHandler.readJsonFiles not implemented for this handler");
    }

    /** Wrap a JVM Kernel reader, adapting its files, schema, predicate, and output batches. */
    static JsonHandler wrap(kerneljvm.io.delta.kernel.engine.JsonHandler delegate) {
        if (delegate == null) {
            return null;
        }
        return new JsonHandler() {
            @Override
            public CloseableIterator<ColumnarBatch> readJsonFiles(
                    CloseableIterator<FileStatus> files,
                    StructType physicalSchema,
                    Optional<Predicate> predicate) {
                var javaFiles = CloseableIteratorAdapter.unwrap(
                    files.map(FileStatusAdapter::unwrap));
                var javaPredicate = predicate.map(p ->
                    (kerneljvm.io.delta.kernel.expressions.Predicate)
                        DropinExpressionWrappers.toJavaKernel(p));
                try {
                    return CloseableIteratorAdapter.wrap(delegate.readJsonFiles(
                        javaFiles, physicalSchema.toJavaKernelType(), javaPredicate))
                        .map(ColumnarBatchAdapter::wrap);
                } catch (IOException failure) {
                    throw new RuntimeException(failure);
                }
            }
        };
    }
}
