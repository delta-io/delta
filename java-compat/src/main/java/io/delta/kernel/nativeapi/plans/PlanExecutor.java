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

package io.delta.kernel.nativeapi.plans;

import java.util.List;

import org.apache.arrow.vector.VectorSchemaRoot;

import io.delta.kernel.nativeapi.CloseableIterator;
import io.delta.unified_kernel.engine.PlanExecutorCapabilities;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.schema.Schema;

/**
 * Public interface for implementing a PlanExecutor.
 *
 * A PlanExecutor is responsible for executing kernel-prescribed operations - either
 * an IO op (file listing, byte reads + writes, etc) or a logical query plan.
 * This interface exposes one method per Operation variant (see kernel's operation.proto / plan.proto
 * for the exact contract for each API).
 *
 * I/O and query methods default to throwing {@link UnsupportedOperationException},
 * so implementers only need to override the operations they support. A PlanExecutor is expected to
 * be aware of the semantics and expectations for each operation type and logical plan node.
 * The inherited {@link #capabilities()} defaults to {@link PlanExecutorCapabilities#Full}.
 */
public interface PlanExecutor extends io.delta.unified_kernel.engine.PlanExecutor {

    /**
     * List files at or after the given location.
     *
     * @param url the location to list from
     * @return a stream of file-metadata entries
     * @throws Exception to signal an execution failure
     */
    default CloseableIterator<FileMeta> listFiles(String url) throws Exception {
        throw new UnsupportedOperationException("listFiles is not supported");
    }

    /**
     * Read the requested byte slices.
     *
     * @param files the file slices to read, each an optional half-open byte range of a file
     * @return a stream of raw byte buffers, one per requested slice
     * @throws Exception to signal an execution failure
     */
    default CloseableIterator<byte[]> readBytes(List<FileSlice> files) throws Exception {
        throw new UnsupportedOperationException("readBytes is not supported");
    }

    /**
     * Stat a single file.
     *
     * @param url the location of the file to stat
     * @return the file-metadata entry for the requested file
     * @throws Exception to signal an execution failure
     */
    default FileMeta headFile(String url) throws Exception {
        throw new UnsupportedOperationException("headFile is not supported");
    }

    /**
     * Write bytes to a destination.
     *
     * @param url the destination location to write to
     * @param data the bytes to write
     * @param overwrite whether to overwrite an existing file at the destination
     * @throws Exception to signal an execution failure
     */
    default void writeBytes(String url, byte[] data, boolean overwrite) throws Exception {
        throw new UnsupportedOperationException("writeBytes is not supported");
    }

    /**
     * Atomically copy a file from a source to a destination.
     *
     * @param source the source location to copy from
     * @param destination the destination location to copy to
     * @throws Exception to signal an execution failure
     */
    default void atomicCopy(String source, String destination) throws Exception {
        throw new UnsupportedOperationException("atomicCopy is not supported");
    }

    /**
     * Read a Parquet file footer and return its schema.
     *
     * @param file the file-metadata entry describing the Parquet file to read
     * @return the Parquet file's schema as a kernel proto {@code StructType}
     * @throws Exception to signal an execution failure
     */
    default Schema.StructType parquetFooter(FileMeta file) throws Exception {
        throw new UnsupportedOperationException("parquetFooter is not supported");
    }

    /**
     * Execute a logical query plan.
     *
     * <p>Each batch must contain either only vectors from the selected allocator set's Java branch
     * or only borrowed vectors. A batch mixing the two is rejected.
     *
     * @param plan the deserialized proto {@code Plan}
     * @return a stream of columnar engine-data batches, each an Arrow {@link VectorSchemaRoot}
     * @throws Exception to signal an execution failure
     */
    default CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) throws Exception {
        throw new UnsupportedOperationException("executeQuery is not supported");
    }
}
