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

import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.NoSuchElementException;
import java.util.Objects;
import java.util.Optional;

import io.delta.kernel.internal.arrow.ColumnarBatchArrowConverter;
import io.delta.kernel.internal.schema.ProtoSchemaConverter;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.nativeapi.CloseableIterator;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.unified_kernel.engine.PlanExecutorCapabilities;
import io.delta.unified_kernel.executor.FileStorage;
import io.delta.unified_kernel.executor.StoragePlanExecutor;
import io.delta.unified_kernel.executor.StoragePlanExecutor.ScanFileBatch;
import io.delta.unified_kernel.executor.StoragePlanExecutor.ScanFileReader;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.defaults.engine.fileio.FileIO;
import io.delta.kernel.defaults.engine.fileio.InputFile;
import io.delta.kernel.defaults.engine.fileio.SeekableInputStream;
import io.delta.kernel.engine.FileReadResult;
import io.delta.kernel.engine.JsonHandler;
import io.delta.kernel.engine.ParquetHandler;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.schema.Schema;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.FileStatus;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.hadoop.fs.FileSystem;
import org.apache.hadoop.fs.Path;

/**
 * Java Kernel compatibility plan executor backed by {@link FileIO} (or a Hadoop
 * {@link FileSystem}).
 *
 * <p>Allows connectors that supply Java Kernel's {@link FileIO}, {@link JsonHandler}, and
 * {@link ParquetHandler} to run Unified Kernel plan execution through a single executor.
 *
 * <p>Ownership: the {@link FileIO} / {@link FileSystem}, handlers, and allocator are borrowed from
 * the caller and are never closed. When constructed with {@link FileIO}, the {@link FileIO} must
 * accept and return decoded, absolute paths with a URI scheme; because Java Kernel's
 * {@link FileStatus} carries only path, size, and modification time, {@link #headFile(String)}
 * does not reject directories unless {@link FileIO#getFileStatus} does.
 *
 * <p>I/O parallelism:
 * <ul>
 *   <li>Constructors execute JSON scans, Parquet scans, and {@link #readBytes(List)} serially,
 *       passing one file at a time to {@link JsonHandler#readJsonFiles} and
 *       {@link ParquetHandler#readParquetFiles}.</li>
 *   <li>{@link #withOrderedParquetReads} passes the entire Parquet file group to
 *       {@link ParquetHandler#readParquetFiles} in one call so the handler may read ahead in
 *       parallel across files while emitting batches strictly in input file order. If a scan group
 *       contains duplicate paths, it falls back to serial single-file reads. JSON scans and
 *       {@link #readBytes(List)} remain serial and lazy in both modes.</li>
 * </ul>
 */
public final class FileIOPlanExecutor implements PlanExecutor {
    private final StoragePlanExecutor delegate;

    /**
     * Creates a serial FileIO executor borrowing a caller-owned allocator set. The caller must
     * keep the set open until every sharing engine, returned batch, and retained export releases.
     *
     * @param jsonHandler borrowed JSON reader
     * @param parquetHandler borrowed Parquet reader
     * @param fileIO borrowed storage backend
     * @param allocators borrowed Java and foreign branches; output batches use Java
     */
    public FileIOPlanExecutor(JsonHandler jsonHandler, ParquetHandler parquetHandler,
            FileIO fileIO, AllocatorSet allocators) {
        this(jsonHandler, parquetHandler,
            new FileIOStorage(Objects.requireNonNull(fileIO, "fileIO")), allocators, false);
    }

    /**
     * Creates a serial Hadoop executor borrowing a caller-owned allocator set.
     *
     * @param jsonHandler borrowed JSON reader
     * @param parquetHandler borrowed Parquet reader
     * @param fileSystem borrowed Hadoop filesystem
     * @param allocators borrowed branches, kept open until all engines and exports release
     */
    public FileIOPlanExecutor(JsonHandler jsonHandler, ParquetHandler parquetHandler,
            FileSystem fileSystem, AllocatorSet allocators) {
        this(jsonHandler, parquetHandler, FileStorage.fromHadoop(fileSystem), allocators, false);
    }

    /**
     * Creates a grouped FileIO executor borrowing a caller-owned allocator set.
     *
     * @param jsonHandler borrowed JSON reader
     * @param parquetHandler ordered Parquet reader supporting grouped multi-file input
     * @param fileIO borrowed storage backend
     * @param allocators borrowed branches, kept open until all engines and exports release
     * @return executor using the Java branch for output batches
     */
    public static FileIOPlanExecutor withOrderedParquetReads(JsonHandler jsonHandler,
            ParquetHandler parquetHandler, FileIO fileIO, AllocatorSet allocators) {
        return new FileIOPlanExecutor(jsonHandler, parquetHandler,
            new FileIOStorage(Objects.requireNonNull(fileIO, "fileIO")), allocators, true);
    }

    /**
     * Creates a grouped Hadoop executor borrowing a caller-owned allocator set.
     *
     * @param jsonHandler borrowed JSON reader
     * @param parquetHandler ordered Parquet reader supporting grouped multi-file input
     * @param fileSystem borrowed Hadoop filesystem
     * @param allocators borrowed branches, kept open until all engines and exports release
     * @return executor using the Java branch for output batches
     */
    public static FileIOPlanExecutor withOrderedParquetReads(JsonHandler jsonHandler,
            ParquetHandler parquetHandler, FileSystem fileSystem, AllocatorSet allocators) {
        return new FileIOPlanExecutor(jsonHandler, parquetHandler,
            FileStorage.fromHadoop(fileSystem), allocators, true);
    }

    private FileIOPlanExecutor(JsonHandler jsonHandler, ParquetHandler parquetHandler,
            FileStorage storage, AllocatorSet allocators, boolean groupedParquet) {
        this.delegate = new StoragePlanExecutor(storage, allocators,
            createScanFileReader(jsonHandler, parquetHandler, groupedParquet));
    }

    /** Returns the caller-owned Java and foreign branches. */
    @Override
    public Optional<AllocatorSet> getAllocators() {
        return delegate.getAllocators();
    }

    /**
     * Returns metadata for the file at {@code url}.
     *
     * @param url absolute kernel URL of the file
     * @return file metadata with a canonical kernel URL, size, and modification time
     * @throws IllegalArgumentException if {@code url} is not an absolute filesystem URL
     * @throws IOException if the file cannot be accessed or does not exist
     */
    @Override
    public FileMeta headFile(String url) throws IOException {
        return delegate.headFile(url);
    }

    /**
     * Lists directory entries at or after {@code url}. Callers own the returned iterator and must
     * close it.
     *
     * @param url absolute kernel URL acting as the inclusive lower-bound marker
     * @return closeable iterator of matching file metadata entries
     * @throws IllegalArgumentException if {@code url} is not an absolute filesystem URL
     * @throws IOException if listing fails
     */
    @Override
    public CloseableIterator<FileMeta> listFiles(String url) throws IOException {
        return asKernelIterator(delegate.listFiles(url));
    }

    /**
     * Lazily reads each requested byte slice serially in input order. Callers must close the
     * returned iterator.
     *
     * @param files ordered list of file slices to read
     * @return closeable iterator yielding one byte array per slice
     */
    @Override
    public CloseableIterator<byte[]> readBytes(List<FileSlice> files) {
        return asKernelIterator(delegate.readBytes(files));
    }

    /**
     * Reads and converts the Parquet footer schema for {@code file}.
     *
     * @param file metadata of the Parquet file, with non-negative byte size
     * @return converted proto schema from the Parquet footer
     * @throws IllegalArgumentException if {@code file.getSize()} is negative or the URL is invalid
     * @throws IOException if the footer cannot be read or parsed
     */
    @Override
    public Schema.StructType parquetFooter(FileMeta file) throws IOException {
        return delegate.parquetFooter(file);
    }

    /**
     * Returns the capabilities supported by this executor ({@link PlanExecutorCapabilities#IoOnly}).
     *
     * @return {@link PlanExecutorCapabilities#IoOnly}
     */
    @Override
    public PlanExecutorCapabilities capabilities() {
        return delegate.capabilities();
    }

    /**
     * Executes a single-node JSON scan, Parquet scan, or zero-row Values plan.
     *
     * <p>JSON scans always read files serially. Parquet scans read serially when constructed via
     * the public constructors, or hand the full file group to {@link ParquetHandler#readParquetFiles}
     * (enabling handler-managed read-ahead parallelism while enforcing input file order) when
     * created via {@link #withOrderedParquetReads}. Callers own each returned
     * {@link VectorSchemaRoot} and must close both the batches and the returned iterator.
     *
     * @param plan single leaf scan or empty Values plan
     * @return closeable iterator of Arrow batches matching the plan's schema
     * @throws IOException if scan execution fails with an I/O error
     * @throws UnsupportedOperationException if the plan contains unsupported operators, file
     *     constant columns, or unsupported metadata columns
     */
    @Override
    public CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) throws IOException {
        return asKernelIterator(delegate.executeQuery(plan));
    }

    private static ScanFileReader createScanFileReader(
            JsonHandler jsonHandler,
            ParquetHandler parquetHandler,
            boolean groupedParquet) {
        JsonHandler jsonReader = Objects.requireNonNull(jsonHandler, "jsonHandler");
        ParquetHandler parquetReader = Objects.requireNonNull(parquetHandler, "parquetHandler");
        return new ScanFileReader() {
            private final ReadSchemaCache readSchemaCache = new ReadSchemaCache();

            @Override
            public io.delta.unified_kernel.CloseableIterator<VectorSchemaRoot> readJson(
                    ScanFile file, Schema.StructType schema, BufferAllocator batchAllocator) {
                var batches = jsonReader.readJsonFiles(
                    fileStatuses(file), readSchemaCache.get(schema), Optional.empty());
                return toArrowBatches(batches, schema, batchAllocator);
            }

            @Override
            public io.delta.unified_kernel.CloseableIterator<VectorSchemaRoot> readParquet(
                    ScanFile file, Schema.StructType schema, BufferAllocator batchAllocator) {
                var batches = parquetReader.readParquetFiles(
                    fileStatuses(file), readSchemaCache.get(schema), Optional.empty())
                    .map(FileReadResult::getData);
                return toArrowBatches(batches, schema, batchAllocator);
            }

            private io.delta.unified_kernel.CloseableIterator<ScanFileBatch> readParquetFilesSerial(
                    List<ScanFile> files, Schema.StructType schema,
                    BufferAllocator batchAllocator) {
                return ScanFileReader.super.readParquetFiles(files, schema, batchAllocator);
            }

            @Override
            public io.delta.unified_kernel.CloseableIterator<ScanFileBatch> readParquetFiles(
                    List<ScanFile> files, Schema.StructType schema,
                    BufferAllocator batchAllocator) {
                if (!groupedParquet) {
                    return readParquetFilesSerial(files, schema, batchAllocator);
                }
                Map<Path, ScanFile> sources = new HashMap<>();
                List<FileStatus> fileStatuses = new ArrayList<>(files.size());
                for (ScanFile file : files) {
                    FileStatus status = toFileStatus(file);
                    // Paths alone cannot distinguish multiple scan entries for the same file.
                    if (sources.put(new Path(status.getPath()), file) != null) {
                        return readParquetFilesSerial(files, schema, batchAllocator);
                    }
                    fileStatuses.add(status);
                }
                var statuses = CloseableIterator.fromIterator(fileStatuses.iterator());
                var batches = parquetReader.readParquetFiles(
                    statuses, readSchemaCache.get(schema), Optional.empty());
                return mapBatches(batches, result -> {
                    ScanFile source = sources.get(new Path(result.getFilePath()));
                    if (source == null) {
                        throw new IllegalStateException(
                            "Parquet reader returned an unknown file");
                    }
                    return new ScanFileBatch(source, ColumnarBatchArrowConverter.toArrow(
                        result.getData(), schema, batchAllocator));
                });
            }
        };
    }

    private static CloseableIterator<FileStatus> fileStatuses(ScanFile file) {
        return CloseableIterator.fromIterator(List.of(toFileStatus(file)).iterator());
    }

    private static FileStatus toFileStatus(ScanFile file) {
        var metadata = file.getMeta();
        return FileStatus.of(FileUris.fromKernelUrl(metadata.getLocation()),
            metadata.getSize(), metadata.getLastModified());
    }

    // A single entry bounds retention while per-file callbacks reuse a scan's schema.
    private static final class ReadSchemaCache {
        private Schema.StructType protoSchema;
        private StructType kernelSchema;

        synchronized StructType get(Schema.StructType requestedSchema) {
            if (kernelSchema == null || !requestedSchema.equals(protoSchema)) {
                StructType convertedSchema = ProtoSchemaConverter.toKernelSchema(requestedSchema);
                protoSchema = requestedSchema;
                kernelSchema = convertedSchema;
            }
            return kernelSchema;
        }
    }

    private static io.delta.unified_kernel.CloseableIterator<VectorSchemaRoot> toArrowBatches(
            io.delta.kernel.utils.CloseableIterator<ColumnarBatch> batches,
            Schema.StructType schema,
            BufferAllocator allocator) {
        return mapBatches(batches,
            batch -> ColumnarBatchArrowConverter.toArrow(batch, schema, allocator));
    }

    private interface BatchMapper<T, U> {
        U map(T batch) throws IOException;
    }

    private static <T, U> io.delta.unified_kernel.CloseableIterator<U> mapBatches(
            io.delta.kernel.utils.CloseableIterator<T> batches, BatchMapper<T, U> mapper) {
        return new io.delta.unified_kernel.CloseableIterator<>() {
            private boolean closed;

            @Override
            public boolean hasNext() {
                if (closed) {
                    return false;
                }
                try {
                    if (batches.hasNext()) {
                        return true;
                    }
                    close();
                    return false;
                } catch (RuntimeException | Error failure) {
                    closeSuppressing(failure);
                    throw failure;
                }
            }

            @Override
            public U next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                try {
                    return mapper.map(batches.next());
                } catch (IOException failure) {
                    closeSuppressing(failure);
                    throw new UncheckedIOException(failure);
                } catch (RuntimeException | Error failure) {
                    closeSuppressing(failure);
                    throw failure;
                }
            }

            @Override
            public void close() {
                if (closed) {
                    return;
                }
                closed = true;
                try {
                    batches.close();
                } catch (IOException failure) {
                    throw new UncheckedIOException(failure);
                }
            }

            private void closeSuppressing(Throwable failure) {
                try {
                    close();
                } catch (RuntimeException | Error closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
        };
    }

    private static <T> CloseableIterator<T> asKernelIterator(
            io.delta.unified_kernel.CloseableIterator<T> iterator) {
        return new CloseableIterator<>() {
            private boolean closed;

            @Override
            public boolean hasNext() {
                if (closed) {
                    return false;
                }
                try {
                    if (iterator.hasNext()) {
                        return true;
                    }
                    close();
                    return false;
                } catch (RuntimeException | Error failure) {
                    closeSuppressing(failure);
                    throw failure;
                }
            }

            @Override
            public T next() {
                if (!hasNext()) {
                    throw new NoSuchElementException();
                }
                try {
                    return iterator.next();
                } catch (RuntimeException | Error failure) {
                    closeSuppressing(failure);
                    throw failure;
                }
            }

            @Override
            public void close() {
                if (!closed) {
                    closed = true;
                    iterator.close();
                }
            }

            private void closeSuppressing(Throwable failure) {
                try {
                    close();
                } catch (RuntimeException | Error closeFailure) {
                    failure.addSuppressed(closeFailure);
                }
            }
        };
    }

    private static final class FileIOStorage implements FileStorage {
        private final FileIO fileIO;

        private FileIOStorage(FileIO fileIO) {
            this.fileIO = fileIO;
        }

        @Override
        public FileMeta headFile(String url) throws IOException {
            FileStatus status = Objects.requireNonNull(
                fileIO.getFileStatus(toFileIOPath(url)), "fileIO returned null FileStatus");
            return fileMeta(status);
        }

        @Override
        public io.delta.unified_kernel.CloseableIterator<FileMeta> listFiles(String url)
                throws IOException {
            io.delta.kernel.utils.CloseableIterator<FileStatus> statuses = Objects.requireNonNull(
                fileIO.listFrom(toFileIOPath(url)), "fileIO returned null iterator");
            return mapBatches(statuses, FileIOStorage::fileMeta);
        }

        @Override
        public SeekableStream open(String url, long length) throws IOException {
            InputFile inputFile = Objects.requireNonNull(
                fileIO.newInputFile(toFileIOPath(url), length), "fileIO returned null InputFile");
            SeekableInputStream stream = Objects.requireNonNull(
                inputFile.newStream(), "inputFile returned null SeekableInputStream");
            return new SeekableStream() {
                @Override
                public int read() throws IOException {
                    return stream.read();
                }

                @Override
                public int read(byte[] b, int off, int len) throws IOException {
                    return stream.read(b, off, len);
                }

                @Override
                public long getPos() throws IOException {
                    return stream.getPos();
                }

                @Override
                public void seek(long newPos) throws IOException {
                    stream.seek(newPos);
                }

                @Override
                public void readFully(byte[] buffer, int offset, int len) throws IOException {
                    if (len > 0) {
                        stream.readFully(buffer, offset, len);
                    }
                }

                @Override
                public void close() throws IOException {
                    stream.close();
                }
            };
        }

        private static String toFileIOPath(String url) {
            FileStorage.validateAbsoluteUrl(url);
            return FileUris.fromKernelUrl(url);
        }

        private static FileMeta fileMeta(FileStatus status) {
            Objects.requireNonNull(status, "fileIO returned null FileStatus");
            String path = Objects.requireNonNull(status.getPath(), "FileStatus path is null");
            if (!FileUris.hasScheme(path)) {
                throw new IllegalArgumentException(
                    "Expected a FileStatus path with a URI scheme: " + path);
            }
            String encoded = FileUris.toKernelUrl(path, FileUris.PathEncoding.DECODED_PATH);
            String location = FileUris.normalize(URI.create(encoded).toASCIIString());
            return FileMeta.newBuilder()
                .setLocation(location)
                .setSize(status.getSize())
                .setLastModified(status.getModificationTime())
                .build();
        }
    }
}
