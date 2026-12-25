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

package io.delta.kernel.util;

import java.io.FileNotFoundException;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.Iterator;
import java.util.List;
import java.util.Objects;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.MappingIterator;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.internal.schema.ProtoSchemaConverter;
import io.delta.kernel.nativeapi.CloseableIterator;
import io.delta.kernel.nativeapi.plans.PlanExecutor;
import io.delta.unified_kernel.engine.PlanExecutorCapabilities;
import io.delta.unified_kernel.internal.util.FileListing;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.json.JsonUtils;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Operator;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import io.delta.kernel.proto.plan.PlanOuterClass.PlanNode;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanFile;
import io.delta.kernel.proto.plan.PlanOuterClass.ScanJsonNode;
import io.delta.kernel.types.StructType;
import org.apache.arrow.vector.VectorSchemaRoot;

/**
 * A test-only {@link PlanExecutor} for JSON-only tables on the local filesystem.
 *
 * Supports listing, byte reads, head, JSON scans and empty Values; Parquet scans are unsupported.
 */
public class MockFilesystemPlanExecutor implements PlanExecutor {

    private static final ObjectMapper OBJECT_MAPPER = new ObjectMapper();

    @Override
    public PlanExecutorCapabilities capabilities() {
        return PlanExecutorCapabilities.IoOnly;
    }

    @Override
    public CloseableIterator<FileMeta> listFiles(String url) {
        Path offset = toPath(url);
        boolean directory = URI.create(url).getPath().endsWith("/");
        Path root = directory ? offset : offset.getParent();
        String markerName = directory ? "" : offset.getFileName().toString();
        try (var paths = Files.list(root)) {
            var matches = FileListing.atOrAfter(
                    paths, file -> file.getFileName().toString(), markerName)
                .map(MockFilesystemPlanExecutor::toFileMeta)
                .toList();
            return CloseableIterator.fromList(matches);
        } catch (IOException failure) {
            throw new UncheckedIOException("Failed to list directory: " + root, failure);
        }
    }

    @Override
    public CloseableIterator<byte[]> readBytes(List<FileSlice> files) {
        Iterator<FileSlice> sliceIterator = files.iterator();
        return new CloseableIterator<>() {
            @Override
            public boolean hasNext() {
                return sliceIterator.hasNext();
            }

            @Override
            public byte[] next() {
                FileSlice slice = sliceIterator.next();
                Path path = toPath(slice.getUrl());
                if (!Files.isRegularFile(path)) {
                    throw new UncheckedIOException(
                        new FileNotFoundException("No file exists at: " + path));
                }
                return readSlice(readAllBytes(path), slice);
            }

            @Override
            public void close() {}
        };
    }

    @Override
    public FileMeta headFile(String url) {
        Path path = toPath(url);
        if (!Files.isRegularFile(path)) {
            throw new UncheckedIOException(new FileNotFoundException("No file exists at: " + path));
        }
        return toFileMeta(path);
    }

    @Override
    public CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) {
        if (plan.getNodesCount() != 1 || plan.getNodes(0).getInputsCount() != 0) {
            throw new UnsupportedOperationException("Only single-node query plans are supported");
        }
        PlanNode node = plan.getNodes(0);
        Operator operator = node.getOp();
        if (operator.hasValues() && operator.getValues().getRowsCount() == 0) {
            return CloseableIterator.fromList(List.of());
        }
        if (!operator.hasScanJson()) {
            throw new UnsupportedOperationException(
                "Only scan_json query plans are supported; got: " + operator.getOpCase());
        }
        return scanJson(operator.getScanJson());
    }

    private CloseableIterator<VectorSchemaRoot> scanJson(ScanJsonNode scanJson) {
        StructType kernelSchema = ProtoSchemaConverter.toKernelSchema(scanJson.getSchema());

        List<Row> rows = new ArrayList<>();
        for (ScanFile scanFile : scanJson.getFilesList()) {
            Path path = toPath(scanFile.getMeta().getLocation());
            String contents = new String(readAllBytes(path), StandardCharsets.UTF_8);
            try (MappingIterator<JsonNode> actions =
                     OBJECT_MAPPER.readerFor(JsonNode.class).readValues(contents)) {
                while (actions.hasNext()) {
                    Row row = JsonUtils.rowFromJson(actions.next().toString(), kernelSchema);
                    // Drop objects that carry none of the requested columns (e.g. commitInfo/add
                    // actions when only protocol/metaData were requested).
                    if (!isAllNull(row, kernelSchema.length())) {
                        rows.add(row);
                    }
                }
            } catch (IOException e) {
                throw new UncheckedIOException("Failed to parse JSON in: " + path, e);
            }
        }

        VectorSchemaRoot batch = ArrowConversionUtils.toVectorSchemaRoot(kernelSchema, rows);
        return CloseableIterator.fromList(List.of(batch));
    }

    private static boolean isAllNull(Row row, int length) {
        for (int i = 0; i < length; i++) {
            if (!row.isNullAt(i)) {
                return false;
            }
        }
        return true;
    }

    // === Filesystem helpers =====================================================

    private static Path toPath(String url) {
        try {
            return Paths.get(new URI(normalizeUrl(url)));
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Invalid file URL: " + url, e);
        }
    }

    private static String normalizeUrl(String url) {
        String normalized = Objects.requireNonNull(url, "url");
        while (normalized.length() > "file:///".length() && normalized.endsWith("/")) {
            normalized = normalized.substring(0, normalized.length() - 1);
        }
        return normalized;
    }

    private static FileMeta toFileMeta(Path path) {
        try {
            return FileMeta.newBuilder()
                .setLocation(path.toUri().toString())
                .setLastModified(Files.getLastModifiedTime(path).toMillis())
                .setSize(Files.size(path))
                .build();
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to stat file: " + path, e);
        }
    }

    private static byte[] readAllBytes(Path path) {
        try {
            return Files.readAllBytes(path);
        } catch (IOException e) {
            throw new UncheckedIOException("Failed to read file: " + path, e);
        }
    }

    private static byte[] readSlice(byte[] bytes, FileSlice slice) {
        if (!slice.hasRangeStart() && !slice.hasRangeEnd()) {
            return bytes.clone();
        }
        if (!slice.hasRangeStart() || !slice.hasRangeEnd()) {
            throw new IllegalArgumentException(
                "FileSlice range_start and range_end must be set together: " + slice);
        }
        long start = slice.getRangeStart();
        long end = slice.getRangeEnd();
        if (start < 0 || end < start || end > bytes.length || end > Integer.MAX_VALUE) {
            throw new IllegalArgumentException("Invalid FileSlice range: " + slice);
        }
        int from = (int) start;
        int to = (int) end;
        byte[] out = new byte[to - from];
        System.arraycopy(bytes, from, out, 0, out.length);
        return out;
    }
}
