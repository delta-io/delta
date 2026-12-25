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

package io.delta.kernel.acceptance.defaultengine;

import io.delta.kernel.acceptance.ReadSpec;
import io.delta.kernel.acceptance.SnapshotResult;
import io.delta.kernel.acceptance.SnapshotSpec;
import io.delta.kernel.acceptance.Spec;
import io.delta.kernel.acceptance.TestCase;
import io.delta.kernel.acceptance.WorkloadRunner;

import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.StructField;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

/**
 * Acceptance {@link WorkloadRunner} driven through the public {@code io.delta.kernel.*} surface, so
 * it runs against whichever backend {@code -Ddelta.kernel.engine} selects (JNR by default).
 */
public final class DefaultEngineWorkloadRunner
    implements WorkloadRunner<DefaultEngineWorkloadRunner.ReadResult> {

  @Override
  public SnapshotResult executeSnapshot(TestCase<SnapshotSpec> tc) {
    String tableRoot = tc.tableRoot();
    try (Engine engine = DefaultEngine.create(tableRoot);
        Snapshot snapshot = buildSnapshot(engine, tableRoot, tc.spec())) {
      var protocol = snapshot.getProtocol();
      var metadata = snapshot.getMetadata();
      return new SnapshotResult(
          protocol.getMinReaderVersion(),
          protocol.getMinWriterVersion(),
          protocol.getReaderFeatures(),
          protocol.getWriterFeatures(),
          metadata.getId(),
          metadata.getName(),
          metadata.getDescription(),
          metadata.getFormat().getProvider(),
          metadata.getFormat().getOptions(),
          metadata.getSchemaString(),
          metadata.getPartitionColNames(),
          metadata.getConfiguration(),
          metadata.getCreatedTime());
    }
  }

  @Override
  public ReadResult executeRead(TestCase<ReadSpec> tc) {
    ReadSpec spec = tc.spec();
    String tableRoot = tc.tableRoot();
    try (Engine engine = DefaultEngine.create(tableRoot);
        Snapshot snapshot = buildSnapshot(engine, tableRoot, spec)) {
      boolean projected = spec.columns() != null && !spec.columns().isEmpty();

      try (ScanBuilder builder = snapshot.getScanBuilder()) {
        ScanBuilder configured =
            projected
                ? builder.withReadSchema(project(snapshot.getSchema(), spec.columns()))
                : builder;
        try (Scan scan = configured.build()) {
          return new ReadResult(countScanFiles(engine, scan));
        }
      }
    }
  }

  @Override
  public void validateRead(TestCase<ReadSpec> tc, ReadResult actual) {
    Long expected = tc.spec().expected().fileCount();
    if (expected == null) {
      throw new AssertionError("Spec declares no expected fileCount");
    }
    if (actual.fileCount != expected) {
      throw new AssertionError(
          "File count mismatch: expected " + expected + ", got " + actual.fileCount);
    }
  }

  private static Snapshot buildSnapshot(Engine engine, String tableRoot, Spec spec) {
    if (spec.timestamp() != null) {
      throw new UnsupportedOperationException(
          "Timestamp-based time travel is not yet supported: " + spec.timestamp());
    }
    Long version = spec.version();
    if (version == null) {
      return TableManager.loadSnapshot(engine, tableRoot);
    }
    try (SnapshotBuilder builder = TableManager.builder(engine, tableRoot).atVersion(version)) {
      return builder.build(engine);
    }
  }

  private static long countScanFiles(Engine engine, Scan scan) {
    long files = 0;
    try (CloseableIterator<FilteredColumnarBatch> scanFiles = scan.getScanFiles(engine)) {
      while (scanFiles.hasNext()) {
        try (CloseableIterator<Row> scanFileRows = scanFiles.next().getRows()) {
          while (scanFileRows.hasNext()) {
            scanFileRows.next();
            files++;
          }
        }
      }
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to enumerate scan files", e);
    }
    return files;
  }

  private static StructType project(StructType schema, List<String> columns) {
    StructType out = new StructType();
    for (String column : columns) {
      int ordinal = schema.indexOf(column);
      if (ordinal < 0) {
        throw new IllegalArgumentException("Unknown projected column: " + column);
      }
      StructField field = schema.at(ordinal);
      out = out.add(field);
    }
    return out;
  }

  public static final class ReadResult {
    private final long fileCount;

    private ReadResult(long fileCount) {
      this.fileCount = fileCount;
    }
  }
}
