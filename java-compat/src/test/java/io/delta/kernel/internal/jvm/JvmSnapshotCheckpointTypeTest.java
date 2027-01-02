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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.internal.jvm.spi.JvmDefaultEngineSpi;
import io.delta.kernel.internal.checkpoints.CheckpointSpec;
import io.delta.kernel.internal.SnapshotImpl;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.metrics.SnapshotQueryContext;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.FileStatus;
import kerneljvm.io.delta.kernel.internal.lang.Lazy;
import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

import static org.junit.jupiter.api.Assertions.assertEquals;

class JvmSnapshotCheckpointTypeTest {
    private static final String DATA_PATH = "file:/retained-checkpoint-type";
    private static final String LOG_PATH = DATA_PATH + "/_delta_log/";

    @ParameterizedTest
    @CsvSource({"unavailable,UNKNOWN", "none,NONE", "classic,V1", "classicV2,UNKNOWN",
        "multipart,V1", "uuid,V2"})
    void checkpointSpecUsesRetainedMetadata(String checkpoint, CheckpointSpec expected) {
        var retained = new Lazy<>(() -> segment(checkpoint).unwrap());
        if (!checkpoint.equals("unavailable")) retained.get();
        try (Engine engine = new JvmDefaultEngineSpi().createLazy(new Configuration());
             JvmSnapshot snapshot = snapshot(checkpoint, retained, engine)) {
            assertEquals(expected, snapshot.getSelectedCheckpointSpec());
            assertEquals(expected,
                snapshot.reader().withCorrelationId("raw").getSelectedCheckpointSpec());
            assertEquals(expected, new SnapshotImpl(snapshot).reader()
                .withCorrelationId("wrapped").getSelectedCheckpointSpec());
            assertEquals(!checkpoint.equals("unavailable"), retained.isPresent());
        }
    }

    @ParameterizedTest
    @CsvSource({"none,NONE", "classic,V1", "multipart,V1", "uuid,V2"})
    void checkpointSpecObservesLogSegmentLoadedAfterSnapshotConstruction(
            String checkpoint, CheckpointSpec expected) {
        var retained = new Lazy<>(() -> segment(checkpoint).unwrap());
        try (Engine engine = new JvmDefaultEngineSpi().createLazy(new Configuration());
             JvmSnapshot snapshot = snapshot(checkpoint, retained, engine)) {
            var reader = new SnapshotImpl(snapshot).reader().withCorrelationId("request");
            assertEquals(CheckpointSpec.UNKNOWN, reader.getSelectedCheckpointSpec());
            assertEquals(false, retained.isPresent());
            retained.get();
            assertEquals(expected, reader.getSelectedCheckpointSpec());
        }
    }

    private static JvmSnapshot snapshot(String checkpoint,
            Lazy<kerneljvm.io.delta.kernel.internal.snapshot.LogSegment> retained, Engine engine) {
        var schema = new StructType().add("id", IntegerType.INTEGER, false);
        var metadata = new Metadata("checkpoint-type-test", Optional.empty(), Optional.empty(),
            new Format(), schema.toJson(), schema, List.of(), Optional.empty(), Map.of());
        var protocol = checkpoint.equals("classicV2") || checkpoint.equals("uuid")
            ? new Protocol(3, 7, Set.of("v2Checkpoint"), Set.of("v2Checkpoint"))
            : new Protocol(1, 2);
        var delegate = new kerneljvm.io.delta.kernel.internal.SnapshotImpl(
            new Path(DATA_PATH).toJavaKernel(), 1L, retained, null,
            protocol.toJavaKernel(), metadata.toJavaKernel(), null,
            SnapshotQueryContext.forVersionSnapshot(DATA_PATH, 1L).unwrap(), Optional.empty());
        return new JvmSnapshot(delegate, engine);
    }

    private static LogSegment segment(String checkpoint) {
        String prefix = LOG_PATH + "00000000000000000000.checkpoint";
        List<FileStatus> checkpoints = switch (checkpoint) {
            case "multipart" -> List.of(
                FileStatus.of(prefix + ".0000000001.0000000002.parquet", 10, 0),
                FileStatus.of(prefix + ".0000000002.0000000002.parquet", 10, 0));
            case "uuid" -> List.of(FileStatus.of(
                prefix + ".550e8400-e29b-41d4-a716-446655440000.json", 10, 0));
            case "classic", "classicV2" -> List.of(FileStatus.of(prefix + ".parquet", 10, 0));
            default -> List.of();
        };
        var end = FileStatus.of(LOG_PATH + "00000000000000000001.json", 10, 0);
        var deltas = checkpoints.isEmpty()
            ? List.of(FileStatus.of(LOG_PATH + "00000000000000000000.json", 10, 0), end)
            : List.of(end);
        return new LogSegment(new Path(LOG_PATH), 1, deltas, List.of(), checkpoints,
            end, Optional.empty(), Optional.of(1L));
    }
}
