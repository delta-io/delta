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

import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.nativeapi.NativeMemoryStats;
import io.delta.unified_kernel.FileMeta;
import io.delta.unified_kernel.SnapshotHintFreshness;
import io.delta.unified_kernel.internal.SnapshotHintMemoryEstimator;
import io.delta.unified_kernel.snapshot.Add;
import io.delta.unified_kernel.snapshot.Crc;
import io.delta.unified_kernel.snapshot.CheckpointMetadata;
import io.delta.unified_kernel.snapshot.CheckpointNonFileAction;
import io.delta.unified_kernel.snapshot.LastCheckpointHint;
import io.delta.unified_kernel.snapshot.LastCheckpointV2;
import io.delta.unified_kernel.snapshot.SetTransaction;
import io.delta.unified_kernel.snapshot.Sidecar;
import io.delta.unified_kernel.snapshot.Metadata;
import io.delta.kernel.defaults.engine.DefaultEngine;
import java.nio.file.Files;
import java.nio.file.Path;
import java.math.BigInteger;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import java.util.stream.Stream;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.CsvSource;
import org.junit.jupiter.params.provider.MethodSource;
import static org.junit.jupiter.api.Assertions.*;

/** Check retained Snapshot estimates and per-axis growth against live Rust allocator bytes. */
@Execution(ExecutionMode.SAME_THREAD)
class SnapshotHintMemoryEstimateNativeMemoryTest {
    @ParameterizedTest(name = "{3}: fields={0}, commits={1}, files={2}, crc={4}")
    @CsvSource({
        "8,1,0,COMMENT,true", "8,1,1000,COMMENT,true", "128,100,1000,COMMENT,true",
        "1024,1000,0,COMMENT,true", "10000,10000,1000,COMMENT,true",
        "10000,10000,0,COMMENT,false", "1,12800,0,EMPTY,true",
        "1,4096,0,EMPTY,true", "1,4096,0,EMPTY,false",
        "1,8192,0,EMPTY,true", "1,8192,0,EMPTY,false",
        "8,1,0,EMPTY,true", "8,1,1023,EMPTY,true", "8,1,1024,EMPTY,true",
        "8,1,1025,EMPTY,true", "8,1,2047,EMPTY,true", "8,1,2048,EMPTY,true",
        "8,1,2049,EMPTY,true", "8,1,4095,EMPTY,true", "8,1,4096,EMPTY,true",
        "8,1,4097,EMPTY,true", "8,1,8191,EMPTY,true", "8,1,8192,EMPTY,true",
        "8,1,8193,EMPTY,true", "1,1,0,EMPTY,true", "128,1,0,EMPTY,true",
        "1024,1,0,EMPTY,true", "10000,1,0,EMPTY,true",
        "1,1,0,CHECKPOINT,true", "128,1,0,CHECKPOINT,true",
        "1024,1,0,CHECKPOINT,true", "1024,1,0,COMMENT,true",
        "128,13,0,NUMBERS,true", "128,13,0,STRINGS,true", "128,13,0,ARRAY,true",
        "128,13,0,OBJECT,true", "128,13,0,UNICODE,true",
        "19,2,0,NESTED,true", "90,2,0,NESTED,true", "10000,10000,1000,NESTED,true",
        "90,2,0,NESTED,false", "1,1,0,LONG_NAME,true", "1,1,0,LONG_NUMBER,true",
        "8,1,2,CHECKPOINT,true", "128,100,1000,CHECKPOINT,true",
        "7,1,0,EMPTY,true",
        "8,1,0,EMPTY,true",
        "14,1,0,EMPTY,true",
        "15,1,0,EMPTY,true",
        "28,1,0,EMPTY,true",
        "29,1,0,EMPTY,true",
        "112,1,0,EMPTY,true",
        "113,1,0,EMPTY,true",
        "224,1,0,EMPTY,true",
        "225,1,0,EMPTY,true",
        "448,1,0,EMPTY,true",
        "449,1,0,EMPTY,true",
        "896,1,0,EMPTY,true",
        "897,1,0,EMPTY,true",
        "1792,1,0,EMPTY,true",
        "1793,1,0,EMPTY,true",
        "7168,1,0,EMPTY,true",
        "7169,1,0,EMPTY,true",
        "64,1,0,NUMBERS_1,true",
        "64,1,0,OBJECT_1,true",
        "64,1,0,NUMBERS_2,true",
        "64,1,0,OBJECT_2,true",
        "64,1,0,NUMBERS_3,true",
        "64,1,0,OBJECT_3,true",
        "64,1,0,NUMBERS_4,true",
        "64,1,0,OBJECT_4,true",
        "64,1,0,NUMBERS_7,true",
        "64,1,0,OBJECT_7,true",
        "64,1,0,NUMBERS_8,true",
        "64,1,0,OBJECT_8,true",
        "64,1,0,NUMBERS_14,true",
        "64,1,0,OBJECT_14,true",
        "64,1,0,NUMBERS_15,true",
        "64,1,0,OBJECT_15,true",
        "64,1,0,NUMBERS_28,true",
        "64,1,0,OBJECT_28,true",
        "64,1,0,NUMBERS_29,true",
        "64,1,0,OBJECT_29,true",
        "64,1,0,NUMBERS_56,true",
        "64,1,0,OBJECT_56,true",
        "64,1,0,NUMBERS_57,true",
        "64,1,0,OBJECT_57,true",
        "64,1,0,NUMBERS_64,true",
        "64,1,0,OBJECT_64,true",
        "64,1,0,NUMBERS_65,true",
        "64,1,0,OBJECT_65,true",
        "64,1,0,NUMBERS_112,true",
        "64,1,0,OBJECT_112,true",
        "64,1,0,NUMBERS_113,true",
        "64,1,0,OBJECT_113,true",
        "64,1,0,OBJECT_11,true", "64,1,0,OBJECT_12,true",
        "128,1,0,ARRAY_LONG,true",
        "897,1,0,ARRAY_LONG,true",
        "128,1,0,MAP_LONG,true",
        "897,1,0,MAP_LONG,true",
        "128,1,0,STRUCT_EMPTY,true",
        "897,1,0,STRUCT_EMPTY,true",
        "128,1,0,ARRAY_STRUCT_EMPTY,true",
        "897,1,0,ARRAY_STRUCT_EMPTY,true",
        "128,1,0,MAP_STRUCT_EMPTY,true",
        "897,1,0,MAP_STRUCT_EMPTY,true"
    })
    void estimateCoversHintedNativeSnapshotInTheseFixtures(
            int fields, int commits, int files, String shape, boolean includeCrc,
            @TempDir Path tempDir) throws Exception {
        // Given a retained-state regression fixture, including collection-capacity boundaries.
        Fixture fixture = new Fixture(fields, commits, files, shape, includeCrc);

        // When Kernel reconstructs a Snapshot from the hint.
        Measurement measured = measure(fixture, tempDir);

        // Then its retained native allocations have at least ten percent spare.
        assertHeadroom(fixture, measured);
    }

    private record Fixture(int fields, int commits, int files, String shape, boolean includeCrc,
            int pathPadding, int statsBytes) {
        Fixture(int fields, int commits, int files, String shape, boolean includeCrc) {
            this(fields, commits, files, shape, includeCrc, 0, 0);
        }
    }

    private record Measurement(long rawEstimate, long estimate, long retained) {}

    // Reference growth comes from allocator measurements, independently of estimator coefficients.
    // Rounded KiB baselines allow ten percent drift. Capacity jumps stay in the regression matrix.
    static Stream<Arguments> nativeGrowthAxes() {
        return Stream.of(
            Arguments.of("schema width", new Fixture(1, 1, 0, "EMPTY", true),
                new Fixture(10000, 1, 0, "EMPTY", true), 3080),
            Arguments.of("log entries", new Fixture(1, 1, 0, "EMPTY", true),
                new Fixture(1, 12800, 0, "EMPTY", true), 16430),
            Arguments.of("cached Add count", new Fixture(8, 1, 0, "EMPTY", true),
                new Fixture(8, 1, 8193, "EMPTY", true), 6800),
            Arguments.of("field metadata entries", new Fixture(64, 1, 0, "NUMBERS_1", true),
                new Fixture(64, 1, 0, "NUMBERS_113", true), 1090),
            Arguments.of("nested metadata object", new Fixture(64, 1, 0, "OBJECT_1", true),
                new Fixture(64, 1, 0, "OBJECT_113", true), 880),
            Arguments.of("checkpoint schema", new Fixture(1, 1, 0, "CHECKPOINT_1", true),
                new Fixture(1, 1, 0, "CHECKPOINT_1024", true), 480),
            Arguments.of("nested schema width", new Fixture(19, 2, 0, "NESTED", true),
                new Fixture(90, 2, 0, "NESTED", true), 540),
            Arguments.of("array schema width", new Fixture(128, 1, 0, "ARRAY_LONG", true),
                new Fixture(897, 1, 0, "ARRAY_LONG", true), 375),
            Arguments.of("map schema width", new Fixture(128, 1, 0, "MAP_LONG", true),
                new Fixture(897, 1, 0, "MAP_LONG", true), 415),
            Arguments.of("empty structs", new Fixture(128, 1, 0, "STRUCT_EMPTY", true),
                new Fixture(897, 1, 0, "STRUCT_EMPTY", true), 405),
            Arguments.of("arrays of empty structs",
                new Fixture(128, 1, 0, "ARRAY_STRUCT_EMPTY", true),
                new Fixture(897, 1, 0, "ARRAY_STRUCT_EMPTY", true), 520),
            Arguments.of("maps of empty structs", new Fixture(128, 1, 0, "MAP_STRUCT_EMPTY", true),
                new Fixture(897, 1, 0, "MAP_STRUCT_EMPTY", true), 560),
            Arguments.of("metadata string bytes", new Fixture(64, 1, 0, "COMMENT_1", true),
                new Fixture(64, 1, 0, "COMMENT_4096", true), 770),
            Arguments.of("metadata array elements", new Fixture(64, 1, 0, "ARRAY_1", true),
                new Fixture(64, 1, 0, "ARRAY_128", true), 300),
            Arguments.of("log path bytes", new Fixture(1, 1000, 0, "EMPTY", true, 16, 0),
                new Fixture(1, 1000, 0, "EMPTY", true, 240, 0), 220),
            Arguments.of("small Snapshot path bytes",
                new Fixture(1, 1, 0, "EMPTY", true, 16, 0),
                new Fixture(1, 1, 0, "EMPTY", true, 2048, 0), 12),
            Arguments.of("cached Add statistics bytes",
                new Fixture(8, 1, 64, "EMPTY", true, 0, 1),
                new Fixture(8, 1, 64, "EMPTY", true, 0, 4096), 256));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("nativeGrowthAxes")
    void nativeGrowthStaysWithinCalibratedRange(String axis, Fixture small, Fixture large,
            int expectedGrowthKiB, @TempDir Path tempDir) throws Exception {
        // Given two fixtures that differ in one memory-scaling axis.
        long expectedGrowth = expectedGrowthKiB * 1024L;

        // Fix the path length so log-entry growth is independent of the CI workspace location.
        Path tableRoot = paddedPath(tempDir, 1024 - tempDir.toUri().toString().length());
        assertEquals(1024, tableRoot.toUri().toString().length());

        // When both hinted Snapshots are measured after warming engine state.
        Measurement before = measure(small, tableRoot);
        Measurement after = measure(large, tableRoot);
        long actualGrowth = after.retained() - before.retained();
        long estimatedGrowth = after.rawEstimate() - before.rawEstimate();
        String diagnostic = axis + ": actualGrowth=" + actualGrowth
            + " estimatedGrowth=" + estimatedGrowth + " expectedGrowth=" + expectedGrowth
            + " minSparePercent=" + 100 * Math.min(
                (double) before.estimate() / before.retained() - 1,
                (double) after.estimate() / after.retained() - 1);
        System.out.println("hint growth: " + diagnostic);

        // Then both sizes remain safe, and fixed slack cannot conceal native growth drift.
        assertHeadroom(small, before);
        assertHeadroom(large, after);
        assertTrue(actualGrowth > 0, diagnostic);
        assertTrue(Math.abs(actualGrowth - expectedGrowth) <= expectedGrowth / 10, diagnostic);
        assertTrue(estimatedGrowth >= actualGrowth, "estimated growth undercounts: " + diagnostic);
        assertTrue((double) estimatedGrowth / actualGrowth <= 1.5,
            "estimated growth exceeds the calibrated 50% overhead ceiling: " + diagnostic);
    }

    private static Path paddedPath(Path root, int extraBytes) throws Exception {
        assertTrue(extraBytes == 0 || extraBytes >= 2, "invalid fixture path padding");
        while (extraBytes > 0) {
            int segmentBytes = Math.min(200, extraBytes);
            if (extraBytes - segmentBytes == 1) segmentBytes--;
            root = root.resolve("x".repeat(segmentBytes - 1));
            extraBytes -= segmentBytes;
        }
        return Files.createDirectories(root);
    }

    private static void assertHeadroom(Fixture fixture, Measurement measured) {
        assertTrue(measured.rawEstimate() >= measured.retained(),
            fixture + " raw estimate undercounts retained bytes: " + measured);
        assertTrue(BigInteger.valueOf(measured.estimate()).multiply(BigInteger.TEN)
                .compareTo(BigInteger.valueOf(measured.retained())
                    .multiply(BigInteger.valueOf(11))) >= 0,
            fixture + " misses 10% minimum: estimate=" + measured.estimate()
                + " retained=" + measured.retained());
    }

    private static Measurement measure(Fixture fixture, Path tempDir) throws Exception {
        int fields = fixture.fields();
        int commits = fixture.commits();
        int files = fixture.files();
        String shape = fixture.shape();
        boolean includeCrc = fixture.includeCrc();
        String schema = schema(fields, shape);
        Path tableRoot = paddedPath(tempDir, fixture.pathPadding());
        String root = tableRoot.toUri().toString();
        List<FileMeta> logs = IntStream.rangeClosed(0, commits)
            .mapToObj(i -> new FileMeta(
                root + "_delta_log/" + String.format("%020d.json", i), 0, 1))
            .toList();
        Metadata metadata = new Metadata("sizing-test", Optional.empty(), Optional.empty(),
            "parquet", Map.of(), schema, List.of(), Optional.empty(), Map.of());
        boolean hasCheckpoint = shape.startsWith("CHECKPOINT");
        var protocol = hasCheckpoint
            ? new io.delta.unified_kernel.Snapshot.Protocol(3, 7, Set.of("v2Checkpoint"),
                Set.of("v2Checkpoint", "domainMetadata"))
            : new io.delta.unified_kernel.Snapshot.Protocol(1, 2, Set.of(), Set.of());
        String stats = fixture.statsBytes() == 0 ? "{}"
            : "{\"value\":\"" + "x".repeat(fixture.statsBytes()) + "\"}";
        List<Add> allFiles = IntStream.range(0, files).mapToObj(i ->
            new Add("part-" + i + ".parquet", Map.of(), 100, 0, true,
                Optional.of(stats), Optional.of(Map.of("tag", Optional.of("value"))),
                Optional.empty(), OptionalLong.empty(), OptionalLong.empty(), Optional.empty()))
            .toList();
        Crc.Builder crcBuilder = Crc.builder(commits).withMetadata(metadata).withProtocol(protocol)
            .withFileStats(Crc.FileStatsState.complete(files, 100L * files, Optional.empty()))
            .withSetTransactions(new Crc.SetTransactionState(
                Crc.CollectionStateKind.COMPLETE, List.of()))
            .withDomainMetadata(new Crc.DomainMetadataState(
                Crc.CollectionStateKind.COMPLETE, List.of()))
            .withAllFiles(Optional.of(allFiles));
        Optional<LastCheckpointHint> checkpoint = Optional.empty();
        if (hasCheckpoint) {
            String checkpointSchema = shape.equals("CHECKPOINT") ? schema
                : schema(Integer.parseInt(shape.substring(shape.indexOf('_') + 1)), "CHECKPOINT");
            SetTransaction transaction = new SetTransaction("test-app", 1, Optional.empty());
            var domain = new io.delta.unified_kernel.Snapshot.DomainMetadata(
                "test-domain", "{}", false);
            crcBuilder.withTransactionId(Optional.of("test-transaction"))
                .withSetTransactions(new Crc.SetTransactionState(
                    Crc.CollectionStateKind.COMPLETE, List.of(transaction)))
                .withDomainMetadata(new Crc.DomainMetadataState(
                    Crc.CollectionStateKind.COMPLETE, List.of(domain)))
                .withFileStats(Crc.FileStatsState.complete(files, 100L * files, Optional.of(
                    new io.delta.unified_kernel.Snapshot.FileSizeHistogram(
                        List.of(0L, 1024L), List.of((long) files, 0L),
                        List.of(100L * files, 0L)))))
                .withDeletedRecordCountsHistogram(Optional.of(
                    new Crc.DeletedRecordCountsHistogram(
                        new long[] {files, 0, 0, 0, 0, 0, 0, 0, 0, 0})));
            String checkpointPath =
                "00000000000000000000.checkpoint.00000000-0000-0000-0000-000000000001.json";
            List<CheckpointNonFileAction> actions = List.of(
                CheckpointNonFileAction.metadata(metadata),
                CheckpointNonFileAction.protocol(protocol),
                CheckpointNonFileAction.transaction(transaction),
                CheckpointNonFileAction.domainMetadata(domain),
                CheckpointNonFileAction.checkpointMetadata(
                    new CheckpointMetadata(0, Optional.of(Map.of("tag", "value")))));
            LastCheckpointV2 v2 = new LastCheckpointV2(checkpointPath, OptionalLong.of(1),
                OptionalLong.of(0), Optional.of(List.of(new Sidecar(
                    "_sidecars/part.parquet", 1, 0, Optional.of(Map.of("tag", "value"))))),
                Optional.of(actions));
            checkpoint = Optional.of(new LastCheckpointHint(0, files, OptionalLong.empty(),
                OptionalLong.of(1), OptionalLong.of(files), Optional.of(checkpointSchema),
                Optional.of("checksum"), Optional.of(Map.of("tag", "value")), Optional.of(v2)));
            FileMeta checkpointFile = new FileMeta(root + "_delta_log/" + checkpointPath, 0, 1);
            logs = Stream.concat(Stream.of(checkpointFile), logs.stream().skip(1)).toList();
        }
        Crc crc = crcBuilder.build();
        var unifiedHint = new io.delta.unified_kernel.SnapshotHint(
            commits, SnapshotHintFreshness.LATEST,
            logs, protocol, metadata, checkpoint,
            includeCrc ? Optional.of(crc) : Optional.empty());
        SnapshotHint hint = SnapshotHint.fromKernel(unifiedHint);
        assertSame(unifiedHint, hint.toKernel());
        long rawEstimate = SnapshotHintMemoryEstimator.analyze(unifiedHint).retainedBytes();
        long estimate = hint.estimateNativeMemory();
        assertEquals(unifiedHint.estimateNativeMemory(), estimate);
        assertTrue(NativeMemoryStats.trackingEnabled());
        long measured;
        try (var engine = DefaultEngine.create(root)) {
            // Warm engine-global state before measuring the additional retained Snapshot bytes.
            try (var warm = TableManager.loadSnapshot(root).withSnapshotHint(hint).build(engine)) {
                assertEquals(commits, warm.getVersion());
            }
            long baseline = NativeMemoryStats.currentBytes();
            try (var snapshot = TableManager.loadSnapshot(root)
                    .withSnapshotHint(hint).build(engine)) {
                measured = NativeMemoryStats.currentBytes() - baseline;
                System.out.printf("hint sizing: shape=%s fields=%d commits=%d files=%d "
                    + "crc=%s rawEstimate=%d estimate=%d retained=%d%n",
                    shape, fields, commits, files, includeCrc, rawEstimate, estimate, measured);
                assertTrue(measured > 0);
            }
            assertEquals(baseline, NativeMemoryStats.currentBytes(),
                "closing the Snapshot must release its tracked allocations");
        }
        return new Measurement(rawEstimate, estimate, measured);
    }

    private static String schema(int fields, String shape) throws Exception {
        var json = new ObjectMapper();
        Map<String, Object> fieldMetadata = new LinkedHashMap<>();
        String kind = shape.matches(".*_[0-9]+")
            ? shape.substring(0, shape.indexOf('_')) : shape;
        int entries = kind.equals(shape) ? 64
            : Integer.parseInt(shape.substring(shape.indexOf('_') + 1));
        switch (kind) {
            case "EMPTY", "LONG_NUMBER", "ARRAY_LONG", "MAP_LONG", "STRUCT_EMPTY",
                    "ARRAY_STRUCT_EMPTY", "MAP_STRUCT_EMPTY" -> { }
            case "LONG_NAME" -> fieldMetadata.put("k".repeat(50001), 0);
            case "NUMBERS", "STRINGS" -> {
                for (int i = 0; i < entries; i++) {
                    fieldMetadata.put("key" + i, kind.equals("NUMBERS") ? i : "v".repeat(64));
                }
            }
            case "ARRAY" -> fieldMetadata.put("values",
                IntStream.range(0, kind.equals(shape) ? 128 : entries).toArray());
            case "COMMENT" -> fieldMetadata.put("comment", kind.equals(shape)
                ? "a representative field comment" : "x".repeat(entries));
            case "OBJECT" -> {
                Map<String, Object> nested = new LinkedHashMap<>();
                for (int i = 0; i < entries; i++) nested.put("key" + i, i);
                fieldMetadata.put("nested", nested);
            }
            case "UNICODE" -> fieldMetadata.put("comment", "\u4e2d\uD83D\uDE00".repeat(128));
            case "NESTED" -> {
                fieldMetadata.put("comment", "x".repeat(128));
                fieldMetadata.put("nested", Map.of("id", 1));
                fieldMetadata.put("changes", List.of(Map.of("from", "integer", "to", "long")));
            }
            default -> fieldMetadata.put("comment", "a representative field comment");
        }
        String metadataJson = shape.equals("LONG_NUMBER")
            ? "{\"value\":0." + "0".repeat(1001) + "}" : json.writeValueAsString(fieldMetadata);
        String children = IntStream.range(0, 8)
            .mapToObj(i -> field("child_" + i, "\"long\"", metadataJson))
            .collect(Collectors.joining(","));
        String array = "{\"type\":\"array\",\"containsNull\":true,\"elementType\":"
            + "{\"type\":\"struct\",\"fields\":[" + children + "]}}";
        String emptyStruct = "{\"type\":\"struct\",\"fields\":[]}";
        String type = switch (kind) {
            case "ARRAY_LONG", "ARRAY_STRUCT_EMPTY" -> "{\"type\":\"array\","
                + "\"containsNull\":true,\"elementType\":"
                + (kind.equals("ARRAY_LONG") ? "\"long\"" : emptyStruct) + "}";
            case "MAP_LONG", "MAP_STRUCT_EMPTY" -> "{\"type\":\"map\",\"keyType\":\"string\","
                + "\"valueContainsNull\":true,\"valueType\":"
                + (kind.equals("MAP_LONG") ? "\"long\"" : emptyStruct) + "}";
            case "STRUCT_EMPTY" -> emptyStruct;
            default -> "\"long\"";
        };
        return "{\"type\":\"struct\",\"fields\":[" + IntStream.range(0, fields)
            .mapToObj(i -> field("c" + i,
                shape.equals("NESTED") && i % 4 == 3 ? array : type, metadataJson))
            .collect(Collectors.joining(",")) + "]}";
    }

    private static String field(String name, String type, String metadata) {
        return "{\"name\":\"" + name + "\",\"type\":" + type
            + ",\"nullable\":true,\"metadata\":" + metadata + "}";
    }
}
