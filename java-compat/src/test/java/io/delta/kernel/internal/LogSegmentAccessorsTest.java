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

package io.delta.kernel.internal;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.internal.jvm.spi.JvmDefaultEngineSpi;
import io.delta.kernel.internal.jvm.spi.JvmTableManagerSpi;
import io.delta.unified_kernel.FileMeta;
import io.delta.kernel.util.SnapshotTestUtils;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.utils.FileStatus;
import java.net.URI;
import java.nio.file.Path;
import java.util.HashSet;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import static org.junit.jupiter.api.Assertions.*;

// This parity suite explicitly constructs both backends; run it once in the JNR execution.
@JnrOnly
class LogSegmentAccessorsTest {
    @ParameterizedTest
    @ValueSource(strings = {"jnr", "jvm"})
    void getterWorksOnBothBackendsAndOutlivesSnapshot(String backend, @TempDir Path temp)
            throws Exception {
        String table = Path.of(URI.create(
            SnapshotTestUtils.createTwoVersionTable(temp.resolve("space % é")))).toString();
        LogSegment segment;
        try (Engine engine = backend.equals("jnr")
                ? new JnrDefaultEngineSpi().createForPath(table)
                : new JvmDefaultEngineSpi().createForPath(table);
             Snapshot snapshot = backend.equals("jnr")
                ? new JnrTableManagerSpi().loadSnapshot(engine, table)
                : new JvmTableManagerSpi().loadSnapshot(engine, table)) {
            segment = snapshot.getLogSegment();
            assertEquals(snapshot.getVersion(), segment.getVersion());
            assertEquals(2, segment.getDeltas().size());
            assertEquals(Optional.empty(), segment.getCheckpointVersionOpt());
            assertTrue(segment.getCheckpoints().isEmpty());
            assertTrue(segment.getCompactions().isEmpty());
            assertTrue(segment.getAllCatalogCommits().isEmpty());
            assertEquals(Optional.of(1L), segment.getMaxPublishedDeltaVersion());
            assertTrue(segment.getDeltaFileAtEndVersion().getPath()
                .endsWith("00000000000000000001.json"));
            assertTrue(segment.getLastSeenChecksum().orElseThrow().getPath()
                .endsWith("00000000000000000001.crc"));
        }
        assertEquals(1, segment.getVersion());
        assertTrue(segment.getLogPath().toString().contains("space % é"));
        assertTrue(segment.getDeltas().get(0).getSize() > 0);
        assertTrue(segment.getDeltas().get(0).getModificationTime() > 0);
    }

    @ParameterizedTest
    @ValueSource(longs = {3, 4})
    void catalogCommitsMatchJvmWithCheckpointAtOrBeforeEndVersion(long endVersion) {
        String root = "file:///table/_delta_log/";
        FileMeta staged = new FileMeta(
            root + "_staged_commits/" + String.format("%020d.uuid.json", endVersion), 71, 123);
        FileMeta checkpoint = new FileMeta(
            root + "00000000000000000003.checkpoint.parquet", 80, 456);
        List<FileMeta> commits = endVersion == 3 ? List.of() : List.of(staged);
        LogSegment segment = LogSegment.fromKernel(new io.delta.unified_kernel.LogSegment(
            root, endVersion, OptionalLong.of(3), commits, List.of(), List.of(checkpoint),
            Optional.of(staged), Optional.empty(), OptionalLong.of(3)));
        LogSegment jvmSegment = LogSegment.wrap(segment.unwrap());
        List<Long> expectedCatalogVersions = endVersion == 3 ? List.of() : List.of(4L);

        assertEquals(Optional.of(3L), segment.getCheckpointVersionOpt());
        assertEquals(commits.size(), segment.getDeltas().size());
        assertEquals(expectedCatalogVersions, segment.getAllCatalogCommits().stream()
            .map(commit -> commit.getVersion()).toList());
        assertEquals(expectedCatalogVersions, jvmSegment.getAllCatalogCommits().stream()
            .map(commit -> commit.getVersion()).toList());
        assertEquals(Optional.of(3L), segment.getMaxPublishedDeltaVersion());
        // The end-version metadata remains available even when the checkpoint covers it.
        assertEquals(123, segment.getDeltaFileAtEndVersion().getSize());
        assertEquals(71, segment.getDeltaFileAtEndVersion().getModificationTime());
    }

    @ParameterizedTest
    @ValueSource(strings = {"file:", "s3://bucket"})
    void nativeAndJvmSegmentsPreservePathsAndFileMetadata(String prefix) {
        String encodedRoot = prefix + "/table%20%252F%20%23%3F%2B%C3%A9/_delta_log/";
        String decodedRoot = prefix + "/table %2F #?+é/_delta_log/";
        String published = "00000000000000000002.json";
        String staged3 = "_staged_commits/00000000000000000003.a.json";
        String staged4 = "_staged_commits/00000000000000000004.b.json";
        String checkpoint = "00000000000000000001.checkpoint.parquet";
        String compaction = "00000000000000000002.00000000000000000003.compacted.json";
        String crc = "00000000000000000003.crc";
        List<FileStatus> deltas = List.of(
            FileStatus.of(decodedRoot + published, 12, 102),
            FileStatus.of(decodedRoot + staged3, 13, 103),
            FileStatus.of(decodedRoot + staged4, 14, 104));
        List<FileStatus> compactions = List.of(FileStatus.of(decodedRoot + compaction, 23, 203));
        List<FileStatus> checkpoints = List.of(FileStatus.of(decodedRoot + checkpoint, 31, 301));
        Optional<FileStatus> checksum = Optional.of(FileStatus.of(decodedRoot + crc, 43, 403));
        LogSegment nativeSegment = LogSegment.fromKernel(new io.delta.unified_kernel.LogSegment(
            encodedRoot, 4, OptionalLong.of(1),
            List.of(new FileMeta(encodedRoot + published, 102, 12),
                new FileMeta(encodedRoot + staged3, 103, 13),
                new FileMeta(encodedRoot + staged4, 104, 14)),
            List.of(new FileMeta(encodedRoot + compaction, 203, 23)),
            List.of(new FileMeta(encodedRoot + checkpoint, 301, 31)),
            Optional.of(new FileMeta(encodedRoot + staged4, 104, 14)),
            Optional.of(new FileMeta(encodedRoot + crc, 403, 43)), OptionalLong.of(3)));
        LogSegment jvmSegment = new LogSegment(
            new io.delta.kernel.internal.fs.Path(decodedRoot), 4, deltas, compactions,
            checkpoints, deltas.get(2), checksum, Optional.of(3L));

        // Include the reconstructed JVM segment to check the native unwrap conversion as well.
        for (LogSegment segment : List.of(
                nativeSegment, jvmSegment, LogSegment.wrap(nativeSegment.unwrap()))) {
            assertEquals(decodedRoot.substring(0, decodedRoot.length() - 1),
                segment.getLogPath().toString());
            assertEquals(4, segment.getVersion());
            assertEquals(Optional.of(1L), segment.getCheckpointVersionOpt());
            assertEquals(deltas, segment.getDeltas());
            assertEquals(compactions, segment.getCompactions());
            assertEquals(checkpoints, segment.getCheckpoints());
            assertEquals(deltas.get(2), segment.getDeltaFileAtEndVersion());
            assertEquals(checksum, segment.getLastSeenChecksum());
            assertEquals(Optional.of(3L), segment.getMaxPublishedDeltaVersion());
            assertEquals(List.of(3L, 4L), segment.getAllCatalogCommits().stream()
                .map(commit -> commit.getVersion()).toList());
            assertEquals(deltas.subList(1, 3), segment.getAllCatalogCommits().stream()
                .map(commit -> commit.getFileStatus()).toList());
        }
        assertSame(jvmSegment.unwrap(), jvmSegment.unwrap());
    }

    @Test
    void equalityUsesBackingIdentityRatherThanFileContents() {
        FileMeta commit = new FileMeta("file:///table/_delta_log/00000000000000000000.json", 1, 2);
        io.delta.unified_kernel.LogSegment firstValue = new io.delta.unified_kernel.LogSegment(
            "file:///table/_delta_log/", 0, OptionalLong.empty(), List.of(commit), List.of(),
            List.of(), Optional.of(commit), Optional.empty(), OptionalLong.of(0));
        io.delta.unified_kernel.LogSegment secondValue = new io.delta.unified_kernel.LogSegment(
            "file:///table/_delta_log/", 0, OptionalLong.empty(), List.of(commit), List.of(),
            List.of(), Optional.of(commit), Optional.empty(), OptionalLong.of(0));
        assertEquals(firstValue, secondValue);
        assertNotSame(firstValue, secondValue);

        LogSegment nativeSegment = LogSegment.fromKernel(firstValue);
        LogSegment nativeAlias = LogSegment.fromKernel(firstValue);
        LogSegment nativeCopy = LogSegment.fromKernel(secondValue);
        var shaded = nativeSegment.unwrap();
        LogSegment jvmSegment = LogSegment.wrap(shaded);
        LogSegment jvmAlias = LogSegment.wrap(shaded);
        LogSegment jvmCopy = LogSegment.wrap(nativeSegment.unwrap());
        assertEquals(nativeSegment, nativeAlias);
        assertEquals(nativeAlias, nativeSegment);
        assertEquals(nativeSegment.hashCode(), nativeAlias.hashCode());
        assertEquals(jvmSegment, jvmAlias);
        assertEquals(jvmAlias, jvmSegment);
        assertEquals(jvmSegment.hashCode(), jvmAlias.hashCode());
        assertNotEquals(nativeSegment, nativeCopy);
        assertNotEquals(jvmSegment, jvmCopy);
        assertNotEquals(nativeSegment, jvmSegment);
        assertNotEquals(jvmSegment, nativeSegment);
        assertEquals(4, new HashSet<>(List.of(
            nativeSegment, nativeAlias, nativeCopy, jvmSegment, jvmAlias, jvmCopy)).size());
    }

    @Test
    void nativeSegmentKeepsMissingCommitAndPublicationMetadataAbsent() {
        LogSegment segment = LogSegment.fromKernel(new io.delta.unified_kernel.LogSegment(
            "file:///table/_delta_log/", 3, OptionalLong.of(3), List.of(), List.of(),
            List.of(new FileMeta(
                "file:///table/_delta_log/00000000000000000003.checkpoint.parquet", 1, 2)),
            Optional.empty(), Optional.empty(), OptionalLong.empty()));
        assertTrue(segment.getMaxPublishedDeltaVersion().isEmpty());
        assertTrue(segment.getLastSeenChecksum().isEmpty());
        assertTrue(segment.getAllCatalogCommits().isEmpty());
        assertThrows(IllegalStateException.class, segment::getDeltaFileAtEndVersion);
        assertThrows(IllegalStateException.class, segment::unwrap);
    }
}
