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

package io.delta.kernel.internal.util;

import static io.delta.kernel.internal.util.FileNames.checkpointFileSingular;
import static io.delta.kernel.internal.util.FileNames.checkpointFileWithParts;
import static io.delta.kernel.internal.util.FileNames.checkpointVersion;
import static io.delta.kernel.internal.util.FileNames.deltaFile;
import static io.delta.kernel.internal.util.FileNames.deltaVersion;
import static io.delta.kernel.internal.util.FileNames.getFileVersion;
import static io.delta.kernel.internal.util.FileNames.isCheckpointFile;
import static io.delta.kernel.internal.util.FileNames.isClassicCheckpointFile;
import static io.delta.kernel.internal.util.FileNames.isCommitFile;
import static io.delta.kernel.internal.util.FileNames.isMultiPartCheckpointFile;
import static io.delta.kernel.internal.util.FileNames.isV2CheckpointFile;
import static io.delta.kernel.internal.util.FileNames.listingPrefix;
import static io.delta.kernel.internal.util.FileNames.logCompactionPath;
import static io.delta.kernel.internal.util.FileNames.sidecarFile;
import static io.delta.kernel.internal.util.FileNames.topLevelV2CheckpointFile;
import static io.delta.kernel.internal.util.FileNames.v2CheckpointSidecarFile;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.util.FileNames.DeltaLogFileType;
import io.delta.kernel.utils.FileStatus;
import java.util.Arrays;
import org.junit.jupiter.api.Test;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.util.FileNamesSuite} (Scala), pinning the standalone {@link FileNames}
 * version extractors, path/prefix builders, and is-&lt;type&gt;-file predicates to exactly match
 * the reference expected values.
 */
@BackendParameterized
public class FileNamesParityTest {

    private static final String CHECKPOINT_V1 = "/a/123.checkpoint.parquet";
    private static final String CHECKPOINT_MULTIPART =
        "/a/123.checkpoint.0000000001.0000000087.parquet";
    private static final String CHECKPOINT_V2_JSON = "/a/000000010.checkpoint.80a083e8-7026.json";
    private static final String CHECKPOINT_V2_PARQUET =
        "/a/000000010.checkpoint.80a083e8-7026.parquet";
    private static final String COMMIT_NORMAL = "/a/0000000088.json";
    private static final String COMMIT_UUID = "/a/00000022.dc0f9f58-a1a0.json";

    // === Version extractor tests ===

    @Test
    void checkpointVersionTest() {
        assertEquals(123, checkpointVersion(new Path(CHECKPOINT_V1)));
        assertEquals(123, checkpointVersion(new Path(CHECKPOINT_MULTIPART)));
        assertEquals(10, checkpointVersion(new Path(CHECKPOINT_V2_JSON)));
        assertEquals(10, checkpointVersion(new Path(CHECKPOINT_V2_PARQUET)));
    }

    @Test
    void deltaVersionTest() {
        assertEquals(88, deltaVersion(new Path(COMMIT_NORMAL)));
        assertEquals(22, deltaVersion(new Path(COMMIT_UUID)));
    }

    @Test
    void getFileVersionTest() {
        assertEquals(123, getFileVersion(new Path(CHECKPOINT_V1)));
        assertEquals(123, getFileVersion(new Path(CHECKPOINT_MULTIPART)));
        assertEquals(10, getFileVersion(new Path(CHECKPOINT_V2_JSON)));
        assertEquals(10, getFileVersion(new Path(CHECKPOINT_V2_PARQUET)));
        assertEquals(88, getFileVersion(new Path(COMMIT_NORMAL)));
        assertEquals(22, getFileVersion(new Path(COMMIT_UUID)));
    }

    // === File path and prefix builders tests ===

    @Test
    void deltaFileTest() {
        assertEquals("/a/00000000000000001234.json", deltaFile(new Path("/a"), 1234));
    }

    @Test
    void sidecarFileTest() {
        assertEquals(
            "/a/_sidecars/7d17ac10.parquet", sidecarFile(new Path("/a"), "7d17ac10.parquet"));
    }

    @Test
    void listingPrefixTest() {
        assertEquals("/a/00000000000000001234.", listingPrefix(new Path("/a"), 1234));
    }

    @Test
    void checkpointFileSingularTest() {
        assertEquals(
            "/a/00000000000000001234.checkpoint.parquet",
            checkpointFileSingular(new Path("/a"), 1234).toString());
    }

    @Test
    void topLevelV2CheckpointFileTest() {
        assertEquals(
            "/a/00000000000000001234.checkpoint.7d17ac10.json",
            topLevelV2CheckpointFile(new Path("/a"), 1234, "7d17ac10", "json").toString());
        assertEquals(
            "/a/00000000000000001234.checkpoint.7d17ac10.parquet",
            topLevelV2CheckpointFile(new Path("/a"), 1234, "7d17ac10", "parquet").toString());
    }

    @Test
    void v2CheckpointSidecarFileTest() {
        assertEquals(
            "/a/_sidecars/7d17ac10.parquet",
            v2CheckpointSidecarFile(new Path("/a"), "7d17ac10").toString());
    }

    @Test
    void checkpointFileWithPartsTest() {
        assertEquals(
            Arrays.asList(
                new Path("/a/00000000000000000001.checkpoint.0000000001.0000000001.parquet")),
            checkpointFileWithParts(new Path("/a"), 1, 1));
        assertEquals(
            Arrays.asList(
                new Path("/a/00000000000000000001.checkpoint.0000000001.0000000002.parquet"),
                new Path("/a/00000000000000000001.checkpoint.0000000002.0000000002.parquet")),
            checkpointFileWithParts(new Path("/a"), 1, 2));
        assertEquals(
            Arrays.asList(
                new Path("/a/00000000000000000001.checkpoint.0000000001.0000000005.parquet"),
                new Path("/a/00000000000000000001.checkpoint.0000000002.0000000005.parquet"),
                new Path("/a/00000000000000000001.checkpoint.0000000003.0000000005.parquet"),
                new Path("/a/00000000000000000001.checkpoint.0000000004.0000000005.parquet"),
                new Path("/a/00000000000000000001.checkpoint.0000000005.0000000005.parquet")),
            checkpointFileWithParts(new Path("/a"), 1, 5));
    }

    @Test
    void logCompactionPathTest() {
        assertEquals(
            new Path("/a/00000000000000000001.00000000000000000003.compacted.json"),
            logCompactionPath(new Path("/a"), 1, 3));
        assertEquals(
            new Path("/a/b/00000000000000000011.00000000000000000300.compacted.json"),
            logCompactionPath(new Path("/a/b"), 11, 300));
    }

    // === Is <type> file checkers tests ===

    @Test
    void isCheckpointFileTest() {
        // ===== V1 checkpoint =====
        // Positive cases
        assertTrue(isCheckpointFile(CHECKPOINT_V1));
        assertTrue(isCheckpointFile(new Path(CHECKPOINT_V1).getName()));
        assertTrue(isClassicCheckpointFile(CHECKPOINT_V1));
        assertTrue(isClassicCheckpointFile(new Path(CHECKPOINT_V1).getName()));
        // Negative cases
        assertFalse(isMultiPartCheckpointFile(CHECKPOINT_V1));
        assertFalse(isV2CheckpointFile(CHECKPOINT_V1));
        assertFalse(isCommitFile(CHECKPOINT_V1));

        // ===== Multipart checkpoint =====
        // Positive cases
        assertTrue(isCheckpointFile(CHECKPOINT_MULTIPART));
        assertTrue(isCheckpointFile(new Path(CHECKPOINT_MULTIPART).getName()));
        assertTrue(isMultiPartCheckpointFile(CHECKPOINT_MULTIPART));
        assertTrue(isMultiPartCheckpointFile(new Path(CHECKPOINT_MULTIPART).getName()));
        // Negative cases
        assertFalse(isClassicCheckpointFile(CHECKPOINT_MULTIPART));
        assertFalse(isV2CheckpointFile(CHECKPOINT_MULTIPART));
        assertFalse(isCommitFile(CHECKPOINT_MULTIPART));

        // ===== V2 checkpoint =====
        // Positive cases
        assertTrue(isCheckpointFile(CHECKPOINT_V2_JSON));
        assertTrue(isCheckpointFile(new Path(CHECKPOINT_V2_JSON).getName()));
        assertTrue(isV2CheckpointFile(CHECKPOINT_V2_JSON));
        assertTrue(isV2CheckpointFile(new Path(CHECKPOINT_V2_JSON).getName()));
        assertTrue(isCheckpointFile(CHECKPOINT_V2_PARQUET));
        assertTrue(isCheckpointFile(new Path(CHECKPOINT_V2_PARQUET).getName()));
        assertTrue(isV2CheckpointFile(CHECKPOINT_V2_PARQUET));
        assertTrue(isV2CheckpointFile(new Path(CHECKPOINT_V2_PARQUET).getName()));
        // Negative cases
        assertFalse(isClassicCheckpointFile(CHECKPOINT_V2_JSON));
        assertFalse(isClassicCheckpointFile(CHECKPOINT_V2_PARQUET));
        assertFalse(isMultiPartCheckpointFile(CHECKPOINT_V2_JSON));
        assertFalse(isMultiPartCheckpointFile(CHECKPOINT_V2_PARQUET));
        assertFalse(isCommitFile(CHECKPOINT_V2_JSON));
        assertFalse(isCommitFile(CHECKPOINT_V2_PARQUET));

        // ===== Others =====
        assertFalse(isCheckpointFile("/a/123.json"));
        assertFalse(isCommitFile("/a/123.checkpoint.3.json"));
    }

    @Test
    void isCommitFileTest() {
        assertTrue(isCommitFile(COMMIT_NORMAL));
        assertTrue(isCommitFile(COMMIT_UUID));
    }

    @Test
    void determineFileTypeIdentifiesDeltaLogFileTypes() {
        // Test commit file detection
        FileStatus commitFile = FileStatus.of("/path/00000000000000000001.json", 100, 1000);
        assertEquals(DeltaLogFileType.COMMIT, FileNames.determineFileType(commitFile));

        // Test checkpoint file detection
        FileStatus checkpointFile =
            FileStatus.of("/path/00000000000000000002.checkpoint.parquet", 100, 1000);
        assertEquals(DeltaLogFileType.CHECKPOINT, FileNames.determineFileType(checkpointFile));

        // Test checksum file detection
        FileStatus checksumFile = FileStatus.of("/path/00000000000000000003.crc", 100, 1000);
        assertEquals(DeltaLogFileType.CHECKSUM, FileNames.determineFileType(checksumFile));

        // Test exception for unknown file type
        FileStatus unknownFile = FileStatus.of("/path/unknown_file.txt", 100, 1000);
        IllegalStateException exception =
            assertThrows(
                IllegalStateException.class, () -> FileNames.determineFileType(unknownFile));
        assertTrue(exception.getMessage().contains("Unexpected file type"));
    }
}
