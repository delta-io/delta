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

package io.delta.kernel.internal.files;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.util.FileNames;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.FileStatus;

import org.junit.jupiter.api.Test;

import java.util.UUID;
import java.util.regex.Pattern;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code
 * io.delta.kernel.internal.files.ParsedLogDataSuite} (Scala), pinning the standalone {@code
 * ParsedLogData} factory classification per file-name shape, {@code getGroupByCategoryClass}
 * grouping, equality/toString, checkpoint ordering, and the toJavaKernel/fromJavaKernel seam per
 * subclass including the inline-data guard.
 *
 * <p>The reference relies on {@code MockFileSystemClientUtils} / {@code VectorTestUtils} fixtures
 * absent from the standalone tree; the {@code logPath} and {@code *FileStatus} helpers plus a
 * minimal empty {@link ColumnarBatch} are inlined below.
 */
@BackendParameterized
public class ParsedLogDataParityTest {

    // === Inlined fixtures (from MockFileSystemClientUtils / VectorTestUtils) ===

    private static final Path DATA_PATH = new Path("/fake/path/to/table/");
    private static final Path LOG_PATH = new Path(DATA_PATH, "_delta_log");

    /** Staged commit file status where the timestamp = 10*version. */
    private static FileStatus stagedCommitFile(long v) {
        return FileStatus.of(FileNames.stagedCommitFile(LOG_PATH, v), v, v * 10);
    }

    /** Delta file status where the timestamp = 10*version. */
    private static FileStatus deltaFileStatus(long v) {
        return FileStatus.of(FileNames.deltaFile(LOG_PATH, v), v, v * 10);
    }

    /** Compaction file status where the timestamp = 10*startVersion. */
    private static FileStatus logCompactionStatus(long s, long e) {
        return FileStatus.of(FileNames.logCompactionPath(LOG_PATH, s, e).toString(), s, s * 10);
    }

    /** Checksum file status for the given version. */
    private static FileStatus checksumFileStatus(long deltaVersion) {
        return FileStatus.of(FileNames.checksumFile(LOG_PATH, deltaVersion).toString(), 10, 10);
    }

    /** Classic checkpoint file status where the timestamp = 10*version. */
    private static FileStatus classicCheckpointFileStatus(long v) {
        return FileStatus.of(FileNames.checkpointFileSingular(LOG_PATH, v).toString(), v, v * 10);
    }

    /** Multi-part checkpoint file status where the timestamp = 10*version. */
    private static FileStatus multiPartCheckpointFileStatus(long version, int part, int numParts) {
        Path path = FileNames.multiPartCheckpointFile(LOG_PATH, version, part, numParts);
        return FileStatus.of(path.toString(), version, version * 10);
    }

    /** V2 checkpoint file status where the timestamp = 10*version. */
    private static FileStatus v2CheckpointFileStatus(long version) {
        return v2CheckpointFileStatus(version, true);
    }

    private static FileStatus v2CheckpointFileStatus(long version, boolean useUUID) {
        String path;
        if (useUUID) {
            String uuid = UUID.randomUUID().toString();
            path = FileNames.topLevelV2CheckpointFile(LOG_PATH, version, uuid, "json").toString();
        } else {
            path = FileNames.checkpointFileSingular(LOG_PATH, version).toString();
        }
        return FileStatus.of(path, version, version * 10);
    }

    /** Minimal empty ColumnarBatch, mirroring VectorTestUtils.emptyColumnarBatch. */
    private static ColumnarBatch emptyInlineData() {
        return new ColumnarBatch() {
            @Override
            public StructType getSchema() {
                return null;
            }

            @Override
            public ColumnVector getColumnVector(int ordinal) {
                return null;
            }

            @Override
            public int getSize() {
                return 0;
            }
        };
    }

    // === General ===

    @Test
    void throwsOnUnknownLogFile() {
        FileStatus fileStatus = FileStatus.of("unknown", 0, 0);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class, () -> ParsedLogData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Unknown log file type"));
    }

    @Test
    void superThrowsOnVersionLessThanZero() {
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedCatalogCommitData.forInlineData(-1, emptyInlineData()));
        assertEquals("version must be non-negative", ex.getMessage());
    }

    @Test
    void differentTypesAreNotEqual() {
        ParsedLogData delta = ParsedLogData.forFileStatus(deltaFileStatus(5));
        ParsedLogData checksum = ParsedLogData.forFileStatus(checksumFileStatus(5));
        ParsedLogData checkpoint = ParsedLogData.forFileStatus(classicCheckpointFileStatus(5));
        ParsedLogData logCompaction = ParsedLogData.forFileStatus(logCompactionStatus(5, 10));

        assertNotEquals(delta, checksum);
        assertNotEquals(delta, checkpoint);
        assertNotEquals(delta, logCompaction);
        assertNotEquals(checksum, checkpoint);
        assertNotEquals(checksum, logCompaction);
        assertNotEquals(checkpoint, logCompaction);
    }

    // === ParsedPublishedDeltaData ===

    @Test
    void forFileStatusPublishedDeltaCreatesParsedPublishedDeltaData() {
        FileStatus fileStatus = deltaFileStatus(5);
        ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);
        assertTrue(parsed instanceof ParsedPublishedDeltaData);
    }

    @Test
    void parsedPublishedDeltaDataCorrectlyParsesPublishedDeltaFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        ParsedPublishedDeltaData parsed = ParsedPublishedDeltaData.forFileStatus(fileStatus);

        assertTrue(parsed instanceof ParsedDeltaData);
        assertEquals(5, parsed.getVersion());
        assertTrue(parsed.isFile());
        assertFalse(parsed.isInline());
        assertEquals(fileStatus, parsed.getFileStatus());
    }

    @Test
    void parsedPublishedDeltaDataThrowsOnStagedCommitFile() {
        FileStatus fileStatus = stagedCommitFile(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedPublishedDeltaData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a published Delta file but got"));
    }

    @Test
    void parsedDeltaDataEquality() {
        FileStatus fileStatus1 = deltaFileStatus(5);
        FileStatus fileStatus2 = deltaFileStatus(5);
        FileStatus fileStatus3 = deltaFileStatus(6);

        ParsedPublishedDeltaData delta1 = ParsedPublishedDeltaData.forFileStatus(fileStatus1);
        ParsedPublishedDeltaData delta2 = ParsedPublishedDeltaData.forFileStatus(fileStatus2);
        ParsedPublishedDeltaData delta3 = ParsedPublishedDeltaData.forFileStatus(fileStatus3);

        assertEquals(delta1, delta1);
        assertEquals(delta1, delta2);
        assertNotEquals(delta1, delta3);
    }

    // === ParsedCatalogCommitData ===

    @Test
    void forFileStatusStagedCommitCreatesParsedCatalogCommitData() {
        FileStatus fileStatus = stagedCommitFile(5);
        ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);
        assertTrue(parsed instanceof ParsedCatalogCommitData);
    }

    @Test
    void parsedCatalogCommitDataCorrectlyParsesStagedCommitFile() {
        FileStatus fileStatus = stagedCommitFile(5);
        ParsedCatalogCommitData parsed = ParsedCatalogCommitData.forFileStatus(fileStatus);

        assertTrue(parsed instanceof ParsedDeltaData);
        assertEquals(5, parsed.getVersion());
        assertTrue(parsed.isFile());
        assertFalse(parsed.isInline());
        assertEquals(fileStatus, parsed.getFileStatus());
    }

    @Test
    void parsedCatalogCommitDataCanConstructInlineData() {
        ColumnarBatch inline = emptyInlineData();
        ParsedCatalogCommitData parsed = ParsedCatalogCommitData.forInlineData(10, inline);
        assertEquals(10, parsed.getVersion());
        assertTrue(parsed.isInline());
        assertFalse(parsed.isFile());
        assertEquals(inline, parsed.getInlineData());
    }

    @Test
    void parsedCatalogCommitDataThrowsOnPublishedDeltaFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedCatalogCommitData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a staged commit file but got"));
    }

    @Test
    void parsedCatalogCommitDataEquality() {
        FileStatus fileStatus1 = stagedCommitFile(5);
        FileStatus fileStatus3 = stagedCommitFile(6);

        ParsedCatalogCommitData catalogCommit1 =
            ParsedCatalogCommitData.forFileStatus(fileStatus1);
        ParsedCatalogCommitData catalogCommit2 =
            ParsedCatalogCommitData.forFileStatus(fileStatus1);
        ParsedCatalogCommitData catalogCommit3 =
            ParsedCatalogCommitData.forFileStatus(fileStatus3);

        assertEquals(catalogCommit1, catalogCommit1);
        assertEquals(catalogCommit1, catalogCommit2);
        assertNotEquals(catalogCommit1, catalogCommit3);
    }

    // === ParsedCheckpointData ===

    @Test
    void parsedClassicCheckpointDataThrowsOnNonClassicCheckpointFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedClassicCheckpointData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a classic checkpoint file but got"));
    }

    @Test
    void parsedClassicCheckpointDataCorrectlyParsesClassicCheckpointFile() {
        FileStatus fileStatus = classicCheckpointFileStatus(10);
        ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);

        assertTrue(parsed instanceof ParsedClassicCheckpointData);
        assertEquals(10, parsed.getVersion());
        assertEquals(ParsedCheckpointData.class, parsed.getGroupByCategoryClass());
        assertTrue(parsed.isFile());
        assertFalse(parsed.isInline());
        assertEquals(fileStatus, parsed.getFileStatus());
    }

    @Test
    void parsedClassicCheckpointDataEquality() {
        ParsedLogData cp1 = ParsedLogData.forFileStatus(classicCheckpointFileStatus(10));
        ParsedLogData cp2 = ParsedLogData.forFileStatus(classicCheckpointFileStatus(10));
        ParsedLogData cp3 = ParsedLogData.forFileStatus(classicCheckpointFileStatus(11));

        assertEquals(cp1, cp1);
        assertEquals(cp1, cp2);
        assertNotEquals(cp1, cp3);
    }

    @Test
    void parsedV2CheckpointDataThrowsOnNonV2CheckpointFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedV2CheckpointData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a V2 checkpoint file but got"));
    }

    @Test
    void parsedV2CheckpointDataCorrectlyParsesV2CheckpointFile() {
        FileStatus fileStatus = v2CheckpointFileStatus(20);
        ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);

        assertTrue(parsed instanceof ParsedCheckpointData);
        assertEquals(20, parsed.getVersion());
        assertEquals(ParsedCheckpointData.class, parsed.getGroupByCategoryClass());
        assertTrue(parsed.isFile());
        assertFalse(parsed.isInline());
        assertEquals(fileStatus, parsed.getFileStatus());
    }

    @Test
    void parsedV2CheckpointDataEquality() {
        ParsedLogData parsed1 =
            ParsedLogData.forFileStatus(v2CheckpointFileStatus(20, false));
        ParsedLogData parsed2 =
            ParsedLogData.forFileStatus(v2CheckpointFileStatus(20, false));
        ParsedLogData parsed3 = ParsedLogData.forFileStatus(v2CheckpointFileStatus(21));

        assertEquals(parsed1, parsed1);
        assertEquals(parsed1, parsed2);
        assertNotEquals(parsed1, parsed3);
    }

    // === ParsedMultiPartCheckpointData ===

    @Test
    void parsedMultiPartCheckpointDataThrowsOnNonMultiPartCheckpointFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedMultiPartCheckpointData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a multi-part checkpoint file but got"));
    }

    @Test
    void parsedMultiPartCheckpointDataCorrectlyParsesMultiPartCheckpointFile() {
        FileStatus chkpt_15_1_3 = multiPartCheckpointFileStatus(15, 1, 3);
        ParsedLogData parsed = ParsedLogData.forFileStatus(chkpt_15_1_3);

        assertTrue(parsed instanceof ParsedMultiPartCheckpointData);
        assertEquals(15, parsed.getVersion());
        assertEquals(ParsedCheckpointData.class, parsed.getGroupByCategoryClass());
        assertTrue(parsed.isFile());
        assertFalse(parsed.isInline());
        assertEquals(chkpt_15_1_3, parsed.getFileStatus());

        ParsedMultiPartCheckpointData casted = (ParsedMultiPartCheckpointData) parsed;
        assertEquals(1, casted.part);
        assertEquals(3, casted.numParts);
    }

    @Test
    void parsedMultiPartCheckpointDataThrowsOnPartGreaterThanNumParts() {
        Path path = FileNames.multiPartCheckpointFile(LOG_PATH, 10, 5, 3);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedLogData.forFileStatus(FileStatus.of(path.toString())));
        assertEquals("part must be between 1 and numParts", ex.getMessage());
    }

    @Test
    void parsedMultiPartCheckpointDataThrowsOnNumPartsZero() {
        Path path = FileNames.multiPartCheckpointFile(LOG_PATH, 10, 0, 0);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedLogData.forFileStatus(FileStatus.of(path.toString())));
        assertEquals("numParts must be greater than 0", ex.getMessage());
    }

    @Test
    void parsedMultiPartCheckpointDataThrowsOnPartZero() {
        Path path = FileNames.multiPartCheckpointFile(LOG_PATH, 10, 0, 3);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedLogData.forFileStatus(FileStatus.of(path.toString())));
        assertEquals("part must be between 1 and numParts", ex.getMessage());
    }

    @Test
    void parsedMultiPartCheckpointDataEquality() {
        ParsedLogData parsed_15_1_3_a =
            ParsedLogData.forFileStatus(multiPartCheckpointFileStatus(15, 1, 3));
        ParsedLogData parsed_15_1_3_b =
            ParsedLogData.forFileStatus(multiPartCheckpointFileStatus(15, 1, 3));
        ParsedLogData parsed_15_2_3 =
            ParsedLogData.forFileStatus(multiPartCheckpointFileStatus(15, 2, 3));
        ParsedLogData parsed_15_1_4 =
            ParsedLogData.forFileStatus(multiPartCheckpointFileStatus(15, 1, 4));
        ParsedLogData parsed_16_1_3 =
            ParsedLogData.forFileStatus(multiPartCheckpointFileStatus(16, 1, 3));

        assertEquals(parsed_15_1_3_a, parsed_15_1_3_a);
        assertEquals(parsed_15_1_3_a, parsed_15_1_3_b);
        assertNotEquals(parsed_15_1_3_a, parsed_15_2_3);
        assertNotEquals(parsed_15_1_3_a, parsed_15_1_4);
        assertNotEquals(parsed_15_1_3_a, parsed_16_1_3);
    }

    // === Checkpoint ordering ===

    @Test
    void checkpointOrdering() {
        // _m means materialized (file-backed).
        ParsedCheckpointData classic_12_m =
            ParsedClassicCheckpointData.forFileStatus(classicCheckpointFileStatus(12));
        ParsedCheckpointData multi_11_3_m =
            ParsedMultiPartCheckpointData.forFileStatus(multiPartCheckpointFileStatus(11, 1, 3));
        ParsedCheckpointData v2_10_m =
            ParsedV2CheckpointData.forFileStatus(v2CheckpointFileStatus(10));
        ParsedCheckpointData multi_12_3_m =
            ParsedMultiPartCheckpointData.forFileStatus(multiPartCheckpointFileStatus(12, 1, 3));
        ParsedCheckpointData v2_12_m =
            ParsedV2CheckpointData.forFileStatus(v2CheckpointFileStatus(12));
        ParsedCheckpointData multi_12_4_m =
            ParsedMultiPartCheckpointData.forFileStatus(multiPartCheckpointFileStatus(12, 1, 4));
        ParsedCheckpointData v2_aaa =
            ParsedV2CheckpointData.forFileStatus(
                FileStatus.of(
                    FileNames.topLevelV2CheckpointFile(LOG_PATH, 10, "aaa", "json").toString()));
        ParsedCheckpointData v2_bbb =
            ParsedV2CheckpointData.forFileStatus(
                FileStatus.of(
                    FileNames.topLevelV2CheckpointFile(LOG_PATH, 10, "bbb", "json").toString()));

        // Case 1: Version priority
        assertTrue(classic_12_m.compareTo(multi_11_3_m) > 0);
        assertTrue(classic_12_m.compareTo(v2_10_m) > 0);
        assertTrue(multi_11_3_m.compareTo(v2_10_m) > 0);

        // Case 2: Type priority, when version is tied
        assertTrue(v2_12_m.compareTo(classic_12_m) > 0);
        assertTrue(v2_12_m.compareTo(multi_12_3_m) > 0);

        // Case 4: Multi-part checkpoint with more parts has higher priority
        assertTrue(multi_12_4_m.compareTo(multi_12_3_m) > 0);

        // Case 5: For tied v2, filepath is tie-breaker
        assertTrue(v2_bbb.compareTo(v2_aaa) > 0);
    }

    // === ParsedLogCompactionData ===

    @Test
    void parsedLogCompactionDataThrowsOnNonLogCompactionFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedLogCompactionData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a log compaction file but got"));
    }

    @Test
    void parsedLogCompactionDataCorrectlyParsesLogCompactionFile() {
        FileStatus fileStatus = logCompactionStatus(25, 30);
        ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);

        assertTrue(parsed instanceof ParsedLogCompactionData);
        assertEquals(30, parsed.getVersion());
        assertEquals(ParsedLogCompactionData.class, parsed.getGroupByCategoryClass());
        assertTrue(parsed.isFile());
        assertFalse(parsed.isInline());
        assertEquals(fileStatus, parsed.getFileStatus());

        ParsedLogCompactionData casted = (ParsedLogCompactionData) parsed;
        assertEquals(25, casted.startVersion);
        assertEquals(30, casted.endVersion);
    }

    @Test
    void parsedLogCompactionDataThrowsOnStartVersionGreaterThanEndVersion() {
        String invalidFilePath = "00000000000000000003.00000000000000000001.compacted.json";
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedLogCompactionData.forFileStatus(FileStatus.of(invalidFilePath)));
        assertEquals("startVersion must be less than endVersion", ex.getMessage());
    }

    @Test
    void parsedLogCompactionDataEquality() {
        FileStatus fileStatus1 = logCompactionStatus(25, 30);
        FileStatus fileStatus2 = logCompactionStatus(25, 30);
        FileStatus fileStatus3 = logCompactionStatus(31, 32);

        ParsedLogData parsed1 = ParsedLogData.forFileStatus(fileStatus1);
        ParsedLogData parsed2 = ParsedLogData.forFileStatus(fileStatus2);
        ParsedLogData parsed3 = ParsedLogData.forFileStatus(fileStatus3);

        assertEquals(parsed1, parsed1);
        assertEquals(parsed1, parsed2);
        assertNotEquals(parsed1, parsed3);
    }

    // === ParsedChecksumData ===

    @Test
    void parsedChecksumDataThrowsOnNonChecksumFile() {
        FileStatus fileStatus = deltaFileStatus(5);
        IllegalArgumentException ex =
            assertThrows(
                IllegalArgumentException.class,
                () -> ParsedChecksumData.forFileStatus(fileStatus));
        assertTrue(ex.getMessage().contains("Expected a checksum file but got"));
    }

    @Test
    void parsedChecksumDataCorrectlyParsesChecksumFile() {
        FileStatus fileStatus = checksumFileStatus(5);
        ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);

        assertTrue(parsed instanceof ParsedChecksumData);
        assertEquals(5, parsed.getVersion());
        assertEquals(ParsedChecksumData.class, parsed.getGroupByCategoryClass());
        assertEquals(fileStatus, parsed.getFileStatus());
    }

    @Test
    void parsedChecksumDataEquality() {
        FileStatus fileStatus1 = checksumFileStatus(5);
        FileStatus fileStatus2 = checksumFileStatus(5);
        FileStatus fileStatus3 = checksumFileStatus(6);

        ParsedLogData parsed1 = ParsedLogData.forFileStatus(fileStatus1);
        ParsedLogData parsed2 = ParsedLogData.forFileStatus(fileStatus2);
        ParsedLogData parsed3 = ParsedLogData.forFileStatus(fileStatus3);

        assertEquals(parsed1, parsed1);
        assertEquals(parsed1, parsed2);
        assertNotEquals(parsed1, parsed3);
    }

    // === toString ===

    @Test
    void parsedPublishedDeltaDataToString() {
        ParsedPublishedDeltaData parsed =
            ParsedPublishedDeltaData.forFileStatus(deltaFileStatus(5));
        String expected =
            "ParsedPublishedDeltaData{version=5, source=FileStatus{path="
                + "'/fake/path/to/table/_delta_log/00000000000000000005.json', size=5, "
                + "modificationTime=50}}";
        assertEquals(expected, parsed.toString());
    }

    @Test
    void parsedCatalogCommitDataToString() {
        ParsedCatalogCommitData parsed =
            ParsedCatalogCommitData.forFileStatus(stagedCommitFile(5));
        Pattern expectedPattern =
            Pattern.compile(
                "ParsedCatalogCommitData\\{version=5, source=FileStatus\\{path="
                    + "'/fake/path/to/table/_delta_log/_staged_commits/"
                    + "00000000000000000005\\.[^']+\\.json', size=5, modificationTime=50\\}\\}");
        assertTrue(expectedPattern.matcher(parsed.toString()).find());
    }

    @Test
    void parsedLogCompactionDataToString() {
        FileStatus fileStatus = logCompactionStatus(10, 20);
        ParsedLogCompactionData parsed = ParsedLogCompactionData.forFileStatus(fileStatus);
        String expected =
            "ParsedLogCompactionData{version=20, source=FileStatus{path="
                + "'/fake/path/to/table/_delta_log/00000000000000000010."
                + "00000000000000000020.compacted.json', size=10, modificationTime=100}, "
                + "startVersion=10}";
        assertEquals(expected, parsed.toString());
    }

    @Test
    void parsedChecksumDataToString() {
        ParsedLogData parsed = ParsedLogData.forFileStatus(checksumFileStatus(5));
        String expected =
            "ParsedChecksumData{version=5, source=FileStatus{path="
                + "'/fake/path/to/table/_delta_log/00000000000000000005.crc', size=10, "
                + "modificationTime=10}}";
        assertEquals(expected, parsed.toString());
    }

    @Test
    void parsedClassicCheckpointDataToString() {
        ParsedLogData parsed = ParsedLogData.forFileStatus(classicCheckpointFileStatus(10));
        String expected =
            "ParsedClassicCheckpointData{version=10, source=FileStatus{path="
                + "'/fake/path/to/table/_delta_log/00000000000000000010.checkpoint.parquet', "
                + "size=10, modificationTime=100}}";
        assertEquals(expected, parsed.toString());
    }

    @Test
    void parsedMultiPartCheckpointDataToString() {
        FileStatus fileStatus = multiPartCheckpointFileStatus(10, 1, 3);
        ParsedMultiPartCheckpointData parsed =
            ParsedMultiPartCheckpointData.forFileStatus(fileStatus);
        String expected =
            "ParsedMultiPartCheckpointData{version=10, source=FileStatus{path="
                + "'/fake/path/to/table/_delta_log/00000000000000000010.checkpoint."
                + "0000000001.0000000003.parquet', size=10, modificationTime=100}, part=1, "
                + "numParts=3}";
        assertEquals(expected, parsed.toString());
    }

    @Test
    void parsedV2CheckpointDataToString() {
        ParsedLogData parsed = ParsedLogData.forFileStatus(v2CheckpointFileStatus(20));
        Pattern expectedPattern =
            Pattern.compile(
                "ParsedV2CheckpointData\\{version=20, source=FileStatus\\{path="
                    + "'/fake/path/to/table/_delta_log/00000000000000000020\\.checkpoint\\."
                    + "[a-f0-9-]+\\.json', size=20, modificationTime=200\\}\\}");
        assertTrue(expectedPattern.matcher(parsed.toString()).find());
    }

    // === JVM-kernel seam ===
    // Not in the reference suite; exercises the standalone <-> shaded kerneljvm round-trip per
    // subclass, including the inline-data guard that requires ParsedCatalogCommitData.

    @Test
    void seamRoundTripsFileBackedSubclasses() {
        FileStatus[] fileStatuses = {
            deltaFileStatus(5),
            stagedCommitFile(5),
            checksumFileStatus(5),
            classicCheckpointFileStatus(10),
            multiPartCheckpointFileStatus(15, 1, 3),
            v2CheckpointFileStatus(20),
            logCompactionStatus(25, 30)
        };
        for (FileStatus fileStatus : fileStatuses) {
            ParsedLogData parsed = ParsedLogData.forFileStatus(fileStatus);
            ParsedLogData roundTripped = ParsedLogData.fromJavaKernel(parsed.toJavaKernel());
            assertEquals(parsed, roundTripped);
            assertEquals(parsed.hashCode(), roundTripped.hashCode());
        }
    }
}
