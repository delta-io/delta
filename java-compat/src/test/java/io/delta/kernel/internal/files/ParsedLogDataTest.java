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

import io.delta.kernel.utils.FileStatus;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class ParsedLogDataTest {

    @Test
    void conversionPreservesFileBackedFields() {
        FileStatus status = FileStatus.of(
            "file:/tmp/table/_delta_log/00000000000000000001.json", 10L, 100L);
        ParsedLogData viaFactory = ParsedLogData.forFileStatus(status);
        assertTrue(viaFactory.isFile());
        assertFalse(viaFactory.isInline());
        assertEquals(1L, viaFactory.getVersion());
        assertEquals(status.getPath(), viaFactory.getFileStatus().getPath());

        ParsedLogData converted =
            ParsedLogData.fromJavaKernel(viaFactory.toJavaKernel());
        assertEquals(viaFactory, converted);
        assertEquals(viaFactory.hashCode(), converted.hashCode());
    }

    @Test
    void catalogCommitForFileStatusIsCatalogType() {
        FileStatus status = FileStatus.of(
            "file:/tmp/table/_delta_log/_staged_commits/"
                + "00000000000000000002.uuid-abcd.json",
            20L,
            200L);
        ParsedCatalogCommitData commit = ParsedCatalogCommitData.forFileStatus(status);
        assertTrue(commit.isFile());
        assertEquals(2L, commit.getVersion());
        assertEquals(ParsedCatalogCommitData.class, commit.getGroupByCategoryClass());
        assertEquals(
            commit,
            ParsedCatalogCommitData.fromJavaKernel(commit.toJavaKernel()));
    }
}
