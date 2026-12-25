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

import io.delta.kernel.utils.FileStatus;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

class CommitFileStatusTest {

    @Test
    void composesFileStatusAndUsesValueSemantics() {
        FileStatus fileStatus = FileStatus.of("file:///table/7.json", 13L, 11L);
        CommitFileStatus status = new CommitFileStatus(7L, fileStatus);
        CommitFileStatus equal = new CommitFileStatus(
            7L, FileStatus.of("file:///table/7.json", 13L, 11L));
        CommitFileStatus different = new CommitFileStatus(
            8L, FileStatus.of("file:///table/8.json", 14L, 12L));

        assertEquals(7L, status.getVersion());
        assertSame(fileStatus, status.getFileStatus());
        assertEquals("file:///table/7.json", status.getFileStatus().getPath());
        assertEquals(11L, status.getFileStatus().getModificationTime());
        assertEquals(13L, status.getFileStatus().getSize());
        assertEquals(status, equal);
        assertEquals(status.hashCode(), equal.hashCode());
        assertNotEquals(status, different);
    }

    @Test
    void rejectsNullFileStatus() {
        assertThrows(NullPointerException.class, () -> new CommitFileStatus(0L, null));
    }
}
