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

import java.nio.file.Files;
import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.junit.jupiter.api.Assertions.*;
import io.delta.kernel.util.JnrOnly;

/** Tests for {@link LocalPaths#createIfMissing}. */
@JnrOnly
class LocalPathsTest {

    @Test
    void createsMissingDirectoryForRawPath(@TempDir Path tempDir) {
        Path target = tempDir.resolve("new_dir");
        assertFalse(Files.exists(target));

        LocalPaths.createIfMissing(target.toString());

        assertTrue(Files.isDirectory(target));
    }

    @Test
    void createsMissingDirectoryForFileUri(@TempDir Path tempDir) {
        Path target = tempDir.resolve("new_dir");
        assertFalse(Files.exists(target));

        LocalPaths.createIfMissing(target.toUri().toString());

        assertTrue(Files.isDirectory(target));
    }

    @Test
    void isNoOpForExistingDirectory(@TempDir Path tempDir) {
        assertTrue(Files.isDirectory(tempDir));
        LocalPaths.createIfMissing(tempDir.toString());
        assertTrue(Files.isDirectory(tempDir));
    }

    @Test
    void isNoOpForS3Uri() {
        // Cloud URI -- should not attempt filesystem I/O. If the impl fell through to
        // Files.createDirectories, it would throw on the bucket-like path.
        assertDoesNotThrow(() ->
            LocalPaths.createIfMissing("s3://some-bucket/path/to/table/"));
    }

    @Test
    void isNoOpForDbfsUri() {
        assertDoesNotThrow(() ->
            LocalPaths.createIfMissing("dbfs:/mnt/table/"));
    }

    @Test
    void malformedFileUriDoesNotThrow() {
        // file: URI with a malformed component: defers to Rust-side validation.
        assertDoesNotThrow(() ->
            LocalPaths.createIfMissing("file:///%ZZ/bad"));
    }

    @Test
    void ioExceptionIsSwallowedDeferringToRust(@TempDir Path tempDir) throws Exception {
        // Create a regular file at the target path; attempting to mkdir on top of it
        // raises FileAlreadyExistsException (an IOException subclass) which the helper
        // swallows so the Rust kernel can produce the canonical "not a directory" error.
        Path target = tempDir.resolve("conflict");
        Files.createFile(target);
        assertTrue(Files.isRegularFile(target));

        assertDoesNotThrow(() -> LocalPaths.createIfMissing(target.toString()));

        // Target is still a regular file -- the helper did not overwrite it or throw.
        assertTrue(Files.isRegularFile(target));
    }
}
