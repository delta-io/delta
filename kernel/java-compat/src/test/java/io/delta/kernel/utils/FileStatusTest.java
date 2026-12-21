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

package io.delta.kernel.utils;

import io.delta.unified_kernel.FileMeta;
import io.delta.kernel.util.BackendParameterized;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;

@BackendParameterized
class FileStatusTest {

    @Test
    void ofStoresFieldsLocally() {
        FileStatus status = FileStatus.of("/path/to/file", 42L, 100L);
        assertEquals("/path/to/file", status.getPath());
        assertEquals(42L, status.getSize());
        assertEquals(100L, status.getModificationTime());
        assertEquals(
            "FileStatus{path='/path/to/file', size=42, modificationTime=100}",
            status.toString());
    }

    @Test
    void ofPathOnlyDefaultsSizeAndModificationTime() {
        FileStatus status = FileStatus.of("/only/path");
        assertEquals("/only/path", status.getPath());
        assertEquals(0L, status.getSize());
        assertEquals(0L, status.getModificationTime());
    }

    @Test
    void wrapRoundTripsThroughShaded() {
        FileStatus original = FileStatus.of("/p", 9L, 8L);
        FileStatus rewrapped = FileStatus.fromJavaKernel(original.toJavaKernel());
        assertEquals(original, rewrapped);
        assertEquals(original.hashCode(), rewrapped.hashCode());
    }

    @ParameterizedTest
    @ValueSource(strings = {"file:", "s3://bucket"})
    void unifiedConversionPreservesLiteralEscapesAndMetadata(String prefix) {
        FileStatus original = FileStatus.of(prefix + "/space %2F #?+file", 42, 123);
        FileMeta encoded = original.toKernel();
        assertEquals(new FileMeta(prefix + "/space%20%252F%20%23%3F+file", 123, 42), encoded);
        assertEquals(original, FileStatus.fromKernel(encoded));
    }

    @Test
    void wrapAcceptsNull() {
        assertNull(FileStatus.fromJavaKernel(null));
    }

    @Test
    void equalityUsesLocalFields() {
        FileStatus a = FileStatus.of("/p", 1L, 2L);
        FileStatus b = FileStatus.of("/p", 1L, 2L);
        FileStatus c = FileStatus.of("/p", 1L, 3L);
        assertEquals(a, b);
        assertNotEquals(a, c);
    }
}
