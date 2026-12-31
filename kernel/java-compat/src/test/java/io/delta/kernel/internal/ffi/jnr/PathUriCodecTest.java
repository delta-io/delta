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

package io.delta.kernel.internal.ffi.jnr;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;

import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/**
 * Round-trip tests for the URL codec that bridges the Rust kernel's percent-encoded table root
 * and the decoded form callers see. Pure Java -- exercises no native library.
 */
class PathUriCodecTest {

    // Each pair is a bidirectional inverse. The file-scheme form is the canonical single-slash
    // file:/ shape FileUris produces, not the equivalent file:/// shape the kernel may return.
    static Stream<Arguments> roundTripPairs() {
        return Stream.of(
            // space, file scheme (empty authority)
            Arguments.of("file:/tmp/a b/", "file:/tmp/a%20b/"),
            // literal percent, file scheme
            Arguments.of("file:/tmp/a%b/", "file:/tmp/a%25b/"),
            // space, s3 scheme (authority "bucket" preserved)
            Arguments.of("s3://bucket/a b/", "s3://bucket/a%20b/"),
            // no special characters, authority preserved -> identity both ways
            Arguments.of("s3://bucket/plain/", "s3://bucket/plain/"));
    }

    @ParameterizedTest(name = "{0} <-> {1}")
    @MethodSource("roundTripPairs")
    void encodeDecodeAreInverses(String decoded, String encoded) {
        assertEquals(encoded, FileUris.toKernelUrl(decoded, PathEncoding.DECODED_PATH));
        assertEquals(decoded, FileUris.fromKernelUrl(encoded));
        // Full inverses in both directions.
        assertEquals(
            encoded,
            FileUris.toKernelUrl(FileUris.fromKernelUrl(encoded), PathEncoding.DECODED_PATH));
        assertEquals(
            decoded,
            FileUris.fromKernelUrl(
                FileUris.toKernelUrl(decoded, PathEncoding.DECODED_PATH)));
    }

    @Test
    void fromKernelUrl_nullReturnsNull() {
        assertNull(FileUris.fromKernelUrl(null));
    }

    @Test
    void fileSchemeUsesCanonicalSingleSlashForm() {
        assertEquals("file:/tmp/plain/", FileUris.fromKernelUrl("file:///tmp/plain/"));
        assertEquals(
            "file:/tmp/plain/",
            FileUris.toKernelUrl("file:/tmp/plain/", PathEncoding.DECODED_PATH));
    }
}
