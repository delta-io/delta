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

import org.junit.jupiter.api.Test;

import java.net.URI;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.util.BackendParameterized;

/**
 * {@link FileUris} is the single URI normalization helper for paths crossing the Rust FFI
 * boundary. These tests pin the contract so any accidental removal or behavioral drift
 * surfaces immediately.
 */
@BackendParameterized
class FileUrisTest {

    // ---- String overload ------------------------------------------------------

    @Test
    void toKernelUrl_nullPassesThrough() {
        assertNull(FileUris.toKernelUrl(null, PathEncoding.DECODED_PATH));
        assertNull(FileUris.toKernelUrl(null, PathEncoding.ENCODED_URL));
    }

    @Test
    void normalize_fileTripleSlashToSingleSlash() {
        assertEquals("file:/abs/path", FileUris.normalize("file:///abs/path"));
    }

    @Test
    void normalize_fileSingleSlashIsIdempotent() {
        assertEquals("file:/abs/path", FileUris.normalize("file:/abs/path"));
    }

    @Test
    void normalize_rootPath() {
        assertEquals("file:/", FileUris.normalize("file:///"));
    }

    @Test
    void normalize_nonFileSchemeUnchanged() {
        assertSame("s3://bucket/key", FileUris.normalize("s3://bucket/key"));
        assertSame("hdfs://host:8020/p", FileUris.normalize("hdfs://host:8020/p"));
        assertSame("abfss://fs@acct/x", FileUris.normalize("abfss://fs@acct/x"));
    }

    @Test
    void normalize_nullStringPassesThrough() {
        assertNull(FileUris.normalize((String) null));
    }

    @Test
    void normalize_emptyStringPassesThrough() {
        assertSame("", FileUris.normalize(""));
    }

    @Test
    void normalize_fileWithAuthorityPassesThrough() {
        // file://host/path has a real authority; the `file:///abs/path` rule does not apply.
        assertSame("file://host/abs", FileUris.normalize("file://host/abs"));
    }

    // ---- URI overload ---------------------------------------------------------

    @Test
    void normalizeUri_fileTripleSlashToSingleSlash() {
        URI in = URI.create("file:///abs/path");
        URI out = FileUris.normalize(in);
        assertEquals("file:/abs/path", out.toString());
    }

    @Test
    void normalizeUri_nonFileSchemeReturnsSameInstance() {
        URI in = URI.create("s3://bucket/key");
        assertSame(in, FileUris.normalize(in));
    }

    @Test
    void normalizeUri_fileWithAuthorityReturnsSameInstance() {
        URI in = URI.create("file://host/abs");
        assertSame(in, FileUris.normalize(in));
    }

    @Test
    void normalizeUri_nullPassesThrough() {
        assertNull(FileUris.normalize((URI) null));
    }

    @Test
    void normalizeUri_preservesQueryAndFragment() {
        URI in = URI.create("file:///abs/path?q=1#frag");
        URI out = FileUris.normalize(in);
        assertEquals("file:/abs/path?q=1#frag", out.toString());
    }

    /**
     * The String and URI overloads must agree on the file:/// -> file:/ canonical form
     * for every input -- if one normalizes and the other does not, a caller using the
     * String form to compare to a caller using the URI form will see spurious drift
     * (the exact bug Javadoc claims this helper prevents).
     */
    @Test
    void normalize_stringAndUriOverloadsAgree() {
        String input = "file:///abs/path";
        String fromString = FileUris.normalize(input);
        String fromUri = FileUris.normalize(URI.create(input)).toString();
        assertEquals(fromString, fromUri);
    }

    // ---- Kernel URL conversion ----------------------------------------------

    @Test
    void toKernelUrl_barePathEncodesSpacesAndLiteralPercent() {
        assertEquals(
            "file:/tmp/s%20p%20a%20r%20k%20%252a-x",
            FileUris.toKernelUrl("/tmp/s p a r k %2a-x", PathEncoding.DECODED_PATH));
    }

    @Test
    void toKernelUrl_filePathWithRawPercentKeepsScheme() {
        assertEquals(
            "file:/tmp/spark%25dir%25prefix-x",
            FileUris.toKernelUrl(
                "file:/tmp/spark%dir%prefix-x", PathEncoding.DECODED_PATH));
    }

    @Test
    void toKernelUrl_filePathWithSpaceAndPercentEscapeEncodesBoth() {
        assertEquals(
            "file:/tmp/s%20p%20a%20r%20k%20%252a-x",
            FileUris.toKernelUrl(
                "file:/tmp/s p a r k %2a-x", PathEncoding.DECODED_PATH));
    }

    @Test
    void toKernelUrl_validPercentTripletUsesExplicitEncodingProvenance() {
        String path = "file:/tmp/spark%2a-x";

        assertEquals(
            "file:/tmp/spark%252a-x",
            FileUris.toKernelUrl(path, PathEncoding.DECODED_PATH));
        assertEquals(
            "file:/tmp/spark%2a-x",
            FileUris.toKernelUrl(path, PathEncoding.ENCODED_URL));
    }

    @Test
    void toKernelUrl_encodedFileUrlIsNotDoubleEncoded() {
        assertEquals(
            "file:/tmp/s%20p%20a%20r%20k%20%252a-x",
            FileUris.toKernelUrl(
                "file:///tmp/s%20p%20a%20r%20k%20%252a-x", PathEncoding.ENCODED_URL));
    }

    @Test
    void toKernelUrl_authoritylessNonFileUrlPreservesShape() {
        assertEquals(
            "dbfs:/mnt/spark%25dir%25prefix-x",
            FileUris.toKernelUrl(
                "dbfs:/mnt/spark%dir%prefix-x", PathEncoding.DECODED_PATH));
    }
}
