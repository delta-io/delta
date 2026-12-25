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

package io.delta.kernel.internal.fs;

import org.junit.jupiter.api.Test;

import java.net.URI;
import java.net.URISyntaxException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.kernel.util.BackendParameterized;

/**
 * Java port of the Java kernel reference suite {@code io.delta.kernel.internal.fs.PathSuite}
 * (Scala), pinning the standalone {@link Path} to exactly match the reference: URI parsing,
 * normalization, getName/getParent, toUri, equality/comparison, and null/empty rejection.
 */
@BackendParameterized
public class PathParityTest {

    @Test
    void constructionFromString() {
        assertEquals("/user/data", new Path("/user/data").toString());
        assertEquals("file:/user/data", new Path("file:/user/data").toString());
        assertEquals(
            "hdfs://localhost:9000/user/data",
            new Path("hdfs://localhost:9000/user/data").toString());
        assertEquals("relative/path", new Path("relative/path").toString());

        IllegalArgumentException empty =
            assertThrows(IllegalArgumentException.class, () -> new Path(""));
        assertTrue(empty.getMessage().contains("empty string"));

        IllegalArgumentException nul =
            assertThrows(IllegalArgumentException.class, () -> new Path((String) null));
        assertTrue(nul.getMessage().contains("null string"));
    }

    @Test
    void constructionFromParentAndChild() {
        assertEquals("/user/data", new Path("/user", "data").toString());
        assertEquals("/user/data", new Path(new Path("/user"), "data").toString());
        assertEquals("/user/data", new Path("/user", new Path("data")).toString());
        assertEquals("/user/data", new Path(new Path("/user"), new Path("data")).toString());
        assertEquals("/user/data", new Path("/user/", "data").toString());
        assertEquals("/data", new Path("/", "data").toString());
        assertEquals("file:/user/data", new Path("file:/user", "data").toString());
    }

    @Test
    void constructionFromUri() throws URISyntaxException {
        assertEquals("file:/user/data", new Path(new URI("file:/user/data")).toString());
        assertEquals(
            "hdfs://localhost:9000/user/data",
            new Path(new URI("hdfs", "localhost:9000", "/user/data", null, null)).toString());
    }

    @Test
    void constructionFromSchemeAuthorityPath() {
        assertEquals("file:/user/data", new Path("file", null, "/user/data").toString());
        assertEquals(
            "hdfs://localhost:9000/user/data",
            new Path("hdfs", "localhost:9000", "/user/data").toString());
        assertEquals("/user/data", new Path(null, null, "/user/data").toString());
    }

    @Test
    void normalization() {
        assertEquals("/user/data/file", new Path("/user//data///file").toString());
        assertEquals("/user/data", new Path("/user/data/").toString());
        assertEquals("/user/data", new Path("/user/data//").toString());
        assertEquals("/", new Path("/").toString());
    }

    @Test
    void getName() {
        assertEquals("file.txt", new Path("/user/data/file.txt").getName());
        assertEquals("data", new Path("/user/data/").getName());
        assertEquals("", new Path("/").getName());
        assertEquals("file.txt", new Path("file.txt").getName());
    }

    @Test
    void getParent() {
        assertEquals("/user/data", new Path("/user/data/file.txt").getParent().toString());
        assertEquals("/user", new Path("/user/data").getParent().toString());
        assertEquals("/", new Path("/user").getParent().toString());
        assertNull(new Path("/").getParent());
        assertEquals("", new Path("file.txt").getParent().toString());
        assertEquals("dir", new Path("dir/file.txt").getParent().toString());
    }

    @Test
    void isAbsoluteAndIsUriPathAbsolute() {
        Path abs = new Path("/user/data");
        assertTrue(abs.isAbsolute());
        assertTrue(abs.isUriPathAbsolute());

        Path rel = new Path("user/data");
        assertFalse(rel.isAbsolute());
        assertFalse(rel.isUriPathAbsolute());
    }

    @Test
    void isRoot() {
        assertTrue(new Path("/").isRoot());
        assertFalse(new Path("/user").isRoot());
        assertTrue(new Path("file:/").isRoot());
        assertFalse(new Path("file:/user").isRoot());
    }

    @Test
    void toUri() {
        URI uri1 = new Path("/user/data").toUri();
        assertNull(uri1.getScheme());
        assertNull(uri1.getAuthority());
        assertEquals("/user/data", uri1.getPath());

        URI uri2 = new Path("file:/user/data").toUri();
        assertEquals("file", uri2.getScheme());
        assertNull(uri2.getAuthority());
        assertEquals("/user/data", uri2.getPath());

        URI uri3 = new Path("hdfs://localhost:9000/user/data").toUri();
        assertEquals("hdfs", uri3.getScheme());
        assertEquals("localhost:9000", uri3.getAuthority());
        assertEquals("/user/data", uri3.getPath());
    }

    @Test
    void equalityAndComparison() {
        Path path1 = new Path("/user/data");
        Path path2 = new Path("/user/data");
        Path path3 = new Path("/user/other");

        assertEquals(path1, path2);
        assertFalse(path1.equals(path3));
        assertEquals(path1.hashCode(), path2.hashCode());
        assertEquals(0, path1.compareTo(path2));
        assertTrue(path1.compareTo(path3) < 0);
        assertTrue(path3.compareTo(path1) > 0);
    }

    @Test
    void getNameStaticMethod() {
        assertEquals("file.txt", Path.getName("/user/data/file.txt"));
        assertEquals("file.txt", Path.getName("file.txt"));
        assertEquals("", Path.getName("/"));
    }
}
