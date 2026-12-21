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

import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.Paths;
import java.util.regex.Pattern;

/**
 * URI/string normalization helpers for paths crossing the Rust FFI boundary.
 *
 * <p>The Rust kernel's {@code Url} emits {@code file} URIs in RFC 3986 form with an
 * empty authority ({@code file:///abs/path}). Hadoop's {@code Path.toString()} and Java's
 * {@code File.toURI().toString()} both drop the authority entirely ({@code file:/abs/path}).
 * The two forms are semantically equivalent but stringify differently, so consumers that
 * compare the kernel-returned path against a JVM-derived path must normalize first.
 *
 * <p>One shared helper is used for every boundary so the two sides never drift.
 */
public final class FileUris {

    private static final Pattern URI_SCHEME = Pattern.compile("^[A-Za-z][A-Za-z0-9+.-]*:");

    /** Whether a path string is URL-decoded or already URL-encoded. */
    public enum PathEncoding {
        DECODED_PATH,
        ENCODED_URL
    }

    private FileUris() {}

    /**
     * Convert a filesystem path or URL into the string the Rust kernel parses as a URL (used for
     * every path handed across the FFI boundary: table roots, log paths, create-table targets).
     *
     * <p>A decoded path is percent-encoded even when it contains a scheme. The encoding provenance
     * must be explicit because a value such as {@code file:/tmp/spark%2a-x} is ambiguous: in a
     * decoded path, {@code %2a} is literal and must become {@code %252a}; in an encoded URL, it
     * already represents {@code *} and must remain unchanged.
    */
    public static String toKernelUrl(String path, PathEncoding pathEncoding) {
        if (path == null) return null;
        if (pathEncoding == PathEncoding.ENCODED_URL) {
            return normalize(path);
        }
        if (!hasScheme(path)) {
            return normalize(Paths.get(path).toAbsolutePath().toUri().toString());
        }
        return normalize(encodeHierarchicalUrl(path));
    }

    /**
     * Whether {@code path} carries a URI scheme (e.g. {@code file:}, {@code dbfs:}, {@code s3://}).
     * A plain filesystem path -- including one with spaces or a literal {@code %} that makes it an
     * invalid URI -- has none. Uses a scheme check rather than a {@code "://"} substring test so
     * authority-less scheme forms like {@code file:/tmp/x} or {@code dbfs:/mnt/x} are recognized.
     */
    public static boolean hasScheme(String path) {
        return path != null && URI_SCHEME.matcher(path).find();
    }

    private static String encodeHierarchicalUrl(String decoded) {
        int colon = decoded.indexOf(':');
        String scheme = decoded.substring(0, colon);
        String rest = decoded.substring(colon + 1);
        String authority = null;
        String path;
        if (rest.startsWith("//")) {
            int slash = rest.indexOf('/', 2);
            authority = slash < 0 ? rest.substring(2) : rest.substring(2, slash);
            path = slash < 0 ? "" : rest.substring(slash);
        } else {
            path = rest;
        }
        try {
            return new URI(scheme, authority, path, null, null).toString();
        } catch (URISyntaxException e) {
            throw new IllegalArgumentException("Cannot encode URL: " + decoded, e);
        }
    }

    /**
     * Percent-decode a kernel URL into scheme + authority + decoded path + fragment.
     *
     * <p>Uses {@link URI} decoding rather than {@code URLDecoder}, whose form-data semantics
     * turn {@code +} into a space and would corrupt a filesystem URI with a literal {@code +}.
     */
    public static String fromKernelUrl(String url) {
        if (url == null) return null;
        try {
            URI uri = new URI(url);
            StringBuilder decoded = new StringBuilder();
            if (uri.getScheme() != null) {
                decoded.append(uri.getScheme()).append(':');
            }
            if (uri.getAuthority() != null) {
                decoded.append("//").append(uri.getAuthority());
            }
            if (uri.getPath() != null) {
                decoded.append(uri.getPath());
            }
            if (uri.getFragment() != null) {
                decoded.append('#').append(uri.getFragment());
            }
            return decoded.toString();
        } catch (URISyntaxException e) {
            return url;
        }
    }

    /**
     * Normalize {@code file:///abs/path} to {@code file:/abs/path} so the result stringifies
     * the same as {@code new File(...).toURI().toString()}. Non-{@code file:} URIs and URIs
     * with a non-empty authority pass through unchanged.
     *
     * @param url the URL string to normalize; may be {@code null}.
     * @return the normalized string, or {@code null} if the input was {@code null}.
     */
    public static String normalize(String url) {
        if (url == null || !url.startsWith("file:///")) return url;
        return "file:/" + url.substring("file:///".length());
    }

    /**
     * Normalize {@code URI} equivalent of {@link #normalize(String)}: for {@code file:} URIs
     * with an empty or null authority, reconstruct as a no-authority URI (preserving path,
     * query, and fragment). Non-{@code file:} URIs and URIs with a real authority pass
     * through unchanged.
     */
    public static URI normalize(URI uri) {
        if (uri == null || !"file".equals(uri.getScheme())) return uri;
        String authority = uri.getAuthority();
        if (authority != null && !authority.isEmpty()) return uri;
        try {
            return new URI("file", null, uri.getPath(), uri.getQuery(), uri.getFragment());
        } catch (URISyntaxException ignored) {
            return uri;
        }
    }
}
