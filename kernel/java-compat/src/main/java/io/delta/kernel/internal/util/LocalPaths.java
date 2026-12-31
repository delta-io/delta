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

import java.io.IOException;
import java.net.URI;
import java.net.URISyntaxException;
import java.nio.file.FileAlreadyExistsException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;

/**
 * Local-path helpers for the drop-in CREATE TABLE implementations.
 *
 * <p>The Rust kernel's {@code try_parse_uri} rejects local paths whose directory does not
 * yet exist (see {@code delta-kernel-rs/kernel/src/utils.rs}, TODO: "When we support
 * writes, create a directory if we can"). The JVM Delta Kernel auto-creates the directory
 * in the same situation; this helper mirrors that behavior on the FFI side until the Rust
 * TODO is resolved.
 */
public final class LocalPaths {

    private LocalPaths() {}

    /**
     * Ensure the local-filesystem directory exists for a CREATE TABLE call on a local path.
     * No-op for cloud URIs (s3://, dbfs://, abfss://, gs://) and for any {@link IOException}
     * raised during directory creation -- the Rust kernel performs its own path validation
     * and will surface the canonical error ({@code InvalidTableLocation}, etc.) to callers.
     *
     * <p>Supported path shapes:
     * <ul>
     *   <li>Raw filesystem paths ({@code /tmp/foo}, {@code ./rel}) -- always attempted.
     *   <li>{@code file:} URIs -- attempted after URI->path conversion.
     *   <li>URIs with any other scheme -- skipped; cloud backends don't require pre-existing
     *       directories and their writer paths take a different code path in the Rust kernel.
     * </ul>
     *
     * <p>{@link SecurityException} and other {@link RuntimeException}s propagate so that
     * a restrictive SecurityManager or a programming error does not get silently masked as
     * "Path does not exist" when the real cause is permission-denied.
     */
    public static void createIfMissing(String tablePath) {
        Path localPath;
        try {
            URI uri = new URI(tablePath);
            String scheme = uri.getScheme();
            if (scheme != null && !"file".equalsIgnoreCase(scheme)) {
                return;
            }
            localPath = scheme == null ? Paths.get(tablePath) : Paths.get(uri);
        } catch (URISyntaxException e) {
            // Not a URI; treat as a raw filesystem path.
            localPath = Paths.get(tablePath);
        } catch (IllegalArgumentException e) {
            // Malformed file: URI -- defer to Rust kernel's path validation.
            return;
        }
        try {
            Files.createDirectories(localPath);
        } catch (FileAlreadyExistsException e) {
            // Raced into existence -- fine.
        } catch (IOException e) {
            // Defer to the Rust kernel so the user sees its canonical diagnostic.
            // Narrowed from catch-all so SecurityException and programming errors still
            // surface with their original class.
        }
    }
}
