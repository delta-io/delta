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

package io.delta.kernel.acceptance;

import java.io.BufferedInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.nio.file.StandardCopyOption;
import java.util.Comparator;
import java.util.Optional;
import java.util.stream.Stream;
import java.util.zip.GZIPInputStream;
import org.apache.commons.compress.archivers.tar.TarArchiveEntry;
import org.apache.commons.compress.archivers.tar.TarArchiveInputStream;
import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FileSystem;

/**
 * Resolves the extracted-workloads root: an explicit dir ({@code -Dworkload.dir} / {@code
 * WORKLOAD_DIR}), else a tarball ({@code -Dworkload.s3.uri} / {@code WORKLOAD_S3_URI}) fetched via
 * the Hadoop {@link FileSystem} API and extracted into a cache dir, else empty.
 */
public final class WorkloadProvisioner {

  private WorkloadProvisioner() {}

  /** System property / env var naming an already-extracted workloads directory. */
  static final String DIR_PROP = "workload.dir";

  static final String DIR_ENV = "WORKLOAD_DIR";

  /** System property / env var naming a workloads tarball ({@code .tar.gz}) to fetch. */
  static final String S3_URI_PROP = "workload.s3.uri";

  static final String S3_URI_ENV = "WORKLOAD_S3_URI";

  /** Resolve the workloads root (one subdir per case), or empty if no source is configured. */
  public static Optional<Path> resolveWorkloadsRoot() {
    String dir = config(DIR_PROP, DIR_ENV);
    if (dir != null && !dir.isEmpty()) {
      Path p = Paths.get(dir);
      if (!Files.isDirectory(p)) {
        throw new IllegalStateException(DIR_PROP + " does not point at a directory: " + p);
      }
      return Optional.of(p);
    }

    String s3Uri = config(S3_URI_PROP, S3_URI_ENV);
    if (s3Uri != null && !s3Uri.isEmpty()) {
      return Optional.of(fetchAndExtract(s3Uri));
    }

    return Optional.empty();
  }

  private static String config(String prop, String env) {
    String v = System.getProperty(prop);
    if (v != null) {
      return v;
    }
    return System.getenv(env);
  }

  /**
   * Download and extract {@code tarballUri} into a name-keyed cache dir, reusing a prior extraction.
   * Concurrency-safe across shard JVMs: each extracts into its own staging dir and atomically renames
   * {@code workloads/} into place, so a partial extraction is never observable.
   */
  private static Path fetchAndExtract(String tarballUri) {
    String key = tarballUri.replaceAll("[^a-zA-Z0-9._-]", "_");
    Path cacheDir = Paths.get(System.getProperty("user.home"), ".cache", "dat-workloads", key);
    Path workloadsRoot = cacheDir.resolve("workloads");

    if (Files.isDirectory(workloadsRoot)) {
      return workloadsRoot;
    }

    try {
      Files.createDirectories(cacheDir);
      Path staging = Files.createTempDirectory(cacheDir, "staging-");
      Configuration conf = new Configuration();
      org.apache.hadoop.fs.Path src = new org.apache.hadoop.fs.Path(tarballUri);
      FileSystem fs = src.getFileSystem(conf);
      try (InputStream raw = fs.open(src);
          TarArchiveInputStream tar =
              new TarArchiveInputStream(new GZIPInputStream(new BufferedInputStream(raw)))) {
        extractTar(tar, staging);
      }
      Path stagedRoot = staging.resolve("workloads");
      if (!Files.isDirectory(stagedRoot)) {
        throw new IllegalStateException(
            "Extracted tarball did not contain a top-level 'workloads/' directory: " + tarballUri);
      }
      try {
        Files.move(stagedRoot, workloadsRoot, StandardCopyOption.ATOMIC_MOVE);
      } catch (IOException raceLost) {
        // Another shard won the rename; benign as long as its result is present.
        if (!Files.isDirectory(workloadsRoot)) {
          throw raceLost;
        }
      }
      deleteRecursively(staging);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to fetch/extract workloads from " + tarballUri, e);
    }

    return workloadsRoot;
  }

  /** Best-effort recursive delete of a staging directory (leftover after an atomic move). */
  private static void deleteRecursively(Path dir) throws IOException {
    if (!Files.exists(dir)) {
      return;
    }
    try (Stream<Path> walk = Files.walk(dir)) {
      walk.sorted(Comparator.reverseOrder()).forEach(p -> p.toFile().delete());
    }
  }

  private static void extractTar(TarArchiveInputStream tar, Path dest) throws IOException {
    Path destNorm = dest.toAbsolutePath().normalize();
    TarArchiveEntry entry;
    while ((entry = tar.getNextEntry()) != null) {
      Path out = destNorm.resolve(entry.getName()).normalize();
      // Guard against path traversal ("zip slip").
      if (!out.startsWith(destNorm)) {
        throw new IOException("Tar entry escapes destination: " + entry.getName());
      }
      if (entry.isDirectory()) {
        Files.createDirectories(out);
      } else {
        Files.createDirectories(out.getParent());
        try (OutputStream os = Files.newOutputStream(out)) {
          tar.transferTo(os);
        }
      }
    }
  }
}
