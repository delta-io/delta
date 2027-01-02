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

import com.fasterxml.jackson.databind.ObjectMapper;
import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Optional;

/**
 * A resolved acceptance test case ({@code <case>/specs/<workload>.json}), generic over its spec type
 * {@code S}. {@link #fromSpecPath} returns {@code TestCase<Spec>}; callers {@link #asSpecType} to the
 * concrete variant.
 */
public final class TestCase<S extends Spec> {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Spec filename without extension, e.g. {@code dsReadBooleanFilter_readActive}. */
  public final String workloadName;

  /** Case root directory ({@code <case>/}), the parent of {@code specs/}. */
  public final Path rootDir;

  private final S spec;
  private final Optional<TableInfo> tableInfo;

  private TestCase(String workloadName, Path rootDir, S spec, Optional<TableInfo> tableInfo) {
    this.workloadName = workloadName;
    this.rootDir = rootDir;
    this.spec = spec;
    this.tableInfo = tableInfo;
  }

  /** The parsed workload spec. */
  public S spec() {
    return spec;
  }

  /** A label identifying this case in test output: {@code <table-name>/<workload>}. */
  public String displayName() {
    return label(workloadName, tableInfo);
  }

  /** Display label for a spec path without parsing the spec (used at discovery time). */
  public static String displayName(Path specPath) {
    return label(workloadNameOf(specPath), loadTableInfo(rootDirOf(specPath)));
  }

  private static String label(String workloadName, Optional<TableInfo> tableInfo) {
    String table = tableInfo.map(t -> t.name).filter(n -> n != null && !n.isEmpty()).orElse(null);
    return table == null ? workloadName : table + "/" + workloadName;
  }

  /**
   * Load a test case from a {@code <case>/specs/<workload>.json} path; typed as {@code Spec} until
   * {@link #asSpecType}.
   *
   * @throws UncheckedIOException if the spec cannot be read or parsed
   */
  public static TestCase<Spec> fromSpecPath(Path specPath) {
    Path rootDir = rootDirOf(specPath);
    Spec spec;
    try {
      spec = MAPPER.readValue(specPath.toFile(), Spec.class);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read spec " + specPath, e);
    }
    return new TestCase<>(workloadNameOf(specPath), rootDir, spec, loadTableInfo(rootDir));
  }

  /** Read only the discriminator used to decide whether this harness models the spec type. */
  public static String specType(Path specPath) {
    try {
      return MAPPER.readTree(specPath.toFile()).path("type").asText();
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read spec type from " + specPath, e);
    }
  }

  private static Path rootDirOf(Path specPath) {
    Path specsDir = specPath.getParent();
    if (specsDir == null || specsDir.getParent() == null) {
      throw new IllegalArgumentException(
          "Invalid spec path (expected <case>/specs/<workload>.json): " + specPath);
    }
    return specsDir.getParent();
  }

  private static String workloadNameOf(Path specPath) {
    String fileName = specPath.getFileName().toString();
    int dot = fileName.lastIndexOf('.');
    return dot >= 0 ? fileName.substring(0, dot) : fileName;
  }

  private static Optional<TableInfo> loadTableInfo(Path rootDir) {
    Path tableInfoPath = rootDir.resolve("table_info.json");
    if (!Files.exists(tableInfoPath)) {
      return Optional.empty();
    }
    try {
      return Optional.of(MAPPER.readValue(tableInfoPath.toFile(), TableInfo.class));
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to read table_info " + tableInfoPath, e);
    }
  }

  /**
   * Re-type to a known spec subtype after a runtime check. The cast is safe: {@code spec} is verified
   * to be a {@code U} and the other fields are spec-independent.
   */
  @SuppressWarnings("unchecked")
  public <U extends Spec> TestCase<U> asSpecType(Class<U> type) {
    if (!type.isInstance(spec)) {
      throw new IllegalStateException("spec is " + spec.getClass() + ", not " + type);
    }
    return (TestCase<U>) this;
  }

  /** Table root passed to the kernel: {@code table_info.tablePath} if set, else {@code <case>/delta}. */
  public String tableRoot() {
    return tableInfo
        .map(t -> t.tablePath)
        .filter(p -> p != null && !p.isEmpty())
        .orElseGet(() -> rootDir.resolve("delta").toString());
  }

  /** The expected-results directory for this workload: {@code <case>/expected/<workload>}. */
  public Path expectedDir() {
    return rootDir.resolve("expected").resolve(workloadName);
  }
}
