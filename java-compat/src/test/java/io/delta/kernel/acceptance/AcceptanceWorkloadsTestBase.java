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

import static org.junit.jupiter.api.Assumptions.abort;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.stream.Stream;
import org.junit.jupiter.api.DynamicTest;
import org.junit.jupiter.api.TestFactory;

/**
 * Implementation-agnostic acceptance-workloads driver. Runs every {@code specs/*.json} under the
 * resolved workloads root as a JUnit {@link DynamicTest} through the subclass's {@link WorkloadRunner};
 * each spec is skipped, expected to fail, or expected to pass (per {@link #skipList()}).
 */
public abstract class AcceptanceWorkloadsTestBase {

  /** The implementation under test; the read-result type stays confined to {@link WorkloadRunner}. */
  protected abstract WorkloadRunner<?> runner();

  protected abstract SkippedTestList skipList();

  @TestFactory
  Stream<DynamicTest> acceptanceWorkloads() {
    var maybeRoot = WorkloadProvisioner.resolveWorkloadsRoot();
    if (maybeRoot.isEmpty()) {
      return Stream.of(
          DynamicTest.dynamicTest(
              "no-workloads-configured",
              () ->
                  abort(
                      "No workloads configured. Set -D"
                          + WorkloadProvisioner.DIR_PROP
                          + "=<dir> (or "
                          + WorkloadProvisioner.DIR_ENV
                          + "), or -D"
                          + WorkloadProvisioner.S3_URI_PROP
                          + "=<tarball-uri>.")));
    }

    Path root = maybeRoot.get();
    return shardOf(findSpecs(root)).stream()
        .map(
            specPath ->
                DynamicTest.dynamicTest(
                    TestCase.displayName(specPath), () -> runSpec(specPath)));
  }

  private void runSpec(Path specPath) {
    String normalized = specPath.toString().replace('\\', '/');
    SkippedTestList skips = skipList();

    String expectedFailure = skips.expectedFailureReason(normalized);
    String skipReason = expectedFailure == null ? skips.skipReason(normalized) : null;
    if (skipReason != null) {
      abort("Skipped: " + skipReason);
    }

    // Parse after the skip check: unsupported spec types (e.g. CDF) are skipped by path first.
    // A parse failure satisfies an expected failure only for reasons declared as parse-time;
    // otherwise it propagates, so an unrelated parse regression is reported rather than swallowed.
    TestCase<Spec> tc;
    try {
      String specType = TestCase.specType(specPath);
      if (!isSupportedSpecType(specType)) {
        abort("Skipped: spec type not modeled: " + specType);
      }
      tc = TestCase.fromSpecPath(specPath);
    } catch (UncheckedIOException e) {
      if (expectedFailure != null && skips.isParseTimeFailure(expectedFailure)) {
        System.out.println(
            "Skipping expected parse-time failure for " + normalized + ": " + expectedFailure);
        return; // expected to fail, and it did -- while parsing the spec
      }
      throw e;
    }

    // Spec-derived skips need the parsed spec, so they are checked here rather than above.
    if (expectedFailure == null) {
      String specSkip = skips.skipBySpec(tc.spec());
      if (specSkip != null) {
        abort("Skipped: " + specSkip);
      }
    }

    Throwable failure = execute(tc);

    if (expectedFailure != null) {
      if (failure == null) {
        if (skips.allowUnexpectedSuccess(expectedFailure)) {
          return;
        }
        throw new AssertionError(
            "Workload '"
                + tc.displayName()
                + "' was expected to fail ("
                + expectedFailure
                + ") but succeeded. Remove it from the skip list's expectedFailures().");
      }
      return; // expected to fail, and it did
    }

    if (failure != null) {
      throw new AssertionError("Workload '" + tc.displayName() + "' failed", failure);
    }
  }

  protected boolean isSupportedSpecType(String specType) {
    return specType.equals("read")
        || specType.equals("snapshotConstruction")
        || specType.equals("snapshot")
        || specType.equals("snapshot_construction");
  }

  /** Execute + validate a case; returns the failure (if any) rather than throwing. */
  private Throwable execute(TestCase<Spec> tc) {
    try {
      if (tc.spec() instanceof SnapshotSpec snap) {
        runSnapshot(tc.asSpecType(SnapshotSpec.class), snap);
      } else if (tc.spec() instanceof ReadSpec read) {
        runRead(tc.asSpecType(ReadSpec.class), read);
      } else if (tc.spec() instanceof DomainMetadataSpec domainMetadata) {
        runDomainMetadata(tc.asSpecType(DomainMetadataSpec.class), domainMetadata);
      } else if (tc.spec() instanceof TxnSpec txn) {
        runTransaction(tc.asSpecType(TxnSpec.class), txn);
      } else {
        throw new IllegalStateException("Unknown spec type: " + tc.spec().getClass());
      }
      return null;
    } catch (Throwable t) {
      return t;
    }
  }

  private void runSnapshot(TestCase<SnapshotSpec> tc, SnapshotSpec spec) {
    if (spec.error() != null) {
      assertThrows(() -> runner().executeSnapshot(tc), spec.error());
      return;
    }
    runner().executeSnapshot(tc).assertMatches(spec);
  }

  private void runRead(TestCase<ReadSpec> tc, ReadSpec spec) {
    runRead(runner(), tc, spec);
  }

  private void runDomainMetadata(
      TestCase<DomainMetadataSpec> tc, DomainMetadataSpec spec) {
    if (spec.error() != null) {
      assertThrows(() -> runner().executeDomainMetadata(tc), spec.error());
      return;
    }
    DomainMetadataSpec.Success actual = runner().executeDomainMetadata(tc);
    if (!spec.expected().equals(actual)) {
      throw new AssertionError(
          "Domain metadata mismatch: expected " + spec.expected() + ", got " + actual);
    }
  }

  private void runTransaction(TestCase<TxnSpec> tc, TxnSpec spec) {
    if (spec.error() != null) {
      assertThrows(() -> runner().executeTransaction(tc), spec.error());
      return;
    }
    TxnSpec.Success actual = runner().executeTransaction(tc);
    TxnSpec.Success expected = spec.expected();
    // TODO: Validate lastUpdated once Kernel exposes it through the snapshot API.
    if (!expected.appId().equals(actual.appId())
        || expected.txnVersion() != actual.txnVersion()) {
      throw new AssertionError(
          "Transaction mismatch: expected " + expected + ", got " + actual);
    }
  }

  // T captures the runner's read-result type so executeRead's output threads into validateRead.
  private static <T> void runRead(WorkloadRunner<T> runner, TestCase<ReadSpec> tc, ReadSpec spec) {
    if (spec.error() != null) {
      assertThrows(() -> runner.executeRead(tc), spec.error());
      return;
    }
    runner.validateRead(tc, runner.executeRead(tc));
  }

  /** Assert that {@code action} throws; for an error spec any thrown exception satisfies it. */
  private static void assertThrows(Runnable action, Spec.ExpectedError error) {
    try {
      action.run();
    } catch (Throwable t) {
      return; // expected
    }
    throw new AssertionError(
        "Expected error '" + (error == null ? "?" : error.errorCode()) + "' but execution succeeded");
  }

  // ----------------------------------------------------------------------
  // Spec discovery + sharding
  // ----------------------------------------------------------------------

  /**
   * This shard's specs. Round-robins whole cases: keeps a case's specs together (snapshot cache
   * stays hot) while spreading heavy cases so no shard becomes the straggler.
   */
  private static List<Path> shardOf(List<Path> specPaths) {
    int total = Integer.getInteger("workload.shard.total", 1);
    int index = Integer.getInteger("workload.shard.index", 0);
    // specPaths is sorted, so a case's specs are contiguous; group them, then round-robin the groups.
    Map<Path, List<Path>> byCase = new LinkedHashMap<>();
    for (Path specPath : specPaths) {
      byCase.computeIfAbsent(specPath.getParent().getParent(), k -> new ArrayList<>()).add(specPath);
    }
    List<Path> mine = new ArrayList<>();
    int caseIndex = 0;
    for (List<Path> caseSpecs : byCase.values()) {
      if (caseIndex++ % total == index) {
        mine.addAll(caseSpecs);
      }
    }
    return mine;
  }

  /** Recursively find every {@code specs/*.json} file under {@code root}, in deterministic order. */
  private static List<Path> findSpecs(Path root) {
    List<Path> out = new ArrayList<>();
    try (Stream<Path> walk = Files.walk(root)) {
      walk.filter(Files::isRegularFile)
          .filter(p -> p.getFileName().toString().endsWith(".json"))
          .filter(
              p -> {
                Path parent = p.getParent();
                return parent != null && parent.getFileName().toString().equals("specs");
              })
          .sorted()
          .forEach(out::add);
    } catch (IOException e) {
      throw new UncheckedIOException("Failed to walk workloads root " + root, e);
    }
    return out;
  }
}
