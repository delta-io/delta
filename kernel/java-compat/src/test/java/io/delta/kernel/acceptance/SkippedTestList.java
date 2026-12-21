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

import java.util.List;
import java.util.Map;

/**
 * Source-level classification of workloads that do not pass cleanly, matched by substring against
 * the spec path. The base holds universal skips; a subclass adds its own via {@link #additionalSkips}
 * and {@link #expectedFailures} (data only -- the matching methods are {@code final}).
 */
public class SkippedTestList {

  /** Universal skips, true for any JVM runner. */
  private static final List<Map.Entry<String, String>> BASE_SKIPS =
      List.of(
          Map.entry("_cdf", "CDF (Change Data Feed) spec type not modeled"),
          Map.entry("cdc_", "CDF (Change Data Feed) spec type not modeled"),
          Map.entry("cdf_", "CDF (Change Data Feed) spec type not modeled"),
          Map.entry("_txn", "Transaction spec type not modeled"),
          Map.entry("_domain_metadata", "Domain metadata spec type not modeled"),
          Map.entry("corrupt", "Corrupt on-disk fixture"),
          Map.entry("cks_corrupted", "Corrupt CRC fixture"));

  /** Subclass hook: additional skips for this implementation's read-path gaps. Default: none. */
  protected List<Map.Entry<String, String>> additionalSkips() {
    return List.of();
  }

  /** Whether workload-name/path skips apply to supported read and snapshot specs. */
  protected boolean pathSkipsEnabled() {
    return true;
  }

  /** Subclass hook: implementation-specific known divergences (expected failures). Default: none. */
  protected List<Map.Entry<String, List<String>>> expectedFailures() {
    return List.of();
  }

  /**
   * Subclass hook: the skip reason derived from the spec itself, or {@code null} to run it.
   * Default: none.
   */
  protected String skipBySpec(Spec spec) {
    return null;
  }

  /**
   * Subclass hook: the {@link #expectedFailures} reasons whose workloads fail while the spec is
   * being deserialized rather than while it runs. Only these may be satisfied by a parse failure;
   * every other expected-failure workload must parse and then fail in the run. Default: none.
   */
  protected List<String> parseTimeFailureReasons() {
    return List.of();
  }

  /** Whether a workload with this expected-failure reason may also succeed. Default: no. */
  protected boolean allowUnexpectedSuccess(String reason) {
    return false;
  }

  /** Whether {@code reason} is one of the {@link #parseTimeFailureReasons}. */
  public final boolean isParseTimeFailure(String reason) {
    return parseTimeFailureReasons().contains(reason);
  }

  /** The skip reason for {@code specPath}, or {@code null} if it should not be skipped. */
  public final String skipReason(String specPath) {
    if (!pathSkipsEnabled()) {
      return null;
    }
    String base = firstMatch(BASE_SKIPS, specPath);
    return base != null ? base : firstMatch(additionalSkips(), specPath);
  }

  /** The expected-failure reason for {@code specPath}, or {@code null} if none applies. */
  public final String expectedFailureReason(String specPath) {
    for (Map.Entry<String, List<String>> group : expectedFailures()) {
      for (String pattern : group.getValue()) {
        if (specPath.contains(pattern)) {
          return group.getKey();
        }
      }
    }
    return null;
  }

  private static String firstMatch(List<Map.Entry<String, String>> entries, String specPath) {
    for (Map.Entry<String, String> e : entries) {
      if (specPath.contains(e.getKey())) {
        return e.getValue();
      }
    }
    return null;
  }
}
