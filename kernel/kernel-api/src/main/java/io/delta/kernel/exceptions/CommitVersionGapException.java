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
package io.delta.kernel.exceptions;

import io.delta.kernel.annotation.Evolving;

/**
 * Thrown when a commit-file iterator observes a later commit in place of the expected version.
 *
 * @since 4.6.0
 */
@Evolving
public class CommitVersionGapException extends InvalidTableException {
  private final long expectedVersion;
  private final long observedVersion;

  public CommitVersionGapException(String tablePath, long expectedVersion, long observedVersion) {
    super(
        tablePath,
        String.format(
            "versions are not contiguous: Table version %d is missing or unavailable for this log "
                + "operation. Next available version is %d.",
            expectedVersion, observedVersion));
    this.expectedVersion = expectedVersion;
    this.observedVersion = observedVersion;
  }

  /** Returns the first expected commit version that was missing. */
  public long getExpectedVersion() {
    return expectedVersion;
  }

  /** Returns the later commit version that proved the gap, possibly beyond the requested end. */
  public long getObservedVersion() {
    return observedVersion;
  }
}
