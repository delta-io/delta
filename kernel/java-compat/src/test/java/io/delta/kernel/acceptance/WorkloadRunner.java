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

/**
 * A Delta implementation under acceptance test, generic over its read-result type {@code T}.
 * Produce-then-validate ({@code execute*} returns a result, validation is separate) so the driver
 * can wrap execution alone for error specs. Read validation is per-runner; snapshot validation is
 * engine-independent, on {@link SnapshotResult#assertMatches}.
 */
public interface WorkloadRunner<T> {

  /** Build the snapshot for a {@code snapshotConstruction} spec and capture it for validation. */
  SnapshotResult executeSnapshot(TestCase<SnapshotSpec> tc);

  /** Execute a {@code read} spec's scan and return its result. */
  T executeRead(TestCase<ReadSpec> tc);

  /** Resolve one active domain metadata entry from the implementation's snapshot API. */
  default DomainMetadataSpec.Success executeDomainMetadata(TestCase<DomainMetadataSpec> tc) {
    throw new UnsupportedOperationException("Domain metadata specs are not supported");
  }

  /** Resolve the latest transaction for one application id from the snapshot API. */
  default TxnSpec.Success executeTransaction(TestCase<TxnSpec> tc) {
    throw new UnsupportedOperationException("Transaction specs are not supported");
  }

  /** Validate a read result produced by {@link #executeRead} against the case's {@code expected_data}. */
  void validateRead(TestCase<ReadSpec> tc, T result);
}
