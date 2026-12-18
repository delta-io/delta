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

import com.fasterxml.jackson.annotation.JsonIgnoreProperties;
import com.fasterxml.jackson.annotation.JsonSubTypes;
import com.fasterxml.jackson.annotation.JsonTypeInfo;

/**
 * A workload specification loaded from a {@code specs/<workload>.json} file. The {@code type} field
 * selects the variant: a {@link ReadSpec} ({@code "read"}) or a {@link SnapshotSpec}
 * ({@code "snapshotConstruction"}). Both variants may carry a time-travel {@code version}.
 */
@JsonTypeInfo(use = JsonTypeInfo.Id.NAME, property = "type")
@JsonSubTypes({
  @JsonSubTypes.Type(value = ReadSpec.class, name = "read"),
  @JsonSubTypes.Type(value = DomainMetadataSpec.class, name = "domain_metadata"),
  @JsonSubTypes.Type(value = TxnSpec.class, name = "txn"),
  @JsonSubTypes.Type(
      value = SnapshotSpec.class,
      names = {"snapshotConstruction", "snapshot", "snapshot_construction"})
})
public sealed interface Spec permits DomainMetadataSpec, ReadSpec, SnapshotSpec, TxnSpec {

  /** Time-travel target version, or {@code null} for the latest snapshot. */
  Long version();

  /** Time-travel target timestamp, or {@code null}. */
  String timestamp();

  /** An expected-error outcome shared by both variants. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  record ExpectedError(String errorCode, String errorMessage) {}
}
