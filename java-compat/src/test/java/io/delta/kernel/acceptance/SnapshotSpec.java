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
import com.fasterxml.jackson.databind.annotation.JsonDeserialize;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;

/**
 * A {@code "snapshotConstruction"} workload: build a snapshot (optionally at a version) and verify
 * its protocol and metadata match {@link #expected}. Exactly one of {@link #expected} or
 * {@link #error} is populated. Expected protocol/metadata deserialize into the kernel action types
 * ({@link Protocol}, {@link Metadata}) via {@link ActionJsonDeserializers} for a plain {@code equals}.
 */
@JsonIgnoreProperties(ignoreUnknown = true)
public record SnapshotSpec(Long version, String timestamp, Success expected, Spec.ExpectedError error)
    implements Spec {

  /** Expected protocol + metadata after building the snapshot. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Success(
      @JsonDeserialize(using = ActionJsonDeserializers.ProtocolDeserializer.class) Protocol protocol,
      @JsonDeserialize(using = ActionJsonDeserializers.MetadataDeserializer.class)
          Metadata metadata) {}
}
