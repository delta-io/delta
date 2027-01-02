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

/** A {@code "domain_metadata"} workload resolved from an implementation's snapshot API. */
@JsonIgnoreProperties(ignoreUnknown = true)
public record DomainMetadataSpec(
    Long version, String timestamp, Success expected, Spec.ExpectedError error)
    implements Spec {

  /** Expected active domain metadata entry. */
  @JsonIgnoreProperties(ignoreUnknown = true)
  public record Success(String domain, String configuration, boolean removed) {}
}
