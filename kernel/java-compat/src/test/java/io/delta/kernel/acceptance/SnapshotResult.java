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

import com.fasterxml.jackson.core.JsonProcessingException;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;

/**
 * Snapshot protocol + metadata captured for validation, held as engine-neutral primitives so a
 * runner on any kernel classpath (shaded native or unshaded) can produce it without exposing a
 * kernel action type across the boundary. {@link #assertMatches} compares field-by-field against the
 * spec's expected {@code Protocol}/{@code Metadata}, which are read here only through their getters.
 */
public record SnapshotResult(
    int minReaderVersion,
    int minWriterVersion,
    Set<String> readerFeatures,
    Set<String> writerFeatures,
    String tableId,
    Optional<String> name,
    Optional<String> description,
    String formatProvider,
    Map<String, String> formatOptions,
    String schemaString,
    Set<String> partitionColumns,
    Map<String, String> configuration,
    Optional<Long> createdTime) {

  private static final ObjectMapper MAPPER = new ObjectMapper();

  /** Assert this snapshot's protocol and metadata match the spec's expected values. */
  public void assertMatches(SnapshotSpec spec) {
    var protocol = spec.expected().protocol();
    var metadata = spec.expected().metadata();
    check("protocol.minReaderVersion", protocol.getMinReaderVersion(), minReaderVersion);
    check("protocol.minWriterVersion", protocol.getMinWriterVersion(), minWriterVersion);
    check("protocol.readerFeatures", orEmpty(protocol.getReaderFeatures()), orEmpty(readerFeatures));
    check("protocol.writerFeatures", orEmpty(protocol.getWriterFeatures()), orEmpty(writerFeatures));
    check("metadata.id", metadata.getId(), tableId);
    check("metadata.name", metadata.getName(), name);
    check("metadata.description", metadata.getDescription(), description);
    check("metadata.format.provider", metadata.getFormat().getProvider(), formatProvider);
    check("metadata.format.options", metadata.getFormat().getOptions(), formatOptions);
    checkSchema(metadata.getSchemaString(), schemaString);
    check("metadata.partitionColumns", metadata.getPartitionColNames(), partitionColumns);
    check("metadata.configuration", metadata.getConfiguration(), configuration);
    check("metadata.createdTime", metadata.getCreatedTime(), createdTime);
  }

  /** Empty set for a null feature set, so an absent list and an empty list compare equal. */
  private static Set<String> orEmpty(Set<String> features) {
    return features == null ? Set.of() : features;
  }

  private static void check(String field, Object expected, Object actual) {
    if (!Objects.equals(expected, actual)) {
      throw new AssertionError(
          field + " mismatch:\nExpected: " + expected + "\nActual:   " + actual);
    }
  }

  /**
   * Compare two schema JSON strings structurally: field-metadata key order is ignored (JSON object
   * equality), field order is significant (JSON array equality).
   */
  private static void checkSchema(String expected, String actual) {
    try {
      if (!MAPPER.readTree(expected).equals(MAPPER.readTree(actual))) {
        throw new AssertionError(
            "metadata.schemaString mismatch:\nExpected: " + expected + "\nActual:   " + actual);
      }
    } catch (JsonProcessingException e) {
      throw new AssertionError("metadata.schemaString could not be parsed as JSON", e);
    }
  }
}
