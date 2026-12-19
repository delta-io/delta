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

import com.fasterxml.jackson.core.JsonParser;
import com.fasterxml.jackson.core.type.TypeReference;
import com.fasterxml.jackson.databind.DeserializationContext;
import com.fasterxml.jackson.databind.JsonDeserializer;
import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.types.DataTypeJsonSerDe;
import io.delta.kernel.types.StructType;
import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;

/**
 * Jackson deserializers turning a spec's expected {@code protocol} / {@code metadata} JSON into the
 * kernel action types ({@link Protocol}, {@link Metadata}) so validation is a plain {@code equals}.
 */
final class ActionJsonDeserializers {

  private ActionJsonDeserializers() {}

  private static final TypeReference<Set<String>> STRING_SET = new TypeReference<>() {};
  private static final TypeReference<List<String>> STRING_LIST = new TypeReference<>() {};
  private static final TypeReference<Map<String, String>> STRING_MAP = new TypeReference<>() {};

  /** Deserializes a Delta protocol action JSON object into a {@link Protocol}. */
  static final class ProtocolDeserializer extends JsonDeserializer<Protocol> {
    @Override
    public Protocol deserialize(JsonParser p, DeserializationContext ctx) throws IOException {
      ObjectMapper mapper = (ObjectMapper) p.getCodec();
      JsonNode n = mapper.readTree(p);
      return new Protocol(
          n.get("minReaderVersion").asInt(),
          n.get("minWriterVersion").asInt(),
          convert(mapper, n.get("readerFeatures"), STRING_SET, Set.of()),
          convert(mapper, n.get("writerFeatures"), STRING_SET, Set.of()));
    }
  }

  /** Deserializes a Delta metadata action JSON object into a {@link Metadata}. */
  static final class MetadataDeserializer extends JsonDeserializer<Metadata> {
    @Override
    public Metadata deserialize(JsonParser p, DeserializationContext ctx) throws IOException {
      ObjectMapper mapper = (ObjectMapper) p.getCodec();
      JsonNode n = mapper.readTree(p);
      String schemaString = text(n.get("schemaString"));
      StructType schema =
          schemaString == null ? null : DataTypeJsonSerDe.deserializeStructType(schemaString);
      return new Metadata(
          text(n.get("id")),
          Optional.ofNullable(text(n.get("name"))),
          Optional.ofNullable(text(n.get("description"))),
          format(mapper, n.get("format")),
          schemaString,
          schema,
          convert(mapper, n.get("partitionColumns"), STRING_LIST, List.of()),
          n.hasNonNull("createdTime")
              ? Optional.of(n.get("createdTime").asLong())
              : Optional.empty(),
          convert(mapper, n.get("configuration"), STRING_MAP, Map.of()));
    }
  }

  private static Format format(ObjectMapper mapper, JsonNode n) {
    if (n == null || n.isNull()) {
      return new Format();
    }
    String provider = text(n.get("provider"));
    return provider == null
        ? new Format()
        : new Format(provider, convert(mapper, n.get("options"), STRING_MAP, Map.of()));
  }

  private static String text(JsonNode n) {
    return n == null || n.isNull() ? null : n.asText();
  }

  /** Convert a JSON subtree to a typed collection via Jackson, or {@code empty} when absent/null. */
  private static <T> T convert(
      ObjectMapper mapper, JsonNode node, TypeReference<T> type, T empty) {
    return node == null || node.isNull() ? empty : mapper.convertValue(node, type);
  }
}
