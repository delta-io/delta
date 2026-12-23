/*
 *  Copyright (2026) The Delta Lake Project Authors.
 *
 *  Licensed under the Apache License, Version 2.0 (the "License");
 *  you may not use this file except in compliance with the License.
 *  You may obtain a copy of the License at
 *
 *  http://www.apache.org/licenses/LICENSE-2.0
 *
 *  Unless required by applicable law or agreed to in writing, software
 *  distributed under the License is distributed on an "AS IS" BASIS,
 *  WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 *  See the License for the specific language governing permissions and
 *  limitations under the License.
 */

package io.delta.flink.sink;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import io.delta.flink.TestHelper;
import io.delta.kernel.data.Row;
import io.delta.kernel.defaults.internal.json.JsonUtils;
import io.delta.kernel.types.*;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.ObjectOutputStream;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.stream.Collectors;
import java.util.stream.IntStream;
import org.junit.jupiter.api.Test;

/** JUnit test suite for DeltaWriterResult serialization and deserialization. */
class DeltaWriterResultTest extends TestHelper {

  @Test
  void testSerializeAndDeserialize() throws IOException {
    StructType schema =
        new StructType().add("id", IntegerType.INTEGER).add("part", StringType.STRING);

    List<Row> actions =
        IntStream.rangeClosed(1, 10)
            .mapToObj(
                value ->
                    dummyAddFileRow(
                        schema,
                        10,
                        Map.of("part", io.delta.kernel.expressions.Literal.ofInt(value))))
            .collect(Collectors.toList());

    DeltaWriterResult origin =
        new DeltaWriterResult(actions, new WriterResultContext(), "file:/table-a/");

    DeltaWriterResult.Serializer serde = new DeltaWriterResult.Serializer();
    DeltaWriterResult deserialized = serde.deserialize(serde.getVersion(), serde.serialize(origin));
    assertEquals(origin.getTargetTableId(), deserialized.getTargetTableId());

    List<String> expectedJson =
        actions.stream().map(JsonUtils::rowToJson).collect(Collectors.toList());
    List<String> actualJson =
        deserialized.getDeltaActions().stream()
            .map(JsonUtils::rowToJson)
            .collect(Collectors.toList());

    assertEquals(expectedJson, actualJson);
  }

  @Test
  void testDeserializeVersionOneState() throws IOException {
    StructType schema = new StructType().add("id", IntegerType.INTEGER);
    Row action = dummyAddFileRow(schema, 1, Map.of());
    try (ByteArrayOutputStream bytes = new ByteArrayOutputStream();
        ObjectOutputStream out = new ObjectOutputStream(bytes)) {
      out.writeObject(new WriterResultContext());
      out.writeInt(1);
      out.writeUTF(JsonUtils.rowToJson(action));
      out.flush();

      DeltaWriterResult recovered =
          new DeltaWriterResult.Serializer().deserialize(1, bytes.toByteArray());
      assertNull(recovered.getTargetTableId());
      assertEquals(
          JsonUtils.rowToJson(action), JsonUtils.rowToJson(recovered.getDeltaActions().get(0)));
    }
  }

  @Test
  void testMergePreservesTargetAndRejectsMixedTargets() {
    StructType schema = new StructType().add("id", IntegerType.INTEGER);
    Row action = dummyAddFileRow(schema, 1, Map.of());
    DeltaWriterResult merged = new DeltaWriterResult();
    DeltaWriterResult first =
        new DeltaWriterResult(
            new ArrayList<>(List.of(action)), new WriterResultContext(), "file:/a/");
    merged.merge(first);
    merged.merge(new DeltaWriterResult());
    merged.merge(first);
    assertEquals("file:/a/", merged.getTargetTableId());
    assertEquals(2, merged.getDeltaActions().size());

    DeltaWriterResult different =
        new DeltaWriterResult(List.of(action), new WriterResultContext(), "file:/b/");
    assertThrows(IllegalStateException.class, () -> merged.merge(different));
    assertEquals(2, merged.getDeltaActions().size());
    DeltaWriterResult unknown = new DeltaWriterResult(List.of(action), new WriterResultContext());
    assertThrows(IllegalStateException.class, () -> merged.merge(unknown));
    assertEquals(2, merged.getDeltaActions().size());
  }
}
