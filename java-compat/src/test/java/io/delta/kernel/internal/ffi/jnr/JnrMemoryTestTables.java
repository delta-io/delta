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

package io.delta.kernel.internal.ffi.jnr;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;

import java.io.BufferedWriter;
import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;

/** Log-only fixtures: no Parquet reads are needed to exercise metadata batch ownership. */
final class JnrMemoryTestTables {
    private JnrMemoryTestTables() {}

    static String writeMultiBatchTable(Path root) throws IOException {
        ObjectMapper mapper = new ObjectMapper();
        Path log = Files.createDirectories(root.resolve("_delta_log"));
        ObjectNode protocol = mapper.createObjectNode();
        protocol.putObject("protocol").put("minReaderVersion", 1).put("minWriterVersion", 2);
        ObjectNode schema = mapper.createObjectNode();
        schema.put("type", "struct").putArray("fields").addObject()
            .put("name", "id").put("type", "long").put("nullable", true).putObject("metadata");
        ObjectNode metadata = mapper.createObjectNode();
        ObjectNode fields = metadata.putObject("metaData");
        fields.put("id", "memory-test").put("schemaString", mapper.writeValueAsString(schema));
        fields.putObject("format").put("provider", "parquet").putObject("options");
        fields.putArray("partitionColumns");
        fields.putObject("configuration");
        try (BufferedWriter out = Files.newBufferedWriter(
                log.resolve("00000000000000000000.json"))) {
            out.write(mapper.writeValueAsString(protocol));
            out.newLine();
            out.write(mapper.writeValueAsString(metadata));
            out.newLine();
            for (int i = 0; i < 50_000; i++) {
                ObjectNode action = mapper.createObjectNode();
                ObjectNode add = action.putObject("add");
                add.put("path", "part-" + i + ".parquet").put("size", 10)
                    .put("modificationTime", 1).put("dataChange", true);
                add.putObject("partitionValues");
                out.write(mapper.writeValueAsString(action));
                out.newLine();
            }
        }
        Files.writeString(log.resolve("00000000000000000001.json"),
            "{\"commitInfo\":{\"timestamp\":2,\"operation\":\"WRITE\"}}\n");
        return root.toString();
    }
}
