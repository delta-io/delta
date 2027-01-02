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

package io.delta.kernel.util;

import io.delta.unified_kernel.SnapshotHint;

import java.io.IOException;
import java.net.URI;
import java.util.ArrayList;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.fasterxml.jackson.databind.node.ObjectNode;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.StringJoiner;
import static org.junit.jupiter.api.Assertions.assertEquals;

/** Table fixtures shared by public API and implementation tests. */
public final class SnapshotTestUtils {
    private SnapshotTestUtils() {}

    /** Enables domain reads in the log and CRC fixtures. */
    public static void enableClusteringAndDomainMetadata(String root) throws IOException {
        try (var logs = Files.list(Path.of(URI.create(root)).resolve("_delta_log"))) {
            for (Path log : logs.toList()) {
                Files.writeString(log,
                    Files.readString(log).replace(
                        "\"minReaderVersion\":1,\"minWriterVersion\":2",
                        "\"minReaderVersion\":3,\"minWriterVersion\":7,"
                            + "\"readerFeatures\":[],"
                            + "\"writerFeatures\":[\"clustering\",\"domainMetadata\"]"));
            }
        }
    }

    /** Checks exported fields without requiring a retained transport object. */
    public static void assertHintFieldsEqual(SnapshotHint expected, SnapshotHint actual) {
        assertEquals(expected.getVersion(), actual.getVersion());
        assertEquals(expected.getFreshness(), actual.getFreshness());
        assertEquals(expected.getLogFiles(), actual.getLogFiles());
        assertEquals(expected.getProtocol(), actual.getProtocol());
        assertEquals(expected.getMetadata(), actual.getMetadata());
        assertEquals(expected.getLastCheckpoint(), actual.getLastCheckpoint());
        assertEquals(expected.getCrc(), actual.getCrc());
        assertEquals(expected.getPublicationWatermark(), actual.getPublicationWatermark());
        assertEquals(expected.getCheckpointType(), actual.getCheckpointType());
    }

    /** Creates a two-version table with complete CRC file statistics. */
    public static String createTwoVersionTable(Path tempDir) throws IOException {
        Path logDir = Files.createDirectories(tempDir.resolve("table/_delta_log"));
        String schema = "{\"type\":\"struct\",\"fields\":["
            + "{\"name\":\"letter\",\"type\":\"string\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"number\",\"type\":\"long\",\"nullable\":true,\"metadata\":{}},"
            + "{\"name\":\"a_float\",\"type\":\"double\",\"nullable\":true,\"metadata\":{}}]}";
        String metadataFields = "\"id\":\"unified-kernel-test\","
            + "\"format\":{\"provider\":\"parquet\",\"options\":{}},"
            + "\"schemaString\":" + jsonString(schema) + ",\"partitionColumns\":[],"
            + "\"configuration\":{}";
        String metadata = "{\"metaData\":{" + metadataFields + "}}";
        String protocolFields = "\"minReaderVersion\":1,\"minWriterVersion\":2";
        String protocol = "{\"protocol\":{" + protocolFields + "}}";
        String add0Fields = "\"path\":\"part-0.parquet\",\"partitionValues\":{},"
            + "\"size\":1,\"modificationTime\":1,\"dataChange\":true";
        String add1Fields = "\"path\":\"part-1.parquet\",\"partitionValues\":{},"
            + "\"size\":1,\"modificationTime\":2,\"dataChange\":true";
        String add0 = "{\"add\":{" + add0Fields + "}}";
        String add1 = "{\"add\":{" + add1Fields + "}}";
        Files.writeString(logDir.resolve("00000000000000000000.json"),
            String.join("\n", metadata, protocol, add0) + "\n", StandardCharsets.UTF_8);
        Files.writeString(logDir.resolve("00000000000000000001.json"),
            add1 + "\n", StandardCharsets.UTF_8);
        Files.writeString(logDir.resolve("00000000000000000001.crc"),
            "{\"tableSizeBytes\":2,\"numFiles\":2,\"numMetadata\":1,\"numProtocol\":1,"
                + "\"metadata\":{" + metadataFields + "},"
                + "\"protocol\":{" + protocolFields + "},"
                + "\"allFiles\":[{" + add0Fields + "},{" + add1Fields + "}]}",
            StandardCharsets.UTF_8);
        return tempDir.resolve("table").toUri().toString();
    }

    /**
     * Creates commits 0 (protocol, metadata, add), 1 ({@code bulkAdds} adds and a remove), and
     * 2 (add). Commit 1 lists its adds before the remove so batch boundaries fall inside it.
     */
    public static String createThreeVersionTable(Path table, int bulkAdds) throws IOException {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        String schema = "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\","
            + "\"type\":\"long\",\"nullable\":true,\"metadata\":{}}]}";
        String protocol = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}";
        String metadata = "{\"metaData\":{\"id\":" + jsonString(table.getFileName().toString())
            + ",\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":"
            + jsonString(schema) + ",\"partitionColumns\":[],\"configuration\":{}}}";
        List<String> commit1 = new ArrayList<>();
        for (int i = 0; i < bulkAdds; i++) {
            commit1.add(addAction(String.format("v1-%05d.parquet", i)));
        }
        commit1.add("{\"remove\":{\"path\":\"v0.parquet\",\"deletionTimestamp\":2,"
            + "\"dataChange\":true}}");
        Files.writeString(log.resolve("00000000000000000000.json"),
            String.join("\n", protocol, metadata, addAction("v0.parquet")) + "\n",
            StandardCharsets.UTF_8);
        Files.writeString(log.resolve("00000000000000000001.json"),
            String.join("\n", commit1) + "\n", StandardCharsets.UTF_8);
        Files.writeString(log.resolve("00000000000000000002.json"),
            addAction("v2.parquet") + "\n", StandardCharsets.UTF_8);
        return table.toUri().toString();
    }

    /** Returns a newline-free JSON add action for {@code path}. */
    public static String addAction(String path) {
        return "{\"add\":{\"path\":" + jsonString(path) + ",\"partitionValues\":{},\"size\":1,"
            + "\"modificationTime\":1,\"dataChange\":true}}";
    }

    /** Creates a table with one JSON commit and one file carrying the supplied statistics. */
    static String createSingleCommitTable(Path tempDir, String schemaJson,
            Map<String, String> configuration, String statsJson) throws IOException {
        Path logDir = Files.createDirectories(tempDir.resolve("table/_delta_log"));
        StringJoiner properties = new StringJoiner(",");
        for (Map.Entry<String, String> entry : configuration.entrySet()) {
            properties.add(jsonString(entry.getKey()) + ":" + jsonString(entry.getValue()));
        }
        String metadata = "{\"metaData\":{\"id\":\"unified-kernel-test\","
            + "\"format\":{\"provider\":\"parquet\",\"options\":{}},\"schemaString\":"
            + jsonString(schemaJson) + ",\"partitionColumns\":[],\"configuration\":{"
            + properties + "}}}";
        String protocol = "{\"protocol\":{\"minReaderVersion\":1,\"minWriterVersion\":2}}";
        String add = "{\"add\":{\"path\":\"part.parquet\",\"partitionValues\":{},\"size\":1,"
            + "\"modificationTime\":1,\"dataChange\":true,\"stats\":"
            + jsonString(statsJson) + "}}";
        Files.writeString(logDir.resolve("00000000000000000000.json"),
            String.join("\n", protocol, metadata, add) + "\n", StandardCharsets.UTF_8);
        return tempDir.resolve("table").toUri().toString();
    }

    /** Enables ICT without a current CRC so timestamp reads must inspect the commit. */
    public static void enableInCommitTimestamps(String table) throws IOException {
        Path log = Path.of(URI.create(table)).resolve("_delta_log");
        Path initial = log.resolve("00000000000000000000.json");
        ObjectMapper json = new ObjectMapper();
        var actions = new ArrayList<String>();
        for (String line : Files.readAllLines(initial)) {
            ObjectNode action = (ObjectNode) json.readTree(line);
            if (action.has("protocol")) {
                ObjectNode protocol = (ObjectNode) action.get("protocol");
                protocol.put("minWriterVersion", 7);
                protocol.withArray("writerFeatures").add("inCommitTimestamp");
            }
            if (action.has("metaData")) {
                ((ObjectNode) action.get("metaData").get("configuration"))
                    .put("delta.enableInCommitTimestamps", "true");
            }
            actions.add(action.toString());
        }
        Files.write(initial, actions);
        Path latest = log.resolve("00000000000000000001.json");
        Files.writeString(latest, "{\"commitInfo\":{\"inCommitTimestamp\":12345}}\n"
            + Files.readString(latest));
        Files.deleteIfExists(log.resolve("00000000000000000001.crc"));
    }

    private static String jsonString(String value) {
        return "\"" + value.replace("\\", "\\\\").replace("\"", "\\\"") + "\"";
    }
}
