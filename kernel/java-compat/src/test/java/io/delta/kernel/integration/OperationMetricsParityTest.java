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

package io.delta.kernel.integration;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.BackendTestSupport;
import io.delta.kernel.Operation;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.util.HashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/** Verifies operation metrics support on JNR and rejection on the JVM backend. */
@BackendParameterized
class OperationMetricsParityTest {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final StructType SCHEMA = new StructType().add("id", LongType.LONG, true);

    @ParameterizedTest
    @CsvSource({"false,false", "false,true", "true,false", "true,true"})
    void operationMetricsAreCopiedAndReplaced(
            boolean update, boolean clear, @TempDir Path directory) throws Exception {
        String path = directory.toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            if (update) {
                try (Transaction transaction =
                        TableManager.buildCreateTableTransaction(path, SCHEMA, "metrics-test")
                            .build(engine)) {
                    transaction.commit(engine, CloseableIterable.emptyIterable()).close();
                }
            }
            try (var snapshot = update ? TableManager.loadSnapshot(engine, path) : null;
                    Transaction transaction = update
                        ? snapshot.buildUpdateTableTransaction("metrics-test", Operation.WRITE)
                            .build(engine)
                        : TableManager.buildCreateTableTransaction(path, SCHEMA, "metrics-test")
                            .build(engine)) {
                if (BackendTestSupport.currentBackend() == KernelBackend.JVM) {
                    assertThrows(UnsupportedOperationException.class,
                        () -> transaction.withOperationMetrics(Map.of("old", "1")));
                    return;
                }
                Map<String, String> expected = new HashMap<>();
                expected.put("numOutputBytes", Long.toString(Long.MAX_VALUE));
                expected.put("numOutputRows", null);
                expected.put("", "");
                Map<String, String> supplied = new HashMap<>(expected);
                transaction.withOperationMetrics(Map.of("old", "1"));
                transaction.withOperationMetrics(supplied);
                supplied.clear();
                assertThrows(NullPointerException.class,
                    () -> transaction.withOperationMetrics(null));
                supplied.put(null, "invalid");
                assertThrows(NullPointerException.class,
                    () -> transaction.withOperationMetrics(supplied));
                if (clear) {
                    transaction.withOperationMetrics(Map.of());
                }
                transaction.commit(engine, CloseableIterable.emptyIterable()).close();
                assertEquals(JSON.valueToTree(clear ? Map.of() : expected),
                    committedMetrics(directory, update ? 1 : 0));
            }
        }
    }

    private static JsonNode committedMetrics(Path directory, long version) throws Exception {
        Path log = directory.resolve("_delta_log").resolve(String.format("%020d.json", version));
        for (String line : Files.readAllLines(log)) {
            JsonNode action = JSON.readTree(line);
            if (action.has("commitInfo")) {
                return action.get("commitInfo").path("operationMetrics");
            }
        }
        throw new AssertionError("CommitInfo is missing from " + log);
    }
}
