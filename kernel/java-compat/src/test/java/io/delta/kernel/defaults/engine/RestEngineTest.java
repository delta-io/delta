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

package io.delta.kernel.defaults.engine;

import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;

import io.delta.kernel.util.JnrOnly;

import com.sun.net.httpserver.HttpServer;

import org.junit.jupiter.api.Test;

import java.net.InetSocketAddress;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke tests for the generic {@link RestEngine} REST dialect.
 */
@JnrOnly
class RestEngineTest {

    private static RestEndpointConfig endpoint() {
        return RestEndpointConfig.builder()
            .filesPrefix("api/files")
            .directoriesPrefix("api/dirs")
            .pageTokenParam("page_token")
            .startFromParam("start_from")
            .recursiveParam("recursive")
            .overwriteParam("overwrite")
            .contentsField("contents")
            .nextPageTokenField("nextPageToken")
            .entryPathField("path")
            .entrySizeField("fileSize")
            .entryIsDirectoryField("isDirectory")
            .entryLastModifiedField("lastModified")
            .build();
    }

    @Test
    void listRoutesToConfiguredDirectoryPrefixWithStaticHeaders() throws Exception {
        List<String> captured = new CopyOnWriteArrayList<>();

        HttpServer server = HttpServer.create(new InetSocketAddress("127.0.0.1", 0), 0);
        server.createContext("/api", exchange -> {
            String uri = exchange.getRequestURI().toString();
            captured.add(exchange.getRequestMethod() + " " + uri
                + " | tok=" + exchange.getRequestHeaders().getFirst("X-Test-Token"));
            byte[] body;
            int code;
            if (uri.contains("/api/dirs")) {
                body = "{\"contents\":[],\"nextPageToken\":null}".getBytes(StandardCharsets.UTF_8);
                code = 200;
            } else {
                body = new byte[0];
                code = 404;
            }
            if (body.length == 0) {
                // Avoid reusing a connection while HttpServer completes a body-less response.
                exchange.getResponseHeaders().set("Connection", "close");
            }
            exchange.sendResponseHeaders(code, body.length == 0 ? -1 : body.length);
            if (body.length > 0) {
                exchange.getResponseBody().write(body);
            }
            exchange.close();
        });
        server.start();
        try {
            String base = "http://127.0.0.1:" + server.getAddress().getPort();
            RestEngineConfig config = RestEngineConfig.builder()
                .header("X-Test-Token", "abc")
                .build();
            try (Engine engine = RestEngine.create(base, endpoint(), config)) {
                try {
                    TableManager.loadSnapshot(engine, base + "/some/table");
                } catch (Exception expected) {
                    // The mock serves the list call, then the snapshot load fails on the empty log.
                }
            }
        } finally {
            server.stop(0);
        }

        assertFalse(captured.isEmpty(), "engine issued no requests");
        assertTrue(
            captured.stream().anyMatch(r -> r.contains("/api/dirs") && r.contains("tok=abc")),
            "no list request routed to the configured prefix with the static header; got: "
                + captured);
    }
}
