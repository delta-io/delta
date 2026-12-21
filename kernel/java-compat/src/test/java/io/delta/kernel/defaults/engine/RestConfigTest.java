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

import io.delta.kernel.util.JnrOnly;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Java-only checks for REST endpoint config and engine config values.
 */
@JnrOnly
class RestConfigTest {

    private static RestEndpointConfig.Builder fullEndpointBuilder() {
        return RestEndpointConfig.builder()
            .filesPrefix("files")
            .directoriesPrefix("dirs")
            .pageTokenParam("page_token")
            .startFromParam("start_from")
            .recursiveParam("recursive")
            .overwriteParam("overwrite")
            .contentsField("contents")
            .nextPageTokenField("nextPageToken")
            .entryPathField("path")
            .entrySizeField("fileSize")
            .entryIsDirectoryField("isDirectory")
            .entryLastModifiedField("lastModified");
    }

    @Test
    void endpointBuilderCapturesDialect() {
        RestEndpointConfig c = fullEndpointBuilder().entryStripPrefix("/scope").build();
        assertEquals("files", c.filesPrefix());
        assertEquals("dirs", c.directoriesPrefix());
        assertEquals("page_token", c.pageTokenParam());
        assertEquals("nextPageToken", c.nextPageTokenField());
        assertEquals("fileSize", c.entrySizeField());
        assertEquals("/scope", c.entryStripPrefix());
    }

    @Test
    void endpointStripPrefixDefaultsToNull() {
        assertNull(fullEndpointBuilder().build().entryStripPrefix());
    }

    @Test
    void endpointToBuilderRoundTrips() {
        RestEndpointConfig c = fullEndpointBuilder().build();
        RestEndpointConfig copy = c.toBuilder().filesPrefix("other").build();
        assertEquals("other", copy.filesPrefix());
        assertEquals("dirs", copy.directoriesPrefix());
    }

    @Test
    void endpointBuilderRejectsEmptyRequiredField() {
        assertThrows(IllegalArgumentException.class, () ->
            fullEndpointBuilder().pageTokenParam("").build());
    }

    @Test
    void engineConfigDefaultsAreMinimal() {
        RestEngineConfig c = RestEngineConfig.defaults();
        assertEquals(0, c.maxRetries());
        assertFalse(c.verifyOnAmbiguous());
        assertNull(c.tlsCertPath());
        assertNull(c.tlsTimeoutSecs());
        assertTrue(c.staticHeaders().isEmpty());
    }

    @Test
    void engineConfigBuilderCapturesSettings() {
        RestEngineConfig c = RestEngineConfig.builder()
            .maxRetries(3)
            .verifyOnAmbiguous(true)
            .mutualTls("/c.pem", "/k.pem", "/ca.pem")
            .dnsOverride("host=1.2.3.4:443")
            .timeoutSecs(30)
            .header("X-Extra", "v")
            .build();
        assertEquals(3, c.maxRetries());
        assertTrue(c.verifyOnAmbiguous());
        assertEquals("/c.pem", c.tlsCertPath());
        assertEquals("/k.pem", c.tlsKeyPath());
        assertEquals("/ca.pem", c.tlsCaPath());
        assertEquals("host=1.2.3.4:443", c.tlsDnsOverride());
        assertEquals(Long.valueOf(30), c.tlsTimeoutSecs());
        assertEquals("v", c.staticHeaders().get("X-Extra"));
    }

    @Test
    void engineConfigToBuilderRoundTripsHeadersAndSettings() {
        RestEngineConfig c = RestEngineConfig.builder()
            .maxRetries(2)
            .header("A", "1")
            .build()
            .toBuilder()
            .header("B", "2")
            .build();
        assertEquals(2, c.maxRetries());
        assertEquals("1", c.staticHeaders().get("A"));
        assertEquals("2", c.staticHeaders().get("B"));
    }

    @Test
    void engineConfigPreservesNegativeRetriesForRustValidation() {
        RestEngineConfig config = RestEngineConfig.builder().maxRetries(-1).build();
        assertEquals("-1", config.toKernelConfig().options().get("retry.max_retries"));
    }

    @Test
    void unifiedConfigCopiesDoNotMutateCompatibilityConfig() {
        RestEngineConfig.Builder builder = RestEngineConfig.builder()
            .maxRetries(2).header("A", "1");
        RestEngineConfig config = builder.build();
        builder.maxRetries(3).header("A", "2");
        io.delta.unified_kernel.engine.RestEngineConfig copy = config.toKernelConfig();
        copy.maxRetries = 4;
        copy.staticHeaders.put("A", "3");
        assertEquals(2, config.maxRetries());
        assertEquals("1", config.staticHeaders().get("A"));
        assertEquals(config.toKernelConfig().options(), config.toBuilder().build()
            .toKernelConfig().options());
        assertThrows(UnsupportedOperationException.class,
            () -> config.staticHeaders().put("A", "4"));
    }
}
