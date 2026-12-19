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

import io.delta.kernel.defaults.engine.RestEndpointConfig;
import io.delta.kernel.defaults.engine.RestEngineConfig;

import jnr.ffi.Pointer;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.util.JnrOnly;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Checks how {@link RestEngineConfig} maps to {@code builder_with_option} entries without
 * materializing a native engine.
 */
@JnrOnly
class JnrRestEngineOptionsTest {

    private static final String BASE_URL = "http://127.0.0.1:1";

    private static RestEndpointConfig endpoint() {
        return RestEndpointConfig.builder()
            .filesPrefix("files")
            .directoriesPrefix("directories")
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
    void staticHeadersMapToHeaderOptionKeys() {
        RestEngineConfig config = RestEngineConfig.builder()
            .header("X-Custom-User-Id", "user-42")
            .header("Authorization", "Bearer tok-abc")
            .build();
        Map<String, String> o = config.toKernelConfig().options();
        assertEquals("user-42", o.get("header.X-Custom-User-Id"));
        assertEquals("Bearer tok-abc", o.get("header.Authorization"));
    }

    @Test
    void minimalConfigOmitsResilienceAndTlsOptions() {
        Map<String, String> o = RestEngineConfig.defaults().toKernelConfig().options();
        assertNull(o.get("retry.max_retries"));
        assertNull(o.get("put.verify_on_ambiguous"));
        assertNull(o.get("tls.cert_path"));
        assertNull(o.get("tls.allow_invalid_hostnames"));
        assertNull(o.get("tls.timeout_secs"));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void hostnameVerificationOptionSurvivesConfigCopy(boolean allowInvalidHostnames) {
        RestEngineConfig config = RestEngineConfig.builder()
            .allowInvalidHostnames(allowInvalidHostnames)
            .build()
            .toBuilder()
            .build();
        assertEquals(allowInvalidHostnames, config.tlsAllowInvalidHostnames());
        assertEquals(allowInvalidHostnames ? "true" : null,
            config.toKernelConfig().options().get("tls.allow_invalid_hostnames"));
    }

    @Test
    void resilienceAndTlsMapToOptionKeys() {
        RestEngineConfig config = RestEngineConfig.builder()
            .maxRetries(3)
            .verifyOnAmbiguous(true)
            .mutualTls("/c.pem", "/k.pem", "/ca.pem")
            .dnsOverride("host=1.2.3.4:443")
            .timeoutSecs(30)
            .build();
        Map<String, String> o = config.toKernelConfig().options();
        assertEquals("3", o.get("retry.max_retries"));
        assertEquals("true", o.get("put.verify_on_ambiguous"));
        assertEquals("/c.pem", o.get("tls.cert_path"));
        assertEquals("/k.pem", o.get("tls.key_path"));
        assertEquals("/ca.pem", o.get("tls.ca_path"));
        assertEquals("host=1.2.3.4:443", o.get("tls.dns_override"));
        assertEquals("30", o.get("tls.timeout_secs"));
    }

    @Test
    void directEnginePathlessHandleFollowsCloseLifecycle() {
        try (JnrRestEngine engine =
                new JnrRestEngine(BASE_URL, endpoint(), RestEngineConfig.defaults())) {
            long materialized = engine.withMaterializedHandle("table", Pointer::address);
            assertEquals(materialized, engine.withHandle(Pointer::address));
            engine.close();
            assertThrows(IllegalStateException.class, () -> engine.withHandle(pointer -> null));
        }
    }

    @Test
    void lazyEnginePathlessHandleFollowsMaterializationLifecycle() {
        try (JnrLazyRestEngine engine =
                new JnrLazyRestEngine(BASE_URL, endpoint(), RestEngineConfig.defaults())) {
            assertThrows(APIException.class, () -> engine.withHandle(pointer -> null));
            long materialized = engine.withMaterializedHandle("table", Pointer::address);
            assertEquals(materialized, engine.withHandle(Pointer::address));
            engine.close();
            assertThrows(APIException.class, () -> engine.withHandle(pointer -> null));
        }
    }
}
