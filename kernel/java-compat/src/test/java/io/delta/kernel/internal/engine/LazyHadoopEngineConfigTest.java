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

package io.delta.kernel.internal.engine;


import org.junit.jupiter.api.Test;
import org.apache.hadoop.conf.Configuration;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.util.BackendParameterized;

import java.util.LinkedHashMap;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * Unit tests for {@link HadoopObjectStoreConfig}'s Hadoop-to-{@code object_store} logic.
 */
@BackendParameterized
public class LazyHadoopEngineConfigTest {

    @Test
    public void testUsesOnlyTheMaterializedBucketOverride() {
        Configuration conf = new Configuration(false);
        conf.set("fs.s3a.endpoint.region", "global-region");
        conf.set("fs.s3a.bucket.bucket-a.endpoint.region", "region-a");
        conf.set("fs.s3a.bucket.bucket-b.endpoint.region", "region-b");

        assertEquals("region-a", forwardedOptions(conf, "s3://bucket-a/table").get("region"));
        assertEquals("region-b", forwardedOptions(conf, "s3://bucket-b/table").get("region"));
    }

    @Test
    public void testForwardsAzureAccountScopedOptions() {
        Configuration conf = new Configuration(false);
        conf.set("fs.azure.account.key", "global-key");
        conf.set("fs.azure.account.key.account.dfs.core.windows.net", "scoped-key");
        conf.set("fs.azure.account.oauth2.client.id", "client-id");
        conf.set("fs.azure.account.oauth2.client.secret", "client-secret");
        conf.set(
            "fs.azure.account.oauth2.client.endpoint",
            "https://login.microsoftonline.com/tenant-id/oauth2/token");
        conf.set(
            "fs.azure.sas.fixed.token.container.account.dfs.core.windows.net",
            "fixed-sas");

        // Space in the path exercises the userInfo (container) + host (account) derivation
        // through a raw Hadoop Path that URI.create would reject.
        Map<String, String> options = forwardedOptions(
            conf, "abfss://container@account.dfs.core.windows.net/my table");

        assertEquals("scoped-key", options.get("access_key"));
        assertEquals("client-id", options.get("client_id"));
        assertEquals("client-secret", options.get("client_secret"));
        assertEquals("tenant-id", options.get("authority_id"));
        assertEquals("fixed-sas", options.get("sas_key"));
    }

    @Test
    public void testForwardsGcsServiceAccountOptions() {
        Configuration conf = new Configuration(false);
        conf.set("fs.gs.auth.service.account.json.keyfile", "/tmp/service-account.json");
        conf.set("fs.gs.storage.root.url", "http://localhost:4443");

        Map<String, String> options = forwardedOptions(conf, "gs://bucket/table");

        assertEquals("/tmp/service-account.json", options.get("google_service_account"));
        assertEquals("http://localhost:4443", options.get("google_base_url"));
    }

    @Test
    public void testRejectsMissingOrEmptyTablePath() {
        Configuration conf = new Configuration(false);
        conf.set("fs.s3a.endpoint.region", "region");

        assertThrows(APIException.class, () -> forwardedOptions(conf, null));
        assertThrows(APIException.class, () -> forwardedOptions(conf, ""));
    }

    @Test
    public void testDoesNotForwardS3OptionsForSchemeLessPath() {
        Configuration conf = new Configuration(false);
        conf.set("fs.s3a.endpoint.region", "region");

        assertEquals(0, forwardedOptions(conf, "local/table").size());
    }

    @Test
    public void testAcceptsLocalPathWithUnencodedSpace() {
        Configuration conf = new Configuration(false);
        conf.set("fs.s3a.endpoint.region", "region");

        // A raw local path with a space is not a valid RFC-3986 URI but is a valid Hadoop
        // Path; it has no cloud scheme, so nothing is forwarded and nothing throws.
        assertEquals(0, forwardedOptions(conf, "/tmp/junit-123/my table").size());
    }

    private static Map<String, String> forwardedOptions(Configuration conf, String tablePath) {
        Map<String, String> options = new LinkedHashMap<>();
        HadoopObjectStoreConfig.forward(conf, tablePath, options::put);
        return options;
    }
}
