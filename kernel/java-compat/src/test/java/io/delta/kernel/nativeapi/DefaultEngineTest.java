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

package io.delta.kernel.nativeapi;

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;

import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.TestResourceUtil;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.*;

@BackendParameterized
class DefaultEngineTest {

    private static final String VALID_PATH =
        TestResourceUtil.getResourcePath(DefaultEngineTest.class, "/basic_append/delta");

    // -- Tests ------------------------------------------------------------------

    @Test
    void testDefaultEngine() {
        assertDoesNotThrow(() -> DefaultEngine.create(VALID_PATH));
    }

    @Test
    void testEngineBuilderBasic() {
        Engine engine = assertDoesNotThrow(() -> DefaultEngine.builder(VALID_PATH).build());
        assertNotNull(engine);
    }

    @Test
    void testEngineBuilderWithOptions() {
        Engine engine = assertDoesNotThrow(() ->
            DefaultEngine.builder(VALID_PATH)
                .setOption("aws.region", "us-west-2")
                .setOption("aws.access_key_id", "test-key-id")
                .setOption("aws.secret_access_key", "test-secret-key")
                .setOption("aws.s3.allow_unsafe_rename", "true")
                .setOption("custom.option", "custom-value")
                .build()
        );
        assertNotNull(engine);
    }

    @Test
    void testCreateLazyFromHadoopConfMaterializesOnFirstUse() {
        Configuration hadoopConf = new Configuration(false);
        // Allow-listed keys (forwarded on materialization):
        hadoopConf.set("fs.s3a.access.key", "test-key");
        hadoopConf.set("fs.s3a.endpoint", "test-endpoint");
        hadoopConf.set("fs.defaultFS", "file:///");
        // Not allow-listed (dropped silently):
        hadoopConf.set("some.unrelated.key", "ignored");
        hadoopConf.set("hadoop.security.authentication", "simple");
        // Construction must not hit the native engine yet -- it's lazy.
        Engine engine = assertDoesNotThrow(() -> DefaultEngine.create(hadoopConf));
        assertNotNull(engine);
        // First use with a concrete path triggers materialization of the underlying
        // Rust engine and forwards the allow-listed keys.
        try (Snapshot snapshot =
            assertDoesNotThrow(() -> TableManager.loadSnapshot(engine, VALID_PATH))) {
            assertNotNull(snapshot);
        }
        engine.close();
    }

    @Test
    void testCreateWithNullHadoopConfYieldsLazyEngineThatMaterializesCleanly() {
        // Null conf should construct cleanly and materialize on first use without honoring
        // any options (behaving identically to the eager path-only factory after materialization).
        Engine engine = assertDoesNotThrow(() -> DefaultEngine.create((Configuration) null));
        assertNotNull(engine);
        try (Snapshot snapshot =
            assertDoesNotThrow(() -> TableManager.loadSnapshot(engine, VALID_PATH))) {
            assertNotNull(snapshot);
        }
        engine.close();
    }
}