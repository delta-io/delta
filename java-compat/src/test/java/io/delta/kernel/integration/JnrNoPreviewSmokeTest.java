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

import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.transaction.CreateTableTransactionBuilder;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;

import io.delta.kernel.util.BackendTestSupport;
import io.delta.kernel.util.JnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;

/**
 * Asserts the JNR backend runs end-to-end on a JVM started without
 * {@code --enable-preview} or {@code --enable-native-access}. The whole module
 * is compiled at release 17 with no preview features, so the public TableManager
 * path loads cleanly on a no-preview JVM. Tagged {@link JnrOnly}; runs only under
 * the jnr-tests Surefire execution (whose argLine omits both flags).
 */
@JnrOnly
class JnrNoPreviewSmokeTest {

    private static final StructType SCHEMA =
        new StructType().add("id", IntegerType.INTEGER, false);

    @Test
    void jvmFlagsDoNotIncludePreviewOrNativeAccess() {
        List<String> args = ManagementFactory.getRuntimeMXBean().getInputArguments();
        assertFalse(args.stream().anyMatch(a -> a.startsWith("--enable-preview")),
            "JNR fork must run without --enable-preview; got JVM args: " + args);
        assertFalse(args.stream().anyMatch(a -> a.startsWith("--enable-native-access")),
            "JNR fork must run without --enable-native-access; got JVM args: " + args);
    }

    @Test
    void endToEndCreateLoadOnNoPreviewJvm(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("no-preview")).toString();
        try (Engine engine = BackendTestSupport.createEngine(path)) {
            CreateTableTransactionBuilder builder =
                TableManager.buildCreateTableTransaction(
                    path, SCHEMA, "JnrNoPreviewSmokeTest");
            try (Transaction txn = builder.build(engine)) {
                txn.commit(engine, CloseableIterable.emptyIterable()).close();
            }
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertNotNull(snapshot);
                assertEquals(0L, snapshot.getVersion());
            }
        }
    }
}
