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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.types.StructType;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCLoadCommitRangeOptions;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import io.delta.kernel.util.BackendParameterized;
import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@BackendParameterized
public class UCCatalogManagedClientBridgeTest {

    /**
     * UC table ids are UUIDs. The JNR catalog committer parses them as one at construction, so a
     * non-UUID id fails before the call under test is reached.
     */
    private static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";

    @Test
    void bridgeMethodsResolveAgainstCatalogManagedDelegate() {
        UCCatalogManagedClient client = UCCatalogManagedClient.create(stubUcClient());

        if (KernelBackend.resolve() == KernelBackend.JNR) {
            assertNotNull(client.buildCreateTableTransaction(
                TABLE_ID, "file:/tmp/table", new StructType(), "test-engine",
                tableIdentifier()));

            assertThrows(
                NullPointerException.class,
                () -> client.loadSnapshot(
                    null,
                    TABLE_ID,
                    "file:/tmp/table",
                    tableIdentifier(),
                    Optional.empty(),
                    Optional.empty()));

            assertThrows(
                NullPointerException.class,
                () -> client.loadSnapshotFrom(
                    null, null, TABLE_ID, tableIdentifier()));

            assertThrows(
                NullPointerException.class,
                () -> client.loadCommitRange(
                    null,
                    TABLE_ID,
                    "file:/tmp/table",
                    tableIdentifier(),
                    new UCLoadCommitRangeOptions(
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.empty())));
            return;
        }

        assertNotNull(client.buildCreateTableTransaction(
            TABLE_ID, "file:/tmp/table", new StructType(), "test-engine",
            tableIdentifier()));

        IllegalArgumentException loadSnapshotError = assertThrows(
            IllegalArgumentException.class,
            () -> client.loadSnapshot(
                null,
                TABLE_ID,
                "file:/tmp/table",
                tableIdentifier(),
                Optional.empty(),
                Optional.empty()));
        assertJvmEngineValidation(loadSnapshotError);

        UnsupportedOperationException loadSnapshotFromError = assertThrows(
            UnsupportedOperationException.class,
            () -> client.loadSnapshotFrom(
                null, null, TABLE_ID, tableIdentifier()));
        assertTrue(loadSnapshotFromError.getMessage().contains("JVM backend"));

        IllegalArgumentException loadCommitRangeError = assertThrows(
            IllegalArgumentException.class,
            () -> client.loadCommitRange(
                null,
                TABLE_ID,
                "file:/tmp/table",
                tableIdentifier(),
                new UCLoadCommitRangeOptions(
                    Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                    Optional.empty(), Optional.empty())));
        assertJvmEngineValidation(loadCommitRangeError);
    }

    private static UCTableIdentifier tableIdentifier() {
        return new UCTableIdentifier("catalog", "schema", "table");
    }

    private static kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient stubUcClient() {
        Class<?> ucClientClass =
            kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient.class;
        return (kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient)
            Proxy.newProxyInstance(
                ucClientClass.getClassLoader(),
                new Class<?>[] { ucClientClass },
                (proxy, method, args) -> {
                    switch (method.getName()) {
                        case "equals":
                            return proxy == args[0];
                        case "hashCode":
                            return System.identityHashCode(proxy);
                        case "toString":
                            return "stub UCClient";
                        case "close":
                            return null;
                        default:
                            throw new AssertionError("Unexpected UCClient call: " + method);
                    }
                });
    }

    private static void assertJvmEngineValidation(IllegalArgumentException error) {
        String message = error.getMessage();
        assertTrue(
            message.contains("JVM kernel backend requires a JVM-backed Engine"),
            "expected JVM engine validation, got: " + message);
    }
}
