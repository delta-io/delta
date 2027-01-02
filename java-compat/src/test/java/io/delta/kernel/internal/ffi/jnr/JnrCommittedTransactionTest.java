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

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import io.delta.kernel.nativeapi.CreateTableTransactionBuilder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.FileStatus;

@JnrOnly
class JnrCommittedTransactionTest {
    @TempDir Path directory;
    private static final StructType SCHEMA = new StructType().add("id", LongType.LONG);

    @Test
    void snapshotsOutliveTransactionsAndCommitResults() {
        String path = directory.toString();
        try (Engine engine = DefaultEngine.create(path)) {
            TransactionCommitResult created;
            try (var builder = CreateTableTransactionBuilder.create(engine, path, SCHEMA)) {
                builder.withTableProperty("delta.feature.domainMetadata", "supported");
                try (var transaction = builder.build(engine)) {
                    created = ((Transaction) transaction).commit(
                        engine, CloseableIterable.emptyIterable());
                }
            }
            try (created;
                    Snapshot snapshot = created.getPostCommitSnapshot().orElseThrow();
                    Snapshot independent = created.getPostCommitSnapshot().orElseThrow()) {
                assertNotSame(snapshot, independent);
                independent.close();
                created.close();
                assertEquals(0, created.getVersion());
                assertEquals(0, snapshot.getVersion());
                assertEquals(SCHEMA, snapshot.getSchema());
                assertThrows(IllegalStateException.class, created::getPostCommitSnapshot);
                TransactionCommitResult updated;
                try (var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE);
                        Transaction transaction = builder.build(engine)) {
                    transaction.withDomainMetadataAdded("test", "{\"value\":1}");
                    updated = transaction.commit(engine, CloseableIterable.emptyIterable());
                }
                try (updated; Snapshot after = updated.getPostCommitSnapshot().orElseThrow()) {
                    updated.close();
                    assertEquals(1, updated.getVersion());
                    assertEquals(1, after.getVersion());
                    assertEquals("{\"value\":1}",
                        after.getDomainMetadata(engine, "test").orElseThrow());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void explicitRootAcceptsDecodedPathsWithAndWithoutScheme(boolean withScheme) throws Exception {
        String path = directory.toString();
        try (Engine engine = DefaultEngine.create(path)) {
            FixtureSeeder.copyDirectory(TestResourceUtil.getResourcePath(
                getClass(), "/adaptive_metadata/delta"), directory);
            Path root = directory.resolve("root %2f+#.parquet");
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path);
                    var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE);
                    Transaction transaction = builder.build(engine)) {
                transaction.withExplicitRootManifest(engine, FileStatus.of(
                    withScheme ? "file:" + root : root.toString(), 123, 456));
                TransactionCommitResult result = transaction.commit(
                    engine, CloseableIterable.emptyIterable());
                try (result; Snapshot committed = result.getPostCommitSnapshot().orElseThrow()) {
                    assertEquals(1, committed.getVersion());
                }
            }
            var mapper = new com.fasterxml.jackson.databind.ObjectMapper();
            com.fasterxml.jackson.databind.JsonNode contentRoot = null;
            for (String line : java.nio.file.Files.readAllLines(
                    directory.resolve("_delta_log/00000000000000000001.json"))) {
                var value = mapper.readTree(line).findValue("contentRoot");
                if (value != null) contentRoot = value;
            }
            assertNotNull(contentRoot);
            assertEquals(root.toUri().toString(), contentRoot.path("path").asText());
            try (Snapshot reloaded = TableManager.loadSnapshot(engine, path)) {
                assertEquals(1, reloaded.getVersion());
            }
        }
    }
    @Test
    void explicitRootFailureUsesCompatibilityException() {
        String path = directory.toString();
        try (Engine engine = DefaultEngine.create(path);
                var create = CreateTableTransactionBuilder.create(engine, path, SCHEMA);
                var transaction = create.build(engine)) {
            transaction.commit(engine);
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path);
                    var builder = snapshot.buildUpdateTableTransaction("test", Operation.WRITE);
                    Transaction update = builder.build(engine)) {
                assertThrows(io.delta.kernel.exceptions.KernelException.class,
                    () -> update.withExplicitRootManifest(engine,
                        FileStatus.of(directory.resolve("root.parquet").toString(), 123, 456)));
                assertThrows(io.delta.kernel.exceptions.APIException.class, () -> update.commit(engine));
            }
        }
    }

    @Test
    void nullEngineClosesActionsBeforeReadingThemAndLeavesCreateUsable() {
        var closed = new java.util.concurrent.atomic.AtomicBoolean();
        var actions = new CloseableIterable<io.delta.kernel.data.Row>() {
            public io.delta.kernel.utils.CloseableIterator<io.delta.kernel.data.Row> iterator() {
                throw new AssertionError("Null engine must be rejected before reading actions");
            }
            public void close() { closed.set(true); }
        };
        String path = directory.toString();
        try (Engine engine = DefaultEngine.create(path);
                var builder = CreateTableTransactionBuilder.create(engine, path, SCHEMA);
                var create = builder.build(engine)) {
            assertThrows(NullPointerException.class, () -> create.commit(null));
            assertThrows(NullPointerException.class,
                () -> ((Transaction) create).commit(null, actions));
            assertTrue(closed.get());
            assertEquals(0, create.commit(engine));
        }
    }

}
