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

import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.Operation;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.commit.PublishFailedException;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.utils.FileStatus;

import jnr.ffi.Pointer;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.api.parallel.Execution;
import org.junit.jupiter.api.parallel.ExecutionMode;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.kernel.nativeapi.CatalogCommitterFactory;
import io.delta.kernel.nativeapi.CatalogCommitCallback;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;
import io.delta.kernel.util.JnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
@Execution(ExecutionMode.SAME_THREAD)
class JnrCatalogCommitterNativeMemoryTest {

    private static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
    private static final String CATALOG = "test_catalog";
    private static final String SCHEMA = "test_schema";
    private static final String TABLE_NAME = "test_table";

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void abandonedCommitterRestoresBaseline(boolean throwAfterAcquire) throws Throwable {
        NativeMemoryAssertions.assertNoNativeMemoryLeak(
            "abandoned catalog committer " + throwAfterAcquire, () -> {
                AtomicInteger calls = new AtomicInteger();
                JnrCallbackCatalogCommitter committer = new JnrCallbackCatalogCommitter(
                    TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, "file:///unused",
                    request -> {
                        calls.incrementAndGet();
                        return null;
                    });
                Executable abandon = () -> {
                    try (OwnedHandle<Pointer> owner = committer.newCommitterHandle()) {
                        boolean live = owner.borrow(pointer -> pointer.address() != 0);
                        assertTrue(live);
                        if (throwAfterAcquire) {
                            throw new IllegalStateException("failure before committer handoff");
                        }
                    }
                };
                if (throwAfterAcquire) {
                    IllegalStateException failure = assertThrows(
                        IllegalStateException.class, abandon);
                    assertEquals("failure before committer handoff", failure.getMessage());
                } else {
                    abandon.execute();
                }
                assertEquals(0, calls.get(), "abandonment must not invoke the catalog callback");
            });
    }

    @Test
    void failedPublishRestoresNativeMemoryBaseline(@TempDir Path tempDir) throws Throwable {
        AtomicInteger attempts = new AtomicInteger();
        NativeMemoryAssertions.assertNoNativeMemoryLeak("failed snapshot publish", () -> {
            Path tableDir = tempDir.resolve("failed-publish-" + attempts.incrementAndGet());
            ParsedCatalogCommitData stagedCommit =
                writeCatalogManagedV1StagedTable(tableDir);
            Path stagedCommitPath = Path.of(stagedCommit.getFileStatus().getPath());
            String tablePath = tableDir.toString();
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 SnapshotBuilder builder = TableManager.builder(engine, tablePath)
                     .withMaxCatalogVersion(1)
                     .withLogData(Collections.singletonList(stagedCommit))
                     .withCommitter(CatalogCommitterFactory.fromCallback(
                         TABLE_ID,
                         CATALOG,
                         SCHEMA,
                         TABLE_NAME,
                         tablePath,
                         request -> null));
                 Snapshot snapshot = builder.build()) {
                assertEquals(1L, snapshot.getVersion());
                Files.delete(stagedCommitPath);
                assertThrows(PublishFailedException.class, () -> snapshot.publish(engine));
            }
        });
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 1, 2})
    void catalogCallbackSuccessAndFailureRestoreBaseline(int mode, @TempDir Path tempDir)
            throws Throwable {
        AtomicInteger attempts = new AtomicInteger();
        NativeMemoryAssertions.assertNoNativeMemoryLeak("catalog callback " + mode, () -> {
            Path table = tempDir.resolve(
                "callback-" + mode + "-" + attempts.incrementAndGet());
            ParsedCatalogCommitData staged = writeCatalogManagedV1StagedTable(table);
            Files.delete(Path.of(staged.getFileStatus().getPath()));
            String path = table.toString();
            AtomicInteger calls = new AtomicInteger();
            CatalogCommitCallback callback = request -> {
                calls.incrementAndGet();
                if (mode == 1) {
                    throw new IllegalStateException("catalog callback threw");
                }
                return mode == 2 ? "catalog callback returned error" : null;
            };
            try (Engine engine = NativeMemoryAssertions.newMemoryTestEngine();
                 SnapshotBuilder builder = TableManager.builder(engine, path)
                     .withMaxCatalogVersion(0)
                     .withCommitter(CatalogCommitterFactory.fromCallback(
                         TABLE_ID, CATALOG, SCHEMA, TABLE_NAME, path, callback));
                 Snapshot snapshot = builder.build();
                 Transaction txn = snapshot
                     .buildUpdateTableTransaction("memory-test", Operation.WRITE)
                     .build(engine)) {
                if (mode == 0) {
                    assertEquals(1, txn.commit(engine));
                } else {
                    assertThrows(KernelException.class, () -> txn.commit(engine));
                }
                assertEquals(1, calls.get(), "test must reach the catalog callback");
            }
        });
    }

    private static ParsedCatalogCommitData writeCatalogManagedV1StagedTable(Path tableDir)
            throws IOException {
        Path logDir = tableDir.resolve("_delta_log");
        Files.createDirectories(logDir);

        String schemaJson =
            "{\"type\":\"struct\",\"fields\":[{\"name\":\"id\",\"type\":\"long\","
                + "\"nullable\":true,\"metadata\":{}}]}";
        String schemaStringEscaped = schemaJson.replace("\"", "\\\"");
        String commitInfo =
            "{\"commitInfo\":{\"timestamp\":1612345678,\"inCommitTimestamp\":1612345678,"
                + "\"operation\":\"CREATE TABLE\",\"operationParameters\":{},"
                + "\"isBlindAppend\":true}}";
        String protocol =
            "{\"protocol\":{\"minReaderVersion\":3,\"minWriterVersion\":7,"
                + "\"readerFeatures\":[\"catalogManaged\",\"vacuumProtocolCheck\"],"
                + "\"writerFeatures\":[\"inCommitTimestamp\",\"catalogManaged\","
                + "\"vacuumProtocolCheck\"]}}";
        String metadata =
            "{\"metaData\":{\"id\":\"test_id\",\"format\":{\"provider\":\"parquet\","
                + "\"options\":{}},\"schemaString\":\"" + schemaStringEscaped + "\","
                + "\"partitionColumns\":[],\"configuration\":{"
                + "\"delta.enableInCommitTimestamps\":\"true\","
                + "\"delta.inCommitTimestampEnablementVersion\":\"0\","
                + "\"delta.inCommitTimestampEnablementTimestamp\":\"1612345678\","
                + "\"io.unitycatalog.tableId\":\"" + TABLE_ID
                + "\"},\"createdTime\":1677811175819}}";
        Files.writeString(
            logDir.resolve("00000000000000000000.json"),
            commitInfo + "\n" + protocol + "\n" + metadata + "\n",
            StandardCharsets.UTF_8);

        Path stagedDir = logDir.resolve("_staged_commits");
        Files.createDirectories(stagedDir);
        String fileName = String.format("%020d.%s.json", 1L, UUID.randomUUID());
        String commit =
            "{\"commitInfo\":{\"timestamp\":1612345679,"
                + "\"inCommitTimestamp\":1612345679,\"operation\":\"WRITE\","
                + "\"operationParameters\":{},\"isBlindAppend\":true}}\n";
        Path stagedCommit = stagedDir.resolve(fileName);
        Files.writeString(stagedCommit, commit, StandardCharsets.UTF_8);
        return ParsedCatalogCommitData.forFileStatus(FileStatus.of(
            stagedCommit.toString(),
            Files.size(stagedCommit),
            Files.getLastModifiedTime(stagedCommit).toMillis()));
    }
}
