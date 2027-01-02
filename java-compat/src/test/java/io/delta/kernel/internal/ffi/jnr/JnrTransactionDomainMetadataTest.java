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

import io.delta.unified_kernel.internal.ffi.ExternResult;
import io.delta.unified_kernel.internal.ffi.OwnedHandle;

import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StructType;

import jnr.ffi.Memory;
import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import io.delta.kernel.exceptions.APIException;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveCreateTableTransaction;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleExclusiveUpdateTableTransaction;
import io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
class JnrTransactionDomainMetadataTest {

    private static final String FIXTURE =
        TestResourceUtil.getResourcePath(
            JnrTransactionDomainMetadataTest.class, "/domain_metadata_writable/delta");

    private static final String DOMAIN = "myApp.domain";
    private static final String CONFIG = "{\"key\":\"value\"}";

    private static String copyFixture(Path tempDir) throws IOException {
        return FixtureSeeder.copyDirectory(
            FIXTURE, tempDir.resolve("domain_metadata_writable/delta"));
    }

    @Test
    void withDomainMetadataAdded_commitsAndIsReadable(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        try {
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
                Transaction txn = snapshot
                    .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                    .build(engine);
                try {
                    assertInstanceOf(JnrTransaction.class, txn);
                    txn.withDomainMetadataAdded(DOMAIN, CONFIG);
                    assertEquals(1L, txn.commit(engine));
                } finally {
                    txn.close();
                }
            }

            try (Snapshot after = TableManager.loadSnapshot(engine, tablePath)) {
                Optional<String> config = after.getDomainMetadata(engine, DOMAIN);
                assertTrue(config.isPresent(), "added domain must be readable after commit");
                assertEquals(CONFIG, config.get());
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void withDomainMetadataRemoved_tombstonesExistingDomain(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        try {
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
                Transaction addTxn = snapshot
                    .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                    .build(engine);
                try {
                    addTxn.withDomainMetadataAdded(DOMAIN, CONFIG);
                    assertEquals(1L, addTxn.commit(engine));
                } finally {
                    addTxn.close();
                }
            }

            try (Snapshot mid = TableManager.loadSnapshot(engine, tablePath)) {
                Transaction removeTxn = mid
                    .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                    .build(engine);
                try {
                    removeTxn.withDomainMetadataRemoved(DOMAIN);
                    assertEquals(2L, removeTxn.commit(engine));
                } finally {
                    removeTxn.close();
                }
            }

            try (Snapshot after = TableManager.loadSnapshot(engine, tablePath)) {
                Optional<String> config = after.getDomainMetadata(engine, DOMAIN);
                assertFalse(config.isPresent());
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void withDomainMetadataAdded_failedCommitInvalidatesTransaction(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        try {
            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
                Transaction txn = snapshot
                    .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                    .build(engine);
                try {
                    txn.withDomainMetadataAdded("delta.rowTracking", "{\"rowIdHighWaterMark\":7}");
                    KernelException e =
                        assertThrows(KernelException.class, () -> txn.commit(engine));
                    assertTrue(
                        e.getMessage().contains("Cannot modify domains that start with 'delta.'"),
                        e.getMessage());

                    APIException alreadyCommitted =
                        assertThrows(APIException.class, () -> txn.commit(engine));
                    assertTrue(alreadyCommitted.getMessage().contains("already been committed"));
                } finally {
                    txn.close();
                }
            }
        } finally {
            engine.close();
        }
    }

    @Test
    void withRowTrackingHighWaterMark_commitsSystemDomain(
            @TempDir Path tempDir) throws IOException {
        String tablePath = Files.createDirectory(tempDir.resolve("row-tracking-table")).toString();
        Engine engine = DefaultEngine.create(tablePath);
        try {
            CreateTableTransactionBuilderImpl builder =
                new CreateTableTransactionBuilderImpl(
                    tablePath,
                    new StructType().add("id", IntegerType.INTEGER, true),
                    "Spark-Delta-IO");
            builder.withTableProperties(Map.of(
                "delta.feature.domainMetadata", "supported",
                "delta.feature.rowTracking", "supported"));
            try (Transaction createTxn = builder.build(engine)) {
                assertEquals(0L, createTxn.commit(engine));
            }

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
                Transaction txn = snapshot
                    .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                    .build(engine);
                try {
                    txn.withRowTrackingHighWaterMark(7);
                    assertEquals(1L, txn.commit(engine));
                } finally {
                    txn.close();
                }
            }

            String commit = Files.readString(
                Path.of(tablePath, "_delta_log", "00000000000000000001.json"));
            assertTrue(commit.contains("\"domain\":\"delta.rowTracking\""), commit);
            assertTrue(
                commit.contains("\"configuration\":\"{\\\"rowIdHighWaterMark\\\":7}\""),
                commit);
        } finally {
            engine.close();
        }
    }

    @Test
    void nativeUpdateReplacementErrorInvalidatesWithoutDoubleFree(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Runtime runtime = JnrEnv.runtime();
        AtomicInteger javaFrees = new AtomicInteger();
        AtomicInteger kernelConsumes = new AtomicInteger();
        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            OwnedHandle<Pointer> owner = syntheticOwner(runtime, javaFrees);
            JnrTransaction transaction = JnrTransaction.fromCommitterHandle(
                owner, (JnrEngine) engine, snapshot, null);
            ExternResultHandleExclusiveUpdateTableTransaction errorResult =
                transactionError(runtime, 5);

            assertThrows(KernelException.class, () -> transaction.replaceTxnForTest(
                "injected_transaction_replacement", pointer -> {
                    kernelConsumes.incrementAndGet();
                    return errorResult;
                }));
            APIException invalidated = assertThrows(
                APIException.class, () -> transaction.setDataChange(false));
            assertTrue(invalidated.getMessage().contains("no longer usable"));
            assertDoesNotThrow(transaction::close);
            assertDoesNotThrow(transaction::close);
        }

        assertEquals(1, kernelConsumes.get());
        assertEquals(0, javaFrees.get());
    }

    @Test
    void engineCloseBeforeCommitLeavesTransactionRetryable(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Engine engine = DefaultEngine.create(tablePath);
        Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
        Transaction transaction = snapshot
            .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
            .build(engine);

        engine.close();
        IllegalStateException first =
            assertThrows(IllegalStateException.class, () -> transaction.commit(engine));
        IllegalStateException retry =
            assertThrows(IllegalStateException.class, () -> transaction.commit(engine));
        assertFalse(first.getMessage().contains("already been committed"));
        assertFalse(retry.getMessage().contains("already been committed"));
        transaction.close();
        snapshot.close();
    }

    @Test
    void nativeCreateTableReplacementErrorInvalidatesWithoutDoubleFree(
            @TempDir Path tempDir) throws IOException {
        String tablePath = copyFixture(tempDir);
        Runtime runtime = JnrEnv.runtime();
        AtomicInteger javaFrees = new AtomicInteger();
        AtomicInteger kernelConsumes = new AtomicInteger();
        try (Engine engine = DefaultEngine.create(tablePath)) {
            OwnedHandle<Pointer> owner = syntheticOwner(runtime, javaFrees);
            var nativeTransaction =
                new io.delta.unified_kernel.internal.ffi.CreateTableTransactionImpl(
                    owner, ((JnrEngine) engine).unifiedEngine());
            JnrCreateTableTransaction transaction =
                new JnrCreateTableTransaction(nativeTransaction);
            ExternResultHandleExclusiveCreateTableTransaction errorResult =
                createTransactionError(runtime, 5);

            assertThrows(KernelException.class, () -> transaction.replaceTxnForTest(
                "injected_create_table_replacement", pointer -> {
                    kernelConsumes.incrementAndGet();
                    return errorResult;
                }));
            APIException invalidated = assertThrows(
                APIException.class, () -> transaction.commit(engine));
            assertTrue(invalidated.getMessage().contains("no longer usable"));
            assertDoesNotThrow(transaction::close);
            assertDoesNotThrow(transaction::close);
        }

        assertEquals(1, kernelConsumes.get());
        assertEquals(0, javaFrees.get());
    }

    private static OwnedHandle<Pointer> syntheticOwner(
            Runtime runtime, AtomicInteger javaFrees) {
        return OwnedHandle.acquire(
            Memory.allocateDirect(runtime, Long.BYTES),
            ignored -> javaFrees.incrementAndGet(),
            "synthetic transaction");
    }

    private static ExternResultHandleExclusiveUpdateTableTransaction transactionError(
            Runtime runtime, int etype) {
        ExternResultHandleExclusiveUpdateTableTransaction result =
            new ExternResultHandleExclusiveUpdateTableTransaction(runtime);
        Pointer error = Memory.allocateDirect(runtime, Integer.BYTES);
        error.putInt(0, etype);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error);
        return result;
    }

    private static ExternResultHandleExclusiveCreateTableTransaction createTransactionError(
            Runtime runtime, int etype) {
        ExternResultHandleExclusiveCreateTableTransaction result =
            new ExternResultHandleExclusiveCreateTableTransaction(runtime);
        Pointer error = Memory.allocateDirect(runtime, Integer.BYTES);
        error.putInt(0, etype);
        result.tag.set(ExternResult.TAG_ERR);
        result.body.set(error);
        return result;
    }
}
