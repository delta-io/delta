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

import io.delta.kernel.ColumnDefault;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Path;
import java.util.Map;

import io.delta.kernel.exceptions.APIException;
import io.delta.kernel.util.FixtureSeeder;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@JnrOnly
class JnrTransactionColumnDefaultTest {

    private static final String BASIC_APPEND_FIXTURE =
        TestResourceUtil.getResourcePath(
            JnrTransactionColumnDefaultTest.class, "/basic_append/delta");

    private static final String COLUMN_DEFAULTS_FIXTURE =
        TestResourceUtil.getResourcePath(
            JnrTransactionColumnDefaultTest.class, "/table_with_column_defaults/delta");

    private static String copyBasicAppendFixture(Path tempDir) throws IOException {
        return FixtureSeeder.copyDirectory(
            BASIC_APPEND_FIXTURE, tempDir.resolve("basic_append/delta"));
    }

    private static String copyColumnDefaultsFixture(Path tempDir) throws IOException {
        return FixtureSeeder.copyDirectory(
            COLUMN_DEFAULTS_FIXTURE, tempDir.resolve("table_with_column_defaults/delta"));
    }

    @Test
    void getTopLevelColumnDefaults_returnsUnmodifiableSeededMap(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyColumnDefaultsFixture(tempDir);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            Transaction txn = snapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            try {
                Map<String, ColumnDefault> defaults = txn.getTopLevelColumnDefaults(engine);
                assertEquals(3, defaults.size());
                assertTrue(defaults.containsKey("status"));
                assertEquals("'pending'", defaults.get("status").getRawSql());
                assertThrows(UnsupportedOperationException.class,
                    () -> defaults.put("other", new ColumnDefault("0")));
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void getTopLevelColumnDefaults_returnsEmptyMapWithoutFeature(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyBasicAppendFixture(tempDir);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            Transaction txn = snapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            try {
                assertTrue(txn.getTopLevelColumnDefaults(engine).isEmpty());
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void getTopLevelColumnDefaults_returnsMultipleDefaults(@TempDir Path tempDir)
            throws IOException {
        String tablePath = copyColumnDefaultsFixture(tempDir);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            Transaction txn = snapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            try {
                Map<String, ColumnDefault> defaults = txn.getTopLevelColumnDefaults(engine);
                assertEquals(3, defaults.size());
                assertEquals("'pending'", defaults.get("status").getRawSql());
                assertEquals("current_timestamp()", defaults.get("ts").getRawSql());
                assertEquals("4.95", defaults.get("amount").getRawSql());
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void getTopLevelColumnDefaults_usesRetainedEngine(@TempDir Path tempDir) throws IOException {
        String tablePath = copyColumnDefaultsFixture(tempDir);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath);
             JnrDefaultEngine unrelatedEngine = new JnrDefaultEngine()) {
            Transaction txn = snapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            try {
                assertEquals(3, txn.getTopLevelColumnDefaults(unrelatedEngine).size());
                assertThrows(
                    IllegalStateException.class,
                    () -> unrelatedEngine.withHandle(pointer -> null));
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void ackColumnDefaults_doesNotConsumeHandle(@TempDir Path tempDir) throws IOException {
        String tablePath = copyColumnDefaultsFixture(tempDir);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            long oldVersion = snapshot.getVersion();
            Transaction txn = snapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            try {
                assertEquals(3, txn.getTopLevelColumnDefaults(engine).size());
                txn.ackColumnDefaults();
                assertEquals(oldVersion + 1, txn.commit(engine));
            } finally {
                txn.close();
            }
        }
    }

    @Test
    void columnDefaultMethods_failAfterCloseAndCommit(@TempDir Path tempDir) throws IOException {
        String tablePath = copyColumnDefaultsFixture(tempDir);

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot closedSnapshot = TableManager.loadSnapshot(engine, tablePath)) {
            Transaction closedTxn = closedSnapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            closedTxn.close();
            assertThrows(APIException.class, closedTxn::ackColumnDefaults);
            assertThrows(APIException.class, () -> closedTxn.getTopLevelColumnDefaults(engine));
        }

        try (Engine engine = DefaultEngine.create(tablePath);
             Snapshot committedSnapshot = TableManager.loadSnapshot(engine, tablePath)) {
            Transaction committedTxn = committedSnapshot
                .buildUpdateTableTransaction("Spark-Delta-IO", Operation.WRITE)
                .build(engine);
            try {
                committedTxn.commit(engine);
                assertThrows(APIException.class, committedTxn::ackColumnDefaults);
                assertThrows(
                    APIException.class,
                    () -> committedTxn.getTopLevelColumnDefaults(engine));
            } finally {
                committedTxn.close();
            }
        }
    }

}
