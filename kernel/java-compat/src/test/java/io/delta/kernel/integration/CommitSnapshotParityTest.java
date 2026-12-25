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

import static org.junit.jupiter.api.Assertions.*;

import java.nio.file.Path;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.BackendTestSupport;
import io.delta.kernel.Operation;
import io.delta.kernel.Snapshot;
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.TransactionCommitResult;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterable;

@BackendParameterized
class CommitSnapshotParityTest {
    @Test
    void postCommitSnapshotsOutliveResults(@TempDir Path directory) {
        String path = directory.toString();
        StructType schema = new StructType().add("id", LongType.LONG);
        try (Engine engine = BackendTestSupport.createEngine(path);
                Transaction create = TableManager.buildCreateTableTransaction(
                    path, schema, "test").build(engine);
                TransactionCommitResult created = create.commit(
                    engine, CloseableIterable.emptyIterable())) {
            create.close();
            try (Snapshot before = created.getPostCommitSnapshot().orElseThrow()) {
                created.close();
                assertEquals(0, before.getVersion());
                assertEquals(schema, before.getSchema());
                try (var builder = before.buildUpdateTableTransaction("test", Operation.WRITE);
                        Transaction update = builder.build(engine);
                        TransactionCommitResult updated = update.commit(
                            engine, CloseableIterable.emptyIterable())) {
                    update.close();
                    try (Snapshot after = updated.getPostCommitSnapshot().orElseThrow()) {
                        updated.close();
                        assertEquals(1, updated.getVersion());
                        assertEquals(1, after.getVersion());
                        assertEquals(schema, after.getSchema());
                    }
                }
            }
        }
    }
}
