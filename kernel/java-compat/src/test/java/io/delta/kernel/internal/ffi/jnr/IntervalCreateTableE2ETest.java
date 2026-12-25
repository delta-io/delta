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
import io.delta.kernel.TableManager;
import io.delta.kernel.Transaction;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.IntervalDayTimeType;
import io.delta.kernel.types.IntervalYearMonthType;
import io.delta.kernel.types.StructType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl;
import io.delta.kernel.util.JnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end regression test: create a table with interval columns through the JNR kernel path,
 * then reload it and assert the schema round-trips to the ANSI interval names the kernel persists
 * ("interval year to month" / "interval day to second"). Guards against the interval canonical
 * name regressing to a spelling the kernel does not use.
 */
@JnrOnly
class IntervalCreateTableE2ETest {

    private static final StructType SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("ym", IntervalYearMonthType.INTERVAL_YEAR_MONTH, true)
        .add("dt", IntervalDayTimeType.INTERVAL_DAY_TIME, true);

    @Test
    void kernelPersistsAnsiIntervalNameAndJavaRoundTripsIt(@TempDir Path tempDir) throws Exception {
        String path = Files.createDirectory(tempDir.resolve("jnr-interval-e2e")).toString();
        Engine engine = new JnrDefaultEngineSpi().builder(path).build();
        try {
            CreateTableTransactionBuilderImpl b =
                new CreateTableTransactionBuilderImpl(path, SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = b.build(engine)) {
                assertEquals(0L, txn.commit(engine));
            }

            try (Snapshot snapshot = TableManager.loadSnapshot(engine, path)) {
                assertEquals(0L, snapshot.getVersion());
                assertEquals(SCHEMA.toJson(), snapshot.getSchema().toJson());
                assertTrue(snapshot.getSchema().toJson().contains("interval year to month"));
                assertTrue(snapshot.getSchema().toJson().contains("interval day to second"));
            }
        } finally {
            engine.close();
        }
    }
}
