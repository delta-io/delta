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

package io.delta.kernel.internal;

import io.delta.kernel.commit.Committer;
import io.delta.kernel.internal.actions.Format;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.metrics.SnapshotQueryContext;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.Optional;

import io.delta.kernel.internal.jvm.JvmCommitterFactory;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Tests the direct-construction (9-arg) {@link SnapshotImpl} constructor, which builds a
 * {@code kerneljvm} SnapshotImpl and delegates to it rather than wrapping a backend
 * {@link io.delta.kernel.Snapshot}. This path is backend-independent (always kerneljvm), so
 * the test is not {@code @BackendParameterized}.
 */
public class SnapshotImplDirectTest {

    private static final String DATA_PATH = "file:/tmp/direct-snapshot-test";

    private static StructType schema() {
        return new StructType()
                .add("id", IntegerType.INTEGER, false)
                .add("name", StringType.STRING, true);
    }

    private static Metadata metadata(StructType schema) {
        return new Metadata(
                "uuid-direct",
                Optional.empty(),
                Optional.empty(),
                new Format(),
                schema.toJson(),
                schema,
                Collections.singletonList("id"),
                Optional.of(1234L),
                Collections.singletonMap("delta.appendOnly", "true"));
    }

    private static SnapshotImpl directSnapshot(Committer committer) {
        StructType schema = schema();
        return new SnapshotImpl(
                DATA_PATH,
                7L,
                /* lazyLogSegment */ null,
                /* logReplay */ null,
                new Protocol(1, 2),
                metadata(schema),
                committer,
                SnapshotQueryContext.forVersionSnapshot(DATA_PATH, 7L),
                Optional.empty());
    }

    @Test
    void residencyTransitionsAreUnsupportedForJvmSnapshot() {
        SnapshotImpl snapshot = directSnapshot(null);
        assertThrows(UnsupportedOperationException.class, snapshot::externalize);
        assertThrows(UnsupportedOperationException.class, snapshot::internalize);
        boolean[] invoked = {false};
        var failure = assertThrows(UnsupportedOperationException.class,
            () -> snapshot.internalize(resident -> {
                invoked[0] = true;
                return resident.getVersion();
            }));
        assertEquals("Snapshot.internalize(operation) is not supported by this backend",
            failure.getMessage());
        assertFalse(invoked[0]);
        assertEquals(7L, snapshot.getVersion());
        assertThrows(NullPointerException.class, () -> snapshot.internalize(null));
    }

    @Test
    void exposesKernelBackedGetters() {
        SnapshotImpl snapshot = directSnapshot(null);

        assertEquals(7L, snapshot.getVersion());
        assertEquals(schema(), snapshot.getSchema());
        assertEquals(1, snapshot.getProtocol().getMinReaderVersion());
        assertEquals(2, snapshot.getProtocol().getMinWriterVersion());
        assertEquals("uuid-direct", snapshot.getMetadata().getId());
        assertEquals(DATA_PATH, snapshot.getPath());
        assertEquals(DATA_PATH, snapshot.getDataPath());
        assertEquals(DATA_PATH + "/_delta_log", snapshot.getLogPath());
        assertEquals(Collections.singletonList("id"), snapshot.getPartitionColumnNames());
        assertEquals("true", snapshot.getTableProperties().get("delta.appendOnly"));
        // A directly-constructed snapshot delegates to a kernel-backed backend Snapshot.
        assertNotNull(snapshot.getDelegate());
        // No CRC source in direct mode.
        assertFalse(snapshot.getNumOfFilesOpt().isPresent());
        assertFalse(snapshot.getNumDeltaFilesOpt().isPresent());
        assertFalse(snapshot.getTotalDeltaFilesByteSizeOpt().isPresent());
        assertFalse(snapshot.getCurrentCrcInfo().isPresent());
    }

    @Test
    void getCommitterRoundTripsTheKernelDelegate() {
        // kerneljvm Committer is a functional interface (single commit method); a lambda
        // gives us a delegate identity to assert getCommitter() wraps it back to the same one.
        kerneljvm.io.delta.kernel.commit.Committer kernelCommitter =
                (engine, rows, commitMetadata) -> {
                    throw new UnsupportedOperationException("not invoked in this test");
                };

        SnapshotImpl snapshot = directSnapshot(JvmCommitterFactory.wrap(kernelCommitter));

        Committer committer = snapshot.getCommitter();
        assertSame(kernelCommitter, JvmCommitterFactory.unwrapOrNull(committer));
    }

    @Test
    void getCommitterIsNullWhenNoneSupplied() {
        assertNull(directSnapshot(null).getCommitter());
    }

    @Test
    void engineAndLogReplayGettersThrowInDirectMode() {
        SnapshotImpl snapshot = directSnapshot(null);

        assertThrows(UnsupportedOperationException.class, snapshot::getScanBuilder);
        assertThrows(UnsupportedOperationException.class, () -> snapshot.getDomainMetadata("d"));
        assertThrows(UnsupportedOperationException.class, snapshot::getLogSegment);
        assertThrows(UnsupportedOperationException.class, snapshot::getClusteringColumnInfos);
        assertThrows(UnsupportedOperationException.class, () -> snapshot.getTimestamp(null));
    }

    @Test
    void closeIsNoOpInDirectMode() {
        // No backend / native resource underneath; close() must not throw.
        directSnapshot(null).close();
    }

    @Test
    void rejectsNullRequiredArgs() {
        StructType schema = schema();
        Metadata metadata = metadata(schema);
        Protocol protocol = new Protocol(1, 2);
        SnapshotQueryContext ctx = SnapshotQueryContext.forVersionSnapshot(DATA_PATH, 0L);

        assertThrows(
                NullPointerException.class,
                () -> new SnapshotImpl(
                        null, 0L, null, null, protocol, metadata, null, ctx, Optional.empty()));
        assertThrows(
                NullPointerException.class,
                () -> new SnapshotImpl(
                        DATA_PATH, 0L, null, null, null, metadata, null, ctx, Optional.empty()));
        assertThrows(
                NullPointerException.class,
                () -> new SnapshotImpl(
                        DATA_PATH, 0L, null, null, protocol, null, null, ctx, Optional.empty()));
        assertThrows(
                NullPointerException.class,
                () -> new SnapshotImpl(
                        DATA_PATH, 0L, null, null, protocol, metadata, null, null,
                        Optional.empty()));
    }
}
