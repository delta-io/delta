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

import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.metrics.SnapshotQueryContext;
import io.delta.kernel.internal.metrics.SnapshotReportImpl;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.metrics.SnapshotReport;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.FileStatus;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * Unit tests for the kerneljvm-backed value-type dropins, which need no native lib.
 * {@code AddFile.SCHEMA_WITHOUT_STATS} / {@code AddFile.toRow()} are covered by
 * {@code AddFileTest}.
 *
 * <p>Also covers {@code Snapshot.getLatestTransactionVersion} -- the Kernel equivalent of V1's
 * {@code OptimisticTransaction.txnVersion(id)}, used by the DSv2 streaming sink to skip an
 * already-committed epoch -- for the two legs of its delegation shim that live on the
 * source-compiled dropin classpath: the {@link Snapshot} interface default (throws for a
 * backend that does not override it) and the dropin {@link SnapshotImpl} (forwards verbatim to
 * its backend delegate). The JVM-backend leg
 * ({@code io.delta.kernel.internal.jvm.JvmSnapshot} -> kerneljvm) is not exercised here.
 */
@BackendParameterized
public class V2StreamingDropinTest {

    /** Wrapper engine: {@code close()} is the sole abstract method, so a no-op lambda suffices. */
    private static final Engine ENGINE = () -> { };

    @Test
    void pathRoundTripsStringForm() {
        Path path = new Path("s3://bucket/tbl/_delta_log");
        assertEquals("s3://bucket/tbl/_delta_log", path.toString());
        assertNotNull(path.toJavaKernel());
        assertEquals(path, Path.fromJavaKernel(path.toJavaKernel()));
        assertNull(Path.fromJavaKernel(null));
    }

    @Test
    void pathConstructorRejectsNull() {
        // Matches the Java kernel reference: Path.checkPathArg rejects a null string with
        // IllegalArgumentException (the pre-port wrapper incidentally threw NPE via requireNonNull).
        assertThrows(IllegalArgumentException.class, () -> new Path((String) null));
    }

    @Test
    void snapshotReportForSuccessCarriesResolvedVersion() {
        SnapshotQueryContext ctx = SnapshotQueryContext.forVersionSnapshot("/tbl", 7L);
        ctx.setResolvedVersion(7L);
        SnapshotReport report = SnapshotReportImpl.forSuccess(ctx);
        assertNotNull(report);
        assertNotNull(report.unwrap());
        assertEquals(Optional.of(7L), report.getVersion());
    }

    @Test
    void logSegmentWrapNullReturnsNull() {
        assertNull(LogSegment.wrap(null));
    }

    @Test
    void logSegmentEightArgRoundTripsGetters() {
        Path logPath = new Path("file:/tbl/_delta_log");
        FileStatus delta0 = FileStatus.of(
            "file:/tbl/_delta_log/00000000000000000000.json", 10L, 100L);
        LogSegment seg = new LogSegment(
            logPath,
            0L,
            Collections.singletonList(delta0),  // deltas
            Collections.emptyList(),             // compactions
            Collections.emptyList(),             // checkpoints
            delta0,                              // deltaAtEndVersion
            Optional.empty(),                    // lastSeenChecksum
            Optional.of(0L));                    // maxPublishedDeltaVersion

        assertEquals(0L, seg.getVersion());
        assertEquals(logPath, seg.getLogPath());
        assertEquals(1, seg.getDeltas().size());
        // Confirms deltas is read from the deltas list, not transposed with compactions.
        assertEquals(delta0, seg.getDeltas().get(0));
        assertTrue(seg.getCompactions().isEmpty());
        assertTrue(seg.getCheckpoints().isEmpty());
        assertEquals(delta0, seg.getDeltaFileAtEndVersion());
        assertEquals(Optional.empty(), seg.getLastSeenChecksum());
        assertEquals(Optional.of(0L), seg.getMaxPublishedDeltaVersion());
        assertEquals(seg.getVersion(), LogSegment.wrap(seg.unwrap()).getVersion());
    }

    @Test
    void logSegmentConstructorRejectsNullLogPath() {
        assertThrows(NullPointerException.class,
            () -> new LogSegment(null, 0L, null, null, null, null, null, null));
    }

    @Test
    void logSegmentConstructorRejectsNullDeltasList() {
        // logPath is valid here, so the null deltas list trips the wrapper's own guard.
        Path logPath = new Path("file:/tbl/_delta_log");
        assertThrows(NullPointerException.class,
            () -> new LogSegment(logPath, 0L, null, Collections.emptyList(),
                Collections.emptyList(), null, Optional.empty(), Optional.empty()));
    }

    @Test
    void getLatestTransactionVersionInterfaceDefaultThrowsForNonOverridingBackend() {
        // A backend that does not override getLatestTransactionVersion (the native/FFI case)
        // reaches the interface default, which must fail loudly rather than return a wrong value.
        Snapshot backend = new StubSnapshot();

        UnsupportedOperationException ex = assertThrows(
            UnsupportedOperationException.class,
            () -> backend.getLatestTransactionVersion(ENGINE, "app-1"));

        assertTrue(ex.getMessage().contains("getLatestTransactionVersion"),
            "Message must name the unsupported method. Got: " + ex.getMessage());
        assertTrue(ex.getMessage().contains("delta.kernel.engine=jvm"),
            "Message must hint at the JVM backend that does surface it. Got: " + ex.getMessage());
    }

    @Test
    void getLatestTransactionVersionForwardsToDelegatePreservingArgsAndResult() {
        AtomicReference<Engine> seenEngine = new AtomicReference<>();
        AtomicReference<String> seenAppId = new AtomicReference<>();
        Snapshot backend = new StubSnapshot() {
            @Override
            public Optional<Long> getLatestTransactionVersion(
                    Engine engine, String applicationId) {
                seenEngine.set(engine);
                seenAppId.set(applicationId);
                return Optional.of(42L);
            }
        };

        SnapshotImpl wrapper = new SnapshotImpl(backend);

        assertEquals(Optional.of(42L),
            wrapper.getLatestTransactionVersion(ENGINE, "stream-q"),
            "Wrapper must return the delegate's result unchanged.");
        assertSame(ENGINE, seenEngine.get(), "engine must pass through to the delegate unchanged");
        assertEquals("stream-q", seenAppId.get(),
            "applicationId must pass through to the delegate unchanged");
    }

    @Test
    void getLatestTransactionVersionForwardsEmptyResult() {
        // An application id that has never committed a SetTransaction yields empty; the wrapper
        // must not turn that into a spurious present value.
        Snapshot backend = new StubSnapshot() {
            @Override
            public Optional<Long> getLatestTransactionVersion(
                    Engine engine, String applicationId) {
                return Optional.empty();
            }
        };

        assertFalse(
            new SnapshotImpl(backend).getLatestTransactionVersion(ENGINE, "never-committed")
                .isPresent(),
            "Wrapper must preserve an empty (never-committed) result.");
    }

    /**
     * Minimal backend {@link Snapshot} implementing only the abstract interface methods; every
     * getter irrelevant to these tests throws. It deliberately does NOT override
     * {@code getLatestTransactionVersion}, so a bare instance exercises the interface default.
     * The forwarding tests subclass it to supply a recording override.
     */
    private static class StubSnapshot implements Snapshot {
        @Override public long getVersion() { throw new UnsupportedOperationException(); }
        @Override public StructType getSchema() { throw new UnsupportedOperationException(); }
        @Override public List<String> getPartitionColumnNames() { return Collections.emptyList(); }
        @Override public Optional<String> getDomainMetadata(Engine e, String d) {
            return Optional.empty();
        }
        @Override public Optional<String> getDomainMetadata(String d) { return Optional.empty(); }
        @Override public Protocol getProtocol() { throw new UnsupportedOperationException(); }
        @Override public Metadata getMetadata() { throw new UnsupportedOperationException(); }
        @Override public Map<String, String> getTableProperties() { return Collections.emptyMap(); }
        @Override public ScanBuilder getScanBuilder() { throw new UnsupportedOperationException(); }
        @Override public String getPath() { throw new UnsupportedOperationException(); }
        @Override public String getLogPath() { throw new UnsupportedOperationException(); }
        @Override public long getTimestamp(Engine e) { throw new UnsupportedOperationException(); }
        @Override public void close() { }
    }
}
