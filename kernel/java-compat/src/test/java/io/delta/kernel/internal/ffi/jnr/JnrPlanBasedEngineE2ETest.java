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
import io.delta.kernel.Scan;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.types.IntegerType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;

import jnr.ffi.Pointer;

import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.hadoop.conf.Configuration;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import io.delta.unified_kernel.engine.PlanExecutorCapabilities;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.internal.ffi.jnr.JnrDefaultEngine;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.internal.ffi.jnr.transaction.CreateTableTransactionBuilderImpl;
import io.delta.kernel.nativeapi.CloseableIterator;
import io.delta.kernel.nativeapi.plans.PlanBasedEngine;
import io.delta.kernel.nativeapi.plans.PlanExecutor;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.MockFilesystemPlanExecutor;
import io.delta.kernel.util.TestResourceUtil;
import io.delta.kernel.proto.operation.OperationOuterClass.FileSlice;
import io.delta.kernel.proto.plan.PlanOuterClass.FileMeta;
import io.delta.kernel.proto.plan.PlanOuterClass.Plan;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * End-to-end tests for the JNR plan-based engine path.
 *
 * Each test constructs a {@link JnrPlanBasedEngine} from a mock {@link PlanExecutor}
 * and then uses it in E2E API calls
 */
@JnrOnly
class JnrPlanBasedEngineE2ETest {

    // A no-op executor: every method keeps its default (throwing) behavior. Used for tests that
    // only construct/close the engine without driving any operation.
    private static final PlanExecutor DUMMY_EXECUTOR = new PlanExecutor() {};

    private static final StructType WRITE_SCHEMA = new StructType()
        .add("id", IntegerType.INTEGER, false)
        .add("name", StringType.STRING, true);

    // === Construction E2E tests ============================================

    @Test
    void createMaterialized_constructsAndClosesCleanly(@TempDir Path tempDir) {
        // The materialized engine binds to a concrete table path at construction (its fallback
        // default engine materializes against that path), so pass a real (empty) directory.
        String tablePath = tempTablePath(tempDir);
        // close() is idempotent, so the try-with-resources cleanup is a no-op after the explicit
        // close below; it only guards against a leak if an assertion fails earlier.
        try (JnrPlanBasedEngine engine =
                JnrPlanBasedEngine.create(DUMMY_EXECUTOR, new JnrDefaultEngine(), tablePath)) {
            assertFalse(engine.isClosed(), "freshly built engine must not be closed");
            long materialized = engine.withMaterializedHandle(tablePath, Pointer::address);
            assertEquals(materialized, engine.withHandle(Pointer::address));

            engine.close();
            assertTrue(engine.isClosed(), "engine must report closed after close()");
            assertThrows(IllegalStateException.class,
                () -> engine.withMaterializedHandle(tablePath, handle -> null),
                "accessing the handle after close() must throw");
            assertThrows(IllegalStateException.class,
                () -> engine.withHandle(handle -> null),
                "pathless access after close() must throw");
        }
    }

    @Test
    void persistentEngineResourcesSupportCrossThreadUseAndClose(@TempDir Path tempDir)
            throws Exception {
        JnrPlanBasedEngine engine = JnrPlanBasedEngine.createWithoutFallback(DUMMY_EXECUTOR);
        AtomicReference<Throwable> failure = new AtomicReference<>();
        Thread worker = new Thread(() -> {
            try {
                boolean hasHandle = engine.withMaterializedHandle(
                    tempTablePath(tempDir), handle -> handle != null);
                assertTrue(hasHandle);
                engine.close();
            } catch (Throwable t) {
                failure.set(t);
            }
        }, "plan engine worker");

        try {
            worker.start();
            worker.join(5000);
            assertFalse(worker.isAlive(), "cross-thread engine operation did not finish");
            assertNull(failure.get());
            assertTrue(engine.isClosed());
        } finally {
            engine.close();
        }
    }

    @Test
    void createDefault_constructsLazilyAndClosesCleanly(@TempDir Path tempDir) {
        String tablePath = tempTablePath(tempDir);
        try (Engine engine = PlanBasedEngine.createDefault(DUMMY_EXECUTOR, new Configuration())) {
            assertFalse(engine.isClosed(), "freshly built engine must not be closed");
            JnrEngine jnrEngine = (JnrEngine) engine;
            assertThrows(IllegalStateException.class,
                () -> jnrEngine.withHandle(handle -> null));
            long materialized = jnrEngine.withMaterializedHandle(tablePath, Pointer::address);
            assertEquals(materialized, jnrEngine.withHandle(Pointer::address));

            engine.close();
            assertTrue(engine.isClosed(), "engine must report closed after close()");
            assertThrows(IllegalStateException.class,
                () -> jnrEngine.withMaterializedHandle(tablePath, handle -> null),
                "materializing the handle after close() must throw");
            assertThrows(IllegalStateException.class,
                () -> jnrEngine.withHandle(handle -> null),
                "pathless access after close() must throw");
        }
    }

    @Test
    void closingNeverMaterializedEngineIsIdempotent() {
        try (Engine engine = PlanBasedEngine.createDefault(DUMMY_EXECUTOR, new Configuration())) {
            engine.close();
            engine.close();
            assertTrue(engine.isClosed());
        }
    }

    // === loadSnapshot E2E tests ==========================

    @ParameterizedTest
    @EnumSource(value = PlanExecutorCapabilities.class, names = {"Full", "IoOnly"})
    void capabilitiesSelectProtocolMetadataPlan(PlanExecutorCapabilities capabilities) {
        MockFilesystemPlanExecutor files = new MockFilesystemPlanExecutor();
        AtomicReference<Plan> requestedPlan = new AtomicReference<>();
        UnsupportedOperationException stopped = new UnsupportedOperationException("captured plan");
        PlanExecutor executor = new PlanExecutor() {
            @Override
            public PlanExecutorCapabilities capabilities() {
                return capabilities;
            }

            @Override
            public CloseableIterator<FileMeta> listFiles(String url) {
                return files.listFiles(url);
            }

            @Override
            public CloseableIterator<byte[]> readBytes(List<FileSlice> slices) {
                return files.readBytes(slices);
            }

            @Override
            public FileMeta headFile(String url) {
                return files.headFile(url);
            }

            @Override
            public CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) {
                requestedPlan.set(plan);
                throw stopped;
            }
        };
        String tablePath = Path.of(TestResourceUtil.getResourcePath(
                JnrPlanBasedEngineE2ETest.class, "/basic_append/delta"))
            .toAbsolutePath().toString();
        // Stop at the callback boundary so this tests routing independently of a plan interpreter.
        try (Engine engine = PlanBasedEngine.createReadOnly(executor)) {
            KernelException thrown = assertThrows(KernelException.class,
                () -> TableManager.loadSnapshot(engine, tablePath));
            assertSame(stopped, thrown.getCause().getCause());
            Plan plan = requestedPlan.get();
            assertNotNull(plan);
            if (capabilities == PlanExecutorCapabilities.Full) {
                assertTrue(plan.getNodesCount() > 1, "expected a declarative replay plan");
            } else {
                assertEquals(1, plan.getNodesCount());
                assertTrue(plan.getNodes(0).getOp().hasScanJson());
            }
        }
    }

    @Test
    void loadSnapshot_surfacesExecutorFailure(@TempDir Path tempDir) {
        // Loading a snapshot begins with a file listing, so failing that op surfaces the executor
        // error through the engine.
        PlanExecutor failing = new PlanExecutor() {
            @Override
            public CloseableIterator<FileMeta> listFiles(String url) {
                throw new RuntimeException("mock executor boom");
            }
        };
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = PlanBasedEngine.createDefault(failing, new Configuration())) {
            // snapshot_builder_build does not propagate the engine-supplied message; the kernel
            // reports a generic error code only. It has no typed Java equivalent, so the
            // table-load boundary surfaces it as a generic KernelException carrying the low-level
            // RustKernelException as its cause.
            KernelException thrown = assertThrows(KernelException.class,
                () -> spi.loadSnapshot(engine, tempTablePath(tempDir)));
            assertNotNull(thrown.getMessage(), "expected error message from kernel");
            assertInstanceOf(RustKernelException.class, thrown.getCause());
        }
    }

    @Test
    void loadSnapshot_preservesIteratorInterruptCause() {
        InterruptedException interrupted = new InterruptedException("stop requested");
        MockFilesystemPlanExecutor delegate = new MockFilesystemPlanExecutor();
        PlanExecutor failing = new PlanExecutor() {
            @Override
            public CloseableIterator<FileMeta> listFiles(String url) {
                return delegate.listFiles(url);
            }

            @Override
            public CloseableIterator<byte[]> readBytes(List<FileSlice> files) {
                return new CloseableIterator<>() {
                    @Override
                    public boolean hasNext() {
                        throw new RuntimeException(interrupted);
                    }

                    @Override
                    public byte[] next() {
                        throw new AssertionError("next must not be called");
                    }

                    @Override
                    public void close() {}
                };
            }

            @Override
            public FileMeta headFile(String url) {
                return delegate.headFile(url);
            }

            @Override
            public CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) {
                return delegate.executeQuery(plan);
            }
        };

        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        String tablePath = Path.of(TestResourceUtil.getResourcePath(
                JnrPlanBasedEngineE2ETest.class, "/crc_full/delta"))
            .toAbsolutePath()
            .toString();
        try (Engine engine = PlanBasedEngine.createDefault(failing, new Configuration())) {
            UncheckedIOException thrown = assertThrows(
                UncheckedIOException.class, () -> spi.loadSnapshot(engine, tablePath));
            InterruptedIOException cause =
                assertInstanceOf(InterruptedIOException.class, thrown.getCause());
            assertEquals(interrupted, cause.getCause());
        }
    }

    /**
     * The executor is registered with full capabilities, so kernel replays protocol and metadata
     * through a multi-node relational plan.
     */
    @Test
    void loadSnapshot_sendsRelationalReplayPlanToFullCapabilityExecutor() {
        MockFilesystemPlanExecutor delegate = new MockFilesystemPlanExecutor();
        AtomicReference<Plan> relationalPlan = new AtomicReference<>();
        PlanExecutor recording = new PlanExecutor() {
            @Override
            public CloseableIterator<FileMeta> listFiles(String url) {
                return delegate.listFiles(url);
            }

            @Override
            public CloseableIterator<byte[]> readBytes(List<FileSlice> files) {
                return delegate.readBytes(files);
            }

            @Override
            public FileMeta headFile(String url) {
                return delegate.headFile(url);
            }

            @Override
            public CloseableIterator<VectorSchemaRoot> executeQuery(Plan plan) {
                if (plan.getNodesCount() > 1) {
                    relationalPlan.compareAndSet(null, plan);
                    throw new UnsupportedOperationException("relational plan observed");
                }
                return delegate.executeQuery(plan);
            }
        };

        // basic_append has no CRC file, so loading it requires protocol and metadata replay.
        String tablePath = Path.of(TestResourceUtil.getResourcePath(
                JnrPlanBasedEngineE2ETest.class, "/basic_append/delta"))
            .toAbsolutePath()
            .toString();
        JnrTableManagerSpi spi = new JnrTableManagerSpi();
        try (Engine engine = PlanBasedEngine.createDefault(recording, new Configuration())) {
            assertThrows(RuntimeException.class, () -> spi.loadSnapshot(engine, tablePath));
        }
        assertNotNull(relationalPlan.get(),
            "a full-capability executor must receive the relational replay plan");
    }

    @Test
    void loadSnapshot_withMockFilesystemPlanExecutor_readsBasicSnapshot() {
        // Use the crc_full fixture in order to avoid log replay (which uses a multi-node plan that
        // our mock plan executor doesn't implement). Full log replay is tested by E2E tests for
        // the actual executor implementations.
        String tablePath = Path.of(TestResourceUtil.getResourcePath(
                JnrPlanBasedEngineE2ETest.class, "/crc_full/delta"))
            .toAbsolutePath()
            .toString();
        try (Engine engine = PlanBasedEngine.createDefault(
                new MockFilesystemPlanExecutor(), new Configuration());
             Snapshot snapshot = TableManager.loadSnapshot(engine, tablePath)) {
            assertEquals(0, snapshot.getVersion());
            assertEquals(3, snapshot.getProtocol().getMinReaderVersion());
            assertEquals(7, snapshot.getProtocol().getMinWriterVersion());
            assertNotNull(snapshot.getSchema());
            assertEquals(List.of("id"), snapshot.getSchema().fieldNames());
        }
    }

    // === getScanPlan E2E tests ===========================================

    @Test
    void getScanPlan_withMockFilesystemPlanExecutor_returnsNonEmptyPlan() {
        String tablePath = Path.of(TestResourceUtil.getResourcePath(
                JnrPlanBasedEngineE2ETest.class, "/basic_append/delta"))
            .toAbsolutePath()
            .toString();
        try (JnrDefaultEngine defaultEngine = new JnrDefaultEngine();
             Engine planEngine = PlanBasedEngine.createDefault(
                 new MockFilesystemPlanExecutor(), new Configuration());
             Snapshot snapshot = TableManager.loadSnapshot(defaultEngine, tablePath);
             ScanBuilder scanBuilder = snapshot.getScanBuilder();
             Scan scan = scanBuilder.build()) {
            Optional<Plan> plan = scan.getScanPlan(planEngine);

            // Note: the actual execution of of the plan is tested by the E2E tests
            // for the actual executor implementations. Here, we just validate that
            // we can receive a non-empty plan.
            assertTrue(plan.isPresent(),
                "basic_append has files, so the scan plan must be present");
            assertTrue(plan.get().getNodesCount() > 0,
                "the scan plan must contain at least one plan node");
        }
    }

    // === write E2E tests =================================================

    @Test
    void createTable_delegatesCommitWriteToFallback(@TempDir Path tempDir) throws Exception {
        // The plan-based engine runs the PlanExecutor for reads/listing but delegates JSON commit
        // writes to the fallback engine (PlanBasedJsonHandler::write_json_file -> fallback). The
        // plan executor here lists/reads from the local filesystem but leaves writeBytes at its
        // default (throwing), so a successful commit -- and a commit file on disk -- proves the
        // write went through the fallback, not the plan executor's write path.
        String tablePath = tempTablePath(tempDir);
        try (Engine engine = PlanBasedEngine.createDefault(
                new MockFilesystemPlanExecutor(), new Configuration())) {
            CreateTableTransactionBuilderImpl builder =
                new CreateTableTransactionBuilderImpl(tablePath, WRITE_SCHEMA, "Spark-Delta-IO");
            try (Transaction txn = builder.build(engine)) {
                assertEquals(0L, txn.commit(engine),
                    "first commit on a fresh table should be version 0");
            }

            // The fallback wrote the commit JSON to the real filesystem.
            Path commitFile =
                Path.of(tablePath, "_delta_log", "00000000000000000000.json");
            assertTrue(Files.isRegularFile(commitFile),
                "fallback must have written the commit file at " + commitFile);
        }

        // Read back via the default engine because the mock plan executor can't support
        // multi-node log replay plans.
        try (JnrDefaultEngine readEngine = new JnrDefaultEngine();
             Snapshot snapshot = TableManager.loadSnapshot(readEngine, tablePath)) {
            assertEquals(0L, snapshot.getVersion());
            assertEquals(WRITE_SCHEMA.toJson(), snapshot.getSchema().toJson());
        }
    }

    // === helpers ===============================================================


    private static String tempTablePath(Path tempDir) {
        try {
            return Files.createTempDirectory(tempDir, "plan-e2e-").toAbsolutePath().toString();
        } catch (IOException e) {
            throw new UncheckedIOException(e);
        }
    }

}
