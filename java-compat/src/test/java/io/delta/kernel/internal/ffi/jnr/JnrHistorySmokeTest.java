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
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCTableIdentifier;

import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrHistorySpi;
import io.delta.kernel.internal.ffi.jnr.spi.JnrTableManagerSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.TestResourceUtil;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Instant;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;
import java.util.stream.Stream;

import kerneljvm.io.delta.storage.commit.Commit;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.TABLE_ID;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.catalogCommit;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.recordingUcClient;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.writeCatalogManagedCommit;
import static io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClientTest.writeCatalogManagedV0Table;

/**
 * End-to-end smoke test for the JNR backend's history path.
 * The tests verify the FFI marshalling round-trip against the Rust kernel
 * for the methods {@code getEarliestDeltaFile}, {@code getEarliestRecreatableCommit},
 * {@code latestVersionAsOf}, {@code firstVersionAfter}, and {@code getActiveCommitAtTimestamp}.
 */
@JnrOnly
class JnrHistorySmokeTest {

    private static final String BASIC_APPEND_PATH =
        TestResourceUtil.getResourcePath(JnrHistorySmokeTest.class, "/basic_append/delta");

    /** The table's {@code _delta_log/} directory -- the log root the kernel lists. */
    private static final String LOG_PATH = BASIC_APPEND_PATH + "/_delta_log";

    private static Stream<Optional<Long>> ratifiedVersions() {
        return Stream.of(Optional.empty(), Optional.of(0L));
    }

    @ParameterizedTest
    @MethodSource("ratifiedVersions")
    void getEarliestDeltaFile_returnsZero(Optional<Long> earliestRatifiedCommitVersion) {
        JnrHistorySpi history = new JnrHistorySpi();
        try (Engine engine = newJnrEngine()) {
            long earliest =
                history.getEarliestDeltaFile(engine, LOG_PATH, earliestRatifiedCommitVersion);
            assertEquals(0L, earliest,
                "basic_append's earliest published commit is version 0");
        }
    }

    @ParameterizedTest
    @MethodSource("ratifiedVersions")
    void getEarliestRecreatableCommit_returnsZero(Optional<Long> earliestRatifiedCommitVersion) {
        JnrHistorySpi history = new JnrHistorySpi();
        try (Engine engine = newJnrEngine()) {
            long earliest =
                history.getEarliestRecreatableCommit(
                    engine, LOG_PATH, earliestRatifiedCommitVersion);
            assertEquals(0L, earliest,
                "basic_append is reconstructable from commit 0 (0.json present, no checkpoint)");
        }
    }

    @ParameterizedTest(name = "mustBeRecreatable={0}")
    @ValueSource(booleans = {false, true})
    void latestVersionAsOf_returnsLatestCommit(boolean mustBeRecreatable) {
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            DeltaHistoryManager.Commit commit =
                JnrHistory.latestVersionAsOf(snapshot, Long.MAX_VALUE, mustBeRecreatable);
            assertEquals(1L, commit.getVersion(),
                "basic_append's latest commit is version 1");
            assertTrue(commit.getTimestamp() > 0L,
                "commit timestamp should be a positive epoch-millis value");
        }
    }

    @ParameterizedTest(name = "mustBeRecreatable={0}")
    @ValueSource(booleans = {false, true})
    void firstVersionAfter_returnsEarliestCommit(boolean mustBeRecreatable) {
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            DeltaHistoryManager.Commit commit =
                JnrHistory.firstVersionAfter(snapshot, 0L, mustBeRecreatable);
            assertEquals(0L, commit.getVersion(),
                "basic_append's first commit is version 0");
            assertTrue(commit.getTimestamp() > 0L,
                "commit timestamp should be a positive epoch-millis value");
        }
    }

    @Test
    void getActiveCommitAtTimestamp_usesRetainedEngine() {
        JnrHistorySpi history = new JnrHistorySpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH);
             JnrDefaultEngine unrelatedEngine = new JnrDefaultEngine()) {
            DeltaHistoryManager.Commit commit = history.getActiveCommitAtTimestamp(
                unrelatedEngine, snapshot, LOG_PATH, 0L,
                /* mustBeRecreatable = */ false,
                /* canReturnLastCommit = */ false,
                /* canReturnEarliestCommit = */ true,
                Collections.emptyList());
            assertEquals(0L, commit.getVersion());
            assertThrows(
                IllegalStateException.class,
                () -> unrelatedEngine.withHandle(pointer -> null));
        }
    }

    @Test
    void getActiveCommitAtTimestamp_usesCatalogCommitsFromSnapshot(@TempDir Path temp)
            throws Exception {
        Path table = temp.resolve("catalog_table");
        Path versionZero = writeCatalogManagedV0Table(table);
        Files.move(versionZero, table.resolve("_delta_log/00000000000000000000.json"));
        Commit versionOne = catalogCommit(1, writeCatalogManagedCommit(table, 1));
        AtomicReference<String> requestedTableId = new AtomicReference<>();
        UCClient ucClient = recordingUcClient(requestedTableId, List.of(versionOne), 1);
        UCCatalogManagedClient client = UCCatalogManagedClient.create(ucClient);

        try (Engine engine = new JnrDefaultEngineSpi().createForPath(table.toString());
             Snapshot snapshot = client.loadSnapshot(
                 engine, TABLE_ID, table.toString(),
                 new UCTableIdentifier("catalog", "schema", "table"),
                 Optional.empty(), Optional.empty())) {
            assertEquals(TABLE_ID, requestedTableId.get());
            List<ParsedCatalogCommitData> catalogCommits =
                snapshot.getLogSegment().getAllCatalogCommits();
            assertEquals(List.of(1L),
                catalogCommits.stream().map(ParsedCatalogCommitData::getVersion).toList());

            DeltaHistoryManager.Commit commit = new JnrHistorySpi().getActiveCommitAtTimestamp(
                engine, snapshot, table.resolve("_delta_log").toString(),
                snapshot.getTimestamp(engine),
                /* mustBeRecreatable = */ false,
                /* canReturnLastCommit = */ false,
                /* canReturnEarliestCommit = */ false,
                catalogCommits);
            assertEquals(1L, commit.getVersion(),
                "timestamp lookup should find the staged catalog commit from the snapshot");
        }
    }

    @ParameterizedTest(name = "mustBeRecreatable={0}")
    @ValueSource(booleans = {false, true})
    void latestVersionAsOf_beforeFirstCommit_throws(boolean mustBeRecreatable) {
        try (Engine engine = newJnrEngine();
            Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            assertThrows(RustKernelException.class,
                () -> JnrHistory.latestVersionAsOf(snapshot, 0L, mustBeRecreatable));
        }
    }

    /**
     * Cases for {@link #getActiveCommitAtTimestamp}. Exactly one of
     * {@code expectedVersion} / {@code expectedException} is non-null per row:
     * {@code expectedVersion} pins the returned commit version on the success
     * path, {@code expectedException} the thrown type on the failure path.
     */
    private static Stream<Arguments> getActiveCommitAtTimestampCases() {
        return Stream.of(
            Arguments.of("afterLatest_returnsLast",
                /* mustBeRecreatable */ false,
                Long.MAX_VALUE, /* canReturnLastCommit */ true,
                /* canReturnEarliestCommit */ false, Collections.emptyList(),
                /* expectedVersion */ 1L, /* expectedException */ null),
            Arguments.of("beforeEarliest_returnsEarliest",
                /* mustBeRecreatable */ true,
                0L, /* canReturnLastCommit */ false,
                /* canReturnEarliestCommit */ true, Collections.emptyList(),
                /* expectedVersion */ 0L, /* expectedException */ null),
            Arguments.of("beforeEarliest_throwsKernelError",
                /* mustBeRecreatable */ true,
                0L, /* canReturnLastCommit */ false,
                /* canReturnEarliestCommit */ false, Collections.emptyList(),
                // getActiveCommitAtTimestamp is a public boundary: the low-level Rust error is
                // translated to a typed KernelException before it escapes.
                /* expectedVersion */ null, KernelException.class),
            Arguments.of("afterLatest_cannotReturnLast_throwsKernelError",
                /* mustBeRecreatable */ false,
                Long.MAX_VALUE, /* canReturnLastCommit */ false,
                /* canReturnEarliestCommit */ false, Collections.emptyList(),
                /* expectedVersion */ null, KernelException.class));
    }

    @ParameterizedTest(name = "{0}")
    @MethodSource("getActiveCommitAtTimestampCases")
    void getActiveCommitAtTimestamp(
            String name,
            boolean mustBeRecreatable,
            long timestampMillis,
            boolean canReturnLastCommit,
            boolean canReturnEarliestCommit,
            List<?> catalogCommits,
            Long expectedVersion,
            Class<? extends Throwable> expectedException) {
        JnrHistorySpi history = new JnrHistorySpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            if (expectedException != null) {
                assertThrows(expectedException,
                    () -> history.getActiveCommitAtTimestamp(
                        engine, snapshot, LOG_PATH, timestampMillis,
                        mustBeRecreatable, canReturnLastCommit, canReturnEarliestCommit,
                        catalogCommits));
            } else {
                DeltaHistoryManager.Commit commit = history.getActiveCommitAtTimestamp(
                    engine, snapshot, LOG_PATH, timestampMillis,
                    mustBeRecreatable, canReturnLastCommit, canReturnEarliestCommit,
                    catalogCommits);
                assertEquals(expectedVersion.longValue(), commit.getVersion(),
                    "expected commit version " + expectedVersion);
            }
        }
    }

    @Test
    void getActiveCommitAtTimestamp_afterLatest_throwsJavaKernelMessage() {
        JnrHistorySpi history = new JnrHistorySpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            long latestTimestamp = snapshot.getTimestamp(engine);
            // A timestamp equal to the latest commit's is not "after" it.
            DeltaHistoryManager.Commit latest = history.getActiveCommitAtTimestamp(
                engine, snapshot, LOG_PATH, latestTimestamp,
                /* mustBeRecreatable = */ false,
                /* canReturnLastCommit = */ false,
                /* canReturnEarliestCommit = */ false,
                Collections.emptyList());
            assertEquals(snapshot.getVersion(), latest.getVersion());

            long requested = latestTimestamp + 1000L;
            KernelException e = assertThrows(KernelException.class,
                () -> history.getActiveCommitAtTimestamp(
                    engine, snapshot, LOG_PATH, requested,
                    /* mustBeRecreatable = */ false,
                    /* canReturnLastCommit = */ false,
                    /* canReturnEarliestCommit = */ false,
                    Collections.emptyList()));
            // Java Kernel's DeltaErrors.timestampAfterLatestCommit.
            assertEquals(
                BASIC_APPEND_PATH + ": The provided timestamp " + requested + " ms ("
                    + Instant.ofEpochMilli(requested) + ") is after the latest available version "
                    + snapshot.getVersion() + ". Please use a timestamp less than or equal to "
                    + latestTimestamp
                    + " ms (" + Instant.ofEpochMilli(latestTimestamp) + ").",
                e.getMessage());
        }
    }

    @ParameterizedTest(name = "mustBeRecreatable={0}")
    @ValueSource(booleans = {false, true})
    void getActiveCommitAtTimestamp_beforeEarliest_throwsJavaKernelMessage(
            boolean mustBeRecreatable) {
        JnrHistorySpi history = new JnrHistorySpi();
        try (Engine engine = newJnrEngine();
             Snapshot snapshot = new JnrTableManagerSpi().loadSnapshot(engine, BASIC_APPEND_PATH)) {
            // The returns-earliest path supplies the earliest commit the message must name.
            DeltaHistoryManager.Commit earliest = history.getActiveCommitAtTimestamp(
                engine, snapshot, LOG_PATH, 0L, mustBeRecreatable,
                /* canReturnLastCommit = */ false,
                /* canReturnEarliestCommit = */ true,
                Collections.emptyList());
            assertEquals(0L, earliest.getVersion());

            KernelException e = assertThrows(KernelException.class,
                () -> history.getActiveCommitAtTimestamp(
                    engine, snapshot, LOG_PATH, 0L, mustBeRecreatable,
                    /* canReturnLastCommit = */ false,
                    /* canReturnEarliestCommit = */ false,
                    Collections.emptyList()));
            // Java Kernel's DeltaErrors.timestampBeforeFirstAvailableCommit.
            assertEquals(
                BASIC_APPEND_PATH + ": The provided timestamp 0 ms (" + Instant.ofEpochMilli(0L)
                    + ") is before the earliest available version 0. Please use a timestamp "
                    + "greater than or equal to " + earliest.getTimestamp() + " ms ("
                    + Instant.ofEpochMilli(earliest.getTimestamp()) + ").",
                e.getMessage());
        }
    }

    private static Engine newJnrEngine() {
        return new JnrDefaultEngineSpi().createForPath(BASIC_APPEND_PATH);
    }
}
