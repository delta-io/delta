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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.internal.ffi.jnr.JnrUCCatalogManagedClient;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.internal.jvm.spi.JvmDefaultEngineSpi;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.VersionToLoadAfterLatestCommitException;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;
import io.delta.kernel.unitycatalog.UCLoadCommitRangeOptions;
import io.delta.kernel.unitycatalog.UCTableIdentifier;
import kerneljvm.io.delta.storage.commit.GetCommitsResponse;
import kerneljvm.io.delta.storage.commit.uccommitcoordinator.UCClient;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicInteger;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertThrowsExactly;

/** Exercises both UC adapters explicitly, independent of the process-wide backend selection. */
@JnrOnly
class UCCatalogVersionBoundsTest {
    private static final String TABLE_ID = "1a2b3c4d-5e6f-4a7b-8c9d-0e1f2a3b4c5d";
    private static final UCTableIdentifier IDENTIFIER =
        new UCTableIdentifier("catalog", "schema", "table");

    @ParameterizedTest
    @EnumSource(KernelBackend.class)
    void futureSnapshotVersionsKeepTheirType(KernelBackend backend, @TempDir Path table) {
        AtomicInteger catalogCalls = new AtomicInteger();
        UCCatalogManagedClient client = client(backend, catalogCalls, 0L);
        try (Engine engine = engine(backend, table)) {
            for (long version : new long[] {1L, 5L}) {
                VersionToLoadAfterLatestCommitException error = assertThrowsExactly(
                    VersionToLoadAfterLatestCommitException.class,
                    () -> client.loadSnapshot(engine, TABLE_ID, table.toString(), IDENTIFIER,
                        Optional.of(version), Optional.empty()));
                assertInstanceOf(KernelException.class, error);
                assertEquals("[" + TABLE_ID + "] Cannot load table version " + version
                    + " as the latest version ratified by UC is 0", error.getMessage());
            }
        }
        assertEquals(2, catalogCalls.get(), "each request must use one catalog response");
    }

    @ParameterizedTest
    @EnumSource(KernelBackend.class)
    void futureRangeBoundariesKeepTheirType(KernelBackend backend, @TempDir Path table) {
        AtomicInteger catalogCalls = new AtomicInteger();
        UCCatalogManagedClient client = client(backend, catalogCalls, 0L);
        try (Engine engine = engine(backend, table)) {
            for (long version : new long[] {1L, 5L}) {
                VersionToLoadAfterLatestCommitException startError = assertThrowsExactly(
                    VersionToLoadAfterLatestCommitException.class,
                    () -> client.loadCommitRange(engine, TABLE_ID, table.toString(), IDENTIFIER,
                        new UCLoadCommitRangeOptions(
                            Optional.of(version), Optional.empty(), Optional.empty(),
                            Optional.empty(), Optional.empty(), Optional.empty())));
                assertEquals("[" + TABLE_ID + "] Cannot load commit range with start version "
                    + version + " as the latest version ratified by UC is 0",
                    startError.getMessage());

                VersionToLoadAfterLatestCommitException endError = assertThrowsExactly(
                    VersionToLoadAfterLatestCommitException.class,
                    () -> client.loadCommitRange(engine, TABLE_ID, table.toString(), IDENTIFIER,
                        new UCLoadCommitRangeOptions(
                            Optional.of(0L), Optional.empty(), Optional.of(version),
                            Optional.empty(), Optional.empty(), Optional.empty())));
                assertEquals("[" + TABLE_ID + "] Cannot load commit range with end version "
                    + version + " as the latest version ratified by UC is 0",
                    endError.getMessage());
            }
        }
        assertEquals(4, catalogCalls.get());
    }

    @ParameterizedTest
    @EnumSource(KernelBackend.class)
    void malformedRequestsRemainIllegalArguments(KernelBackend backend, @TempDir Path table) {
        AtomicInteger catalogCalls = new AtomicInteger();
        UCCatalogManagedClient client = client(backend, catalogCalls, 0L);
        try (Engine engine = engine(backend, table)) {
            assertThrowsExactly(IllegalArgumentException.class,
                () -> client.loadSnapshot(engine, TABLE_ID, table.toString(), IDENTIFIER,
                    Optional.of(-1L), Optional.empty()));
            assertThrowsExactly(IllegalArgumentException.class,
                () -> client.loadSnapshot(engine, TABLE_ID, table.toString(), IDENTIFIER,
                    Optional.of(1L), Optional.of(1L)));
            assertThrowsExactly(IllegalArgumentException.class,
                () -> client.loadCommitRange(engine, TABLE_ID, table.toString(), IDENTIFIER,
                    new UCLoadCommitRangeOptions(
                        Optional.of(1L), Optional.empty(), Optional.of(0L), Optional.empty(),
                        Optional.empty(), Optional.empty())));
            assertThrowsExactly(IllegalArgumentException.class,
                () -> client.loadCommitRange(engine, TABLE_ID, table.toString(), IDENTIFIER,
                    new UCLoadCommitRangeOptions(
                        Optional.of(1L), Optional.of(1L), Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.empty())));
            assertThrowsExactly(IllegalArgumentException.class,
                () -> client.loadCommitRange(engine, TABLE_ID, table.toString(), IDENTIFIER,
                    new UCLoadCommitRangeOptions(
                        Optional.of(0L), Optional.empty(), Optional.of(1L), Optional.of(1L),
                        Optional.empty(), Optional.empty())));
            assertThrowsExactly(IllegalArgumentException.class,
                () -> client.loadCommitRange(engine, TABLE_ID, table.toString(), IDENTIFIER,
                    new UCLoadCommitRangeOptions(
                        Optional.empty(), Optional.empty(), Optional.empty(), Optional.empty(),
                        Optional.empty(), Optional.empty())));
        }
        assertEquals(0, catalogCalls.get(), "invalid arguments must fail before contacting UC");
    }

    @ParameterizedTest
    @EnumSource(KernelBackend.class)
    void rangeFlagsControlWhenMissingCommitsFail(KernelBackend backend, @TempDir Path table)
            throws Exception {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        Files.writeString(log.resolve("00000000000000000000.json"), "{}\n");
        Files.writeString(log.resolve("00000000000000000002.json"), "{}\n");
        AtomicInteger catalogCalls = new AtomicInteger();
        UCCatalogManagedClient client = client(backend, catalogCalls, 2L);
        Class<? extends RuntimeException> gapErrorType = backend == KernelBackend.JNR
            ? InvalidTableException.class : KernelException.class;
        try (Engine engine = engine(backend, table)) {
            for (boolean validation : new boolean[] {true, false}) {
                for (boolean failOnDataLoss : new boolean[] {true, false}) {
                    UCLoadCommitRangeOptions options = new UCLoadCommitRangeOptions(
                        Optional.of(0L), Optional.empty(), Optional.of(2L), Optional.empty(),
                        Optional.of(validation), Optional.of(failOnDataLoss));
                    if (validation) {
                        assertThrows(gapErrorType,
                            () -> client.loadCommitRange(
                                engine, TABLE_ID, table.toString(), IDENTIFIER, options));
                        continue;
                    }
                    var range = client.loadCommitRange(
                        engine, TABLE_ID, table.toString(), IDENTIFIER, options);
                    try (var owner = range instanceof AutoCloseable c ? c : null;
                         var first = range.getCommitFiles();
                         var second = range.getCommitFiles()) {
                        for (var files : List.of(first, second)) {
                            assertEquals(0L, files.next().getVersion());
                            if (failOnDataLoss) {
                                assertThrows(gapErrorType, files::hasNext);
                            } else {
                                assertEquals(2L, files.next().getVersion());
                            }
                            assertFalse(files.hasNext());
                        }
                    }
                }
            }
        }
        assertEquals(4, catalogCalls.get());
    }

    private static Engine engine(KernelBackend backend, Path table) {
        return backend == KernelBackend.JNR
            ? new JnrDefaultEngineSpi().createForPath(table.toString())
            : new JvmDefaultEngineSpi().createForPath(table.toString());
    }

    private static UCCatalogManagedClient client(
            KernelBackend backend, AtomicInteger catalogCalls, long latestVersion) {
        UCClient ucClient = (UCClient) Proxy.newProxyInstance(
            UCClient.class.getClassLoader(), new Class<?>[] {UCClient.class},
            (proxy, method, args) -> {
                if (method.getName().equals("getCommits")) {
                    catalogCalls.incrementAndGet();
                    return new GetCommitsResponse(Collections.emptyList(), latestVersion);
                }
                throw new AssertionError("Unexpected UCClient call: " + method);
            });
        return backend == KernelBackend.JNR
            ? JnrUCCatalogManagedClient.construct(ucClient)
            : JvmUCCatalogManagedClient.construct(ucClient);
    }
}
