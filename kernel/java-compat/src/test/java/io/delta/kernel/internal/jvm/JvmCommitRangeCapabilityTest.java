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

import io.delta.kernel.internal.jvm.spi.JvmDefaultEngineSpi;
import io.delta.kernel.internal.jvm.spi.JvmTableManagerSpi;
import io.delta.kernel.util.SnapshotTestUtils;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitFileStatus;
import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.StartVersionNotFoundException;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.utils.CloseableIterator;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.lang.reflect.Proxy;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.Set;
import java.util.stream.Stream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@BackendParameterized
class JvmCommitRangeCapabilityTest {
    @Test
    void javaCompatibleInterfacesDoNotExposeTheNativeFileCursor() {
        for (Class<?> api : List.of(CommitRangeBuilder.class,
                io.delta.kernel.unitycatalog.UCCatalogManagedClient.class)) {
            assertFalse(Arrays.stream(api.getMethods())
                .anyMatch(method -> method.getName().equals("openCommitFiles")), api.getName());
        }
    }

    @Test
    void builtRangeOffersIndependentFileIterators(@TempDir Path directory) throws IOException {
        Path table = createLog(directory, 0, 1, 2);
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString())) {
            for (boolean validate : List.of(true, false)) {
                var range = builder(table).withCommitRangeValidation(validate).build(engine);
                try (var first = range.getCommitFiles(); var second = range.getCommitFiles()) {
                    assertEquals(0L, first.next().getVersion());
                    assertEquals(1L, first.next().getVersion());
                    assertEquals(0L, second.next().getVersion());
                }
            }
        }
    }

    @Test
    void relaxedRangeReportsGapLazily(@TempDir Path directory) throws IOException {
        Path table = createLog(directory, 0, 2);
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString())) {
            try (var iterator = builder(table).withCommitRangeValidation(false)
                    .withFailOnDataLoss(false).withFailOnDataLoss(true)
                    .build(engine).getCommitFiles()) {
                assertEquals(0L, iterator.next().getVersion());
                KernelException error = assertThrows(KernelException.class, iterator::hasNext);
                assertTrue(error.getMessage().contains("version 1"));
                assertFalse(iterator.hasNext());
            }
        }
    }

    @Test
    void relaxedRangeTranslatesMissingStart(@TempDir Path directory) throws IOException {
        Path table = createLog(directory, 1, 2);
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString())) {
            try (var iterator = builder(table).withCommitRangeValidation(false)
                    .build(engine).getCommitFiles()) {
                assertThrows(StartVersionNotFoundException.class, iterator::next);
            }
        }
    }

    @Test
    void closingCommitFilesStopsIteration(@TempDir Path directory) throws IOException {
        Path table = createLog(directory, 0, 2);
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString())) {
            var iterator = builder(table).withCommitRangeValidation(false)
                .build(engine).getCommitFiles();
            assertEquals(0L, iterator.next().getVersion());
            iterator.close();
            assertFalse(iterator.hasNext());
        }
    }

    @Test
    void relaxedRangeListsSurvivingCommitFiles(@TempDir Path directory) throws IOException {
        Path table = createLog(directory.resolve("table with spaces"), 0, 2);
        List<CommitFileStatus> files = new ArrayList<>();
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString())) {
            try (var iterator = builder(table).withCommitRangeValidation(false)
                    .withFailOnDataLoss(false).build(engine).getCommitFiles()) {
                while (iterator.hasNext()) {
                    files.add(iterator.next());
                }
            }
        }
        assertEquals(List.of(0L, 2L),
            files.stream().map(CommitFileStatus::getVersion).toList());
        for (CommitFileStatus file : files) {
            Path path = table.resolve("_delta_log")
                .resolve(String.format("%020d.json", file.getVersion()));
            assertTrue(file.getFileStatus().getPath().endsWith(path.getFileName().toString()));
            assertTrue(file.getFileStatus().getPath().contains("table with spaces"));
            assertEquals(Files.size(path), file.getFileStatus().getSize());
            assertEquals(Files.getLastModifiedTime(path).toMillis(),
                file.getFileStatus().getModificationTime());
        }
    }

    @Test
    void commitSummariesAreNotSupported(@TempDir Path directory) throws IOException {
        Path table = createLog(directory, 0, 2);
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString())) {
            CommitRange range = builder(table).withCommitRangeValidation(false).build(engine);
            // Only kernel-rs summarizes commits. The JVM backend rejects the call before it looks
            // at the snapshot.
            assertThrows(
                UnsupportedOperationException.class, () -> range.getCommitSummaries(null));
            assertThrows(
                UnsupportedOperationException.class, range::getCommitSummariesFromVersionZero);
        }
    }

    @Test
    void seededCommitActionsDelegateToJvmKernel(@TempDir Path directory) throws Exception {
        Path table = directory.resolve("table");
        SnapshotTestUtils.createThreeVersionTable(table, 1);
        Set<DeltaLogActionUtils.DeltaAction> actions = Set.of(DeltaLogActionUtils.DeltaAction.ADD);
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString());
             Snapshot latest = new JvmTableManagerSpi().loadSnapshot(engine, table.toString())) {
            assertEquals(2L, latest.getVersion());
            CommitRange fromZero = range(table, 0, 2).build(engine);
            assertThrows(IllegalArgumentException.class,
                () -> fromZero.getCommitActions(engine, latest, actions));

            CommitRange single = range(table, 2, 2).build(engine);
            List<Long> versions = new ArrayList<>();
            try (CloseableIterator<CommitActions> commits =
                    single.getCommitActions(engine, latest, actions)) {
                while (commits.hasNext()) {
                    try (CommitActions commit = commits.next()) {
                        versions.add(commit.getVersion());
                    }
                }
            }
            assertEquals(List.of(2L), versions);
        }
    }

    @ParameterizedTest
    @MethodSource("rangeCallsAndFailurePoints")
    void shadedKernelExceptionsAreTranslated(RangeCall call, boolean failOnAdvance,
            @TempDir Path directory) throws Exception {
        Path table = directory.resolve("table");
        SnapshotTestUtils.createThreeVersionTable(table, 1);
        kerneljvm.io.delta.kernel.exceptions.KernelException shaded =
            new kerneljvm.io.delta.kernel.exceptions.KernelException("shaded failure");
        // The shaded kernel raises KernelException on paths a filesystem fixture cannot reach,
        // so a stub of the shaded CommitRange supplies the failure JvmCommitRange must translate.
        kerneljvm.io.delta.kernel.CommitRange failing =
            (kerneljvm.io.delta.kernel.CommitRange) Proxy.newProxyInstance(
                kerneljvm.io.delta.kernel.CommitRange.class.getClassLoader(),
                new Class<?>[] {kerneljvm.io.delta.kernel.CommitRange.class},
                (proxy, method, args) -> {
                    assertEquals(call.shadedMethod, method.getName());
                    assertEquals(call.argCount, args == null ? 0 : args.length);
                    if (!failOnAdvance) throw shaded;
                    return new kerneljvm.io.delta.kernel.utils.CloseableIterator<Object>() {
                        @Override public boolean hasNext() { throw shaded; }
                        @Override public Object next() { throw shaded; }
                        @Override public void close() {}
                    };
                });
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(table.toString());
             Snapshot latest = new JvmTableManagerSpi().loadSnapshot(engine, table.toString())) {
            JvmCommitRange range = new JvmCommitRange(failing);
            KernelException error = assertThrows(KernelException.class, () -> {
                try (CloseableIterator<?> iterator = call.open(range, engine, latest)) {
                    iterator.hasNext();
                }
            });
            assertSame(shaded, error.getCause());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void shadedKernelExceptionsFromCommitActionBatchesAreTranslated(boolean failOnAdvance)
            throws Exception {
        kerneljvm.io.delta.kernel.exceptions.KernelException shaded =
            new kerneljvm.io.delta.kernel.exceptions.KernelException("shaded failure");
        // Java Kernel reads and validates a commit lazily in its batch iterator, which no
        // filesystem fixture can make fail here, so a stub of the shaded CommitActions does.
        kerneljvm.io.delta.kernel.CommitActions failing =
            (kerneljvm.io.delta.kernel.CommitActions) Proxy.newProxyInstance(
                kerneljvm.io.delta.kernel.CommitActions.class.getClassLoader(),
                new Class<?>[] {kerneljvm.io.delta.kernel.CommitActions.class},
                (proxy, method, args) -> {
                    assertEquals("getActions", method.getName());
                    if (!failOnAdvance) throw shaded;
                    return new kerneljvm.io.delta.kernel.utils.CloseableIterator<Object>() {
                        @Override public boolean hasNext() { throw shaded; }
                        @Override public Object next() { throw shaded; }
                        @Override public void close() {}
                    };
                });
        KernelException error = assertThrows(KernelException.class, () -> {
            try (CloseableIterator<?> batches = new JvmCommitActions(failing).getActions()) {
                batches.hasNext();
            }
        });
        assertSame(shaded, error.getCause());
    }

    private static Stream<Arguments> rangeCallsAndFailurePoints() {
        return Arrays.stream(RangeCall.values()).flatMap(call ->
            Stream.of(Arguments.of(call, false), Arguments.of(call, true)));
    }

    /** A JvmCommitRange method that opens a shaded iterator, with the shaded call it makes. */
    private enum RangeCall {
        COMMIT_FILES("getCommitFiles", 0),
        COMMIT_ACTIONS("getCommitActions", 2),
        SEEDED_COMMIT_ACTIONS("getCommitActions", 3),
        ACTIONS("getActions", 2),
        SEEDED_ACTIONS("getActions", 3);

        final String shadedMethod;
        final int argCount;

        RangeCall(String shadedMethod, int argCount) {
            this.shadedMethod = shadedMethod;
            this.argCount = argCount;
        }

        CloseableIterator<?> open(JvmCommitRange range, Engine engine, Snapshot seed) {
            Set<DeltaLogActionUtils.DeltaAction> actions =
                Set.of(DeltaLogActionUtils.DeltaAction.ADD);
            return switch (this) {
                case COMMIT_FILES -> range.getCommitFiles();
                case COMMIT_ACTIONS -> range.getCommitActions(engine, actions);
                case SEEDED_COMMIT_ACTIONS -> range.getCommitActions(engine, seed, actions);
                case ACTIONS -> range.getActions(engine, actions);
                case SEEDED_ACTIONS -> range.getActions(engine, seed, actions);
            };
        }
    }

    private static CommitRangeBuilder range(Path table, long start, long end) {
        return new JvmTableManagerSpi()
            .loadCommitRange(table.toString(), CommitRangeBuilder.CommitBoundary.atVersion(start))
            .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(end));
    }

    private static CommitRangeBuilder builder(Path table) {
        return new JvmTableManagerSpi().loadCommitRange(
                table.toString(), CommitRangeBuilder.CommitBoundary.atVersion(0))
            .withEndBoundary(CommitRangeBuilder.CommitBoundary.atVersion(2));
    }

    private static Path createLog(Path table, long... versions) throws IOException {
        Path log = Files.createDirectories(table.resolve("_delta_log"));
        for (long version : versions) {
            Files.writeString(log.resolve(String.format("%020d.json", version)), "{}\n");
        }
        return table;
    }
}
