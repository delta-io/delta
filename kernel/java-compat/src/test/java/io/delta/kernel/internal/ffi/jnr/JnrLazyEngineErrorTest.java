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

import io.delta.unified_kernel.internal.ffi.ScanFFI;

import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.TableManager;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.TableNotFoundException;

import io.delta.unified_kernel.exceptions.DeltaException;
import io.delta.kernel.internal.ffi.jnr.spi.JnrDefaultEngineSpi;
import io.delta.kernel.nativeapi.plans.PlanBasedEngine;
import io.delta.kernel.util.JnrOnly;
import io.delta.kernel.util.MockFilesystemPlanExecutor;

import org.apache.hadoop.conf.Configuration;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.file.Files;
import java.nio.file.Path;

import static io.delta.kernel.util.RustDiagnosticsAssertions.assertMissingTableDiagnostics;
import static io.delta.kernel.util.RustDiagnosticsAssertions.assertMissingTableError;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;

/**
 * The persistent error callback that captures the kernel's real error message lives on the
 * materialized inner engine ({@link JnrDefaultEngine} / {@link JnrPlanBasedEngine}), but
 * engine-scoped FFI calls (e.g. {@code snapshot_builder_build}, {@code scan_builder_build}, the
 * scan-metadata iterator, transaction commit) are threaded the lazy wrapper
 * ({@link JnrLazyHadoopDefaultEngine} / {@link JnrLazyPlanBasedEngine}). These guard that both
 * wrappers delegate {@link JnrEngine#lastEngineError(String)} to their materialized inner engine
 * so the kernel message reaches {@link JnrErrors#engineScopedError} instead of being lost to the
 * synthetic etype-only fallback.
 *
 * <p>Coverage note: {@code snapshot_builder_build} is the engine-scoped call reachable without a
 * live table. {@code scan_builder_build} and the scan-metadata iterator ({@link ScanFFI})
 * require a successfully loaded snapshot before they can be driven to a routed failure, and
 * transaction commit ({@link JnrTransaction}) needs a live catalog/table, so those call sites are
 * not
 * exercised here. They share the same {@link JnrErrors#engineScopedError} sink and the same
 * wrapper accessors, so the delegation these tests pin covers every one of them.
 */
@JnrOnly
class JnrLazyEngineErrorTest {

    @Test
    void lazyHadoopEngineSurfacesInnerEngineErrorMessage(@TempDir Path tempDir) throws Exception {
        // An existing directory with no _delta_log: engine materialization succeeds (the path
        // canonicalizes), then snapshot_builder_build fails and the kernel routes the message
        // through the materialized engine's stashed allocator -- the same failure shape as a
        // remote-object-store read error, which is where the wrapper's missing delegation dropped
        // the message. (A non-existent path instead fails earlier at engine build, a different
        // path that never stashes the callback, so it does not exercise this delegation.)
        String emptyTable =
            Files.createDirectory(tempDir.resolve("no-delta-log")).toString();
        Engine engine = new JnrDefaultEngineSpi().createLazy(new Configuration(false));
        try (SnapshotBuilder builder = TableManager.builder(engine, emptyTable)) {
            TableNotFoundException ex = assertThrows(
                TableNotFoundException.class, () -> builder.build().close());
            DeltaException cause = assertInstanceOf(DeltaException.class, ex.getCause());
            assertMissingTableError(cause, Path.of(emptyTable).toUri().toString());
            assertMissingTableDiagnostics(ex, cause);
            // Building the exception already consumed the callback's error.
            assertFalse(((JnrEngine) engine)
                .lastEngineError("snapshot_builder_build").isPresent());
        } finally {
            engine.close();
        }
    }

    @Test
    void lazyHadoopEngineErrorAccessorsAreSafeBeforeMaterialization() {
        // Never materialized: no inner engine yet, so the accessors return the neutral default
        // rather than throwing.
        try (JnrLazyHadoopDefaultEngine engine =
                new JnrLazyHadoopDefaultEngine(new Configuration(false))) {
            assertFalse(engine.lastEngineError("snapshot_builder_build").isPresent());
        }
    }

    @Test
    void lazyPlanBasedEngineSurfacesInnerEngineErrorMessage(@TempDir Path tempDir)
            throws Exception {
        // Same failure shape through the plan-based wrapper: PlanBasedEngine.createDefault returns
        // a JnrLazyPlanBasedEngine whose materialized JnrPlanBasedEngine holds the error callback.
        // The executor lists the empty directory fine, but snapshot_builder_build finds no commits
        // and the kernel routes the message through the engine's stashed allocator. Without the
        // wrapper's delegation the message is lost to the etype-only fallback.
        String emptyTable =
            Files.createDirectory(tempDir.resolve("plan-no-delta-log")).toString();
        // The mock lists local directories, so _delta_log must exist for listing to succeed.
        Files.createDirectory(Path.of(emptyTable).resolve("_delta_log"));
        Engine engine = PlanBasedEngine.createDefault(
            new MockFilesystemPlanExecutor(), new Configuration(false));
        try {
            TableNotFoundException ex = assertThrows(TableNotFoundException.class,
                () -> TableManager.loadSnapshot(engine, emptyTable).close());
            DeltaException cause = assertInstanceOf(DeltaException.class, ex.getCause());
            assertMissingTableError(cause, Path.of(emptyTable).toUri().toString());
            assertMissingTableDiagnostics(ex, cause);
            // Building the exception already consumed the callback's error.
            assertFalse(((JnrEngine) engine)
                .lastEngineError("snapshot_builder_build").isPresent());
        } finally {
            engine.close();
        }
    }

    @Test
    void lazyPlanBasedEngineErrorAccessorsAreSafeBeforeMaterialization() {
        // Never materialized: state.current() is null, so the accessors return the neutral default
        // rather than dereferencing a missing inner engine.
        try (JnrLazyPlanBasedEngine engine = new JnrLazyPlanBasedEngine(
                new MockFilesystemPlanExecutor(),
                () -> new JnrLazyHadoopDefaultEngine(new Configuration(false)))) {
            assertFalse(engine.lastEngineError("snapshot_builder_build").isPresent());
        }
    }
}
