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

import io.delta.unified_kernel.internal.ffi.ExternResult;
import io.delta.unified_kernel.internal.ffi.ErrorCallback;

import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.CommitRangeNotFoundException;
import io.delta.kernel.exceptions.ConcurrentWriteException;
import io.delta.kernel.exceptions.InvalidTableException;
import io.delta.kernel.exceptions.KernelEngineException;
import io.delta.kernel.exceptions.KernelException;
import io.delta.kernel.exceptions.MaxCatalogVersionException;
import io.delta.kernel.exceptions.StartVersionNotFoundException;
import io.delta.kernel.exceptions.TableNotFoundException;
import io.delta.kernel.exceptions.UnsupportedProtocolVersionException;
import io.delta.kernel.exceptions.UnsupportedTableFeatureException;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Collections;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.function.Function;
import java.util.stream.Stream;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.Arguments;
import org.junit.jupiter.params.provider.MethodSource;
import org.junit.jupiter.params.provider.ValueSource;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import io.delta.unified_kernel.exceptions.DeltaException;
import io.delta.unified_kernel.exceptions.KernelError;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.exceptions.RustKernelException;
import io.delta.unified_kernel.internal.ffi.bindings.ExternResultHandleSharedSnapshot;
import io.delta.unified_kernel.internal.ffi.bindings.FfiScope;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.kernel.util.JnrOnly;

@JnrOnly
class JnrErrorsTest {

    private final Runtime runtime = JnrEnv.runtime();

    // === Structured Delta conditions ===

    /** Table-load conditions with catalog SQLSTATEs and parameters, and the expected class. */
    static Stream<Arguments> tableLoadMappedConditions() {
        return Stream.of(
            Arguments.of(deltaError("DELTA_PATH_DOES_NOT_EXIST", "42K03",
                    Map.of("path", "/table"), "missing path"),
                TableNotFoundException.class),
            Arguments.of(deltaError("DELTA_LOG_FILE_NOT_FOUND", "42K03",
                    Map.of("version", "1", "checkpointVersion", "0",
                        "logPath", "file:///table/_delta_log/"),
                    "no log files"),
                TableNotFoundException.class),
            Arguments.of(deltaError("DELTA_ADAPTIVE_METADATA_REQUIRES_COLUMN_MAPPING_ID_MODE",
                    "42000",
                    Map.of("feature", "adaptiveMetadata-preview",
                        "prop", "delta.columnMapping.mode", "mode", "name"),
                    "adaptive metadata requires id mode"),
                InvalidTableException.class),
            Arguments.of(deltaError("DELTA_PARSING_UNSUPPORTED_DATA_TYPE", "KD009",
                    Map.of("dataType", "geometry"), "unsupported data type geometry"),
                IllegalArgumentException.class));
    }

    @ParameterizedTest
    @MethodSource("tableLoadMappedConditions")
    void tableLoadDeltaConditionsMapToJavaKernelExceptions(
            DeltaException error, Class<? extends RuntimeException> expected) {
        RuntimeException translated =
            JnrErrors.translate(error, JnrErrors.Context.tableLoad("/table"));
        assertEquals(expected, translated.getClass(), error.condition());
        assertSame(error, translated.getCause());
        assertTrue(translated.getMessage().contains("/table"), translated.getMessage());
        if (expected != IllegalArgumentException.class) {
            // The schema wrapper uses fixed Java Kernel wording; the others keep the native reason.
            assertTrue(translated.getMessage().contains(error.getMessage()),
                translated.getMessage());
        }
    }

    @Test
    void unsupportedDataTypeUsesJavaKernelSchemaMessage() {
        DeltaException error = deltaError("DELTA_PARSING_UNSUPPORTED_DATA_TYPE", "KD009",
            Map.of("dataType", "geometry"), "unsupported data type geometry");
        RuntimeException translated =
            JnrErrors.translate(error, JnrErrors.Context.tableLoad("/table"));
        assertEquals("Delta Kernel cannot represent the schema of the table at /table",
            translated.getMessage());
    }

    static Stream<Arguments> nonTableLoadContextsAndMappedConditions() {
        JnrErrors.Context[] contexts = {
            JnrErrors.Context.none(),
            JnrErrors.Context.commitRange("/table", 1L, OptionalLong.of(3L)),
            JnrErrors.Context.transactionCommit(),
        };
        return Stream.of(contexts).flatMap(context -> tableLoadMappedConditions()
            .map(args -> Arguments.of(context, args.get()[0])));
    }

    @ParameterizedTest
    @MethodSource("nonTableLoadContextsAndMappedConditions")
    void tableLoadDeltaConditionsStayGenericOutsideTableLoad(
            JnrErrors.Context context, DeltaException error) {
        RuntimeException translated = JnrErrors.translate(error, context);
        assertEquals(KernelException.class, translated.getClass(), error.condition());
        assertEquals(error.getMessage(), translated.getMessage());
        assertSame(error, translated.getCause());
    }

    @ParameterizedTest
    @ValueSource(strings = {
        "DELTA_VERSION_INVALID",
        "DELTA_VERSIONS_NOT_CONTIGUOUS",
        "DELTA_TRUNCATED_TRANSACTION_LOG",
        "DELTA_DUPLICATE_COLUMNS_FOUND.PARTITION_COLUMNS",
        "DELTA_PARTITION_COLUMN_NOT_FOUND",
        "DELTA_DUPLICATE_COLUMNS_FOUND.EXISTING_SCHEMA",
        "DELTA_SOME_FUTURE_CONDITION",
    })
    void unmappedDeltaConditionsStayGenericDuringTableLoad(String condition) {
        DeltaException error = deltaError(
            condition, "KD000", Map.of("detail", "value"), "Path does not exist: /table");
        RuntimeException translated =
            JnrErrors.translate(error, JnrErrors.Context.tableLoad("/table"));
        // Classification never uses the message, even when it matches the legacy missing-path
        // wording.
        assertEquals(KernelException.class, translated.getClass(), condition);
        assertEquals("Path does not exist: /table", translated.getMessage());
        assertSame(error, translated.getCause());
    }

    @Test
    void interruptTakesPrecedenceOverTableLoadDeltaConditions() {
        DeltaException error = deltaError(
            "DELTA_LOG_FILE_NOT_FOUND", "42K03", Map.of(), "listing cancelled");
        error.initCause(new ClosedByInterruptException());
        UncheckedIOException translated = assertInstanceOf(UncheckedIOException.class,
            JnrErrors.translate(error, JnrErrors.Context.tableLoad("/table")));
        assertInstanceOf(ClosedByInterruptException.class, translated.getCause());
    }

    private static DeltaException deltaError(
            String condition, String sqlState, Map<String, String> parameters, String message) {
        return new DeltaException(
            "snapshot_builder_build", condition, sqlState, parameters, message);
    }

    @Test
    void unwrapHandleRejectsOkWithNull() {
        ExternResultHandleSharedSnapshot result = okWithNullHandle();

        NullPointerException failure = assertThrows(
            NullPointerException.class, () -> JnrErrors.unwrapHandle("snapshot", result));

        assertEquals("snapshot returned a null handle", failure.getMessage());
    }

    @Test
    void callbackAwareUnwrapHandleRejectsOkWithNull() {
        try (FfiScope scope = FfiScope.confined(runtime)) {
            ErrorCallback callback = new ErrorCallback(scope, runtime);
            ExternResultHandleSharedSnapshot result = okWithNullHandle();

            NullPointerException failure = assertThrows(
                NullPointerException.class,
                () -> JnrErrors.unwrapHandle("snapshot", result, callback));

            assertEquals("snapshot returned a null handle", failure.getMessage());
        }
    }

    @Test
    void engineAwareUnwrapHandleRejectsOkWithNull() {
        ExternResultHandleSharedSnapshot result = okWithNullHandle();

        NullPointerException failure = assertThrows(
            NullPointerException.class,
            () -> JnrErrors.unwrapEngineHandle("snapshot", null, result));

        assertEquals("snapshot returned a null handle", failure.getMessage());
    }

    private ExternResultHandleSharedSnapshot okWithNullHandle() {
        ExternResultHandleSharedSnapshot result =
            new ExternResultHandleSharedSnapshot(runtime);
        result.tag.set(ExternResult.TAG_OK);
        result.body.set((Pointer) null);
        return result;
    }

    // === Layer 1: tagError produces a low-level RustKernelException carrier ===

    @Test
    void tagErrorAlwaysProducesRustKernelExceptionCarryingOpAndEtype() {
        RustKernelException e = JnrErrors.tagError("read", 6, 1);
        assertEquals("read", e.op());
        assertEquals(6, e.etype());

        // Engine / table-load classification is NOT done at this layer.
        assertEquals(
            RustKernelException.class,
            JnrErrors.tagError("snapshot_builder_build", 42, 1).getClass());
    }

    @Test
    void tagErrorMessageOverloadKeepsTheKernelMessage() {
        RustKernelException e = JnrErrors.tagError("read", 6, "io failed");
        assertEquals("read", e.op());
        assertEquals(6, e.etype());
        assertEquals("io failed", e.getMessage());
    }

    // === Layer 2: translate maps to the user-facing exception ===

    @Test
    void translateMapsEngineErrorsRegardlessOfContext() {
        // Engine errors map under none() AND take precedence over the table-load remaps under
        // tableLoad() -- the engine-error check runs before the tablePath branch.
        JnrErrors.Context[] contexts = {
            JnrErrors.Context.none(), JnrErrors.Context.tableLoad("/t")};
        for (JnrErrors.Context context : contexts) {
            for (int etype : new int[] {2, 3, 6, 7, 8, 9, 10}) {
                RustKernelException rust = JnrErrors.tagError("read", etype, 1);
                KernelEngineException error = assertInstanceOf(
                    KernelEngineException.class, JnrErrors.translate(rust, context));
                assertSame(rust, error.getCause());
            }
        }
    }

    @Test
    void translateFallsBackToGenericKernelExceptionWithoutAJavaEquivalent() {
        for (int etype : new int[] {35, 999}) {
            RustKernelException rust = JnrErrors.tagError("operation", etype, 1);
            RuntimeException translated = JnrErrors.translate(rust, JnrErrors.Context.none());
            // The low-level type must NOT escape: a bare RustKernelException is not returned.
            assertEquals(KernelException.class, translated.getClass());
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void translateNeverReturnsTheRawCarrier() {
        // The invariant: for every etype, in either context, translate() returns something OTHER
        // than a RustKernelException -- the low-level carrier only ever appears as getCause().
        JnrErrors.Context[] contexts = {
            JnrErrors.Context.none(), JnrErrors.Context.tableLoad("/t")};
        for (JnrErrors.Context context : contexts) {
            for (int etype = -1; etype <= 53; etype++) {
                RustKernelException rust = JnrErrors.tagError("op", etype, 1);
                RuntimeException translated = JnrErrors.translate(rust, context);
                assertNotSame(RustKernelException.class, translated.getClass(),
                    "etype " + etype + " leaked the raw RustKernelException");
                assertFalse(translated instanceof RustKernelException,
                    "etype " + etype + " leaked a RustKernelException subtype");
            }
        }
    }

    @Test
    void translateLeavesMalformedJsonAsGenericKernelException() {
        for (JnrErrors.Context context : new JnrErrors.Context[] {
                JnrErrors.Context.none(), JnrErrors.Context.tableLoad("/table")}) {
            RustKernelException rust = JnrErrors.tagError("snapshot_builder_build", 18, 1);
            RuntimeException translated = JnrErrors.translate(rust, context);
            assertEquals(KernelException.class, translated.getClass());
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void translatePreservesMaxCatalogVersionErrorTypeAndCauseInEveryContext() {
        String message = "Max catalog version is required when loading a catalog-managed table";
        for (JnrErrors.Context context : new JnrErrors.Context[] {
                JnrErrors.Context.none(), JnrErrors.Context.tableLoad("/table")}) {
            RustKernelException rust =
                JnrErrors.tagError("snapshot_builder_build", 53, message);
            RuntimeException translated = JnrErrors.translate(rust, context);

            assertEquals(MaxCatalogVersionException.class, translated.getClass());
            assertTrue(translated instanceof KernelException);
            assertEquals(message, translated.getMessage());
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void translateDoesNotClassifyCatalogVersionErrorsByMessage() {
        RustKernelException rust = JnrErrors.tagError(
            "snapshot_builder_build", 5,
            "Max catalog version is required when loading a catalog-managed table");
        RuntimeException translated = JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/t"));
        assertEquals(KernelException.class, translated.getClass());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateGivesLogHistoryTheMissingDeltaFileWording() {
        // LogHistory (etype 43) carries no kernel message; translate must give it the JVM kernel's
        // "Missing delta file" wording (in either context) so the V2 connector's
        // no-recreatable-history handling recognizes it. Stays a plain KernelException.
        for (JnrErrors.Context context : new JnrErrors.Context[] {
                JnrErrors.Context.none(), JnrErrors.Context.tableLoad("/table")}) {
            RustKernelException rust = JnrErrors.tagError("getEarliestRecreatableCommit", 43, 1);
            RuntimeException translated = JnrErrors.translate(rust, context);
            assertEquals(KernelException.class, translated.getClass());
            assertTrue(translated.getMessage().contains("Missing delta file"));
            assertSame(rust, translated.getCause());
        }
    }

    // === Missing replay base: MissingVersion(0) from a build of the latest snapshot ===

    /** The kernel's MissingVersion(0) diagnostic. */
    private static final String MISSING_VERSION_ZERO =
        "Table version 0 is missing or unavailable for this log operation.";

    @Test
    void translateGivesAMissingReplayBaseTheMissingDeltaFileWordingForALatestSnapshotBuild() {
        // A log with no checkpoint and no version 0 has no base to replay from, so the kernel
        // fails the latest snapshot with MissingVersion(0) (etype 15). The V2 connector's
        // no-recreatable-history handling keys on "Missing delta file", as it does for LogHistory.
        RustKernelException rust =
            JnrErrors.tagError("snapshot_builder_build", 15, MISSING_VERSION_ZERO);
        RuntimeException translated =
            JnrErrors.translate(rust, JnrErrors.Context.latestSnapshotBuild("/table"));
        assertEquals(KernelException.class, translated.getClass());
        assertEquals("Missing delta file: " + MISSING_VERSION_ZERO, translated.getMessage());
        assertSame(rust, translated.getCause());
        assertEquals(15, rust.etype());
    }

    @Test
    void snapshotBuilderUsesTheLatestSnapshotContextOnlyWithoutARequestedVersion() {
        RustKernelException rust =
            JnrErrors.tagError("snapshot_builder_build", 15, MISSING_VERSION_ZERO);
        RuntimeException latest = JnrErrors.translate(
            rust, JnrSnapshotBuilder.buildErrorContext("/table", false /* versionRequested */));
        assertEquals("Missing delta file: " + MISSING_VERSION_ZERO, latest.getMessage());

        RuntimeException atVersion = JnrErrors.translate(
            rust, JnrSnapshotBuilder.buildErrorContext("/table", true /* versionRequested */));
        assertEquals(KernelException.class, atVersion.getClass());
        assertEquals(MISSING_VERSION_ZERO, atVersion.getMessage());
        assertSame(rust, atVersion.getCause());
    }

    @Test
    void missingReplayBaseRemapNeedsTheLatestSnapshotContext() {
        // A build at a requested version, the other table-load call sites and a call with no
        // context keep the kernel's diagnostic unchanged.
        for (JnrErrors.Context context : new JnrErrors.Context[] {
                JnrErrors.Context.tableLoad("/table"),
                JnrErrors.Context.none(),
                JnrErrors.Context.transactionCommit()}) {
            RustKernelException rust =
                JnrErrors.tagError("snapshot_builder_build", 15, MISSING_VERSION_ZERO);
            RuntimeException translated = JnrErrors.translate(rust, context);
            assertEquals(KernelException.class, translated.getClass());
            assertEquals(MISSING_VERSION_ZERO, translated.getMessage());
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void missingReplayBaseRemapLeavesACommitRangeGapAtVersionZeroAsInvalidTable() {
        RustKernelException rust =
            JnrErrors.tagError("commit_range_builder_build", 15, MISSING_VERSION_ZERO);
        InvalidTableException translated = assertInstanceOf(
            InvalidTableException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 0L, OptionalLong.empty())));
        assertTrue(translated.getMessage().contains("versions are not contiguous"),
            translated.getMessage());
        assertFalse(translated.getMessage().contains("Missing delta file"),
            translated.getMessage());
        assertSame(rust, translated.getCause());
    }

    @Test
    void missingReplayBaseRemapNeedsTheMissingVersionEtypeAndTheExactVersionZeroMessage() {
        // Only MissingVersion(0) is a lost replay base. Another version is one the log does not
        // reach; a missing or reworded diagnostic, or the same text under another etype, is not
        // known to be this failure. All stay a generic KernelException with their own message.
        RustKernelException[] others = {
            JnrErrors.tagError("snapshot_builder_build", 15,
                "Table version 3 is missing or unavailable for this log operation."),
            JnrErrors.tagError("snapshot_builder_build", 15,
                "Table version 10 is missing or unavailable for this log operation."),
            JnrErrors.tagError("snapshot_builder_build", 15, (String) null),
            JnrErrors.tagError("snapshot_builder_build", 15, 1),
            JnrErrors.tagError("snapshot_builder_build", 15, ""),
            JnrErrors.tagError("snapshot_builder_build", 15,
                "Generic delta kernel error: " + MISSING_VERSION_ZERO),
            JnrErrors.tagError("snapshot_builder_build", 15, MISSING_VERSION_ZERO + " Retry."),
            JnrErrors.tagError("snapshot_builder_build", 5, MISSING_VERSION_ZERO),
            JnrErrors.tagError("snapshot_builder_build", 47, MISSING_VERSION_ZERO),
        };
        for (RustKernelException rust : others) {
            RuntimeException translated =
                JnrErrors.translate(rust, JnrErrors.Context.latestSnapshotBuild("/table"));
            assertEquals(KernelException.class, translated.getClass(), rust.getMessage());
            assertEquals(rust.getMessage(), translated.getMessage());
            assertFalse(translated.getMessage().contains("Missing delta file"),
                translated.getMessage());
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void latestSnapshotContextKeepsTheTableLoadMappings() {
        // The latest-snapshot context adds one mapping to table load and removes none.
        JnrErrors.Context context = JnrErrors.Context.latestSnapshotBuild("/table");
        assertInstanceOf(TableNotFoundException.class, JnrErrors.translate(
            JnrErrors.tagError("snapshot_builder_build", 11, 1), context));
        assertInstanceOf(TableNotFoundException.class, JnrErrors.translate(
            JnrErrors.tagError("snapshot_builder_build", 49, "No table version found."), context));
        assertInstanceOf(InvalidTableException.class, JnrErrors.translate(
            JnrErrors.tagError("snapshot_builder_build", 19, 1), context));
        assertInstanceOf(IllegalArgumentException.class, JnrErrors.translate(
            JnrErrors.tagError("snapshot_builder_build", 42, 1), context));
        assertInstanceOf(KernelEngineException.class, JnrErrors.translate(
            JnrErrors.tagError("snapshot_builder_build", 6, 1), context));
        RuntimeException logHistory = JnrErrors.translate(
            JnrErrors.tagError("snapshot_builder_build", 43, 1), context);
        assertTrue(logHistory.getMessage().contains("Missing delta file"));
    }

    @ParameterizedTest
    @MethodSource("tableLoadMappedConditions")
    void latestSnapshotContextKeepsTheTableLoadDeltaConditions(
            DeltaException error, Class<? extends RuntimeException> expected) {
        RuntimeException translated =
            JnrErrors.translate(error, JnrErrors.Context.latestSnapshotBuild("/table"));
        assertEquals(expected, translated.getClass(), error.condition());
        assertSame(error, translated.getCause());
    }

    @Test
    void translateReturnsIllegalArgumentExceptionForSchemaErrorDuringTableLoad() {
        RustKernelException rust = JnrErrors.tagError("snapshot_builder_build", 42, 1);

        RuntimeException translated =
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table"));
        assertEquals(IllegalArgumentException.class, translated.getClass());
        assertEquals("Delta Kernel cannot represent the schema of the table at /table",
            translated.getMessage());
        assertSame(rust, translated.getCause());
    }

    @ParameterizedTest
    @ValueSource(strings = {"UnsupportedType", "time(6)"})
    void translateMapsUnsupportedDataTypeDuringTableLoad(String dataType) {
        DeltaException rust = new DeltaException(
            "snapshot_builder_build", "DELTA_PARSING_UNSUPPORTED_DATA_TYPE", "KD009",
            Map.of("dataType", dataType), "DataType " + dataType + " is not supported.");

        RuntimeException translated =
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table"));
        assertEquals(IllegalArgumentException.class, translated.getClass());
        assertEquals("Delta Kernel cannot represent the schema of the table at /table",
            translated.getMessage());
        assertSame(rust, translated.getCause());
    }

    @Test
    void unsupportedDataTypeDeltaConditionNeedsTableLoadContext() {
        DeltaException rust = new DeltaException(
            "scan_builder_build", "DELTA_PARSING_UNSUPPORTED_DATA_TYPE", "KD009",
            Map.of("dataType", "time(6)"), "DataType time(6) is not supported.");
        for (JnrErrors.Context context : new JnrErrors.Context[] {
                JnrErrors.Context.none(),
                JnrErrors.Context.commitRange("/table", 0, OptionalLong.empty()),
                JnrErrors.Context.transactionCommit()}) {
            RuntimeException translated = JnrErrors.translate(rust, context);
            assertEquals(KernelException.class, translated.getClass());
            assertEquals(rust.getMessage(), translated.getMessage());
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void translateMapsUnsupportedReaderProtocolDuringTableLoad() {
        RustKernelException rust = JnrErrors.tagError(
            "snapshot_builder_build", 35,
            "Unsupported: Unsupported minimum reader version 4");
        UnsupportedProtocolVersionException translated = assertInstanceOf(
            UnsupportedProtocolVersionException.class,
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table")));
        assertEquals(4, translated.getVersion());
        assertEquals(
            UnsupportedProtocolVersionException.ProtocolVersionType.READER,
            translated.getVersionType());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsUnsupportedFeatureDuringTableLoad() {
        RustKernelException rust = JnrErrors.tagError(
            "snapshot_builder_build", 35,
            "Unsupported: Feature 'futureFeature' is not supported by kernel");
        UnsupportedTableFeatureException translated = assertInstanceOf(
            UnsupportedTableFeatureException.class,
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table")));
        assertEquals(Collections.singleton("futureFeature"), translated.getUnsupportedFeatures());
        assertSame(rust, translated.getCause());
    }

    @Test
    void unsupportedRemapsNeedTableLoadContext() {
        String[] messages = {
            "Unsupported: Unsupported minimum reader version 4",
            "Unsupported: Feature 'futureFeature' is not supported by kernel",
            "Unsupported: commit failed: retryable transaction not supported in FFI (yet)"
        };
        for (String message : messages) {
            RuntimeException translated = JnrErrors.translate(
                JnrErrors.tagError("operation", 35, message), JnrErrors.Context.none());
            assertEquals(KernelException.class, translated.getClass());
        }
    }

    @Test
    void translateMapsOnlyKnownTableLoadErrors() {
        RustKernelException notFoundRust = JnrErrors.tagError("snapshot_builder_build", 11, 1);
        TableNotFoundException notFound = assertInstanceOf(
            TableNotFoundException.class,
            JnrErrors.translate(notFoundRust, JnrErrors.Context.tableLoad("/table")));
        assertSame(notFoundRust, notFound.getCause());

        for (int etype : new int[] {19, 20, 21, 22, 27, 28}) {
            RustKernelException rust = JnrErrors.tagError("snapshot_builder_build", etype, 1);
            InvalidTableException error = assertInstanceOf(
                InvalidTableException.class,
                JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table")));
            assertSame(rust, error.getCause());
        }
    }

    @Test
    void translateMapsMissingTableLocationToTableNotFound() {
        // etype 28 (InvalidTableLocation) normally means "present but not a valid table" ->
        // InvalidTableException (see above). The exception is a path that does not exist at all,
        // whose kernel message carries "Path does not exist"; that is a table-not-found condition,
        // so the catalog gets TableNotFoundException (to fall back to V1) rather than InvalidTable.
        RustKernelException rust = JnrErrors.tagError(
            "snapshot_builder_build", 28,
            "Invalid table location: Path does not exist: \"/this/path/does/not/exist/\".");
        TableNotFoundException notFound = assertInstanceOf(
            TableNotFoundException.class,
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/this/path/does/not/exist")));
        assertSame(rust, notFound.getCause());
    }

    @Test
    void tableLoadOnlyRemapsDoNotFireWithoutContext() {
        // Every table-load-only etype (FileNotFound, EmptyLog, Schema, and the corrupt-table set)
        // must stay a generic KernelException under none() -- guards against a dropped or
        // reordered tablePath check silently remapping non-table-load failures.
        for (int etype : new int[] {11, 49, 42, 19, 20, 21, 22, 27, 28}) {
            RustKernelException rust = JnrErrors.tagError("read", etype, 1);
            RuntimeException translated = JnrErrors.translate(rust, JnrErrors.Context.none());
            assertEquals(KernelException.class, translated.getClass(),
                "etype " + etype + " must not remap without table-load context");
            assertSame(rust, translated.getCause());
        }
    }

    @Test
    void kernelEngineExceptionIsNotAKernelExceptionSubtype() {
        // Engine/IO failures are a sibling of KernelException, not a subtype, so a
        // catch (KernelException) retry loop does not swallow them. Lock the relationship in.
        RuntimeException translated =
            JnrErrors.translate(JnrErrors.tagError("read", 6, 1), JnrErrors.Context.none());
        assertInstanceOf(KernelEngineException.class, translated);
        assertFalse(translated instanceof KernelException,
            "KernelEngineException must remain a sibling, not a KernelException subtype");
    }

    // === Empty log: a missing Delta table under table-load context ===

    @Test
    void translateMapsEmptyLogErrorToTableNotFound() {
        RustKernelException rust = JnrErrors.tagError(
            "snapshot_builder_build", 49, "No table version found.");
        TableNotFoundException translated = assertInstanceOf(
            TableNotFoundException.class,
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table")));
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsTheEmptyLogSegmentGenericErrorToTableNotFound() {
        // Older kernels have no distinct variant for an absent/empty _delta_log, so it arrives as
        // GenericError. The catalog still needs TableNotFoundException here to fall back to V1.
        RustKernelException rust = JnrErrors.tagError(
            "snapshot_builder_build", 5, "Generic delta kernel error: No files in log segment");
        assertInstanceOf(
            TableNotFoundException.class,
            JnrErrors.translate(rust, JnrErrors.Context.tableLoad("/table")));
    }

    @Test
    void translateLeavesOtherGenericErrorsAlone() {
        // Guard against over-classifying: only the exact empty-log-segment message may become a
        // missing table. Log corruption and caller-bound errors must stay generic.
        String[] otherGenericMessages = {
            "Generic delta kernel error: LogSegment end version 5 not the same as the specified "
                + "end version 7",
            "Generic delta kernel error: start_version (9) must be <= end_version (3)",
            "Generic delta kernel error: The number of commit files: 2 does not match the "
                + "expected range (start_version: 0, end_version: 5): expected 6 commit files",
        };
        for (String message : otherGenericMessages) {
            RuntimeException translated = JnrErrors.translate(
                JnrErrors.tagError("snapshot_builder_build", 5, message),
                JnrErrors.Context.tableLoad("/table"));
            assertEquals(KernelException.class, translated.getClass(), message);
        }
    }

    @Test
    void emptyLogSegmentRemapNeedsTableLoadContext() {
        // Without a table path there is nothing to name as missing, so it stays generic.
        RustKernelException[] errors = {
            JnrErrors.tagError("snapshot_builder_build", 49, "No table version found."),
            JnrErrors.tagError(
                "snapshot_builder_build", 5,
                "Generic delta kernel error: No files in log segment"),
        };
        for (RustKernelException error : errors) {
            assertEquals(
                KernelException.class,
                JnrErrors.translate(error, JnrErrors.Context.none()).getClass());
        }
    }

    @Test
    void etypeNamesIncludeCurrentKernelErrors() {
        String[] names = {
            "RowTrackingChangeFeedUnsupported",
            "CancelledError",
            "InvalidTransactionStateError",
            "InvalidLogSegment",
            "UnpublishedVersionError",
            "EmptyLogError",
            "InvalidSnapshotHint",
            "StartVersionNotFound",
            "InvalidGeoParamsError",
            "MaxCatalogVersionError"
        };
        for (int index = 0; index < names.length; index++) {
            assertEquals(names[index], JnrErrors.etypeName(44 + index));
        }
    }

    // === Commit-range errors ===

    @Test
    void translateMapsCommitRangeEmptyLogToCommitRangeNotFound() {
        RustKernelException rust =
            JnrErrors.tagError("commit_range_builder_build", 49, "No table version found.");

        CommitRangeNotFoundException translated = assertInstanceOf(
            CommitRangeNotFoundException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 5L, OptionalLong.empty())));

        assertEquals("/table", translated.getTablePath());
        assertEquals(5L, translated.getStartVersion());
        assertEquals(Optional.empty(), translated.getEndVersion());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsBoundedCommitRangeEmptyLogToCommitRangeNotFound() {
        RustKernelException rust =
            JnrErrors.tagError("commit_range_builder_build", 49, "No table version found.");

        CommitRangeNotFoundException translated = assertInstanceOf(
            CommitRangeNotFoundException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 5L, OptionalLong.of(9L))));

        assertEquals(5L, translated.getStartVersion());
        assertEquals(Optional.of(9L), translated.getEndVersion());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsCommitRangeStartVersionNotFoundWithEarliestVersion() {
        RustKernelException rust = JnrErrors.tagError(
            "commit_range_builder_build",
            51,
            "Start version 1 is not available; earliest available version is 3.");

        StartVersionNotFoundException translated = assertInstanceOf(
            StartVersionNotFoundException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 1L, OptionalLong.empty())));

        assertEquals("/table", translated.getTablePath());
        assertEquals(1L, translated.getStartVersionRequested());
        assertEquals(Optional.of(3L), translated.getEarliestAvailableVersion());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsCommitRangeStartVersionNotFoundWithoutKernelMessage() {
        // No kernel message reached the bridge: the etype alone still classifies the error, but
        // the earliest available version is unknown.
        RustKernelException rust = JnrErrors.tagError("commit_range_builder_build", 51, 1);

        StartVersionNotFoundException translated = assertInstanceOf(
            StartVersionNotFoundException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 1L, OptionalLong.empty())));

        assertEquals(1L, translated.getStartVersionRequested());
        assertEquals(Optional.empty(), translated.getEarliestAvailableVersion());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsCommitRangeMidGapToInvalidTable() {
        // Requested start 0 is present, but version 1 is missing -- a hole in the range, named by
        // a MissingVersion after the requested start.
        RustKernelException rust = JnrErrors.tagError(
            "commit_range_builder_build",
            15,
            "Table version 1 is missing or unavailable for this log operation.");

        InvalidTableException translated = assertInstanceOf(
            InvalidTableException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 0L, OptionalLong.empty())));

        assertTrue(translated.getMessage().contains("versions are not contiguous"),
            "mid-gap must carry the JVM kernel's non-contiguous wording; got: "
                + translated.getMessage());
        assertSame(rust, translated.getCause());
    }

    @Test
    void translateMapsCommitRangeInvalidLogSegmentToInvalidTable() {
        RustKernelException rust = JnrErrors.tagError(
            "commit_range_builder_build",
            47,
            "Invalid log segment: Expected contiguous commit files, but the version after "
                + "Commit(18446744073709551615.json) overflows");

        InvalidTableException translated = assertInstanceOf(
            InvalidTableException.class,
            JnrErrors.translate(
                rust, JnrErrors.Context.commitRange("/table", 0L, OptionalLong.empty())));
        assertSame(rust, translated.getCause());
    }

    @Test
    void commitRangeRemapsDoNotFireWithoutCommitRangeContext() {
        // The commit-range etypes remap only under commit-range context; without context they
        // stay a generic KernelException.
        RustKernelException[] errors = {
            JnrErrors.tagError("snapshot_builder_build", 15,
                "Table version 0 is missing or unavailable for this log operation."),
            JnrErrors.tagError("snapshot_builder_build", 47,
                "Invalid log segment: ascending_commit_files is not sorted"),
            JnrErrors.tagError("snapshot_builder_build", 49, "No table version found."),
            JnrErrors.tagError("snapshot_builder_build", 51,
                "Start version 1 is not available; earliest available version is 3."),
        };
        for (RustKernelException rust : errors) {
            RuntimeException translated = JnrErrors.translate(rust, JnrErrors.Context.none());
            assertEquals(KernelException.class, translated.getClass(), rust.getMessage());
        }
    }

    @Test
    void translateMapsTransactionCommitConflict() {
        RustKernelException rust = JnrErrors.tagError(
            "commit", 5, "Generic delta kernel error: commit conflict at version 8");
        ConcurrentWriteException translated = assertInstanceOf(
            ConcurrentWriteException.class,
            JnrErrors.translate(rust, JnrErrors.Context.transactionCommit()));
        assertSame(rust, translated.getCause());
    }

    @Test
    void commitConflictRemapNeedsTransactionCommitContextAndExactMessage() {
        String message = "Generic delta kernel error: commit conflict at version 8";
        assertEquals(
            KernelException.class,
            JnrErrors.translate(
                JnrErrors.tagError("commit", 5, message), JnrErrors.Context.none()).getClass());
        assertEquals(
            KernelException.class,
            JnrErrors.translate(
                JnrErrors.tagError("commit", 35,
                    "Unsupported: commit failed: retryable transaction not supported in FFI "
                        + "(yet)"),
                JnrErrors.Context.transactionCommit()).getClass());
    }

    @Test
    void isLogHistoryRecognizesTheEtypeRegardlessOfMessage() {
        // Recognition keys off the etype, so it holds for a kernel-supplied message too. The
        // kernel's LogHistory variant is #[error(transparent)], so such a message carries the
        // inner error's text and never names the variant.
        RustKernelException withKernelMessage =
            JnrErrors.tagError("latest_version_as_of", 43, "No commits found in log directory /t");
        assertTrue(JnrErrors.isLogHistory(withKernelMessage));

        assertTrue(JnrErrors.isLogHistory(JnrErrors.tagError("latest_version_as_of", 43, 1)));
        assertFalse(JnrErrors.isLogHistory(JnrErrors.tagError("latest_version_as_of", 6, 1)));
    }

    // === engineScopedError: prefer the engine's stashed callback message ===

    /**
     * A JNR engine (implements both {@link Engine} and {@link JnrEngine}, matching the real
     * {@code JnrDefaultEngine} shape) that reports a canned engine-scoped error.
     */
    private static final class StubEngine implements Engine, JnrEngine {
        private final Optional<RustException> error;

        StubEngine(Optional<RustException> error) {
            this.error = error;
        }

        @Override
        public <R> R withHandle(Function<Pointer, R> operation) {
            return operation.apply(null);
        }

        @Override
        public <R> R withMaterializedHandle(
                String tablePath, PathEncoding pathEncoding, Function<Pointer, R> operation) {
            return operation.apply(null);
        }
        @Override public void close() { }

        @Override
        public Optional<RustException> lastEngineError(String operation) {
            return error;
        }
    }

    /** A non-JNR engine, to exercise the "engine can't supply a message" branch. */
    private static final class PlainEngine implements Engine {
        @Override public void close() { }
    }

    @Test
    void prefersEngineCapturedMessage() {
        // etype 8 == ObjectStoreError; without the fix this would be the bare etype/tag fallback.
        Engine engine = new StubEngine(Optional.of(
            new RustKernelException(
                "snapshot_builder_build", 8, "No such bucket: s3://missing/_delta_log")));
        RustKernelException e =
            assertInstanceOf(RustKernelException.class,
                JnrErrors.engineScopedCarrier("snapshot_builder_build", engine, 8, 1));
        assertEquals("No such bucket: s3://missing/_delta_log", e.getMessage());
        assertEquals(8, e.etype());
        assertEquals("snapshot_builder_build", e.op());
    }

    @Test
    void engineCapturedDeltaErrorDoesNotUseTheKernelCodeFallback() {
        DeltaException captured = new DeltaException(
            "snapshot_builder_build", "DELTA_PATH_DOES_NOT_EXIST", "42K03",
            Map.of("path", "/missing"), "missing path");
        Engine engine = new StubEngine(Optional.of(captured));
        RustException error = JnrErrors.engineScopedCarrier(
            "snapshot_builder_build", engine, KernelError.ObjectStoreError.discriminant(), 1);
        assertSame(captured, error);
        TableNotFoundException translated = assertInstanceOf(TableNotFoundException.class,
            JnrErrors.translate(error, JnrErrors.Context.tableLoad("/missing")));
        assertSame(captured, translated.getCause());
    }

    @Test
    void fallsBackToCallSiteEtypeWhenNoMessage() {
        // No message captured -> use this call's own etype/tag, not any engine-held value.
        Engine engine = new StubEngine(Optional.empty());
        RustKernelException e =
            assertInstanceOf(RustKernelException.class,
                JnrErrors.engineScopedCarrier("snapshot_builder_build", engine, 8, 1));
        String msg = e.getMessage();
        assertTrue(msg.contains("ObjectStoreError"), msg);  // etype 8 == ObjectStoreError
        assertTrue(msg.contains("etype=8"), msg);
        assertTrue(msg.contains("tag=1"), msg);
    }

    @Test
    void fallsBackToCallSiteEtypeForNonJnrEngine() {
        // A non-JnrEngine can't supply a message; use the call-site etype/tag.
        RustKernelException e =
            assertInstanceOf(RustKernelException.class,
                JnrErrors.engineScopedCarrier("scan_builder_build", new PlainEngine(), 8, 1));
        String msg = e.getMessage();
        assertTrue(msg.contains("scan_builder_build"), msg);
        assertTrue(msg.contains("ObjectStoreError"), msg);
        assertTrue(msg.contains("etype=8"), msg);
    }

    // === Interrupts are not faults ===

    @Test
    void engineScopedErrorReportsAnInterruptAsInterrupted() {
        // An engine callback interrupted mid-read: the interrupt is reachable as a cause, so the
        // failure must not keep the kernel-fault classification. UncheckedIOException is what
        // callers unwrap to recognize a cancelled operation.
        RustKernelException carrier =
            new RustKernelException("commit_range_commits_next", 5, "read cancelled");
        carrier.initCause(new ClosedByInterruptException());
        Engine engine = new StubEngine(Optional.of(carrier));

        RuntimeException reported =
            JnrErrors.engineScopedError("commit_range_commits_next", engine, 5, 1);

        UncheckedIOException interrupted = assertInstanceOf(UncheckedIOException.class, reported);
        assertInstanceOf(ClosedByInterruptException.class, interrupted.getCause());
        assertEquals("read cancelled", interrupted.getMessage());
    }

    @Test
    void interruptedExceptionBecomesAnIoException() {
        // InterruptedException is not an IOException, so it cannot be UncheckedIOException's cause
        // directly; it is converted while staying reachable underneath.
        RustKernelException carrier = new RustKernelException("commit", 5, "cancelled");
        carrier.initCause(new java.util.concurrent.ExecutionException(new InterruptedException()));

        UncheckedIOException reported = assertInstanceOf(
            UncheckedIOException.class,
            JnrErrors.engineScopedError("commit", new StubEngine(Optional.of(carrier)), 5, 1));

        InterruptedIOException cause =
            assertInstanceOf(InterruptedIOException.class, reported.getCause());
        assertInstanceOf(InterruptedException.class, cause.getCause());
    }

    @Test
    void engineScopedErrorKeepsNonInterruptFailuresClassified() {
        // Only interrupts are reclassified; every other failure keeps the carrier so the mappings
        // callers depend on still apply.
        RustKernelException carrier =
            new RustKernelException("snapshot_builder_build", 8, "No such bucket");
        carrier.initCause(new java.io.FileNotFoundException("missing"));

        assertInstanceOf(
            RustKernelException.class,
            JnrErrors.engineScopedError(
                "snapshot_builder_build", new StubEngine(Optional.of(carrier)), 8, 1));
    }

    @Test
    void translateReportsAnInterruptAsInterrupted() {
        // translate() is the other exit; an interrupt must not be classified as an engine fault
        // there either, even though etype 6 otherwise maps to KernelEngineException.
        RustKernelException rust = JnrErrors.tagError("read", 6, "cancelled");
        rust.initCause(new ClosedByInterruptException());

        assertInstanceOf(
            UncheckedIOException.class, JnrErrors.translate(rust, JnrErrors.Context.none()));
    }

    @Test
    void translateStillClassifiesFailuresWithACauseThatIsNotAnInterrupt() {
        // Guard against over-matching: a cause chain that holds no interrupt is untouched.
        RustKernelException rust = JnrErrors.tagError("read", 6, "io failed");
        rust.initCause(new java.io.IOException("disk"));

        assertInstanceOf(
            KernelEngineException.class, JnrErrors.translate(rust, JnrErrors.Context.none()));
    }
}
