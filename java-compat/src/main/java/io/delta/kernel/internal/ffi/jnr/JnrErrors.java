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
import io.delta.unified_kernel.internal.ffi.CallbackError;
import io.delta.unified_kernel.internal.ffi.ErrorCallback;

import io.delta.kernel.engine.Engine;

import jnr.ffi.Pointer;
import jnr.ffi.Runtime;

import java.io.IOException;
import java.io.InterruptedIOException;
import java.io.UncheckedIOException;
import java.nio.channels.ClosedByInterruptException;
import java.util.Collections;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.regex.Matcher;
import java.util.regex.Pattern;

import io.delta.unified_kernel.exceptions.DeltaException;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.exceptions.RustKernelException;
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

/**
 * Decoding and translation of JNR-side {@code ExternResult} errors, in two layers:
 *
 * <ol>
 *   <li><b>Produce</b> ({@link #tagError}): every Rust failure becomes a low-level
 *       {@link RustException} carrying its operation name and native variant diagnostics. This is
 *       what Unified Kernel call sites throw.
 *   <li><b>Translate</b> ({@link #translate}): each public compatibility API catches
 *       {@link RustException} and maps it to the matching
 *       {@code io.delta.kernel.exceptions} type (keeping the Rust error as the cause) so
 *       the low-level type never escapes to callers.
 * </ol>
 *
 * <p>Callers that already have a kernel error-callback (e.g.
 * {@link JnrDefaultEngine#withHandle}) reach through
 * {@link ErrorCallback#toException} for richer messages instead.
 */
public final class JnrErrors extends io.delta.unified_kernel.internal.ffi.KernelErrors {

    // === FFIKernelError discriminants from delta_kernel_ffi.h ===
    // Explicit values are stable (not declaration order). Keep in sync with the generated
    // delta_kernel_ffi.h (the ABI-authoritative header) when upstream adds a variant.
    private static final int ETYPE_UNKNOWN = 0;
    private static final int ETYPE_FFI = 1;
    private static final int ETYPE_ARROW = 2;
    private static final int ETYPE_ENGINE_DATA_TYPE = 3;
    private static final int ETYPE_EXTRACT = 4;
    private static final int ETYPE_GENERIC = 5;
    private static final int ETYPE_IO = 6;
    private static final int ETYPE_PARQUET = 7;
    private static final int ETYPE_OBJECT_STORE = 8;
    private static final int ETYPE_OBJECT_STORE_PATH = 9;
    private static final int ETYPE_REQWEST = 10;
    private static final int ETYPE_FILE_NOT_FOUND = 11;
    private static final int ETYPE_MISSING_COLUMN = 12;
    private static final int ETYPE_UNEXPECTED_COLUMN_TYPE = 13;
    private static final int ETYPE_MISSING_DATA = 14;
    private static final int ETYPE_MISSING_VERSION = 15;
    private static final int ETYPE_DELETION_VECTOR = 16;
    private static final int ETYPE_INVALID_URL = 17;
    private static final int ETYPE_MALFORMED_JSON = 18;
    private static final int ETYPE_MISSING_METADATA = 19;
    private static final int ETYPE_MISSING_PROTOCOL = 20;
    private static final int ETYPE_INVALID_PROTOCOL = 21;
    private static final int ETYPE_MISSING_METADATA_AND_PROTOCOL = 22;
    private static final int ETYPE_PARSE = 23;
    private static final int ETYPE_JOIN_FAILURE = 24;
    private static final int ETYPE_UTF8 = 25;
    private static final int ETYPE_PARSE_INT = 26;
    private static final int ETYPE_INVALID_COLUMN_MAPPING_MODE = 27;
    private static final int ETYPE_INVALID_TABLE_LOCATION = 28;
    private static final int ETYPE_INVALID_DECIMAL = 29;
    private static final int ETYPE_INVALID_STRUCT_DATA = 30;
    private static final int ETYPE_INTERNAL = 31;
    private static final int ETYPE_INVALID_EXPRESSION = 32;
    private static final int ETYPE_INVALID_LOG_PATH = 33;
    private static final int ETYPE_FILE_ALREADY_EXISTS = 34;
    private static final int ETYPE_UNSUPPORTED = 35;
    private static final int ETYPE_PARSE_INTERVAL = 36;
    private static final int ETYPE_CHANGE_DATA_FEED_UNSUPPORTED = 37;
    private static final int ETYPE_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA = 38;
    private static final int ETYPE_INVALID_CHECKPOINT = 39;
    private static final int ETYPE_LITERAL_EXPRESSION_TRANSFORM = 40;
    private static final int ETYPE_CHECKPOINT_WRITE = 41;
    private static final int ETYPE_SCHEMA = 42;
    private static final int ETYPE_LOG_HISTORY = 43;
    private static final int ETYPE_ROW_TRACKING_CHANGE_FEED_UNSUPPORTED = 44;
    private static final int ETYPE_CANCELLED = 45;
    private static final int ETYPE_INVALID_TRANSACTION_STATE = 46;
    private static final int ETYPE_INVALID_LOG_SEGMENT = 47;
    private static final int ETYPE_UNPUBLISHED_VERSION = 48;
    private static final int ETYPE_EMPTY_LOG = 49;
    private static final int ETYPE_INVALID_SNAPSHOT_HINT = 50;
    private static final int ETYPE_START_VERSION_NOT_FOUND = 51;
    private static final int ETYPE_MAX_CATALOG_VERSION = 53;
    private static final int ETYPE_COMMIT_RANGE = 55;

    // === Mapped to Java Kernel exceptions ===
    // Everything not listed here falls back to a generic KernelException
    // (with the RustKernelException as its cause).

    /** Engine / I/O layer failures -> {@link KernelEngineException} (any context). */
    private static final int[] ENGINE_ERRORS = {
        ETYPE_ARROW,
        ETYPE_ENGINE_DATA_TYPE,
        ETYPE_IO,
        ETYPE_PARQUET,
        ETYPE_OBJECT_STORE,
        ETYPE_OBJECT_STORE_PATH,
        ETYPE_REQWEST,
    };

    /** Table-load context only: missing table at path -> {@link TableNotFoundException}. */
    private static final int[] TABLE_LOAD_NOT_FOUND = {
        ETYPE_FILE_NOT_FOUND,
    };

    /**
     * Older kernel libraries report an absent/empty {@code _delta_log} during table load as a
     * {@code GenericError}, so the etype alone cannot distinguish "not a Delta table" from any
     * other generic failure. Match the exact legacy message so this one case reaches
     * {@link TableNotFoundException}. Current libraries use {@link #ETYPE_EMPTY_LOG} directly.
     *
     * <p>Deliberately anchored: a looser match would silently reclassify unrelated generic failures
     * (log corruption, caller-supplied version bounds) as a missing table. Remove this fallback
     * once compatibility with older kernel libraries is no longer needed.
     */
    private static final String EMPTY_LOG_SEGMENT_MESSAGE = "No files in log segment";

    /**
     * History reconstruction hit a gap in the log (a version whose commit file is absent, so the
     * requested snapshot cannot be recreated). The Rust kernel signals this as {@code LogHistory}
     * ({@link #ETYPE_LOG_HISTORY}) and supplies no message body, whereas the JVM kernel throws a
     * {@code KernelException} whose message begins with {@code "Missing delta file"}. The V2
     * connector keys its no-recreatable-history handling on that JVM message, so re-synthesize it
     * here to keep the two backends' user-facing behavior identical without a connector change.
     */
    private static final String MISSING_DELTA_FILE_MESSAGE = "Missing delta file";

    /**
     * The kernel's diagnostic when it builds a snapshot from a log with no replay base: there is no
     * checkpoint and the first commit is above version 0, so replay would have to start at a
     * version 0 that is gone. The kernel reports {@code MissingVersion(0)}
     * ({@link #ETYPE_MISSING_VERSION}) with this exact wording. Its history cannot be recreated,
     * which is what {@link #MISSING_DELTA_FILE_MESSAGE} tells the V2 connector.
     *
     * <p>Deliberately anchored on the full message and used only for a build of the latest
     * snapshot (see {@link Context#latestSnapshotBuild}). {@code MissingVersion} also names a
     * version the caller asked for that the log does not reach, a gap inside a commit range, and
     * any other version; none of those is a lost history base, and none matches this text.
     */
    private static final String MISSING_REPLAY_BASE_MESSAGE =
        "Table version 0 is missing or unavailable for this log operation.";

    /** Parses the earliest available version from a StartVersionNotFound message. */
    private static final Pattern START_VERSION_NOT_FOUND_MESSAGE =
        Pattern.compile("earliest available version is ([0-9]+)");

    private static final Pattern UNSUPPORTED_PROTOCOL_VERSION_MESSAGE = Pattern.compile(
        "^Unsupported: Unsupported minimum (reader|writer) version ([0-9]+)$");

    private static final Pattern UNSUPPORTED_TABLE_FEATURE_MESSAGE = Pattern.compile(
        "^Unsupported: Feature '([^']+)' is not supported(?: by kernel| for .+)?$");

    /** JVM wording for a gap after the requested start commit. */
    private static final String COMMIT_FILES_NOT_CONTIGUOUS_MESSAGE =
        "versions are not contiguous";

    private static final Pattern COMMIT_CONFLICT_MESSAGE = Pattern.compile(
        "^Generic delta kernel error: commit conflict at version ([0-9]+)$");
    /**
     * A non-existent table path is reported by the kernel as {@code InvalidTableLocation}
     * ({@link #ETYPE_INVALID_TABLE_LOCATION}) with this exact wording (kernel {@code utils.rs}:
     * {@code Error::InvalidTableLocation("Path does not exist: ...")}). Map that one case to
     * {@link TableNotFoundException} -- the not-found signal the connector expects (the JVM backend
     * already throws it here, and the catalog needs it to fall back to V1 under AUTO) -- not the
     * corrupt-table {@link InvalidTableException} the etype alone would yield.
     *
     * <p>Deliberately anchored on the message: the other {@code InvalidTableLocation} variants
     * ("... is not a directory", URL-construction failures) do not contain it and correctly stay
     * invalid-table. Engine creation still uses this path before snapshot error classification.
     */
    private static final String MISSING_PATH_MESSAGE = "Path does not exist";

    /**
     * Table-load context only: schema the backend cannot represent ->
     * {@link IllegalArgumentException} with the Rust error as its cause.
     */
    private static final int[] TABLE_LOAD_UNSUPPORTED_SCHEMA = {
        ETYPE_SCHEMA,
    };

    /** Table-load context only: corrupt / incomplete state -> {@link InvalidTableException}. */
    private static final int[] TABLE_LOAD_INVALID_TABLE = {
        ETYPE_MISSING_METADATA,
        ETYPE_MISSING_PROTOCOL,
        ETYPE_INVALID_PROTOCOL,
        ETYPE_MISSING_METADATA_AND_PROTOCOL,
        ETYPE_INVALID_COLUMN_MAPPING_MODE,
        ETYPE_INVALID_TABLE_LOCATION,
    };

    /** Call-site-specific mappings. Global mappings run before these. */
    private enum CallSite {
        NONE {
            @Override
            Optional<RuntimeException> translate(
                    RustKernelException rustError, Context context, int etype, String message) {
                return Optional.empty();
            }
        },

        TABLE_LOAD {
            @Override
            Optional<RuntimeException> translate(
                    RustKernelException rustError, Context context, int etype, String message) {
                String tablePath = context.tablePath;
                if (contains(TABLE_LOAD_NOT_FOUND, etype)
                        || isEmptyLogSegment(etype, message)
                        || isMissingTableLocation(etype, message)) {
                    return Optional.of(new TableNotFoundException(tablePath, message, rustError));
                }
                if (contains(TABLE_LOAD_UNSUPPORTED_SCHEMA, etype)) {
                    return Optional.of(unsupportedSchemaError(tablePath, rustError));
                }
                if (contains(TABLE_LOAD_INVALID_TABLE, etype)) {
                    return Optional.of(new InvalidTableException(tablePath, message, rustError));
                }
                // The latest snapshot cannot be built because the log lost its base. Give it
                // the wording LogHistory gets, so the connector reports no recreatable history.
                if (context.latestSnapshotBuild && isMissingReplayBase(etype, message)) {
                    return Optional.of(new KernelException(
                        MISSING_DELTA_FILE_MESSAGE + ": " + message, rustError));
                }
                Optional<RuntimeException> unsupported =
                    translateUnsupported(rustError, tablePath, etype, message);
                if (unsupported.isPresent()) {
                    return unsupported;
                }
                return Optional.empty();
            }

            /** Table-load Delta conditions with a Java Kernel equivalent; empty for others. */
            @Override
            Optional<RuntimeException> translate(DeltaException deltaError, Context context) {
                // Condition names come from the delta-kernel-rs error catalog
                // (kernel/error_catalog/delta-error-classes.json).
                String tablePath = context.tablePath;
                String message = deltaError.getMessage();
                switch (deltaError.condition()) {
                    case "DELTA_PATH_DOES_NOT_EXIST":
                    // Matches the legacy FileNotFound etype (TABLE_LOAD_NOT_FOUND) so the
                    // structured native does not change behavior. The table exists here: replay
                    // after a checkpoint hit a missing commit. The JVM backend reports this as
                    // "Missing delta file"; aligning the two is a separate behavior change.
                    case "DELTA_LOG_FILE_NOT_FOUND":
                        return Optional.of(
                            new TableNotFoundException(tablePath, message, deltaError));
                    case "DELTA_ADAPTIVE_METADATA_REQUIRES_COLUMN_MAPPING_ID_MODE":
                        return Optional.of(
                            new InvalidTableException(tablePath, message, deltaError));
                    case "DELTA_PARSING_UNSUPPORTED_DATA_TYPE":
                        return Optional.of(unsupportedSchemaError(tablePath, deltaError));
                    default:
                        return Optional.empty();
                }
            }
        },

        COMMIT_RANGE {
            @Override
            Optional<RuntimeException> translate(
                    RustKernelException rustError, Context context, int etype, String message) {
                if (etype == ETYPE_EMPTY_LOG) {
                    CommitRangeNotFoundException translated = new CommitRangeNotFoundException(
                        context.tablePath,
                        context.startVersion.getAsLong(),
                        boxed(context.endVersion));
                    translated.initCause(rustError);
                    return Optional.of(translated);
                } else if (etype == ETYPE_START_VERSION_NOT_FOUND) {
                    OptionalLong earliest = parseVersion(START_VERSION_NOT_FOUND_MESSAGE, message);
                    StartVersionNotFoundException translated = new StartVersionNotFoundException(
                        context.tablePath, context.startVersion.getAsLong(), boxed(earliest));
                    translated.initCause(rustError);
                    return Optional.of(translated);
                } else if (etype == ETYPE_MISSING_VERSION) {
                    return Optional.of(new InvalidTableException(
                        context.tablePath,
                        COMMIT_FILES_NOT_CONTIGUOUS_MESSAGE + ": " + message,
                        rustError));
                } else if (etype == ETYPE_INVALID_LOG_SEGMENT) {
                    return Optional.of(
                        new InvalidTableException(context.tablePath, message, rustError));
                }
                return Optional.empty();
            }
        },

        TRANSACTION_COMMIT {
            @Override
            Optional<RuntimeException> translate(
                    RustKernelException rustError, Context context, int etype, String message) {
                if (etype == ETYPE_GENERIC && message != null
                        && COMMIT_CONFLICT_MESSAGE.matcher(message).matches()) {
                    return Optional.of(new ConcurrentWriteException(message, rustError));
                }
                return Optional.empty();
            }
        };

        abstract Optional<RuntimeException> translate(
            RustKernelException rustError, Context context, int etype, String message);

        /** Structured Delta condition mapping; empty keeps the generic translation. */
        Optional<RuntimeException> translate(DeltaException deltaError, Context context) {
            return Optional.empty();
        }
    }

    /** Context supplied by the public boundary catching a {@link RustException}. */
    static final class Context {
        private static final Context NONE = new Context(CallSite.NONE, null);

        private final CallSite callSite;
        private final String tablePath;
        private final OptionalLong startVersion;
        private final OptionalLong endVersion;
        /** The failed call built the latest snapshot: the caller requested no version. */
        private final boolean latestSnapshotBuild;

        private Context(CallSite callSite, String tablePath) {
            this(callSite, tablePath, OptionalLong.empty(), OptionalLong.empty(), false);
        }

        private Context(
                CallSite callSite,
                String tablePath,
                OptionalLong startVersion,
                OptionalLong endVersion,
                boolean latestSnapshotBuild) {
            this.callSite = callSite;
            this.tablePath = tablePath;
            this.startVersion = startVersion;
            this.endVersion = endVersion;
            this.latestSnapshotBuild = latestSnapshotBuild;
        }

        /** No table-path context: only context-free mappings apply. */
        static Context none() {
            return NONE;
        }

        /** Snapshot / table open: enables table-path mappings. */
        static Context tableLoad(String tablePath) {
            return new Context(CallSite.TABLE_LOAD, tablePath);
        }

        /**
         * Build of the latest snapshot, with no requested version: the table-load mappings, plus
         * the one that is only unambiguous when the caller did not ask for a version.
         */
        static Context latestSnapshotBuild(String tablePath) {
            return new Context(
                CallSite.TABLE_LOAD, tablePath, OptionalLong.empty(), OptionalLong.empty(), true);
        }

        /**
         * Commit range construction: enables commit-range mappings. {@code startVersion} and
         * {@code endVersion} are the resolved requested bounds ({@code endVersion} is empty for an
         * open-ended range); the translated exceptions report them.
         */
        static Context commitRange(String tablePath, long startVersion, OptionalLong endVersion) {
            return new Context(
                CallSite.COMMIT_RANGE, tablePath, OptionalLong.of(startVersion), endVersion, false);
        }

        /** Transaction commit: enables write-conflict translation. */
        static Context transactionCommit() {
            return new Context(CallSite.TRANSACTION_COMMIT, null);
        }
    }

    private JnrErrors() {}

    /**
     * Translates a native failure without table-load or commit-specific context.
     *
     * @param rustError native failure retained as the translated exception's cause
     * @return the corresponding Java Kernel exception
     */
    public static RuntimeException translate(RustException rustError) {
        return translate(rustError, Context.none());
    }

    /**
     * Translate a low-level {@link RustException} into the matching user-facing
     * {@code io.delta.kernel.exceptions} type, keeping {@code rustError} as the cause. Called at
     * each public Java Kernel compatibility boundary so the low-level type never escapes.
     *
     * <p>Engine/IO etypes map to {@link KernelEngineException} regardless of context;
     * {@link Context#tableLoad} additionally enables the mappings that are only unambiguous while
     * opening a table. A Rust error with no more specific Java equivalent surfaces as the cause of
     * a generic {@link KernelException} rather than as the {@link RustException} itself.
     */
    static RuntimeException translate(RustException rustError, Context context) {
        String message = rustError.getMessage();

        // An interrupted read means the caller cancelled. Keep that signal visible.
        Optional<IOException> interrupted = asInterrupted(rustError);
        if (interrupted.isPresent()) {
            return interruptedFailure(rustError, interrupted.get());
        }

        if (rustError instanceof DeltaException deltaError) {
            return context.callSite.translate(deltaError, context)
                .orElseGet(() -> new KernelException(message, deltaError));
        }
        if (!(rustError instanceof RustKernelException kernelError)) {
            return new KernelException(message, rustError);
        }
        int etype = kernelError.etype();

        if (contains(ENGINE_ERRORS, etype)) {
            return new KernelEngineException(rustError.op(), rustError);
        }

        if (etype == ETYPE_MAX_CATALOG_VERSION) {
            return new MaxCatalogVersionException(message, rustError);
        }

        // LogHistory carries no kernel message; give it the JVM kernel's "Missing delta file"
        // wording so the connector's no-recreatable-history handling recognizes it identically.
        if (etype == ETYPE_LOG_HISTORY) {
            return new KernelException(MISSING_DELTA_FILE_MESSAGE + ": " + message, rustError);
        }

        Optional<RuntimeException> callSiteSpecific =
            context.callSite.translate(kernelError, context, etype, message);
        if (callSiteSpecific.isPresent()) {
            return callSiteSpecific.get();
        }

        return new KernelException(message, rustError);
    }

    /**
     * Parse the version captured by the first group of {@code pattern} in a kernel message; empty
     * if the message is absent or does not match.
     */
    private static OptionalLong parseVersion(Pattern pattern, String message) {
        if (message == null) {
            return OptionalLong.empty();
        }
        Matcher matcher = pattern.matcher(message);
        return matcher.find()
            ? OptionalLong.of(Long.parseLong(matcher.group(1)))
            : OptionalLong.empty();
    }

    private static Optional<Long> boxed(OptionalLong value) {
        return value.isPresent() ? Optional.of(value.getAsLong()) : Optional.empty();
    }

    /** Java Kernel's table-load failure for a schema this backend cannot represent. */
    private static IllegalArgumentException unsupportedSchemaError(
            String tablePath, RustException rustError) {
        return new IllegalArgumentException(
            "Delta Kernel cannot represent the schema of the table at " + tablePath, rustError);
    }

    private static Optional<RuntimeException> translateUnsupported(
            RustKernelException rustError, String tablePath, int etype, String message) {
        if (etype != ETYPE_UNSUPPORTED || message == null) {
            return Optional.empty();
        }
        Matcher protocolMatcher = UNSUPPORTED_PROTOCOL_VERSION_MESSAGE.matcher(message);
        if (protocolMatcher.matches()) {
            boolean reader = protocolMatcher.group(1).equals("reader");
            int version = Integer.parseInt(protocolMatcher.group(2));
            UnsupportedProtocolVersionException translated =
                new UnsupportedProtocolVersionException(
                    tablePath,
                    reader ? version : -1,
                    reader ? -1 : version,
                    reader
                        ? UnsupportedProtocolVersionException.ProtocolVersionType.READER
                        : UnsupportedProtocolVersionException.ProtocolVersionType.WRITER);
            translated.initCause(rustError);
            return Optional.of(translated);
        }
        Matcher featureMatcher = UNSUPPORTED_TABLE_FEATURE_MESSAGE.matcher(message);
        if (featureMatcher.matches()) {
            UnsupportedTableFeatureException translated =
                new UnsupportedTableFeatureException(
                    tablePath, Collections.singleton(featureMatcher.group(1)), message);
            translated.initCause(rustError);
            return Optional.of(translated);
        }
        return Optional.empty();
    }

    /** Whether the kernel failure means that the path has no readable {@code _delta_log}. */
    private static boolean isEmptyLogSegment(int etype, String message) {
        return etype == ETYPE_EMPTY_LOG
            || (etype == ETYPE_GENERIC
                && message != null
                && message.endsWith(EMPTY_LOG_SEGMENT_MESSAGE));
    }

    /**
     * Whether an {@code InvalidTableLocation} error denotes a non-existent path (a not-found
     * signal) rather than a present-but-invalid table. Anchored on {@link #MISSING_PATH_MESSAGE}.
     */
    private static boolean isMissingTableLocation(int etype, String message) {
        return etype == ETYPE_INVALID_TABLE_LOCATION
            && message != null
            && message.contains(MISSING_PATH_MESSAGE);
    }

    /** Whether a snapshot build failed because the log has no base to replay from version 0. */
    private static boolean isMissingReplayBase(int etype, String message) {
        return etype == ETYPE_MISSING_VERSION && MISSING_REPLAY_BASE_MESSAGE.equals(message);
    }

    /** Whether {@code error} is the kernel's LogHistory failure. */
    static boolean isLogHistory(RustException error) {
        return error instanceof RustKernelException kernel
            && kernel.etype() == ETYPE_LOG_HISTORY;
    }

    private static boolean contains(int[] etypes, int etype) {
        for (int candidate : etypes) {
            if (candidate == etype) {
                return true;
            }
        }
        return false;
    }

    /**
     * Wraps an interrupt so it stays recognizable as one to the caller.
     *
     * <p>The JVM backend returns callback exceptions directly from kernel iterators. The FFI path
     * only gives us an error code and message, so this class has to rebuild the Java exception.
     *
     * <p>{@link UncheckedIOException} is already unwrapped by callers that look for cancelled
     * operations. Spark streaming depends on finding the interrupt in the cause chain.
     */
    private static UncheckedIOException interruptedFailure(
            RustException rustError, IOException interrupted) {
        return new UncheckedIOException(rustError.getMessage(), interrupted);
    }

    /**
     * If this failure was caused by an interrupt, returns the {@link IOException} to report as its
     * cause, or empty when it was not.
     *
     * <p>Walk the whole cause chain because the engine may wrap the interrupt before it reaches the
     * FFI boundary. Existing {@link IOException}s are kept; {@link InterruptedException} is
     * converted.
     */
    private static Optional<IOException> asInterrupted(Throwable error) {
        for (Throwable current = error; current != null; current = current.getCause()) {
            if (current instanceof ClosedByInterruptException
                || current instanceof InterruptedIOException) {
                return Optional.of((IOException) current);
            }
            if (current instanceof InterruptedException) {
                InterruptedIOException interrupted = new InterruptedIOException(error.getMessage());
                interrupted.initCause(current);
                return Optional.of(interrupted);
            }
            if (current.getCause() == current) {
                break;
            }
        }
        return Optional.empty();
    }


    static <T> T unwrapEngine(String operation, Engine engine, ExternResult<T> result) {
        return io.delta.unified_kernel.internal.ffi.KernelErrors.unwrapEngineResult(
            operation, errorSource(engine), result);
    }

    static Pointer unwrapEngineHandle(
            String operation, Engine engine, ExternResult<Pointer> result) {
        return io.delta.unified_kernel.internal.ffi.KernelErrors.unwrapEngineHandleResult(
            operation, errorSource(engine), result);
    }

    public static RuntimeException engineScopedError(
            String op, Engine engine, int etype, int tag) {
        RustException error = engineScopedCarrier(op, engine, etype, tag);
        Optional<IOException> interrupted = asInterrupted(error);
        return interrupted.isPresent() ? interruptedFailure(error, interrupted.get()) : error;
    }

    static RustException engineScopedCarrier(
            String op, Engine engine, int etype, int tag) {
        return io.delta.unified_kernel.internal.ffi.KernelErrors.decodeEngineCarrier(
            op, errorSource(engine), etype, tag);
    }

    private static io.delta.unified_kernel.internal.ffi.EngineErrorSource errorSource(
        Engine engine) {
        return engine instanceof JnrEngine ? (JnrEngine) engine : null;
    }
}
