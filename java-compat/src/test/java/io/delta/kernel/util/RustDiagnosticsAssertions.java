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

package io.delta.kernel.util;

import java.io.PrintWriter;
import java.io.StringWriter;
import java.util.List;
import java.util.Map;

import io.delta.unified_kernel.exceptions.DeltaException;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/** Assertions for the native diagnostics from loading a directory without a Delta log. */
public final class RustDiagnosticsAssertions {
    private RustDiagnosticsAssertions() {}

    /** Checks the structured native condition, SQLSTATE, and table-path argument. */
    public static void assertMissingTableError(DeltaException delta, String path) {
        assertEquals("DELTA_PATH_DOES_NOT_EXIST", delta.condition());
        assertEquals("42K03", delta.sqlState().orElseThrow());
        assertEquals(Map.of("path", path), delta.parameters());
    }

    /** Checks both the copied diagnostics and the trace rendered by the Java exception. */
    public static void assertMissingTableDiagnostics(Throwable error, DeltaException delta) {
        assertEquals(List.of("No table version found."), delta.sourceMessages());
        String trace = stackTrace(error);
        assertTrue(trace.contains("Rust source: No table version found."), trace);
        boolean capture = expectsBacktrace();
        assertEquals(capture, delta.backtrace().isPresent(), trace);
        assertEquals(capture, trace.contains("Rust backtrace:"), trace);
        delta.backtrace().ifPresent(backtrace -> {
            assertTrue(backtrace.contains("delta_kernel::snapshot::builder::"), backtrace);
            assertTrue(backtrace.contains("kernel/src/snapshot/builder.rs:"), backtrace);
            assertTrue(trace.contains(backtrace), trace);
        });
    }

    /** Returns the complete text printed by the Java exception. */
    public static String stackTrace(Throwable error) {
        StringWriter output = new StringWriter();
        error.printStackTrace(new PrintWriter(output));
        return output.toString();
    }

    private static boolean expectsBacktrace() {
        String expected = System.getProperty("delta.kernel.test.expectBacktrace");
        if (expected != null) {
            return Boolean.parseBoolean(expected);
        }

        // Maven and IDE runs can use either of Rust's environment settings.
        String capture = System.getenv("RUST_LIB_BACKTRACE");
        if (capture == null) {
            capture = System.getenv("RUST_BACKTRACE");
        }
        return capture != null && !"0".equals(capture);
    }
}
