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

package io.delta.kernel.spi;

/**
 * Process-wide selector that decides which {@link TableManagerSpi} /
 * {@link DefaultEngineSpi} implementation backs the public
 * {@code io.delta.kernel.*} entry points at runtime.
 *
 * <p>Two backends ship in the same {@code delta-kernel-java-compat} jar:
 *
 * <ul>
 *   <li>{@link #JVM} -- a pure-JVM kernel, privately shaded under
 *       {@code kerneljvm.io.delta.kernel.*}. Opt-in via {@code -Ddelta.kernel.engine=jvm}.
 *   <li>{@link #JNR} -- the Rust kernel exposed through JNR-FFI. The sole Rust
 *       backend and the default. The native library must be on the load path.
 * </ul>
 *
 * <p>Both backends share the same public {@code io.delta.kernel.*} surface, so
 * the choice is purely about which implementation is doing the read/write under
 * the hood. Consumers do not need to recompile or re-link to switch.
 *
 * <h2>How to select</h2>
 *
 * <p>Resolution order (first match wins):
 *
 * <ol>
 *   <li>JVM system property {@code -Ddelta.kernel.engine=jvm} (or {@code =jnr}).
 *   <li>Process environment variable {@code DELTA_KERNEL_ENGINE=jvm} (or {@code =jnr}).
 *   <li>Default: {@link #JNR}.
 * </ol>
 *
 * <p>System-property + env-var inputs are matched case-insensitively against
 * {@link #id()} after trimming. Unknown values throw {@link IllegalStateException}.
 *
 * <h2>Lifecycle</h2>
 *
 * <p>{@link io.delta.kernel.TableManager} and {@link
 * io.delta.kernel.defaults.engine.DefaultEngine} resolve the backend exactly once
 * per JVM (lazy holder pattern) when their first SPI dispatch happens. Changing
 * the system property after that point has no effect; the resolved backend is
 * cached for the JVM lifetime.
 */
public enum KernelBackend {
    /** Pure-JVM kernel (privately shaded under {@code kerneljvm.*}). */
    JVM("jvm"),

    /**
     * Rust kernel via JNR-FFI. Bound through the JNR-FFI runtime
     * (com.github.jnr:jnr-ffi). The sole Rust backend and the default; with no
     * system property or env var set, {@link #resolve} falls back to {@code JNR}.
     */
    JNR("jnr");

    /** System property used to select the backend. */
    public static final String SYSTEM_PROPERTY = "delta.kernel.engine";

    /** Environment variable used to select the backend (fallback for system property). */
    public static final String ENV_VAR = "DELTA_KERNEL_ENGINE";

    private final String id;

    KernelBackend(String id) {
        this.id = id;
    }

    /** Stable, lowercase identifier used in the system property and SPI tagging. */
    public String id() {
        return id;
    }

    /**
     * Resolve the backend to use for this JVM, applying the precedence rules above.
     *
     * @throws IllegalStateException if a configured value matches no known backend.
     */
    public static KernelBackend resolve() {
        return ResolvedHolder.INSTANCE;
    }

    /**
     * Pure-function entry point used by tests to verify resolution logic without
     * triggering the lazy holder cache. Production callers should use
     * {@link #resolve()}.
     */
    static KernelBackend resolveOnce() {
        String raw = System.getProperty(SYSTEM_PROPERTY);
        if (raw == null) {
            raw = System.getenv(ENV_VAR);
        }
        if (raw != null) {
            String normalized = raw.trim();
            for (KernelBackend backend : values()) {
                if (backend.id.equalsIgnoreCase(normalized)) {
                    return backend;
                }
            }
            StringBuilder known = new StringBuilder();
            for (KernelBackend backend : values()) {
                if (known.length() > 0) {
                    known.append(", ");
                }
                known.append(backend.id);
            }
            throw new IllegalStateException(
                "Unknown delta-kernel backend '" + raw + "' (expected one of: "
                    + known + "). Set " + SYSTEM_PROPERTY + " or " + ENV_VAR + ".");
        }
        return JNR;
    }

    /**
     * Lazy holder so the system-property + env-var lookup runs exactly once per JVM.
     * The result is cached for the JVM lifetime; flipping the system property after
     * first use has no effect.
     */
    private static final class ResolvedHolder {
        static final KernelBackend INSTANCE = resolveOnce();
    }
}
