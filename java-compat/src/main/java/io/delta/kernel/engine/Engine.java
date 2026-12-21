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

package io.delta.kernel.engine;

/**
 * Drop-in wrapper interface mirroring {@code io.delta.kernel.engine.Engine}.
 *
 * <p>Consumers pass an {@code Engine} to reading and writing APIs such as
 * {@link io.delta.kernel.TableManager#loadSnapshot}. {@code delta-kernel-java-compat}
 * supplies FFI-backed implementations (see {@code io.delta.kernel.internal.ffi.jnr.JnrDefaultEngine});
 * the interface itself owns the public FQCN so consumers
 * compile against {@code io.delta.kernel.engine.Engine}.
 *
 * <p>This interface is intentionally narrower than the shaded kernel's {@code Engine}.
 * {@code delta-kernel-java-compat} FFI engines are opaque native handles from the consumer's
 * perspective. The Parquet handler is available on JVM-backed engines. Expression, JSON,
 * filesystem-client, and metrics-reporter accessors are omitted.
 *
 * <h2>Ownership model</h2>
 *
 * An {@code Engine} has a <strong>single owner</strong>: the caller that obtained it from
 * a factory such as {@code DefaultEngine.create(...)}. The owner is solely responsible
 * for calling {@link #close()} exactly once when the engine is no longer needed.
 *
 * <p>FFI-backed engines wrap native handles allocated by the Rust kernel. {@link #close()}
 * frees those handles. Subsequent calls into the engine, or into APIs that retained a
 * reference to the engine handle, dereference dead native pointers and surface
 * an opaque {@code IllegalStateException} from the native linker -- usually several stack
 * frames removed from the call site that violated the lifecycle. {@link #close()} is
 * idempotent in the bundled implementations, but holders must still observe ordering.
 *
 * <h3>Holders versus the owner</h3>
 *
 * Some objects loaded through an engine retain a reference to it past the call that
 * created them. The most common example is a {@code Snapshot}, which captures the
 * engine that loaded it so that no-arg entry points (e.g. {@code Snapshot#getScanBuilder()})
 * can be served without re-passing an engine.
 *
 * <p>Holders are <em>not</em> co-owners. The contract is:
 * <ul>
 *   <li>Holders must <strong>not</strong> call {@link #close()} on a captured engine --
 *       they did not create it and must not free it.
 *   <li>The owner must keep the engine open for at least as long as any holder needs it.
 *       Concretely: do not close the engine until every snapshot, transaction, scan,
 *       etc. loaded through it has been closed.
 *   <li>Holders defensively call {@link #isClosed()} before reusing a captured engine,
 *       so a contract violation by the owner produces a clear error at the holder's
 *       call site rather than an opaque native stack trace.
 * </ul>
 *
 * <h3>Example</h3>
 *
 * <pre>{@code
 * try (Engine engine = DefaultEngine.create(hadoopConf)) {
 *     try (Snapshot snap = TableManager.loadSnapshot(engine, path)) {
 *         // safe: engine and snap are both open here
 *         ScanBuilder sb = snap.getScanBuilder();
 *         ...
 *     }
 *     // snap is closed; engine is still open and reusable for more snapshots
 * }
 * // engine is closed; any retained reference is now dead
 * }</pre>
 */
public interface Engine extends AutoCloseable {

    /**
     * Get the Parquet handler used by this engine to read/write Parquet files.
     *
     * <p>Default throws so existing FFI-backed engines (which don't expose a
     * Java-side handler -- they read Parquet through the Rust kernel) keep their
     * behavior. The JVM-backend engine ({@code JvmDefaultEngine}) overrides
     * to forward to the kerneljvm equivalent.
     *
     * <p>Returned object is the kerneljvm {@code ParquetHandler}; the wrapper does
     * not have a separate handler interface (the only Java-side implementors already use
     * the kerneljvm shape).
     */
    default ParquetHandler getParquetHandler() {
        throw new UnsupportedOperationException(
            "Engine.getParquetHandler not implemented for this Engine impl. "
                + "Use -Ddelta.kernel.engine=jvm or supply your own Engine.");
    }

    @Override
    void close();

    /**
     * Whether this engine has been closed and can no longer be used.
     *
     * <p>FFI-backed engines (e.g. {@code JnrDefaultEngine}) hold native handles whose
     * backing storage is freed by {@link #close()}. Once closed, any further FFI call
     * that consumes the engine handle would dereference a dead native pointer
     * and surface an opaque {@code IllegalStateException} from the native linker. Holders
     * that retain an {@link Engine} reference past its lifecycle (notably
     * {@code JnrSnapshot}, which captures the engine for the no-arg
     * {@code Snapshot#getScanBuilder()} entry point) consult this method before reuse,
     * so they can throw a clear "engine was closed" error instead of surfacing the native
     * exception several stack frames removed from the caller's mistake.
     *
     * <p>Default implementation returns {@code false}, suitable for engines whose
     * lifetime is GC-managed (no native memory) and whose {@link #close()} is a no-op.
     * FFI-backed engines must override.
     */
    default boolean isClosed() {
        return false;
    }
}
