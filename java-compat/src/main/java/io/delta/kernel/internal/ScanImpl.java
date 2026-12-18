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

package io.delta.kernel.internal;

import io.delta.kernel.Scan;
import io.delta.kernel.data.FilteredColumnarBatch;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.expressions.Predicate;
import io.delta.kernel.internal.jvm.expressions.DropinExpressionWrappers;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.replay.LogReplay;
import io.delta.kernel.metrics.SnapshotReport;
import io.delta.kernel.types.StructType;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;

import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

import io.delta.kernel.proto.plan.PlanOuterClass.Plan;

/**
 * Drop-in wrapper class mirroring {@code io.delta.kernel.internal.ScanImpl}.
 *
 * <p>Owns the public {@code io.delta.kernel.internal.ScanImpl} FQCN so caller downcasts to
 * the internal type ({@code (ScanImpl) scan}) and direct {@code ScanImpl}-typed calls keep
 * compiling without any caller source edits. This is a JDK-17 wrapper
 * so consumers' JDK 17 javac can compile against it; backend-specific {@link Scan}
 * implementations (e.g. {@code io.delta.kernel.internal.ffi.jnr.JnrScan}) live behind it.
 * After downstream shading/relocation, this class owns the relocated FQCN slot.
 *
 * <p>Concrete instances reach callers via {@link SnapshotImpl#getScanBuilder()}, which
 * returns a {@link ScanBuilderWrapping} whose {@code build()} wraps the backend-built
 * {@link Scan} in a {@code ScanImpl}. The backend builders
 * ({@code io.delta.kernel.internal.ffi.jnr.JnrScanBuilder} (native),
 * {@code io.delta.kernel.internal.jvm.JvmScanBuilder} (JVM)) return
 * their own backend Scans directly -- the dropin wrap happens only on the path that
 * goes through the dropin {@code SnapshotImpl}. All {@link Scan} methods delegate to
 * the wrapped instance; the caller-specific 2-arg {@link #getScanFiles(Engine, boolean)}
 * overload dispatches by backend type.
 */
public final class ScanImpl implements Scan {

    private static final Logger LOG = Logger.getLogger(ScanImpl.class.getName());

    /** One-shot warning latch for the FFI {@code includeStats=true} fallback. */
    private static final AtomicBoolean WARNED_FFI_INCLUDE_STATS = new AtomicBoolean();

    private final Scan delegate;

    /**
     * Wrap an underlying backend {@link Scan}. If {@code delegate} is itself a
     * {@code ScanImpl} it is unwrapped to avoid double-wrapping when the same scan
     * flows through multiple dropin entry points.
     *
     * <p><b>Aliasing invariant.</b> When the input is already a {@code ScanImpl}, the
     * new wrapper takes the inner backend Scan as its delegate but the original
     * wrapper instance is still live and still references the same backend. Both
     * wrappers' {@code close()} calls route to the same backend {@code Scan.close()},
     * which is required to be idempotent: the native
     * {@code io.delta.kernel.internal.ffi.jnr.JnrScan#close} (via its own {@code closed} CAS)
     * and {@code JvmScan#close}
     * (no-op) both satisfy this. Backends
     * added in the future MUST keep this property.
     */
    public ScanImpl(Scan delegate) {
        Objects.requireNonNull(delegate, "delegate");
        this.delegate = (delegate instanceof ScanImpl)
            ? ((ScanImpl) delegate).delegate
            : delegate;
    }

    /**
     * Build a kerneljvm-backed scan directly from its constituent parts; callers use it to
     * reconstruct a read-only scan from a serialized snapshot.
     *
     * <p>The resulting scan replays the log through the JVM kernel (see {@link KerneljvmScan}),
     * so it requires the JVM kernel backend: an FFI-backed engine throws
     * {@link IllegalArgumentException} at scan time.
     */
    public ScanImpl(
            StructType snapshotSchema,
            StructType readSchema,
            Protocol protocol,
            Metadata metadata,
            LogReplay logReplay,
            Optional<Predicate> filter,
            Path dataPath,
            SnapshotReport snapshotReport) {
        this(new KerneljvmScan(
            new kerneljvm.io.delta.kernel.internal.ScanImpl(
                Objects.requireNonNull(snapshotSchema, "snapshotSchema").toJavaKernelType(),
                Objects.requireNonNull(readSchema, "readSchema").toJavaKernelType(),
                Objects.requireNonNull(protocol, "protocol").toJavaKernel(),
                Objects.requireNonNull(metadata, "metadata").toJavaKernel(),
                Objects.requireNonNull(logReplay, "logReplay").unwrap(),
                Objects.requireNonNull(filter, "filter")
                    .map(
                        p ->
                            (kerneljvm.io.delta.kernel.expressions.Predicate)
                                DropinExpressionWrappers.toJavaKernel(p)),
                Objects.requireNonNull(dataPath, "dataPath").toJavaKernel(),
                Objects.requireNonNull(snapshotReport, "snapshotReport").unwrap())));
    }

    /** @return the wrapped backend scan. */
    public Scan getDelegate() {
        return delegate;
    }

    // === Scan interface (delegated) ============================================

    @Override
    public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
        return delegate.getScanFiles(engine);
    }

    @Override
    public Row getScanState(Engine engine) {
        return delegate.getScanState(engine);
    }

    @Override
    public Optional<Predicate> getRemainingFilter() {
        return delegate.getRemainingFilter();
    }

    @Override
    public Optional<Plan> getScanPlan(Engine engine) {
        return delegate.getScanPlan(engine);
    }

    @Override
    public void close() {
        delegate.close();
    }

    // === Internal-API compatibility overload ===================================

    /**
     * Two-arg {@code getScanFiles(Engine, boolean)} overload. Reaches into the JVM backend's
     * {@code kerneljvm} ScanImpl (which exposes the 2-arg form) when the delegate is JVM-backed.
     *
     * @apiNote On the native backend the {@code includeStats=true} request is silently
     * dropped and the call falls through to the 1-arg path; the Rust scan-metadata
     * iterator carries no stats. The first occurrence per JVM is logged at {@code WARNING}.
     * Callers that depend on stats must tolerate their absence.
     * TODO: Plumb stats through the Rust scan-metadata iterator on the native backend.
     */
    @SuppressWarnings("unchecked")
    public CloseableIterator<FilteredColumnarBatch> getScanFiles(
            Engine engine, boolean includeStats) {
        // The kerneljvm-backed reconstruction delegate exposes the 2-arg form directly.
        if (delegate instanceof KerneljvmScan) {
            return ((KerneljvmScan) delegate).getScanFiles(engine, includeStats);
        }
        // Reflective dispatch to JvmScan to avoid a hard compile-time dependency on
        // io.delta.kernel.internal.jvm.* from this dropin source set. Same rationale as
        // io.delta.kernel.Scan#unwrapToKerneljvmEngine.
        if (delegate.getClass().getName().equals("io.delta.kernel.internal.jvm.JvmScan")) {
            try {
                return (CloseableIterator<FilteredColumnarBatch>) delegate.getClass()
                    .getMethod("getScanFiles", Engine.class, boolean.class)
                    .invoke(delegate, engine, includeStats);
            } catch (java.lang.reflect.InvocationTargetException e) {
                Throwable cause = e.getCause();
                if (cause instanceof RuntimeException) throw (RuntimeException) cause;
                if (cause instanceof Error) throw (Error) cause;
                throw new RuntimeException(cause);
            } catch (ReflectiveOperationException e) {
                // JvmScan present but missing the 2-arg overload -- fall through to
                // 1-arg path below.
            }
        }
        if (includeStats && WARNED_FFI_INCLUDE_STATS.compareAndSet(false, true)) {
            LOG.log(Level.WARNING,
                "ScanImpl.getScanFiles(engine, includeStats=true) called on FFI-backed "
                    + "delegate; stats projection is not yet supported on FFI and the call "
                    + "is falling back to the 1-arg path. Callers must tolerate absent stats.");
        }
        return delegate.getScanFiles(engine);
    }

    // === kerneljvm-backed delegate (8-arg reconstruction path) =================

    /**
     * A {@link Scan} backed directly by a {@code kerneljvm} scan, used by the 8-arg
     * {@code ScanImpl} reconstruction constructor. Requires the JVM kernel backend: the engine
     * is unwrapped via {@link Scan#unwrapToKerneljvmEngine(Engine)}, which throws on an
     * FFI-backed engine. Batch / row / engine bridging mirrors {@code JvmScan}.
     */
    private static final class KerneljvmScan implements Scan {

        private final kerneljvm.io.delta.kernel.Scan delegate;

        KerneljvmScan(kerneljvm.io.delta.kernel.Scan delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
        }

        @Override
        public CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine) {
            return CloseableIteratorAdapter.wrap(
                    delegate.getScanFiles(Scan.unwrapToKerneljvmEngine(engine)))
                .map(Scan::wrapShadedFilteredBatch);
        }

        /** Mirror of the kerneljvm {@code ScanImpl#getScanFiles(Engine, boolean)} overload. */
        CloseableIterator<FilteredColumnarBatch> getScanFiles(Engine engine, boolean includeStats) {
            if (delegate instanceof kerneljvm.io.delta.kernel.internal.ScanImpl) {
                return CloseableIteratorAdapter.wrap(
                        ((kerneljvm.io.delta.kernel.internal.ScanImpl) delegate)
                            .getScanFiles(
                                Scan.unwrapToKerneljvmEngine(engine), includeStats))
                    .map(Scan::wrapShadedFilteredBatch);
            }
            return getScanFiles(engine);
        }

        @Override
        public Row getScanState(Engine engine) {
            return RowAdapter.wrap(
                delegate.getScanState(Scan.unwrapToKerneljvmEngine(engine)));
        }

        @Override
        public Optional<Predicate> getRemainingFilter() {
            return delegate
                .getRemainingFilter()
                .map(p -> (Predicate) DropinExpressionWrappers.wrap(p));
        }

        @Override
        public void close() {
            // kerneljvm.Scan is not AutoCloseable; nothing to release.
        }
    }
}
