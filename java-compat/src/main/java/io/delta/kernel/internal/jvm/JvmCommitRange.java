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

import io.delta.kernel.CommitActions;
import io.delta.kernel.CommitFileStatus;
import io.delta.kernel.Snapshot;
import io.delta.kernel.data.ColumnarBatch;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.internal.Snapshots;
import io.delta.kernel.internal.commitrange.CommitRangeImpl;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.data.ColumnarBatchAdapter;
import io.delta.kernel.internal.jvm.utils.FileStatusAdapter;

import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Objects;
import java.util.Set;

/**
 * JVM-kernel-backed CommitRange wrapping {@code kerneljvm.CommitRange}.
 *
 * <p>Extends {@link CommitRangeImpl} (rather than just implementing {@code CommitRange})
 * so caller downcasts to CommitRangeImpl succeed under the JVM backend.
 *
 * <p>{@link #getDeltaFiles()} delegates to {@code kerneljvm.CommitRange.getDeltaFiles()}
 * if available; otherwise falls back to the {@code CommitRangeImpl} stub.
 */
public final class JvmCommitRange extends CommitRangeImpl {

    private final kerneljvm.io.delta.kernel.CommitRange delegate;

    public JvmCommitRange(kerneljvm.io.delta.kernel.CommitRange delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    public kerneljvm.io.delta.kernel.CommitRange kerneljvmDelegate() {
        return delegate;
    }

    @Override
    public CloseableIterator<CommitFileStatus> getCommitFiles() {
        return JvmKernelExceptions.translatingIterator(
            delegate::getCommitFiles)
            .map(file -> new CommitFileStatus(
                file.getVersion(), FileStatusAdapter.wrap(file.getFileStatus())));
    }

    @Override
    public CloseableIterator<ColumnarBatch> getActions(
            Engine engine, Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        // The kerneljvm getActions already prepends the version/timestamp columns.
        return JvmKernelExceptions.translatingIterator(
            () -> delegate.getActions(
                JvmEngineDelegateAccess.require(engine),
                toKerneljvmActionSet(actionSet)))
            .map(ColumnarBatchAdapter::wrap);
    }

    @Override
    public CloseableIterator<CommitActions> getCommitActions(
            Engine engine, Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        return JvmKernelExceptions.translatingIterator(
            () -> delegate.getCommitActions(
                JvmEngineDelegateAccess.require(engine),
                toKerneljvmActionSet(actionSet)))
            .map(JvmCommitActions::new);
    }

    @Override
    public CloseableIterator<CommitActions> getCommitActions(
            Engine engine,
            Snapshot startSnapshot,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        return JvmKernelExceptions.translatingIterator(
            () -> delegate.getCommitActions(
                JvmEngineDelegateAccess.require(engine),
                JvmSnapshot.require(Snapshots.unwrap(startSnapshot)).kerneljvmDelegate(),
                toKerneljvmActionSet(actionSet)))
            .map(JvmCommitActions::new);
    }

    @Override
    public CloseableIterator<ColumnarBatch> getActions(
            Engine engine,
            Snapshot startSnapshot,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        return JvmKernelExceptions.translatingIterator(
            () -> delegate.getActions(
                JvmEngineDelegateAccess.require(engine),
                JvmSnapshot.require(Snapshots.unwrap(startSnapshot)).kerneljvmDelegate(),
                toKerneljvmActionSet(actionSet)))
            .map(ColumnarBatchAdapter::wrap);
    }

    /**
     * Translate the wrapper {@link DeltaLogActionUtils.DeltaAction} set to the kerneljvm enum via
     * {@code name()}. If the wrapper enum gains a constant the kerneljvm enum lacks, rethrow with
     * the offending name and the available kerneljvm values.
     */
    private static EnumSet<kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction>
            toKerneljvmActionSet(Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        EnumSet<kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction> kjvmActions =
            EnumSet.noneOf(
                kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction.class);
        for (DeltaLogActionUtils.DeltaAction a : actionSet) {
            try {
                kjvmActions.add(
                    kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils.DeltaAction.valueOf(
                        a.name()));
            } catch (IllegalArgumentException e) {
                throw new IllegalArgumentException(
                    "DeltaAction '" + a.name() + "' is not supported by the JVM kernel "
                        + "backend. Available: "
                        + Arrays.toString(
                            kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils
                                .DeltaAction.values()),
                    e);
            }
        }
        return kjvmActions;
    }

    @Override
    public List<?> getDeltaFiles() {
        // The kerneljvm CommitRange interface itself does not expose getDeltaFiles --
        // only its sole concrete impl CommitRangeImpl does. Since we only ever construct
        // JvmCommitRange via the JVM-backend factory (which always returns the concrete
        // CommitRangeImpl), the cast below is safe. If kerneljvm ever introduces another
        // CommitRange impl, the fallback below surfaces that drift instead of silently
        // returning the empty stub from CommitRangeImpl (which would look like data loss).
        if (delegate instanceof
                kerneljvm.io.delta.kernel.internal.commitrange.CommitRangeImpl) {
            return ((kerneljvm.io.delta.kernel.internal.commitrange.CommitRangeImpl) delegate)
                .getDeltaFiles();
        }
        throw new IllegalStateException(
            "JvmCommitRange.getDeltaFiles() expects the kerneljvm delegate to be a "
                + "CommitRangeImpl (the only concrete impl). Got: "
                + delegate.getClass().getName()
                + ". A new CommitRange impl was added to the shaded kernel; either teach "
                + "JvmCommitRange to dispatch reflectively or extend the wrapper to expose getDeltaFiles "
                + "on the kerneljvm interface.");
    }
}
