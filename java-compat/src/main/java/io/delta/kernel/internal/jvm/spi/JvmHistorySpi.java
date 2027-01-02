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

package io.delta.kernel.internal.jvm.spi;

import io.delta.kernel.CommitActions;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.DeltaHistoryManager;
import io.delta.kernel.internal.DeltaLogActionUtils;
import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.spi.HistorySpi;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.utils.CloseableIterator;
import io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter;

import io.delta.kernel.internal.jvm.JvmCommitActions;
import io.delta.kernel.internal.jvm.JvmEngineDelegateAccess;
import io.delta.kernel.internal.jvm.JvmKernelExceptions;
import io.delta.kernel.internal.jvm.JvmSnapshot;

import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Optional;
import java.util.Set;

/**
 * JVM-kernel-backed implementation of {@link HistorySpi}. Delegates to
 * {@code kerneljvm.internal.DeltaHistoryManager} + {@code kerneljvm.internal.DeltaLogActionUtils}.
 *
 * <p>Bridges the wrapper-loose typing ({@code Object logPath}, {@code List<?>
 * catalogCommits}) into the kerneljvm strict types ({@code kerneljvm.fs.Path},
 * {@code List<kerneljvm.ParsedCatalogCommitData>}).
 */
public final class JvmHistorySpi implements HistorySpi {

    public JvmHistorySpi() {}

    @Override
    public String backend() {
        return KernelBackend.JVM.id();
    }

    @Override
    public DeltaHistoryManager.Commit getActiveCommitAtTimestamp(
            Engine engine,
            Snapshot snapshot,
            Object logPath,
            long timestampMillis,
            boolean mustBeRecreatable,
            boolean canReturnLastCommit,
            boolean canReturnEarliestCommit,
            List<?> catalogCommits) {
        kerneljvm.io.delta.kernel.internal.DeltaHistoryManager.Commit kjvmCommit;
        try {
            kjvmCommit =
                kerneljvm.io.delta.kernel.internal.DeltaHistoryManager.getActiveCommitAtTimestamp(
                    JvmEngineDelegateAccess.require(engine),
                    // JvmSnapshot.require() yields IllegalArgumentException with a clear
                    // diagnostic on backend-mix; bare cast would yield ClassCastException.
                    JvmSnapshot.require(snapshot).kerneljvmDelegate(),
                    toKerneljvmPath(logPath),
                    timestampMillis,
                    mustBeRecreatable,
                    canReturnLastCommit,
                    canReturnEarliestCommit,
                    toJavaKernelCatalogCommits(catalogCommits));
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
        return new DeltaHistoryManager.Commit(
            kjvmCommit.getVersion(), kjvmCommit.getTimestamp());
    }

    @Override
    public long getEarliestRecreatableCommit(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        try {
            return kerneljvm.io.delta.kernel.internal.DeltaHistoryManager
                .getEarliestRecreatableCommit(
                    JvmEngineDelegateAccess.require(engine),
                    toKerneljvmPath(logPath),
                    earliestRatifiedCommitVersion);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public long getEarliestDeltaFile(
            Engine engine, Object logPath, Optional<Long> earliestRatifiedCommitVersion) {
        try {
            return kerneljvm.io.delta.kernel.internal.DeltaHistoryManager.getEarliestDeltaFile(
                JvmEngineDelegateAccess.require(engine),
                toKerneljvmPath(logPath),
                earliestRatifiedCommitVersion);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public CloseableIterator<CommitActions> getActionsFromCommitFilesWithProtocolValidation(
            Engine engine,
            String tablePath,
            List<?> commitFiles,
            Set<DeltaLogActionUtils.DeltaAction> actionSet) {
        // Translate wrapper enum -> kerneljvm enum via name(). If the wrapper enum gains
        // a constant the kerneljvm enum doesn't have, bare valueOf() throws an
        // IllegalArgumentException that names the shaded namespace -- meaningless to
        // callers. Catch and rethrow with the offending name plus the available kerneljvm
        // values so the diagnostic is actionable. Pinned by DeltaActionEnumDriftTest.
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
                        + java.util.Arrays.toString(
                            kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils
                                .DeltaAction.values()),
                    e);
            }
        }
        // commitFiles is List<?> at the wrapper level; callers may pass either:
        //   (a) wrapper io.delta.kernel.utils.FileStatus -- the API-correct shape that
        //       new wrapper-layer code should produce; we unwrap to kerneljvm.
        //   (b) kerneljvm.io.delta.kernel.utils.FileStatus directly -- accepted for
        //       compatibility with call sites that still construct kerneljvm types;
        //       remove once all callers use wrapper types.
        // Anything else is a programmer error; reject with a clear diagnostic.
        List<kerneljvm.io.delta.kernel.utils.FileStatus> kjvmCommitFiles = new ArrayList<>();
        for (Object cf : commitFiles) {
            if (cf instanceof io.delta.kernel.utils.FileStatus) {
                kjvmCommitFiles.add(
                    ((io.delta.kernel.utils.FileStatus) cf).toJavaKernel());
            } else if (cf instanceof kerneljvm.io.delta.kernel.utils.FileStatus) {
                kjvmCommitFiles.add((kerneljvm.io.delta.kernel.utils.FileStatus) cf);
            } else {
                throw new IllegalArgumentException(
                    "commitFiles entry must be io.delta.kernel.utils.FileStatus (wrapper) "
                        + "or kerneljvm.io.delta.kernel.utils.FileStatus; got: "
                        + (cf == null ? "null" : cf.getClass().getName()));
            }
        }
        return CloseableIteratorAdapter.wrap(
            kerneljvm.io.delta.kernel.internal.DeltaLogActionUtils
                .getActionsFromCommitFilesWithProtocolValidation(
                    JvmEngineDelegateAccess.require(engine),
                    tablePath,
                    kjvmCommitFiles,
                    kjvmActions))
            .map(JvmCommitActions::new);
    }

    /** Bridge wrapper-loose {@code Object logPath} to a kerneljvm Path. */
    private static kerneljvm.io.delta.kernel.internal.fs.Path toKerneljvmPath(Object logPath) {
        if (logPath == null) {
            throw new IllegalArgumentException("logPath must not be null");
        }
        // Callers typically pass a Hadoop org.apache.hadoop.fs.Path; we just need
        // its string form to construct a kerneljvm Path.
        return new kerneljvm.io.delta.kernel.internal.fs.Path(logPath.toString());
    }

    private static List<kerneljvm.io.delta.kernel.internal.files.ParsedCatalogCommitData>
            toJavaKernelCatalogCommits(List<?> values) {
        List<kerneljvm.io.delta.kernel.internal.files.ParsedCatalogCommitData> javaKernel =
            new ArrayList<>();
        if (values == null) {
            return javaKernel;
        }
        for (Object o : values) {
            if (o == null) {
                // Reject null with a clear diagnostic. Passing null through to kerneljvm
                // would NPE deep inside DeltaHistoryManager with no context (the wrapper
                // call site would be lost). Caller bug -- catalog-commit lists should
                // never contain null entries.
                throw new IllegalArgumentException(
                    "catalogCommits must not contain null entries");
            } else if (o instanceof ParsedCatalogCommitData) {
                javaKernel.add(((ParsedCatalogCommitData) o).toJavaKernel());
            } else {
                throw new IllegalArgumentException(
                    "catalogCommits entry must be wrapper ParsedCatalogCommitData; got: "
                        + o.getClass().getName());
            }
        }
        return javaKernel;
    }
}
