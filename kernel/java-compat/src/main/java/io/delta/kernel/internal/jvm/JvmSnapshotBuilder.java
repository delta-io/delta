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

import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.commit.Committer;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.files.ParsedLogData;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * JVM-kernel-backed {@link SnapshotBuilder} that wraps a {@code kerneljvm.SnapshotBuilder}.
 *
 * <p>The wrapper {@code SnapshotBuilder} interface exposes {@code atVersion} +
 * {@code build()} / {@code build(Engine)}; the broader kerneljvm builder surface
 * ({@code atTimestamp}, {@code withCommitter}, {@code withProtocolAndMetadata}, etc.) stays
 * on the kerneljvm delegate.
 */
public final class JvmSnapshotBuilder implements SnapshotBuilder {

    // Non-final so we can rebind to the kerneljvm builder's return value (defensive against
    // a future move to an immutable-builder shape; the kerneljvm builder returns `this`).
    private kerneljvm.io.delta.kernel.SnapshotBuilder delegate;
    private final Engine wrapperEngine;
    private boolean built;
    private boolean closed;

    /**
     * @param delegate the underlying kerneljvm builder.
     * @param wrapperEngine the wrapper engine to use when {@link #build()} (no-arg) is
     *     called. Required because the wrapper {@code SnapshotBuilder} contract supports
     *     a no-arg {@code build()} but kerneljvm's builder requires an engine.
     */
    public JvmSnapshotBuilder(
            kerneljvm.io.delta.kernel.SnapshotBuilder delegate, Engine wrapperEngine) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
        this.wrapperEngine = Objects.requireNonNull(wrapperEngine, "wrapperEngine");
    }

    @Override
    public SnapshotBuilder atVersion(long version) {
        this.delegate = delegate.atVersion(version);
        return this;
    }

    @Override
    public SnapshotBuilder withMaxCatalogVersion(long version) {
        this.delegate = delegate.withMaxCatalogVersion(version);
        return this;
    }

    @Override
    public SnapshotBuilder withLogData(List<ParsedLogData> logData) {
        Objects.requireNonNull(logData, "logData");
        List<kerneljvm.io.delta.kernel.internal.files.ParsedLogData> parsed =
            logData.stream().map(ParsedLogData::toJavaKernel).collect(Collectors.toList());
        this.delegate = delegate.withLogData(parsed);
        return this;
    }

    @Override
    public SnapshotBuilder withCommitter(Committer committer) {
        Objects.requireNonNull(committer, "committer");
        if (!(committer instanceof JvmDelegatingCommitter)) {
            throw new IllegalArgumentException(
                "JVM backend requires a JVM-delegating committer; got: "
                    + committer.getClass().getName());
        }
        this.delegate = delegate.withCommitter(((JvmDelegatingCommitter) committer).unwrap());
        return this;
    }

    @Override
    public Snapshot build() {
        return build(wrapperEngine);
    }

    @Override
    public Snapshot build(Engine engine) {
        // Distinct messages for "already built" vs "closed without building" so a 2am
        // debugging session can tell which state the builder is in.
        if (closed) {
            throw new IllegalStateException("JvmSnapshotBuilder already closed");
        }
        if (built) {
            throw new IllegalStateException("JvmSnapshotBuilder already built");
        }
        built = true;
        kerneljvm.io.delta.kernel.engine.Engine kjvmEngine =
            JvmEngineDelegateAccess.require(engine);
        try {
            return new JvmSnapshot(delegate.build(kjvmEngine), engine);
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }

    @Override
    public void close() {
        closed = true;
    }
}
