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

import io.delta.kernel.CommitRange;
import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.files.ParsedLogData;

import java.util.List;
import java.util.Objects;
import java.util.stream.Collectors;

/**
 * JVM-kernel-backed {@link CommitRangeBuilder} wrapping
 * {@code kerneljvm.CommitRangeBuilder}. Translates backend-independent commit boundaries
 * at the JVM backend edge.
 */
public final class JvmCommitRangeBuilder implements CommitRangeBuilder {

    // Non-final so we can rebind to the kerneljvm builder's return value (defensive against
    // a future move to an immutable-builder shape; the kerneljvm builder returns `this`).
    private kerneljvm.io.delta.kernel.CommitRangeBuilder delegate;

    public JvmCommitRangeBuilder(kerneljvm.io.delta.kernel.CommitRangeBuilder delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public CommitRangeBuilder withEndBoundary(CommitRangeBuilder.CommitBoundary endBoundary) {
        this.delegate = delegate.withEndBoundary(
            JvmCommitBoundaryAdapter.toKernel(endBoundary));
        return this;
    }

    @Override
    public CommitRangeBuilder withLogData(List<ParsedLogData> logData) {
        Objects.requireNonNull(logData, "logData");
        this.delegate = delegate.withLogData(
            logData.stream().map(ParsedLogData::toJavaKernel).collect(Collectors.toList()));
        return this;
    }

    @Override
    public CommitRangeBuilder withMaxCatalogVersion(long version) {
        this.delegate = delegate.withMaxCatalogVersion(version);
        return this;
    }

    @Override
    public CommitRangeBuilder withCommitRangeValidation(boolean enabled) {
        this.delegate = delegate.withCommitRangeValidation(enabled);
        return this;
    }

    @Override
    public CommitRangeBuilder withFailOnDataLoss(boolean failOnDataLoss) {
        this.delegate = delegate.withFailOnDataLoss(failOnDataLoss);
        return this;
    }

    @Override
    public CommitRange build(Engine engine) {
        return new JvmCommitRange(buildDelegate(engine));
    }

    private kerneljvm.io.delta.kernel.CommitRange buildDelegate(Engine engine) {
        try {
            return delegate.build(JvmEngineDelegateAccess.require(engine));
        } catch (kerneljvm.io.delta.kernel.exceptions.KernelException e) {
            throw JvmKernelExceptions.translate(e);
        }
    }
}
