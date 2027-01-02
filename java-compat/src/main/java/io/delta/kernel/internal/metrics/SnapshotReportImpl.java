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

package io.delta.kernel.internal.metrics;

import io.delta.kernel.metrics.SnapshotReport;

import java.util.Objects;
import java.util.Optional;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.metrics.SnapshotReportImpl}.
 * Delegates to the privately shaded kernel. Callers use {@link #forSuccess} to build the report
 * they pass into the {@code ScanImpl} constructor when reconstructing a read-only scan on the
 * executor.
 */
public final class SnapshotReportImpl implements SnapshotReport {

    private final kerneljvm.io.delta.kernel.metrics.SnapshotReport delegate;

    private SnapshotReportImpl(kerneljvm.io.delta.kernel.metrics.SnapshotReport delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    /** Build a success report from a query context. */
    public static SnapshotReport forSuccess(SnapshotQueryContext snapshotContext) {
        return new SnapshotReportImpl(
                kerneljvm.io.delta.kernel.internal.metrics.SnapshotReportImpl.forSuccess(
                        Objects.requireNonNull(snapshotContext, "snapshotContext").unwrap()));
    }

    @Override
    public Optional<Long> getVersion() {
        return delegate.getVersion();
    }

    @Override
    public kerneljvm.io.delta.kernel.metrics.SnapshotReport unwrap() {
        return delegate;
    }
}
