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

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.metrics.SnapshotQueryContext}.
 * Delegates to the privately shaded kernel; exposes the {@link #forVersionSnapshot} factory
 * and {@link #setResolvedVersion} setter that callers use when reconstructing a snapshot report.
 */
public final class SnapshotQueryContext {

    private final kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext delegate;

    private SnapshotQueryContext(
            kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext delegate) {
        this.delegate = delegate;
    }

    public static SnapshotQueryContext forVersionSnapshot(String tablePath, long version) {
        return new SnapshotQueryContext(
                kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext.forVersionSnapshot(
                        tablePath, version));
    }

    /** Record the version resolved for this query (e.g. after time-travel resolution). */
    public void setResolvedVersion(long resolvedVersion) {
        delegate.setResolvedVersion(resolvedVersion);
    }

    public static SnapshotQueryContext wrap(
            kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext delegate) {
        return delegate == null ? null : new SnapshotQueryContext(delegate);
    }

    public kerneljvm.io.delta.kernel.internal.metrics.SnapshotQueryContext unwrap() {
        return delegate;
    }
}
