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

import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.internal.Snapshots;

/** Converts backend-independent commit boundaries to JVM-kernel boundaries. */
public final class JvmCommitBoundaryAdapter {

    private JvmCommitBoundaryAdapter() {}

    public static kerneljvm.io.delta.kernel.CommitRangeBuilder.CommitBoundary toKernel(
            CommitRangeBuilder.CommitBoundary boundary) {
        if (boundary == null) {
            throw new IllegalArgumentException(
                "Expected a non-null CommitBoundary");
        }
        if (boundary.isVersion()) {
            return kerneljvm.io.delta.kernel.CommitRangeBuilder.CommitBoundary.atVersion(
                boundary.getVersion());
        }
        return kerneljvm.io.delta.kernel.CommitRangeBuilder.CommitBoundary.atTimestamp(
            boundary.getTimestamp(),
            JvmSnapshot.require(Snapshots.unwrap(boundary.getLatestSnapshot()))
                .kerneljvmDelegate());
    }
}
