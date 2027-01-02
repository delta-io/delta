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

package io.delta.kernel;

import java.util.List;

/**
 * The result of summarizing the commits of a {@link CommitRange}.
 *
 * @param summaries one summary per commit of the range, in ascending version order
 */
public record CommitSummaries(List<CommitSummary> summaries) {
    public CommitSummaries {
        summaries = List.copyOf(summaries);
    }

    /** Copies the Unified Kernel summaries into the drop-in types. */
    public static CommitSummaries fromKernel(io.delta.unified_kernel.CommitSummaries value) {
        return new CommitSummaries(
            value.summaries().stream().map(CommitSummary::fromKernel).toList());
    }
}
