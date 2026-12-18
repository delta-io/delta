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

package io.delta.kernel.util;

import io.delta.kernel.utils.DataFileStatus;
import io.delta.kernel.statistics.DataFileStatistics;

import java.util.Collections;
import java.util.Optional;

/**
 * Shared {@link DataFileStatus} builders for integration tests that drive
 * {@code Transaction.addFiles} with synthetic (not-on-disk) data file rows.
 *
 * <p>Replaces three near-identical {@code syntheticFile} helpers that had
 * drifted on signature shape ({@code long} vs {@code Long}) and on the
 * "no stats" sentinel ({@code 0} vs {@code null}).
 */
public final class SyntheticFiles {

    private SyntheticFiles() {}

    /**
     * Build a synthetic {@link DataFileStatus} with a populated
     * {@code numRecords} statistic. The other statistics fields (min/max/
     * nullCounts) are empty maps and {@code tightBounds} is absent --
     * matching what every existing caller used.
     */
    public static DataFileStatus withNumRecords(String path, long size, long numRecords) {
        return new DataFileStatus(
            path,
            size,
            /* modificationTime= */ System.currentTimeMillis(),
            Optional.of(new DataFileStatistics(
                numRecords,
                Collections.emptyMap(),
                Collections.emptyMap(),
                Collections.emptyMap(),
                Optional.empty())));
    }

    /**
     * Build a synthetic {@link DataFileStatus} with {@link Optional#empty}
     * statistics, exercising the converter's no-stats fallback.
     */
    public static DataFileStatus withoutStats(String path, long size) {
        return new DataFileStatus(
            path,
            size,
            /* modificationTime= */ System.currentTimeMillis(),
            Optional.empty());
    }
}
