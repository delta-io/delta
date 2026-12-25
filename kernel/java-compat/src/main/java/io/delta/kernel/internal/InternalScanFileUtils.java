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

import io.delta.kernel.data.Row;
import io.delta.kernel.internal.jvm.data.RowAdapter;
import io.delta.kernel.utils.FileStatus;
import io.delta.kernel.internal.jvm.utils.FileStatusAdapter;

import java.util.Map;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.InternalScanFileUtils}.
 *
 * <p>Static helpers that extract per-scan-file fields (path, size, partition values)
 * from a scan-file {@link Row}. Callers consume these to read parquet data.
 */
public final class InternalScanFileUtils {

    private InternalScanFileUtils() {}

    public static FileStatus getAddFileStatus(Row scanFileRow) {
        return FileStatusAdapter.wrap(
            kerneljvm.io.delta.kernel.internal.InternalScanFileUtils.getAddFileStatus(
                RowAdapter.unwrap(scanFileRow)));
    }

    public static Map<String, String> getPartitionValues(Row scanFileRow) {
        return kerneljvm.io.delta.kernel.internal.InternalScanFileUtils.getPartitionValues(
            RowAdapter.unwrap(scanFileRow));
    }

    public static Row generateScanFileRow(FileStatus fileStatus) {
        return RowAdapter.wrap(
            kerneljvm.io.delta.kernel.internal.InternalScanFileUtils.generateScanFileRow(
                FileStatusAdapter.unwrap(fileStatus)));
    }
}
