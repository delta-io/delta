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

package io.delta.kernel.internal.checksum;

import io.delta.kernel.internal.stats.FileSizeHistogram;

import java.util.Optional;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.checksum.CRCInfo}.
 *
 * <p>Exposes file-level CRC stats: {@link #getNumFiles()}, {@link #getTableSizeBytes()}, and
 * optional {@link #getFileSizeHistogram()}.
 *
 * TODO: rename this to FileStats as we do not want to expose the entire CRCInfo struct.
 */
public final class CRCInfo {

    private final long numFiles;
    private final long tableSizeBytes;
    private final Optional<FileSizeHistogram> fileSizeHistogram;

    public CRCInfo(long numFiles, long tableSizeBytes) {
        this(numFiles, tableSizeBytes, Optional.empty());
    }

    public CRCInfo(
            long numFiles,
            long tableSizeBytes,
            Optional<FileSizeHistogram> fileSizeHistogram) {
        this.numFiles = numFiles;
        this.tableSizeBytes = tableSizeBytes;
        this.fileSizeHistogram = fileSizeHistogram == null ? Optional.empty() : fileSizeHistogram;
    }

    public long getNumFiles() {
        return numFiles;
    }

    public long getTableSizeBytes() {
        return tableSizeBytes;
    }

    public Optional<FileSizeHistogram> getFileSizeHistogram() {
        return fileSizeHistogram;
    }
}
