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

package io.delta.kernel.utils;

import io.delta.kernel.statistics.DataFileStatistics;

import java.util.Objects;
import java.util.Optional;

/**
 * Status of a written data file: path, size, modification time, and optional statistics.
 */
public final class DataFileStatus {

    private final String path;
    private final long size;
    private final long modificationTime;
    private final Optional<DataFileStatistics> statistics;

    /**
     * Construct a {@code DataFileStatus} with the given path / size / modificationTime and
     * optional statistics.
     */
    public DataFileStatus(
            String path,
            long size,
            long modificationTime,
            Optional<DataFileStatistics> statistics) {
        this.path = Objects.requireNonNull(path, "path is null");
        this.size = size;
        this.modificationTime = modificationTime;
        this.statistics = statistics == null ? Optional.empty() : statistics;
    }

    public static DataFileStatus fromJavaKernel(
            kerneljvm.io.delta.kernel.utils.DataFileStatus javaKernel) {
        if (javaKernel == null) {
            return null;
        }
        return new DataFileStatus(
            javaKernel.getPath(),
            javaKernel.getSize(),
            javaKernel.getModificationTime(),
            javaKernel.getStatistics().map(DataFileStatistics::fromJavaKernel));
    }

    public kerneljvm.io.delta.kernel.utils.DataFileStatus toJavaKernel() {
        return new kerneljvm.io.delta.kernel.utils.DataFileStatus(
            path,
            size,
            modificationTime,
            statistics.map(DataFileStatistics::toJavaKernel));
    }

    public String getPath() {
        return path;
    }

    public long getSize() {
        return size;
    }

    public long getModificationTime() {
        return modificationTime;
    }

    public Optional<DataFileStatistics> getStatistics() {
        return statistics;
    }

    @Override
    public String toString() {
        return "DataFileStatus{"
            + "path='" + path + '\''
            + ", size=" + size
            + ", modificationTime=" + modificationTime
            + ", statistics=" + statistics
            + '}';
    }
}
