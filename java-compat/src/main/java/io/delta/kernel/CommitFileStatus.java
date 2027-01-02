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

import io.delta.kernel.utils.FileStatus;
import java.util.Objects;

/** Immutable metadata for one commit JSON file in a {@link CommitRange}. */
public final class CommitFileStatus {
    private final long version;
    private final FileStatus fileStatus;

    /**
     * Create commit-file metadata.
     *
     * @param version commit version represented by the file
     * @param fileStatus decoded file metadata
     */
    public CommitFileStatus(long version, FileStatus fileStatus) {
        this.version = version;
        this.fileStatus = Objects.requireNonNull(fileStatus, "fileStatus is null");
    }

    public long getVersion() {
        return version;
    }

    /** Returns the decoded file metadata, suitable for {@code withLogData}. */
    public FileStatus getFileStatus() {
        return fileStatus;
    }

    @Override
    public boolean equals(Object other) {
        if (this == other) {
            return true;
        }
        if (!(other instanceof CommitFileStatus)) {
            return false;
        }
        CommitFileStatus that = (CommitFileStatus) other;
        return version == that.version && fileStatus.equals(that.fileStatus);
    }

    @Override
    public int hashCode() {
        return Objects.hash(version, fileStatus);
    }

    @Override
    public String toString() {
        return String.format(
            "CommitFileStatus{version=%d, fileStatus=%s}", version, fileStatus);
    }
}
