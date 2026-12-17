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

package io.delta.kernel.internal.snapshot;

import io.delta.kernel.internal.files.ParsedCatalogCommitData;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.utils.FileStatus;

import java.util.List;
import java.util.Optional;

/** Backend contract behind the Java Kernel-compatible {@link LogSegment} facade. */
public interface LogSegmentSpi {
    Path getLogPath();

    long getVersion();

    List<FileStatus> getDeltas();

    List<FileStatus> getCompactions();

    List<FileStatus> getCheckpoints();

    FileStatus getDeltaFileAtEndVersion();

    Optional<Long> getCheckpointVersionOpt();

    Optional<FileStatus> getLastSeenChecksum();

    Optional<Long> getMaxPublishedDeltaVersion();

    List<ParsedCatalogCommitData> getAllCatalogCommits();

    kerneljvm.io.delta.kernel.internal.snapshot.LogSegment unwrap();
}
