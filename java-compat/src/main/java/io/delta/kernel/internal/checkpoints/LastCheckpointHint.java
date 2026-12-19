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

package io.delta.kernel.internal.checkpoints;

import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Compatibility view of Unified Kernel's LastCheckpointHint value. */
public final class LastCheckpointHint {
    private final io.delta.unified_kernel.snapshot.LastCheckpointHint value;

    /** Creates an immutable checkpoint value. */
    public LastCheckpointHint(
            long version,
            long size,
            OptionalLong parts,
            OptionalLong sizeInBytes,
            OptionalLong numOfAddFiles,
            Optional<String> checkpointSchema,
            Optional<String> checksum,
            Optional<Map<String, String>> tags,
            Optional<LastCheckpointV2> v2Checkpoint) {
        this(new io.delta.unified_kernel.snapshot.LastCheckpointHint(
            version,
            size,
            parts,
            sizeInBytes,
            numOfAddFiles,
            checkpointSchema,
            checksum,
            tags,
            v2Checkpoint.map(LastCheckpointV2::toKernel)));
    }

    private LastCheckpointHint(io.delta.unified_kernel.snapshot.LastCheckpointHint value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps an existing immutable value without copying its state. */
    public static LastCheckpointHint fromKernel(
            io.delta.unified_kernel.snapshot.LastCheckpointHint value) {
        return new LastCheckpointHint(value);
    }

    /** Returns the underlying immutable value. */
    public io.delta.unified_kernel.snapshot.LastCheckpointHint toKernel() { return value; }

    /** @return the checkpoint version */
    public long getVersion() { return value.getVersion(); }

    /** @return the number of actions in the checkpoint */
    public long getSize() { return value.getSize(); }

    /** @return the multipart part count, or empty when absent */
    public OptionalLong getParts() { return value.getParts(); }

    /** @return the total checkpoint size in bytes, or empty when absent */
    public OptionalLong getSizeInBytes() { return value.getSizeInBytes(); }

    /** @return the number of Add actions, or empty when absent */
    public OptionalLong getNumOfAddFiles() { return value.getNumOfAddFiles(); }

    /** @return the encoded checkpoint schema, or empty when absent */
    public Optional<String> getCheckpointSchema() { return value.getCheckpointSchema(); }

    /** @return the checkpoint checksum, or empty when absent */
    public Optional<String> getChecksum() { return value.getChecksum(); }

    /** @return checkpoint tags, preserving whether the field was absent */
    public Optional<Map<String, String>> getTags() { return value.getTags(); }

    /** @return V2 checkpoint fields, or empty for a V1 checkpoint */
    public Optional<LastCheckpointV2> getV2Checkpoint() {
        return value.getV2Checkpoint().map(LastCheckpointV2::fromKernel);
    }
}
