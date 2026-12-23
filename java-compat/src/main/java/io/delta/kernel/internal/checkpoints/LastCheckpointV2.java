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

import java.util.List;
import java.util.Objects;
import java.util.Optional;
import java.util.OptionalLong;

/** Compatibility view of Unified Kernel's LastCheckpointV2 value. */
public final class LastCheckpointV2 {
    private final io.delta.unified_kernel.snapshot.LastCheckpointV2 value;

    /** Creates an immutable checkpoint value. */
    public LastCheckpointV2(
            String path,
            OptionalLong sizeInBytes,
            OptionalLong modificationTime,
            Optional<List<Sidecar>> sidecars,
            Optional<List<CheckpointNonFileAction>> nonFileActions) {
        this.value = new io.delta.unified_kernel.snapshot.LastCheckpointV2(
            path,
            sizeInBytes,
            modificationTime,
            sidecars.map(values -> values.stream().map(Sidecar::toKernel).toList()),
            nonFileActions.map(values -> values.stream()
                .map(CheckpointNonFileAction::toKernel).toList()));
    }

    private LastCheckpointV2(io.delta.unified_kernel.snapshot.LastCheckpointV2 value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps an existing immutable value without copying its state. */
    public static LastCheckpointV2 fromKernel(
        io.delta.unified_kernel.snapshot.LastCheckpointV2 value) {
        return new LastCheckpointV2(value);
    }

    /** Returns the underlying immutable value. */
    public io.delta.unified_kernel.snapshot.LastCheckpointV2 toKernel() { return value; }

    /** @return the checkpoint path retained from {@code _last_checkpoint} */
    public String getPath() { return value.getPath(); }

    /** @return the checkpoint size in bytes, or empty when absent */
    public OptionalLong getSizeInBytes() { return value.getSizeInBytes(); }

    /** @return the checkpoint modification time, or empty when absent */
    public OptionalLong getModificationTime() { return value.getModificationTime(); }

    /** @return sidecars while preserving absent versus present-empty state */
    public Optional<List<Sidecar>> getSidecars() {
        return value.getSidecars().map(values -> values.stream().map(Sidecar::fromKernel).toList());
    }

    /** @return non-file actions while preserving absent versus present-empty state */
    public Optional<List<CheckpointNonFileAction>> getNonFileActions() {
        return value.getNonFileActions().map(values -> values.stream()
            .map(CheckpointNonFileAction::fromKernel).toList());
    }
}
