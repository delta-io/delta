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

import java.util.Objects;

/**
 * Compatibility view of Unified Kernel's CheckpointInfo value, limited to the leaf files: the
 * files that hold the selected checkpoint's Add and Remove actions.
 */
public final class CheckpointInfo {
    private final io.delta.unified_kernel.snapshot.CheckpointInfo value;

    private CheckpointInfo(io.delta.unified_kernel.snapshot.CheckpointInfo value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps an existing immutable value without copying its state. */
    public static CheckpointInfo fromKernel(io.delta.unified_kernel.snapshot.CheckpointInfo value) {
        return new CheckpointInfo(value);
    }

    /** @return the selected checkpoint's version */
    public long getVersion() { return value.lastCheckpoint().getVersion(); }

    /** @return the Delta schema JSON of the leaf files: the sidecars if any, else the parts */
    public String getLeafSchema() { return value.leafSchema(); }

    /** @return the sidecar count if actions live in sidecars, else the top-level part count */
    public long getLeafFileCount() { return value.leafFileCount(); }
}
