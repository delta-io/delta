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

/** Compatibility view of Unified Kernel's Sidecar value. */
public final class Sidecar {
    private final io.delta.unified_kernel.snapshot.Sidecar value;

    /** Creates an immutable checkpoint value. */
    public Sidecar(
            String path,
            long sizeInBytes,
            long modificationTime,
            Optional<Map<String, String>> tags) {
        this(new io.delta.unified_kernel.snapshot.Sidecar(
            path,
            sizeInBytes,
            modificationTime,
            tags));
    }

    private Sidecar(io.delta.unified_kernel.snapshot.Sidecar value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps an existing immutable value without copying its state. */
    public static Sidecar fromKernel(io.delta.unified_kernel.snapshot.Sidecar value) {
        return new Sidecar(value);
    }

    /** Returns the underlying immutable value. */
    public io.delta.unified_kernel.snapshot.Sidecar toKernel() { return value; }

    public String getPath() { return value.getPath(); }

    public long getSizeInBytes() { return value.getSizeInBytes(); }

    public long getModificationTime() { return value.getModificationTime(); }

    /** Returns tags while preserving absent versus present-empty state. */
    public Optional<Map<String, String>> getTags() { return value.getTags(); }
}
