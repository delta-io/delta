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

import io.delta.kernel.Snapshot;

/**
 * Helpers for moving between dropin {@link SnapshotImpl} wrappers and the backend
 * {@code Snapshot} they wrap. Centralized so the unwrap / wrap discipline is
 * expressed once instead of scattered across {@link io.delta.kernel.TableManager},
 * the {@link Snapshot} interface defaults, and the dropin {@link SnapshotImpl}.
 */
public final class Snapshots {

    private Snapshots() {}

    /**
     * Wrap a backend {@code Snapshot} in a dropin {@link SnapshotImpl} so callers'
     * {@code (SnapshotImpl) snapshot} casts succeed. Idempotent: returns the input
     * unchanged when it is already a {@code SnapshotImpl}. Returns {@code null} for
     * a {@code null} input so it can be used inside {@code Optional.map}.
     */
    public static Snapshot wrap(Snapshot snapshot) {
        if (snapshot == null || snapshot instanceof SnapshotImpl) {
            return snapshot;
        }
        return new SnapshotImpl(snapshot);
    }

    /**
     * Unwrap a dropin {@link SnapshotImpl} to the backend {@code Snapshot} it wraps.
     * Backend SPIs (JvmTableManagerSpi, JnrTableManagerSpi) downcast the snapshot
     * argument to a backend-typed instance, so the dropin wrapper must not flow
     * through. Returns the input unchanged when it is not a {@code SnapshotImpl}.
     */
    public static Snapshot unwrap(Snapshot snapshot) {
        if (snapshot instanceof SnapshotImpl) {
            return ((SnapshotImpl) snapshot).getDelegate();
        }
        return snapshot;
    }
}
