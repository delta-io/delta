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

package io.delta.kernel.internal.rowtracking;

import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;

/** Utilities for determining whether row tracking is enabled. */
public final class RowTracking {

    private RowTracking() {}

    /** Returns whether row tracking is enabled on the table (protocol + metadata both consenting). */
    public static boolean isEnabled(Protocol protocol, Metadata metadata) {
        return kerneljvm.io.delta.kernel.internal.rowtracking.RowTracking.isEnabled(
            protocol.toJavaKernel(), metadata.toJavaKernel());
    }
}
