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

/** Internal capability for inspecting the specification of a selected checkpoint. */
public interface CheckpointSpecSource {
    /**
     * Returns NONE only when no checkpoint was selected, and UNKNOWN when its type is unavailable.
     * Native backends may resolve checkpoint metadata through their engine. JVM backends inspect
     * an already loaded log segment and its protocol without forcing log-segment loading.
     *
     * @throws RuntimeException if checkpoint discovery fails or is unsupported by the backend
     * @throws IllegalStateException if native access needs a closed snapshot or engine
     */
    CheckpointSpec getSelectedCheckpointSpec();
}
