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

/** The specification of the snapshot's selected checkpoint, when it can be established. */
public enum CheckpointSpec {
    /** No checkpoint was selected. */
    NONE,
    /** The selected checkpoint follows the V1 specification. */
    V1,
    /** The selected checkpoint follows the V2 specification. */
    V2,
    /** The backend cannot establish the selected checkpoint's specification. */
    UNKNOWN
}
