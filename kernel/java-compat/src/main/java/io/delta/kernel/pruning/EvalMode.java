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

package io.delta.kernel.pruning;

/**
 * Tells {@link OpaqueEvalHandler#evaluate} how to interpret each arg slot. The
 * backend picks the mode by which kernel callback fired ({@code eval_pred_rows}
 * vs {@code eval_pred_stats}); see {@link OpaqueEvalHandler} for the per-arg shapes.
 */
public enum EvalMode {
    /** Per-row evaluation against a data batch (one value per data row). */
    ROW,

    /** Per-file evaluation against a stats batch (one row per file). */
    STATS
}
