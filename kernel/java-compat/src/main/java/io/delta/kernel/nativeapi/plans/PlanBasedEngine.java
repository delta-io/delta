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

package io.delta.kernel.nativeapi.plans;

import io.delta.kernel.engine.Engine;

import java.util.Objects;

import org.apache.hadoop.conf.Configuration;

import io.delta.kernel.internal.ffi.jnr.JnrLazyHadoopDefaultEngine;
import io.delta.kernel.internal.ffi.jnr.JnrLazyPlanBasedEngine;

/**
 * Factory for {@link Engine}s backed by the Rust kernel's {@code PlanBasedEngine}.
 *
 * A plan-based engine runs a caller-supplied {@link PlanExecutor} for the operations it
 * implements and delegates everything else to an embedded fallback {@link Engine}, so the full
 * {@link Engine} surface keeps working even when declarative-plan execution only covers part of
 * it.
 *
 * <p>With a borrowed allocator, imported scan metadata and commit actions use an internal
 * unbounded root and are accounted to that allocator. Their vectors cannot be zero-copy
 * transferred into its root via Arrow TransferPair. When an opaque evaluation context borrows an
 * allocator, its arguments follow the same rule with that allocator.
 */
public final class PlanBasedEngine {

    private PlanBasedEngine() {}

    /**
     * Create a plan-based {@link Engine} that runs {@code planExecutor} and falls back to an
     * FFI-backed default engine configured from {@code hadoopConf} for operations the plan path
     * does not implement.
     */
    public static Engine createDefault(PlanExecutor planExecutor, Configuration hadoopConf) {
        Objects.requireNonNull(planExecutor, "executor must not be null");
        return new JnrLazyPlanBasedEngine(
                planExecutor, () -> new JnrLazyHadoopDefaultEngine(hadoopConf));
    }

    /**
     * Create a read-only {@link Engine} that runs {@code planExecutor}. Reads are served by the
     * executor; operations the plan path does not implement are unsupported. Use this only when
     * you are confident that no unsupported (e.g. write) operations will be needed.
     */
    public static Engine createReadOnly(PlanExecutor planExecutor) {
        return new JnrLazyPlanBasedEngine(planExecutor);
    }

}
