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

package io.delta.kernel.spi;

/**
 * Lazy holder for the {@link HistorySpi} implementation. Public so
 * {@link io.delta.kernel.internal.DeltaHistoryManager} +
 * {@link io.delta.kernel.internal.DeltaLogActionUtils} (in a different package) can
 * dispatch through it; follows the same shape as
 * {@link io.delta.kernel.defaults.engine.DefaultEngineSpiHolder}.
 *
 * <p>Resolved on first use; provider chosen by matching {@link HistorySpi#backend()}
 * against {@link KernelBackend#resolve()}.
 */
public final class HistorySpiHolder {
    private HistorySpiHolder() {}

    public static final HistorySpi INSTANCE = load();

    private static HistorySpi load() {
        return SpiLoader.loadFor(
            HistorySpi.class, HistorySpi::backend, KernelBackend.resolve().id());
    }
}
