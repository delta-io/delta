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

package io.delta.kernel.defaults.engine;

import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.RestEngineSpi;
import io.delta.kernel.spi.SpiLoader;

/**
 * Package-private lazy holder for the {@link RestEngineSpi} implementation.
 *
 * <p>REST object-store access is JNR-only, so this resolves that provider directly instead
 * of consulting {@link KernelBackend#resolve()}.
 */
final class RestEngineSpiHolder {
    private RestEngineSpiHolder() {}

    static final RestEngineSpi INSTANCE = SpiLoader.loadFor(
        RestEngineSpi.class, RestEngineSpi::backend, KernelBackend.JNR.id());
}
