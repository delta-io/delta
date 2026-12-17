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

import io.delta.kernel.spi.DefaultEngineSpi;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.SpiLoader;

/**
 * Package-private lazy holder for the {@link DefaultEngineSpi} implementation. Kept in a
 * separate class-file (rather than nested inside the {@link DefaultEngine} interface) so the
 * holder is package-private -- nested types inside an interface are implicitly
 * {@code public static}, which would leak the SPI lookup surface into the public API.
 *
 * <p>Resolved on first use so pure-wrapper code paths that never instantiate an engine do
 * not fail at class-load time when no provider is on the classpath. The selected provider
 * is the first one whose {@link DefaultEngineSpi#backend()} matches the resolved
 * {@link KernelBackend}; see {@link KernelBackend#resolve()} for the precedence rules.
 */
final class DefaultEngineSpiHolder {
    private DefaultEngineSpiHolder() {}

    static final DefaultEngineSpi INSTANCE = SpiLoader.loadFor(
        DefaultEngineSpi.class, DefaultEngineSpi::backend, KernelBackend.resolve().id());
}
