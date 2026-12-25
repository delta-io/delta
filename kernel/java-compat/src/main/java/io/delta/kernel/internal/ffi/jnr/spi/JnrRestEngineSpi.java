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

package io.delta.kernel.internal.ffi.jnr.spi;

import io.delta.kernel.defaults.engine.RestEndpointConfig;
import io.delta.kernel.defaults.engine.RestEngineConfig;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.RestEngineSpi;

import io.delta.kernel.internal.ffi.jnr.JnrLazyRestEngine;

/** JNR-backend implementation of {@link RestEngineSpi}. */
public final class JnrRestEngineSpi implements RestEngineSpi {

    public JnrRestEngineSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JNR.id();
    }

    @Override
    public Engine create(String baseUrl, RestEndpointConfig endpoint, RestEngineConfig config) {
        return new JnrLazyRestEngine(baseUrl, endpoint, config);
    }
}
