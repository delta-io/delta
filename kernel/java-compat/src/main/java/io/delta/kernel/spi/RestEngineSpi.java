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

import io.delta.kernel.defaults.engine.RestEndpointConfig;
import io.delta.kernel.defaults.engine.RestEngine;
import io.delta.kernel.defaults.engine.RestEngineConfig;
import io.delta.kernel.engine.Engine;

/**
 * Service provider interface backing {@link RestEngine}.
 *
 * <p>The public wrapper layer uses this instead of compiling against
 * {@code io.delta.kernel.internal.*}. The jar registers the implementation via
 * {@code META-INF/services/io.delta.kernel.spi.RestEngineSpi}.
 */
public interface RestEngineSpi {

    /** Identifies the backend this SPI provides. REST object-store access is JNR-only. */
    default String backend() {
        return KernelBackend.JNR.id();
    }

    /** Create a REST-backed engine. */
    Engine create(String baseUrl, RestEndpointConfig endpoint, RestEngineConfig config);
}
