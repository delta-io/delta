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

import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.RestEngineSpi;

/**
 * Factory for {@link Engine} instances that read and write Delta tables over a REST file API.
 *
 * <p>The factory dispatches through {@link RestEngineSpi}, discovered via
 * {@link ServiceLoader} on first use. This keeps the public wrapper source free of direct
 * {@code io.delta.kernel.internal.*} references. The shipped jar registers the JNR implementation via
 * {@code META-INF/services/io.delta.kernel.spi.RestEngineSpi}.
 *
 * <p>{@link RestEndpointConfig} describes the REST dialect. {@link RestEngineConfig}
 * supplies retries, TLS material, and static headers. The returned engine can access any
 * table reachable under {@code baseUrl}.
 *
 * <p>Construction is deferred: the underlying connection is established on first use
 * (typically {@code TableManager.loadSnapshot(engine, path)}), so a misconfiguration surfaces
 * at first use rather than at factory-call time. The returned engine is {@link AutoCloseable};
 * close it to release the underlying resources.
 */
public final class RestEngine {

    private RestEngine() {}

    /**
     * Create a REST-backed engine.
     *
     * <p>REST object-store access is native-only, so this always uses the JNR (Rust kernel)
     * backend; unlike {@link DefaultEngine#create}, it does not consult
     * {@code KernelBackend.resolve()}.
     *
     * @param baseUrl the base URL the REST file API is served from.
     * @param endpoint the file-API dialect to speak.
     * @param config resilience, transport, and authentication settings.
     * @return a REST-backed engine.
     */
    public static Engine create(
            String baseUrl, RestEndpointConfig endpoint, RestEngineConfig config) {
        return RestEngineSpiHolder.INSTANCE.create(baseUrl, endpoint, config);
    }
}
