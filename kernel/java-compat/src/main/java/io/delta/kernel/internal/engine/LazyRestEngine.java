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

package io.delta.kernel.internal.engine;

import io.delta.kernel.defaults.engine.RestEndpointConfig;
import io.delta.kernel.defaults.engine.RestEngineConfig;
import io.delta.kernel.engine.Engine;

import io.delta.kernel.exceptions.APIException;

/**
 * Lazy {@link Engine} for REST object stores.
 *
 * <p>The subclass builds the backend engine on first use. {@link LazyEngineState} owns the
 * one-time materialization and idempotent close behavior. The built engine is bound to
 * {@code baseUrl}; {@code tablePath} is accepted only because JNR callers provide it when
 * borrowing an engine handle.
 *
 * <p>This does not extend {@code DefaultEngine}. REST construction takes a service URL and
 * endpoint config, not a Hadoop {@code Configuration} or table path.
 *
 * <p>Thread-safe.
 */
public abstract class LazyRestEngine implements Engine, AutoCloseable {

    private final LazyEngineState state = new LazyEngineState();

    protected final String baseUrl;
    protected final RestEndpointConfig endpoint;
    protected final RestEngineConfig engineConfig;

    protected LazyRestEngine(
            String baseUrl, RestEndpointConfig endpoint, RestEngineConfig engineConfig) {
        this.baseUrl = baseUrl;
        this.endpoint = endpoint;
        this.engineConfig = engineConfig;
    }

    /**
     * Backend-specific construction. Called at most once successfully. {@code tablePath} is
     * kept for callers that materialize engines through a table-path API.
     */
    protected abstract Engine buildEngine(String tablePath);

    public final Engine materialize(String tablePath) {
        return state.materialize(() -> buildEngine(tablePath));
    }

    protected final Engine currentOrNull() {
        return state.current();
    }

    public final Engine requireMaterialized() {
        Engine engine = state.current();
        if (engine == null) {
            throw new APIException(
                "Lazy REST Engine has not been materialized yet. Materialize via "
                    + "TableManager.loadSnapshot or another entry point that supplies a "
                    + "table path.");
        }
        return engine;
    }

    @Override
    public final boolean isClosed() {
        return state.isClosed();
    }

    @Override
    public final void close() {
        state.close();
    }
}
