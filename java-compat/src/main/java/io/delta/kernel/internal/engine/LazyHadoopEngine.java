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

import io.delta.kernel.engine.Engine;

import io.delta.kernel.exceptions.APIException;

import org.apache.hadoop.conf.Configuration;

/**
 * Lazy {@link Engine} variant that captures a Hadoop {@link Configuration} at
 * {@code DefaultEngine.create(Configuration)} time and defers constructing the underlying native
 * engine until {@link #materialize(String)} is called with a concrete table path.
 *
 * <p>Each backend supplies the materialization via {@link #buildEngine(String)}; the lifecycle is
 * handled by the shared {@link LazyEngineState}.
 *
 * <p>Extends {@link io.delta.kernel.defaults.engine.DefaultEngine} so callers that
 * {@code instanceof DefaultEngine} on the dropin path keep working unchanged.
 *
 * <p>Thread-safe.
 */
public abstract class LazyHadoopEngine extends io.delta.kernel.defaults.engine.DefaultEngine
        implements AutoCloseable {

    private final LazyEngineState state = new LazyEngineState();

    /** Captured at construction; nullable because the dropin entry accepts a null configuration. */
    protected final Configuration hadoopConf;

    protected LazyHadoopEngine(Configuration hadoopConf) {
        this.hadoopConf = hadoopConf;
    }

    /**
     * Backend-specific construction. Called at most once successfully across concurrent callers.
     */
    protected abstract Engine buildEngine(String tablePath);

    /** Materializes against {@code tablePath} on first call; subsequent calls return the cache. */
    public final Engine materialize(String tablePath) {
        return state.materialize(() -> buildEngine(tablePath));
    }

    /** @return the materialized engine, or {@code null} before materialization. */
    protected final Engine currentOrNull() {
        return state.current();
    }

    /**
     * @return the already-materialized engine.
     * @throws APIException if {@link #materialize(String)} has not been called.
     */
    public final Engine requireMaterialized() {
        Engine engine = state.current();
        if (engine == null) {
            throw new APIException(
                "Lazy DefaultEngine has not been materialized yet. Pass it to "
                    + "TableManager.loadSnapshot(engine, path) or a similar entry point "
                    + "before calling post-construction methods that take an Engine.");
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
