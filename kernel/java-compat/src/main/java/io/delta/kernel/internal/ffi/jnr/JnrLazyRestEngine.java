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

package io.delta.kernel.internal.ffi.jnr;

import io.delta.kernel.defaults.engine.RestEndpointConfig;
import io.delta.kernel.defaults.engine.RestEngineConfig;
import io.delta.kernel.engine.Engine;

import jnr.ffi.Pointer;

import java.util.Optional;
import java.util.function.Function;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.kernel.internal.engine.LazyRestEngine;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/**
 * JNR implementation of {@link LazyRestEngine}.
 *
 * <p>{@link #withMaterializedHandle(String, Function)} materializes a {@link JnrRestEngine} if
 * needed
 * and borrows its kernel handle. The built engine is bound to {@code baseUrl}, not the
 * table path.
 */
public final class JnrLazyRestEngine extends LazyRestEngine implements JnrEngine {

    public JnrLazyRestEngine(
            String baseUrl, RestEndpointConfig endpoint, RestEngineConfig engineConfig) {
        super(baseUrl, endpoint, engineConfig);
    }

    @Override
    protected Engine buildEngine(String tablePath) {
        return new JnrRestEngine(baseUrl, endpoint, engineConfig);
    }

    @Override
    public <R> R withMaterializedHandle(
            String tablePath, PathEncoding pathEncoding, Function<Pointer, R> operation) {
        return ((JnrEngine) materialize(tablePath))
            .withMaterializedHandle(tablePath, pathEncoding, operation);
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        return ((JnrEngine) requireMaterialized()).withHandle(operation);
    }

    @Override
    public Optional<RustException> lastEngineError(String operation) {
        Engine inner = currentOrNull();
        return inner instanceof JnrEngine
            ? ((JnrEngine) inner).lastEngineError(operation)
            : Optional.empty();
    }
}
