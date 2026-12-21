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

import io.delta.kernel.engine.Engine;

import io.delta.unified_kernel.exceptions.RustException;
import io.delta.kernel.internal.engine.HadoopObjectStoreConfig;
import io.delta.kernel.internal.engine.LazyHadoopEngine;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

import jnr.ffi.Pointer;

import java.util.Optional;
import java.util.function.Function;

import org.apache.hadoop.conf.Configuration;

/**
 * JNR concrete for {@link LazyHadoopEngine}. Returned by
 * {@code JnrDefaultEngineSpi.createLazy(Configuration)} when the dropin
 * {@code DefaultEngine.create(Configuration)} entry point is invoked under
 * {@code -Ddelta.kernel.engine=jnr}.
 *
 * <p>Materializes a {@link JnrDefaultEngine} on first use, staging the Hadoop-derived
 * {@code object_store} options via {@link HadoopObjectStoreConfig#forward}. It also implements
 * {@link JnrEngine} so JNR call sites can borrow the materialized kernel handle without
 * backend-specific handling in callers.
 */
public final class JnrLazyHadoopDefaultEngine extends LazyHadoopEngine implements JnrEngine {

    public JnrLazyHadoopDefaultEngine(Configuration hadoopConf) {
        super(hadoopConf);
    }

    @Override
    protected Engine buildEngine(String tablePath) {
        JnrDefaultEngine engine = new JnrDefaultEngine();
        HadoopObjectStoreConfig.forward(hadoopConf, tablePath, engine::putOption);
        return engine;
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

    /**
     * The persistent error callback that captures kernel messages lives on the materialized inner
     * {@link JnrDefaultEngine}, not on this lazy wrapper. Engine-scoped FFI calls (e.g.
     * {@code snapshot_builder_build}) are threaded this wrapper, so without delegating here they
     * would read the wrapper's empty default and lose the kernel's real error message.
     */
    @Override
    public Optional<RustException> lastEngineError(String operation) {
        Engine inner = currentOrNull();
        return inner instanceof JnrEngine
            ? ((JnrEngine) inner).lastEngineError(operation)
            : Optional.empty();
    }
}
