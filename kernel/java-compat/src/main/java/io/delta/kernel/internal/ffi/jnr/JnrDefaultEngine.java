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

import io.delta.kernel.defaults.engine.DefaultEngine;
import java.util.Optional;
import java.util.function.Function;
import jnr.ffi.Pointer;
import io.delta.kernel.internal.util.FileUris;
import io.delta.kernel.internal.util.FileUris.PathEncoding;
import io.delta.unified_kernel.exceptions.RustException;
import io.delta.unified_kernel.AllocatorSet;
import io.delta.unified_kernel.internal.ffi.MultithreadedExecutorConfig;

/** Java Kernel default-engine adapter over the unified native engine. */
public final class JnrDefaultEngine extends DefaultEngine implements JnrEngine {
    private final io.delta.unified_kernel.internal.ffi.DefaultEngineImpl delegate;

    public JnrDefaultEngine() {
        delegate = new io.delta.unified_kernel.internal.ffi.DefaultEngineImpl();
    }

    /** Test-only executor sizing, applied when the engine is first materialized. */
    JnrDefaultEngine(MultithreadedExecutorConfig config) {
        delegate = new io.delta.unified_kernel.internal.ffi.DefaultEngineImpl(config);
    }

    public void putOption(String key, String value) {
        delegate.putOption(key, value);
    }

    @Override
    public io.delta.unified_kernel.internal.ffi.EngineImpl unifiedEngine() { return delegate; }

    @Override
    public <R> R withMaterializedHandle(
            String tablePath, PathEncoding encoding, Function<Pointer, R> operation) {
        try {
            return delegate.withMaterializedHandle(
                FileUris.toKernelUrl(tablePath, encoding), operation);
        } catch (RustException error) {
            throw JnrErrors.translate(error, JnrErrors.Context.tableLoad(tablePath));
        }
    }

    @Override
    public <R> R withHandle(Function<Pointer, R> operation) {
        return delegate.withHandle(operation);
    }

    @Override
    public Optional<RustException> lastEngineError(String operation) {
        return delegate.lastEngineError(operation);
    }

    @Override
    public AllocatorSet getAllocators() { return delegate.getAllocators(); }

    @Override
    public boolean isClosed() {
        return delegate.isClosed();
    }

    @Override
    public void close() {
        delegate.close();
    }
}
