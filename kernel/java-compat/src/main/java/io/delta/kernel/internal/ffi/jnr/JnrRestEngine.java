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
import io.delta.unified_kernel.AllocatorSet;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/** Java Kernel REST configuration adaptation over the unified engine. */
public final class JnrRestEngine implements Engine, JnrEngine {
    private final io.delta.unified_kernel.internal.ffi.RestEngineImpl delegate;

    public JnrRestEngine(
            String baseUrl, RestEndpointConfig endpoint, RestEngineConfig config) {
        var unifiedEndpoint = new io.delta.unified_kernel.engine.RestEndpointConfig(
            endpoint.filesPrefix(),
            endpoint.directoriesPrefix(),
            endpoint.pageTokenParam(),
            endpoint.startFromParam(),
            endpoint.recursiveParam(),
            endpoint.overwriteParam(),
            endpoint.contentsField(),
            endpoint.nextPageTokenField(),
            endpoint.entryPathField(),
            endpoint.entrySizeField(),
            endpoint.entryIsDirectoryField(),
            endpoint.entryLastModifiedField(),
            endpoint.entryStripPrefix());
        delegate = new io.delta.unified_kernel.internal.ffi.RestEngineImpl(
            baseUrl, unifiedEndpoint, config.toKernelConfig().options());
    }

    @Override public io.delta.unified_kernel.internal.ffi.EngineImpl unifiedEngine() {
        return delegate;
    }

    @Override
    public <R> R withMaterializedHandle(
            String tablePath, PathEncoding encoding, Function<Pointer, R> operation) {
        return delegate.withMaterializedHandle(tablePath, operation);
    }

    @Override public <R> R withHandle(Function<Pointer, R> operation) {
        return delegate.withHandle(operation);
    }

    @Override public Optional<RustException> lastEngineError(String operation) {
        return delegate.lastEngineError(operation);
    }

    @Override public AllocatorSet getAllocators() { return delegate.getAllocators(); }
    @Override public boolean isClosed() { return delegate.isClosed(); }
    @Override public void close() { delegate.close(); }
}
