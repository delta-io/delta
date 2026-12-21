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

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.DefaultEngineSpi;
import io.delta.kernel.spi.KernelBackend;

import io.delta.kernel.internal.ffi.jnr.JnrDefaultEngine;
import io.delta.kernel.internal.ffi.jnr.JnrLazyHadoopDefaultEngine;

import org.apache.hadoop.conf.Configuration;

/**
 * JNR-backend implementation of {@link DefaultEngineSpi}.
 *
 * <p>Activated when the process selects {@link KernelBackend#JNR} via
 * {@code -Ddelta.kernel.engine=jnr}. Returns a {@link JnrDefaultEngine}
 * for the eager {@code createForPath} / {@code builder} entry points,
 * and a {@link JnrLazyHadoopDefaultEngine} for the lazy
 * {@code DefaultEngine.create(Configuration)} entry point. The JNR
 * snapshot/scan/transaction call sites coerce their {@link Engine}
 * argument to {@link JnrDefaultEngine} via
 * {@link io.delta.kernel.internal.ffi.jnr.JnrEnv#withMaterializedJnrEngineHandle} and
 * borrow the wrapper's lazy-materialized kernel handle; staged options
 * thread through to the kernel engine builder on the first FFI call.
 *
 * <p>Registered via {@code META-INF/services/io.delta.kernel.spi.DefaultEngineSpi}.
 */
public final class JnrDefaultEngineSpi implements DefaultEngineSpi {

    public JnrDefaultEngineSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JNR.id();
    }

    @Override
    public DefaultEngine createLazy(Configuration hadoopConf) {
        return new JnrLazyHadoopDefaultEngine(hadoopConf);
    }

    @Override
    public DefaultEngine createForPath(String tablePath) {
        return new JnrDefaultEngine();
    }

    @Override
    public DefaultEngine.Builder builder(String tablePath) {
        return new Builder();
    }

    /**
     * Threads options through to the {@link JnrDefaultEngine}'s staged options
     * map; the kernel engine is materialized lazily on the first FFI call so
     * options are folded in then. {@code build} is single-shot; options
     * staged after {@code build} or after the engine materializes throw.
     */
    private static final class Builder implements DefaultEngine.Builder {
        private final JnrDefaultEngine engine = new JnrDefaultEngine();
        private final java.util.concurrent.atomic.AtomicBoolean consumed =
            new java.util.concurrent.atomic.AtomicBoolean(false);

        @Override
        public Builder setOption(String key, String value) {
            if (consumed.get()) {
                throw new IllegalStateException("Builder has already been consumed by build()");
            }
            engine.putOption(key, value);
            return this;
        }

        @Override
        public io.delta.kernel.engine.Engine build() {
            if (!consumed.compareAndSet(false, true)) {
                throw new IllegalStateException("Builder has already been consumed by build()");
            }
            return engine;
        }

        @Override
        public void close() {
            // Builder close is a no-op; native engine initialization remains lazy.
        }
    }
}
