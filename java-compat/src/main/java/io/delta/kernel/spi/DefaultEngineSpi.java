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

import io.delta.kernel.defaults.engine.DefaultEngine;

import org.apache.hadoop.conf.Configuration;

/**
 * Service provider interface backing {@link io.delta.kernel.defaults.engine.DefaultEngine}.
 *
 * <p>Lets the dropin layer construct FFI- or JVM-backed engines without compile-time
 * references to {@code io.delta.kernel.internal.*}. The jar registers one or more implementations
 * via {@code META-INF/services/io.delta.kernel.spi.DefaultEngineSpi}; {@code DefaultEngine}
 * picks the one whose {@link #backend()} matches the resolved {@link KernelBackend} on
 * first use.
 *
 * <p>Implementations must be thread-safe.
 */
public interface DefaultEngineSpi {

    /**
     * Identifies which {@link KernelBackend} this SPI provides. Defaults to the
     * native backend ({@code "jnr"}); the JVM backend overrides.
     */
    default String backend() {
        return KernelBackend.JNR.id();
    }

    /**
     * Create a lazy engine that captures {@code hadoopConf} and materializes on
     * first use against the path passed to the first
     * {@code TableManager.loadSnapshot(engine, path)} (or equivalent) call.
     */
    DefaultEngine createLazy(Configuration hadoopConf);

    /** Eagerly create an engine bound to {@code tablePath}. */
    DefaultEngine createForPath(String tablePath);

    /** Create a fluent builder for an engine bound to {@code tablePath}. */
    DefaultEngine.Builder builder(String tablePath);
}
