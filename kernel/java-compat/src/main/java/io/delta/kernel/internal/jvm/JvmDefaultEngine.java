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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.engine.ParquetHandler;

import java.util.Objects;

import org.apache.hadoop.conf.Configuration;

/**
 * JVM-kernel-backed {@link DefaultEngine} that wraps a
 * {@code kerneljvm.io.delta.kernel.defaults.engine.DefaultEngine} delegate.
 *
 * <p>Activated when the process selects the JVM backend
 * ({@code -Ddelta.kernel.engine=jvm} or {@code DELTA_KERNEL_ENGINE=jvm}). Reads go through
 * the shaded kernel + Hadoop {@code FileSystem}, not the Rust FFI + native object-store.
 *
 * <p>The {@code kerneljvm} engine is exposed via {@link #kerneljvmDelegate()} so SPI glue
 * inside {@code io.delta.kernel.internal.jvm} can pass it into {@code kerneljvm} factories
 * (e.g. {@code TableManager.loadSnapshot(...).build(engine)}); see {@link JvmEngineDelegateAccess}.
 */
public final class JvmDefaultEngine extends DefaultEngine implements JvmEngineDelegateAccess {

    private final kerneljvm.io.delta.kernel.defaults.engine.DefaultEngine delegate;

    /** Eager construction from a Hadoop {@link Configuration}. */
    public JvmDefaultEngine(Configuration hadoopConf) {
        this.delegate = kerneljvm.io.delta.kernel.defaults.engine.DefaultEngine.create(
            hadoopConf == null ? new Configuration() : hadoopConf);
    }

    /** Pre-constructed delegate (used by the {@code Builder}). */
    JvmDefaultEngine(kerneljvm.io.delta.kernel.defaults.engine.DefaultEngine delegate) {
        this.delegate = Objects.requireNonNull(delegate, "delegate");
    }

    @Override
    public kerneljvm.io.delta.kernel.engine.Engine kerneljvmDelegate() {
        return delegate;
    }

    @Override
    public ParquetHandler getParquetHandler() {
        return ParquetHandler.wrap(delegate.getParquetHandler());
    }

    @Override
    public void close() {
        // kerneljvm.Engine is not AutoCloseable; nothing native to release.
    }

    /**
     * Builder shim that defers Hadoop-config assembly to a key/value map and delegates
     * to {@link #JvmDefaultEngine(Configuration)} on {@link #build()}.
     */
    public static final class Builder implements DefaultEngine.Builder {
        private final Configuration conf = new Configuration();
        @SuppressWarnings("unused")
        private final String tablePath;

        public Builder(String tablePath) {
            this.tablePath = Objects.requireNonNull(tablePath, "tablePath");
        }

        @Override
        public DefaultEngine.Builder setOption(String key, String value) {
            conf.set(Objects.requireNonNull(key, "key"), value);
            return this;
        }

        @Override
        public JvmDefaultEngine build() {
            return new JvmDefaultEngine(conf);
        }

        @Override
        public void close() {
            // no native resources
        }
    }
}
