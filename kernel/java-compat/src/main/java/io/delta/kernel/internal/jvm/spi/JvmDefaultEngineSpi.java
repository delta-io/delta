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

package io.delta.kernel.internal.jvm.spi;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.spi.DefaultEngineSpi;
import io.delta.kernel.spi.KernelBackend;

import io.delta.kernel.internal.jvm.JvmDefaultEngine;

import org.apache.hadoop.conf.Configuration;

/**
 * JVM-kernel-backed implementation of {@link DefaultEngineSpi}.
 *
 * <p>Activated when the process selects {@link KernelBackend#JVM}. Constructs
 * {@link JvmDefaultEngine} instances that wrap a {@code kerneljvm} engine, so reads go
 * through the shaded kernel + Hadoop {@code FileSystem} instead of the Rust FFI.
 *
 * <p>Registered via {@code META-INF/services/io.delta.kernel.spi.DefaultEngineSpi}; the
 * SPI loader in {@link io.delta.kernel.defaults.engine.DefaultEngine.SpiHolder} picks
 * this provider when {@code -Ddelta.kernel.engine=jvm}.
 */
public final class JvmDefaultEngineSpi implements DefaultEngineSpi {

    public JvmDefaultEngineSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JVM.id();
    }

    @Override
    public DefaultEngine createLazy(Configuration hadoopConf) {
        // The kerneljvm DefaultEngine is eager (constructs handlers from the conf
        // immediately); there is no lazy variant. The wrapper "lazy" semantics in the FFI
        // backend exist only because the Rust engine needs a path to materialize against.
        return new JvmDefaultEngine(hadoopConf);
    }

    @Override
    public DefaultEngine createForPath(String tablePath) {
        // Path is irrelevant for the JVM engine; it reads via Hadoop FileSystem
        // resolution. We construct with an empty Configuration; callers that need
        // specific Hadoop options should use createLazy(Configuration) or builder().
        return new JvmDefaultEngine(new Configuration());
    }

    @Override
    public DefaultEngine.Builder builder(String tablePath) {
        return new JvmDefaultEngine.Builder(tablePath);
    }
}
