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

package io.delta.kernel.defaults.engine;

import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.DefaultEngineSpi;

import org.apache.hadoop.conf.Configuration;

/**
 * Drop-in wrapper for {@code io.delta.kernel.defaults.engine.DefaultEngine}.
 *
 * <p>Static factory producing FFI-backed {@link Engine} instances. This wrapper owns the
 * public FQCN while forwarding construction into the {@code delta-kernel-java-compat} FFI
 * layer through {@link DefaultEngineSpi}, discovered via {@link ServiceLoader} on first
 * use. The dispatch indirection lets the wrapper sources compile standalone (no
 * compile-time references to {@code io.delta.kernel.internal.*}); the shipped jar
 * provides the implementation and its
 * {@code META-INF/services/io.delta.kernel.spi.DefaultEngineSpi} registration.
 *
 * <h2>Relationship to the shaded Hadoop-backed engine</h2>
 *
 * <p>Same public factory signatures as
 * {@code kerneljvm.io.delta.kernel.defaults.engine.DefaultEngine}:
 *
 * <ul>
 *   <li>{@link #create(Configuration)} -- single-arg factory matching the shaded API. The
 *       returned {@link Engine} is a lazy wrapper that captures the {@code Configuration}
 *       and defers constructing the native Rust engine. The Rust engine is materialized
 *       on first use (typically by
 *       {@code io.delta.kernel.TableManager.loadSnapshot(engine, path)}) against the path
 *       passed to that call. After first use, the same materialized engine is reused for
 *       all subsequent operations.
 *   <li>{@link #create(String)} -- eager factory useful for tests and internal call sites
 *       that already have a concrete path. The returned engine is immediately bound to
 *       the given path's object-store backend.
 *   <li>{@link #builder(String)} -- fluent builder for explicit option key/value pairs.
 * </ul>
 *
 * <h2>Semantic divergence from the shaded Hadoop-backed engine</h2>
 *
 * <p>The shaded kernel's {@code DefaultEngine} wraps Hadoop {@code Configuration} in
 * {@code HadoopFileIO} and reads via the Hadoop {@code FileSystem} API. This wrapper
 * goes through the Rust kernel, which uses native {@code object-store} crates for storage:
 *
 * <ul>
 *   <li>Only an allow-list of Hadoop configuration keys is forwarded to the Rust engine
 *       via {@code builder_with_option}: {@code fs.s3a.*}, {@code fs.azure.*},
 *       {@code fs.gs.*}, {@code fs.s3.*}, and {@code fs.defaultFS}. Keys outside the
 *       allow-list are silently dropped.
 *   <li>Hadoop features that cannot be represented as simple key/value options -- such as
 *       {@code UserGroupInformation}, delegation tokens, and custom {@code FileSystem}
 *       classes -- are <b>not supported</b>. Consumers that rely on them should continue
 *       to use the shaded Hadoop engine.
 *   <li>The lazy materialization in {@link #create(Configuration)} means that
 *       construction failures (e.g. malformed URL on first use) surface at the first
 *       {@code loadSnapshot} call rather than at {@code DefaultEngine.create(conf)}.
 * </ul>
 */
public abstract class DefaultEngine implements Engine {

    /**
     * Subclassable so the SPI-backed implementation in
     * {@code io.delta.kernel.internal.*} (native backend) and {@code io.delta.kernel.internal.jvm.*}
     * (JVM backend) can extend this without needing to re-declare the public factory
     * methods. Constructor is package-private to discourage direct instantiation
     * outside the wrapper layer.
     */
    protected DefaultEngine() {}

    /**
     * Create a lazy {@link DefaultEngine} that captures {@code hadoopConf} and
     * materializes on first use.
     *
     * <p><b>Class-shape note:</b> {@link DefaultEngine} is intentionally a {@code class}
     * (not an {@code interface}) and {@link #create(Configuration)} is a {@code static}
     * method on it, so the bytecode emitted by callers ({@code invokestatic Methodref})
     * matches what callers compiled against this signature expect. If this were an
     * interface, the same callers would hit {@code IncompatibleClassChangeError} at
     * runtime ("must be InterfaceMethodref constant"). Backend selection still happens
     * through {@link DefaultEngineSpi}.
     */
    public static DefaultEngine create(Configuration hadoopConf) {
        return DefaultEngineSpiHolder.INSTANCE.createLazy(hadoopConf);
    }

    /** Eagerly create an engine bound to {@code tablePath}. */
    public static DefaultEngine create(String tablePath) {
        return DefaultEngineSpiHolder.INSTANCE.createForPath(tablePath);
    }

    /** Create a {@link Builder} for explicit option key/value pairs. */
    public static Builder builder(String tablePath) {
        return DefaultEngineSpiHolder.INSTANCE.builder(tablePath);
    }

    /**
     * Builder surface for constructing an {@link Engine} with explicit option
     * key/value pairs. Kept narrow to match the consumer-facing contract.
     */
    public interface Builder extends AutoCloseable {
        Builder setOption(String key, String value);

        Engine build();

        @Override
        void close();
    }
}
