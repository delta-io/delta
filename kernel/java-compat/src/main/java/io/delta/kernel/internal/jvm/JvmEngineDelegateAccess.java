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

import io.delta.kernel.engine.Engine;

/**
 * Package-internal SPI accessor exposing a JVM-backed wrapper {@link Engine}'s
 * {@code kerneljvm} delegate.
 *
 * <p>The wrapper {@link Engine} interface is intentionally narrow (only {@code close()}),
 * so SPI glue inside {@code io.delta.kernel.internal.jvm.*} cannot reach the underlying
 * {@code kerneljvm.io.delta.kernel.engine.Engine} through it directly. Concrete JVM-backed
 * engines ({@link JvmDefaultEngine}) implement this side-channel so the SPI dispatch in
 * {@link io.delta.kernel.internal.jvm.spi.JvmTableManagerSpi} can extract the delegate and pass it
 * into {@code kerneljvm.io.delta.kernel.TableManager.loadSnapshot(...).build(engine)}.
 *
 * <p>Lives in the JVM-backend package because exposing {@code kerneljvm.*} types on the
 * dropin SPI layer would leak the shaded namespace to external implementers. Wrapper
 * engines created by the native backend ({@code JnrDefaultEngine},
 * {@code JnrLazyHadoopDefaultEngine}) intentionally do not implement this interface;
 * passing such an engine into a JVM-backend SPI call surfaces an explicit
 * {@link IllegalArgumentException} rather than a silent ClassCastException.
 */
public interface JvmEngineDelegateAccess {

    /** @return the wrapped {@code kerneljvm} engine. Never {@code null}. */
    kerneljvm.io.delta.kernel.engine.Engine kerneljvmDelegate();

    /**
     * Extract the {@code kerneljvm} engine from a wrapper {@link Engine}. Throws
     * {@link IllegalArgumentException} if {@code engine} is not a JVM-backed wrapper
     * (e.g. an FFI {@code DefaultEngineImpl} was passed under the JVM backend, or a
     * caller-supplied {@code Engine} that does not delegate to {@code kerneljvm}).
     */
    static kerneljvm.io.delta.kernel.engine.Engine require(Engine engine) {
        if (engine instanceof JvmEngineDelegateAccess) {
            return ((JvmEngineDelegateAccess) engine).kerneljvmDelegate();
        }
        throw new IllegalArgumentException(
            "JVM kernel backend requires a JVM-backed Engine (constructed under "
                + "-Ddelta.kernel.engine=jvm). Got: "
                + (engine == null ? "null" : engine.getClass().getName())
                + ". Either select the matching backend on the consumer side, or use "
                + "the native backend end-to-end.");
    }
}
