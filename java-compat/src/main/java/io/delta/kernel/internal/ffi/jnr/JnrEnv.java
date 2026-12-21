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
import java.util.function.Function;
import jnr.ffi.Pointer;
import io.delta.kernel.internal.util.FileUris.PathEncoding;

/** Compatibility-layer engine adaptation; native loading belongs to Unified Kernel. */
public final class JnrEnv extends io.delta.unified_kernel.internal.ffi.FfiRuntime {
    private JnrEnv() {}

    /**
     * Coerce {@code engine} to a {@link JnrEngine}, materialize it for {@code tablePath} if needed,
     * and borrow its cached handle. Use only at path-aware materialization boundaries; retained
     * engines must use {@link JnrEngine#withHandle}. The cast surfaces a typed error if a
     * non-{@link JnrEngine} slipped through rather than an opaque cast failure.
     */
    public static <R> R withMaterializedJnrEngineHandle(
            Engine engine, String tablePath, Function<Pointer, R> operation) {
        return withMaterializedJnrEngineHandle(
            engine, tablePath, PathEncoding.DECODED_PATH, operation);
    }

    public static <R> R withMaterializedJnrEngineHandle(
            Engine engine,
            String tablePath,
            PathEncoding pathEncoding,
            Function<Pointer, R> operation) {
        if (!(engine instanceof JnrEngine jnrEngine)) {
            throw new IllegalArgumentException(
                "JNR snapshot/scan/transaction requires a JNR-backed engine; got: "
                    + (engine == null ? "null" : engine.getClass().getName())
                    + ". Run with -Ddelta.kernel.engine=jnr or pass a JNR-backed engine.");
        }
        return jnrEngine.withMaterializedHandle(tablePath, pathEncoding, operation);
    }

}
