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

package io.delta.kernel.util;

import io.delta.kernel.defaults.engine.DefaultEngine;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.spi.KernelBackend;

/**
 * Test helper for {@link BackendParameterized} test classes. Reads the
 * {@code -Ddelta.kernel.engine} surefire selector directly so test
 * introspection doesn't depend on whether some earlier test triggered
 * {@code KernelBackend.resolve()}'s lazy-holder cache.
 */
public final class BackendTestSupport {

    private BackendTestSupport() {}

    /** Constructs an {@link Engine} bound to {@code tablePath} via the public SPI. */
    public static Engine createEngine(String tablePath) {
        return DefaultEngine.create(tablePath);
    }

    /**
     * Returns the {@link KernelBackend} matching {@code -Ddelta.kernel.engine},
     * or {@link KernelBackend#JVM} when the property is unset.
     *
     * @throws IllegalStateException if the property is set to an unknown value.
     */
    public static KernelBackend currentBackend() {
        String raw = System.getProperty("delta.kernel.engine");
        if (raw == null) {
            return KernelBackend.JVM;
        }
        String normalized = raw.trim();
        for (KernelBackend backend : KernelBackend.values()) {
            if (backend.id().equalsIgnoreCase(normalized)) {
                return backend;
            }
        }
        throw new IllegalStateException(
            "BackendTestSupport.currentBackend: unknown delta.kernel.engine='"
                + raw + "'. Expected one of {jnr, jvm}.");
    }
}
