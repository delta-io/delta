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

import io.delta.kernel.unitycatalog.UCCatalogManagedClient;

/**
 * Service provider interface backing {@link UCCatalogManagedClient#create(Object)}.
 *
 * <p>Lets the dropin layer construct a backend-specific {@link UCCatalogManagedClient} without
 * compile-time references to {@code io.delta.kernel.internal.*}. The jar registers one or more
 * implementations via {@code META-INF/services/io.delta.kernel.spi.UCCatalogManagedClientSpi};
 * {@code UCCatalogManagedClient.create} picks the one whose {@link #backend()} matches the
 * resolved {@link KernelBackend} once, on first use (cached in a lazy holder).
 *
 * <p>Implementations must be thread-safe: a single instance is cached for the JVM lifetime and
 * {@link #create} may be invoked concurrently.
 */
public interface UCCatalogManagedClientSpi {

    /**
     * Identifies which {@link KernelBackend} this SPI provides. Defaults to the native backend
     * ({@code "jnr"}); the JVM backend overrides.
     */
    default String backend() {
        return KernelBackend.JNR.id();
    }

    /**
     * Build a backend-specific {@link UCCatalogManagedClient} from the opaque {@code ucClient}
     * (each backend validates + casts it to a kerneljvm {@code UCClient}).
     */
    UCCatalogManagedClient create(Object ucClient);
}
