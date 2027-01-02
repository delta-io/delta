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

import java.util.ArrayList;
import java.util.List;
import java.util.ServiceConfigurationError;
import java.util.ServiceLoader;
import java.util.function.Function;

/**
 * Shared {@link ServiceLoader}-based provider lookup for the {@code *Spi} holders in this
 * package. Single source of truth for the "match {@code backend()} against the resolved
 * {@link KernelBackend}, tolerating provider-load failures" behavior, so each holder
 * collapses to a single line.
 *
 * <p><b>Load-failure tolerance:</b> a provider whose {@code ServiceLoader} instantiation
 * raises {@link NoClassDefFoundError} (e.g. an optional runtime dependency missing on the
 * classpath) is caught, skipped, and the iteration continues -- the provider that actually
 * matches the requested backend is still discoverable. All shipped providers (JVM + JNR)
 * compile at release 17 and load without preview features.
 */
public final class SpiLoader {

    private SpiLoader() {}

    /**
     * Iterate {@link ServiceLoader#load(Class)} for {@code spiClass}, return the first
     * provider whose {@code backendId.apply(provider)} matches {@code want}
     * (case-insensitive). Providers that fail to load are silently skipped.
     */
    public static <T> T loadFor(Class<T> spiClass, Function<T, String> backendId, String want) {
        List<String> available = new ArrayList<>();
        // Stash the LAST swallowed Throwable so the final IllegalStateException can name
        // its class. Without this, a misconfigured runtime (e.g. typo in
        // -Ddelta.kernel.engine, or a provider failing to load due to a missing runtime
        // dependency) gives "Available: []" with zero clue why.
        Throwable lastSkipped = null;
        ServiceLoader<T> loader = ServiceLoader.load(spiClass);
        java.util.Iterator<T> it = loader.iterator();
        while (true) {
            T provider;
            try {
                if (!it.hasNext()) break;
                provider = it.next();
            } catch (ServiceConfigurationError | LinkageError e) {
                // Skip a provider that can't load on this JVM (e.g. FFI provider on JDK 17
                // throws UnsupportedClassVersionError, which is a LinkageError; missing
                // transitive deps throw NoClassDefFoundError, also a LinkageError).
                lastSkipped = e;
                continue;
            }
            String id;
            try {
                id = backendId.apply(provider);
            } catch (Throwable t) {
                lastSkipped = t;
                continue;
            }
            if (id != null && id.equalsIgnoreCase(want)) {
                return provider;
            }
            if (id != null) {
                available.add(id);
            }
        }
        String diag = "No " + spiClass.getSimpleName() + " implementation registered for "
            + "backend '" + want + "'. Available (loadable on this JVM): " + available
            + ". The delta-kernel-java-compat jar must be on "
            + "the runtime classpath, and the requested backend must match a registered "
            + "provider.";
        if (lastSkipped != null) {
            diag += " Last skipped provider failed with: "
                + lastSkipped.getClass().getName() + ": " + lastSkipped.getMessage();
        }
        IllegalStateException ise = new IllegalStateException(diag);
        if (lastSkipped != null) {
            // Chain the swallowed Throwable so the full stack remains accessible to anyone
            // who logs the exception with .printStackTrace(); Throwable.getCause() is the
            // standard idiom callers and frameworks unwrap.
            ise.initCause(lastSkipped);
        }
        throw ise;
    }
}
