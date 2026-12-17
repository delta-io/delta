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

import io.delta.kernel.spi.KernelBackend;
import io.delta.kernel.spi.UCCatalogManagedClientSpi;
import io.delta.kernel.unitycatalog.UCCatalogManagedClient;

import io.delta.kernel.internal.jvm.JvmUCCatalogManagedClient;

/**
 * JVM-backed {@link UCCatalogManagedClientSpi}. Picked up by
 * {@code SpiLoader.loadFor(UCCatalogManagedClientSpi.class)} when the resolved
 * {@link KernelBackend} is {@link KernelBackend#JVM}.
 */
public final class JvmUCCatalogManagedClientSpi implements UCCatalogManagedClientSpi {

    public JvmUCCatalogManagedClientSpi() {}

    @Override
    public String backend() {
        return KernelBackend.JVM.id();
    }

    @Override
    public UCCatalogManagedClient create(Object ucClient) {
        return JvmUCCatalogManagedClient.construct(ucClient);
    }
}
