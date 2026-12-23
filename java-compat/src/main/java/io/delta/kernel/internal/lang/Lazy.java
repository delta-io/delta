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

package io.delta.kernel.internal.lang;

import java.util.Optional;
import java.util.function.Supplier;

/**
 * Lazily-computed, memoized value. Standalone port of the Java kernel's
 * {@code io.delta.kernel.internal.lang.Lazy}: the supplier is invoked on first {@link #get()} and
 * the result cached thereafter.
 *
 * <p>{@link #fromJavaKernel}/{@link #toJavaKernel} translate to and from the shaded JVM kernel for
 * the JVM backend.
 */
public final class Lazy<T> {

    private final Supplier<T> supplier;
    private Optional<T> instance = Optional.empty();

    public Lazy(Supplier<T> supplier) {
        this.supplier = supplier;
    }

    // === JVM-backend boundary ===

    public static <T> Lazy<T> fromJavaKernel(kerneljvm.io.delta.kernel.internal.lang.Lazy<T> javaKernel) {
        return javaKernel == null ? null : new Lazy<>(javaKernel::get);
    }

    public kerneljvm.io.delta.kernel.internal.lang.Lazy<T> toJavaKernel() {
        return new kerneljvm.io.delta.kernel.internal.lang.Lazy<>(this::get);
    }

    // === Accessors ===

    public T get() {
        if (!instance.isPresent()) {
            instance = Optional.of(supplier.get());
        }
        return instance.get();
    }

    public boolean isPresent() {
        return instance.isPresent();
    }
}
