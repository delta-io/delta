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

import java.util.function.Supplier;

/** Cleanup for public delegates adopted by a compatibility wrapper. */
final class DelegateCleanup {
    private DelegateCleanup() {}

    static <T> T wrapOwned(AutoCloseable owner, Supplier<T> factory) {
        try {
            return factory.get();
        } catch (RuntimeException | Error failure) {
            closeSuppressing(owner, failure);
            throw failure;
        }
    }

    static void closeSuppressing(AutoCloseable closeable, Throwable primary) {
        if (closeable == null) return;
        try {
            closeable.close();
        } catch (Throwable cleanupFailure) {
            primary.addSuppressed(cleanupFailure);
        }
    }
}
