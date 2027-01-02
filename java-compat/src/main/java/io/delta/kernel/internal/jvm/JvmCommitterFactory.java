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

import io.delta.kernel.commit.Committer;

/**
 * Factory for JVM-backend committers that wrap shaded kernel committers.
 */
public final class JvmCommitterFactory {

    private JvmCommitterFactory() {}

    /**
     * Adopt a shaded kernel {@code Committer} into a wrapper {@link Committer}. Returns
     * {@code null} for a null delegate.
     */
    public static Committer wrap(kerneljvm.io.delta.kernel.commit.Committer delegate) {
        return delegate == null ? null : new WrappedCommitter(delegate);
    }

    /**
     * Unwrap a JVM-delegating wrapper committer. Returns {@code null} for a null wrapper or
     * when the wrapper is not JVM-backed.
     */
    public static kerneljvm.io.delta.kernel.commit.Committer unwrapOrNull(Committer committer) {
        return (committer instanceof JvmDelegatingCommitter)
            ? ((JvmDelegatingCommitter) committer).unwrap()
            : null;
    }

    private static final class WrappedCommitter implements JvmDelegatingCommitter {

        private final kerneljvm.io.delta.kernel.commit.Committer delegate;

        WrappedCommitter(kerneljvm.io.delta.kernel.commit.Committer delegate) {
            this.delegate = delegate;
        }

        @Override
        public kerneljvm.io.delta.kernel.commit.Committer unwrap() {
            return delegate;
        }
    }
}
