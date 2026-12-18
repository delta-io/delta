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

package io.delta.kernel.internal.engine;

import io.delta.kernel.engine.Engine;
import java.util.Objects;
import java.util.function.Supplier;

/**
 * Owns an engine that cannot be created until its table path is known.
 *
 * <p>Compatibility engines are constructed before a table operation supplies that path. The
 * first operation materializes the engine; later operations borrow the same instance. Closing
 * this state closes the materialized engine and prevents future materialization.
 */
public final class LazyEngineState {
    private Engine materialized;
    private boolean closed;

    /** Returns the shared engine, creating it at most once with {@code builder}. */
    public synchronized Engine materialize(Supplier<Engine> builder) {
        if (closed) {
            throw new IllegalStateException("Lazy engine has been closed; cannot materialize");
        }
        if (materialized == null) {
            materialized = Objects.requireNonNull(builder.get(), "builder returned null");
        }
        return materialized;
    }

    /** Returns the materialized engine, or {@code null} if none is currently owned. */
    public synchronized Engine current() {
        return materialized;
    }

    /** Returns whether this state has been closed. */
    public synchronized boolean isClosed() {
        return closed;
    }

    /** Closes the materialized engine, if any. This method is idempotent. */
    public synchronized void close() {
        if (closed) return;
        closed = true;
        Engine engine = materialized;
        materialized = null;
        closeQuietly(engine);
    }

    private static void closeQuietly(Engine engine) {
        if (engine != null) {
            try {
                engine.close();
            } catch (Exception ignored) {
                // Best-effort cleanup.
            }
        }
    }
}
