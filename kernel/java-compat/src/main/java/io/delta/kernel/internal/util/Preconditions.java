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

package io.delta.kernel.internal.util;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.util.Preconditions}.
 *
 * <p>Pure Java implementation of the Guava-style {@code checkArgument} / {@code checkState}
 * helpers. We intentionally do NOT delegate to {@code kerneljvm.io.delta.kernel.internal.util.Preconditions}
 * because the helpers are trivial, and callers import them as static imports -- a pure-Java
 * implementation here keeps the static-import call sites zero-overhead. After downstream
 * shading/relocation, this class owns the relocated FQCN slot.
 */
public final class Preconditions {

    private Preconditions() {}

    public static void checkArgument(boolean expression) {
        if (!expression) {
            throw new IllegalArgumentException();
        }
    }

    public static void checkArgument(boolean expression, String errorMessage) {
        if (!expression) {
            throw new IllegalArgumentException(errorMessage);
        }
    }

    public static void checkArgument(boolean expression, String format, Object... args) {
        if (!expression) {
            throw new IllegalArgumentException(String.format(format, args));
        }
    }

    public static void checkState(boolean expression) {
        if (!expression) {
            throw new IllegalStateException();
        }
    }

    public static void checkState(boolean expression, String errorMessage) {
        if (!expression) {
            throw new IllegalStateException(errorMessage);
        }
    }

    public static void checkState(boolean expression, String format, Object... args) {
        if (!expression) {
            throw new IllegalStateException(String.format(format, args));
        }
    }
}
