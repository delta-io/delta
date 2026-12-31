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

package io.delta.kernel.exceptions;

/**
 * Thrown when the GC fails to free native memory segments (e.g. DefaultEngine).
 *
 * <p>Intentionally does not extend {@code KernelException}: cleanup failures
 * are infrastructure errors, not kernel-operation errors, and should not be
 * caught by callers catching {@code KernelException}.
 */
public class NativeMemoryCleanupException extends RuntimeException {
    public NativeMemoryCleanupException(String message) {
        super(message);
    }

    public NativeMemoryCleanupException(String message, Throwable cause) {
        super(message, cause);
    }
}
