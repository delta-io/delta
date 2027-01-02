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
 * Thrown when the API is unable to load the native shared library of delta-kernel-rs.
 *
 * <p>Intentionally does not extend {@code KernelException}: library loading failures
 * are infrastructure errors that occur before any kernel operation and should not be
 * caught by callers catching {@code KernelException}.
 */
public class NativeLibraryLoadException extends RuntimeException {
    public NativeLibraryLoadException(String message) {
        super(message);
    }

    public NativeLibraryLoadException(String message, Throwable cause) {
        super(message, cause);
    }
}
