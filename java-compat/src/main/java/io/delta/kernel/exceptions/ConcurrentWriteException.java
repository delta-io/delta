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
 * Drop-in wrapper for {@code io.delta.kernel.exceptions.ConcurrentWriteException}.
 *
 * <p>Extends the wrapper {@link KernelException} so both specific and general wrapper catch blocks
 * match errors translated from either backend.
 */
public class ConcurrentWriteException extends KernelException {

    public ConcurrentWriteException() {
        super(
            "Transaction has encountered a conflict and can not be committed. "
                + "Query needs to be re-executed using the latest version of the table.");
    }

    public ConcurrentWriteException(String message) {
        super(message);
    }

    public ConcurrentWriteException(String message, Throwable cause) {
        super(message, cause);
    }
}
