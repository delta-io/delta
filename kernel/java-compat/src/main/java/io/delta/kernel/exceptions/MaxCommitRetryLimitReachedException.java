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

/** Drop-in wrapper for {@code io.delta.kernel.exceptions.MaxCommitRetryLimitReachedException}. */
public class MaxCommitRetryLimitReachedException extends KernelException {

    public MaxCommitRetryLimitReachedException(
            long commitVersion, int maxRetries, Exception cause) {
        super(String.format(
            "Commit attempt for version %d failed with a retryable exception but will not be "
                + "retried because the maximum number of retries (%d) has been reached.",
            commitVersion, maxRetries), cause);
    }

    public MaxCommitRetryLimitReachedException(String message, Throwable cause) {
        super(message, cause);
    }
}
