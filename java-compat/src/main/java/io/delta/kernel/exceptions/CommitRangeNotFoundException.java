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

import java.util.Optional;

/**
 * Drop-in wrapper for {@code io.delta.kernel.exceptions.CommitRangeNotFoundException}.
 *
 * <p>Extends our wrapper {@link KernelException} so caller catch blocks against the wrapper
 * hierarchy still match.
 */
public class CommitRangeNotFoundException extends KernelException {

    private final String tablePath;
    private final long startVersion;
    private final Optional<Long> endVersion;

    public CommitRangeNotFoundException(
            String tablePath, long startVersion, Optional<Long> endVersion) {
        super(String.format(
            "%s: Requested table changes between [%s, %s] but no log files found in the "
                + "requested version range.",
            tablePath, startVersion, endVersion));
        this.tablePath = tablePath;
        this.startVersion = startVersion;
        this.endVersion = endVersion;
    }

    public String getTablePath() {
        return tablePath;
    }

    public long getStartVersion() {
        return startVersion;
    }

    public Optional<Long> getEndVersion() {
        return endVersion;
    }
}
