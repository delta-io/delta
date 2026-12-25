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

package io.delta.kernel;

/**
 * Drop-in wrapper for {@code io.delta.kernel.Operation}.
 *
 * <p>Enums cannot inherit, so this wrapper is a parallel enum with value-equal ordinals and
 * descriptions. {@link #unwrap()} / {@link #wrap(kerneljvm.io.delta.kernel.Operation)}
 * round-trip between wrapper and shaded values for FFI glue.
 */
public enum Operation {

    /** Recorded when the table is created. */
    CREATE_TABLE("CREATE TABLE"),

    /** Recorded during batch inserts. */
    WRITE("WRITE"),

    /** Recorded during streaming inserts. */
    STREAMING_UPDATE("STREAMING UPDATE"),

    /** Recorded during REPLACE operation (may also be considered an overwrite). */
    REPLACE_TABLE("REPLACE TABLE"),

    /** For any operation that doesn't fit the above categories. */
    MANUAL_UPDATE("Manual Update");

    private final String description;

    Operation(String description) {
        this.description = description;
    }

    /** Returns the string that will be recorded in the transaction log. */
    public String getDescription() {
        return description;
    }

    /** @return the shaded kernel {@code Operation} matching this wrapper value by name. */
    public kerneljvm.io.delta.kernel.Operation unwrap() {
        return kerneljvm.io.delta.kernel.Operation.valueOf(name());
    }

    /** @return the wrapper {@code Operation} matching the given shaded kernel value by name. */
    public static Operation wrap(kerneljvm.io.delta.kernel.Operation delegate) {
        return delegate == null ? null : Operation.valueOf(delegate.name());
    }
}
