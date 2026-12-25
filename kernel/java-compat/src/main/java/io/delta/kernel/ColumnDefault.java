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

import java.util.Objects;

/**
 * Immutable wrapper for a column's default expression as stored in Delta metadata.
 *
 * <p>The raw SQL is exposed verbatim so connectors can evaluate it with their own SQL engine when
 * the Rust kernel cannot materialize it directly.
 */
public final class ColumnDefault {

    private final String rawSql;

    /**
     * @param rawSql the raw {@code CURRENT_DEFAULT} SQL expression; must be non-null.
     * @throws NullPointerException if {@code rawSql} is null.
     */
    public ColumnDefault(String rawSql) {
        this.rawSql = Objects.requireNonNull(rawSql, "rawSql");
    }

    /** Returns the raw SQL expression stored in the column's {@code CURRENT_DEFAULT} metadata. */
    public String getRawSql() {
        return rawSql;
    }
}
