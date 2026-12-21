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

package io.delta.kernel.internal.rowtracking;

import java.util.Map;
import java.util.Objects;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn}.
 *
 * <p>Callers only reference the two static singletons ({@link #MATERIALIZED_ROW_ID},
 * {@link #MATERIALIZED_ROW_COMMIT_VERSION}) and {@link #getPhysicalColumnName(Map)}; both delegate
 * to the shaded kernel via the {@link #delegate} field.
 */
public final class MaterializedRowTrackingColumn {

    private final kerneljvm.io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn delegate;

    private MaterializedRowTrackingColumn(
            kerneljvm.io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn delegate) {
        this.delegate = Objects.requireNonNull(delegate);
    }

    public static final MaterializedRowTrackingColumn MATERIALIZED_ROW_ID =
        new MaterializedRowTrackingColumn(
            kerneljvm.io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn
                .MATERIALIZED_ROW_ID);

    public static final MaterializedRowTrackingColumn MATERIALIZED_ROW_COMMIT_VERSION =
        new MaterializedRowTrackingColumn(
            kerneljvm.io.delta.kernel.internal.rowtracking.MaterializedRowTrackingColumn
                .MATERIALIZED_ROW_COMMIT_VERSION);

    public String getPhysicalColumnName(Map<String, String> tableProperties) {
        return delegate.getPhysicalColumnName(tableProperties);
    }

    public String getMaterializedColumnNameProperty() {
        return delegate.getMaterializedColumnNameProperty();
    }
}
