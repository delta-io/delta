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

package io.delta.kernel.internal.actions;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.Row;
import io.delta.kernel.internal.data.GenericRow;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StringType;
import io.delta.kernel.types.StructType;
import java.util.HashMap;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;

/** Delta log action representing a transaction identifier action. */
public class SetTransaction {
    public static final StructType FULL_SCHEMA =
        new StructType()
            .add("appId", StringType.STRING, false /* nullable */)
            .add("version", LongType.LONG, false /* nullable*/)
            .add("lastUpdated", LongType.LONG, true /* nullable*/);

    public static SetTransaction fromColumnVector(ColumnVector vector, int rowId) {
        if (vector.isNullAt(rowId)) {
            return null;
        }
        return new SetTransaction(
            vector.getChild(0).getString(rowId),
            vector.getChild(1).getLong(rowId),
            vector.getChild(2).isNullAt(rowId)
                ? Optional.empty()
                : Optional.of(vector.getChild(2).getLong(rowId)));
    }

    public static SetTransaction fromRow(Row row) {
        if (row == null) {
            return null;
        }
        return new SetTransaction(
            row.getString(0),
            row.getLong(1),
            row.isNullAt(2) ? Optional.empty() : Optional.of(row.getLong(2)));
    }

    private final io.delta.unified_kernel.snapshot.SetTransaction value;

    public SetTransaction(String appId, Long version, Optional<Long> lastUpdated) {
        this(new io.delta.unified_kernel.snapshot.SetTransaction(appId, version, lastUpdated));
    }

    private SetTransaction(io.delta.unified_kernel.snapshot.SetTransaction value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps the immutable Unified Kernel action. */
    public static SetTransaction fromKernel(io.delta.unified_kernel.snapshot.SetTransaction value) {
        return new SetTransaction(value);
    }

    /** Returns the underlying immutable action. */
    public io.delta.unified_kernel.snapshot.SetTransaction toKernel() { return value; }

    public String getAppId() {
        return value.appId();
    }

    public long getVersion() {
        return value.version();
    }

    public Optional<Long> getLastUpdated() {
        return value.lastUpdated();
    }

    /**
     * Encode as a {@link Row} object with the schema {@link SetTransaction#FULL_SCHEMA}.
     *
     * @return {@link Row} object with the schema {@link SetTransaction#FULL_SCHEMA}
     */
    public Row toRow() {
        Map<Integer, Object> setTransactionMap = new HashMap<>();
        setTransactionMap.put(0, value.appId());
        setTransactionMap.put(1, value.version());
        setTransactionMap.put(2, value.lastUpdated().orElse(null));

        return new GenericRow(SetTransaction.FULL_SCHEMA, setTransactionMap);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof SetTransaction)) {
            return false;
        }
        SetTransaction other = (SetTransaction) o;
        return value.version() == other.value.version()
            && Objects.equals(value.appId(), other.value.appId())
            && Objects.equals(value.lastUpdated(), other.value.lastUpdated());
    }

    @Override
    public int hashCode() {
        return Objects.hash(value.appId(), value.version(), value.lastUpdated());
    }
}
