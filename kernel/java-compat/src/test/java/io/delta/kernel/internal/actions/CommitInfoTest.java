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

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.DataType;
import io.delta.kernel.types.LongType;
import io.delta.kernel.types.StructType;

import org.junit.jupiter.api.Test;

import java.math.BigDecimal;
import java.util.Optional;

import io.delta.kernel.util.JnrOnly;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

/**
 * Smoke test for {@link CommitInfo#fromColumnVector}: reading a {@code commitInfo} struct whose
 * children are in the Rust kernel's order must resolve {@code timestamp} by name (not by ordinal),
 * and a field the Rust kernel does not emit ({@code operationMetrics}) must default to empty. This
 * is the property that lets the FFI backend consume Rust batches without reordering them.
 */
@JnrOnly
class CommitInfoTest {

    /** Rust kernel's commitInfo child order -- note timestamp is at ordinal 0, not 1. */
    private static final String[] RUST_COMMIT_INFO_FIELDS = {
        "timestamp",
        "inCommitTimestamp",
        "operation",
        "operationParameters",
        "kernelVersion",
        "isBlindAppend",
        "engineInfo",
        "txnId",
    };

    @Test
    void readsTimestampByNameFromRustChildOrder() {
        // Build a commitInfo struct in Rust order; only "timestamp" carries a value.
        FakeColumnVector[] children = new FakeColumnVector[RUST_COMMIT_INFO_FIELDS.length];
        StructType commitInfoType = new StructType();
        for (int i = 0; i < RUST_COMMIT_INFO_FIELDS.length; i++) {
            String name = RUST_COMMIT_INFO_FIELDS[i];
            if (name.equals("timestamp")) {
                children[i] = new FakeColumnVector(LongType.LONG, 1, 1234L);
            } else if (name.equals("isBlindAppend")) {
                children[i] = new FakeColumnVector(BooleanType.BOOLEAN, 1, true);
            } else {
                children[i] = new FakeColumnVector(LongType.LONG, 1);
            }
            commitInfoType = commitInfoType.add(name, children[i].getDataType(), true);
        }
        FakeColumnVector commitInfoVector = new FakeColumnVector(commitInfoType, 1, children);

        CommitInfo commitInfo = CommitInfo.fromColumnVector(commitInfoVector, 0);

        // timestamp resolved by name -> the real 1234L value, not the null child at Java ordinal 1.
        assertEquals(1234L, commitInfo.getTimestamp());
        assertEquals(Optional.of(Boolean.TRUE), commitInfo.getIsBlindAppend());
        // operationMetrics is absent from the Rust schema -> defaults to empty (not synthesized).
        assertTrue(commitInfo.getOperationMetrics().isEmpty());
    }

    // === minimal fakes (a null vector row yields null CommitInfo elsewhere; not needed here) ===

    private static final class FakeColumnVector implements ColumnVector {
        private final DataType type;
        private final int size;
        private final Long longValue;
        private final Boolean booleanValue;
        private final ColumnVector[] children;

        FakeColumnVector(DataType type, int size) {
            this(type, size, null, null, null);
        }

        FakeColumnVector(DataType type, int size, long longValue) {
            this(type, size, longValue, null, null);
        }

        FakeColumnVector(DataType type, int size, boolean booleanValue) {
            this(type, size, null, booleanValue, null);
        }

        FakeColumnVector(DataType type, int size, ColumnVector[] children) {
            this(type, size, null, null, children);
        }

        private FakeColumnVector(
                DataType type,
                int size,
                Long longValue,
                Boolean booleanValue,
                ColumnVector[] children) {
            this.type = type;
            this.size = size;
            this.longValue = longValue;
            this.booleanValue = booleanValue;
            this.children = children;
        }

        @Override public DataType getDataType() { return type; }
        @Override public int getSize() { return size; }
        // Struct row is non-null (has children); leaf values are null unless one was set.
        @Override public boolean isNullAt(int rowId) {
            return children == null && longValue == null && booleanValue == null;
        }
        @Override public long getLong(int rowId) {
            if (longValue == null) {
                throw new IllegalStateException("null long");
            }
            return longValue;
        }
        @Override public ColumnVector getChild(int ordinal) { return children[ordinal]; }
        @Override public boolean getBoolean(int r) {
            if (booleanValue == null) {
                throw new IllegalStateException("null boolean");
            }
            return booleanValue;
        }
        @Override public byte getByte(int r) { throw unsupported(); }
        @Override public short getShort(int r) { throw unsupported(); }
        @Override public int getInt(int r) { throw unsupported(); }
        @Override public float getFloat(int r) { throw unsupported(); }
        @Override public double getDouble(int r) { throw unsupported(); }
        @Override public byte[] getBinary(int r) { throw unsupported(); }
        @Override public String getString(int r) { throw unsupported(); }
        @Override public BigDecimal getDecimal(int r) { throw unsupported(); }
        @Override public MapValue getMap(int r) { throw unsupported(); }
        @Override public ArrayValue getArray(int r) { throw unsupported(); }
        @Override public void close() { }

        private static UnsupportedOperationException unsupported() {
            return new UnsupportedOperationException("not needed for this test");
        }
    }
}
