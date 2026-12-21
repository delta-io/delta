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

package io.delta.kernel.internal.jvm.data;

import io.delta.kernel.data.ArrayValue;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.data.Row;
import io.delta.kernel.types.StructType;

import java.math.BigDecimal;

/**
 * Bridges between wrapper {@link Row} and shaded kernel {@code Row}.
 *
 * <p>{@link #wrap} presents a shaded kernel {@code Row} as a wrapper {@link Row}. {@link #unwrap}
 * does the reverse for internal FFI glue or wrapper-layer code (e.g. action wrappers such as
 * {@code AddFile}) that must hand a wrapper row back into the shaded kernel. Nested values
 * returned through {@link Row#getStruct}, {@link Row#getArray}, {@link Row#getMap} are
 * re-wrapped / re-unwrapped as they cross the boundary so consumers only ever observe types
 * from the relevant side.
 *
 * <p>The same wrap/unwrap pattern is used by
 * {@link io.delta.kernel.internal.jvm.utils.CloseableIteratorAdapter} for iterators.
 */
public final class RowAdapter {

    private RowAdapter() {}

    /**
     * Present a shaded kernel {@code Row} as a wrapper {@link Row}. Nested struct / array / map
     * accessors re-wrap into wrapper types.
     */
    public static Row wrap(kerneljvm.io.delta.kernel.data.Row delegate) {
        return delegate == null ? null : new WrapperRow(delegate);
    }

    /**
     * Present a wrapper {@link Row} as a shaded kernel {@code Row}. Nested struct / array / map
     * accessors re-unwrap into shaded types.
     *
     * <p>If {@code wrapper} was originally produced by {@link #wrap}, this method returns the
     * original shaded delegate directly (avoiding a redundant proxy layer). Otherwise a
     * {@link ShadedRow} proxy is returned that forwards through the wrapper's {@link Row}
     * interface.
     */
    public static kerneljvm.io.delta.kernel.data.Row unwrap(Row wrapper) {
        if (wrapper == null) {
            return null;
        }
        if (wrapper instanceof WrapperRow) {
            return ((WrapperRow) wrapper).delegate;
        }
        return new ShadedRow(wrapper);
    }

    /** Wrapper-side view over a shaded kernel {@code Row}. */
    private static final class WrapperRow implements Row {
        private final kerneljvm.io.delta.kernel.data.Row delegate;

        WrapperRow(kerneljvm.io.delta.kernel.data.Row delegate) {
            this.delegate = delegate;
        }

        @Override public StructType getSchema() {
            return StructType.fromJavaKernelType(delegate.getSchema());
        }
        @Override public boolean isNullAt(int ordinal) { return delegate.isNullAt(ordinal); }
        @Override public boolean getBoolean(int ordinal) { return delegate.getBoolean(ordinal); }
        @Override public byte getByte(int ordinal) { return delegate.getByte(ordinal); }
        @Override public short getShort(int ordinal) { return delegate.getShort(ordinal); }
        @Override public int getInt(int ordinal) { return delegate.getInt(ordinal); }
        @Override public long getLong(int ordinal) { return delegate.getLong(ordinal); }
        @Override public float getFloat(int ordinal) { return delegate.getFloat(ordinal); }
        @Override public double getDouble(int ordinal) { return delegate.getDouble(ordinal); }
        @Override public String getString(int ordinal) { return delegate.getString(ordinal); }
        @Override public BigDecimal getDecimal(int ordinal) { return delegate.getDecimal(ordinal); }
        @Override public byte[] getBinary(int ordinal) { return delegate.getBinary(ordinal); }

        @Override
        public Row getStruct(int ordinal) {
            return RowAdapter.wrap(delegate.getStruct(ordinal));
        }

        @Override
        public ArrayValue getArray(int ordinal) {
            return ArrayValueAdapter.wrap(delegate.getArray(ordinal));
        }

        @Override
        public MapValue getMap(int ordinal) {
            return MapValueAdapter.wrap(delegate.getMap(ordinal));
        }
    }

    /** Shaded-side view over a wrapper {@link Row}. */
    private static final class ShadedRow implements kerneljvm.io.delta.kernel.data.Row {
        private final Row wrapper;

        ShadedRow(Row wrapper) {
            this.wrapper = wrapper;
        }

        @Override
        public kerneljvm.io.delta.kernel.types.StructType getSchema() {
            StructType schema = wrapper.getSchema();
            return schema == null ? null : schema.toJavaKernelType();
        }

        @Override public boolean isNullAt(int ordinal) { return wrapper.isNullAt(ordinal); }
        @Override public boolean getBoolean(int ordinal) { return wrapper.getBoolean(ordinal); }
        @Override public byte getByte(int ordinal) { return wrapper.getByte(ordinal); }
        @Override public short getShort(int ordinal) { return wrapper.getShort(ordinal); }
        @Override public int getInt(int ordinal) { return wrapper.getInt(ordinal); }
        @Override public long getLong(int ordinal) { return wrapper.getLong(ordinal); }
        @Override public float getFloat(int ordinal) { return wrapper.getFloat(ordinal); }
        @Override public double getDouble(int ordinal) { return wrapper.getDouble(ordinal); }
        @Override public String getString(int ordinal) { return wrapper.getString(ordinal); }
        @Override public BigDecimal getDecimal(int ordinal) { return wrapper.getDecimal(ordinal); }
        @Override public byte[] getBinary(int ordinal) { return wrapper.getBinary(ordinal); }

        @Override
        public kerneljvm.io.delta.kernel.data.Row getStruct(int ordinal) {
            return RowAdapter.unwrap(wrapper.getStruct(ordinal));
        }

        @Override
        public kerneljvm.io.delta.kernel.data.ArrayValue getArray(int ordinal) {
            return ArrayValueAdapter.unwrap(wrapper.getArray(ordinal));
        }

        @Override
        public kerneljvm.io.delta.kernel.data.MapValue getMap(int ordinal) {
            return MapValueAdapter.unwrap(wrapper.getMap(ordinal));
        }
    }
}
