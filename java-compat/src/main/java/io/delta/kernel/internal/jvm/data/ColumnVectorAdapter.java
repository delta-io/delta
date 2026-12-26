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
import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;
import io.delta.kernel.types.DataType;
import io.delta.kernel.internal.jvm.types.DropinTypeWrappers;

import java.math.BigDecimal;

/**
 * Bridges between wrapper {@link ColumnVector} and shaded kernel {@code ColumnVector}.
 *
 * <p>Same wrap/unwrap shape as {@link RowAdapter} and {@link MapValueAdapter}. Required
 * by {@link MapValueAdapter} to bridge nested key / value vectors.
 */
public final class ColumnVectorAdapter {

    private ColumnVectorAdapter() {}

    /** Present a shaded kernel {@code ColumnVector} as a wrapper {@link ColumnVector}. */
    public static ColumnVector wrap(kerneljvm.io.delta.kernel.data.ColumnVector delegate) {
        return delegate == null ? null : new WrapperColumnVector(delegate);
    }

    /**
     * Present a wrapper {@link ColumnVector} as a shaded kernel {@code ColumnVector}. If
     * {@code wrapper} came from {@link #wrap}, returns the original delegate.
     */
    public static kerneljvm.io.delta.kernel.data.ColumnVector unwrap(
            ColumnVector wrapper) {
        if (wrapper == null) {
            return null;
        }
        if (wrapper instanceof WrapperColumnVector) {
            return ((WrapperColumnVector) wrapper).delegate;
        }
        return new ShadedColumnVector(wrapper);
    }

    private static final class WrapperColumnVector implements ColumnVector {
        private final kerneljvm.io.delta.kernel.data.ColumnVector delegate;

        WrapperColumnVector(kerneljvm.io.delta.kernel.data.ColumnVector delegate) {
            this.delegate = delegate;
        }

        @Override
        public DataType getDataType() {
            return DropinTypeWrappers.fromJavaKernelType(delegate.getDataType());
        }
        @Override public int getSize() { return delegate.getSize(); }
        @Override public void close() { delegate.close(); }
        @Override public boolean isNullAt(int rowId) { return delegate.isNullAt(rowId); }
        @Override public boolean getBoolean(int rowId) { return delegate.getBoolean(rowId); }
        @Override public byte getByte(int rowId) { return delegate.getByte(rowId); }
        @Override public short getShort(int rowId) { return delegate.getShort(rowId); }
        @Override public int getInt(int rowId) { return delegate.getInt(rowId); }
        @Override public long getLong(int rowId) { return delegate.getLong(rowId); }
        @Override public float getFloat(int rowId) { return delegate.getFloat(rowId); }
        @Override public double getDouble(int rowId) { return delegate.getDouble(rowId); }
        @Override public byte[] getBinary(int rowId) {
            return isNullAt(rowId) ? null : delegate.getBinary(rowId);
        }
        @Override public String getString(int rowId) {
            return isNullAt(rowId) ? null : delegate.getString(rowId);
        }
        @Override public BigDecimal getDecimal(int rowId) { return delegate.getDecimal(rowId); }

        @Override
        public MapValue getMap(int rowId) {
            return MapValueAdapter.wrap(delegate.getMap(rowId));
        }

        @Override
        public ArrayValue getArray(int rowId) {
            return ArrayValueAdapter.wrap(delegate.getArray(rowId));
        }

        @Override
        public ColumnVector getChild(int ordinal) {
            return ColumnVectorAdapter.wrap(delegate.getChild(ordinal));
        }
    }

    private static final class ShadedColumnVector
            implements kerneljvm.io.delta.kernel.data.ColumnVector {
        private final ColumnVector wrapper;

        ShadedColumnVector(ColumnVector wrapper) {
            this.wrapper = wrapper;
        }

        @Override
        public kerneljvm.io.delta.kernel.types.DataType getDataType() {
            DataType dt = wrapper.getDataType();
            return dt == null ? null : dt.toJavaKernelType();
        }

        @Override public int getSize() { return wrapper.getSize(); }
        @Override public void close() { wrapper.close(); }
        @Override public boolean isNullAt(int rowId) { return wrapper.isNullAt(rowId); }
        @Override public boolean getBoolean(int rowId) { return wrapper.getBoolean(rowId); }
        @Override public byte getByte(int rowId) { return wrapper.getByte(rowId); }
        @Override public short getShort(int rowId) { return wrapper.getShort(rowId); }
        @Override public int getInt(int rowId) { return wrapper.getInt(rowId); }
        @Override public long getLong(int rowId) { return wrapper.getLong(rowId); }
        @Override public float getFloat(int rowId) { return wrapper.getFloat(rowId); }
        @Override public double getDouble(int rowId) { return wrapper.getDouble(rowId); }
        @Override public byte[] getBinary(int rowId) {
            return isNullAt(rowId) ? null : wrapper.getBinary(rowId);
        }
        @Override public String getString(int rowId) {
            return isNullAt(rowId) ? null : wrapper.getString(rowId);
        }
        @Override public BigDecimal getDecimal(int rowId) { return wrapper.getDecimal(rowId); }

        @Override
        public kerneljvm.io.delta.kernel.data.MapValue getMap(int rowId) {
            return MapValueAdapter.unwrap(wrapper.getMap(rowId));
        }

        @Override
        public kerneljvm.io.delta.kernel.data.ArrayValue getArray(int rowId) {
            return ArrayValueAdapter.unwrap(wrapper.getArray(rowId));
        }

        @Override
        public kerneljvm.io.delta.kernel.data.ColumnVector getChild(int ordinal) {
            return ColumnVectorAdapter.unwrap(wrapper.getChild(ordinal));
        }
    }
}
