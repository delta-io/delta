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

/**
 * Bridges between wrapper {@link ArrayValue} and shaded kernel
 * {@code kerneljvm.io.delta.kernel.data.ArrayValue}.
 *
 * <p>Same wrap/unwrap shape as {@link MapValueAdapter} and {@link ColumnVectorAdapter}:
 * {@link #wrap} presents a shaded instance as the wrapper interface, {@link #unwrap} goes
 * the other way. Both are full delegations -- {@link #getElements()} routes through
 * {@link ColumnVectorAdapter} so the nested column vector is also bridged.
 *
 * <p>Used by {@link RowAdapter} to round-trip array-typed row cells in both directions
 * (wrapper {@code Row} -&gt; shaded {@code Row} and vice-versa); without this, callers
 * that read or write array columns through the wrapper layer hit a
 * {@link UnsupportedOperationException}.
 */
public final class ArrayValueAdapter {

    private ArrayValueAdapter() {}

    /** Present a shaded kernel {@code ArrayValue} as a wrapper {@link ArrayValue}. */
    public static ArrayValue wrap(kerneljvm.io.delta.kernel.data.ArrayValue delegate) {
        return delegate == null ? null : new WrapperArrayValue(delegate);
    }

    /**
     * Present a wrapper {@link ArrayValue} as a shaded kernel {@code ArrayValue}. If
     * {@code wrapper} came from {@link #wrap}, returns the original delegate.
     */
    public static kerneljvm.io.delta.kernel.data.ArrayValue unwrap(ArrayValue wrapper) {
        if (wrapper == null) {
            return null;
        }
        if (wrapper instanceof WrapperArrayValue) {
            return ((WrapperArrayValue) wrapper).delegate;
        }
        return new ShadedArrayValue(wrapper);
    }

    private static final class WrapperArrayValue implements ArrayValue {
        private final kerneljvm.io.delta.kernel.data.ArrayValue delegate;

        WrapperArrayValue(kerneljvm.io.delta.kernel.data.ArrayValue delegate) {
            this.delegate = delegate;
        }

        @Override public int getSize() { return delegate.getSize(); }

        @Override
        public ColumnVector getElements() {
            return ColumnVectorAdapter.wrap(delegate.getElements());
        }
    }

    private static final class ShadedArrayValue
            implements kerneljvm.io.delta.kernel.data.ArrayValue {
        private final ArrayValue wrapper;

        ShadedArrayValue(ArrayValue wrapper) {
            this.wrapper = wrapper;
        }

        @Override public int getSize() { return wrapper.getSize(); }

        @Override
        public kerneljvm.io.delta.kernel.data.ColumnVector getElements() {
            return ColumnVectorAdapter.unwrap(wrapper.getElements());
        }
    }
}
