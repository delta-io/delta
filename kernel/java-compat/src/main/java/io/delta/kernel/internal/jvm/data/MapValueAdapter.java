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

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.data.MapValue;

/**
 * Bridges between wrapper {@link MapValue} and shaded kernel {@code MapValue}.
 *
 * <p>Same wrap/unwrap shape as {@link RowAdapter}: {@link #wrap} presents a shaded
 * instance as the wrapper interface, {@link #unwrap} goes the other way.
 */
public final class MapValueAdapter {

    private MapValueAdapter() {}

    /** Present a shaded kernel {@code MapValue} as a wrapper {@link MapValue}. */
    public static MapValue wrap(kerneljvm.io.delta.kernel.data.MapValue delegate) {
        return delegate == null ? null : new WrapperMapValue(delegate);
    }

    /**
     * Present a wrapper {@link MapValue} as a shaded kernel {@code MapValue}. If
     * {@code wrapper} came from {@link #wrap}, returns the original delegate.
     */
    public static kerneljvm.io.delta.kernel.data.MapValue unwrap(MapValue wrapper) {
        if (wrapper == null) {
            return null;
        }
        if (wrapper instanceof WrapperMapValue) {
            return ((WrapperMapValue) wrapper).delegate;
        }
        return new ShadedMapValue(wrapper);
    }

    private static final class WrapperMapValue implements MapValue {
        private final kerneljvm.io.delta.kernel.data.MapValue delegate;

        WrapperMapValue(kerneljvm.io.delta.kernel.data.MapValue delegate) {
            this.delegate = delegate;
        }

        @Override public int getSize() { return delegate.getSize(); }

        @Override
        public ColumnVector getKeys() {
            return ColumnVectorAdapter.wrap(delegate.getKeys());
        }

        @Override
        public ColumnVector getValues() {
            return ColumnVectorAdapter.wrap(delegate.getValues());
        }
    }

    private static final class ShadedMapValue
            implements kerneljvm.io.delta.kernel.data.MapValue {
        private final MapValue wrapper;

        ShadedMapValue(MapValue wrapper) {
            this.wrapper = wrapper;
        }

        @Override public int getSize() { return wrapper.getSize(); }

        @Override
        public kerneljvm.io.delta.kernel.data.ColumnVector getKeys() {
            return ColumnVectorAdapter.unwrap(wrapper.getKeys());
        }

        @Override
        public kerneljvm.io.delta.kernel.data.ColumnVector getValues() {
            return ColumnVectorAdapter.unwrap(wrapper.getValues());
        }
    }
}
