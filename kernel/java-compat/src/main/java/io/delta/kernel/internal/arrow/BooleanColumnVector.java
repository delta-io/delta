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

package io.delta.kernel.internal.arrow;

import io.delta.kernel.data.ColumnVector;
import io.delta.kernel.types.BooleanType;
import io.delta.kernel.types.DataType;

/**
 * A simple {@link ColumnVector} backed by a {@code boolean[]} array.
 * Used as the selection vector in {@link io.delta.kernel.data.FilteredColumnarBatch}.
 *
 * <p><b>Lifecycle:</b> the backing array is shared by reference (not defensively
 * copied). {@link #close()} is a no-op because the vector holds no native memory;
 * callers are responsible for the array's lifetime. Null rows are not representable;
 * {@link #isNullAt(int)} always returns {@code false}.
 */
public class BooleanColumnVector implements ColumnVector {

    private final boolean[] values;

    public BooleanColumnVector(boolean[] values) {
        this.values = values;
    }

    @Override
    public DataType getDataType() {
        return BooleanType.BOOLEAN;
    }

    @Override
    public int getSize() {
        return values.length;
    }

    @Override
    public boolean isNullAt(int rowId) {
        return false;
    }

    @Override
    public boolean getBoolean(int rowId) {
        return values[rowId];
    }

    @Override
    public void close() {
        // No-op: backed by a Java array
    }
}
