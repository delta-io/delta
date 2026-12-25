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

package io.delta.kernel.data;

/**
 * Drop-in interface for {@code io.delta.kernel.data.MapValue}.
 *
 * <p>Declared standalone (no {@code extends shaded...MapValue}) so the public FQCN is owned by
 * this wrapper layer. Concrete implementations are produced by FFI / engine code; consumers that
 * need to bridge between wrapper and shaded values use a dedicated adapter.
 */
public interface MapValue {
    /** @return the number of elements in the map. */
    int getSize();

    /**
     * @return a {@link ColumnVector} containing the keys; one-to-one with {@link #getValues()} by
     *     index.
     */
    ColumnVector getKeys();

    /**
     * @return a {@link ColumnVector} containing the values; one-to-one with {@link #getKeys()} by
     *     index.
     */
    ColumnVector getValues();
}
