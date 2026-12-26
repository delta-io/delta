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

import io.delta.kernel.types.StructType;

import java.math.BigDecimal;

/**
 * Drop-in interface for {@code io.delta.kernel.data.Row}.
 *
 * <p>Declared standalone (no {@code extends shaded...Row}) so the public FQCN is owned by this
 * wrapper layer; the method shape matches the kernel's {@code Row} exactly. Concrete
 * implementations are produced by FFI / engine code; consumers that need to bridge between
 * wrapper and shaded values use a dedicated adapter.
 */
public interface Row {

    /** @return schema of the record. */
    StructType getSchema();

    /** @return whether the column at {@code ordinal} is null. */
    boolean isNullAt(int ordinal);

    boolean getBoolean(int ordinal);

    byte getByte(int ordinal);

    short getShort(int ordinal);

    int getInt(int ordinal);

    long getLong(int ordinal);

    float getFloat(int ordinal);

    double getDouble(int ordinal);

    String getString(int ordinal);

    BigDecimal getDecimal(int ordinal);

    byte[] getBinary(int ordinal);

    Row getStruct(int ordinal);

    ArrayValue getArray(int ordinal);

    MapValue getMap(int ordinal);
}
