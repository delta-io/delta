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

package io.delta.kernel.types;

/**
 * Enumeration of metadata columns recognized by Delta Kernel.
 *
 * <p>Metadata columns provide additional information about rows in a Delta table.
 */
public enum MetadataColumnSpec {
    ROW_INDEX("row_index", LongType.LONG, false),
    ROW_ID("row_id", LongType.LONG, false),
    ROW_COMMIT_VERSION("row_commit_version", LongType.LONG, false);

    /** The wire text value for this spec (e.g. {@code "row_index"}). */
    public final String textValue;

    /** The kernel data type of the metadata column. */
    public final DataType dataType;

    /** Whether the metadata column is nullable. */
    public final boolean nullable;

    MetadataColumnSpec(String textValue, DataType dataType, boolean nullable) {
        this.textValue = textValue;
        this.dataType = dataType;
        this.nullable = nullable;
    }

    /** @return the spec matching the given text value, ignoring case. */
    public static MetadataColumnSpec fromString(String text) {
        for (MetadataColumnSpec type : MetadataColumnSpec.values()) {
            if (type.textValue.equalsIgnoreCase(text)) {
                return type;
            }
        }
        throw new IllegalArgumentException("Unknown MetadataColumnType: " + text);
    }

    static MetadataColumnSpec fromJavaKernelType(
            kerneljvm.io.delta.kernel.types.MetadataColumnSpec javaKernelType) {
        if (javaKernelType == null) {
            return null;
        }
        switch (javaKernelType) {
            case ROW_INDEX:
                return ROW_INDEX;
            case ROW_ID:
                return ROW_ID;
            case ROW_COMMIT_VERSION:
                return ROW_COMMIT_VERSION;
            default:
                throw new IllegalStateException(
                    "Unhandled MetadataColumnSpec: " + javaKernelType);
        }
    }

    public kerneljvm.io.delta.kernel.types.MetadataColumnSpec toJavaKernelType() {
        switch (this) {
            case ROW_INDEX:
                return kerneljvm.io.delta.kernel.types.MetadataColumnSpec.ROW_INDEX;
            case ROW_ID:
                return kerneljvm.io.delta.kernel.types.MetadataColumnSpec.ROW_ID;
            case ROW_COMMIT_VERSION:
                return kerneljvm.io.delta.kernel.types.MetadataColumnSpec.ROW_COMMIT_VERSION;
            default:
                throw new IllegalStateException("Unhandled MetadataColumnSpec: " + name());
        }
    }

    @Override
    public String toString() {
        return textValue;
    }
}
