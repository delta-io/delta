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

package io.delta.kernel.internal.util;

import io.delta.kernel.exceptions.InvalidConfigurationValueException;
import io.delta.kernel.types.StructField;
import java.util.Arrays;
import java.util.Map;

/**
 * Column-mapping helpers ported from {@code io.delta.kernel.internal.util.ColumnMapping}.
 *
 * <p>The nested {@link ColumnMappingMode} enum and the physical-name helpers are standalone; the
 * schema-conversion helpers ({@code convertToPhysicalSchema}, etc.) still delegate to the shaded
 * kernel. This layer exposes the surface callers need to read the column-mapping mode and physical
 * names out of a table's configuration / field metadata:
 *
 * <ul>
 *   <li>The nested {@link ColumnMappingMode} enum.
 *   <li>{@link #getColumnMappingMode(Map)} for reading the mode out of a table's configuration.
 *   <li>{@code getPhysicalName}/{@code hasPhysicalName} and the physical-name/mode key constants.
 * </ul>
 *
 * <p>The kernel's schema conversion helpers ({@code convertToPhysicalSchema}, etc.) require
 * additional wrapper types ({@code StructType}, {@code StructField}) and are not wrapped here.
 */
public final class ColumnMapping {

    /** Table property key for the column mapping mode ({@code "delta.columnMapping.mode"}). */
    public static final String COLUMN_MAPPING_MODE_KEY =
            kerneljvm.io.delta.kernel.internal.util.ColumnMapping.COLUMN_MAPPING_MODE_KEY;

    public static final String COLUMN_MAPPING_PHYSICAL_NAME_KEY =
            "delta.columnMapping.physicalName";

    private ColumnMapping() {}

    /** Returns the physical name for a given {@link StructField} */
    public static String getPhysicalName(StructField field) {
        if (hasPhysicalName(field)) {
            return field.getMetadata().getString(COLUMN_MAPPING_PHYSICAL_NAME_KEY);
        } else {
            return field.getName();
        }
    }

    static boolean hasPhysicalName(StructField field) {
        return field.getMetadata().contains(COLUMN_MAPPING_PHYSICAL_NAME_KEY);
    }

    public enum ColumnMappingMode {
        NONE("none"),
        ID("id"),
        NAME("name");

        public final String value;

        ColumnMappingMode(String value) {
            this.value = value;
        }

        public static ColumnMappingMode fromTableConfig(String modeString) {
            for (ColumnMappingMode mode : ColumnMappingMode.values()) {
                if (mode.value.equalsIgnoreCase(modeString)) {
                    return mode;
                }
            }
            throw new InvalidConfigurationValueException(
                    COLUMN_MAPPING_MODE_KEY,
                    modeString,
                    String.format(
                            "Needs to be one of: %s.",
                            Arrays.toString(ColumnMappingMode.values())));
        }

        /** Map a shaded kernel mode to the matching standalone mode. */
        static ColumnMappingMode fromKernel(
                kerneljvm.io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode
                        kernelMode) {
            if (kernelMode == null) {
                return null;
            }
            switch (kernelMode) {
                case NONE:
                    return NONE;
                case ID:
                    return ID;
                case NAME:
                    return NAME;
                default:
                    throw new IllegalStateException("Unhandled kernel mode: " + kernelMode);
            }
        }

        /** Convert this mode to its shaded kernel counterpart -- internal FFI use only. */
        public kerneljvm.io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode unwrap() {
            switch (this) {
                case NONE:
                    return kerneljvm.io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode
                            .NONE;
                case ID:
                    return kerneljvm.io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode
                            .ID;
                case NAME:
                    return kerneljvm.io.delta.kernel.internal.util.ColumnMapping.ColumnMappingMode
                            .NAME;
                default:
                    throw new IllegalStateException("Unhandled mode: " + this);
            }
        }

        @Override
        public String toString() {
            return this.value;
        }
    }

    /**
     * @return the column mapping mode configured on the given table configuration, or
     *     {@link ColumnMappingMode#NONE} when the key is absent or set to {@code "none"}.
     */
    public static ColumnMappingMode getColumnMappingMode(Map<String, String> configuration) {
        return ColumnMappingMode.fromKernel(
                kerneljvm.io.delta.kernel.internal.util.ColumnMapping.getColumnMappingMode(
                        configuration));
    }
}
