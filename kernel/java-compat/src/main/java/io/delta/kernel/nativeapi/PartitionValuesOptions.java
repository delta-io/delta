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

package io.delta.kernel.nativeapi;

/**
 * Selects what partition-value representation the kernel emits in scan metadata, for
 * {@link ScanBuilder#withPartitionValues(PartitionValuesOptions)}.
 *
 * <p>Maps to the kernel's {@code FfiPartitionValuesOptions}. {@link #STRING_MAP_ONLY}
 * is the kernel default.
 */
public enum PartitionValuesOptions {

    /** Emit only the raw {@code partitionValues} string map. The kernel default. */
    STRING_MAP_ONLY(0),

    /** Also emit the typed {@code partitionValues_parsed} struct. */
    WITH_STRUCT(1);

    private final int ffiCode;

    private PartitionValuesOptions(int ffiCode) {
        this.ffiCode = ffiCode;
    }

    /**
     * @return the {@code FfiPartitionValuesOptions} discriminant for this option.
     *     Declared explicitly rather than derived from {@link #ordinal()} so reordering
     *     or inserting a constant cannot silently change the value sent over FFI.
     */
    public int ffiCode() {
        return ffiCode;
    }
}
