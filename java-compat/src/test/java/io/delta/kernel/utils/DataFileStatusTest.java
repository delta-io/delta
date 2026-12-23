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

package io.delta.kernel.utils;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class DataFileStatusTest {

    @Test
    void constructorAndAccessors() {
        DataFileStatus status =
                new DataFileStatus("/path/to/file.parquet", 1024L, 500L, Optional.empty());
        assertEquals("/path/to/file.parquet", status.getPath());
        assertEquals(1024L, status.getSize());
        assertEquals(500L, status.getModificationTime());
        assertFalse(status.getStatistics().isPresent());
    }

    @Test
    void wrapRoundTripsThroughShaded() {
        DataFileStatus original =
                new DataFileStatus("/p/f.parquet", 99L, 1L, Optional.empty());
        DataFileStatus rewrapped =
            DataFileStatus.fromJavaKernel(original.toJavaKernel());
        assertNotNull(rewrapped);
        assertEquals(original.getPath(), rewrapped.getPath());
        assertEquals(original.getSize(), rewrapped.getSize());
        assertEquals(original.getModificationTime(), rewrapped.getModificationTime());
    }

    @Test
    void wrapAcceptsNull() {
        assertNull(DataFileStatus.fromJavaKernel(null));
    }
}
