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

package io.delta.kernel.internal.checksum;

import io.delta.kernel.internal.stats.FileSizeHistogram;
import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class CRCInfoTest {

    private static FileSizeHistogram histogram() {
        return FileSizeHistogram.fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram
                .createDefaultHistogram());
    }

    @Test
    void twoArgConstructorExposesScalarsAndNoHistogram() {
        CRCInfo crc = new CRCInfo(7L, 4096L);
        assertEquals(7L, crc.getNumFiles());
        assertEquals(4096L, crc.getTableSizeBytes());
        assertFalse(crc.getFileSizeHistogram().isPresent());
    }

    @Test
    void threeArgConstructorCarriesTheHistogram() {
        FileSizeHistogram expected = histogram();
        CRCInfo crc = new CRCInfo(3L, 512L, Optional.of(expected));
        assertEquals(3L, crc.getNumFiles());
        assertEquals(512L, crc.getTableSizeBytes());
        assertTrue(crc.getFileSizeHistogram().isPresent());
        assertSame(expected, crc.getFileSizeHistogram().get());
    }

    @Test
    void explicitEmptyHistogramIsEmpty() {
        assertFalse(new CRCInfo(1L, 1L, Optional.empty()).getFileSizeHistogram().isPresent());
    }

    @Test
    void nullHistogramOptionalIsNormalizedToEmpty() {
        assertFalse(new CRCInfo(1L, 1L, null).getFileSizeHistogram().isPresent());
    }
}
