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

package io.delta.kernel.metrics;

import org.junit.jupiter.api.Test;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class FileSizeHistogramResultTest {

    private static final long KB = 1024L;
    private static final long MB = 1024L * KB;
    private static final long GB = 1024L * MB;

    private static kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram kernelDefault() {
        return kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram
            .createDefaultHistogram();
    }

    private static long sum(long[] values) {
        long total = 0L;
        for (long value : values) {
            total += value;
        }
        return total;
    }

    @Test
    void wrapNullReturnsNull() {
        assertNull(FileSizeHistogramResult.fromJavaKernel(null));
    }

    @Test
    void defaultHistogramHasNinetyFiveEmptyBins() {
        FileSizeHistogramResult bins = FileSizeHistogramResult.fromJavaKernel(kernelDefault());
        long[] boundaries = bins.getSortedBinBoundaries();
        assertEquals(95, boundaries.length);
        assertEquals(boundaries.length, bins.getFileCounts().length);
        assertEquals(boundaries.length, bins.getTotalBytes().length);
        assertEquals(0L, sum(bins.getFileCounts()));
    }

    @Test
    void wrapCapturesInsertedFileSizes() {
        kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram kernel = kernelDefault();
        kernel.insert(10L * MB);
        kernel.insert(10L * MB);

        FileSizeHistogramResult bins = FileSizeHistogramResult.fromJavaKernel(kernel);
        assertEquals(2L, sum(bins.getFileCounts()));
        assertEquals(20L * MB, sum(bins.getTotalBytes()));
    }

    @Test
    void wrapSnapshotsSoLaterKernelMutationIsNotObserved() {
        kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram kernel = kernelDefault();
        FileSizeHistogramResult bins = FileSizeHistogramResult.fromJavaKernel(kernel);

        kernel.insert(1L * MB);

        assertEquals(0L, sum(bins.getFileCounts()));
    }

    @Test
    void accessorsReturnDefensiveCopies() {
        FileSizeHistogramResult bins = FileSizeHistogramResult.fromJavaKernel(kernelDefault());
        long[] counts = bins.getFileCounts();
        assertNotSame(counts, bins.getFileCounts());
        counts[0] = 999L;
        assertEquals(0L, bins.getFileCounts()[0]);
    }

    @Test
    void fromArraysCopiesInputs() {
        long[] boundaries = { 0L, 1024L };
        long[] counts = { 1L, 2L };
        long[] bytes = { 100L, 200L };

        FileSizeHistogramResult bins =
            FileSizeHistogramResult.fromArrays(boundaries, counts, bytes);
        boundaries[0] = 10L;
        counts[0] = 10L;
        bytes[0] = 10L;

        assertArrayEquals(new long[] { 0L, 1024L }, bins.getSortedBinBoundaries());
        assertArrayEquals(new long[] { 1L, 2L }, bins.getFileCounts());
        assertArrayEquals(new long[] { 100L, 200L }, bins.getTotalBytes());
    }

    @Test
    void fromArraysRejectsDifferentLengths() {
        assertThrows(
            IllegalArgumentException.class,
            () -> FileSizeHistogramResult.fromArrays(
                new long[] { 0L, 1024L }, new long[] { 1L }, new long[] { 100L, 200L }));
    }

    @Test
    void equalityMatchesBinContents() {
        FileSizeHistogramResult a = FileSizeHistogramResult.fromJavaKernel(kernelDefault());
        FileSizeHistogramResult b = FileSizeHistogramResult.fromJavaKernel(kernelDefault());
        assertEquals(a, b);
        assertEquals(a.hashCode(), b.hashCode());

        kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram populated = kernelDefault();
        populated.insert(4L * KB);
        assertFalse(a.equals(FileSizeHistogramResult.fromJavaKernel(populated)));
    }

    /**
     * Pins the bin layout against V1's {@code FileSizeHistogramUtils.DEFAULT_BINS}, which uses the
     * same boundaries -- a kernel-sourced histogram is convertible without re-binning.
     */
    @Test
    void binBoundariesMatchV1Layout() {
        long[] b = FileSizeHistogramResult.fromJavaKernel(kernelDefault())
            .getSortedBinBoundaries();
        assertEquals(0L, b[0]);
        assertEquals(8L * KB, b[1]);
        assertEquals(4L * MB, b[10]);
        assertEquals(8L * MB, b[11]);
        assertEquals(256L * GB, b[b.length - 1]);
        for (int i = 1; i < b.length; i++) {
            assertTrue(b[i] > b[i - 1], "boundaries must increase at index " + i);
        }
    }
}
