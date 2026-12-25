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

import java.io.Serializable;
import java.util.Arrays;
import java.util.Objects;

/**
 * Drop-in wrapper for {@code io.delta.kernel.metrics.FileSizeHistogramResult}.
 *
 * <p>Backend-agnostic value type holding three parallel {@code long[]} arrays (bin boundaries,
 * per-bin file counts, per-bin total bytes). Contains no backend-specific logic, so a single
 * implementation is reusable across any backend.
 *
 * <p>Deliberately mirrors OSS Kernel's {@code FileSizeHistogramResult} -- the captured, read-only
 * bin contents -- rather than {@code FileSizeHistogram}: this type is immutable and exposes none of
 * the histogram's mutators ({@code insert}, {@code remove}), arithmetic ({@code plus},
 * {@code minus}), or encoders ({@code toRow}, {@code FULL_SCHEMA}), matching the Kernel API
 * counterpart.
 */
public final class FileSizeHistogramResult implements Serializable {
    private static final long serialVersionUID = 1L;

    private final long[] sortedBinBoundaries;
    private final long[] fileCounts;
    private final long[] totalBytes;

    private FileSizeHistogramResult(
            long[] sortedBinBoundaries, long[] fileCounts, long[] totalBytes) {
        this.sortedBinBoundaries = Objects.requireNonNull(
                sortedBinBoundaries, "sortedBinBoundaries");
        this.fileCounts = Objects.requireNonNull(fileCounts, "fileCounts");
        this.totalBytes = Objects.requireNonNull(totalBytes, "totalBytes");
    }

    /**
     * Creates an immutable histogram result from the three parallel bin arrays.
     *
     * <p>The arrays are copied so a caller cannot alter this result after construction.
     */
    public static FileSizeHistogramResult fromArrays(
            long[] sortedBinBoundaries, long[] fileCounts, long[] totalBytes) {
        Objects.requireNonNull(sortedBinBoundaries, "sortedBinBoundaries");
        Objects.requireNonNull(fileCounts, "fileCounts");
        Objects.requireNonNull(totalBytes, "totalBytes");
        if (fileCounts.length != sortedBinBoundaries.length
                || totalBytes.length != sortedBinBoundaries.length) {
            throw new IllegalArgumentException(
                    "file-size histogram arrays must have equal lengths");
        }
        return new FileSizeHistogramResult(
                Arrays.copyOf(sortedBinBoundaries, sortedBinBoundaries.length),
                Arrays.copyOf(fileCounts, fileCounts.length),
                Arrays.copyOf(totalBytes, totalBytes.length));
    }

    /** Copies the bins from a Kernel histogram, preserving byte units. */
    public static FileSizeHistogramResult fromKernel(
            io.delta.unified_kernel.Snapshot.FileSizeHistogram value) {
        return fromArrays(value.sortedBinBoundariesArray(), value.fileCountsArray(),
            value.totalBytesArray());
    }

    /** Copies these bins into a Kernel histogram. */
    public io.delta.unified_kernel.Snapshot.FileSizeHistogram toKernel() {
        return io.delta.unified_kernel.Snapshot.FileSizeHistogram.fromArrays(
            sortedBinBoundaries, fileCounts, totalBytes);
    }

    /**
     * Capture the bins of a shaded kernel {@code FileSizeHistogram}, copying them out so no
     * {@code kerneljvm.*} type escapes and later mutation of the kernel histogram is not observed.
     */
    public static FileSizeHistogramResult fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram delegate) {
        if (delegate == null) {
            return null;
        }
        kerneljvm.io.delta.kernel.metrics.FileSizeHistogramResult result =
                delegate.captureFileSizeHistogramResult();
        long[] boundaries = result.getSortedBinBoundaries();
        long[] counts = result.getFileCounts();
        long[] bytes = result.getTotalBytes();
        return new FileSizeHistogramResult(
                Arrays.copyOf(boundaries, boundaries.length),
                Arrays.copyOf(counts, counts.length),
                Arrays.copyOf(bytes, bytes.length));
    }

    /** @return the sorted lower bounds of each bin, in bytes. */
    public long[] getSortedBinBoundaries() {
        return Arrays.copyOf(sortedBinBoundaries, sortedBinBoundaries.length);
    }

    /** @return the number of files in each bin, parallel to {@link #getSortedBinBoundaries()}. */
    public long[] getFileCounts() {
        return Arrays.copyOf(fileCounts, fileCounts.length);
    }

    /** @return the total bytes in each bin, parallel to {@link #getSortedBinBoundaries()}. */
    public long[] getTotalBytes() {
        return Arrays.copyOf(totalBytes, totalBytes.length);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FileSizeHistogramResult)) {
            return false;
        }
        FileSizeHistogramResult that = (FileSizeHistogramResult) o;
        return Arrays.equals(sortedBinBoundaries, that.sortedBinBoundaries)
                && Arrays.equals(fileCounts, that.fileCounts)
                && Arrays.equals(totalBytes, that.totalBytes);
    }

    @Override
    public int hashCode() {
        return Arrays.hashCode(totalBytes);
    }

    @Override
    public String toString() {
        return "FileSizeHistogramResult{bins=" + sortedBinBoundaries.length + "}";
    }
}
