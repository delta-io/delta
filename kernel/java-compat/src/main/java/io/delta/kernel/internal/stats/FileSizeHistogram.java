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

package io.delta.kernel.internal.stats;

import io.delta.kernel.metrics.FileSizeHistogramResult;

import java.io.Serializable;
import java.util.Objects;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.stats.FileSizeHistogram}.
 *
 * <p>A file-size histogram whose bins are read through {@link #captureFileSizeHistogramResult()},
 * which returns an immutable {@link FileSizeHistogramResult}. Exposes only the read path; the
 * histogram's mutators and encoders are not surfaced.
 */
public final class FileSizeHistogram implements Serializable {
    private static final long serialVersionUID = 1L;

    private final FileSizeHistogramResult result;

    private FileSizeHistogram(FileSizeHistogramResult result) {
        this.result = Objects.requireNonNull(result, "result");
    }

    /**
     * Wrap an already-captured {@link FileSizeHistogramResult}. Returns {@code null} when
     * {@code result} is {@code null} so callers can propagate an absent histogram through an
     * {@code Optional.map}.
     */
    public static FileSizeHistogram fromResult(FileSizeHistogramResult result) {
        return result == null ? null : new FileSizeHistogram(result);
    }

    /**
     * Capture the bins of a shaded kernel {@code FileSizeHistogram}, copying them out so no
     * {@code kerneljvm.*} type escapes and later mutation of the kernel histogram is not observed.
     * Returns {@code null} when {@code delegate} is {@code null}.
     */
    public static FileSizeHistogram fromJavaKernel(
            kerneljvm.io.delta.kernel.internal.stats.FileSizeHistogram delegate) {
        return fromResult(FileSizeHistogramResult.fromJavaKernel(delegate));
    }

    /** @return an immutable snapshot of this histogram's bins. */
    public FileSizeHistogramResult captureFileSizeHistogramResult() {
        return result;
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) {
            return true;
        }
        if (!(o instanceof FileSizeHistogram)) {
            return false;
        }
        return result.equals(((FileSizeHistogram) o).result);
    }

    @Override
    public int hashCode() {
        return result.hashCode();
    }

    @Override
    public String toString() {
        return "FileSizeHistogram{" + result + "}";
    }
}
