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

package io.delta.kernel;

import java.util.Objects;
import java.util.OptionalLong;

/**
 * Publication information attached to a snapshot hint.
 *
 * <p>Inference is an input policy, not an observed publication state. Snapshot-to-hint export
 * always supplies an explicit state: no published commits, or published through a version.
 * Retained staged paths can survive publication, so paths alone cannot reconstruct that state.
 */
public final class PublicationWatermark {
    /** The three publication policies supported by Kernel snapshot hints. */
    public enum Kind {
        /** Infer publication from retained log paths when building the snapshot. */
        INFER_FROM_LOG_PATHS,
        /** Explicitly record that no published commits were observed. */
        NO_PUBLISHED_COMMITS,
        /** Explicitly record the highest observed published commit version. */
        PUBLISHED_THROUGH
    }

    private static final PublicationWatermark INFERRED =
        new PublicationWatermark(io.delta.unified_kernel.PublicationWatermark.inferFromLogPaths());
    private static final PublicationWatermark NONE =
        new PublicationWatermark(io.delta.unified_kernel.PublicationWatermark.noPublishedCommits());

    private final io.delta.unified_kernel.PublicationWatermark value;

    private PublicationWatermark(io.delta.unified_kernel.PublicationWatermark value) {
        this.value = Objects.requireNonNull(value, "value");
    }

    /** Wraps the immutable publication state. */
    public static PublicationWatermark fromKernel(
        io.delta.unified_kernel.PublicationWatermark value) {
        switch (value.getKind()) {
            case INFER_FROM_LOG_PATHS: return INFERRED;
            case NO_PUBLISHED_COMMITS: return NONE;
            default: return new PublicationWatermark(value);
        }
    }

    /** Returns the underlying immutable publication state. */
    public io.delta.unified_kernel.PublicationWatermark toKernel() { return value; }

    /** Infer publication from the hint's retained paths during snapshot construction. */
    public static PublicationWatermark inferFromLogPaths() { return INFERRED; }

    /** Explicitly record that no published commits were observed. */
    public static PublicationWatermark noPublishedCommits() { return NONE; }

    /**
     * Record the highest observed published commit version.
     *
     * @throws IllegalArgumentException if {@code version} is negative
     */
    public static PublicationWatermark publishedThrough(long version) {
        return fromKernel(io.delta.unified_kernel.PublicationWatermark.publishedThrough(version));
    }

    /** @return the publication policy, including the distinction between inference and none */
    public Kind getKind() { return Kind.valueOf(value.getKind().name()); }

    /** @return a version only for {@link Kind#PUBLISHED_THROUGH} */
    public OptionalLong getVersion() { return value.getVersion(); }

    @Override
    public boolean equals(Object other) {
        if (!(other instanceof PublicationWatermark)) {
            return false;
        }
        PublicationWatermark that = (PublicationWatermark) other;
        return value.equals(that.value);
    }

    @Override
    public int hashCode() { return value.hashCode(); }

    @Override
    public String toString() {
        return value.toString();
    }
}
