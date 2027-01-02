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

import java.util.Optional;

/**
 * Drop-in wrapper interface for {@code io.delta.kernel.metrics.SnapshotReport}.
 *
 * <p>Owns the public FQCN while delegating to the privately shaded kernel. Callers obtain an
 * instance from {@code SnapshotReportImpl.forSuccess(...)} and hand it straight into the
 * {@code ScanImpl} constructor; {@link #unwrap()} lets {@code ScanImpl} pass the underlying
 * report into the shaded kernel.
 */
public interface SnapshotReport {

    /** @return the resolved version of the snapshot this report describes, if available. */
    Optional<Long> getVersion();

    /** Exposes the shaded delegate for internal wrapper / FFI code. */
    kerneljvm.io.delta.kernel.metrics.SnapshotReport unwrap();
}
