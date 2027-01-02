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

package io.delta.kernel.internal.replay;

import io.delta.kernel.Scan;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.checksum.CRCInfo;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.lang.Lazy;
import io.delta.kernel.internal.snapshot.LogSegment;

import java.util.Objects;
import java.util.Optional;

/**
 * Drop-in wrapper for {@code io.delta.kernel.internal.replay.LogReplay}, kerneljvm-backed.
 *
 * <p>Callers construct one on the executor and hand it to the {@code ScanImpl}
 * constructor; the wrapper builds the shaded kernel's
 * {@code LogReplay} from the unwrapped arguments. The {@code engine} is unwrapped to a
 * {@code kerneljvm} engine via {@link Scan#unwrapToKerneljvmEngine(Engine)}, which requires the
 * JVM kernel backend -- an FFI-backed engine throws {@link IllegalArgumentException}.
 */
public final class LogReplay {

    private final kerneljvm.io.delta.kernel.internal.replay.LogReplay delegate;

    public LogReplay(
            Engine engine,
            Path dataPath,
            Lazy<LogSegment> lazyLogSegment,
            Lazy<Optional<CRCInfo>> lazyCrcInfo) {
        Objects.requireNonNull(lazyLogSegment, "lazyLogSegment");
        Objects.requireNonNull(lazyCrcInfo, "lazyCrcInfo");
        kerneljvm.io.delta.kernel.engine.Engine kerneljvmEngine =
                Scan.unwrapToKerneljvmEngine(engine);
        kerneljvm.io.delta.kernel.internal.lang.Lazy<
                        kerneljvm.io.delta.kernel.internal.snapshot.LogSegment>
                kerneljvmLazyLogSegment =
                        new kerneljvm.io.delta.kernel.internal.lang.Lazy<>(
                                () -> lazyLogSegment.get().unwrap());
        kerneljvm.io.delta.kernel.internal.lang.Lazy<
                        Optional<kerneljvm.io.delta.kernel.internal.checksum.CRCInfo>>
                kerneljvmLazyCrcInfo =
                        new kerneljvm.io.delta.kernel.internal.lang.Lazy<>(
                                () -> unwrapCrcInfo(lazyCrcInfo.get()));
        this.delegate =
                new kerneljvm.io.delta.kernel.internal.replay.LogReplay(
                        kerneljvmEngine,
                        Objects.requireNonNull(dataPath, "dataPath").toJavaKernel(),
                        kerneljvmLazyLogSegment,
                        kerneljvmLazyCrcInfo);
    }

    /** Exposes the shaded delegate for internal wrapper code (e.g. the {@code ScanImpl} ctor). */
    public kerneljvm.io.delta.kernel.internal.replay.LogReplay unwrap() {
        return delegate;
    }

    /**
     * The dropin {@code CRCInfo} is a scalar-only value type with no kerneljvm
     * delegate, so a present value cannot be converted. The reconstruction path always passes
     * {@code Optional.empty()} (CRC validation happens on the driver); a present value throws
     * rather than silently dropping CRC state.
     */
    static Optional<kerneljvm.io.delta.kernel.internal.checksum.CRCInfo> unwrapCrcInfo(
            Optional<CRCInfo> wrapped) {
        if (wrapped.isPresent()) {
            throw new UnsupportedOperationException(
                "Non-empty CRCInfo is not supported by the dropin LogReplay reconstruction "
                    + "path; the dropin CRCInfo has no kerneljvm delegate to unwrap.");
        }
        return Optional.empty();
    }
}
