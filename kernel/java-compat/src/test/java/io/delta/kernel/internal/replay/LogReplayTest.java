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

import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.checksum.CRCInfo;
import io.delta.kernel.internal.fs.Path;
import io.delta.kernel.internal.lang.Lazy;
import io.delta.kernel.internal.snapshot.LogSegment;

import org.junit.jupiter.api.Test;

import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

@BackendParameterized
public class LogReplayTest {

    /**
     * The dropin {@link LogReplay} unwraps the engine to a {@code kerneljvm} engine, which
     * requires the JVM kernel backend. The unwrap fails loudly with a message pinning the
     * missing-glue path, so a regression that swallows the error into a bare exception is caught.
     * The exception type depends on the pipeline: in the source-only dropin test pipeline the
     * backend glue is absent from the classpath and the reflective unwrap fails with
     * {@link IllegalStateException}; with the full backend classpath the glue is present and
     * {@code JvmEngineDelegateAccess.require(null)} rejects the null engine with the documented
     * {@link IllegalArgumentException}. Accept either so the test passes under both.
     */
    @Test
    void constructorFailsWhenEngineCannotBeResolved() {
        Path dataPath = new Path("/tmp/tbl");
        Lazy<LogSegment> lazyLogSegment = new Lazy<>(() -> null);
        Lazy<Optional<CRCInfo>> lazyCrcInfo = new Lazy<>(Optional::empty);

        RuntimeException ex = assertThrows(RuntimeException.class,
            () -> new LogReplay((Engine) null, dataPath, lazyLogSegment, lazyCrcInfo));
        assertTrue(ex instanceof IllegalStateException || ex instanceof IllegalArgumentException,
            "expected IllegalStateException (wrapper-only) or IllegalArgumentException "
                + "(full classpath), got: " + ex.getClass().getName());
        assertTrue(ex.getMessage().contains("JVM kernel backend"), ex.getMessage());
    }

    /** The lazies are null-checked before engine resolution. */
    @Test
    void constructorNullChecksLaziesBeforeEngine() {
        Path dataPath = new Path("/tmp/tbl");
        assertThrows(NullPointerException.class,
            () -> new LogReplay((Engine) null, dataPath, null, new Lazy<>(Optional::empty)));
    }

    /** A present CRCInfo cannot be unwrapped to kerneljvm and must fail loudly, not silently. */
    @Test
    void unwrapCrcInfoRejectsPresentValue() {
        UnsupportedOperationException ex = assertThrows(UnsupportedOperationException.class,
            () -> LogReplay.unwrapCrcInfo(Optional.of(new CRCInfo(1L, 128L))));
        assertTrue(ex.getMessage().contains("Non-empty CRCInfo"), ex.getMessage());
    }

    /** The empty case is what callers always pass; it must pass through unchanged. */
    @Test
    void unwrapCrcInfoPassesThroughEmpty() {
        assertEquals(Optional.empty(), LogReplay.unwrapCrcInfo(Optional.empty()));
    }
}
