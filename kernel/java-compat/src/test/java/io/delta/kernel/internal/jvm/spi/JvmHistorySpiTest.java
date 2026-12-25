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

package io.delta.kernel.internal.jvm.spi;

import io.delta.kernel.Snapshot;
import io.delta.kernel.SnapshotBuilder;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.exceptions.KernelException;

import org.junit.jupiter.api.Test;

import java.util.Collections;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;
import io.delta.kernel.util.TestResourceUtil;

/**
 * {@link JvmHistorySpi} translates kerneljvm exceptions into the java-compat types, so a
 * caller's {@code catch (io.delta.kernel.exceptions.KernelException)} matches on the JVM
 * backend as it does on JNR.
 */
@BackendParameterized
class JvmHistorySpiTest {

    private static final String TABLE_PATH =
        TestResourceUtil.getResourcePath(JvmHistorySpiTest.class, "/basic_append/delta");
    private static final String LOG_PATH = TABLE_PATH + "/_delta_log";

    @Test
    void getActiveCommitAtTimestamp_afterLatest_throwsCompatKernelException() {
        assertTranslated(Long.MAX_VALUE, "is after the latest available version");
    }

    @Test
    void getActiveCommitAtTimestamp_beforeEarliest_throwsCompatKernelException() {
        assertTranslated(0L, "is before the earliest available version");
    }

    private static void assertTranslated(long timestampMillis, String expectedMessagePart) {
        JvmHistorySpi history = new JvmHistorySpi();
        try (Engine engine = new JvmDefaultEngineSpi().createForPath(TABLE_PATH);
             SnapshotBuilder builder = new JvmTableManagerSpi().builder(engine, TABLE_PATH);
             Snapshot snapshot = builder.build()) {
            KernelException e = assertThrows(KernelException.class,
                () -> history.getActiveCommitAtTimestamp(
                    engine, snapshot, LOG_PATH, timestampMillis,
                    /* mustBeRecreatable = */ true,
                    /* canReturnLastCommit = */ false,
                    /* canReturnEarliestCommit = */ false,
                    Collections.emptyList()));
            // The base type exactly: kerneljvm's KernelException is its superclass.
            assertEquals(KernelException.class, e.getClass());
            assertTrue(e.getMessage().contains(expectedMessagePart), e.getMessage());
            assertEquals(kerneljvm.io.delta.kernel.exceptions.KernelException.class,
                e.getCause().getClass());
        }
    }
}
