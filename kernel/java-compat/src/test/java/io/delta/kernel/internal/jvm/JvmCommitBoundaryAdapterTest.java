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

package io.delta.kernel.internal.jvm;

import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;

import io.delta.kernel.util.BackendParameterized;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@BackendParameterized
class JvmCommitBoundaryAdapterTest {

    @Test
    void convertsVersionBoundary() {
        kerneljvm.io.delta.kernel.CommitRangeBuilder.CommitBoundary converted =
            JvmCommitBoundaryAdapter.toKernel(
                CommitRangeBuilder.CommitBoundary.atVersion(7L));

        assertTrue(converted.isVersion());
        assertEquals(7L, converted.getVersion());
    }

    @Test
    void rejectsNullBoundary() {
        IllegalArgumentException error = assertThrows(
            IllegalArgumentException.class,
            () -> JvmCommitBoundaryAdapter.toKernel(null));
        assertTrue(error.getMessage().contains("non-null CommitBoundary"));
    }

    @Test
    void rejectsTimestampBoundaryWithNonJvmSnapshot() {
        CommitRangeBuilder.CommitBoundary boundary =
            CommitRangeBuilder.CommitBoundary.atTimestamp(1234L, snapshotProxy());

        IllegalArgumentException error = assertThrows(
            IllegalArgumentException.class,
            () -> JvmCommitBoundaryAdapter.toKernel(boundary));
        assertTrue(error.getMessage().contains("JVM kernel backend requires a JvmSnapshot"));
    }

    private static Snapshot snapshotProxy() {
        return (Snapshot) Proxy.newProxyInstance(
            Snapshot.class.getClassLoader(),
            new Class<?>[] { Snapshot.class },
            (proxy, method, args) -> {
                throw new AssertionError("Unexpected Snapshot method: " + method.getName());
            });
    }
}
