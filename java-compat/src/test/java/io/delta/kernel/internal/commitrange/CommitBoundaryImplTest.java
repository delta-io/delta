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

package io.delta.kernel.internal.commitrange;

import io.delta.kernel.CommitRangeBuilder;
import io.delta.kernel.Snapshot;

import io.delta.kernel.util.BackendParameterized;

import org.junit.jupiter.api.Test;

import java.lang.reflect.Proxy;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

@BackendParameterized
class CommitBoundaryImplTest {

    @Test
    void versionBoundaryStoresVersionLocally() {
        CommitRangeBuilder.CommitBoundary boundary =
            CommitRangeBuilder.CommitBoundary.atVersion(12L);

        assertTrue(boundary.isVersion());
        assertFalse(boundary.isTimestamp());
        assertEquals(12L, boundary.getVersion());
        assertEquals("CommitBoundary{version=12}", boundary.toString());
        assertThrows(IllegalStateException.class, boundary::getTimestamp);
        assertThrows(IllegalStateException.class, boundary::getLatestSnapshot);
    }

    @Test
    void versionBoundaryRejectsNegativeVersion() {
        IllegalArgumentException error = assertThrows(
            IllegalArgumentException.class,
            () -> CommitRangeBuilder.CommitBoundary.atVersion(-1L));

        assertEquals("Version must be >= 0, but got: -1", error.getMessage());
    }

    @Test
    void timestampBoundaryStoresTimestampAndSnapshotLocally() {
        Snapshot snapshot = snapshotProxy();
        CommitRangeBuilder.CommitBoundary boundary =
            CommitRangeBuilder.CommitBoundary.atTimestamp(1234L, snapshot);

        assertFalse(boundary.isVersion());
        assertTrue(boundary.isTimestamp());
        assertEquals(1234L, boundary.getTimestamp());
        assertSame(snapshot, boundary.getLatestSnapshot());
        assertEquals(
            "CommitBoundary{timestamp=1234, latestSnapshot=snapshot}",
            boundary.toString());
        assertThrows(IllegalStateException.class, boundary::getVersion);
    }

    @Test
    void timestampBoundaryRejectsNullSnapshot() {
        assertThrows(
            NullPointerException.class,
            () -> CommitRangeBuilder.CommitBoundary.atTimestamp(1234L, null));
    }

    private static Snapshot snapshotProxy() {
        return (Snapshot) Proxy.newProxyInstance(
            Snapshot.class.getClassLoader(),
            new Class<?>[] { Snapshot.class },
            (proxy, method, args) -> {
                if ("toString".equals(method.getName())) {
                    return "snapshot";
                }
                throw new AssertionError("Unexpected Snapshot method: " + method.getName());
            });
    }
}
