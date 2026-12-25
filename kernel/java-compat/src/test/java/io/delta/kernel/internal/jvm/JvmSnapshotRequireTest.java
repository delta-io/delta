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

import io.delta.kernel.Operation;
import io.delta.kernel.ScanBuilder;
import io.delta.kernel.Snapshot;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.internal.actions.Metadata;
import io.delta.kernel.internal.actions.Protocol;
import io.delta.kernel.internal.snapshot.LogSegment;
import io.delta.kernel.transaction.UpdateTableTransactionBuilder;
import io.delta.kernel.types.StructType;

import org.junit.jupiter.api.Test;

import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import io.delta.kernel.util.BackendParameterized;

/**
 * {@link JvmSnapshot#require(Snapshot)} is the wrapper-snapshot equivalent of
 * {@link JvmEngineDelegateAccess#require(Engine)} -- the cross-backend safety net for SPI
 * call sites that need to reach the kerneljvm delegate. The happy path
 * (Jvm-snapshot in -> identity out) is exercised end-to-end by
 * {@code KernelBackendParityTest}; this test covers the failure modes that would be
 * silently broken by a refactor that narrows the {@code instanceof} check or strips the
 * actionable diagnostic message.
 */
@BackendParameterized
class JvmSnapshotRequireTest {

    @Test
    void require_rejectsNonJvmSnapshotWithActionableMessage() {
        Snapshot ffiLike = new NonJvmSnapshot();

        IllegalArgumentException ex = assertThrows(
            IllegalArgumentException.class,
            () -> JvmSnapshot.require(ffiLike));

        String msg = ex.getMessage();
        assertTrue(msg.contains("JVM kernel backend requires a JvmSnapshot"),
            "Message must state the backend precondition. Got: " + msg);
        assertTrue(msg.contains(ffiLike.getClass().getName()),
            "Message must name the offending class so operators can trace the mix. Got: "
                + msg);
        assertTrue(msg.contains("delta.kernel.engine=jvm"),
            "Message must hint at the system property for selecting the matching backend. "
                + "Got: " + msg);
    }

    @Test
    void require_rejectsNullSnapshotWithExplicitNullMarker() {
        IllegalArgumentException ex = assertThrows(
            IllegalArgumentException.class,
            () -> JvmSnapshot.require(null));

        assertTrue(ex.getMessage().contains("got: null"),
            "Null input must surface as an explicit 'got: null' rather than a generic "
                + "NullPointerException. Got: " + ex.getMessage());
    }

    /** Plain wrapper Snapshot that does NOT extend JvmSnapshot. */
    private static final class NonJvmSnapshot implements Snapshot {
        @Override public long getVersion() { throw new UnsupportedOperationException(); }
        @Override public StructType getSchema() { throw new UnsupportedOperationException(); }
        @Override public List<String> getPartitionColumnNames() {
            return Collections.emptyList();
        }
        @Override public Optional<String> getDomainMetadata(Engine e, String d) {
            return Optional.empty();
        }
        @Override public Optional<String> getDomainMetadata(String d) { return Optional.empty(); }
        @Override public Protocol getProtocol() { throw new UnsupportedOperationException(); }
        @Override public Metadata getMetadata() { throw new UnsupportedOperationException(); }
        @Override public Map<String, String> getTableProperties() {
            return Collections.emptyMap();
        }
        @Override public ScanBuilder getScanBuilder() {
            throw new UnsupportedOperationException();
        }
        @Override public String getPath() { throw new UnsupportedOperationException(); }
        @Override public String getLogPath() { throw new UnsupportedOperationException(); }
        @Override public String getDataPath() { throw new UnsupportedOperationException(); }
        @Override public long getTimestamp(Engine e) { throw new UnsupportedOperationException(); }
        @Override public LogSegment getLogSegment() {
            throw new UnsupportedOperationException();
        }
        @Override public UpdateTableTransactionBuilder buildUpdateTableTransaction(
                String engineInfo, Operation operation) {
            throw new UnsupportedOperationException();
        }
        @Override public void close() {}
    }
}
