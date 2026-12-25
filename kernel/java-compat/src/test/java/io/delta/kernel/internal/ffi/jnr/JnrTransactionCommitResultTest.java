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

package io.delta.kernel.internal.ffi.jnr;

import static org.junit.jupiter.api.Assertions.*;

import java.lang.reflect.Proxy;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

import org.junit.jupiter.api.Test;

import io.delta.unified_kernel.CommittedTransaction;
import io.delta.unified_kernel.Snapshot;
import io.delta.kernel.util.JnrOnly;

@JnrOnly
class JnrTransactionCommitResultTest {
    @Test
    void ownsDelegateAndReturnsIndependentSnapshots() {
        AtomicInteger firstCloses = new AtomicInteger();
        AtomicInteger secondCloses = new AtomicInteger();
        TestCommit committed = new TestCommit(Optional.of(snapshot(firstCloses, null, null)));
        var result = new JnrTransactionCommitResult(committed, null, null);
        assertEquals(0, committed.closes);
        assertEquals(0, committed.snapshotRequests);
        try (var first = result.getPostCommitSnapshot().orElseThrow()) {
            committed.snapshot = Optional.of(snapshot(secondCloses, null, null));
            try (var second = result.getPostCommitSnapshot().orElseThrow()) {
                assertNotSame(first, second);
                assertEquals(2, committed.snapshotRequests);
                result.close();
                result.close();
                assertEquals(0, firstCloses.get());
                assertEquals(0, secondCloses.get());
                assertEquals(1, committed.closes);
                assertEquals(42, result.getVersion());
                assertEquals(42, first.getVersion());
                assertEquals(42, second.getVersion());
                assertThrows(IllegalStateException.class, result::getPostCommitSnapshot);
                first.close();
                assertEquals(1, firstCloses.get());
                assertEquals(0, secondCloses.get());
                assertThrows(IllegalStateException.class, first::getVersion);
                assertEquals(42, second.getVersion());
            }
            assertEquals(1, secondCloses.get());
        }
        assertEquals(1, firstCloses.get());
    }

    @Test
    void closesUnusedDelegateWithoutRequestingSnapshot() {
        TestCommit committed = new TestCommit(Optional.empty());
        var result = new JnrTransactionCommitResult(committed, null, null);
        result.close();
        assertEquals(0, committed.snapshotRequests);
        assertEquals(1, committed.closes);
    }

    @Test
    void returnsMissingSnapshotFromDelegate() {
        TestCommit committed = new TestCommit(Optional.empty());
        try (var result = new JnrTransactionCommitResult(committed, null, null)) {
            assertTrue(result.getPostCommitSnapshot().isEmpty());
            assertTrue(result.getPostCommitSnapshot().isEmpty());
            assertEquals(2, committed.snapshotRequests);
        }
    }

    @Test
    void snapshotAcquisitionFailureComesFromAccessorAndCanBeRetried() {
        TestCommit committed = new TestCommit(Optional.empty());
        RuntimeException failure = new IllegalStateException("snapshot unavailable");
        committed.snapshotFailure = failure;
        try (var result = new JnrTransactionCommitResult(committed, null, null)) {
            assertEquals(0, committed.snapshotRequests);
            assertSame(failure,
                assertThrows(IllegalStateException.class, result::getPostCommitSnapshot));
            assertEquals(42, result.getVersion());
            assertEquals(0, committed.closes);
            committed.snapshotFailure = null;
            assertTrue(result.getPostCommitSnapshot().isEmpty());
            assertEquals(2, committed.snapshotRequests);
        }
        assertEquals(1, committed.closes);
    }

    @Test
    void snapshotAdaptationFailureComesFromAccessorAndClosesAcquiredSnapshot() {
        AtomicInteger snapshotCloses = new AtomicInteger();
        RuntimeException failure = new IllegalStateException("table root unavailable");
        Snapshot snapshot = snapshot(snapshotCloses, failure, null);
        TestCommit committed = new TestCommit(Optional.of(snapshot));
        try (var result = new JnrTransactionCommitResult(committed, null, null)) {
            assertEquals(0, snapshotCloses.get());
            assertSame(failure,
                assertThrows(IllegalStateException.class, result::getPostCommitSnapshot));
            assertEquals(42, result.getVersion());
            assertEquals(1, snapshotCloses.get());
            assertEquals(0, committed.closes);
        }
        assertEquals(1, snapshotCloses.get());
        assertEquals(1, committed.closes);
    }

    @Test
    void delegateCloseFailureDoesNotCloseReturnedSnapshot() {
        AtomicInteger snapshotCloses = new AtomicInteger();
        RuntimeException snapshotFailure = new IllegalStateException("snapshot close failed");
        RuntimeException commitFailure = new IllegalStateException("commit close failed");
        TestCommit committed = new TestCommit(
            Optional.of(snapshot(snapshotCloses, null, snapshotFailure)));
        committed.closeFailure = commitFailure;
        var result = new JnrTransactionCommitResult(committed, null, null);
        var snapshot = result.getPostCommitSnapshot().orElseThrow();
        assertSame(commitFailure, assertThrows(IllegalStateException.class, result::close));
        result.close();
        assertEquals(0, snapshotCloses.get());
        assertEquals(1, committed.closes);
        assertEquals(42, result.getVersion());
        assertSame(snapshotFailure, assertThrows(IllegalStateException.class, snapshot::close));
        assertEquals(1, snapshotCloses.get());
    }

    private static Snapshot snapshot(AtomicInteger closes,
            RuntimeException tableRootFailure, RuntimeException closeFailure) {
        AtomicBoolean closed = new AtomicBoolean();
        return (Snapshot) Proxy.newProxyInstance(
            Snapshot.class.getClassLoader(), new Class<?>[] {Snapshot.class},
            (proxy, method, args) -> {
                switch (method.getName()) {
                    case "version":
                        if (closed.get()) throw new IllegalStateException("Snapshot is closed");
                        return 42L;
                    case "tableRoot":
                        if (closed.get()) throw new IllegalStateException("Snapshot is closed");
                        if (tableRootFailure != null) throw tableRootFailure;
                        return "file:///table";
                    case "close":
                        if (!closed.compareAndSet(false, true)) return null;
                        closes.incrementAndGet();
                        if (closeFailure != null) throw closeFailure;
                        return null;
                    default:
                        throw new AssertionError("Unexpected call: " + method.getName());
                }
            });
    }

    private static final class TestCommit implements CommittedTransaction {
        private Optional<Snapshot> snapshot;
        private int closes;
        private int snapshotRequests;
        private RuntimeException snapshotFailure;
        private RuntimeException closeFailure;

        private TestCommit(Optional<Snapshot> snapshot) {
            this.snapshot = snapshot;
        }

        @Override
        public long version() {
            if (closes != 0) throw new IllegalStateException("Commit result is closed");
            return 42;
        }

        @Override
        public Optional<Snapshot> getPostCommitSnapshot() {
            snapshotRequests++;
            if (snapshotFailure != null) throw snapshotFailure;
            return snapshot;
        }

        @Override
        public void close() {
            closes++;
            if (closeFailure != null) throw closeFailure;
        }
    }
}
