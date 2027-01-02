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

import io.delta.kernel.data.Row;
import io.delta.kernel.engine.Engine;
import io.delta.kernel.utils.CloseableIterable;
import io.delta.kernel.utils.DataFileStatus;

import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;

import static org.junit.jupiter.api.Assertions.assertThrows;
import io.delta.kernel.util.BackendParameterized;

/**
 * Verifies the {@link Transaction} interface's domain-metadata default methods. A backend that does
 * not override them (e.g. the FFI/JNR backend, which has no domain-metadata write primitive) must
 * fail loudly with {@link UnsupportedOperationException} rather than silently dropping the action.
 */
@BackendParameterized
class TransactionDomainMetadataDefaultTest {

    @Test
    void withDomainMetadataAdded_defaultThrowsUnsupported() {
        Transaction txn = new DefaultsOnlyTransaction();
        assertThrows(UnsupportedOperationException.class,
            () -> txn.withDomainMetadataAdded("d", "c"));
    }

    @Test
    void withDomainMetadataRemoved_defaultThrowsUnsupported() {
        Transaction txn = new DefaultsOnlyTransaction();
        assertThrows(UnsupportedOperationException.class,
            () -> txn.withDomainMetadataRemoved("d"));
    }

    @Test
    void withRowTrackingHighWaterMark_defaultThrowsUnsupported() {
        Transaction txn = new DefaultsOnlyTransaction();
        assertThrows(UnsupportedOperationException.class,
            () -> txn.withRowTrackingHighWaterMark(7));
    }

    /**
     * Minimal {@link Transaction} that overrides only the abstract methods, leaving the
     * domain-metadata pair on their interface defaults. The abstract overrides are never invoked by
     * these tests.
     */
    private static final class DefaultsOnlyTransaction implements Transaction {
        @Override public void setDataChange(boolean dataChange) {
            throw new AssertionError("setDataChange should not be called");
        }

        @Override public void addFiles(
                Engine engine, List<DataFileStatus> files,
                List<Map<String, String>> partitionValuesPerFile) {
            throw new AssertionError("addFiles should not be called");
        }

        @Override public Row getTransactionState(Engine engine) {
            throw new AssertionError("getTransactionState should not be called");
        }

        @Override public TransactionCommitResult commit(
                Engine engine, CloseableIterable<Row> dataActions) {
            throw new AssertionError("commit should not be called");
        }

        @Override public long commit(Engine engine) {
            throw new AssertionError("commit should not be called");
        }

        @Override public void close() {}
    }
}
