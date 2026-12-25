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

import io.delta.kernel.util.BackendParameterized;

import static org.junit.jupiter.api.Assertions.assertThrows;

@BackendParameterized
class TransactionColumnDefaultDefaultTest {

    @Test
    void getTopLevelColumnDefaults_defaultThrowsUnsupported() {
        Transaction txn = new DefaultsOnlyTransaction();
        assertThrows(UnsupportedOperationException.class,
            () -> txn.getTopLevelColumnDefaults(null));
    }

    @Test
    void ackColumnDefaults_defaultThrowsUnsupported() {
        Transaction txn = new DefaultsOnlyTransaction();
        assertThrows(UnsupportedOperationException.class, txn::ackColumnDefaults);
    }

    private static final class DefaultsOnlyTransaction implements Transaction {
        @Override
        public void setDataChange(boolean dataChange) {
            throw new AssertionError("setDataChange should not be called");
        }

        @Override
        public void addFiles(
                Engine engine,
                List<DataFileStatus> files,
                List<Map<String, String>> partitionValuesPerFile) {
            throw new AssertionError("addFiles should not be called");
        }

        @Override
        public Row getTransactionState(Engine engine) {
            throw new AssertionError("getTransactionState should not be called");
        }

        @Override
        public TransactionCommitResult commit(
                Engine engine, CloseableIterable<Row> dataActions) {
            throw new AssertionError("commit should not be called");
        }

        @Override
        public long commit(Engine engine) {
            throw new AssertionError("commit should not be called");
        }

        @Override
        public void close() {}
    }
}
